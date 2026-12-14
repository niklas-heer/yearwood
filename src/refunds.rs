//! Build a local report from persisted decisions. Only the operator chooses
//! the destination. The agent protocol cannot request filesystem writes.
use anyhow::{Context, Result, ensure};
use serde_json::json;
use std::{
    collections::HashMap,
    io::{BufWriter, Write},
    path::Path,
};
use yearwood::relational::{Command, Database, Totals, Version};

#[derive(Default)]
struct Customer {
    paid: i128,
    revised: i128,
    refund: i128,
    changed: u64,
    example: Option<(Version, Version, usize)>,
}

pub fn report(
    path: &Path,
    checkpoint: Version,
    name: &str,
    column: usize,
    out: &Path,
) -> Result<()> {
    ensure!(!out.try_exists()?, "report already exists");
    let db = Database::open(path)?;
    let end = db.at(checkpoint)?;
    let Some(Command::Checkpoint { through, tip, .. }) = end.command else {
        anyhow::bail!("expected a replay checkpoint")
    };
    ensure!(through == tip, "finish the replay before reporting");
    let mut customers = HashMap::<i64, Customer>::new();
    let mut totals = Totals::default();
    let mut previous = Some(checkpoint);
    while let Some(page) = previous {
        previous = db.compare_replay(page, |a, b| {
            if matches!(&a.command,Some(Command::Applied{call,..}) if call.function==name) {
                anyhow::bail!("cannot group a cell call as a customer map")
            }
            if let (
                Some(Command::Mapped {
                    function,
                    columns,
                    results,
                    ..
                }),
                Some(Command::Mapped {
                    results: revised, ..
                }),
            ) = (&a.command, &b.command)
                && function == name
            {
                let ids = columns.get(column).context("missing customer column")?;
                ensure!(
                    ids.len() == results.len() && ids.len() == revised.len(),
                    "invalid output lengths"
                );
                for (i, &id) in ids.iter().enumerate() {
                    let (old, new) = (results[i], revised[i]);
                    totals.add(old, new);
                    let customer = customers.entry(id).or_default();
                    customer.paid += i128::from(old);
                    customer.revised += i128::from(new);
                    customer.refund += (i128::from(old) - i128::from(new)).max(0);
                    if old != new {
                        customer.changed += 1;
                        customer.example.get_or_insert((a.version, b.version, i));
                    }
                }
            }
            Ok(())
        })?;
    }
    ensure!(totals.decisions > 0, "no mapped payments for this function");
    let mut customers: Vec<_> = customers
        .into_iter()
        .filter(|(_, r)| r.changed > 0)
        .collect();
    customers.sort_unstable_by_key(|(id, r)| (std::cmp::Reverse(r.refund), *id));
    let meta = json!({"function":name,"column":column,"source":tip,"checkpoint":checkpoint,"branch":end.branch,"totals":totals,
        "affected":customers.len(),"owed":customers.iter().filter(|(_,r)|r.refund>0).count()});
    let (prefix, suffix) = include_str!("refunds.html")
        .split_once("__DATA__")
        .context("missing template")?;
    let parent = out
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut temp = tempfile::NamedTempFile::new_in(parent)?;
    {
        let mut writer = BufWriter::new(temp.as_file_mut());
        writeln!(
            writer,
            "{prefix}const meta={};const rows=[",
            meta.to_string().replace('<', "\\u003c")
        )?;
        for (id, r) in customers {
            let (source, replayed, i) = r.example.context("missing changed decision")?;
            writeln!(
                writer,
                r#"["{id}",{},"{}","{}","{}","{source}","{replayed}",{i}],"#,
                r.changed, r.paid, r.revised, r.refund
            )?;
        }
        writeln!(writer, "];{suffix}")?;
        writer.flush()?;
    }
    temp.as_file().sync_all()?;
    temp.persist_noclobber(out)?;
    println!("{meta}");
    Ok(())
}
