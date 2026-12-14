use super::*;
use std::collections::HashMap;

fn heads(dbs: &[Database], branches: &[Version]) -> Result<Vec<Cursor>> {
    dbs.iter()
        .zip(branches)
        .map(|(db, &b)| db.branch_cursor(b))
        .collect()
}

fn versions(points: &[Cursor]) -> Vec<Version> {
    points.iter().map(|p| p.0).collect()
}

fn owner(dbs: &[Database], points: &[Cursor]) -> Result<Vec<Version>> {
    ensure!(dbs.len() == points.len(), "wrong pin length");
    dbs.iter()
        .zip(points)
        .map(|(db, &p)| {
            check_pin(db, p)?;
            Ok(if p.0 == 0 { 0 } else { db.at(p.0)?.branch })
        })
        .collect()
}

// Every fork starts at a named pin on an older branch. Processing branches
// by creation order makes the translated parent cut available to the child.
pub(super) fn resize(plan: &mut Plan<'_>, q: &Value, id: u64, hash: &Value) -> Result<Value> {
    let n: usize = serde_json::from_value(q["count"].clone())?;
    ensure!(
        (1..=32).contains(&n) && n != plan.bases.len(),
        "choose a different count from 1 to 32"
    );
    let sources = plan.replicas()?;
    for db in &sources {
        db.verify()?;
    }
    let t = &mut plan.t;
    ensure!(
        t.call::<bool>(
            json!({"op":"resize_begin","count":n,"id":id,"hash":hash,"bases":plan.bases})
        )?,
        "cannot start resize"
    );
    let mut branches = vec![Branch {
        id: 0,
        local: vec![0; sources.len()],
        ready: true,
        replay: false,
    }];
    let mut pins: HashMap<Vec<Version>, Vec<(Vec<Cursor>, u64)>> = HashMap::new();
    loop {
        let page: Vec<(String, Value)> = t.call(json!({"op":"resize_metadata"}))?;
        if page.is_empty() {
            break;
        }
        for (key, value) in page {
            if key.starts_with("branch/") {
                let b: Branch = serde_json::from_value(value)?;
                ensure!(b.ready, "finish outstanding replays before resizing");
                ensure!(b.local.len() == sources.len(), "invalid branch mapping");
                branches.push(b);
            } else if value["kind"] == "pin" {
                let point = value.get("point").unwrap_or(&value["tips"]["snapshot"]);
                let cut: Vec<Cursor> = serde_json::from_value(point.clone())?;
                let key = key
                    .strip_prefix("receipt/")
                    .context("invalid pin key")?
                    .parse()?;
                pins.entry(owner(&sources, &cut)?)
                    .or_default()
                    .push((cut, key));
            }
        }
    }
    branches.sort_by_key(|b| b.local[0]);
    let scratch = tempfile::tempdir()?;
    let mut targets = vec![];
    for i in 0..n {
        let file = scratch.path().join(i.to_string());
        Database::create_replica(&file)?;
        targets.push(Database::open_with(
            &file,
            DatabaseOptions {
                cache_bytes: 64 * 1024 * 1024 / n,
                ..DatabaseOptions::default()
            },
        )?);
    }
    let mut translated = HashMap::<Vec<Version>, Vec<Version>>::new();
    for mut branch in branches {
        let old = branch.local.clone();
        let mut from = old.clone();
        let mut local = vec![0; n];
        if branch.id != 0 {
            let parent = sources
                .iter()
                .zip(&old)
                .map(|(db, &v)| Ok(db.at(v)?.parent))
                .collect::<Result<Vec<_>>>()?;
            let parent = translated.get(&parent).context("missing fork base")?;
            for (i, db) in targets.iter_mut().enumerate() {
                let (reply, commit) = db.propose_branch(
                    BranchRequest::Fork { from: parent[i] },
                    db.replica_cursor()?,
                )?;
                let BranchReply::Fork(b) = reply else {
                    bail!("invalid fork")
                };
                db.apply_commit(commit.context("missing fork")?)?;
                local[i] = b;
            }
            branch.local = local.clone();
            ensure!(
                t.call::<bool>(json!({"op":"resize_branch","id":branch.id,"branch":branch}))?,
                "cannot stage branch"
            );
        }
        let mut cuts = pins.remove(&old).unwrap_or_default();
        cuts.sort_by(|a, b| a.0.cmp(&b.0));
        for (cut, pin) in cuts {
            Database::redistribute_interval(&sources, &from, &cut, &mut targets, &local, id)?;
            from = versions(&cut);
            let point = heads(&targets, &local)?;
            translated.insert(from.clone(), versions(&point));
            ensure!(
                t.call::<bool>(json!({"op":"resize_point","id":pin,"point":point}))?,
                "cannot stage pin"
            );
        }
        Database::redistribute_interval(
            &sources,
            &from,
            &heads(&sources, &old)?,
            &mut targets,
            &local,
            id,
        )?;
    }
    ensure!(pins.is_empty(), "unmapped pin");
    let mut tips = vec![];
    for (i, db) in targets.iter().enumerate() {
        db.verify()?;
        let mut base = None;
        while let Some(commit) = db.replica_commit(base.unwrap_or(Database::genesis_cursor()))? {
            let tip = commit.cursor()?;
            ensure!(
                t.call::<bool>(
                    json!({"op":"resize_stage","part":i,"base":base,"tip":tip,"commit":commit})
                )?,
                "cannot stage projection"
            );
            base = Some(tip);
        }
        tips.push(base);
    }
    t.call(json!({"op":"resize_finish","tips":tips}))
}
