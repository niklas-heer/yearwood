use anyhow::{Context, Result, bail, ensure};
use std::{cell::Cell, env, fs, path::Path, time::Instant};
use yearwood::{
    Db, Policy, Request, Rules,
    simulation::{self, Fault, Memory},
    storage::Log,
};

#[cfg(feature = "disk")]
mod cluster;
#[cfg(feature = "disk")]
mod refunds;
#[cfg(feature = "disk")]
mod service;
#[cfg(feature = "disk")]
mod workbench;
#[cfg(feature = "disk")]
fn dispatch(
    db: &mut yearwood::relational::Database,
    input: &serde_json::Value,
) -> Result<serde_json::Value> {
    use serde_json::to_value;
    use yearwood::relational::{Command, Version};
    #[derive(serde::Deserialize)]
    #[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
    enum Operation {
        StartReplay {
            from: Version,
            tip: Version,
            replacement: Command,
        },
        ResumeReplay {
            branch: Version,
            limit: Option<usize>,
        },
        Impact {
            checkpoint: Version,
            offset: Option<usize>,
            limit: Option<usize>,
        },
        Diff {
            left: Version,
            right: Version,
            table: String,
            after: Option<String>,
            limit: Option<usize>,
        },
        Schema {
            version: Version,
            table: String,
        },
        Get {
            version: Version,
            table: String,
            key: String,
        },
        Range(yearwood::relational::RangeQuery),
        Select {
            version: Version,
            table: String,
            filter: Option<yearwood::relational::Filter>,
            after: Option<String>,
            limit: Option<usize>,
        },
        WriteOnce(yearwood::relational::WriteRequest),
        Confirmed {
            cursor: yearwood::relational::Cursor,
        },
        Cursor,
        Changes {
            after: yearwood::relational::Cursor,
            offset: Option<usize>,
        },
        Head {
            branch: Version,
        },
        At {
            version: Version,
        },
        View {
            version: Version,
            show: u32,
            buyer: u32,
        },
        Receipt {
            version: Version,
            id: u64,
        },
        Write {
            branch: Version,
            commands: Vec<Command>,
        },
        Fork {
            from: Version,
        },
        Replay {
            from: Version,
            tip: Version,
            source: String,
        },
    }
    let operation = <Operation as serde::Deserialize>::deserialize(input)?;
    Ok(match operation {
        Operation::StartReplay {
            from,
            tip,
            replacement,
        } => to_value(db.start_replay(from, tip, replacement)?)?,
        Operation::ResumeReplay { branch, limit } => {
            to_value(db.resume_replay(branch, limit.unwrap_or(256))?)?
        }
        Operation::Impact {
            checkpoint,
            offset,
            limit,
        } => to_value(db.impact(checkpoint, offset.unwrap_or(0), limit.unwrap_or(50))?)?,
        Operation::Diff {
            left,
            right,
            table,
            after,
            limit,
        } => to_value(db.diff(
            left,
            right,
            &table,
            after.as_deref().unwrap_or(""),
            limit.unwrap_or(50),
        )?)?,
        Operation::Schema { version, table } => to_value(db.schema(version, &table)?)?,
        Operation::Get {
            version,
            table,
            key,
        } => to_value(db.get(version, &table, &key)?)?,
        Operation::Range(q) => to_value(db.range(&q)?)?,
        Operation::Select {
            version,
            table,
            filter,
            after,
            limit,
        } => to_value(db.select(
            version,
            &table,
            filter.as_ref(),
            after.as_deref().unwrap_or(""),
            limit.unwrap_or(50),
        )?)?,
        Operation::WriteOnce(request) => to_value(db.write_once(&request)?)?,
        Operation::Confirmed { cursor } => to_value(db.confirmed(cursor)?)?,
        Operation::Cursor => to_value(db.cursor()?)?,
        Operation::Changes { after, offset } => service::changes(db, after, offset, false)?,
        Operation::Head { branch } => to_value(db.head(branch)?)?,
        Operation::At { version } => to_value(db.at(version)?)?,
        Operation::View {
            version,
            show,
            buyer,
        } => to_value(db.view(version, show, buyer)?)?,
        Operation::Receipt { version, id } => to_value(db.receipt(version, id)?)?,
        Operation::Write { branch, commands } => to_value(db.write(branch, &commands)?)?,
        Operation::Fork { from } => to_value(db.fork(from)?)?,
        Operation::Replay { from, tip, source } => to_value(db.replay(from, tip, &source)?)?,
    })
}

fn main() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    #[cfg(feature = "disk")]
    let args = {
        let mut args = args;
        if matches!(
            (args.first().map(String::as_str), args.len()),
            (Some("run"), 3)
                | (Some("cluster-call"), 4)
                | (Some("cluster" | "partition" | "commit"), 5)
        ) && let Some(input) = args.last_mut()
            && input == "-"
        {
            *input = std::io::read_to_string(std::io::stdin().lock())?;
        }
        args
    };
    if args == ["--version"] || args == ["-V"] {
        println!("yearwood {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    const USAGE: &str =
        "yearwood demo NEW_FILE [SEED] | inspect FILE VERSION | sweep SEEDS | exhaustive";
    #[cfg(feature = "disk")]
    let usage = format!(
        "{USAGE}\nyearwood refunds DB CHECKPOINT FUNCTION CUSTOMER_COLUMN NEW_HTML\nyearwood impact-stream DB CHECKPOINT\nyearwood pricing NEW_DB NEW_HTML | agent DB FROM | agent-isolated DB FROM | agent-resume DB BRANCH\nyearwood init NEW_DB | run DB JSON | serve DB LOOPBACK:PORT\nyearwood snapshot ADDRESS NEW_ARCHIVE [CURSOR] | export DB NEW_ARCHIVE | restore ARCHIVE NEW_DB | verify DB\nyearwood s3 backup|restore|protect|recover --help\nyearwood replica NEW_DB | sync SOURCE REPLICA\nyearwood follow REPLICA ADDRESS SOURCE_ADDRESS\nyearwood commit WRITER_ADDRESS READER_A READER_B JSON\nyearwood partition CONFIG DATABASE CACHE_DIR JSON\nyearwood cluster-backup CONFIG SCOPE NEW_ARCHIVE | cluster-restore CONFIG NEW_SCOPE ARCHIVE SHA256\nyearwood cluster CONFIG SHARD FILE JSON\nyearwood cluster-serve CONFIG SHARD REPLICA ADDRESS | cluster-call SCOPE ADDRESSES JSON\nUse - in place of JSON to read one request from stdin."
    );
    #[cfg(not(feature = "disk"))]
    let usage = USAGE;
    if args.is_empty() || args == ["--help"] || args == ["-h"] {
        println!(
            "Yearwood {} · The database you won't outgrow.\n\n{usage}",
            env!("CARGO_PKG_VERSION")
        );
        return Ok(());
    }
    match args.as_slice() {
        #[cfg(feature = "disk")]
        [cmd, path, checkpoint] if cmd == "impact-stream" => {
            use std::io::{BufWriter, Write};
            let db = yearwood::relational::Database::open(Path::new(path))?;
            let mut output = BufWriter::new(std::io::stdout().lock());
            let summary = db.stream_impact(checkpoint.parse()?, |change| {
                serde_json::to_writer(&mut output, &change)?;
                output.write_all(b"\n")?;
                Ok(())
            })?;
            serde_json::to_writer(&mut output, &serde_json::json!({"summary":summary}))?;
            output.write_all(b"\n")?;
            output.flush()?;
            Ok(())
        }
        #[cfg(feature = "disk")]
        [cmd, config, shard, path, address] if cmd == "cluster-serve" => {
            cluster::serve(config.clone(), shard.clone(), Path::new(path), address)
        }
        #[cfg(feature = "disk")]
        [cmd, scope, addresses, request] if cmd == "cluster-call" => {
            service::cluster_call(scope, addresses, serde_json::from_str(request)?)
        }
        #[cfg(feature = "disk")]
        [cmd, config, scope, archive] if cmd == "cluster-backup" => {
            println!("{}", cluster::backup(config, scope, Path::new(archive))?);
            Ok(())
        }
        #[cfg(feature = "disk")]
        [cmd, config, scope, archive, digest] if cmd == "cluster-restore" => {
            cluster::restore(config, scope, Path::new(archive), digest)
        }
        #[cfg(feature = "disk")]
        [cmd, config, name, path, input] if cmd == "partition" => {
            println!(
                "{}",
                cluster::partition(config, name, Path::new(path), input)?
            );
            Ok(())
        }
        #[cfg(feature = "disk")]
        [cmd, config, shard, path, input] if cmd == "cluster" => {
            cluster::run(config, shard, Path::new(path), input)
        }
        #[cfg(feature = "disk")]
        [cmd, path, checkpoint, name, column, out] if cmd == "refunds" => refunds::report(
            Path::new(path),
            checkpoint.parse()?,
            name,
            column.parse()?,
            Path::new(out),
        ),
        #[cfg(feature = "disk")]
        [cmd, path, report] if cmd == "pricing" => {
            workbench::pricing(Path::new(path), Path::new(report))
        }
        #[cfg(feature = "disk")]
        [cmd, path, branch] if cmd == "agent-resume" => {
            workbench::resume_agent(Path::new(path), branch.parse()?)
        }
        #[cfg(feature = "disk")]
        [cmd, path, from] if cmd == "agent-isolated" => {
            workbench::isolated(Path::new(path), from.parse()?)
        }
        #[cfg(feature = "disk")]
        [cmd, path, from] if cmd == "agent" => workbench::agent(Path::new(path), from.parse()?),
        #[cfg(feature = "disk")]
        [cmd, writer, a, b, input] if cmd == "commit" => {
            let peers = [writer.parse()?, a.parse()?, b.parse()?];
            println!("{}", service::commit(peers, serde_json::from_str(input)?)?);
            Ok(())
        }
        #[cfg(feature = "disk")]
        [cmd, path, address, source] if cmd == "follow" => {
            service::follow(Path::new(path), address, source.parse()?)
        }
        #[cfg(feature = "disk")]
        [cmd, path] if cmd == "replica" => {
            yearwood::relational::Database::create_replica(Path::new(path))
        }
        #[cfg(feature = "disk")]
        [cmd, path, dest] if cmd == "sync" => {
            use yearwood::relational::Database;
            let source = Database::open(Path::new(path))?;
            let mut replica = Database::open(Path::new(dest))?;
            println!("{}", source.sync(&mut replica)?);
            Ok(())
        }
        #[cfg(feature = "disk")]
        [cmd, rest @ ..] if cmd == "s3" => {
            let status = std::process::Command::new("uv")
                .args([
                    "run",
                    "--no-project",
                    "--with",
                    "boto3==1.44.23",
                    "python",
                    "-I",
                    "-c",
                    include_str!("../tools/s3.py"),
                ])
                .arg(env::current_exe()?)
                .args(rest)
                .status()
                .context("S3 transport requires uv")?;
            ensure!(status.success(), "S3 transport failed");
            Ok(())
        }
        #[cfg(feature = "disk")]
        [cmd, path] if cmd == "verify" => {
            yearwood::relational::Database::open(Path::new(path))?.verify()
        }
        #[cfg(feature = "disk")]
        [cmd, address, dest, rest @ ..] if cmd == "snapshot" && rest.len() <= 1 => {
            let target = rest.first().map(|s| serde_json::from_str(s)).transpose()?;
            service::snapshot(address.parse()?, Path::new(dest), target)
        }
        #[cfg(feature = "disk")]
        [cmd, path, dest] if cmd == "export" => {
            yearwood::relational::Database::open(Path::new(path))?.export(Path::new(dest))
        }
        #[cfg(feature = "disk")]
        [cmd, path, dest] if cmd == "restore" => {
            yearwood::relational::Database::restore(Path::new(path), Path::new(dest))
        }
        #[cfg(feature = "disk")]
        [cmd, path] if cmd == "init" => {
            yearwood::relational::Database::create(Path::new(path))?;
            Ok(())
        }
        #[cfg(feature = "disk")]
        [cmd, path, input] if cmd == "run" => {
            let mut db = yearwood::relational::Database::open(Path::new(path))?;
            println!("{}", dispatch(&mut db, &serde_json::from_str(input)?)?);
            Ok(())
        }
        #[cfg(feature = "disk")]
        [cmd, path, address] if cmd == "serve" => service::serve(Path::new(path), address),
        [cmd, path] if cmd == "demo" => demo(Path::new(path), 915),
        [cmd, path, seed] if cmd == "demo" => demo(Path::new(path), seed.parse()?),
        [cmd, path, version] if cmd == "inspect" => {
            let fault = Cell::new(Fault::Clean);
            let db = Db::open(Log(Memory {
                bytes: fs::read(path)?,
                fault: &fault,
            }))?;
            let v = version.parse()?;
            for (id, receipt) in db.history(v, 0)? {
                println!("v{id} {receipt:?} {:?}", db.at(id)?.seats);
            }
            println!("v{v} {:?}", db.at(v)?.seats);
            Ok(())
        }
        [cmd] if cmd == "exhaustive" => exhaustive(),
        [cmd, n] if cmd == "sweep" => sweep(n.parse()?),

        _ => bail!("{usage}"),
    }
}

fn demo(path: &Path, seed: u64) -> Result<()> {
    let mut rules = Rules::bundled()?;
    let steps = simulation::trace(seed)?;
    let bad = simulation::run(&steps, Policy::Original, &mut rules)?;
    ensure!(
        bad == simulation::run(&simulation::trace(seed)?, Policy::Original, &mut rules)?,
        "nondeterministic trace"
    );
    let fixed = simulation::run(&steps, Policy::Fixed, &mut rules)?;
    ensure!(fixed.first_difference.is_none(), "fixed version failed");
    println!("seed {seed}, original reproduced byte for byte");
    for (step, answer) in steps.iter().zip(&bad.answers) {
        println!("{step:?} => {answer:?}");
    }
    let Some(base) = bad.first_difference else {
        bail!("no bug on seed {seed}, use 915 for a failing case")
    };
    let small = simulation::reduce(&steps, &mut rules)?;
    println!(
        "first mismatch on request {}, reduced to {small:?}",
        base + 1
    );

    // Check that retrying after simulated crashes produced the exact real file.
    let mut db = Db::create(Log::file(path, true)?)?;
    for step in &steps {
        db.book(0, step.request, Policy::Original, &mut rules)?;
    }
    drop(db);
    ensure!(
        fs::read(path)? == bad.bytes,
        "simulation differs from clean disk"
    );
    let mut db = Db::open(Log::file(path, false)?)?;
    let mut recorded = db.rules()?;
    let original = db.head(0)?;
    let initial = db.at(original)?;
    let before = fs::metadata(path)?.len();
    let branch = db.fork(base)?;
    println!(
        "forked v{base} as branch {branch} in {} bytes",
        fs::metadata(path)?.len() - before
    );
    let mut changes = 0;
    for (version, old) in db.history(original, base)? {
        let old_input = db.at(db.at(version)?.parent)?.seats;
        let new_input = db.at(db.head(branch)?)?.seats;
        let r = old.request;
        let v = db.book(branch, r, Policy::Fixed, &mut recorded)?;
        let new = db.at(v)?.receipt.context("missing result")?;
        ensure!(
            new.decision == fixed.answers[version - 1],
            "fork differs from full replay"
        );
        if old.decision != new.decision {
            changes += 1;
            println!(
                "request {} buyer {} group {} | owned {} -> {}, free {} -> {} | {:?} -> {:?}",
                r.id,
                r.buyer,
                r.quantity,
                old_input.owned(r)?,
                new_input.owned(r)?,
                old_input.free(),
                new_input.free(),
                old.decision,
                new.decision
            );
        }
    }
    drop(db);
    let db = Db::open(Log::file(path, false)?)?;
    let replayed = db.head(branch)?;
    ensure!(
        db.head(0)? == original && db.at(original)? == initial && initial.seats == bad.seats,
        "original mutated"
    );
    ensure!(
        db.at(replayed)?.seats == fixed.seats,
        "wrong alternative state"
    );
    println!(
        "{changes} decisions changed. Reopened original v{original} {:?}, fixed v{replayed} {:?}",
        initial.seats, fixed.seats
    );
    Ok(())
}

fn sweep(count: u64) -> Result<()> {
    ensure!(count > 0, "choose a positive seed count");
    let now = Instant::now();
    let mut rules = Rules::bundled()?;
    let mut faults = [0u64; 4];
    let mut failing = 0u64;
    let mut changed = 0u64;
    for seed in 1..=count {
        let steps = simulation::trace(seed)?;
        for step in &steps {
            let slot = match step.fault {
                Fault::Clean => 0,
                Fault::FullDisk => 1,
                Fault::LostReply => 2,
                Fault::Prefix(_) => 3,
            };
            faults[slot] += 1;
        }
        let result = |version, rules: &mut Rules| {
            simulation::run(&steps, version, rules)
                .with_context(|| format!("seed {seed} {version:?} {steps:?}"))
        };
        let original = result(Policy::Original, &mut rules)?;
        let fixed = result(Policy::Fixed, &mut rules)?;
        ensure!(
            fixed.first_difference.is_none(),
            "failed seed {seed}, {steps:?}"
        );
        if original.first_difference.is_some() {
            failing += 1;
        }
        changed += u64::try_from(
            original
                .answers
                .iter()
                .zip(&fixed.answers)
                .filter(|(a, b)| a != b)
                .count(),
        )?;
    }
    println!("seeds 1..={count}, per policy [clean, full disk, lost reply, partial] {faults:?}");
    println!(
        "original mismatches {failing}, fixed mismatches 0, changed answers {changed}, elapsed {:?}",
        now.elapsed()
    );
    Ok(())
}

// Enumerate the request space separately from the sampled fault schedules.
fn exhaustive() -> Result<()> {
    let start = Instant::now();
    let mut rules = Rules::bundled()?;
    let count = 8_u32.pow(6);
    let mut failures = 0;
    for code in 0..count {
        let steps = (0..6)
            .map(|i| {
                let symbol = u8::try_from((code >> (3 * i)) & 7)?;
                Ok(simulation::Step {
                    request: Request {
                        id: i + 1,
                        buyer: symbol / 2,
                        quantity: symbol % 2 + 1,
                    },
                    fault: Fault::Clean,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let original = simulation::run(&steps, Policy::Original, &mut rules)?;
        let fixed = simulation::run(&steps, Policy::Fixed, &mut rules)?;
        if original.first_difference.is_some() {
            failures += 1;
        }
        ensure!(fixed.first_difference.is_none(), "mismatch on {steps:?}");
    }
    println!(
        "{count} six-request histories without injected faults, original mismatches {failures}, fixed mismatches 0, elapsed {:?}",
        start.elapsed()
    );
    Ok(())
}
