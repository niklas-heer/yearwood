//! Check one million Morrow calls and their counterfactual results.
use anyhow::{Result, ensure};
use std::time::Instant;
use yearwood::relational::{Command, Database, Value};

fn main() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("counter");
    let mut db = Database::create(&path)?;
    let setup: Vec<Command> = serde_json::from_str(
        r#"[
        {"op":"create_table","table":"counts","schema":{"columns":{"n":"integer"}}},
        {"op":"put","table":"counts","key":"total","values":{"n":0}},
        {"op":"function","name":"add","source":"pub pure fn apply(n: Int) -> Int { n + 1 }"}
    ]"#,
    )?;
    db.write(0, &setup)?;
    let call: Command = serde_json::from_str(
        r#"{"op":"call","call":{"function":"add","args":[{"table":"counts","key":"total","column":"n"}],"target":{"table":"counts","key":"total","column":"n"}}}"#,
    )?;
    let commands = vec![call; 1000];
    for _ in 0..1000 {
        db.write(0, &commands)?;
    }
    let tip = db.head(0)?;
    let start = Instant::now();
    let mut p = db.start_replay(
        2,
        tip,
        Command::Function {
            name: "add".into(),
            source: "pub pure fn apply(n: Int) -> Int { n + 2 }".into(),
        },
    )?;
    let mut pages = 0;
    while p.through < tip {
        p = db.resume_replay(p.branch, 1000)?;
        pages += 1;
        if pages == 500 {
            drop(db);
            db = Database::open(&path)?;
        }
    }
    let elapsed = start.elapsed();
    let diff = db.diff(tip, p.version, "counts", "", 1)?;
    let change = &diff.changes[0];
    ensure!(change.before.as_ref().unwrap()["n"] == Value::Integer(1_000_000));
    ensure!(change.after.as_ref().unwrap()["n"] == Value::Integer(2_000_000));
    ensure!(db.head(0)? == tip);
    db.verify()?;
    println!(
        "replayed=1000000 pages={pages} elapsed={elapsed:?} bytes={}",
        path.metadata()?.len()
    );
    Ok(())
}
