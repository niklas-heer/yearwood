use anyhow::Result;
use serde_json::json;
use yearwood::relational::{Command, Memory, Value};

fn function(expression: &str) -> Command {
    Command::Function {
        name: "charge".into(),
        source: format!("pub pure fn apply(price: Int, quantity: Int) -> Int {{ {expression} }}"),
    }
}
fn setup() -> Vec<Command> {
    serde_json::from_value(json!([
        {"op":"create_table","table":"prices","schema":{"columns":{"cents":"integer"}}},
        {"op":"create_table","table":"orders","schema":{"columns":{"paid":"integer"},"indexes":["paid"]}},
        {"op":"put","table":"prices","key":"item","values":{"cents":120}},
        {"op":"put","table":"orders","key":"a","values":{"paid":0}},
        function("price * quantity"),
    ])).unwrap()
}
fn charge() -> Command {
    serde_json::from_value(json!({"op":"call","call":{"function":"charge","args":[{"table":"prices","key":"item","column":"cents"},2],"target":{"table":"orders","key":"a","column":"paid"}}})).unwrap()
}

#[test]
fn function_reads_pending_rows_and_rolls_back_failed_calls() -> Result<()> {
    let mut db = Memory::default();
    let mut cmds = setup();
    cmds.push(charge());
    let saved = db.write(0, &cmds)?.pop().unwrap();
    assert_eq!(saved.values().unwrap()["paid"], Value::Integer(240));
    assert!(db.write(0, &[saved.command.unwrap()]).is_err());
    let broken = function("price / (quantity - 2)");
    db.write(0, std::slice::from_ref(&broken))?;
    assert!(db.write(0, &[setup()[3].clone(), charge()]).is_err());
    assert_eq!(db.head(0)?, 7);
    assert_eq!(
        db.get(7, "orders", "a")?.unwrap().values().unwrap()["paid"],
        Value::Integer(240)
    );
    Ok(())
}

#[cfg(feature = "disk")]
#[test]
fn interrupted_replay_excludes_siblings_and_preserves_receipts() -> Result<()> {
    use yearwood::relational::{Database, Filter};
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("shop");
    let mut db = Database::create(&path)?;
    db.write(0, &setup())?;
    let child = db.fork(4)?;
    db.write(
        0,
        &[Command::Delete {
            table: "orders".into(),
            key: "a".into(),
        }],
    )?;
    db.write(child, &[function("price * quantity"), charge()])?;
    let first_charge = db.head(child)?;
    db.write(0, &vec![setup()[2].clone(); 2000])?;
    db.write(child, &[charge()])?;
    let tip = db.head(child)?;
    assert!(db.start_replay(5, tip, function("0")).is_err());
    let progress = db.start_replay(4, tip, function("price * quantity - 20"))?;
    let branch = progress.branch;
    let first = db.resume_replay(branch, 2)?;
    assert_eq!(first.through, first_charge);
    assert_eq!(db.impact(first.version, 0, 1)?.changes.len(), 1);
    drop(db);
    let mut db = Database::open(&path)?;
    let end = db.resume_replay(branch, 5)?;
    assert_eq!(end.through, tip);
    assert_eq!(db.resume_replay(branch, 5)?, end);
    assert_eq!(db.head(child)?, tip);
    let diff = db.diff(tip, end.version, "orders", "", 1)?;
    assert_eq!(diff.changes.len(), 1);
    let change = &diff.changes[0];
    assert_eq!(change.before.as_ref().unwrap()["paid"], Value::Integer(240));
    assert_eq!(change.after.as_ref().unwrap()["paid"], Value::Integer(220));
    let archive = temp.path().join("archive");
    let copy = temp.path().join("copy");
    db.export(&archive)?;
    Database::restore(&archive, &copy)?;
    let restored = Database::open(&copy)?;
    let filter = Filter {
        column: "paid".into(),
        value: Value::Integer(220),
    };
    assert_eq!(
        restored
            .select(end.version, "orders", Some(&filter), "", 5)?
            .rows
            .len(),
        1
    );
    let bad = db.start_replay(4, tip, function("price / (quantity - 2)"))?;
    assert!(db.resume_replay(bad.branch, 20).is_err());
    assert_eq!(db.head(bad.branch)?, bad.version);
    Ok(())
}

#[cfg(feature = "disk")]
#[test]
fn sparse_diff_has_no_duplicate_additions_or_deletions() -> Result<()> {
    use yearwood::relational::Database;
    let temp = tempfile::tempdir()?;
    let mut db = Database::create(&temp.path().join("data"))?;
    db.write(0, &setup())?;
    let b = db.fork(5)?;
    let put = |k: &str| Command::Put {
        table: "orders".into(),
        key: k.into(),
        values: [("paid".into(), Value::Integer(1))].into(),
    };
    db.write(0, &[put("b"), put("z")])?;
    db.write(b, &[put("c"), put("x")])?;
    let mut after = String::new();
    let mut keys = vec![];
    loop {
        let d = db.diff(db.head(0)?, db.head(b)?, "orders", &after, 1)?;
        keys.extend(d.changes.into_iter().map(|r| r.key));
        let Some(next) = d.next else { break };
        assert!(next > after);
        after = next;
    }
    assert_eq!(keys, ["b", "c", "x", "z"]);
    Ok(())
}

fn prices(n: usize) -> Command {
    Command::Map {
        function: "charge".into(),
        columns: vec![vec![100; n], vec![3; n]],
    }
}

#[test]
fn integer_maps_are_atomic_and_cannot_forge_results() -> Result<()> {
    let mut db = Memory::default();
    let mapped = db
        .write(0, &[function("price * quantity"), prices(2)])?
        .pop()
        .unwrap()
        .command
        .unwrap();
    assert!(matches!(&mapped,Command::Mapped{revision:1, results,..} if results==&[300,300]));
    let broken = Command::Map {
        function: "charge".into(),
        columns: vec![vec![4, 5], vec![2, 0]],
    };
    assert!(
        db.write(0, &[function("price / quantity"), prices(1), broken])
            .is_err()
    );
    let ragged = Command::Map {
        function: "charge".into(),
        columns: vec![vec![1], vec![]],
    };
    for invalid in [prices(0), prices(1025), ragged, mapped] {
        assert!(db.write(0, &[invalid]).is_err());
    }
    assert!(db.write(0, &vec![prices(1); 65]).is_err());
    assert_eq!(db.head(0)?, 2);
    Ok(())
}

#[cfg(feature = "disk")]
#[test]
fn vector_budget_splits_pages_only_between_transactions() -> Result<()> {
    use yearwood::relational::{Database, WriteRequest};
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    let mut db = Database::create(&path)?;
    db.write(0, &[function("price * quantity")])?;
    let request = WriteRequest {
        branch: 0,
        id: 999,
        expected: 1,
        commands: vec![prices(3); 40],
    };
    let receipt = db.write_once(&request)?;
    let sibling = db.fork(1)?;
    db.write(sibling, &[prices(1)])?;
    db.write(0, &vec![prices(3); 40])?;
    let tip = db.head(0)?;
    let p = db.start_replay(1, tip, function("price * quantity - 20"))?;
    let halfway = db.resume_replay(p.branch, 256)?;
    assert_eq!(halfway.through, receipt.0 + 2);
    assert_eq!(halfway.version, p.version + 41);
    drop(db);
    let mut db = Database::open(&path)?;
    let end = db.resume_replay(p.branch, 256)?;
    assert_eq!(end.through, tip);
    assert_eq!(end.version, halfway.version + 41);
    assert_eq!(db.write_once(&request)?, receipt);
    assert!(
        matches!(db.at(end.version-1)?.command,Some(Command::Mapped{results,..}) if results==[280;3])
    );
    assert_eq!(db.head(0)?, tip);
    let archive = dir.path().join("archive");
    let copy = dir.path().join("copy");
    db.export(&archive)?;
    Database::restore(&archive, &copy)?;
    assert_eq!(Database::open(&copy)?.cursor()?, db.cursor()?);
    let replica = dir.path().join("replica");
    Database::create_replica(&replica)?;
    let mut reader = Database::open(&replica)?;
    db.sync(&mut reader)?;
    assert_eq!(reader.at(end.version - 1)?, db.at(end.version - 1)?);
    reader.verify()
}

#[cfg(feature = "disk")]
#[test]
fn decision_comparison_retains_overwritten_charges_and_skips_siblings() -> Result<()> {
    use yearwood::relational::Database;
    let dir = tempfile::tempdir()?;
    let mut db = Database::create(&dir.path().join("shop"))?;
    db.write(0, &setup())?;
    let sibling = db.fork(5)?;
    db.write(sibling, &[charge()])?;
    db.write(0, &[charge(), setup()[3].clone()])?;
    let tip = db.head(0)?;
    let start = db.start_replay(4, tip, function("price * quantity - 20"))?;
    let page = db.resume_replay(start.branch, 10)?;
    assert!(
        db.diff(tip, page.version, "orders", "", 10)?
            .changes
            .is_empty()
    );
    let impact = db.impact(page.version, 0, 10)?;
    assert_eq!(impact.totals["charge"].decisions, 1);
    assert_eq!(impact.changes[0].source, 8);
    assert_eq!(impact.changes[0].before, Value::Integer(240));
    assert_eq!(impact.changes[0].after, Value::Integer(220));
    Ok(())
}

#[cfg(feature = "disk")]
#[test]
fn streamed_decisions_match_every_sample_and_final_totals() -> Result<()> {
    use yearwood::relational::Database;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("shop");
    let mut db = Database::create(&path)?;
    db.write(0, &[function("price * quantity")])?;
    db.write(0, &vec![prices(200); 3])?;
    let p = db.start_replay(1, 4, function("price * quantity - 20"))?;
    let end = db.resume_replay(p.branch, 256)?;
    let mut expected = Vec::new();
    let mut offset = 0;
    let summary = loop {
        let page = db.impact(end.version, offset, 73)?;
        expected.extend(page.changes.iter().map(|change| json!(change)));
        let Some(next) = page.next_offset else {
            break json!({"summary":{"previous":page.previous,"totals":page.totals}});
        };
        offset = next;
    };
    assert_eq!(expected.len(), 600);
    assert!(
        db.stream_impact(end.version, |_| anyhow::bail!("consumer stopped"))
            .is_err()
    );
    drop(db);
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_yearwood"))
        .arg("impact-stream")
        .arg(path)
        .arg(end.version.to_string())
        .output()?;
    assert!(output.status.success());
    let mut lines: Vec<serde_json::Value> = std::str::from_utf8(&output.stdout)?
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    assert_eq!(lines.pop(), Some(summary));
    assert_eq!(lines, expected);
    Ok(())
}

#[cfg(feature = "disk")]
#[test]
fn remote_inputs_survive_replay_with_an_idle_partition() -> Result<()> {
    use yearwood::relational::{BranchReply, BranchRequest, Database};
    let temp = tempfile::tempdir()?;
    let mut dbs = vec![];
    for i in 0..3 {
        let path = temp.path().join(i.to_string());
        Database::create_replica(&path)?;
        dbs.push(Database::open(&path)?);
    }
    let mut actions = setup();
    actions.push(charge());
    let commits = Database::propose_partitions(&dbs, &[0; 3], &[0; 3], 1, actions)?;
    let mut branches = vec![];
    for (db, commit) in dbs.iter_mut().zip(commits) {
        db.apply_commit(commit.unwrap())?;
        let (reply, start) = db.propose_branch(
            BranchRequest::StartReplay {
                from: 0,
                tip: db.head(0)?,
                replacement: function("price * quantity - 20"),
            },
            db.replica_cursor()?,
        )?;
        let BranchReply::Replay(p) = reply else {
            panic!("expected replay")
        };
        branches.push(p.branch);
        db.apply_commit(start.unwrap())?;
        // A single replica lacks the remote input, even if it has no rows.
        assert!(
            db.propose_branch(
                BranchRequest::ResumeReplay {
                    branch: p.branch,
                    limit: None
                },
                db.replica_cursor()?
            )
            .is_err()
        );
    }
    let pages = Database::propose_partition_replay(&dbs, &branches, 2, 1)?;
    for (db, (p, commit)) in dbs.iter_mut().zip(pages) {
        assert_eq!(p.through, p.tip);
        db.apply_commit(commit.unwrap())?;
        db.verify()?;
    }
    let owner = Database::partition_for("a", 3)?;
    for (branch, price) in [(0, 240), (branches[owner], 220)] {
        let db = &dbs[owner];
        let row = db.get(db.head(branch)?, "orders", "a")?.unwrap();
        assert_eq!(row.values().unwrap()["paid"], Value::Integer(price));
    }
    Ok(())
}
