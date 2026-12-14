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
    let tip = db.head(child)?;
    assert!(db.start_replay(5, tip, function("0")).is_err());
    let progress = db.start_replay(4, tip, function("price * quantity - 20"))?;
    let branch = progress.branch;
    let first = db.resume_replay(branch, 2)?;
    assert_eq!(first.through, 6);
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
