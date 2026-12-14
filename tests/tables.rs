use anyhow::Result;
use yearwood::relational::{Column, Command, Filter, Memory, Schema, Value};

fn create() -> Command {
    Command::CreateTable {
        table: "tasks".into(),
        schema: Schema {
            columns: [
                ("done".into(), Column::Boolean),
                ("name".into(), Column::Text),
                ("priority".into(), Column::Integer),
            ]
            .into(),
            indexes: ["done".into(), "priority".into()].into(),
        },
    }
}
fn put(key: &str, done: bool) -> Command {
    Command::Put {
        table: "tasks".into(),
        key: key.into(),
        values: [
            ("done".into(), Value::Boolean(done)),
            ("name".into(), Value::Text(key.into())),
            ("priority".into(), Value::Integer(-1)),
        ]
        .into(),
    }
}
fn delete(key: &str) -> Command {
    Command::Delete {
        table: "tasks".into(),
        key: key.into(),
    }
}
fn open() -> Filter {
    Filter {
        column: "done".into(),
        value: Value::Boolean(false),
    }
}

#[test]
fn typed_batches_read_pending_rows_or_abort() -> Result<()> {
    let mut db = Memory::default();
    let mut invalid = put("a", false);
    if let Command::Put { values, .. } = &mut invalid {
        values.insert("done".into(), Value::Integer(1));
    }
    for cmd in [invalid, delete("missing"), create(), put("", false)] {
        assert!(db.write(0, &[create(), put("a", false), cmd]).is_err());
        assert_eq!(db.head(0)?, 0);
    }
    db.write(0, &[create(), put("a", false), delete("a"), put("a", true)])?;
    assert_eq!(db.select(2, "tasks", Some(&open()), "", 1)?.rows.len(), 1);
    assert!(db.get(3, "tasks", "a")?.is_none());
    assert_eq!(
        db.get(4, "tasks", "a")?.unwrap().command,
        Some(put("a", true))
    );
    assert!(db.select(4, "tasks", Some(&open()), "", 1)?.rows.is_empty());
    assert!(
        db.select(
            4,
            "tasks",
            Some(&Filter {
                column: "name".into(),
                value: Value::Text("a".into())
            }),
            "",
            1
        )
        .is_err()
    );
    Ok(())
}

#[cfg(feature = "disk")]
#[test]
fn historical_indexes_survive_forks_replay_restore_and_replication() -> Result<()> {
    use yearwood::relational::{Database, FIXED};
    let dir = tempfile::tempdir()?;
    let path = |name: &str| dir.path().join(name);
    let mut db = Database::create(&path("shop"))?;
    let mut memory = Memory::default();
    let setup = [
        create(),
        put("a", false),
        put("b", false),
        put("c", false),
        put("z", false),
    ];
    assert_eq!(db.write(0, &setup)?, memory.write(0, &setup)?);
    let b = db.fork(5)?;
    assert_eq!(memory.fork(5)?, b);
    let edits = [
        put("a", true),
        delete("b"),
        put("d", false),
        put("c", false),
    ];
    assert_eq!(db.write(b, &edits)?, memory.write(b, &edits)?);
    assert_eq!(
        db.write(0, &[put("e", false)])?,
        memory.write(0, &[put("e", false)])?
    );
    let tip = db.head(b)?;
    let nested = db.fork(tip)?;
    assert_eq!(nested, memory.fork(tip)?);
    let alt = db.replay(5, tip, FIXED)?;
    assert_eq!(alt, memory.replay(5, tip, FIXED)?);
    let head = db.head(alt)?;
    for v in 1..=head {
        for filter in [
            None,
            Some(open()),
            Some(Filter {
                column: "priority".into(),
                value: Value::Integer(-1),
            }),
        ] {
            let mut cursor = String::new();
            loop {
                let page = db.select(v, "tasks", filter.as_ref(), &cursor, 1)?;
                assert_eq!(
                    page,
                    memory.select(v, "tasks", filter.as_ref(), &cursor, 1)?
                );
                if let Some(next) = page.next {
                    assert!(next > cursor);
                    cursor = next;
                } else {
                    break;
                }
            }
        }
    }
    let before = db.select(5, "tasks", Some(&open()), "", 10)?;
    assert_eq!(before.rows.len(), 4);
    let expected = db.select(nested, "tasks", Some(&open()), "", 10)?;
    assert_eq!(
        expected
            .rows
            .iter()
            .map(|r| r.command.clone().unwrap())
            .collect::<Vec<_>>(),
        [put("c", false), put("d", false), put("z", false)]
    );
    assert!(db.get(nested, "tasks", "e")?.is_none());
    assert!(db.get(head, "tasks", "b")?.is_none());
    let empty = db.fork(0)?;
    assert!(db.schema(empty, "tasks").is_err());
    db.write(empty, &[create()])?;
    db.verify()?;
    db.export(&path("archive"))?;
    Database::restore(&path("archive"), &path("copy"))?;
    Database::create_replica(&path("replica"))?;
    let mut replica = Database::open(&path("replica"))?;
    db.sync(&mut replica)?;
    drop(db);
    for copy in [
        replica,
        Database::open(&path("copy"))?,
        Database::open(&path("shop"))?,
    ] {
        assert_eq!(
            copy.select(nested, "tasks", Some(&open()), "", 10)?,
            expected
        );
        assert_eq!(copy.select(5, "tasks", Some(&open()), "", 10)?, before);
        copy.verify()?;
    }
    let raw = redb::Database::open(path("shop"))?;
    let tx = raw.begin_write()?;
    assert!(
        tx.open_table(redb::TableDefinition::<
            (i64, &str, &str, &[u8], &str, i64),
            (),
        >::new("postings"))?
            .remove((0, "tasks", "!done", [0u8].as_slice(), "z", 5))?
            .is_some()
    );
    tx.commit()?;
    drop(raw);
    let db = Database::open(&path("shop"))?;
    assert!(db.verify().is_err());
    Ok(())
}

#[cfg(feature = "disk")]
#[test]
fn cli_reads_the_requested_version_and_rolls_back_invalid_batches() -> Result<()> {
    use serde_json::{Value as Json, json};
    use std::process::Command as Process;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("cli.db");
    let cli = || Process::new(env!("CARGO_BIN_EXE_yearwood"));
    assert!(cli().arg("init").arg(&path).status()?.success());
    let run = |op: Json| -> Result<Json> {
        let out = cli().arg("run").arg(&path).arg(op.to_string()).output()?;
        anyhow::ensure!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        Ok(serde_json::from_slice(&out.stdout)?)
    };
    let write = |commands: Vec<Command>| run(json!({"op":"write","branch":0,"commands":commands}));
    assert!(write(vec![create(), put("x", false), delete("y")]).is_err());
    write(vec![
        create(),
        put("x", false),
        put("y", false),
        delete("x"),
    ])?;
    assert_eq!(
        run(json!({"op":"schema","table":"tasks","version":1}))?["columns"]["done"],
        "boolean"
    );
    assert_eq!(
        run(json!({"op":"get","table":"tasks","version":4,"key":"x"}))?,
        Json::Null
    );
    let first = run(json!({"op":"select","table":"tasks","version":3,"limit":1,"filter":open()}))?;
    assert_eq!(first["next"], "x");
    let last =
        run(json!({"op":"select","table":"tasks","version":3,"limit":1,"after":first["next"]}))?;
    assert_eq!(last["rows"][0]["command"]["key"], "y");
    assert_eq!(last["next"], Json::Null);
    Ok(())
}
