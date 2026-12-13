//! Reproduce the indexed reads in docs/tables.md.
use anyhow::{Result, ensure};
use std::time::Instant;
use yearwood::relational::{Column, Command, Database, Filter, Schema, Value};

fn put(id: i64, group: i64) -> Command {
    Command::Put {
        table: "tasks".into(),
        key: format!("{id:06}"),
        values: [
            ("group_id".into(), Value::Integer(group)),
            ("title".into(), Value::Text(format!("Task {id}"))),
        ]
        .into(),
    }
}

fn main() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("tasks.db");
    let mut db = Database::create(&path)?;
    db.write(
        0,
        &[Command::CreateTable {
            table: "tasks".into(),
            schema: Schema {
                columns: [
                    ("group_id".into(), Column::Integer),
                    ("title".into(), Column::Text),
                ]
                .into(),
                indexes: ["group_id".into()].into(),
            },
        }],
    )?;
    let start = Instant::now();
    for batch in 0..100 {
        let commands = (batch * 1000..(batch + 1) * 1000)
            .map(|id| put(id, id % 1000))
            .collect::<Vec<_>>();
        db.write(0, &commands)?;
    }
    let load = start.elapsed();
    let base = db.head(0)?;
    let fork = db.fork(base)?;
    let edits = (0..100).map(|i| put(i * 1000, 1)).collect::<Vec<_>>();
    db.write(fork, &edits)?;
    let tip = db.head(fork)?;
    drop(db);
    let db = Database::open(&path)?;
    let query = |v, group| {
        db.select(
            v,
            "tasks",
            Some(&Filter {
                column: "group_id".into(),
                value: Value::Integer(group),
            }),
            "",
            200,
        )
    };
    ensure!(query(tip, 0)?.rows.is_empty());
    ensure!(query(tip, 1)?.rows.len() == 200);
    let start = Instant::now();
    for group in 0..1000 {
        let page = query(base, group)?;
        ensure!(page.next.is_none() && page.rows.len() == 100);
        for (i, r) in page.rows.iter().enumerate() {
            ensure!(r.version == i as i64 * 1000 + group + 2);
        }
    }
    let reads = start.elapsed();
    db.verify()?;
    println!(
        "100000 inserts {load:?}, 1000 indexed reads {reads:?}, file {} bytes",
        path.metadata()?.len()
    );
    Ok(())
}
