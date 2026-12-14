#![cfg(feature = "disk")]
use anyhow::Result;
use serde_json::{from_value, json};
use yearwood::relational::{Command, Database, Value};
#[test]
fn historical_join_survives_backfill_shadowing_and_restore() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = Database::create(&dir.path().join("live"))?;
    let initial: Vec<Command> = from_value(json!([
        {"op":"create_table","table":"people","schema":{"columns":{"name":"text"}}},
        {"op":"put","table":"people","key":"p","values":{"name":"A"}},
        {"op":"create_table","table":"sales","schema":{"columns":{"person":"text","price":"integer"},"indexes":["price"]}},
        {"op":"put","table":"sales","key":"a","values":{"person":"p","price":10}},
        {"op":"put","table":"sales","key":"b","values":{"person":"p","price":-2}},
        {"op":"put","table":"sales","key":"c","values":{"person":"p","price":2}}
    ]))?;
    db.write(0, &initial)?;
    let fork = db.fork(6)?;
    let migration: Vec<Command> = from_value(json!([
        {"op":"put","table":"sales","key":"d","values":{"person":"q","price":-2}},
        {"op":"alter_table","table":"sales","schema":{"columns":{"person":"text","price":"integer","paid":"boolean"},"indexes":["price","paid"]},"defaults":{"paid":false}},
        {"op":"delete","table":"sales","key":"c"},
        {"op":"put","table":"sales","key":"a","values":{"person":"p","price":-9,"paid":true}},
        {"op":"function","name":"positive","source":"pub pure fn apply(n: Int) -> Bool { n > 0 }"}
    ]))?;
    db.write(fork, &migration)?;
    let v = db.head(fork)?;
    let condition = |n: i64| -> Result<Vec<Command>> {
        Ok(from_value(json!([
            {"op":"put","table":"sales","key":"a","values":{"person":"p","price":n,"paid":true}},
            {"op":"require","function":"positive","args":[{"table":"sales","key":"a","column":"price"}]}
        ]))?)
    };
    assert!(db.write(fork, &condition(0)?).is_err());
    assert_eq!(db.head(fork)?, v);
    db.write(fork, &condition(5)?)?;
    assert!(
        db.get(6, "sales", "b")?
            .unwrap()
            .values()
            .unwrap()
            .get("paid")
            .is_none()
    );
    assert_eq!(
        db.get(v, "sales", "b")?.unwrap().values().unwrap()["paid"],
        Value::Boolean(false)
    );
    let query = |version, after: serde_json::Value| {
        from_value(
            json!({"version":version,"table":"sales","column":"price","lower":-10,"upper":10,"after":after,"limit":2,"join":{"column":"person","table":"people"}}),
        )
    };
    assert_eq!(db.range(&query(6, json!(null))?)?["next"], json!([2, "c"]));
    let page = db.range(&query(v, json!(null))?)?;
    assert_eq!(page["rows"][0]["joined"]["name"], "A");
    assert_eq!(page["next"], json!([-2, "b"]));
    let more = db.range(&query(v, page["next"].clone())?)?;
    assert_eq!(more["rows"].as_array().unwrap().len(), 1);
    assert_eq!(more["rows"][0]["key"], "d");
    assert!(more["rows"][0]["joined"].is_null());
    db.verify()?;
    let archive = dir.path().join("backup");
    let dest = dir.path().join("new");
    db.export(&archive)?;
    Database::restore(&archive, &dest)?;
    assert_eq!(Database::open(&dest)?.range(&query(v, json!(null))?)?, page);
    Ok(())
}
