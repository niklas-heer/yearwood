#![cfg(feature = "disk")]
use anyhow::Result;
use serde_json::{from_value, json, to_value};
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
    assert_eq!(
        to_value(db.range(&query(6, json!(null))?)?.next)?,
        json!([2, "c"])
    );
    let page = db.range(&query(v, json!(null))?)?;
    assert_eq!(
        page.rows[0].joined.as_ref().unwrap()["name"],
        Value::Text("A".into())
    );
    assert_eq!(page.next, Some((Value::Integer(-2), "b".into())));
    let more = db.range(&query(v, to_value(&page.next)?)?)?;
    assert_eq!(more.rows.len(), 1);
    assert_eq!(more.rows[0].key, "d");
    assert!(more.rows[0].joined.is_none());
    db.verify()?;
    let archive = dir.path().join("backup");
    let dest = dir.path().join("new");
    db.export(&archive)?;
    Database::restore(&archive, &dest)?;
    assert_eq!(Database::open(&dest)?.range(&query(v, json!(null))?)?, page);
    Ok(())
}

#[test]
fn ordered_pages_match_a_sorted_model_through_nested_forks() -> Result<()> {
    use std::collections::BTreeMap;
    use yearwood::relational::RangeQuery;
    let dir = tempfile::tempdir()?;
    let mut db = Database::create(&dir.path().join("index"))?;
    let schema = json!({"columns":{"n":"integer"},"indexes":["n"]});
    db.write(
        0,
        &[from_value(
            json!({"op":"create_table","table":"t","schema":schema}),
        )?],
    )?;
    let mut model = BTreeMap::new();
    let mut branch = 0;
    for round in 0..5 {
        let mut changes = vec![];
        if round == 1 {
            changes.push(from_value(
                json!({"op":"alter_table","table":"t","schema":schema}),
            )?);
        }
        for i in 0..101 {
            if round > 0 && (i + round) % 3 == 0 {
                continue;
            }
            let key = format!("item-{i}");
            if round > 0 && i % 5 == 0 && model.remove(&key).is_some() {
                changes.push(Command::Delete {
                    table: "t".into(),
                    key,
                });
                continue;
            }
            let n = match i {
                0 => i64::MIN,
                100 => i64::MAX,
                _ => (i * 31 + round) % 11 - 5,
            };
            model.insert(key.clone(), n);
            changes.push(from_value(
                json!({"op":"put","table":"t","key":key,"values":{"n":n}}),
            )?);
        }
        db.write(branch, &changes)?;
        let version = db.head(branch)?;
        let mut expected: Vec<_> = model.iter().map(|(key, n)| (*n, key.clone())).collect();
        expected.sort();
        let mut query = RangeQuery {
            version,
            table: "t".into(),
            column: "n".into(),
            lower: Value::Integer(i64::MIN),
            upper: Value::Integer(i64::MAX),
            limit: Some(7),
            join: None,
            after: None,
        };
        let mut actual = vec![];
        loop {
            let page = db.range(&query)?;
            for row in page.rows {
                let Value::Integer(n) = row.values["n"] else {
                    unreachable!()
                };
                actual.push((n, row.key));
            }
            assert!(actual.len() <= expected.len());
            if page.next.is_none() {
                break;
            }
            query.after = page.next;
        }
        assert_eq!(actual, expected);
        branch = db.fork(version)?;
    }
    db.verify()
}

#[test]
fn repeated_postings_use_the_visible_value_on_each_branch() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = Database::create(&dir.path().join("hot"))?;
    db.write(0, &[from_value(json!({"op":"create_table","table":"history","schema":{"columns":{"n":"integer"},"indexes":["n"]}}))?])?;
    let put = |key: &str, n: i64| {
        from_value::<Command>(json!({"op":"put","table":"history","key":key,"values":{"n":n}}))
    };
    db.write(0, &vec![put("a", -1)?; 300])?;
    db.write(0, &[put("b", 0)?, put("c", 1)?])?;
    let base = db.head(0)?;
    let fork = db.fork(base)?;
    db.write(fork, &[put("a", 9)?, put("d", -2)?, put("a", 2)?])?;
    for (version, first, second) in [(base, "a", "b"), (db.head(fork)?, "d", "b")] {
        let mut query: yearwood::relational::RangeQuery = from_value(
            json!({"version":version,"table":"history","column":"n","lower":-3,"upper":9,"limit":1}),
        )?;
        let page = db.range(&query)?;
        assert_eq!(page.rows[0].key, first);
        query.after = page.next;
        assert_eq!(db.range(&query)?.rows[0].key, second);
        let filter = from_value(json!({"column":"n","value":-1}))?;
        assert_eq!(
            db.select(version, "history", Some(&filter), "", 10)?
                .rows
                .len(),
            usize::from(version == base)
        );
    }
    db.verify()
}
