#![cfg(feature = "disk")]
use anyhow::Result;
use std::fs;
use yearwood::relational::{Command::*, Database, ORIGINAL};
#[test]
fn restore_rebuilds_every_branch_and_index() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = |name: &str| dir.path().join(name);
    let mut db = Database::create(&path("source"))?;
    db.write(
        0,
        &[
            Show {
                id: 1,
                title: "Night".into(),
                capacity: 4,
            },
            Buyer {
                id: 1,
                name: "Ada".into(),
            },
        ],
    )?;
    let sale = Book {
        id: u64::MAX,
        show: 1,
        buyer: 1,
        quantity: 1,
    };
    db.write(
        0,
        &[
            sale.clone(),
            Book {
                id: 0,
                show: 1,
                buyer: 1,
                quantity: 2,
            },
        ],
    )?;
    let b = db.replay(3, 4, ORIGINAL)?;
    let tip = db.head(b)?;
    db.verify()?;
    db.export(&path("archive"))?;
    assert!(db.export(&path("archive")).is_err());
    Database::restore(&path("archive"), &path("copy"))?;
    let mut copy = Database::open(&path("copy"))?;
    assert_eq!(copy.view(4, 1, 1)?.sold, 1);
    assert_eq!(copy.view(tip, 1, 1)?.sold, 3);
    assert_eq!(copy.write(b, &[sale])?[0], db.at(3)?);
    copy.export(&path("again"))?;
    assert_eq!(fs::read(path("archive"))?, fs::read(path("again"))?);
    assert!(Database::restore(&path("archive"), &path("copy")).is_err());
    assert_eq!(copy.fork(4)?, tip + 1);
    drop(db);
    let corrupt = |step| -> Result<()> {
        let raw = redb::Database::open(path("source"))?;
        let tx = raw.begin_write()?;
        tx.open_table(redb::TableDefinition::<i64, i64>::new("heads"))?
            .insert(0, if step == 0 { 3 } else { 4 })?;
        if step == 1 {
            tx.open_table(redb::TableDefinition::<(i64, u8, u64, i64), ()>::new(
                "changes",
            ))?
            .remove((0, 6, u64::MAX, 3))?;
        }
        if step == 2 {
            tx.open_table(redb::TableDefinition::<i64, [u8; 32]>::new("commits"))?
                .insert(4, [0; 32])?;
        }
        tx.commit()?;
        Ok(())
    };
    for step in 0..2 {
        corrupt(step)?;
        assert!(Database::open(&path("source"))?.verify().is_err());
    }
    corrupt(2)?;
    let db = Database::open(&path("source"))?;
    assert!(db.export(&path("bad")).is_err());
    assert!(!path("bad").exists());
    Ok(())
}
#[test]
fn corrupt_truncated_and_extended_archives_never_publish() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = |name: &str| dir.path().join(name);
    let mut db = Database::create(&path("source"))?;
    db.fork(0)?;
    db.fork(1)?;
    db.export(&path("good"))?;
    let bytes = fs::read(path("good"))?;
    let check = |data: &[u8]| -> Result<()> {
        fs::write(path("damaged"), data)?;
        assert!(Database::restore(&path("damaged"), &path("restored")).is_err());
        assert!(!path("restored").exists());
        Ok(())
    };
    for i in [0, 4, bytes.len() / 2, bytes.len() - 64, bytes.len() - 1] {
        check(&bytes[..i])?;
        let mut changed = bytes.clone();
        changed[i] ^= 1;
        check(&changed)?;
    }
    check(&[&bytes[..], &[0]].concat())?;
    fs::write(path("restored-wal"), b"existing")?;
    assert!(Database::restore(&path("good"), &path("restored")).is_err());
    assert_eq!(fs::read(path("restored-wal"))?, b"existing");
    Ok(())
}

#[test]
fn replica_resumes_at_commit_boundaries_and_refuses_divergence() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = |name: &str| dir.path().join(name);
    let mut source = Database::create(&path("source"))?;
    let mut other = Database::create(&path("other"))?;
    Database::create_replica(&path("replica"))?;
    let mut replica = Database::open(&path("replica"))?;
    assert!(replica.fork(0).is_err());
    assert!(source.sync(&mut other).is_err());
    source.write(
        0,
        &[
            Show {
                id: 1,
                title: "Night".into(),
                capacity: 4,
            },
            Buyer {
                id: 1,
                name: "Ada".into(),
            },
        ],
    )?;
    let split = dir.path().join("split");
    Database::create_replica(&split)?;
    let mut split = Database::open(&split)?;
    other.fork(0)?;
    other.sync(&mut split)?;
    let err = source.sync(&mut split).unwrap_err();
    assert!(err.to_string().contains("history diverged"));
    assert_eq!(split.head(1)?, 1);
    assert_eq!(source.sync(&mut replica)?, 2);
    assert_eq!(source.sync(&mut replica)?, 0);
    assert!(other.sync(&mut replica).is_err());
    other.fork(1)?;
    assert!(other.sync(&mut replica).is_err());
    source.write(
        0,
        &[Book {
            id: 42,
            show: 1,
            buyer: 1,
            quantity: 1,
        }],
    )?;
    let b = source.replay(2, 3, ORIGINAL)?;
    replica.apply_commit(source.next_commit(replica.replica_cursor()?)?.unwrap())?;
    let mut bad = serde_json::to_value(source.next_commit(replica.replica_cursor()?)?.unwrap())?;
    bad["digest"] = serde_json::json!(vec![0; 32]);
    assert!(replica.apply_commit(serde_json::from_value(bad)?).is_err());
    drop(replica);
    let mut replica = Database::open(&path("replica"))?;
    assert_eq!(replica.head(0)?, 3);
    assert!(replica.at(b).is_err());
    assert_eq!(source.sync(&mut replica)?, 3);
    assert_eq!(source.sync(&mut replica)?, 0);
    assert_eq!(replica.head(b)?, 6);
    assert_eq!(replica.receipt(6, 42)?, source.receipt(6, 42)?);
    assert_eq!(replica.view(6, 1, 1)?, source.view(6, 1, 1)?);
    replica.verify()?;
    Ok(())
}

#[test]
fn feed_checks_the_prefix_and_rolls_back_a_changed_commit() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut source = Database::create(&dir.path().join("source"))?;
    let mut other = Database::create(&dir.path().join("other"))?;
    let path = dir.path().join("reader");
    Database::create_replica(&path)?;
    let mut reader = Database::open(&path)?;
    source.write(
        0,
        &[Buyer {
            id: 1,
            name: "Ada".into(),
        }],
    )?;
    other.write(
        0,
        &[Buyer {
            id: 1,
            name: "Sam".into(),
        }],
    )?;
    let start = reader.replica_cursor()?;
    let mut data = serde_json::to_value(source.next_commit(start)?.unwrap())?;
    data["records"][0]["command"]["name"] = "changed".into();
    assert!(reader.apply_commit(serde_json::from_value(data)?).is_err());
    assert_eq!(reader.replica_cursor()?, start);
    reader.apply_commit(source.next_commit(start)?.unwrap())?;
    let after = reader.replica_cursor()?;
    assert!(source.next_commit(after)?.is_none());
    assert!(other.next_commit(after).is_err());
    assert!(
        reader
            .apply_commit(source.next_commit(start)?.unwrap())
            .is_err()
    );
    assert_eq!(reader.replica_cursor()?, after);
    reader.verify()
}

#[test]
fn restored_history_crosses_flush_boundaries_and_rejects_late_damage() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = |name: &str| dir.path().join(name);
    let mut db = Database::create(&path("source"))?;
    let mut branch = 0;
    for id in 0..133 {
        if id == 126 {
            branch = db.fork(db.head(0)?)?;
        }
        db.write(
            branch,
            &[Buyer {
                id,
                name: "Ada".into(),
            }],
        )?;
    }
    let archive = path("history");
    db.export(&archive)?;
    let dest = path("rebuilt");
    Database::restore(&archive, &dest)?;
    let restored = Database::open(&dest)?;
    assert_eq!(restored.cursor()?, db.cursor()?);
    restored.export(&path("roundtrip"))?;
    let mut bytes = fs::read(&archive)?;
    assert_eq!(bytes, fs::read(path("roundtrip"))?);
    bytes.pop();
    fs::write(&archive, bytes)?;
    assert!(Database::restore(&archive, &path("incomplete")).is_err());
    assert!(!path("incomplete").exists());
    Ok(())
}
