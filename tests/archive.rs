#![cfg(feature = "sqlite")]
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
    let conn = rusqlite::Connection::open(path("source"))?;
    conn.execute("UPDATE heads SET tip=3 WHERE b=0", [])?;
    assert!(db.verify().is_err());
    conn.execute("UPDATE heads SET tip=4 WHERE b=0", [])?;
    conn.execute("DELETE FROM changes WHERE v=3", [])?;
    assert!(db.verify().is_err());
    conn.execute("UPDATE commits SET digest=zeroblob(32) WHERE tip=4", [])?;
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
    let conn = rusqlite::Connection::open(path("replica"))?;
    conn.execute_batch("CREATE TRIGGER stop BEFORE INSERT ON facts WHEN NEW.v=6 BEGIN SELECT RAISE(ABORT,'interrupted'); END;")?;
    assert!(source.sync(&mut replica).is_err());
    drop(replica);
    conn.execute_batch("DROP TRIGGER stop")?;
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
