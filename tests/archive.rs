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
