#![cfg(feature = "sqlite")]
use anyhow::{Result, bail};
use rusqlite::Connection;
use tempfile::tempdir;
use yearwood::{Policy::Fixed, Request, paged::Paged};

fn ticket(id: u64, buyer: u8) -> Request {
    Request {
        id,
        buyer,
        quantity: 1,
    }
}

#[test]
fn root_rollback_and_lazy_damage_detection() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("tickets");
    let mut db = Paged::file(&path, true)?;
    db.index_requests()?;
    let failed: Result<()> = db.write(|b| {
        for id in 1..=200 {
            b.book(0, ticket(id, 1), Fixed)?;
        }
        bail!("abort after two full blocks")
    });
    assert!(failed.is_err());
    assert_eq!(db.last()?, 0);
    assert_eq!(db.head(0)?, 0);
    assert!(db.at(1).is_err());
    db.write(|b| {
        for id in 1..=200 {
            assert_eq!(b.book(0, ticket(id, 2), Fixed)?, id as i64);
        }
        Ok(())
    })?;
    drop(db);
    Connection::open(&path)?.execute(
        "UPDATE blocks SET data=zeroblob(length(data)) WHERE first=1",
        [],
    )?;
    let db = Paged::file(&path, false)?;
    assert_eq!(db.at(db.head(0)?)?.high, 200);
    assert!(db.at(1).is_err());
    assert!(db.scan(|_, _| Ok(())).is_err());
    Ok(())
}

#[test]
fn inherited_requests_stop_at_fork() -> Result<()> {
    for indexed in [false, true] {
        let dir = tempdir()?;
        let path = dir.path().join("tickets");
        let mut db = Paged::file(&path, true)?;
        db.write(|b| {
            for id in 1..=300 {
                b.book(0, ticket(id, 0), Fixed)?;
            }
            Ok(())
        })?;
        if indexed {
            db.index_requests()?;
        }
        drop(db);
        let mut db = Paged::file(&path, false)?;
        let branch = db.write(|b| {
            let mut branch = b.fork(150)?;
            for _ in 0..1000 {
                branch = b.fork(branch)?;
            }
            assert_eq!(b.book(branch, ticket(150, 0), Fixed)?, 150);
            let v = b.book(branch, ticket(151, 1), Fixed)?;
            assert_eq!(v, branch + 1);
            let sibling = b.fork(150)?;
            assert_eq!(b.book(sibling, ticket(151, 2), Fixed)?, sibling + 1);
            assert_eq!(b.book(branch, ticket(151, 1), Fixed)?, v);
            Ok(branch)
        })?;
        assert!(db.write(|b| b.book(branch, ticket(150, 3), Fixed)).is_err());
        assert_eq!(
            db.write(|b| b.book(branch, ticket(151, 1), Fixed))?,
            branch + 1
        );
        assert_eq!(db.head(0)?, 300);
    }
    Ok(())
}

#[test]
fn indexed_out_of_order_ids_survive_reopen() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("tickets");
    let mut db = Paged::file(&path, true)?;
    db.index_requests()?;
    let keys = (0..10000u64)
        .map(|i| i.wrapping_mul(6364136223846793005))
        .chain([u64::MAX - 1, u64::MAX])
        .collect::<Vec<_>>();
    db.write(|b| {
        for (i, &id) in keys.iter().enumerate() {
            assert_eq!(b.book(0, ticket(id, 0), Fixed)?, i as i64 + 1);
        }
        Ok(())
    })?;
    drop(db);
    let mut db = Paged::file(&path, false)?;
    db.write(|b| {
        for (i, &id) in keys.iter().enumerate().rev() {
            assert_eq!(b.book(0, ticket(id, 0), Fixed)?, i as i64 + 1);
        }
        Ok(())
    })?;
    assert_eq!(db.last()?, keys.len() as i64);
    Ok(())
}
