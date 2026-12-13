#![cfg(feature = "sqlite")]

use anyhow::{Result, ensure};
use rusqlite::Connection;
use std::{fs, process::Command};
use tempfile::tempdir;
use yearwood::{
    Db, Policy, Request, Rules,
    paged::{self, Paged},
    storage::Log,
};

#[test]
fn cli_round_trip_preserves_the_original_and_its_fork() -> Result<()> {
    let dir = tempdir()?;
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_yearwood"))
            .current_dir(dir.path())
            .args(args)
            .output()
    };
    for args in [
        ["demo", "show.yw", "915"],
        ["to-sqlite", "show.yw", "show.db"],
        ["to-log", "show.db", "copy.yw"],
    ] {
        let result = run(&args)?;
        ensure!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
    }
    let bytes = fs::read(dir.path().join("show.yw"))?;
    assert_eq!(fs::read(dir.path().join("copy.yw"))?, bytes);
    assert!(!run(&["to-log", "show.db", "show.yw"])?.status.success());
    assert_eq!(fs::read(dir.path().join("show.yw"))?, bytes);
    let mut db = Paged::file(&dir.path().join("show.db"), false)?;
    let group = Request {
        id: 2,
        buyer: 0,
        quantity: 2,
    };
    db.write(|b| {
        assert_eq!(b.book(0, group, Policy::Fixed)?, 2);
        assert_eq!(b.book(7, group, Policy::Original)?, 8);
        Ok(())
    })?;
    assert_eq!(db.last()?, 12);
    Ok(())
}

#[test]
fn writes_continue_across_both_formats() -> Result<()> {
    let dir = tempdir()?;
    let a = dir.path().join("a.db");
    let b = dir.path().join("b.yw");
    let c = dir.path().join("c.db");
    let mut db = Paged::file(&a, true)?;
    db.write(|batch| {
        for id in 1..=1100 {
            batch.book(
                0,
                Request {
                    id,
                    buyer: 0,
                    quantity: 1,
                },
                Policy::Fixed,
            )?;
        }
        Ok(())
    })?;
    // The writer is still open, so a transfer must see committed WAL data.
    paged::to_log(&a, &b)?;
    let mut log = Db::stream(Log::file(&b, false)?)?;
    assert_eq!(log.head(0)?, 1100);
    let fork = log.fork(1)?;
    let request = Request {
        id: 2,
        buyer: 1,
        quantity: 1,
    };
    let sale = log.book(fork, request, Policy::Fixed, &mut Rules::bundled()?)?;
    drop(log);
    paged::to_sqlite(&b, &c)?;
    let mut copied = Paged::file(&c, false)?;
    assert_eq!(copied.head(0)?, 1100);
    assert_eq!(copied.head(fork as i64)?, sale as i64);
    assert_eq!(
        copied.write(|batch| batch.book(fork as i64, request, Policy::Fixed))?,
        sale as i64
    );
    let next = Request {
        id: 3,
        buyer: 2,
        quantity: 1,
    };
    let v = copied.write(|batch| batch.book(fork as i64, next, Policy::Fixed))?;
    assert_eq!(copied.at(v)?.seats.0, [1, 1, 1, 0]);
    assert_eq!(db.last()?, 1100);
    Ok(())
}

#[test]
fn partial_log_and_inconsistent_branch_heads_leave_no_output() -> Result<()> {
    let dir = tempdir()?;
    let log = dir.path().join("bad.yw");
    let db = dir.path().join("bad.db");
    let dest = dir.path().join("unused");
    let mut native = Db::create(Log::file(&log, true)?)?;
    native.fork(0)?;
    drop(native);
    let file = fs::OpenOptions::new().write(true).open(&log)?;
    file.set_len(file.metadata()?.len() - 1)?;
    drop(file);
    let before = fs::read(&log)?;
    assert!(paged::to_sqlite(&log, &dest).is_err());
    assert!(!dest.exists());
    assert_eq!(fs::read(&log)?, before);
    Paged::file(&db, true)?.write(|batch| batch.fork(0))?;
    Connection::open(&db)?.execute("UPDATE heads SET tip=0 WHERE branch=1", [])?;
    assert!(paged::to_log(&db, &dest).is_err());
    assert!(!dest.exists());
    Ok(())
}
