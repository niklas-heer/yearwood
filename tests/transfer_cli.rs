#![cfg(feature = "sqlite")]
// Keep process spawning separate from native lock tests. A child can
// inherit an open file description between fork and exec.
use anyhow::{Result, ensure};
use std::{fs, process::Command};
use tempfile::tempdir;
use yearwood::{Policy, Request, paged::Paged};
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
