//! Offline transfers for the two bundled ticket rules. Both directions compare
//! every logical version with the native model before publishing a new file.
use super::{Id, Paged};
use crate::{
    Catalog, Db, Event, Snapshot,
    storage::{Log, frame},
};
use anyhow::{Context, Result, ensure};
use std::{
    fs::{self, File},
    io::{BufWriter, Write},
    path::Path,
};

type Native = Db<Log<File>>;

fn native(path: &Path) -> Result<Native> {
    let file = File::open(path)?;
    file.try_lock_shared()?;
    let db = Db::stream(Log(file))?;
    ensure!(
        db.catalog == Catalog::default() && db.revisions.is_empty(),
        "transfer requires the two bundled rules"
    );
    Ok(db)
}

fn compare(log: &Native, db: &Paged) -> Result<()> {
    ensure!(
        usize::try_from(db.last()?)? == log.versions.len() - 1,
        "version count mismatch"
    );
    db.scan(|id, entry| {
        let expected = log.at(id.try_into()?)?;
        let actual = Snapshot {
            branch: entry.branch.try_into()?,
            parent: entry.parent.try_into()?,
            seats: entry.seats,
            receipt: entry.receipt,
        };
        ensure!(actual == expected, "version {id} differs");
        Ok(())
    })?;
    let mut count = 0;
    db.scan_heads(|branch, tip| {
        ensure!(
            log.head(branch.try_into()?)? == usize::try_from(tip)?,
            "wrong head for branch {branch}"
        );
        count += 1;
        Ok(())
    })?;
    ensure!(count == log.heads.len(), "missing branch");
    Ok(())
}

// Keep incomplete files private. A hard link publishes a single closed file
// without replacing a destination that appeared while we were working.
pub(crate) fn publish(dest: &Path, build: impl FnOnce(&Path) -> Result<()>) -> Result<()> {
    ensure!(!dest.try_exists()?, "destination already exists");
    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let dir = tempfile::tempdir_in(parent)?;
    let temp = dir.path().join("transfer");
    build(&temp)?;
    for suffix in ["-wal", "-shm", "-journal"] {
        ensure!(
            !dir.path().join(format!("transfer{suffix}")).try_exists()?,
            "unfinished SQLite checkpoint"
        );
        let mut name = dest.as_os_str().to_owned();
        name.push(suffix);
        ensure!(
            !Path::new(&name).try_exists()?,
            "destination has a SQLite sidecar"
        );
    }
    File::open(&temp)?.sync_all()?;
    fs::hard_link(temp, dest).context("cannot publish new file")?;
    Ok(())
}

/// Replay a complete native log into a new SQLite file. Refuse to publish
/// the result if running the bundled rules changes even one decision.
pub fn to_sqlite(source: &Path, dest: &Path) -> Result<()> {
    let log = native(source)?;
    publish(dest, |path| {
        let mut db = Paged::file(path, true)?;
        db.index_requests()?;
        for chunk in log.versions[1..].chunks(1024) {
            db.write(|b| {
                for s in chunk {
                    if let Some(r) = s.receipt {
                        b.book(Id::try_from(s.branch)?, r.request, r.policy)?;
                    } else {
                        b.fork(Id::try_from(s.parent)?)?;
                    }
                }
                Ok(())
            })?;
        }
        drop(db);
        compare(&log, &Paged::file(path, false)?)
    })
}

/// Copy a consistent SQLite snapshot into a native log of facts. No historical
/// decision is executed again during export.
pub fn to_log(source: &Path, dest: &Path) -> Result<()> {
    let db = Paged::read_only(source)?;
    publish(dest, |path| {
        let mut out = BufWriter::new(File::create_new(path)?);
        out.write_all(&frame(0, &serde_json::to_vec(&Catalog::default())?)?)?;
        db.scan(|id, entry| {
            let event = match entry.receipt {
                Some(receipt) => Event::Book {
                    branch: entry.branch.try_into()?,
                    receipt,
                },
                None => Event::Fork {
                    from: entry.parent.try_into()?,
                },
            };
            out.write_all(&frame(id.try_into()?, &serde_json::to_vec(&event)?)?)?;
            Ok(())
        })?;
        out.flush()?;
        drop(out);
        compare(&native(path)?, &db)
    })
}
