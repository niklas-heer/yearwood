//! Publish only closed, verified replicas. A cold client downloads into a
//! private file, validates the cursor and links it in place without overwrite.
use super::*;
use std::fs::{File, hard_link};
use std::io::copy;

fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

impl Transport {
    pub(super) fn save_image(&mut self, part: usize, file: &Path, cursor: Cursor) -> Result<Value> {
        ensure!(cursor.0 > 0, "empty replica");
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("verified");
        {
            let mut input = File::open(file)?;
            input.try_lock().context("replica is busy")?;
            copy(&mut input, &mut File::create_new(&path)?)?;
        }
        let db = Database::open(&path)?;
        ensure!(
            db.replica_cursor()? == cursor,
            "replica changed during checkpoint"
        );
        db.verify()?;
        drop(db);
        self.call(json!({"op":"save_image","part":part,"path":path,"cursor":cursor}))
    }

    pub(super) fn bootstrap(&mut self, part: usize, file: &Path, target: Cursor) -> Result<Cursor> {
        ensure!(!file.try_exists()?, "destination already exists");
        let dir = tempfile::tempdir_in(parent(file))?;
        let path = dir.path().join("replica");
        let image: Option<Cursor> =
            self.call(json!({"op":"load_image","part":part,"path":path}))?;
        let cursor = match image {
            None => {
                Database::create_replica(&path)?;
                Database::genesis_cursor()
            }
            Some(cursor) => {
                ensure!(
                    cursor.0 > 0
                        && cursor.0 <= target.0
                        && (cursor.0 != target.0 || cursor == target),
                    "checkpoint outside requested history"
                );
                ensure!(
                    Database::open(&path)?.replica_cursor()? == cursor,
                    "wrong checkpoint cursor"
                );
                cursor
            }
        };
        File::open(&path)?.sync_all()?;
        hard_link(&path, file)?;
        #[cfg(unix)]
        File::open(parent(file))?.sync_all()?;
        Ok(cursor)
    }
}
