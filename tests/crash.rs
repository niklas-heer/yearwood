use anyhow::{Context, Result, ensure};
use std::{
    fs::File,
    io::{BufRead, BufReader, Write},
    process::{Command, Stdio},
};
use yearwood::{
    Db, Policy, Request, Seats,
    storage::{Disk, Log},
};
const FIRST: Request = Request {
    id: 1,
    buyer: 0,
    quantity: 1,
};
const GROUP: Request = Request {
    id: 2,
    buyer: 0,
    quantity: 2,
};

// The parent kills this process while the production commit is in flight.
struct StopDisk {
    disk: File,
    partial: bool,
}
impl Disk for StopDisk {
    fn contents(&mut self) -> Result<Vec<u8>> {
        self.disk.contents()
    }
    fn truncate(&mut self, len: usize) -> Result<()> {
        self.disk.truncate(len)
    }
    fn append_sync(&mut self, data: &[u8]) -> Result<()> {
        if self.partial {
            self.disk.append_sync(&data[..data.len() / 2])?;
        } else {
            self.disk.append_sync(data)?;
        }
        println!("READY");
        std::io::stdout().flush()?;
        // Closing the parent pipe also releases the child on an early test failure.
        let mut input = String::new();
        std::io::stdin().read_line(&mut input)?;
        anyhow::bail!("expected parent kill")
    }
}
#[test]
fn kill_and_retry() -> Result<()> {
    let purchase = Request { buyer: 1, ..GROUP };
    const KEY: &str = "YEARWOOD_TEST_CHILD";
    if let Some(mode) = std::env::var_os(KEY) {
        let disk = Log::file("show.db".as_ref(), false)?.0;
        let mut db = Db::open(Log(StopDisk {
            disk,
            partial: mode == "partial",
        }))?;
        let mut rules = db.rules()?;
        db.book(0, purchase, Policy::Fixed, &mut rules)?;
        anyhow::bail!("child returned");
    }
    for mode in ["partial", "synced"] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("show.db");
        let mut db = Db::create(Log::file(&path, true)?)?;
        let mut rules = db.rules()?;
        db.book(0, FIRST, Policy::Fixed, &mut rules)?;
        drop(db);
        let mut child = Command::new(std::env::current_exe()?)
            .args(["--exact", "kill_and_retry", "--nocapture"])
            .current_dir(dir.path())
            .env(KEY, mode)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let output = BufReader::new(child.stdout.take().context("missing child output")?);
        let mut ready = false;
        for line in output.lines() {
            if line?.contains("READY") {
                ready = true;
                break;
            }
        }
        ensure!(ready, "child exited early");
        child.kill()?;
        assert!(!child.wait()?.success());
        let mut db = Db::open(Log::file(&path, false)?)?;
        assert_eq!(db.head(0)?, if mode == "partial" { 1 } else { 2 });
        assert_eq!(db.book(0, purchase, Policy::Fixed, &mut rules)?, 2);
        assert_eq!(db.head(0)?, 2);
        assert_eq!(db.at(2)?.seats, Seats([1, 2, 0, 0]));
        drop(db);
        let db = Db::open(Log::file(&path, false)?)?;
        assert_eq!(db.history(2, 0)?.len(), 2);
    }
    Ok(())
}
