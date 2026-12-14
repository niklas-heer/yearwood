//! Shared commit order lives in etcd. Local replicas apply only committed
//! facts. Each CLI invocation synchronizes before planning or serving a read.
use anyhow::{Context, Result, bail, ensure};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Write},
    path::Path,
    process::{Child, ChildStdout, Command, Stdio},
};
use yearwood::relational::{Commit, Cursor, Database, Proposal, WriteRequest};

struct Transport {
    child: Child,
    reader: BufReader<ChildStdout>,
}
impl Drop for Transport {
    fn drop(&mut self) {
        drop(self.child.stdin.take());
        let _ = self.child.wait();
    }
}
impl Transport {
    fn connect(config: &str, shard: &str) -> Result<Self> {
        let mut child = Command::new("python3")
            .args([
                "-I",
                "-u",
                "-c",
                include_str!("../tools/cluster.py"),
                config,
                shard,
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .context("cluster transport requires Python 3")?;
        let reader = BufReader::new(child.stdout.take().context("missing transport output")?);
        Ok(Self { child, reader })
    }
    fn call<T: DeserializeOwned>(&mut self, request: Value) -> Result<T> {
        let input = self.child.stdin.as_mut().context("transport closed")?;
        serde_json::to_writer(&mut *input, &request)?;
        input.write_all(b"\n")?;
        input.flush()?;
        let mut line = String::new();
        ensure!(
            self.reader.read_line(&mut line)? > 0,
            "cluster unavailable, retry the same request if its outcome is uncertain"
        );
        Ok(serde_json::from_str(&line)?)
    }
    fn head(&mut self) -> Result<Option<Cursor>> {
        self.call(json!({"op":"head"}))
    }
    fn publish(&mut self, base: Option<Cursor>, commit: &Commit) -> Result<bool> {
        self.call(json!({"op":"publish","base":base,"tip":commit.cursor()?,"commit":commit}))
    }
    fn catch_up(&mut self, db: &mut Database, remote: Option<Cursor>) -> Result<Cursor> {
        let mut local = db.replica_cursor()?;
        let Some(target) = remote else {
            ensure!(local.0 == 0, "empty shard conflicts with nonempty replica");
            return Ok(local);
        };
        while local.0 < target.0 {
            let next: Commit = self.call(json!({"op":"next","after":local.0}))?;
            let cursor = next.cursor()?;
            ensure!(
                cursor.0 > local.0 && cursor.0 <= target.0,
                "invalid shard history"
            );
            db.apply_commit(next)?;
            local = cursor;
        }
        ensure!(local == target, "replica and shard histories diverged");
        Ok(local)
    }
    fn seed(&mut self, db: &Database) -> Result<Cursor> {
        let mut base = self.head()?;
        let mut cursor = base.unwrap_or(Database::genesis_cursor());
        while let Some(commit) = db.next_commit(cursor)? {
            ensure!(self.publish(base, &commit)?, "shard changed during seed");
            cursor = commit.cursor()?;
            base = Some(cursor);
        }
        Ok(cursor)
    }
}

fn execute(db: &mut Database, transport: &mut Transport, mut request: Value) -> Result<Value> {
    let op = request
        .get("op")
        .and_then(Value::as_str)
        .context("expected operation")?;
    if op == "seed" {
        return Ok(json!(transport.seed(db)?));
    }
    if op != "write_once" {
        ensure!(
            matches!(
                op,
                "head"
                    | "get"
                    | "schema"
                    | "select"
                    | "view"
                    | "receipt"
                    | "at"
                    | "diff"
                    | "impact"
            ),
            "write through write_once"
        );
        let remote = transport.head()?;
        transport.catch_up(db, remote)?;
        return crate::dispatch(db, &request.to_string());
    }
    request
        .as_object_mut()
        .context("expected request")?
        .remove("op");
    let batch: WriteRequest = serde_json::from_value(request)?;
    for _ in 0..8 {
        let remote = transport.head()?;
        let local = transport.catch_up(db, remote)?;
        match db.propose(&batch, local)? {
            Proposal::Existing(cursor) => return Ok(json!(cursor)),
            Proposal::New(commit) => {
                if transport.publish(remote, &commit)? {
                    let cursor = commit.cursor()?;
                    db.apply_commit(commit).context(
                        "shard committed, refresh local replica by retrying the same request",
                    )?;
                    return Ok(json!(cursor));
                }
            }
        }
    }
    bail!("shard changed repeatedly, retry the same request")
}

pub fn run(config: &str, shard: &str, path: &Path, input: &str) -> Result<()> {
    let mut db = Database::open(path)?;
    let mut transport = Transport::connect(config, shard)?;
    println!(
        "{}",
        execute(&mut db, &mut transport, serde_json::from_str(input)?)?
    );
    Ok(())
}
