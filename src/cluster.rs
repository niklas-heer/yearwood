//! Shared commit order lives in etcd. Local replicas apply only committed
//! facts. Each CLI invocation synchronizes before planning or serving a read.
use anyhow::{Context, Result, bail, ensure};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    io::{BufRead, BufReader, Write},
    path::Path,
    process::{Child, ChildStdout, Command, Stdio},
};
use yearwood::relational::{BranchRequest, Commit, Cursor, Database, Proposal, WriteRequest};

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
        let settings: Value = serde_json::from_slice(&std::fs::read(config)?)?;
        let objects = settings["shards"]
            .as_object()
            .context("missing shards")?
            .values()
            .any(|group| group.get("objects").is_some());
        let mut runtime = if objects {
            let mut uv = Command::new("uv");
            uv.args(["run", "--no-project", "--with", "boto3==1.44.23", "python"]);
            uv
        } else {
            Command::new("python3")
        };
        let mut child = runtime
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
    fn publish(
        &mut self,
        base: Option<Cursor>,
        commit: &Commit,
        receipt: Option<Value>,
    ) -> Result<bool> {
        self.call(json!({"op":"publish","base":base,"tip":commit.cursor()?,"commit":commit,"receipt":receipt}))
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
            ensure!(
                self.publish(base, &commit, None)?,
                "shard changed during seed"
            );
            cursor = commit.cursor()?;
            base = Some(cursor);
        }
        Ok(cursor)
    }
}

fn branch_operation(
    db: &mut Database,
    transport: &mut Transport,
    mut request: Value,
) -> Result<Value> {
    let identity = if request["op"] == "resume_replay" && request.get("id").is_none() {
        None
    } else {
        let id = request
            .as_object_mut()
            .context("missing request")?
            .remove("id")
            .and_then(|v| v.as_u64())
            .context("branch operation requires an unsigned id")?;
        let hash: [u8; 32] = Sha256::digest(serde_json::to_vec(&request)?).into();
        Some((id, hash))
    };
    let operation: BranchRequest = serde_json::from_value(request)?;
    for _ in 0..8 {
        // Read a receipt before reading the tip. If another client creates
        // it in between, the atomic publish will lose its comparison.
        let prior: Option<Value> = match identity {
            Some((id, _)) => transport.call(json!({"op":"branch_reply","id":id}))?,
            None => None,
        };
        let remote = transport.head()?;
        let local = transport.catch_up(db, remote)?;
        if let (Some((_, hash)), Some(receipt)) = (identity, prior) {
            ensure!(receipt["hash"] == json!(hash), "branch ID conflict");
            let cursor = serde_json::from_value(receipt["cursor"].clone())?;
            ensure!(
                db.confirmed(cursor)?,
                "branch receipt is ahead of the shard"
            );
            return Ok(receipt["reply"].clone());
        }
        let (reply, commit) = db.propose_branch(operation.clone(), local)?;
        let Some(commit) = commit else {
            return Ok(json!(reply));
        };
        let cursor = commit.cursor()?;
        let receipt =
            identity.map(|(id, hash)| json!({"id":id,"hash":hash,"reply":reply,"cursor":cursor}));
        if transport.publish(remote, &commit, receipt)? {
            db.apply_commit(commit)
                .context("shard committed, retry to refresh this replica")?;
            return Ok(json!(reply));
        }
    }
    bail!("shard changed repeatedly, retry the same request")
}

fn execute(db: &mut Database, transport: &mut Transport, mut request: Value) -> Result<Value> {
    let op = request
        .get("op")
        .and_then(Value::as_str)
        .context("expected operation")?;
    if op == "repartition" {
        return transport.call(request);
    }
    if op == "placement" {
        return transport.call(json!({"op":"placement"}));
    }
    if op == "seed" {
        return Ok(json!(transport.seed(db)?));
    }
    if matches!(op, "fork" | "start_replay" | "resume_replay") {
        return branch_operation(db, transport, request);
    }
    if op != "write_once" {
        ensure!(
            matches!(
                op,
                "head"
                    | "get"
                    | "schema"
                    | "select"
                    | "range"
                    | "view"
                    | "receipt"
                    | "at"
                    | "diff"
                    | "impact"
                    | "cursor"
            ),
            "write through write_once"
        );
        let remote = transport.head()?;
        transport.catch_up(db, remote)?;
        return crate::dispatch(db, &request);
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
                if transport.publish(remote, &commit, None)? {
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
    let request: Value = serde_json::from_str(input)?;
    let mut transport = Transport::connect(config, shard)?;
    if request["op"] == "bootstrap" {
        let target = transport.head()?.context("empty shard")?;
        let start = transport.bootstrap(0, path, target)?;
        let tip = transport.catch_up(&mut Database::open(path)?, Some(target))?;
        println!("{}", json!({"checkpoint":start,"cursor":tip}));
        return Ok(());
    }
    let mut db = Database::open(path)?;
    let result = if request["op"] == "checkpoint" {
        let remote = transport.head()?;
        let cursor = transport.catch_up(&mut db, remote)?;
        drop(db);
        transport.save_image(0, path, cursor)?
    } else {
        execute(&mut db, &mut transport, request)?
    };
    println!("{}", result);
    Ok(())
}

fn gateway(config: &str, shard: &str) -> Result<(Transport, String)> {
    let mut transport = Transport::connect(config, shard)?;
    let placement: Value = transport.call(json!({"op":"resolve"}))?;
    let group = placement["cluster_id"]
        .as_str()
        .context("missing cluster identity")?;
    Ok((transport, format!("{group}/{shard}")))
}

/// Hold one authenticated transport per service. Reconnect and verify the
/// original scope after a transport error. Only local operators can seed or
/// allocate tenants. Clients receive no coordinator credentials.
pub fn serve(config: String, shard: String, path: &Path, address: &str) -> Result<()> {
    ensure!(
        std::env::var_os("YEARWOOD_TLS_DIR").is_some(),
        "cluster service requires YEARWOOD_TLS_DIR"
    );
    let mut db = crate::service::open(path)?;
    db.replica_cursor()?;
    let (mut active, scope) = gateway(&config, &shard)?;
    let remote = active.head()?;
    active.catch_up(&mut db, remote)?;
    let mut session = Some(active);
    crate::service::serve_with(
        db,
        address,
        true,
        move |db, job| {
            let request = &job.request;
            let op = request["op"].as_str().context("missing operation")?;
            // This cache was verified against the configured scope at startup.
            // Immutable reads only need the coordinator for missing history.
            let historical = match op {
                "get" | "schema" | "select" | "range" | "at" | "receipt" | "view" => {
                    request["version"].as_i64()
                }
                "impact" => request["checkpoint"].as_i64(),
                "diff" => request["left"]
                    .as_i64()
                    .zip(request["right"].as_i64())
                    .map(|(a, b)| a.max(b)),
                _ => None,
            };
            if let Some(version) = historical {
                if version <= db.replica_cursor()?.0 {
                    return job.read(db);
                }
            } else {
                job.authorize(db)?;
            }
            match op {
                "identity" => return Ok(json!(scope)),
                "seed" | "placement" | "repartition" => bail!("operator operation"),
                _ => {}
            }
            let mut transport = match session.take() {
                Some(active) => active,
                None => {
                    let (active, bound) = gateway(&config, &shard)?;
                    ensure!(bound == scope, "cluster scope changed");
                    active
                }
            };
            let reply = if historical.is_some() {
                let remote = transport.head()?;
                transport.catch_up(db, remote)?;
                session = Some(transport);
                return job.read(db);
            } else if op == "changes" {
                let remote = transport.head()?;
                transport.catch_up(db, remote)?;
                crate::service::changes(
                    db,
                    serde_json::from_value(request["after"].clone())?,
                    serde_json::from_value(request["offset"].clone())?,
                    true,
                )?
            } else {
                execute(db, &mut transport, request.clone())?
            };
            session = Some(transport);
            Ok(reply)
        },
        |_| Ok(None),
    )
}

mod image;
mod partition;
mod recovery;
pub use partition::partition;
pub use recovery::{backup, restore};
