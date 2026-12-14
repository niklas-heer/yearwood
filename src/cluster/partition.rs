//! Independent storage groups stage immutable payloads. One directory CAS
//! publishes the complete set of cursors and the global retry receipt.
use super::*;
mod resize;
use std::collections::BTreeMap;
use yearwood::relational::Command as Action;

fn catch_up(
    t: &mut Transport,
    cache: &Path,
    part: usize,
    base: &Value,
    count: usize,
) -> Result<Database> {
    let file = cache.join(format!("{part}.db"));
    let target = serde_json::from_value::<Option<Cursor>>(base["tip"].clone())?
        .unwrap_or(Database::genesis_cursor());
    if !file.try_exists()? {
        t.bootstrap(part, &file, target)?;
    }
    let mut db = Database::open_with(
        &file,
        DatabaseOptions {
            cache_bytes: (64 * 1024 * 1024 / count).min(DatabaseOptions::default().cache_bytes),
            ..DatabaseOptions::default()
        },
    )?;
    let mut cursor = db.replica_cursor()?;
    while cursor.0 < target.0 {
        let commit: Commit =
            t.call(json!({"op":"next","part":part,"home":base["home"],"after":cursor.0}))?;
        let next = commit.cursor()?;
        ensure!(
            cursor.0 < next.0 && next.0 <= target.0,
            "invalid partition commit"
        );
        db.apply_commit(commit)?;
        cursor = next;
    }
    ensure!(cursor == target, "partition cache diverged");
    Ok(db)
}

use serde::{Deserialize, Serialize};
use yearwood::relational::{BranchReply, DatabaseOptions, Version};

#[derive(Deserialize, Serialize)]
struct Branch {
    id: u64,
    local: Vec<Version>,
    ready: bool,
    replay: bool,
}

struct Plan<'a> {
    t: &'a mut Transport,
    cache: &'a Path,
    bases: Vec<Value>,
    branch: Branch,
}

impl Plan<'_> {
    fn db(&mut self, part: usize) -> Result<Database> {
        catch_up(
            self.t,
            self.cache,
            part,
            &self.bases[part],
            self.bases.len(),
        )
    }
    fn heads(&mut self) -> Result<Vec<Cursor>> {
        (0..self.bases.len())
            .map(|i| self.db(i)?.branch_cursor(self.branch.local[i]))
            .collect()
    }
    fn pin(&mut self, id: u64) -> Result<Vec<Cursor>> {
        let points: Vec<Cursor> = self.t.call(json!({"op":"pin","id":id}))?;
        ensure!(points.len() == self.bases.len(), "wrong snapshot length");
        Ok(points)
    }

    fn scan(&mut self, q: &Value) -> Result<Value> {
        let table = q["table"].as_str().context("missing table")?;
        let limit = serde_json::from_value::<Option<usize>>(q["limit"].clone())?.unwrap_or(50);
        ensure!((1..=256).contains(&limit), "limit must be 1 to 256");
        let mut snapshot: Vec<Cursor> = match (q.get("at"), q.get("snapshot")) {
            (Some(id), None) => self.pin(id.as_u64().context("invalid pin ID")?)?,
            (None, Some(token)) => serde_json::from_value(token.clone())?,
            (None, None) => Vec::new(),
            _ => bail!("supply either a pin ID or snapshot"),
        };
        let pinned = q.get("snapshot").is_some() || q.get("at").is_some();
        let n = self.bases.len();
        ensure!(!pinned || snapshot.len() == n, "invalid scan snapshot");
        let mut rows = BTreeMap::new();
        let mut more = false;
        for i in 0..n {
            let db = self.db(i)?;
            let branch = self.branch.local[i];
            if !pinned {
                snapshot.push(db.branch_cursor(branch)?);
            }
            let cursor = snapshot[i];
            check_branch(&db, cursor, branch)?;
            let page = db.select(
                cursor.0,
                table,
                None,
                q["after"].as_str().unwrap_or(""),
                limit,
            )?;
            more |= page.next.is_some();
            for row in page.rows {
                let (key, values) = match row.command {
                    Some(Action::Put { key, values, .. }) => (key, values),
                    Some(Action::Applied { call, values, .. }) => (call.target.key, values),
                    _ => bail!("expected a partitioned row"),
                };
                ensure!(Database::partition_for(&key, n)? == i, "misplaced row");
                rows.insert(key, values);
                if rows.len() > limit {
                    more = true;
                    rows.pop_last();
                }
            }
        }
        let next = if more {
            rows.last_key_value().map(|(k, _)| k.clone())
        } else {
            None
        };
        Ok(json!({"rows":rows,"next":next,"snapshot":snapshot}))
    }

    fn replicas(&mut self) -> Result<Vec<Database>> {
        (0..self.bases.len()).map(|i| self.db(i)).collect()
    }

    fn transact(&mut self, q: &Value, id: u64) -> Result<Vec<Value>> {
        let expected: Vec<Version> = serde_json::from_value(q["expected"].clone())?;
        let actions = serde_json::from_value(q["commands"].clone())?;
        let commits = Database::propose_partitions(
            &self.replicas()?,
            &self.branch.local,
            &expected,
            id,
            actions,
        )?;
        let mut parts = vec![];
        for (i, commit) in commits.into_iter().enumerate() {
            if let Some(commit) = commit {
                parts.push(
                    json!({"part":i,"base":self.bases[i],"tip":commit.cursor()?,"commit":commit}),
                );
            }
        }
        Ok(parts)
    }

    fn branch_op(&mut self, q: &Value, id: u64, publish: &mut Value) -> Result<Vec<Value>> {
        let resume = q["op"] == "resume_replay";
        let replay = q["op"] != "fork";
        let mut descriptor = Branch {
            id,
            local: vec![],
            ready: true,
            replay,
        };
        if resume {
            ensure!(
                self.branch.replay && !self.branch.ready,
                "expected an unfinished replay"
            );
            descriptor.id = self.branch.id;
            publish["previous"] = json!(self.branch);
        } else {
            ensure!(id != 0, "branch zero is reserved");
        }
        let from = if resume {
            vec![]
        } else {
            self.pin(q["from"].as_u64().context("missing base pin")?)?
        };
        let tip = if q["op"] == "start_replay" {
            self.pin(q["tip"].as_u64().context("missing tip pin")?)?
        } else {
            vec![]
        };
        let mut parts = vec![];
        let mut progress = vec![];
        let proposals = if resume {
            let limit = serde_json::from_value::<Option<usize>>(q["limit"].clone())?.unwrap_or(256);
            publish["guard"] = json!(self.bases);
            Database::propose_partition_replay(&self.replicas()?, &self.branch.local, id, limit)?
                .into_iter()
                .map(|(p, commit)| (BranchReply::Replay(p), commit))
                .collect::<Vec<_>>()
        } else {
            let mut proposals = Vec::new();
            for i in 0..self.bases.len() {
                let db = self.db(i)?;
                check_pin(&db, from[i])?;
                let request = if replay {
                    check_pin(&db, tip[i])?;
                    BranchRequest::StartReplay {
                        from: from[i].0,
                        tip: tip[i].0,
                        replacement: serde_json::from_value(q["replacement"].clone())?,
                    }
                } else {
                    BranchRequest::Fork { from: from[i].0 }
                };
                proposals.push(db.propose_branch(request, db.replica_cursor()?)?);
            }
            proposals
        };
        for (i, (reply, commit)) in proposals.into_iter().enumerate() {
            let local = match &reply {
                BranchReply::Fork(branch) => *branch,
                BranchReply::Replay(p) => {
                    descriptor.ready &= p.through == p.tip;
                    p.branch
                }
            };
            descriptor.local.push(local);
            progress.push(reply);
            if let Some(commit) = commit {
                parts.push(
                    json!({"part":i,"base":self.bases[i],"tip":commit.cursor()?,"commit":commit}),
                );
            }
        }
        publish["reply"] =
            json!({"branch":descriptor.id,"ready":descriptor.ready,"partitions":progress});
        publish["descriptor"] = json!(descriptor);
        Ok(parts)
    }
}

fn check_branch(db: &Database, cursor: Cursor, branch: Version) -> Result<()> {
    check_pin(db, cursor)?;
    let owner = if cursor.0 == 0 {
        0
    } else {
        db.at(cursor.0)?.branch
    };
    ensure!(owner == branch, "wrong snapshot branch");
    Ok(())
}

fn check_pin(db: &Database, cursor: Cursor) -> Result<()> {
    ensure!(
        cursor == Database::genesis_cursor() || db.confirmed(cursor)?,
        "snapshot is ahead of the partition"
    );
    Ok(())
}

pub fn partition(config: &str, name: &str, cache: &Path, input: &str) -> Result<Value> {
    let q: Value = serde_json::from_str(input)?;
    let op = q["op"].as_str().context("missing partition operation")?;
    let mut t = Transport::connect(config, &format!("+{name}"))?;
    if matches!(op, "create" | "state" | "rebalance" | "repartition") {
        return t.call(q);
    }
    let mut publish = Value::Null;
    let id = if matches!(
        op,
        "transact" | "pin" | "fork" | "start_replay" | "resume_replay" | "resize"
    ) {
        let id = q["id"].as_u64().context("missing transaction id")?;
        let hash: [u8; 32] = Sha256::digest(serde_json::to_vec(&q)?).into();
        let prior: Option<Value> = t.call(json!({"op":"receipt","id":id,"hash":hash}))?;
        if let Some(result) = prior {
            return Ok(result);
        }
        publish = json!({"op":"publish","kind":op,"id":id,"hash":hash});
        id
    } else {
        0
    };
    let alias = match q.get("branch") {
        None => 0,
        Some(b) => b.as_u64().context("invalid branch")?,
    };
    // Resolve the visibility flag before the tips. Once ready, a replay
    // remains ready. Unfinished replay results must never leak across pages.
    let descriptor = if alias == 0 {
        None
    } else {
        Some(t.call::<Branch>(json!({"op":"branch","id":alias}))?)
    };
    let bases: Vec<Value> = t.call(json!({"op":"state"}))?;
    let n = bases.len();
    let branch = descriptor.unwrap_or(Branch {
        id: 0,
        local: vec![0; n],
        ready: true,
        replay: false,
    });
    ensure!(
        branch.id == alias && branch.local.len() == n,
        "invalid branch descriptor"
    );
    ensure!(
        branch.ready || op == "resume_replay",
        "replay is incomplete"
    );
    let mut cache = cache.join(name);
    if let Some(layout) = bases[0].get("layout") {
        let generation = layout.as_str().context("missing layout")?;
        ensure!(
            generation.len() == 32 && generation.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid layout"
        );
        if op == "transact" {
            ensure!(
                q.get("layout") == Some(layout),
                "supply the current layout from state"
            );
        }
        cache.push(generation);
    }
    std::fs::create_dir_all(&cache)?;
    let mut plan = Plan {
        t: &mut t,
        cache: &cache,
        bases,
        branch,
    };
    let parts = match op {
        "resize" => {
            ensure!(alias == 0, "resize the database from branch zero");
            return resize::resize(&mut plan, &q, id, &publish["hash"]);
        }
        "checkpoint" => {
            let mut images = vec![];
            for i in 0..n {
                let cursor = plan.db(i)?.replica_cursor()?;
                if cursor.0 > 0 {
                    images.push(
                        plan.t
                            .save_image(i, &cache.join(format!("{i}.db")), cursor)?,
                    );
                }
            }
            return Ok(json!(images));
        }
        "get" => {
            let key = q["key"].as_str().context("missing key")?;
            let i = Database::partition_for(key, n)?;
            let db = plan.db(i)?;
            let branch = plan.branch.local[i];
            let version = match q.get("at") {
                Some(id) => {
                    let cursor = plan.pin(id.as_u64().context("invalid pin ID")?)?[i];
                    check_branch(&db, cursor, branch)?;
                    cursor.0
                }
                None => db.head(branch)?,
            };
            return Ok(json!(db.get(
                version,
                q["table"].as_str().context("missing table")?,
                key
            )?));
        }
        "head" => return Ok(json!(plan.heads()?.iter().map(|c| c.0).collect::<Vec<_>>())),
        "scan" => return plan.scan(&q),
        "pin" => {
            publish["guard"] = json!(plan.bases);
            publish["reply"] = json!({"snapshot":plan.heads()?});
            vec![]
        }
        "transact" => {
            // An expected head also protects a partition read by the caller.
            publish["guard"] = json!(plan.bases);
            plan.transact(&q, id)?
        }
        "fork" | "start_replay" | "resume_replay" => plan.branch_op(&q, id, &mut publish)?,
        _ => bail!("unknown partition operation"),
    };
    publish["parts"] = Value::Array(parts);
    t.call(publish)
}
