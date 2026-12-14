//! Independent storage groups stage immutable payloads. One directory CAS
//! publishes the complete set of cursors and the global retry receipt.
use super::*;
use std::collections::BTreeMap;
use yearwood::relational::Command as Action;

fn route(key: &str, n: usize) -> usize {
    let hash = Sha256::digest(key.as_bytes());
    (u64::from_be_bytes(hash[..8].try_into().unwrap()) % n as u64) as usize
}
fn catch_up(t: &mut Transport, cache: &Path, part: usize, base: &Value) -> Result<Database> {
    let file = cache.join(format!("{part}.db"));
    if !file.try_exists()? {
        Database::create_replica(&file)?;
    }
    let mut db = Database::open(&file)?;
    let target = serde_json::from_value::<Option<Cursor>>(base["tip"].clone())?
        .unwrap_or(Database::genesis_cursor());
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

pub fn partition(config: &str, name: &str, cache: &Path, input: &str) -> Result<Value> {
    let q: Value = serde_json::from_str(input)?;
    let op = q["op"].as_str().context("missing partition operation")?;
    let mut t = Transport::connect(config, &format!("+{name}"))?;
    if matches!(op, "create" | "state" | "rebalance") {
        return t.call(q);
    }
    let bases: Vec<Value> = t.call(json!({"op":"state"}))?;
    let n = bases.len();
    let cache = cache.join(name);
    std::fs::create_dir_all(&cache)?;
    if op == "get" {
        let key = q["key"].as_str().context("missing key")?;
        let part = route(key, n);
        let db = catch_up(&mut t, &cache, part, &bases[part])?;
        return Ok(json!(db.get(
            db.head(0)?,
            q["table"].as_str().context("missing table")?,
            key
        )?));
    }
    if op == "scan" {
        let table = q["table"].as_str().context("missing table")?;
        let limit = serde_json::from_value::<Option<usize>>(q["limit"].clone())?.unwrap_or(50);
        ensure!((1..=256).contains(&limit), "limit must be 1 to 256");
        let snapshot: Vec<Cursor> = if let Some(token) = q.get("snapshot") {
            serde_json::from_value(token.clone())?
        } else {
            bases
                .iter()
                .map(|b| serde_json::from_value::<Cursor>(b["tip"].clone()))
                .collect::<Result<_, _>>()?
        };
        ensure!(snapshot.len() == n, "invalid scan snapshot");
        let mut rows = BTreeMap::new();
        let mut more = false;
        for (i, b) in bases.iter().enumerate() {
            let db = catch_up(&mut t, &cache, i, b)?;
            ensure!(
                db.confirmed(snapshot[i])?,
                "scan version ahead of partition"
            );
            let page = db.select(
                snapshot[i].0,
                table,
                None,
                q["after"].as_str().unwrap_or(""),
                limit,
            )?;
            more |= page.next.is_some();
            for row in page.rows {
                let Some(Action::Put { key, values, .. }) = row.command else {
                    bail!("expected a partitioned row")
                };
                ensure!(route(&key, n) == i, "misplaced row");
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
        return Ok(json!({"rows":rows,"next":next,"snapshot":snapshot}));
    }
    ensure!(op == "transact", "unknown partition operation");
    let id = q["id"].as_u64().context("missing transaction id")?;
    let hash: [u8; 32] = Sha256::digest(serde_json::to_vec(&q)?).into();
    let prior: Option<Value> = t.call(json!({"op":"receipt","id":id,"hash":hash}))?;
    if let Some(result) = prior {
        return Ok(result);
    }
    let expected: Vec<i64> = serde_json::from_value(q["expected"].clone())?;
    ensure!(
        expected.len() == n,
        "supply one expected version per partition"
    );
    let actions: Vec<Action> = serde_json::from_value(q["commands"].clone())?;
    ensure!(!actions.is_empty(), "empty transaction");
    let mut commands = vec![vec![]; n];
    for cmd in actions {
        match &cmd {
            Action::CreateTable { .. } | Action::AlterTable { .. } => {
                for part in &mut commands {
                    part.push(cmd.clone());
                }
            }
            Action::Put { key, .. } | Action::Delete { key, .. } => {
                commands[route(key, n)].push(cmd)
            }
            _ => bail!("expected a table mutation"),
        }
    }
    let mut parts = vec![];
    for (part, commands) in commands.into_iter().enumerate() {
        if commands.is_empty() {
            continue;
        }
        let base = &bases[part];
        let db = catch_up(&mut t, &cache, part, base)?;
        let batch = WriteRequest {
            branch: 0,
            expected: expected[part],
            id,
            commands,
        };
        let Proposal::New(commit) = db.propose(&batch, db.replica_cursor()?)? else {
            bail!("missing directory receipt")
        };
        parts.push(json!({"part":part,"base":base,"tip":commit.cursor()?,"commit":commit}));
    }
    t.call(json!({"op":"publish","parts":parts,"id":id,"hash":hash}))
}
