//! One redb transaction publishes the log, all indexes and the commit cursor.
use super::tables::Selection;
use super::*;
use redb::{
    ReadOnlyTable, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition,
    WriteTransaction,
};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

mod archive;
mod codec;
mod impact;
mod query;
pub use query::{Join, JoinedRow, RangePage, RangeQuery};
mod replay;
pub use archive::{Commit, CommitPage, Cursor};
use codec::*;
pub use impact::{DecisionChange, Impact, ImpactSummary, Totals};
pub use replay::{BranchReply, BranchRequest, Diff, Difference, Progress};

type Change = (i64, u8, u64, i64);
type Posting<'a> = (i64, &'a str, &'a str, &'a [u8], &'a str, i64);
// The local projection can change without altering portable records or genesis.
// A separate format tag prevents older writers from mixing index encodings.
const ORDERED_FORMAT: &str = "yearwood/2 morrow-lang/1.1.0 book(int,int,int) fuel=1024 ordered/1";
const META: TableDefinition<&str, &str> = TableDefinition::new("yearwood");
const FACTS: TableDefinition<i64, &[u8]> = TableDefinition::new("facts");
const CHANGES: TableDefinition<Change, ()> = TableDefinition::new("changes");
const POSTINGS: TableDefinition<Posting, ()> = TableDefinition::new("postings");
const COMMITS: TableDefinition<i64, [u8; 32]> = TableDefinition::new("commits");
const HEADS: TableDefinition<i64, i64> = TableDefinition::new("heads");

struct Snapshot {
    facts: ReadOnlyTable<i64, &'static [u8]>,
    changes: ReadOnlyTable<Change, ()>,
    postings: ReadOnlyTable<Posting<'static>, ()>,
    commits: ReadOnlyTable<i64, [u8; 32]>,
    heads: ReadOnlyTable<i64, i64>,
    replica: bool,
    ordered: bool,
}
impl Snapshot {
    fn cursor(&self) -> Result<Cursor> {
        let (v, d) = self.commits.last()?.context("missing genesis")?;
        Ok((v.value(), d.value()))
    }
    fn digest(&self, v: i64) -> Result<[u8; 32]> {
        Ok(self
            .commits
            .get(v)?
            .with_context(|| format!("history diverged at {v}: no matching commit boundary"))?
            .value())
    }
    fn head(&self, b: i64) -> Result<i64> {
        let v = self.heads.get(b)?.context("unknown branch")?.value();
        ensure!(
            if v == 0 {
                b == 0
            } else {
                self.record(v)?.branch == b
            },
            "bad branch head"
        );
        Ok(v)
    }
}
impl History for Snapshot {
    fn record(&self, v: i64) -> Result<Record> {
        decode(v, self.facts.get(v)?.context("unknown version")?.value())
    }
    fn highest_root_request(&self) -> Result<Option<u64>> {
        Ok(self
            .changes
            .range((0, 6, 0, 0)..=(0, 6, u64::MAX, i64::MAX))?
            .next_back()
            .transpose()?
            .map(|(k, _)| k.value().2))
    }
    fn local(&self, b: i64, cutoff: i64, key: Key) -> Result<Option<Record>> {
        let (kind, id) = key_parts(key);
        let Some((k, _)) = self
            .changes
            .range((b, kind, id, 0)..=(b, kind, id, cutoff))?
            .next_back()
            .transpose()?
        else {
            return Ok(None);
        };
        let record = self.record(k.value().3)?;
        let mut found = false;
        record.keys(|k| found |= k == key);
        ensure!(found && record.branch == b, "bad row index");
        Ok(Some(record))
    }
}

impl TableHistory for Snapshot {
    fn local_row(&self, b: i64, v: i64, t: &str, k: &str) -> Result<Option<Record>> {
        let start = (b, t, "", &[][..], k, 0);
        let end = (b, t, "", &[][..], k, v);
        let Some((p, _)) = self.postings.range(start..=end)?.next_back().transpose()? else {
            return Ok(None);
        };
        let record = self.record(p.value().5)?;
        ensure!(
            record.branch == b && record.row_address() == Some((t, k)),
            "bad primary index"
        );
        Ok(Some(record))
    }
    fn candidates(&self, b: i64, v: i64, q: &Selection<'_>, after: &str) -> Result<Vec<String>> {
        let ordered_col;
        let (col, val) = match q.filter {
            Some(f) if self.ordered => {
                ordered_col = format!("!{}", f.column);
                (ordered_col.as_str(), query::ordered(&f.value))
            }
            Some(f) => (f.column.as_str(), serde_json::to_vec(&f.value)?),
            None => ("", vec![]),
        };
        let start = (b, q.table, col, val.as_slice(), after, i64::MAX);
        let mut keys = vec![];
        for entry in self.postings.range(start..)? {
            let (p, _) = entry?;
            let (branch, table, c, value, k, version) = p.value();
            if (branch, table, c, value) != (b, q.table, col, val.as_slice()) {
                break;
            }
            if version <= v && k > after && keys.last().is_none_or(|last| last != k) {
                keys.push(k.to_owned());
                if keys.len() == q.count {
                    break;
                }
            }
        }
        Ok(keys)
    }
}

// Use the same projection when applying local commands, receiving a commit,
// restoring an archive or checking the indexes against the log.
fn project(
    snapshot: &Snapshot,
    records: &[Record],
    mut change: impl FnMut(Change) -> Result<()>,
    mut post: impl FnMut(Posting<'_>) -> Result<()>,
) -> Result<()> {
    let mut schemas = HashMap::new();
    let mut pending: HashMap<(&str, &str), Option<&Row>> = HashMap::new();
    let base = records[0].parent;
    let mut lineage = Lineage::default();
    for r in records {
        let mut result = Ok(());
        r.keys(|key| {
            let (kind, id) = key_parts(key);
            if result.is_ok() {
                result = change((r.branch, kind, id, r.version));
            }
        });
        result?;
        if let Some((table, key)) = r.row_address() {
            post((r.branch, table, "", &[], key, r.version))?;
            match &r.command {
                Some(Command::CreateTable { schema, .. }) => {
                    schemas.insert(table, (schema.clone(), false));
                }
                Some(Command::AlterTable {
                    schema, defaults, ..
                }) => {
                    // Rebuild visible postings at the alteration version. In-batch
                    // writes shadow the snapshot, including deletes.
                    if lineage.row(snapshot, base, table, "")?.is_some() {
                        let mut after = String::new();
                        loop {
                            let page = tables::select(snapshot, base, table, None, &after, 256)?;
                            for row in page.rows {
                                let k = row.row_address().context("missing key")?.1;
                                if !pending.contains_key(&(table, k)) {
                                    query::index(
                                        &mut post,
                                        r,
                                        (table, k),
                                        snapshot.ordered,
                                        schema,
                                        Some(defaults),
                                        row.values().context("missing row")?,
                                    )?;
                                }
                            }
                            let Some(next) = page.next else { break };
                            after = next;
                        }
                    }
                    for (&(t, k), values) in &pending {
                        if t == table
                            && let Some(values) = values
                        {
                            query::index(
                                &mut post,
                                r,
                                (table, k),
                                snapshot.ordered,
                                schema,
                                Some(defaults),
                                values,
                            )?;
                        }
                    }
                    schemas.insert(table, (schema.clone(), true));
                }
                _ => {
                    pending.insert((table, key), r.values());
                    if let Some(values) = r.values() {
                        if !schemas.contains_key(table) {
                            let schema = lineage.schema(snapshot, base, table)?;
                            let ordered = !snapshot.ordered
                                && matches!(
                                    lineage
                                        .row(snapshot, base, table, "")?
                                        .and_then(|r| r.command),
                                    Some(Command::AlterTable { .. })
                                );
                            schemas.insert(table, (schema, ordered));
                        }
                        let (schema, ordered) = &schemas[table];
                        let empty = Row::new();
                        query::index(
                            &mut post,
                            r,
                            (table, key),
                            snapshot.ordered,
                            schema,
                            ordered.then_some(&empty),
                            values,
                        )?;
                    }
                }
            }
        }
    }
    Ok(())
}

fn append(tx: &WriteTransaction, snap: &Snapshot, records: &[Record]) -> Result<Cursor> {
    append_after(tx, snap, records, snap.cursor()?)
}

fn append_after(
    tx: &WriteTransaction,
    snap: &Snapshot,
    records: &[Record],
    (last, previous): Cursor,
) -> Result<Cursor> {
    let Some(tip) = records.last() else {
        return Ok((last, previous));
    };
    let mut facts = tx.open_table(FACTS)?;
    let mut hash = Sha256::new().chain_update(previous);
    let mut data = Vec::new();
    for r in records {
        let bytes = encode(r)?;
        hash_record(&mut hash, r, &bytes)?;
        data.clear();
        data.extend(r.branch.to_le_bytes());
        data.extend(r.parent.to_le_bytes());
        data.extend(checksum(r.version, r.branch, r.parent, &bytes).to_le_bytes());
        data.extend(bytes);
        ensure!(
            facts.insert(r.version, data.as_slice())?.is_none(),
            "overwriting history"
        );
    }
    let mut changes = tx.open_table(CHANGES)?;
    let mut postings = tx.open_table(POSTINGS)?;
    project(
        snap,
        records,
        |key| {
            changes.insert(key, ())?;
            Ok(())
        },
        |key| {
            postings.insert(key, ())?;
            Ok(())
        },
    )?;
    let digest: [u8; 32] = hash.finalize().into();
    tx.open_table(COMMITS)?.insert(tip.version, digest)?;
    tx.open_table(HEADS)?.insert(tip.branch, tip.version)?;
    Ok((tip.version, digest))
}
/// One retry identity per branch, independent of individual booking IDs.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WriteRequest {
    pub branch: Version,
    pub expected: Version,
    pub id: u64,
    pub commands: Vec<Command>,
}

enum Mutation<T> {
    Unchanged(T),
    Staged(T),
}

enum Prepared {
    Retry(Cursor),
    New(Vec<Record>),
}

pub enum Proposal {
    Existing(Cursor),
    New(Commit),
}

/// Local tuning never changes the history format or a receipt.
#[derive(Clone, Copy, Debug)]
pub struct DatabaseOptions {
    /// Target size of the page cache in bytes.
    pub cache_bytes: usize,
    /// Save allocator state and use two-phase commits to reduce crash recovery work.
    pub quick_repair: bool,
}
impl Default for DatabaseOptions {
    fn default() -> Self {
        Self {
            cache_bytes: 32 * 1024 * 1024,
            quick_repair: false,
        }
    }
}

/// Clone the handle to share one open database across threads.
#[derive(Clone)]
pub struct Database {
    engine: Arc<redb::Database>,
    uncertain: Arc<AtomicBool>,
    quick_repair: bool,
}
impl Database {
    fn builder(options: DatabaseOptions) -> redb::Builder {
        let mut b = redb::Database::builder();
        b.set_cache_size(options.cache_bytes);
        b
    }
    fn initialize(path: &Path, role: &str) -> Result<()> {
        File::create_new(path)?;
        let db = Self::builder(DatabaseOptions::default()).create(path)?;
        let tx = db.begin_write()?;
        tx.open_table(META)?.insert("format", ORDERED_FORMAT)?;
        tx.open_table(META)?.insert("role", role)?;
        tx.open_table(FACTS)?;
        tx.open_table(CHANGES)?;
        tx.open_table(POSTINGS)?;
        tx.open_table(COMMITS)?.insert(0, genesis())?;
        tx.open_table(HEADS)?.insert(0, 0)?;
        tx.commit()?;
        Ok(())
    }
    pub fn create(path: &Path) -> Result<Self> {
        archive::publish(path, |temp| Self::initialize(temp, "writer"))?;
        Self::open(path)
    }
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with(path, DatabaseOptions::default())
    }
    pub fn open_with(path: &Path, options: DatabaseOptions) -> Result<Self> {
        ensure!(options.cache_bytes > 0, "page cache cannot be empty");
        let db = Self {
            engine: Arc::new(Self::builder(options).open(path)?),
            quick_repair: options.quick_repair,
            uncertain: Arc::default(),
        };
        let snapshot = db.snapshot()?;
        let (last, _) = snapshot.cursor()?;
        ensure!(
            snapshot.digest(0)? == genesis()
                && last == snapshot.facts.last()?.map_or(0, |(v, _)| v.value()),
            "missing tail"
        );
        if last > 0 {
            ensure!(
                snapshot.head(snapshot.record(last)?.branch)? == last,
                "tail mismatch"
            );
        }
        Ok(db)
    }
    fn snapshot(&self) -> Result<Snapshot> {
        ensure!(
            !self.uncertain.load(Ordering::Acquire),
            "reopen after uncertain commit"
        );
        let tx = self.engine.begin_read()?;
        let meta = tx.open_table(META)?;
        let ordered = match meta.get("format")?.context("missing format")?.value() {
            FORMAT => false,
            ORDERED_FORMAT => true,
            _ => anyhow::bail!("unknown format"),
        };
        let replica = match meta.get("role")?.context("missing role")?.value() {
            "writer" => false,
            "replica" => true,
            _ => anyhow::bail!("unknown role"),
        };
        Ok(Snapshot {
            facts: tx.open_table(FACTS)?,
            changes: tx.open_table(CHANGES)?,
            postings: tx.open_table(POSTINGS)?,
            heads: tx.open_table(HEADS)?,
            commits: tx.open_table(COMMITS)?,
            replica,
            ordered,
        })
    }
    fn transaction<T>(
        &self,
        apply: impl FnOnce(&Snapshot, &WriteTransaction) -> Result<Mutation<T>>,
    ) -> Result<T> {
        let tx = self.engine.begin_write()?;
        let snapshot = self.snapshot()?;
        let result = apply(&snapshot, &tx)?;
        drop(snapshot);
        match result {
            Mutation::Unchanged(value) => {
                tx.abort()?;
                Ok(value)
            }
            Mutation::Staged(value) => {
                self.finish(tx)?;
                Ok(value)
            }
        }
    }
    fn finish(&self, mut tx: WriteTransaction) -> Result<()> {
        if self.quick_repair {
            tx.set_quick_repair(true);
        }
        if let Err(e) = tx.commit() {
            self.uncertain.store(true, Ordering::Release);
            return Err(e.into());
        }
        Ok(())
    }
    pub fn head(&self, b: i64) -> Result<i64> {
        self.snapshot()?.head(b)
    }
    pub fn at(&self, v: i64) -> Result<Record> {
        self.snapshot()?.record(v)
    }
    pub fn view(&self, v: i64, show: u32, buyer: u32) -> Result<View> {
        Batch::new(&self.snapshot()?, v, 0, 0).view(show, buyer)
    }
    pub fn receipt(&self, v: i64, id: u64) -> Result<Option<Record>> {
        Lineage::default().lookup(&self.snapshot()?, v, Key::Request(id))
    }
    pub fn scan(&self, mut visit: impl FnMut(Record) -> Result<()>) -> Result<()> {
        let snap = self.snapshot()?;
        for (i, entry) in snap.facts.iter()?.enumerate() {
            let (v, data) = entry?;
            ensure!(v.value() == i as i64 + 1, "gap in history");
            visit(decode(v.value(), data.value())?)?;
        }
        Ok(())
    }
    pub fn schema(&self, v: i64, t: &str) -> Result<Schema> {
        Lineage::default().schema(&self.snapshot()?, v, t)
    }
    pub fn get(&self, v: i64, t: &str, k: &str) -> Result<Option<Record>> {
        tables::get(&self.snapshot()?, v, t, k)
    }
    pub fn select(
        &self,
        v: i64,
        t: &str,
        f: Option<&Filter>,
        after: &str,
        limit: usize,
    ) -> Result<Page> {
        tables::select(&self.snapshot()?, v, t, f, after, limit)
    }
    fn commit(
        &mut self,
        branch: Option<Version>,
        from: Version,
        commands: &[Command],
    ) -> Result<(Version, Vec<Record>)> {
        self.transaction(|tx, write| {
            ensure!(!tx.replica, "read-only replica");
            let (last, _) = tx.cursor()?;
            let base = match branch {
                Some(b) => tx.head(b)?,
                None => from,
            };
            let (changes, replies) = plan(tx, last, base, branch, commands)?;
            let result = (branch.unwrap_or_else(|| last + 1), replies);
            if changes.is_empty() {
                return Ok(Mutation::Unchanged(result));
            }
            append(write, tx, &changes)?;
            Ok(Mutation::Staged(result))
        })
    }

    /// Check the branch head and append a durable receipt in the same transaction.
    /// A matching retry returns its original commit even if the head has moved.
    pub fn write_once(&mut self, request: &WriteRequest) -> Result<Cursor> {
        self.write_group(std::slice::from_ref(request))?
            .pop()
            .context("missing write result")?
    }

    /// Share a durable flush across independent branch writes. The outer
    /// error covers storage failures. Inner results preserve request order.
    /// Each branch may occur only once because all plans see the same snapshot.
    pub fn write_group(&mut self, requests: &[WriteRequest]) -> Result<Vec<Result<Cursor>>> {
        let mut branches = std::collections::HashSet::new();
        ensure!(
            (1..=64).contains(&requests.len())
                && requests.iter().all(|r| branches.insert(r.branch)),
            "expected 1 to 64 distinct branches"
        );
        let tx = self.engine.begin_write()?;
        let snap = self.snapshot()?;
        ensure!(!snap.replica, "read-only replica");
        let start = snap.cursor()?;
        let mut cursor = start;
        let mut replies = Vec::with_capacity(requests.len());
        for request in requests {
            replies.push(match Self::prepare(&snap, request, cursor.0) {
                Err(error) => Err(error),
                Ok(Prepared::Retry(old)) => Ok(old),
                Ok(Prepared::New(records)) => {
                    cursor = append_after(&tx, &snap, &records, cursor)?;
                    Ok(cursor)
                }
            });
        }
        drop(snap);
        if cursor == start {
            tx.abort()?;
        } else {
            self.finish(tx)?;
        }
        Ok(replies)
    }

    /// The empty history shared by all files of this format.
    pub fn genesis_cursor() -> Cursor {
        (0, genesis())
    }
    /// The latest global commit boundary, including commits on other branches.
    pub fn cursor(&self) -> Result<Cursor> {
        self.snapshot()?.cursor()
    }

    /// Pin a branch at its latest committed boundary in one read snapshot.
    pub fn branch_cursor(&self, branch: Version) -> Result<Cursor> {
        let s = self.snapshot()?;
        let head = s.head(branch)?;
        Ok((head, s.digest(head)?))
    }

    /// Plan against a replica without modifying it. The coordinator must
    /// compare the full previous cursor before publishing this proposal.
    pub fn propose(&self, request: &WriteRequest, base: Cursor) -> Result<Proposal> {
        let s = self.snapshot()?;
        ensure!(
            s.replica && s.cursor()? == base,
            "expected a synchronized replica"
        );
        match Self::prepare(&s, request, base.0)? {
            Prepared::Retry(cursor) => Ok(Proposal::Existing(cursor)),
            Prepared::New(records) => Ok(Proposal::New(Self::seal(&s, records)?)),
        }
    }

    fn prepare(tx: &Snapshot, request: &WriteRequest, last: Version) -> Result<Prepared> {
        let WriteRequest {
            branch,
            expected,
            id,
            ref commands,
        } = *request;
        ensure!(
            (1..=MAX_BATCH).contains(&commands.len()),
            "invalid batch size"
        );
        let mut hash = Sha256::new();
        for cmd in commands {
            let bytes = serde_json::to_vec(cmd)?;
            hash.update(u64::try_from(bytes.len())?.to_le_bytes());
            hash.update(bytes);
        }
        let receipt = Command::WriteReceipt {
            id,
            expected,
            hash: hash.finalize().into(),
        };
        let base = tx.head(branch)?;
        if let Some(old) = tx.local(branch, base, Key::Write(id))? {
            ensure!(old.command == Some(receipt), "write ID conflict");
            return Ok(Prepared::Retry((old.version, tx.digest(old.version)?)));
        }
        ensure!(base == expected, "expected head {expected}, found {base}");
        let (mut changes, _) = plan(tx, last, base, Some(branch), commands)?;
        // A batch consisting entirely of booking retries has no new
        // application records. Its receipt still advances this branch.
        let version = changes
            .last()
            .map_or(last, |r| r.version)
            .checked_add(1)
            .context("version overflow")?;
        changes.push(Record {
            version,
            branch,
            parent: changes.last().map_or(base, |r| r.version),
            command: Some(receipt),
            outcome: None,
        });
        Ok(Prepared::New(changes))
    }
    fn seal(tx: &Snapshot, changes: Vec<Record>) -> Result<Commit> {
        let mut hash = Sha256::new().chain_update(tx.cursor()?.1);
        for r in &changes {
            hash_record(&mut hash, r, &encode(r)?)?;
        }
        Ok(Commit {
            records: changes,
            digest: hash.finalize().into(),
        })
    }

    pub fn write(&mut self, branch: Version, commands: &[Command]) -> Result<Vec<Record>> {
        Ok(self.commit(Some(branch), 0, commands)?.1)
    }
    pub fn fork(&mut self, base: Version) -> Result<Version> {
        Ok(self.commit(None, base, &[])?.0)
    }
    pub fn replay(&mut self, base: Version, tip: Version, source: &str) -> Result<Version> {
        let commands = replay(&self.snapshot()?, base, tip, source)?;
        Ok(self.commit(None, base, &commands)?.0)
    }
}
