//! SQLite supplies the pager, transactions and ordered indexes. A block stores
//! a consecutive run of immutable ticket versions, independent of branch length.
use crate::{Catalog, Decision, Policy, Receipt, Request, Rule, Seats};
use anyhow::{Context, Result, bail, ensure};
use rusqlite::{Connection, OpenFlags, Transaction, TransactionBehavior, params};
use std::{collections::BTreeMap, fs::File, path::Path};

pub(crate) mod transfer;
pub use transfer::{to_log, to_sqlite};

const WIDTH: usize = 40;
const BLOCK: usize = 96;
pub type Id = i64;
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Entry {
    pub branch: Id,
    pub parent: Id,
    pub high: u64,
    pub seats: Seats,
    pub receipt: Option<Receipt>,
}
impl Entry {
    fn encode(self, out: &mut Vec<u8>) -> Result<()> {
        out.extend(self.branch.to_le_bytes());
        out.extend(self.parent.to_le_bytes());
        out.extend(self.high.to_le_bytes());
        if let Some(r) = self.receipt {
            out.extend(r.request.id.to_le_bytes());
            let decision = match r.decision {
                Decision::Sold => 1,
                Decision::Full => 2,
                Decision::Limit => 3,
            };
            let policy = match r.policy {
                Policy::Original => 1,
                Policy::Fixed => 2,
                _ => bail!("unsupported policy"),
            };
            out.extend([r.request.buyer, r.request.quantity, decision, policy]);
        } else {
            out.extend([0; 12]);
        }
        out.extend(self.seats.0);
        Ok(())
    }
    fn decode(bytes: &[u8]) -> Result<Self> {
        ensure!(bytes.len() == WIDTH, "short record");
        let branch = Id::from_le_bytes(bytes[..8].try_into()?);
        let parent = Id::from_le_bytes(bytes[8..16].try_into()?);
        let high = u64::from_le_bytes(bytes[16..24].try_into()?);
        let seats = Seats(bytes[36..].try_into()?);
        ensure!(seats.0.iter().map(|n| u16::from(*n)).sum::<u16>() <= 3);
        let receipt = if bytes[34] == 0 {
            ensure!(bytes[24..36] == [0; 12]);
            None
        } else {
            let request = Request {
                id: u64::from_le_bytes(bytes[24..32].try_into()?),
                buyer: bytes[32],
                quantity: bytes[33],
            };
            seats.owned(request)?;
            let decision = match bytes[34] {
                1 => Decision::Sold,
                2 => Decision::Full,
                3 => Decision::Limit,
                _ => bail!("bad decision"),
            };
            let policy = match bytes[35] {
                1 => Policy::Original,
                2 => Policy::Fixed,
                _ => bail!("bad policy"),
            };
            Some(Receipt {
                request,
                decision,
                policy,
            })
        };
        Ok(Self {
            branch,
            parent,
            high,
            seats,
            receipt,
        })
    }
}
fn check(first: Id, data: &[u8]) -> u32 {
    let mut hash = crc32fast::Hasher::new();
    hash.update(&first.to_le_bytes());
    hash.update(data);
    hash.finalize()
}
fn validate(first: Id, data: &[u8], crc: u32) -> Result<()> {
    ensure!(
        !data.is_empty()
            && data.len() <= BLOCK * WIDTH
            && data.len().is_multiple_of(WIDTH)
            && check(first, data) == crc,
        "damaged block {first}"
    );
    Ok(())
}
fn read(conn: &Connection, id: Id) -> Result<Entry> {
    ensure!(id >= 0);
    if id == 0 {
        return Ok(Entry::default());
    }
    let mut stmt = conn.prepare_cached(
        "SELECT first, data, crc FROM blocks WHERE first<=? ORDER BY first DESC LIMIT 1",
    )?;
    let mut rows = stmt.query([id])?;
    let row = rows.next()?.context("no records")?;
    let first: Id = row.get(0)?;
    let bytes = row.get_ref(1)?.as_blob()?;
    validate(first, bytes, row.get(2)?)?;
    let offset = usize::try_from(id - first)?;
    ensure!(offset < bytes.len() / WIDTH, "unknown version {id}");
    let entry = Entry::decode(&bytes[offset * WIDTH..(offset + 1) * WIDTH])?;
    ensure!(
        entry.parent >= 0
            && entry.parent < id
            && (0..=id).contains(&entry.branch)
            && (entry.receipt.is_none() == (entry.branch == id))
    );
    Ok(entry)
}
fn head(conn: &Connection, b: Id) -> Result<Id> {
    Ok(conn
        .prepare_cached("SELECT tip FROM heads WHERE branch=?")?
        .query_row([b], |r| r.get(0))?)
}
fn last(conn: &Connection) -> Result<Id> {
    Ok(conn.query_row("SELECT last FROM catalog WHERE format=1", [], |r| r.get(0))?)
}

// One entry covers consecutive IDs on the same branch within a block.
// Big-endian bytes preserve unsigned order in a SQLite BLOB key.
fn index_block(conn: &Connection, first: Id, entries: &[Entry]) -> Result<()> {
    let mut insert = conn.prepare_cached("INSERT INTO requests VALUES(?,?,?,?)")?;
    let mut i = 0;
    while i < entries.len() {
        let start = i;
        let e = entries[i];
        i += 1;
        let Some(receipt) = e.receipt else { continue };
        let key = receipt.request.id;
        while i < entries.len()
            && entries[i].branch == e.branch
            && entries[i]
                .receipt
                .is_some_and(|r| Some(r.request.id) == key.checked_add((i - start) as u64))
        {
            i += 1;
        }
        insert.execute(params![
            e.branch,
            key.to_be_bytes(),
            first + start as Id,
            (i - start) as Id
        ])?;
    }
    Ok(())
}

pub struct Paged {
    conn: Connection,
    original: Rule,
    fixed: Rule,
}
impl Paged {
    pub fn file(path: &Path, new: bool) -> Result<Self> {
        if new {
            File::create_new(path)?;
        }
        let mut conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        conn.execute_batch(
            "PRAGMA cache_size=-32768;
             PRAGMA mmap_size=0;
             PRAGMA temp_store=FILE;
             PRAGMA journal_mode=WAL;
             PRAGMA synchronous=FULL;",
        )?;
        if new {
            let tx = conn.transaction()?;
            tx.execute_batch("CREATE TABLE catalog(format INTEGER PRIMARY KEY,last INTEGER NOT NULL,rules BLOB NOT NULL);
            CREATE TABLE blocks(first INTEGER PRIMARY KEY,data BLOB NOT NULL,crc INTEGER NOT NULL);
            CREATE TABLE heads(branch INTEGER PRIMARY KEY,tip INTEGER NOT NULL); INSERT INTO heads VALUES(0,0)")?;
            tx.execute(
                "INSERT INTO catalog VALUES(1,0,?)",
                [serde_json::to_vec(&Catalog::default())?],
            )?;
            tx.commit()?;
        }
        Self::open(conn)
    }
    fn read_only(path: &Path) -> Result<Self> {
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        // Keep the catalog, block stream and branch heads on one snapshot.
        conn.execute_batch("BEGIN")?;
        Self::open(conn)
    }
    fn open(conn: Connection) -> Result<Self> {
        let blob: Vec<u8> =
            conn.query_row("SELECT rules FROM catalog WHERE format=1", [], |r| r.get(0))?;
        let rules: Catalog = serde_json::from_slice(&blob)?;
        ensure!(rules == Catalog::default(), "unsupported embedded rule set");
        let db = Self {
            original: Rule::new(&rules.original)?,
            fixed: Rule::new(&rules.fixed)?,
            conn,
        };
        db.at(db.last()?)?;
        Ok(db)
    }
    pub fn last(&self) -> Result<Id> {
        last(&self.conn)
    }
    pub fn at(&self, id: Id) -> Result<Entry> {
        read(&self.conn, id)
    }
    pub fn head(&self, b: Id) -> Result<Id> {
        head(&self.conn, b)
    }
    pub fn scan_heads(&self, mut visit: impl FnMut(Id, Id) -> Result<()>) -> Result<()> {
        let mut stmt = self
            .conn
            .prepare("SELECT branch,tip FROM heads ORDER BY branch")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            visit(row.get(0)?, row.get(1)?)?;
        }
        Ok(())
    }
    /// Derive the index from the immutable blocks in one atomic transaction.
    pub fn index_requests(&mut self) -> Result<()> {
        self.write(|batch| {
            batch.tx.execute_batch(
                "CREATE TABLE requests(
                    branch INTEGER, key BLOB, v INTEGER, len INTEGER,
                    PRIMARY KEY(branch,key)
                 ) WITHOUT ROWID",
            )?;
            blocks(&batch.tx, |first, data| {
                let entries = data
                    .chunks_exact(WIDTH)
                    .map(Entry::decode)
                    .collect::<Result<Vec<_>>>()?;
                index_block(&batch.tx, first, &entries)
            })
        })
    }
    pub fn write<T>(&mut self, f: impl FnOnce(&mut Batch<'_>) -> Result<T>) -> Result<T> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut batch = Batch {
            indexed: tx.table_exists(None, "requests")?,
            last: last(&tx)?,
            tx,
            tips: BTreeMap::new(),
            pending: Vec::with_capacity(BLOCK),
            original: &mut self.original,
            fixed: &mut self.fixed,
        };
        let result = f(&mut batch)?;
        batch.flush()?;
        {
            let mut upsert = batch.tx.prepare_cached(
                "INSERT INTO heads VALUES(?,?) ON CONFLICT(branch) DO UPDATE SET tip=excluded.tip",
            )?;
            for (b, (id, _)) in batch.tips {
                upsert.execute([b, id])?;
            }
        }
        batch
            .tx
            .execute("UPDATE catalog SET last=? WHERE format=1", [batch.last])?;
        batch.tx.commit()?;
        Ok(result)
    }
    pub fn scan(&self, mut visit: impl FnMut(Id, Entry) -> Result<()>) -> Result<()> {
        blocks(&self.conn, |first, data| {
            for (i, r) in data.chunks_exact(WIDTH).enumerate() {
                visit(first + i as Id, Entry::decode(r)?)?;
            }
            Ok(())
        })
    }
}
fn blocks(conn: &Connection, mut visit: impl FnMut(Id, &[u8]) -> Result<()>) -> Result<()> {
    let mut seq = 0;
    let mut stmt = conn.prepare("SELECT first,data,crc FROM blocks ORDER BY first")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let first = row.get(0)?;
        ensure!(first == seq + 1);
        let bytes = row.get_ref(1)?.as_blob()?;
        validate(first, bytes, row.get(2)?)?;
        visit(first, bytes)?;
        seq += (bytes.len() / WIDTH) as Id;
    }
    ensure!(seq == last(conn)?);
    Ok(())
}
pub struct Batch<'a> {
    tx: Transaction<'a>,
    last: Id,
    tips: BTreeMap<Id, (Id, Entry)>,
    pending: Vec<Entry>,
    indexed: bool,
    original: &'a mut Rule,
    fixed: &'a mut Rule,
}
impl Batch<'_> {
    fn flush(&mut self) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let first = self.last + 1 - Id::try_from(self.pending.len())?;
        let mut data = Vec::with_capacity(BLOCK * WIDTH);
        for &e in &self.pending {
            e.encode(&mut data)?;
        }
        self.tx
            .prepare_cached("INSERT INTO blocks VALUES(?,?,?)")?
            .execute(params![first, &data, check(first, &data)])?;
        if self.indexed {
            index_block(&self.tx, first, &self.pending)?;
        }
        self.pending.clear();
        Ok(())
    }
    fn at(&self, v: Id) -> Result<Entry> {
        ensure!((0..=self.last).contains(&v));
        let base = self.last - Id::try_from(self.pending.len())?;
        if v > base {
            return Ok(self.pending[usize::try_from(v - base - 1)?]);
        }
        read(&self.tx, v)
    }
    fn append(&mut self, e: Entry) -> Result<Id> {
        if self.pending.len() == BLOCK {
            self.flush()?;
        }
        self.last += 1;
        self.pending.push(e);
        self.tips.insert(e.branch, (self.last, e));
        Ok(self.last)
    }
    pub fn fork(&mut self, v: Id) -> Result<Id> {
        let base = self.at(v)?;
        self.append(Entry {
            branch: self.last + 1,
            parent: v,
            receipt: None,
            ..base
        })
    }
    fn indexed_retry(&self, mut tip: Id, r: Request) -> Result<Option<Id>> {
        let mut query = self.tx.prepare_cached(
            "SELECT key,v,len FROM requests WHERE branch=? AND key<=? ORDER BY key DESC LIMIT 1",
        )?;
        while tip != 0 {
            let branch = self.at(tip)?.branch;
            for (i, e) in self.pending.iter().rev().enumerate() {
                let v = self.last - i as Id;
                if v <= tip
                    && e.branch == branch
                    && let Some(old) = e.receipt
                    && old.request.id == r.id
                {
                    ensure!(old.request == r, "conflicting retry");
                    return Ok(Some(v));
                }
            }
            let mut rows = query.query(params![branch, r.id.to_be_bytes()])?;
            if let Some(row) = rows.next()? {
                let key = u64::from_be_bytes(row.get(0)?);
                let delta = r.id - key;
                if delta < u64::from(row.get::<_, u32>(2)?) {
                    let v = row.get::<_, Id>(1)? + Id::try_from(delta)?;
                    if v <= tip {
                        let e = self.at(v)?;
                        ensure!(
                            e.branch == branch && e.receipt.context("bad index")?.request == r,
                            "conflicting retry or corrupt index"
                        );
                        return Ok(Some(v));
                    }
                }
            }
            // Only the prefix through the fork point is visible.
            tip = self.at(branch)?.parent;
        }
        Ok(None)
    }
    pub fn book(&mut self, branch: Id, r: Request, policy: Policy) -> Result<Id> {
        let (parent, prev) = if let Some(&v) = self.tips.get(&branch) {
            v
        } else {
            let v = head(&self.tx, branch)?;
            let e = self.at(v)?;
            ensure!(branch == e.branch);
            (v, e)
        };
        // Increasing IDs avoid a walk. A retry or late arrival must check
        // ancestors including the inherited prefix, never a sibling branch.
        let (mut id, mut node) = (parent, prev);
        if self.indexed
            && r.id <= prev.high
            && let Some(v) = self.indexed_retry(parent, r)?
        {
            return Ok(v);
        }
        while !self.indexed && id != 0 && r.id <= node.high {
            if let Some(old) = node.receipt
                && old.request.id == r.id
            {
                ensure!(old.request == r, "conflicting retry");
                return Ok(id);
            }
            id = node.parent;
            node = self.at(id)?;
        }
        let mut seats = prev.seats;
        let rule = match policy {
            Policy::Fixed => &mut self.fixed,
            Policy::Original => &mut self.original,
            _ => bail!("unsupported policy"),
        };
        let decision = rule.run(seats.owned(r)?, r.quantity, seats.free())?;
        if decision == Decision::Sold {
            ensure!(seats.free() >= r.quantity);
            seats.0[usize::from(r.buyer)] += r.quantity;
        }
        self.append(Entry {
            branch,
            parent,
            high: prev.high.max(r.id),
            seats,
            receipt: Some(Receipt {
                request: r,
                policy,
                decision,
            }),
        })
    }
}
