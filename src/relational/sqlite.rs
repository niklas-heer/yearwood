use super::*;
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use sha2::{Digest, Sha256};
use std::{fs::File, path::Path};

mod archive;
mod tables;
pub use archive::{Commit, Cursor};

const FORMAT: &str = "yearwood/2 morrow-lang/1.1.0 book(int,int,int) fuel=1024";

fn key_parts(key: Key) -> (u8, i64) {
    match key {
        Key::Show(id) => (1, id.into()),
        Key::Buyer(id) => (2, id.into()),
        Key::Rule => (3, 0),
        Key::Sold(id) => (4, id.into()),
        Key::Owned(show, buyer) => (5, (i64::from(show) << 32) | i64::from(buyer)),
        Key::Request(id) => (6, i64::from_le_bytes(id.to_le_bytes())),
        Key::Write(id) => (7, i64::from_le_bytes(id.to_le_bytes())),
    }
}

// Use a fixed-width encoding for the hot path. Setup and fork commands are JSON.
fn encode(record: &Record) -> Result<Vec<u8>> {
    if let (
        Some(Command::Book {
            id,
            show,
            buyer,
            quantity,
        }),
        Some(o),
    ) = (&record.command, record.outcome)
    {
        let mut bytes = Vec::with_capacity(37);
        bytes.push(match o.decision {
            Decision::Sold => 1,
            Decision::Full => 2,
            Decision::Limit => 3,
        });
        bytes.extend(id.to_le_bytes());
        for v in [*show, *buyer, *quantity, o.sold, o.owned] {
            bytes.extend(v.to_le_bytes());
        }
        bytes.extend(o.rule.to_le_bytes());
        Ok(bytes)
    } else {
        Ok(serde_json::to_vec(&record.command)?)
    }
}

fn checksum(v: i64, b: i64, p: i64, bytes: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    for n in [v, b, p] {
        h.update(&n.to_le_bytes());
    }
    h.update(bytes);
    h.finalize()
}
fn decode(row: &rusqlite::Row<'_>) -> Result<Record> {
    let (version, branch, parent): (i64, i64, i64) = (row.get(0)?, row.get(1)?, row.get(2)?);
    let bytes = row.get_ref(3)?.as_blob()?;
    ensure!(
        checksum(version, branch, parent, bytes) == row.get::<_, u32>(4)?,
        "damaged record {version}"
    );
    unpack(version, branch, parent, bytes)
}
fn unpack(version: i64, branch: i64, parent: i64, bytes: &[u8]) -> Result<Record> {
    ensure!(
        version > 0 && (0..version).contains(&parent) && (0..=version).contains(&branch),
        "damaged record {version}"
    );
    let (command, outcome) = if bytes.len() == 37 && matches!(bytes[0], 1..=3) {
        let field =
            |i: usize| -> Result<u32> { Ok(u32::from_le_bytes(bytes[i..i + 4].try_into()?)) };
        (
            Some(Command::Book {
                id: u64::from_le_bytes(bytes[1..9].try_into()?),
                show: field(9)?,
                buyer: field(13)?,
                quantity: field(17)?,
            }),
            Some(Outcome {
                decision: match bytes[0] {
                    1 => Decision::Sold,
                    2 => Decision::Full,
                    _ => Decision::Limit,
                },
                sold: field(21)?,
                owned: field(25)?,
                rule: i64::from_le_bytes(bytes[29..].try_into()?),
            }),
        )
    } else {
        (serde_json::from_slice(bytes)?, None)
    };
    ensure!(
        (branch == version) == command.is_none()
            && matches!(command, Some(Command::Book { .. })) == outcome.is_some(),
        "invalid record"
    );
    Ok(Record {
        version,
        branch,
        parent,
        command,
        outcome,
    })
}
impl History for Connection {
    fn highest_root_request(&self) -> Result<Option<u64>> {
        // Signed integer keys put the upper half of the u64 space first.
        let max: Option<i64> = self.query_row(
            "SELECT coalesce((SELECT max(id) FROM changes WHERE b=0 AND kind=6 AND id<0),
                             (SELECT max(id) FROM changes WHERE b=0 AND kind=6))",
            [],
            |row| row.get(0),
        )?;
        Ok(Some(max.map_or(0, |n| u64::from_le_bytes(n.to_le_bytes()))))
    }
    fn record(&self, v: Version) -> Result<Record> {
        let mut stmt = self.prepare_cached("SELECT * FROM facts WHERE v=?")?;
        let mut rows = stmt.query([v])?;
        decode(rows.next()?.context("unknown version")?)
    }
    fn local(&self, branch: Version, cutoff: Version, key: Key) -> Result<Option<Record>> {
        let (kind, id) = key_parts(key);
        let v:Option<i64>=self.prepare_cached(
            "SELECT v FROM changes WHERE b=? AND kind=? AND id=? AND v<=? ORDER BY v DESC LIMIT 1"
        )?.query_row(params![branch,kind,id,cutoff],|r|r.get(0)).optional()?;
        v.map(|v| {
            let record = self.record(v)?;
            let mut found = false;
            record.keys(|k| found |= k == key);
            ensure!(record.branch == branch && found, "bad row index");
            Ok(record)
        })
        .transpose()
    }
}
fn head(conn: &Connection, b: i64) -> Result<i64> {
    let v = conn
        .prepare_cached("SELECT tip FROM heads WHERE b=?")?
        .query_row([b], |r| r.get(0))
        .context("unknown branch")?;
    ensure!(
        if v == 0 {
            b == 0
        } else {
            conn.record(v)?.branch == b
        },
        "bad branch head"
    );
    Ok(v)
}
fn cursor(conn: &Connection) -> Result<(i64, [u8; 32])> {
    Ok(conn.query_row(
        "SELECT tip,digest FROM commits ORDER BY tip DESC LIMIT 1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?)
}
fn hash_record(digest: &mut Sha256, r: &Record, bytes: &[u8]) -> Result<()> {
    for n in [r.version, r.branch, r.parent, i64::try_from(bytes.len())?] {
        digest.update(n.to_le_bytes());
    }
    digest.update(bytes);
    Ok(())
}
fn append(conn: &Connection, changes: &[Record], previous: [u8; 32]) -> Result<[u8; 32]> {
    let Some(tip) = changes.last() else {
        return Ok(previous);
    };
    let mut fact = conn.prepare_cached("INSERT INTO facts VALUES(?,?,?,?,?)")?;
    let mut index = conn.prepare_cached("INSERT INTO changes VALUES(?,?,?,?)")?;
    let mut digest = Sha256::new();
    digest.update(previous);
    let mut projection = tables::Projection::default();
    for r in changes {
        let bytes = encode(r)?;
        let (v, b, p) = (r.version, r.branch, r.parent);
        let crc = checksum(v, b, p, &bytes);
        fact.execute(params![v, b, p, &bytes, crc])?;
        hash_record(&mut digest, r, &bytes)?;
        let mut result = Ok(());
        r.keys(|key| {
            let (kind, id) = key_parts(key);
            if result.is_ok() {
                result = index.execute(params![b, kind, id, v]).map(|_| ());
            }
        });
        result?;
        projection.visit(conn, r, false)?;
    }
    let digest: [u8; 32] = digest.finalize().into();
    conn.execute(
        "INSERT INTO commits VALUES(?,?)",
        params![tip.version, digest],
    )?;
    conn.execute(
        "INSERT INTO heads VALUES(?,?) ON CONFLICT(b) DO UPDATE SET tip=excluded.tip",
        [tip.branch, tip.version],
    )?;
    Ok(digest)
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

pub struct Database {
    conn: Connection,
    uncertain: bool,
}
impl Database {
    pub fn create(path: &Path) -> Result<Self> {
        File::create_new(path)?;
        let mut conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")?;
        let tx = conn.transaction()?;
        tx.execute_batch("CREATE TABLE metadata(format TEXT,source TEXT);
            CREATE TABLE facts(v INTEGER PRIMARY KEY,b INTEGER,p INTEGER,data BLOB,crc INTEGER);
            CREATE TABLE changes(b INTEGER,kind INTEGER,id INTEGER,v INTEGER,PRIMARY KEY(b,kind,id,v)) WITHOUT ROWID;
            CREATE TABLE commits(tip INTEGER PRIMARY KEY,digest BLOB);
            CREATE TABLE heads(b INTEGER PRIMARY KEY,tip INTEGER);
            INSERT INTO heads VALUES(0,0);")?;
        tx.execute("INSERT INTO metadata VALUES(?,?)", [FORMAT, FIXED])?;
        tx.execute("INSERT INTO commits VALUES(0,?)", [genesis()])?;
        tx.commit()?;
        drop(conn);
        Self::open(path)
    }
    pub fn open(path: &Path) -> Result<Self> {
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        conn.execute_batch(
            "PRAGMA synchronous=FULL; PRAGMA mmap_size=0; PRAGMA cache_size=-32768;",
        )?;
        let (format, source): (String, String) =
            conn.query_row("SELECT * FROM metadata", [], |r| Ok((r.get(0)?, r.get(1)?)))?;
        ensure!(
            format == FORMAT && source == FIXED,
            "unknown format or runtime"
        );
        let tx = conn.unchecked_transaction()?;
        let (last, _) = cursor(&tx)?;
        let tail: i64 = tx.query_row("SELECT coalesce(max(v),0) FROM facts", [], |r| r.get(0))?;
        ensure!(last == tail, "missing tail");
        if last > 0 {
            ensure!(head(&tx, tx.record(last)?.branch)? == last, "tail mismatch");
        }
        tx.commit()?;
        Ok(Self {
            conn,
            uncertain: false,
        })
    }
    pub fn head(&self, branch: Version) -> Result<Version> {
        head(&self.conn, branch)
    }
    pub fn at(&self, v: Version) -> Result<Record> {
        self.conn.record(v)
    }
    pub fn view(&self, v: Version, show: u32, buyer: u32) -> Result<View> {
        let tx = self.conn.unchecked_transaction()?;
        Batch::new(&*tx, v, 0, 0).view(show, buyer)
    }
    pub fn receipt(&self, v: Version, id: u64) -> Result<Option<Record>> {
        let tx = self.conn.unchecked_transaction()?;
        Lineage::default().lookup(&*tx, v, Key::Request(id))
    }
    pub fn scan(&self, mut visit: impl FnMut(Record) -> Result<()>) -> Result<()> {
        let mut stmt = self.conn.prepare("SELECT * FROM facts ORDER BY v")?;
        let mut rows = stmt.query([])?;
        let mut v = 0;
        while let Some(row) = rows.next()? {
            let record = decode(row)?;
            v += 1;
            ensure!(record.version == v, "gap at {v}");
            visit(record)?;
        }
        Ok(())
    }
    fn transaction<T>(&mut self, apply: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        ensure!(!self.uncertain, "reopen after uncertain commit");
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        ensure!(!tx.table_exists(None, "replica")?, "read-only replica");
        let result = apply(&tx)?;
        self.uncertain = true;
        tx.commit()?;
        self.uncertain = false;
        Ok(result)
    }

    fn commit(
        &mut self,
        branch: Option<Version>,
        from: Version,
        commands: &[Command],
    ) -> Result<(Version, Vec<Record>)> {
        self.transaction(|tx| {
            let (last, digest) = cursor(tx)?;
            let base = match branch {
                Some(b) => head(tx, b)?,
                None => from,
            };
            let (changes, replies) = plan(tx, last, base, branch, commands)?;
            append(tx, &changes, digest)?;
            Ok((branch.unwrap_or(last + 1), replies))
        })
    }

    /// Check the branch head and append a durable receipt in the same transaction.
    /// A matching retry returns its original commit even if the head has moved.
    pub fn write_once(&mut self, request: &WriteRequest) -> Result<Cursor> {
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
        self.transaction(|tx| {
            let base = head(tx, branch)?;
            if let Some(old) = tx.local(branch, base, Key::Write(id))? {
                ensure!(old.command == Some(receipt), "write ID conflict");
                return Ok((old.version, archive::digest_at(tx, old.version)?));
            }
            ensure!(base == expected, "expected head {expected}, found {base}");
            let (last, previous) = cursor(tx)?;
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
            Ok((version, append(tx, &changes, previous)?))
        })
    }

    pub fn write(&mut self, branch: Version, commands: &[Command]) -> Result<Vec<Record>> {
        Ok(self.commit(Some(branch), 0, commands)?.1)
    }
    pub fn fork(&mut self, base: Version) -> Result<Version> {
        Ok(self.commit(None, base, &[])?.0)
    }
    pub fn replay(&mut self, base: Version, tip: Version, source: &str) -> Result<Version> {
        let commands = replay(&self.conn, base, tip, source)?;
        Ok(self.commit(None, base, &commands)?.0)
    }
}
fn genesis() -> [u8; 32] {
    Sha256::new()
        .chain_update(FORMAT)
        .chain_update(FIXED)
        .finalize()
        .into()
}
