//! An archive carries a consistent prefix of the commit chain. Indexes and
//! heads are rebuilt from records, never copied from SQLite pages.
use super::*;
use crate::paged::transfer::publish;
use std::io::{BufReader, BufWriter, Read, Write};

const MAGIC: &[u8; 4] = b"YWA2";
type DigestBytes = [u8; 32];

fn read<const N: usize>(input: &mut impl Read) -> Result<[u8; N]> {
    let mut buffer = [0; N];
    input.read_exact(&mut buffer)?;
    Ok(buffer)
}
pub(super) fn digest_at(conn: &Connection, v: i64) -> Result<DigestBytes> {
    conn.prepare_cached("SELECT digest FROM commits WHERE tip=?")?
        .query_row([v], |row| row.get(0))
        .optional()?
        .with_context(|| format!("history diverged at {v}: no matching commit boundary"))
}

// Each batch ends at a stored commit boundary. A replay batch can also
// include the fork that precedes the replacement rule.
fn batches(
    conn: &Connection,
    start: (i64, DigestBytes),
    mut visit: impl FnMut(&[Record], DigestBytes) -> Result<()>,
) -> Result<()> {
    let (mut last, mut previous) = start;
    ensure!(
        digest_at(conn, last)? == previous,
        "history diverged at {last}"
    );
    let mut commits = conn.prepare("SELECT tip,digest FROM commits WHERE tip>? ORDER BY tip")?;
    let mut ends = commits.query([last])?;
    let mut stmt = conn.prepare("SELECT * FROM facts WHERE v>? ORDER BY v")?;
    let mut rows = stmt.query([last])?;
    while let Some(end) = ends.next()? {
        let tip: i64 = end.get(0)?;
        ensure!(tip - last <= MAX_BATCH as i64 + 1, "oversized commit");
        let mut records = Vec::new();
        let mut hash = Sha256::new().chain_update(previous);
        while last < tip {
            let r = decode(rows.next()?.context("short history")?)?;
            last += 1;
            ensure!(r.version == last, "gap at {last}");
            hash_record(&mut hash, &r, &encode(&r)?)?;
            records.push(r);
        }
        previous = hash.finalize().into();
        ensure!(
            previous == end.get::<_, DigestBytes>(1)?,
            "digest mismatch at {tip}"
        );
        visit(&records, previous)?;
    }
    ensure!(rows.next()?.is_none(), "uncommitted tail");
    Ok(())
}

impl Database {
    pub fn export(&self, dest: &Path) -> Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        let (last, expected) = cursor(&tx)?;
        publish(dest, |path| {
            let mut out = BufWriter::new(File::create_new(path)?);
            out.write_all(MAGIC)?;
            out.write_all(FORMAT.as_bytes())?;
            out.write_all(FIXED.as_bytes())?;
            out.write_all(&genesis())?;
            out.write_all(&last.to_le_bytes())?;
            out.write_all(&expected)?;
            batches(&tx, (0, genesis()), |records, digest| {
                out.write_all(&u32::try_from(records.len())?.to_le_bytes())?;
                out.write_all(&digest)?;
                for r in records {
                    let bytes = encode(r)?;
                    for v in [r.branch, r.parent] {
                        out.write_all(&v.to_le_bytes())?;
                    }
                    out.write_all(&u32::try_from(bytes.len())?.to_le_bytes())?;
                    out.write_all(&bytes)?;
                }
                Ok(())
            })?;
            out.flush()?;
            Ok(())
        })
    }

    pub fn restore(archive: &Path, dest: &Path) -> Result<()> {
        let mut input = BufReader::new(File::open(archive)?);
        ensure!(
            &read::<4>(&mut input)? == MAGIC
                && read::<{ FORMAT.len() }>(&mut input)? == FORMAT.as_bytes()
                && read::<{ FIXED.len() }>(&mut input)? == FIXED.as_bytes()
                && read::<32>(&mut input)? == genesis(),
            "unknown archive"
        );
        let last = i64::from_le_bytes(read(&mut input)?);
        let expected = read::<32>(&mut input)?;
        publish(dest, |path| {
            let mut db = Self::create(path)?;
            let mut v = 0;
            while v < last {
                let count = u32::from_le_bytes(read(&mut input)?);
                ensure!(
                    (1..=MAX_BATCH + 1).contains(&(count as usize)) && i64::from(count) <= last - v,
                    "invalid commit size"
                );
                let digest = read::<32>(&mut input)?;
                let mut records = Vec::new();
                for _ in 0..count {
                    v += 1;
                    let branch = i64::from_le_bytes(read(&mut input)?);
                    let parent = i64::from_le_bytes(read(&mut input)?);
                    let len = u32::from_le_bytes(read(&mut input)?) as usize;
                    ensure!(len <= 128 * 1024, "oversized record");
                    let mut data = vec![0; len];
                    input.read_exact(&mut data)?;
                    let record = unpack(v, branch, parent, &data)?;
                    ensure!(encode(&record)? == data, "noncanonical record");
                    records.push(record);
                }
                db.receive(&records, digest)?;
            }
            ensure!(
                input.read(&mut [0])? == 0 && cursor(&db.conn)? == (last, expected),
                "wrong archive tail"
            );
            db.verify()
        })
    }

    fn receive(&mut self, records: &[Record], digest: DigestBytes) -> Result<()> {
        ensure!(!self.uncertain, "reopen after uncertain commit");
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (mut last, previous) = cursor(&tx)?;
        let first = records.first().context("empty commit")?;
        let mut parent = if first.command.is_none() {
            if first.parent != 0 {
                tx.record(first.parent)?;
            }
            first.parent
        } else {
            head(&tx, first.branch)?
        };
        for r in records {
            last = last.checked_add(1).context("version overflow")?;
            ensure!(
                r.version == last && r.branch == first.branch && r.parent == parent,
                "broken ancestry at {last}"
            );
            parent = last;
        }
        ensure!(
            append(&tx, records, previous)? == digest,
            "wrong digest at {last}"
        );
        self.uncertain = true;
        tx.commit()?;
        self.uncertain = false;
        Ok(())
    }

    /// Check every fact, commit and derived pointer without executing a rule.
    pub fn verify(&self) -> Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        let mut heads = 1i64;
        let mut pointers = 0i64;
        let mut postings = 0i64;
        let mut lookup =
            tx.prepare("SELECT 1 FROM changes WHERE b=? AND kind=? AND id=? AND v=?")?;
        batches(&tx, (0, genesis()), |records, _| {
            let mut projection = tables::Projection::default();
            for r in records {
                postings += projection.visit(&tx, r, true)?;
                if r.command.is_none() {
                    heads += 1;
                }
                let mut ok = true;
                r.keys(|key| {
                    let (kind, id) = key_parts(key);
                    pointers += 1;
                    ok &= matches!(
                        lookup.exists(params![r.branch, kind, id, r.version]),
                        Ok(true)
                    );
                });
                ensure!(ok, "missing row index at {}", r.version);
            }
            Ok(())
        })?;
        let actual: i64 = tx.query_row("SELECT count(*) FROM changes", [], |row| row.get(0))?;
        ensure!(pointers == actual, "unexpected row index");
        if tx.table_exists(None, "postings")? {
            let actual: i64 =
                tx.query_row("SELECT count(*) FROM postings", [], |row| row.get(0))?;
            ensure!(postings == actual, "unexpected table index");
        }
        let actual: i64 = tx.query_row("SELECT count(*) FROM heads", [], |row| row.get(0))?;
        // A head has to name a fact on its own branch, and no fact
        // on that branch may be newer. Avoid sorting the entire history.
        let invalid: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM heads h LEFT JOIN facts f ON f.v=h.tip
             WHERE (h.b!=0 OR h.tip IS NOT 0) AND f.b IS NOT h.b)",
            [],
            |row| row.get(0),
        )?;
        let missing: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM facts f LEFT JOIN heads h ON f.b=h.b
             WHERE h.tip IS NULL OR h.tip<f.v)",
            [],
            |row| row.get(0),
        )?;
        ensure!(
            heads == actual && !invalid && !missing,
            "branch heads differ from history"
        );
        Ok(())
    }
}

impl Database {
    /// A replica accepts complete incoming commits only.
    pub fn create_replica(path: &Path) -> Result<()> {
        publish(path, |temp| {
            let db = Self::create(temp)?;
            db.conn
                .execute_batch("CREATE TABLE replica(marker INTEGER)")?;
            Ok(())
        })
    }

    /// Pull a consistent prefix into a local follower. Return the number of
    /// new records. On interruption the next pull resumes at a commit boundary.
    pub fn sync(&self, replica: &mut Database) -> Result<i64> {
        ensure!(
            replica.conn.table_exists(None, "replica")?,
            "destination must be a replica"
        );
        ensure!(!replica.uncertain, "reopen after uncertain commit");
        let tx = self.conn.unchecked_transaction()?;
        ensure!(
            !tx.table_exists(None, "replica")?,
            "expected a writable source"
        );
        let end = cursor(&tx)?;
        let start = cursor(&replica.conn)?;
        ensure!(start.0 <= end.0, "source is behind replica");
        batches(&tx, start, |records, digest| {
            replica.receive(records, digest)
        })?;
        ensure!(cursor(&replica.conn)? == end, "replica changed during sync");
        Ok(end.0 - start.0)
    }
}

/// A single complete commit for loopback replication. The digest covers
/// the previous prefix and the exact records in order.
#[derive(Serialize, Deserialize)]
pub struct Commit {
    records: Vec<Record>,
    digest: DigestBytes,
}
pub type Cursor = (Version, DigestBytes);

impl Database {
    pub fn replica_cursor(&self) -> Result<Cursor> {
        ensure!(
            self.conn.table_exists(None, "replica")?,
            "destination must be a replica"
        );
        ensure!(!self.uncertain, "reopen after uncertain commit");
        cursor(&self.conn)
    }

    /// A matching prefix stays confirmed after this replica advances.
    pub fn confirmed(&self, (version, digest): Cursor) -> Result<bool> {
        ensure!(version > 0, "expected a committed write");
        if self.replica_cursor()?.0 < version {
            return Ok(false);
        }
        ensure!(
            digest_at(&self.conn, version)? == digest,
            "history diverged at {version}"
        );
        Ok(true)
    }

    /// Return the next commit, or None at the head of the source.
    pub fn next_commit(&self, after: Cursor) -> Result<Option<Commit>> {
        let tx = self.conn.unchecked_transaction()?;
        ensure!(
            !tx.table_exists(None, "replica")?,
            "expected a writable source"
        );
        ensure!(
            after.0 >= 0 && digest_at(&tx, after.0)? == after.1,
            "history diverged at {}",
            after.0
        );
        let end: Option<Cursor> = tx
            .query_row(
                "SELECT tip,digest FROM commits WHERE tip>? ORDER BY tip LIMIT 1",
                [after.0],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((tip, digest)) = end else {
            return Ok(None);
        };
        ensure!(tip - after.0 <= MAX_BATCH as i64 + 1, "oversized commit");
        let mut stmt = tx.prepare("SELECT * FROM facts WHERE v>? AND v<=? ORDER BY v")?;
        let mut rows = stmt.query([after.0, tip])?;
        let mut records = Vec::new();
        let mut size = 0;
        while let Some(row) = rows.next()? {
            size += row.get_ref(3)?.as_blob()?.len();
            ensure!(
                size <= 4 * 1024 * 1024,
                "commit exceeds service limit, use file sync"
            );
            records.push(decode(row)?);
        }
        ensure!(records.len() == (tip - after.0) as usize, "short history");
        Ok(Some(Commit { records, digest }))
    }

    /// The caller must trust the source. A hash chain cannot authenticate a writer.
    pub fn apply_commit(&mut self, commit: Commit) -> Result<()> {
        self.replica_cursor()?;
        ensure!(commit.records.len() <= MAX_BATCH + 1, "oversized commit");
        for r in &commit.records {
            let data = encode(r)?;
            ensure!(
                unpack(r.version, r.branch, r.parent, &data)? == *r,
                "invalid record"
            );
        }
        self.receive(&commit.records, commit.digest)
    }
}
