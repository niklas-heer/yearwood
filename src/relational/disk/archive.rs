//! An archive carries a consistent prefix of the commit chain. Indexes and
//! heads are rebuilt from records, never copied from storage pages.
use super::*;
use std::io::{BufReader, BufWriter, Read, Write};

const MAGIC: &[u8; 4] = b"YWA2";
type DigestBytes = [u8; 32];

fn read<const N: usize>(input: &mut impl Read) -> Result<[u8; N]> {
    let mut buffer = [0; N];
    input.read_exact(&mut buffer)?;
    Ok(buffer)
}
// Keep incomplete files private. A hard link publishes a single closed file
// without replacing a destination that appeared while we were working.
pub(crate) fn publish(dest: &Path, build: impl FnOnce(&Path) -> Result<()>) -> Result<()> {
    ensure!(!dest.try_exists()?, "destination already exists");
    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let dir = tempfile::tempdir_in(parent)?;
    let temp = dir.path().join("transfer");
    build(&temp)?;
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut name = dest.as_os_str().to_owned();
        name.push(suffix);
        ensure!(
            !Path::new(&name).try_exists()?,
            "destination has a SQLite sidecar"
        );
    }
    File::open(&temp)?.sync_all()?;
    fs::hard_link(temp, dest).context("cannot publish new file")?;
    #[cfg(unix)]
    File::open(parent)?.sync_all()?;
    Ok(())
}

fn batches(
    s: &Snapshot,
    (mut last, mut previous): Cursor,
    mut visit: impl FnMut(&[Record], DigestBytes) -> Result<()>,
) -> Result<()> {
    ensure!(s.digest(last)? == previous, "history diverged at {last}");
    let from = last.checked_add(1).context("version overflow")?;
    let mut facts = s.facts.range(from..)?;
    for entry in s.commits.range(from..)? {
        let (end, d) = entry?;
        let tip = end.value();
        ensure!(tip - last <= MAX_BATCH as i64 + 1, "oversized commit");
        let mut records = Vec::new();
        let mut hash = Sha256::new().chain_update(previous);
        while last < tip {
            let (v, data) = facts.next().context("short history")??;
            last += 1;
            ensure!(v.value() == last, "gap at {last}");
            let record = decode(last, data.value())?;
            hash_record(&mut hash, &record, &data.value()[20..])?;
            records.push(record);
        }
        previous = hash.finalize().into();
        ensure!(previous == d.value(), "digest mismatch at {tip}");
        visit(&records, previous)?;
    }
    ensure!(facts.next().is_none(), "uncommitted tail");
    Ok(())
}
fn header(out: &mut impl Write, (last, expected): Cursor) -> Result<()> {
    out.write_all(MAGIC)?;
    out.write_all(FORMAT.as_bytes())?;
    out.write_all(FIXED.as_bytes())?;
    out.write_all(&genesis())?;
    out.write_all(&last.to_le_bytes())?;
    out.write_all(&expected)?;
    Ok(())
}

fn write_commit(out: &mut impl Write, records: &[Record], digest: DigestBytes) -> Result<()> {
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
}

impl Database {
    pub fn export(&self, dest: &Path) -> Result<()> {
        let tx = self.snapshot()?;
        publish(dest, |path| {
            let mut out = BufWriter::new(File::create_new(path)?);
            header(&mut out, tx.cursor()?)?;
            batches(&tx, Self::genesis_cursor(), |records, digest| {
                write_commit(&mut out, records, digest)
            })?;
            out.flush()?;
            Ok(())
        })
    }

    /// Stream a fixed prefix from a trusted writer. Only publish after
    /// checking all links and matching the exact requested commit.
    pub fn snapshot_to(
        dest: &Path,
        target: Cursor,
        mut fetch: impl FnMut(Cursor) -> Result<Option<Commit>>,
    ) -> Result<()> {
        publish(dest, |path| {
            let mut out = BufWriter::new(File::create_new(path)?);
            header(&mut out, target)?;
            let mut cursor = Self::genesis_cursor();
            while cursor.0 < target.0 {
                let commit = fetch(cursor)?.context("writer ended before requested cursor")?;
                let next = commit.cursor()?;
                ensure!(
                    next.0 <= target.0 && commit.records.len() <= MAX_BATCH + 1,
                    "invalid snapshot boundary"
                );
                let mut hash = Sha256::new().chain_update(cursor.1);
                for record in &commit.records {
                    cursor.0 = cursor.0.checked_add(1).context("version overflow")?;
                    ensure!(record.version == cursor.0, "gap in snapshot");
                    hash_record(&mut hash, record, &encode(record)?)?;
                }
                ensure!(
                    DigestBytes::from(hash.finalize()) == next.1,
                    "invalid snapshot digest"
                );
                write_commit(&mut out, &commit.records, next.1)?;
                cursor = next;
            }
            ensure!(cursor == target, "snapshot diverged from requested cursor");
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
            db.rebuild((last, expected), |mut v| {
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
                Ok(Commit { records, digest })
            })?;
            ensure!(input.read(&mut [0])? == 0, "wrong archive tail");
            Ok(())
        })
    }

    /// Verify a stream in a private scratch file. No partial replica is exposed.
    pub fn verify_stream(
        target: Cursor,
        mut fetch: impl FnMut(Version) -> Result<Commit>,
    ) -> Result<()> {
        let work = tempfile::tempdir()?;
        let path = work.path().join("replica");
        Self::initialize(&path, "replica")?;
        Self::open(&path)?.rebuild(target, |v| {
            let commit = fetch(v)?;
            commit.validate()?;
            Ok(commit)
        })
    }

    // Only private files use deferred flushes. Preserve logical boundaries
    // so the next commit can see prior rows, schemas and newly created forks.
    fn rebuild(
        &mut self,
        target: Cursor,
        mut next: impl FnMut(Version) -> Result<Commit>,
    ) -> Result<()> {
        let mut cursor = Self::genesis_cursor();
        let mut since_flush = 0;
        while cursor.0 < target.0 {
            let commit = next(cursor.0)?;
            let tip = commit.cursor()?;
            ensure!(
                tip.0 > cursor.0 && tip.0 <= target.0,
                "invalid archive position"
            );
            since_flush += 1;
            let mut tx = self.engine.begin_write()?;
            if tip.0 == target.0 || since_flush == 128 || commit.records.len() >= 1024 {
                since_flush = 0;
            } else {
                tx.set_durability(redb::Durability::None)?;
            }
            Self::stage(&self.snapshot()?, &tx, &commit.records, commit.digest)?;
            self.finish(tx)?;
            cursor = tip;
        }
        ensure!(
            cursor == target && self.cursor()? == target,
            "wrong archive tail"
        );
        self.verify()
    }

    fn receive(&mut self, records: &[Record], digest: DigestBytes) -> Result<()> {
        self.transaction(|s, tx| Self::stage(s, tx, records, digest).map(Mutation::Staged))
    }

    fn stage(
        s: &Snapshot,
        tx: &WriteTransaction,
        records: &[Record],
        digest: DigestBytes,
    ) -> Result<()> {
        let (mut last, _) = s.cursor()?;
        let first = records.first().context("empty commit")?;
        let mut parent = if first.command.is_none() {
            if first.parent != 0 {
                s.record(first.parent)?;
            }
            first.parent
        } else {
            s.head(first.branch)?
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
            append(tx, s, records)?.1 == digest,
            "wrong digest at {last}"
        );
        Ok(())
    }

    pub fn verify(&self) -> Result<()> {
        let s = self.snapshot()?;
        let mut heads = 1;
        let mut rows = 0;
        let mut posts = 0;
        batches(&s, (0, genesis()), |records, _| {
            project(
                &s,
                records,
                |key| {
                    ensure!(s.changes.get(key)?.is_some(), "missing row index");
                    rows += 1;
                    Ok(())
                },
                |key| {
                    ensure!(s.postings.get(key)?.is_some(), "missing table index");
                    posts += 1;
                    Ok(())
                },
            )?;
            let first = &records[0];
            heads += u64::from(first.command.is_none());
            let tip = s.head(first.branch)?;
            let mut parent = first.parent;
            for r in records {
                ensure!(
                    r.branch == first.branch && r.parent == parent && r.version <= tip,
                    "invalid branch history"
                );
                parent = r.version;
            }
            Ok(())
        })?;
        s.head(0)?;
        ensure!(
            s.heads.len()? == heads && s.changes.len()? == rows && s.postings.len()? == posts,
            "unexpected index entries"
        );
        Ok(())
    }

    pub fn create_replica(path: &Path) -> Result<()> {
        publish(path, |temp| Self::initialize(temp, "replica"))
    }
    pub fn sync(&self, replica: &mut Database) -> Result<i64> {
        let source = self.snapshot()?;
        ensure!(!source.replica, "expected a writable source");
        let end = source.cursor()?;
        let start = replica.replica_cursor()?;
        ensure!(start.0 <= end.0, "source is behind replica");
        batches(&source, start, |records, digest| {
            replica.receive(records, digest)
        })?;
        ensure!(
            replica.replica_cursor()? == end,
            "replica changed during sync"
        );
        Ok(end.0 - start.0)
    }
}

#[derive(Serialize, Deserialize)]
pub struct Commit {
    pub(super) records: Vec<Record>,
    pub(super) digest: DigestBytes,
}
/// A bounded piece of one immutable commit. Never apply a page independently.
#[derive(Serialize, Deserialize)]
pub struct CommitPage {
    tip: Cursor,
    records: Vec<Record>,
}

impl CommitPage {
    /// Compatibility with the original one-message changes protocol.
    pub fn complete(self, after: Cursor) -> Result<Commit> {
        ensure!(
            self.records.first().and_then(|r| r.version.checked_sub(1)) == Some(after.0)
                && self.records.last().map(|r| r.version) == Some(self.tip.0),
            "commit requires paged transfer"
        );
        Ok(Commit {
            records: self.records,
            digest: self.tip.1,
        })
    }
}

impl Commit {
    /// Reassemble a single transaction. Application and snapshot publication
    /// both check the digest before making any part of it visible.
    pub fn fetch(
        after: Cursor,
        mut page: impl FnMut(usize) -> Result<Option<CommitPage>>,
    ) -> Result<Option<Self>> {
        let Some(mut part) = page(0)? else {
            return Ok(None);
        };
        let tip = part.tip;
        ensure!(
            after.0 >= 0 && tip.0 > after.0 && tip.0 - after.0 <= MAX_BATCH as i64 + 1,
            "invalid commit boundary"
        );
        let count = usize::try_from(tip.0 - after.0)?;
        let mut records = Vec::with_capacity(count);
        loop {
            ensure!(
                part.tip == tip
                    && !part.records.is_empty()
                    && part.records.len() <= count - records.len(),
                "invalid commit page"
            );
            for record in part.records {
                ensure!(
                    record.version == after.0 + records.len() as i64 + 1,
                    "gap in commit page"
                );
                records.push(record);
            }
            if records.len() == count {
                return Ok(Some(Self {
                    records,
                    digest: tip.1,
                }));
            }
            part = page(records.len())?.context("missing commit page")?;
        }
    }

    fn validate(&self) -> Result<()> {
        ensure!(self.records.len() <= MAX_BATCH + 1, "oversized commit");
        for r in &self.records {
            let data = encode(r)?;
            ensure!(
                unpack(r.version, r.branch, r.parent, &data)? == *r,
                "invalid record"
            );
        }
        Ok(())
    }
    pub fn cursor(&self) -> Result<Cursor> {
        Ok((
            self.records.last().context("empty commit")?.version,
            self.digest,
        ))
    }
}
pub type Cursor = (Version, DigestBytes);

impl Database {
    pub fn replica_cursor(&self) -> Result<Cursor> {
        let s = self.snapshot()?;
        ensure!(s.replica, "destination must be a replica");
        s.cursor()
    }
    pub fn confirmed(&self, (v, d): Cursor) -> Result<bool> {
        ensure!(v > 0, "expected a committed write");
        if self.replica_cursor()?.0 < v {
            return Ok(false);
        }
        ensure!(self.snapshot()?.digest(v)? == d, "history diverged at {v}");
        Ok(true)
    }
    pub fn next_commit(&self, after: Cursor) -> Result<Option<Commit>> {
        Commit::fetch(after, |offset| self.commit_page(after, offset, false))
    }
    /// Export committed facts from a cluster replica after checking the shard tip.
    pub fn replica_commit(&self, after: Cursor) -> Result<Option<Commit>> {
        Commit::fetch(after, |offset| self.commit_page(after, offset, true))
    }

    /// Offset counts records in the commit immediately following `after`.
    pub fn commit_page(
        &self,
        after: Cursor,
        offset: usize,
        replica: bool,
    ) -> Result<Option<CommitPage>> {
        let s = self.snapshot()?;
        ensure!(s.replica == replica, "wrong source role for transfer");
        ensure!(
            after.0 >= 0 && s.digest(after.0)? == after.1,
            "history diverged at {}",
            after.0
        );
        let from = after.0.checked_add(1).context("version overflow")?;
        let Some((tip, digest)) = s.commits.range(from..)?.next().transpose()? else {
            return Ok(None);
        };
        let tip = tip.value();
        ensure!(tip - after.0 <= MAX_BATCH as i64 + 1, "oversized commit");
        ensure!(offset < (tip - after.0) as usize, "invalid commit offset");
        let start = from + offset as i64;
        let mut records = Vec::new();
        let mut size = 0;
        for entry in s.facts.range(start..=tip)? {
            let (v, data) = entry?;
            ensure!(v.value() == start + records.len() as i64, "gap in history");
            size += data.value().len();
            if size > 4 * 1024 * 1024 {
                break;
            }
            records.push(decode(v.value(), data.value())?);
        }
        ensure!(!records.is_empty(), "short or oversized history record");
        Ok(Some(CommitPage {
            records,
            tip: (tip, digest.value()),
        }))
    }
    /// The caller must trust the source. A hash chain cannot authenticate a writer.
    pub fn apply_commit(&mut self, commit: Commit) -> Result<()> {
        self.replica_cursor()?;
        commit.validate()?;
        self.receive(&commit.records, commit.digest)
    }
}
