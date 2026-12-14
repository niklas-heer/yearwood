//! A portable stream of committed facts followed by coordinator receipts.
//! All staging keys remain unreachable until one conditional publication.
use super::*;
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::{BufWriter, Read, Seek};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    format: String,
    partitioned: bool,
    tips: Vec<Option<Cursor>>,
}

fn line<T: Serialize>(out: &mut impl Write, item: &T) -> Result<()> {
    serde_json::to_writer(&mut *out, item)?;
    out.write_all(b"\n")?;
    Ok(())
}
fn read<T: DeserializeOwned>(input: &mut impl BufRead) -> Result<T> {
    let mut bytes = Vec::new();
    input.take(16 * 1024 * 1024).read_until(b'\n', &mut bytes)?;
    ensure!(
        bytes.last() == Some(&b'\n'),
        "truncated or oversized archive entry"
    );
    Ok(serde_json::from_slice(&bytes)?)
}
fn checksum(input: &mut File) -> Result<String> {
    input.rewind()?;
    let mut hash = Sha256::new();
    let mut bytes = [0; 65536];
    loop {
        let n = input.read(&mut bytes)?;
        if n == 0 {
            break;
        }
        hash.update(&bytes[..n]);
    }
    input.rewind()?;
    Ok(hash.finalize().iter().map(|b| format!("{b:02x}")).collect())
}

// Check the parent's identity, digest chain and all derived indexes using
// the same receiver as a follower. Hold only one partition open at a time.
fn history(
    header: &Header,
    mut next: impl FnMut(usize, Option<Cursor>) -> Result<Commit>,
) -> Result<()> {
    ensure!(
        header.format == "yearwood-cluster-1"
            && (1..=32).contains(&header.tips.len())
            && (header.partitioned || header.tips.len() == 1),
        "unknown cluster archive"
    );
    for (i, &target) in header.tips.iter().enumerate() {
        let Some(target) = target else { continue };
        let work = tempfile::tempdir()?;
        let path = work.path().join("replica");
        Database::create_replica(&path)?;
        let mut db = Database::open(&path)?;
        let mut cursor = None;
        while cursor != Some(target) {
            let commit = next(i, cursor)?;
            let tip = commit.cursor()?;
            ensure!(
                tip.0 <= target.0 && tip.0 > cursor.map_or(0, |c| c.0),
                "invalid archive position"
            );
            db.apply_commit(commit)?;
            cursor = Some(tip);
        }
        db.verify()?;
    }
    Ok(())
}

pub fn backup(config: &str, scope: &str, dest: &Path) -> Result<String> {
    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    ensure!(!dest.try_exists()?, "archive already exists");
    let mut file = tempfile::NamedTempFile::new_in(parent)?;
    let mut t = Transport::connect(config, scope)?;
    let header: Header = t.call(json!({"op":"capture"}))?;
    {
        let mut out = BufWriter::new(file.as_file_mut());
        line(&mut out, &header)?;
        history(&header, |part, base| {
            let commit: Commit =
                t.call(json!({"op":"next","part":part,"after":base.map_or(0,|c|c.0)}))?;
            line(&mut out, &commit)?;
            Ok(commit)
        })?;
        loop {
            let page: Vec<Value> = t.call(json!({"op":"metadata"}))?;
            line(&mut out, &page)?;
            if page.is_empty() {
                break;
            }
        }
        out.flush()?;
    }
    file.as_file().sync_all()?;
    let digest = checksum(file.as_file_mut())?;
    file.persist_noclobber(dest)?;
    #[cfg(unix)]
    File::open(parent)?.sync_all()?;
    Ok(digest)
}

pub fn restore(config: &str, scope: &str, source: &Path, expected: &str) -> Result<()> {
    // Do not reopen an operator path between checking it and staging data.
    let mut copy = tempfile::tempfile()?;
    std::io::copy(&mut File::open(source)?, &mut copy)?;
    ensure!(
        checksum(&mut copy)? == expected,
        "cluster archive digest mismatch"
    );
    let mut input = BufReader::new(copy);
    let header: Header = read(&mut input)?;
    let mut t = Transport::connect(config, scope)?;
    ensure!(
        t.call::<bool>(json!({"op":"recover","header":header}))?,
        "recovery refused"
    );
    history(&header, |part, base| {
        let commit: Commit = read(&mut input)?;
        let tip = commit.cursor()?;
        ensure!(
            t.call::<bool>(
                json!({"op":"stage","part":part,"base":base,"tip":tip,"commit":commit})
            )?,
            "staging failed"
        );
        Ok(commit)
    })?;
    loop {
        let page: Vec<Value> = read(&mut input)?;
        if page.is_empty() {
            break;
        }
        ensure!(
            t.call::<bool>(json!({"op":"restore_metadata","page":page}))?,
            "metadata restore failed"
        );
    }
    ensure!(input.fill_buf()?.is_empty(), "archive has trailing bytes");
    ensure!(
        t.call::<bool>(json!({"op":"finish"}))?,
        "destination was claimed during restore"
    );
    Ok(())
}
