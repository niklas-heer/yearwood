//! Synthetic Linux scale and fork probes. See docs/relational.md.
use anyhow::{Context, Result, bail, ensure};
use std::{env, fs, path::Path, time::Instant};
use yearwood::{
    Decision,
    relational::{Command, Database, MAX_BATCH, Record},
};
const BUYERS: u32 = 256;
const CAPACITY: u32 = BUYERS * 2;
fn book(i: u64) -> Command {
    Command::Book {
        id: i + 1,
        show: (i / MAX_BATCH as u64) as u32,
        buyer: (i % MAX_BATCH as u64) as u32 % BUYERS,
        quantity: 1,
    }
}
fn check(r: Record, offset: i64, i: u64) -> Result<()> {
    let count = (i % MAX_BATCH as u64) as u32 + 1;
    let o = r.outcome.context("missing result")?;
    ensure!(
        r.branch == 0
            && r.version == offset + i as i64 + 1
            && r.parent == r.version - 1
            && r.command == Some(book(i))
            && o.rule == 0
            && o.sold == count.min(CAPACITY)
            && o.owned == count.div_ceil(BUYERS).min(2)
            && o.decision
                == if count <= CAPACITY {
                    Decision::Sold
                } else {
                    Decision::Full
                },
        "wrong receipt {i}"
    );
    Ok(())
}
fn create(path: &Path, n: u64, start: Instant) -> Result<()> {
    let mut db = Database::create(path)?;
    db.write(
        0,
        &(0..BUYERS)
            .map(|id| Command::Buyer {
                id,
                name: format!("buyer {id}"),
            })
            .collect::<Vec<_>>(),
    )?;
    db.write(
        0,
        &(0..(n / MAX_BATCH as u64) as u32)
            .map(|id| Command::Show {
                id,
                title: format!("show {id}"),
                capacity: CAPACITY,
            })
            .collect::<Vec<_>>(),
    )?;
    for first in (0..n).step_by(MAX_BATCH) {
        let end = first + MAX_BATCH as u64;
        db.write(0, &(first..end).map(book).collect::<Vec<_>>())?;
        if end.is_multiple_of(10_000_000) {
            println!("requests={end} elapsed={:?}", start.elapsed());
        }
    }
    drop(db);
    println!(
        "bytes={} elapsed={:?}",
        fs::metadata(path)?.len(),
        start.elapsed()
    );
    Ok(())
}
fn sample(db: &mut Database, path: &Path, offset: i64, n: u64) -> Result<()> {
    let mut x = 1_u64;
    let mut times = Vec::new();
    for _ in 0..10000 {
        x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
        let i = x % n;
        let now = Instant::now();
        let r = db.at(offset + i as i64 + 1)?;
        times.push(now.elapsed().as_nanos());
        check(r, offset, i)?;
    }
    times.sort_unstable();
    println!(
        "receipt_ns p50={} p95={} p99={}",
        times[4999], times[9499], times[9899]
    );
    let tip = db.head(0)?;
    let now = Instant::now();
    ensure!(db.write(0, &[book(0)])?[0].version == offset + 1);
    println!("oldest_retry_us={}", now.elapsed().as_micros());
    let wal = || fs::metadata(format!("{}-wal", path.display())).map_or(0, |m| m.len());
    let before = wal();
    let now = Instant::now();
    let mut b = db.fork(tip)?;
    let fork = now.elapsed();
    let after = wal();
    let audit =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let copied: i64 = audit.query_row(
        "SELECT coalesce(sum(length(data)),0) FROM changes JOIN facts USING(v) WHERE changes.b=?",
        [b],
        |row| row.get(0),
    )?;
    ensure!(copied == 0, "unexpected copied rows");
    drop(audit);
    let now = Instant::now();
    db.write(
        b,
        &[Command::Buyer {
            id: BUYERS,
            name: "child".into(),
        }],
    )?;
    println!(
        "fork={fork:?} row_bytes_copied={copied} wal_growth={} first_write={:?} first_write_wal_growth={}",
        after - before,
        now.elapsed(),
        wal() - after
    );
    for depth in 1..=1000 {
        if depth > 1 {
            b = db.fork(db.head(b)?)?;
            let id = (depth as u64).wrapping_mul(6364136223846793005);
            db.write(
                b,
                &[Command::Book {
                    id,
                    show: 0,
                    buyer: 0,
                    quantity: 1,
                }],
            )?;
        }
        if [1, 10, 100, 1000].contains(&depth) {
            let t = Instant::now();
            let v = db.head(b)?;
            let view = db.view(v, 0, 0)?;
            ensure!(view.sold == CAPACITY && view.owned == 2);
            let join = t.elapsed();
            ensure!(
                db.receipt(v, 1)?
                    .context("missing inherited receipt")?
                    .version
                    == offset + 1
            );
            println!(
                "depth={depth} join={join:?} retry_lookup={:?}",
                t.elapsed() - join
            );
        }
    }
    ensure!(db.head(0)? == tip);
    Ok(())
}
// Every request sells. Permute the request space to defeat increasing-ID shortcuts.
fn shuffled(path: &Path, n: u64, start: Instant) -> Result<()> {
    let mut db = Database::create(path)?;
    db.write(
        0,
        &(0..MAX_BATCH as u32)
            .map(|id| Command::Buyer {
                id,
                name: id.to_string(),
            })
            .collect::<Vec<_>>(),
    )?;
    let request = |i: u64| Command::Book {
        id: i.wrapping_mul(6364136223846793005),
        show: (i / MAX_BATCH as u64) as u32,
        buyer: (i % MAX_BATCH as u64) as u32,
        quantity: 1,
    };
    for first in (0..n).step_by(MAX_BATCH) {
        let show = (first / MAX_BATCH as u64) as u32;
        db.write(
            0,
            &[Command::Show {
                id: show,
                title: show.to_string(),
                capacity: MAX_BATCH as u32,
            }],
        )?;
        let replies = db.write(
            0,
            &(first..first + MAX_BATCH as u64)
                .map(request)
                .collect::<Vec<_>>(),
        )?;
        for (i, r) in replies.iter().enumerate() {
            let o = r.outcome.context("no receipt")?;
            ensure!(o.decision == Decision::Sold && o.owned == 1 && o.sold == i as u32 + 1);
        }
    }
    drop(db);
    println!(
        "shuffled sales={n} elapsed={:?} bytes={}",
        start.elapsed(),
        fs::metadata(path)?.len()
    );
    let mut db = Database::open(path)?;
    let v = db.head(0)?;
    let now = Instant::now();
    for first in (0..n).step_by(MAX_BATCH) {
        let records = db.write(
            0,
            &(first..first + MAX_BATCH as u64)
                .rev()
                .map(request)
                .collect::<Vec<_>>(),
        )?;
        for r in records {
            ensure!(
                r.version <= v && r.outcome.context("missing result")?.decision == Decision::Sold
            );
        }
    }
    ensure!(db.head(0)? == v);
    println!("checked retries={n} elapsed={:?}", now.elapsed());
    Ok(())
}
fn main() -> Result<()> {
    let start = Instant::now();
    let args: Vec<_> = env::args().skip(1).collect();
    let [action, path, n] = args.as_slice() else {
        bail!("create|probe|verify|sample|depth|shuffled FILE COUNT")
    };
    let n: u64 = n.parse()?;
    ensure!(n > 0 && n <= 100_000_000 && n.is_multiple_of(MAX_BATCH as u64));
    let offset = (n / MAX_BATCH as u64) as i64 + i64::from(BUYERS);
    let path = Path::new(path);
    if action == "shuffled" {
        shuffled(path, n, start)?;
    } else if action == "create" {
        create(path, n, start)?;
    } else {
        let mut db = Database::open(path)?;
        ensure!(db.head(0)? == offset + n as i64);
        match action.as_str() {
            "verify" => {
                let mut count = 0;
                db.scan(|r| {
                    if r.version > offset {
                        check(r, offset, count)?;
                        count += 1;
                    }
                    Ok(())
                })?;
                ensure!(count == n);
                println!("checked={count} elapsed={:?}", start.elapsed());
            }
            "probe" => {
                let view = db.view(offset + 1, 0, 0)?;
                ensure!(
                    view.sold == 1
                        && view.owned == 1
                        && view.title == "show 0"
                        && view.name == "buyer 0"
                );
                println!("ready_us={}", start.elapsed().as_micros());
            }
            "depth" => {
                let tip = db.head(0)?;
                for depth in [1, 10, 100, 1000] {
                    let v = tip + depth * 2;
                    let mut joins = Vec::new();
                    let mut retries = Vec::new();
                    for _ in 0..21 {
                        let now = Instant::now();
                        let view = db.view(v, 0, 0)?;
                        joins.push(now.elapsed());
                        ensure!(view.owned == 2 && view.sold == CAPACITY);
                        let now = Instant::now();
                        ensure!(
                            db.receipt(v, 1)?.context("missing receipt")?.version == offset + 1
                        );
                        retries.push(now.elapsed());
                    }
                    joins.sort_unstable();
                    retries.sort_unstable();
                    println!(
                        "depth={depth} median_join={:?} median_lookup={:?}",
                        joins[10], retries[10]
                    );
                }
            }
            "sample" => sample(&mut db, path, offset, n)?,
            _ => bail!("unknown action"),
        }
    }
    let status = fs::read_to_string("/proc/self/status")?;
    for line in status
        .lines()
        .filter(|l| l.starts_with("VmHWM") || l.starts_with("VmPeak"))
    {
        println!("{line}");
    }
    if let Some(group) = fs::read_to_string("/proc/self/cgroup")?
        .trim()
        .strip_prefix("0::")
    {
        for name in [
            "memory.max",
            "memory.swap.max",
            "memory.peak",
            "memory.events",
        ] {
            if let Ok(value) = fs::read_to_string(format!("/sys/fs/cgroup{group}/{name}")) {
                println!("{name} {}", value.trim().replace('\n', " "));
            }
        }
    }
    Ok(())
}
