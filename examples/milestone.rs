//! Linux benchmark. Each group commits up to 10,000 Morrow decisions.
use anyhow::{Context, Result, bail, ensure};
use sha2::{Digest, Sha256};
use std::{env, fs, path::Path, time::Instant};
use yearwood::{
    Decision, Policy, Receipt, Request, Seats,
    paged::{Entry, Id, Paged},
};

fn report() -> Result<()> {
    let group = fs::read_to_string("/proc/self/cgroup")?;
    let path = group
        .trim()
        .strip_prefix("0::")
        .context("requires cgroup v2")?;
    for name in [
        "memory.max",
        "memory.swap.max",
        "memory.peak",
        "memory.events",
    ] {
        println!(
            "{name} {}",
            fs::read_to_string(format!("/sys/fs/cgroup{path}/{name}"))?
                .trim()
                .replace('\n', " ")
        );
    }
    let status = fs::read_to_string("/proc/self/status")?;
    for l in status
        .lines()
        .filter(|l| l.starts_with("VmHWM") || l.starts_with("VmPeak"))
    {
        println!("{l}");
    }
    Ok(())
}
fn request(i: Id, wide: bool) -> Request {
    Request {
        id: i as u64 + 1,
        buyer: ((i % 10 + if wide { i / 10 } else { 0 }) % 4) as u8,
        quantity: 1,
    }
}
fn create(db: &mut Paged, wide: bool, n: Id) -> Result<()> {
    let now = Instant::now();
    for start in (0..n).step_by(10000) {
        db.write(|batch| {
            let mut branch = 0;
            for i in start..(start + 10000).min(n) {
                if wide && i % 10 == 0 {
                    branch = batch.fork(0)?;
                }
                batch.book(branch, request(i, wide), Policy::Fixed)?;
            }
            Ok(())
        })?;
        if (start + 10000) % 10000000 == 0 {
            println!("requests={} elapsed={:?}", start + 10000, now.elapsed());
        }
    }
    Ok(())
}

fn expected(v: Id, wide: bool) -> Entry {
    let (show, branch, count) = if wide {
        ((v - 1) / 11, v - (v - 1) % 11, (v - 1) % 11)
    } else {
        (0, 0, v)
    };
    if count == 0 {
        return Entry {
            branch,
            ..Entry::default()
        };
    }
    let mut seats = Seats::default();
    for j in 0..count.min(3) {
        seats.0[((show + j) % 4) as usize] = 1;
    }
    let id = (show * 10 + count) as u64;
    let buyer = if wide {
        show + count - 1
    } else {
        (count - 1) % 10
    };
    let request = Request {
        id,
        buyer: (buyer % 4) as u8,
        quantity: 1,
    };
    let decision = if count <= 3 {
        Decision::Sold
    } else {
        Decision::Full
    };
    Entry {
        branch,
        parent: v - 1,
        high: id,
        seats,
        receipt: Some(Receipt {
            request,
            policy: Policy::Fixed,
            decision,
        }),
    }
}
fn digest(hash: Sha256) -> String {
    hash.finalize().iter().map(|b| format!("{b:02x}")).collect()
}
fn verify(db: &Paged, wide: bool, n: Id) -> Result<()> {
    let mut hash = Sha256::new();
    let mut count = 0;
    db.scan(|v, e| {
        ensure!(e == expected(v, wide), "wrong state at {v}");
        if let Some(r) = e.receipt {
            hash.update(serde_json::to_vec(&r)?);
            hash.update(e.seats.0);
            count += 1;
            if wide && count == 10_000_000 {
                ensure!(
                    digest(hash.clone())
                        == "674289e97ae125fb4dcbec56757e9d0e3a5d9354fa48a49ec3ced30145a763ed",
                    "digest differs from scale"
                );
            }
        }
        Ok(())
    })?;
    ensure!(count == n);
    let mut heads = 0;
    db.scan_heads(|branch, tip| {
        let pair = if !wide {
            (0, n)
        } else if heads == 0 {
            (0, 0)
        } else {
            (heads * 11 - 10, heads * 11)
        };
        ensure!(pair == (branch, tip), "wrong head {branch}");
        heads += 1;
        Ok(())
    })?;
    ensure!(heads == if wide { n / 10 + 1 } else { 1 });
    println!("checked={count} heads={heads} sha256={}", digest(hash));
    Ok(())
}
fn probe(db: &Paged, wide: bool, n: Id, start: Instant) -> Result<()> {
    let branch = if wide { 11 * (n / 10 / 3) + 1 } else { 0 };
    ensure!(db.head(branch)? == if wide { branch + 10 } else { n });
    ensure!(db.at(branch + 2)? == expected(branch + 2, wide));
    println!("ready_us={}", start.elapsed().as_micros());
    Ok(())
}
fn random(db: &Paged, wide: bool) -> Result<()> {
    let mut times = Vec::with_capacity(10000);
    let mut x = 1_u64;
    let last = db.last()? as u64;
    for _ in 0..10000 {
        x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
        let id = (x % last + 1) as Id;
        let t = Instant::now();
        let e = db.at(id)?;
        times.push(t.elapsed().as_nanos());
        ensure!(e == expected(id, wide));
    }
    times.sort_unstable();
    println!(
        "random_ns p50={} p95={} p99={} max={}",
        times[4999], times[9499], times[9899], times[9999]
    );
    Ok(())
}
fn extend(db: &mut Paged, wide: bool, start: Instant) -> Result<()> {
    let last = db.last()?;
    let pos = if wide { 2 } else { 1 };
    let branch = db.write(|b| {
        let fork = b.fork(pos)?;
        ensure!(b.book(fork, request(0, wide), Policy::Fixed)? == pos);
        let change = Request {
            buyer: 3,
            ..request(1, wide)
        };
        ensure!(b.book(fork, change, Policy::Fixed)? == fork + 1);
        Ok(fork)
    })?;
    println!("commit_us={}", start.elapsed().as_micros());
    ensure!(branch == last + 1);
    // Leave the committed WAL for the next process, skipping SQLite close.
    report()?;
    std::process::exit(0);
}
fn resume(db: &mut Paged, wide: bool, n: Id, start: Instant) -> Result<()> {
    let branch = if wide { n + n / 10 + 1 } else { n + 1 };
    let pos = if wide { 2 } else { 1 };
    ensure!(db.head(branch)? == branch + 1 && db.at(branch)?.parent == pos);
    let e = db.at(branch + 1)?;
    ensure!(e.parent == branch && e.seats == Seats([1, 0, 0, 1]));
    ensure!(db.at(pos + 1)? == expected(pos + 1, wide));
    println!("recovered_us={}", start.elapsed().as_micros());
    let change = Request {
        buyer: 3,
        ..request(1, wide)
    };
    ensure!(db.write(|b| b.book(branch, change, Policy::Fixed))? == branch + 1);
    ensure!(db.last()? == branch + 1);
    Ok(())
}
fn retry(db: &mut Paged, n: Id, full: bool) -> Result<()> {
    for i in [n - 1, n - 10000, n - 1000000, if full { 0 } else { -1 }] {
        if i < 0 {
            continue;
        }
        let now = Instant::now();
        ensure!(db.write(|b| b.book(0, request(i, false), Policy::Fixed))? == i + 1);
        println!("distance={} elapsed={:?}", n - i, now.elapsed());
    }
    Ok(())
}
// Stripe the same number of requests over 10,000 active branches. Multiplication
// by an odd number permutes the unsigned ID space without collisions.
fn mixed(path: &Path, n: Id, shuffled: bool) -> Result<()> {
    const BRANCHES: Id = 10_000;
    ensure!(n % BRANCHES == 0);
    let mut db = Paged::file(path, true)?;
    db.index_requests()?;
    db.write(|b| {
        for branch in 1..=BRANCHES {
            ensure!(b.fork(0)? == branch);
        }
        Ok(())
    })?;
    let request = |i: Id| Request {
        id: if shuffled {
            (i as u64).wrapping_mul(6364136223846793005)
        } else {
            i as u64
        },
        buyer: ((i / BRANCHES) % 4) as u8,
        quantity: 1,
    };
    let start = Instant::now();
    for base in (0..n).step_by(BRANCHES as usize) {
        db.write(|b| {
            for j in 0..BRANCHES {
                let i = base + j;
                ensure!(b.book(j + 1, request(i), Policy::Fixed)? == BRANCHES + i + 1);
            }
            Ok(())
        })?;
    }
    drop(db);
    println!(
        "mixed shuffled={shuffled} writes={n} elapsed={:?} bytes={}",
        start.elapsed(),
        fs::metadata(path)?.len()
    );
    let mut db = Paged::file(path, false)?;
    let t = Instant::now();
    db.write(|b| {
        for i in 0..BRANCHES {
            ensure!(b.book(i + 1, request(i), Policy::Fixed)? == BRANCHES + i + 1);
        }
        Ok(())
    })?;
    ensure!(db.last()? == n + BRANCHES);
    println!("retried={BRANCHES} elapsed={:?}", t.elapsed());
    report()
}
fn single(path: &Path, n: Id) -> Result<()> {
    ensure!(
        n <= 10_000,
        "latency sample limited to 10,000 individual commits"
    );
    let mut db = Paged::file(path, true)?;
    let mut times = Vec::new();
    let start = Instant::now();
    for i in 0..n {
        let now = Instant::now();
        ensure!(db.write(|b| b.book(0, request(i, false), Policy::Fixed))? == i + 1);
        times.push(now.elapsed().as_micros());
    }
    let elapsed = start.elapsed();
    drop(db);
    times.sort_unstable();
    println!(
        "single commits={n} elapsed={elapsed:?} bytes={} p50_us={} p99_us={}",
        fs::metadata(path)?.len(),
        times[times.len() / 2 - 1],
        times[(times.len() * 99).div_ceil(100) - 1]
    );
    verify(&Paged::file(path, false)?, false, n)?;
    report()
}
fn main() -> Result<()> {
    let t = Instant::now();
    let args: Vec<_> = env::args().skip(1).collect();
    let [action, kind, path, n] = args.as_slice() else {
        bail!("ACTION wide|linear FILE REQUESTS or create mixed|ordered FILE REQUESTS")
    };
    let n: Id = n.parse()?;
    ensure!((10..=100_000_000).contains(&n) && n % 10 == 0);
    let path = Path::new(path);
    if action == "single" && kind == "linear" {
        return single(path, n);
    }
    if action == "create" && matches!(kind.as_str(), "mixed" | "ordered") {
        return mixed(path, n, kind == "mixed");
    }
    let wide = match kind.as_str() {
        "wide" => true,
        "linear" => false,
        _ => bail!("bad shape"),
    };

    #[cfg(target_os = "linux")]
    if action == "evict" {
        return Ok(rustix::fs::fadvise(
            &fs::File::open(path)?,
            0,
            None,
            rustix::fs::Advice::DontNeed,
        )?);
    }
    let mut db = Paged::file(path, action == "create")?;
    if action != "create" {
        let last = if wide { n + n / 10 } else { n };
        ensure!(db.last()? == last + if action == "resume" { 2 } else { 0 });
    }
    match action.as_str() {
        "extend" => extend(&mut db, wide, t)?,
        "resume" => resume(&mut db, wide, n, t)?,
        "retry" if !wide => retry(&mut db, n, false)?,
        "oldest" if !wide => retry(&mut db, n, true)?,
        "index" => db.index_requests()?,
        "verify" => verify(&db, wide, n)?,
        "probe" => probe(&db, wide, n, t)?,
        "random" => random(&db, wide)?,

        "create" => create(&mut db, wide, n)?,
        _ => bail!("bad action"),
    }
    println!("versions={}", db.last()?);
    drop(db);
    println!(
        "{action} {kind} requests={n} bytes={} elapsed={:?}",
        fs::metadata(path)?.len(),
        t.elapsed()
    );
    report()
}
