//! An isolated command stream and an offline, reproducible pricing exercise.
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    fs::File,
    io::{self, BufRead, Read, Write},
    path::Path,
};
use yearwood::relational::{Command, Database, Version};

/// Only allow mutations on the branch that this session owns. Use
/// parsed JSON so authorization and execution see exactly the same fields.
fn request(db: &mut Database, branch: &mut Version, from: Version, line: &[u8]) -> Result<Value> {
    let mut op: Value = serde_json::from_slice(line)?;
    match op["op"].as_str() {
        Some("start_replay") => {
            ensure!(
                op.get("from").is_none_or(|b| b.as_i64() == Some(from)),
                "outside session base"
            );
            op["from"] = json!(from);
            let result = crate::dispatch(db, &op)?;
            *branch = result["branch"].as_i64().context("missing replay branch")?;
            return Ok(result);
        }
        Some("write_once" | "head" | "resume_replay") => {
            ensure!(
                op.get("branch").is_none_or(|b| b.as_i64() == Some(*branch)),
                "outside session branch"
            );
            op["branch"] = json!(branch);
        }
        Some(
            "get" | "schema" | "select" | "range" | "at" | "receipt" | "view" | "diff" | "impact",
        ) => {}
        _ => anyhow::bail!("operation unavailable in agent mode"),
    }
    crate::dispatch(db, &op)
}

pub fn agent(path: &Path, from: Version) -> Result<()> {
    let mut db = Database::open(path)?;
    let branch = db.fork(from)?;
    session(db, from, branch)
}

/// The operator selects an existing replay branch. No session operation
/// can grant access to an arbitrary branch by submitting a version number.
pub fn resume_agent(path: &Path, branch: Version) -> Result<()> {
    let db = Database::open(path)?;
    let fork = db.at(branch)?;
    ensure!(
        fork.command.is_none()
            && fork.branch == branch
            && matches!(
                db.at(db.head(branch)?)?.command,
                Some(Command::Checkpoint { .. })
            ),
        "expected a replay branch"
    );
    session(db, fork.parent, branch)
}

fn session(mut db: Database, from: Version, mut branch: Version) -> Result<()> {
    let mut input = io::stdin().lock();
    let mut output = io::stdout().lock();
    writeln!(
        output,
        "{}",
        json!({"branch":branch,"head":db.head(branch)?,"from":from,"protocol":1})
    )?;
    output.flush()?;
    let mut line = Vec::new();
    loop {
        line.clear();
        if (&mut input).take(65537).read_until(b'\n', &mut line)? == 0 {
            break;
        }
        if line.len() > 65536 && !line.ends_with(b"\n") {
            input.skip_until(b'\n')?;
            writeln!(output, "{}", json!({"error":"line exceeds 64 KiB"}))?;
        } else {
            let reply = match request(&mut db, &mut branch, from, &line) {
                Ok(result) => json!({"ok":result}),
                Err(e) => json!({"error":e.to_string()}),
            };
            writeln!(output, "{reply}")?;
        }
        output.flush()?;
    }
    Ok(())
}

fn pricing_rule(percent: i64) -> Command {
    Command::Function {
        name: "price".into(),
        source: format!(
            "pub pure fn apply(total: Int, units: Int) -> Int {{ if units >= 3 {{ total * {} / 100 }} else {{ total }} }}",
            100 - percent
        ),
    }
}

pub fn pricing(path: &Path, report: &Path) -> Result<()> {
    ensure!(!report.try_exists()?, "report already exists");
    let mut db = Database::create(path)?;
    db.write(0,&[serde_json::from_value(json!({"op":"create_table","table":"orders","schema":{"columns":{"paid":"integer","units":"integer"},"indexes":["units"]}}))?,pricing_rule(0)])?;
    let mut charges = vec![];
    let mut total = 0;
    for i in 0..24 {
        let key = format!("YW-{:04}", 8100 + i);
        let units = (i * 7) % 5 + 1;
        let price = units * (900 + i * 100);
        total += price;
        charges.push(serde_json::from_value(
            json!({"op":"put","table":"orders","key":key,"values":{"paid":0,"units":units}}),
        )?);
        charges.push(serde_json::from_value(json!({"op":"call","call":{"function":"price","args":[price,{"table":"orders","key":key,"column":"units"}],"target":{"table":"orders","key":key,"column":"paid"}}}))?);
    }
    db.write(0, &charges)?;
    let tip = db.head(0)?;
    let mut scenarios = vec![];
    for percent in [5, 10, 15] {
        let p = db.start_replay(2, tip, pricing_rule(percent))?;
        let done = db.resume_replay(p.branch, 256)?;
        let diff = db.diff(tip, done.version, "orders", "", 100)?;
        ensure!(done.through == tip && diff.next.is_none() && db.head(0)? == tip);
        scenarios.push(json!({"percent":percent,"branch":p.branch,"version":done.version,"changes":diff.changes}));
    }
    db.verify()?;
    let data = json!({"tip":tip,"total":total,"scenarios":scenarios});
    let html = include_str!("pricing.html").replace(
        "__YEARWOOD_DATA__",
        &data.to_string().replace('<', "\\u003c"),
    );
    let mut out = File::create_new(report).context("cannot create report")?;
    out.write_all(html.as_bytes())?;
    out.sync_all()?;
    println!("{}", json!({"original":tip,"report":report,"scenarios":3}));
    Ok(())
}

/// Give the compiler and VM a private copy and no access to the original path.
pub fn isolated(path: &Path, from: Version) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let archive = dir.path().join("archive");
    let copy = dir.path().join("copy");
    Database::open(path)?.export(&archive)?;
    Database::restore(&archive, &copy)?;
    std::fs::remove_file(archive)?;
    // RLIMIT_FSIZE measures absolute file length, including existing history.
    let max_file = copy
        .metadata()?
        .len()
        .checked_add(512 * 1024 * 1024)
        .context("copy size overflow")?;
    let status = std::process::Command::new("/usr/bin/timeout")
        .env_clear()
        .args([
            "-k",
            "2",
            "120",
            "/usr/bin/prlimit",
            "--as=1073741824",
            "--cpu=30",
            &format!("--fsize={max_file}"),
            "--nofile=64",
            "--core=0",
            "--",
            "/usr/bin/bwrap",
            "--unshare-all",
            "--die-with-parent",
            "--new-session",
            "--cap-drop",
            "ALL",
            "--ro-bind",
            "/usr/lib",
            "/usr/lib",
            "--symlink",
            "usr/lib",
            "/lib",
            "--symlink",
            "usr/lib",
            "/lib64",
            "--dev",
            "/dev",
            "--ro-bind",
        ])
        .arg(std::env::current_exe()?)
        .args(["/yearwood", "--bind"])
        .arg(dir.path())
        .args([
            "/data",
            "--chdir",
            "/data",
            "--",
            "/yearwood",
            "agent",
            "/data/copy",
        ])
        .arg(from.to_string())
        .status()
        .context("agent-isolated requires Linux, timeout, prlimit and bubblewrap")?;
    ensure!(status.success(), "isolated worker exited with {status}");
    Ok(())
}
