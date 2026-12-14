//! Generate a six-month pricing history, restart replay halfway and independently
//! check the saved inputs and outputs on both branches. See docs/pricing.md.
use anyhow::{Context, Result, ensure};
use std::{env, path::Path, time::Instant};
use yearwood::relational::{Command, Database};

fn rule(body: &str) -> Command {
    Command::Function {
        name: "price".into(),
        source: format!(
            "pub pure fn apply(customer: Int, cents: Int, units: Int, day: Int) -> Int {{ {body} }}"
        ),
    }
}

fn order(i: i64, n: i64) -> [i64; 4] {
    let customer = 1 + (i * 7919) % 100_000;
    let units = 1 + (i * 17 + i / 100_000) % 5;
    let cents = units * (100 + i * 31 % 4901);
    [customer, cents, units, i * 180 / n]
}

fn main() -> Result<()> {
    let args: Vec<_> = env::args().collect();
    ensure!(args.len() == 3, "pricing NEW_DB COUNT");
    let path = Path::new(&args[1]);
    let n: i64 = args[2].parse()?;
    ensure!((1..=100_000_000).contains(&n));
    let mut db = Database::create(path)?;
    db.write(0, &[rule("cents")])?;
    let start = Instant::now();
    for batch in (0..n).step_by(32_000) {
        let mut commands = Vec::new();
        let end = n.min(batch + 32_000);
        for at in (batch..end).step_by(800) {
            let mut columns = vec![vec![]; 4];
            for i in at..end.min(at + 800) {
                for (column, value) in columns.iter_mut().zip(order(i, n)) {
                    column.push(value);
                }
            }
            commands.push(Command::Map {
                function: "price".into(),
                columns,
            });
        }
        db.write(0, &commands)?;
    }
    let tip = db.head(0)?;
    println!(
        "orders={n} tip={tip} write={:?} bytes={}",
        start.elapsed(),
        path.metadata()?.len()
    );
    drop(db);
    let start = Instant::now();
    let mut db = Database::open(path)?;
    let mut p = db.start_replay(
        1,
        tip,
        rule("if units >= 3 { cents - cents / 10 } else { cents }"),
    )?;
    let mut restarted = false;
    while p.through < tip {
        p = db.resume_replay(p.branch, 256)?;
        if !restarted && p.through >= tip / 2 {
            drop(db);
            db = Database::open(path)?;
            restarted = true;
        }
    }
    println!(
        "branch={} checkpoint={} replay={:?} bytes={}",
        p.branch,
        p.version,
        start.elapsed(),
        path.metadata()?.len()
    );
    ensure!(db.head(0)? == tip);
    let start = Instant::now();
    let mut counts = [0, 0];
    let mut revenue = [0, 0];
    let mut refunds = vec![0_i64; 100_000];
    let mut affected = 0;
    db.scan(|r| {
        if let Some(Command::Mapped {
            columns,
            results,
            revision,
            ..
        }) = r.command
        {
            let side = usize::from(r.branch == p.branch);
            ensure!(revision == if side == 0 { 1 } else { p.branch + 1 });
            for (offset, actual) in results.into_iter().enumerate() {
                let input = order(counts[side], n);
                ensure!(
                    columns.len() == 4
                        && columns
                            .iter()
                            .zip(input)
                            .all(|(c, v)| c.get(offset) == Some(&v))
                );
                let [customer, cents, units, _] = input;
                let refund = if side == 1 && units > 2 {
                    cents / 10
                } else {
                    0
                };
                ensure!(
                    actual == cents - refund,
                    "wrong charge at {}:{offset}",
                    r.version
                );
                if refund > 0 {
                    affected += 1;
                    refunds[usize::try_from(customer - 1)?] += refund;
                }
                revenue[side] += actual;
                counts[side] += 1;
            }
        }
        Ok(())
    })?;
    let due = refunds.iter().sum::<i64>();
    ensure!(counts == [n, n] && revenue[0] - revenue[1] == due);
    println!(
        "checked={counts:?} revenue={revenue:?} refunds={due} affected={affected} customers={} first_customer={} scan={:?}",
        refunds.iter().filter(|v| **v > 0).count(),
        refunds.first().context("missing customer")?,
        start.elapsed()
    );
    db.verify()?;
    println!("scan_and_verify={:?}", start.elapsed());
    Ok(())
}
