use anyhow::{Result, ensure};
use std::{cell::Cell, fs, process::Command};
use yearwood::{
    Db, Decision, Policy, Request, Rules, Seats,
    simulation::{self, Fault, Memory},
    storage::Log,
};

const FIRST: Request = Request {
    id: 1,
    buyer: 0,
    quantity: 1,
};
const GROUP: Request = Request {
    id: 2,
    buyer: 0,
    quantity: 2,
};

#[test]
fn reproduces_and_reduces_the_counterexample() -> Result<()> {
    let mut rules = Rules::bundled()?;
    let trace = simulation::trace(915)?;
    let bad = simulation::run(&trace, Policy::Original, &mut rules)?;
    assert_eq!(
        bad,
        simulation::run(&simulation::trace(915)?, Policy::Original, &mut rules)?
    );
    assert_eq!(bad.first_difference, Some(1));
    assert_eq!(simulation::reduce(&trace, &mut rules)?, trace[..2]);
    assert_eq!(bad.seats, Seats([3, 0, 0, 0]));
    let fixed = simulation::run(&trace, Policy::Fixed, &mut rules)?;
    assert_eq!(fixed.first_difference, None);
    assert_eq!(fixed.seats, Seats([1, 1, 1, 0]));
    for seed in 1..=128 {
        let result = simulation::run(&simulation::trace(seed)?, Policy::Fixed, &mut rules)?;
        assert_eq!(result.first_difference, None, "seed {seed}");
    }
    Ok(())
}

#[test]
fn forks_inherit_only_ancestor_receipts() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("test.db");
    let mut db = Db::create(Log::file(&path, true)?)?;
    assert!(Log::file(&path, false).is_err());
    let mut rules = db.rules()?;
    let one = db.book(0, FIRST, Policy::Original, &mut rules)?;
    let two = db.book(0, GROUP, Policy::Original, &mut rules)?;
    let branch = db.fork(one)?;
    let b = db.book(branch, GROUP, Policy::Fixed, &mut rules)?;
    let deep = db.fork(b)?;
    let sibling = db.fork(two)?;
    drop(db);
    let mut db = Db::open(Log::file(&path, false)?)?;
    let before = fs::read(&path)?;
    assert_eq!(db.book(deep, FIRST, Policy::Fixed, &mut rules)?, one);
    assert_eq!(db.book(deep, GROUP, Policy::Original, &mut rules)?, b);
    assert_eq!(db.book(sibling, GROUP, Policy::Fixed, &mut rules)?, two);
    assert!(
        db.book(
            deep,
            Request { buyer: 1, ..GROUP },
            Policy::Fixed,
            &mut rules
        )
        .is_err()
    );
    assert_eq!(fs::read(&path)?, before);
    assert!(db.history(b, two).is_err());
    assert_eq!(db.at(two)?.seats, Seats([3, 0, 0, 0]));
    assert_eq!(db.at(b)?.seats, Seats([1, 0, 0, 0]));
    assert_eq!(db.history(deep, one)?[0].1.decision, Decision::Limit);
    Ok(())
}

#[test]
fn all_torn_prefixes_recover_and_every_single_bit_flip_is_detected() -> Result<()> {
    let fault = Cell::new(Fault::Clean);
    let store = |bytes| {
        Log(Memory {
            bytes,
            fault: &fault,
        })
    };
    let mut db = Db::create(store(Vec::new()))?;
    let mut rules = db.rules()?;
    db.book(0, FIRST, Policy::Fixed, &mut rules)?;
    let prefix = db.into_store().0.bytes;
    let mut db = Db::open(store(prefix.clone()))?;
    db.book(0, GROUP, Policy::Fixed, &mut rules)?;
    let full = db.into_store().0.bytes;
    for end in prefix.len()..full.len() {
        let mut db = Db::open(store(full[..end].to_vec()))?;
        assert_eq!(db.head(0)?, 1);
        db.book(0, GROUP, Policy::Fixed, &mut rules)?;
        assert_eq!(db.into_store().0.bytes, full);
    }
    for i in prefix.len()..full.len() {
        for bit in 0..8 {
            let mut broken = full.clone();
            broken[i] ^= 1 << bit;
            assert!(
                Db::open(store(broken)).is_err(),
                "missed corruption at {i} bit {bit}"
            );
        }
    }
    println!(
        "{} torn prefixes and {} single-bit errors",
        full.len() - prefix.len(),
        8 * (full.len() - prefix.len())
    );
    Ok(())
}

#[test]
fn cli_demo_and_read_only_inspection() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("lab.db");
    let run = |cmd: &str, number: &str| {
        Command::new(env!("CARGO_BIN_EXE_yearwood"))
            .arg(cmd)
            .arg(&file)
            .arg(number)
            .output()
    };
    let demo = run("demo", "915")?;
    ensure!(
        demo.status.success(),
        "{}",
        String::from_utf8_lossy(&demo.stderr)
    );
    assert!(String::from_utf8_lossy(&demo.stdout).contains("3 decisions changed"));
    let before = fs::read(&file)?;
    assert!(!run("demo", "915")?.status.success());
    for (v, want) in [("6", "[3, 0, 0, 0]"), ("12", "[1, 1, 1, 0]")] {
        let inspected = run("inspect", v)?;
        assert!(inspected.status.success());
        assert!(
            String::from_utf8_lossy(&inspected.stdout).ends_with(&format!("v{v} Seats({want})\n"))
        );
    }
    assert_eq!(fs::read(&file)?, before);
    Ok(())
}
