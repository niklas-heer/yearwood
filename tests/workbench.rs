#![cfg(feature = "disk")]
use anyhow::{Result, ensure};
use serde_json::{Value, json};
use std::{
    io::Write,
    process::{Command, Stdio},
};
use yearwood::relational::Database;

#[test]
fn report_matches_persisted_branches() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("shop");
    let report = dir.path().join("report.html");
    let run = || {
        Command::new(env!("CARGO_BIN_EXE_yearwood"))
            .arg("pricing")
            .arg(&path)
            .arg(&report)
            .output()
    };
    ensure!(run()?.status.success());
    assert!(!run()?.status.success());
    let html = std::fs::read_to_string(report)?;
    let data: Value = serde_json::from_str(
        html.split_once("const data=")
            .unwrap()
            .1
            .split_once(';')
            .unwrap()
            .0,
    )?;
    let db = Database::open(&path)?;
    assert_eq!(db.head(0)?, 50);
    assert_eq!(data["total"], 146800);
    let mut totals = vec![];
    for scenario in data["scenarios"].as_array().unwrap() {
        let end = db.head(scenario["branch"].as_i64().unwrap())?;
        let report = db.diff(50, end, "orders", "", 100)?;
        assert_eq!(serde_json::to_value(report.changes)?, scenario["changes"]);
        let cents = scenario["changes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["before"]["paid"].as_i64().unwrap() - r["after"]["paid"].as_i64().unwrap())
            .sum::<i64>();
        totals.push(cents);
    }
    assert_eq!(totals, [5765, 11530, 17295]);
    Ok(())
}

#[test]
fn agent_writes_only_to_its_own_fork() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("shop");
    Database::create(&path)?;
    let mut agent = Command::new(env!("CARGO_BIN_EXE_yearwood"))
        .arg("agent")
        .arg(&path)
        .arg("0")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut input = agent.stdin.take().unwrap();
    let batch = json!({"op":"write_once","expected":1,"id":2,"commands":[{"op":"buyer","id":9,"name":"Lee"}]});
    let mut invalid = batch.clone();
    invalid["branch"] = json!(0);
    for op in [
        invalid,
        json!({"op":"fork","from":0}),
        batch.clone(),
        batch,
        json!({"op":"head"}),
    ] {
        writeln!(input, "{op}")?;
    }
    drop(input);
    let result = agent.wait_with_output()?;
    ensure!(result.status.success());
    let replies = String::from_utf8(result.stdout)?
        .lines()
        .map(serde_json::from_str::<Value>)
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(replies[0]["branch"], 1);
    assert!(replies[1]["error"].is_string() && replies[2]["error"].is_string());
    assert_eq!(replies[3], replies[4]);
    assert_eq!(replies[5]["ok"], 3);
    let db = Database::open(&path)?;
    assert_eq!(db.head(0)?, 0);
    assert_eq!(db.head(1)?, 3);
    db.verify()
}
