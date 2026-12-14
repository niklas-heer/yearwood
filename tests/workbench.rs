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

#[test]
fn agent_restarts_on_its_fork_and_reports_each_changed_charge() -> Result<()> {
    use yearwood::relational::Command as Op;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("shop");
    let report = dir.path().join("refunds.html");
    let exe = env!("CARGO_BIN_EXE_yearwood");
    let mut db = Database::create(&path)?;
    db.write(
        0,
        &[Op::Function {
            name: "price".into(),
            source: "pub pure fn apply(id: Int, cents: Int) -> Int { cents }".into(),
        }],
    )?;
    for _ in 0..2 {
        db.write(
            0,
            &[Op::Map {
                function: "price".into(),
                columns: vec![vec![7, 7, 9], vec![200, 80, 100]],
            }],
        )?;
    }
    drop(db);
    let talk = |cmd: &str, branch: &str, ops: Vec<Value>| -> Result<Vec<Value>> {
        let mut process = Command::new(exe)
            .arg(cmd)
            .arg(&path)
            .arg(branch)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let mut input = process.stdin.take().unwrap();
        for op in ops {
            writeln!(input, "{op}")?;
        }
        drop(input);
        let output = process.wait_with_output()?;
        ensure!(output.status.success());
        Ok(String::from_utf8(output.stdout)?
            .lines()
            .map(serde_json::from_str)
            .collect::<Result<_, _>>()?)
    };
    let start = json!({"op":"start_replay","tip":3,"replacement":{"op":"function","name":"price","source":"pub pure fn apply(id: Int, cents: Int) -> Int { 100 }"}});
    let mut escaped = start.clone();
    escaped["from"] = json!(0);
    let resume = json!({"op":"resume_replay","limit":1});
    let replies = talk(
        "agent",
        "1",
        vec![
            escaped,
            start,
            json!({"op":"resume_replay","branch":0}),
            resume.clone(),
        ],
    )?;
    assert!(replies[1]["error"].is_string() && replies[3]["error"].is_string());
    assert_eq!(replies[2]["ok"]["branch"], 5);
    assert_eq!(replies[4]["ok"]["through"], 2);
    let render = |end: &str| {
        Command::new(exe)
            .arg("refunds")
            .arg(&path)
            .args([end, "price", "0"])
            .arg(&report)
            .output()
    };
    assert!(!render("9")?.status.success() && !report.exists());
    let replies = talk(
        "agent-resume",
        "5",
        vec![
            resume.clone(),
            resume,
            json!({"op":"impact","checkpoint":11,"limit":1}),
            json!({"op":"impact","checkpoint":11,"offset":1}),
        ],
    )?;
    assert_eq!(replies[0]["head"], 9);
    assert_eq!(replies[1], replies[2]);
    let impact = &replies[3]["ok"];
    assert_eq!(impact["previous"], 9);
    assert_eq!(impact["next_offset"], 1);
    assert_eq!(impact["totals"]["price"]["decreases"], "100");
    assert_eq!(impact["totals"]["price"]["increases"], "20");
    assert_eq!(impact["changes"][0]["source"], 3);
    assert_eq!(replies[4]["ok"]["changes"][0]["offset"], 1);
    let out = render("11")?;
    ensure!(out.status.success());
    assert!(!render("11")?.status.success());
    let meta: Value = serde_json::from_slice(&out.stdout)?;
    assert_eq!(meta["totals"]["decisions"], 6);
    assert_eq!(meta["totals"]["decreases"], "200");
    assert_eq!(meta["owed"], 1);
    assert!(std::fs::read_to_string(report)?.contains(r#"["7",4,"560","400","200","3","10",0]"#));
    let db = Database::open(&path)?;
    assert_eq!(db.head(0)?, 3);
    assert_eq!(db.impact(9, 0, 10)?.previous, Some(7));
    assert_eq!(db.impact(7, 0, 10)?.previous, None);
    db.verify()
}
