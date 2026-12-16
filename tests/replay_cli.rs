// Keep process spawning separate from native lock tests.
use anyhow::{Result, ensure};
use std::{fs, process::Command};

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

#[test]
fn website_replay_matches_cli() -> Result<()> {
    use serde_json::json;
    use yearwood::{Db, storage::Log};

    let dir = tempfile::tempdir()?;
    let file = dir.path().join("sale.yw");
    let seed = 915;
    let demo = Command::new(env!("CARGO_BIN_EXE_yearwood"))
        .arg("demo")
        .arg(&file)
        .arg(seed.to_string())
        .output()?;
    ensure!(
        demo.status.success(),
        "{}",
        String::from_utf8_lossy(&demo.stderr)
    );
    let db = Db::open(Log::file(&file, false)?)?;
    let original = db.history(6, 0)?;
    let fixed = db.history(12, 0)?;
    assert_eq!(original.len(), 6);
    assert_eq!(fixed.len(), original.len());
    let mut requests = Vec::new();
    for ((a, old), (b, new)) in original.into_iter().zip(fixed) {
        assert_eq!(old.request, new.request);
        requests.push(json!({
            "request": old.request,
            "original": {"version": a, "decision": old.decision, "seats": db.at(a)?.seats.0},
            "fixed": {"version": b, "decision": new.decision, "seats": db.at(b)?.seats.0},
        }));
    }
    let sale = json!({"seed": seed, "requests": requests});
    let path = "website/public/sale.json";
    if std::env::var("UPDATE_WEBSITE_REPLAY").as_deref() == Ok("1") {
        fs::write(path, format!("{}\n", serde_json::to_string_pretty(&sale)?))?;
    }
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&fs::read(path)?)?,
        sale
    );
    Ok(())
}
