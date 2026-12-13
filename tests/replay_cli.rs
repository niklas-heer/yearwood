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
