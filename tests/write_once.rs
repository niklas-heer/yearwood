#![cfg(feature = "disk")]

use anyhow::Result;
use yearwood::relational::{Command::*, Database, FIXED, WriteRequest};

fn request(id: u64) -> WriteRequest {
    WriteRequest {
        branch: 0,
        expected: 0,
        id,
        commands: vec![
            Show {
                id: 1,
                title: "Night".into(),
                capacity: 1,
            },
            Buyer {
                id: 2,
                name: "Lee".into(),
            },
            Book {
                id: 3,
                show: 1,
                buyer: 2,
                quantity: 1,
            },
        ],
    }
}

#[test]
fn receipts_are_atomic_branch_local_and_survive_restore() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = |name: &str| dir.path().join(name);
    let mut db = Database::create(&path("writer"))?;
    let mut req = request(u64::MAX);
    req.commands.push(req.commands[0].clone());
    assert!(db.write_once(&req).is_err());
    assert_eq!(db.head(0)?, 0);
    req.commands.pop();
    let first = db.write_once(&req)?;
    assert_eq!(first.0, 4);
    assert_eq!(db.view(first.0, 1, 2)?.sold, 1);
    let marker = db.at(first.0)?.command.unwrap();
    assert!(db.write(0, &[marker]).is_err());
    let child = db.fork(first.0)?;
    let mut retry = WriteRequest {
        branch: child,
        expected: child,
        commands: vec![req.commands[2].clone()],
        ..req.clone()
    };
    let second = db.write_once(&retry)?;
    assert_eq!(second.0, child + 1);
    assert_eq!(db.at(second.0)?.parent, child);
    assert_eq!(db.receipt(second.0, 3)?.unwrap().version, 3);
    retry.branch = 0;
    retry.expected = first.0;
    retry.id = 0;
    let third = db.write_once(&retry)?;
    assert_eq!(db.at(third.0)?.parent, first.0);
    assert_eq!(db.write_once(&req)?, first);
    assert!(
        db.write_once(&WriteRequest {
            expected: third.0,
            ..req.clone()
        })
        .is_err()
    );
    assert!(
        db.write_once(&WriteRequest {
            commands: retry.commands.clone(),
            ..req.clone()
        })
        .is_err()
    );
    let replay = db.replay(0, third.0, FIXED)?;
    assert_eq!(db.head(replay)?, replay + 4);
    assert_eq!(db.view(db.head(replay)?, 1, 2)?.sold, 1);
    db.export(&path("archive"))?;
    Database::restore(&path("archive"), &path("copy"))?;
    let mut copy = Database::open(&path("copy"))?;
    assert_eq!(copy.write_once(&req)?, first);
    assert_eq!(copy.head(0)?, third.0);
    copy.verify()
}

#[test]
fn confirmation_requires_a_replica_with_an_identical_prefix() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = |name: &str| dir.path().join(name);
    let mut db = Database::create(&path("writer"))?;
    let mut other = Database::create(&path("other"))?;
    let first = db.write_once(&request(1))?;
    let different = other.write_once(&request(2))?;
    assert_eq!(first.0, different.0);
    assert!(db.confirmed(first).is_err());
    Database::create_replica(&path("replica"))?;
    let mut replica = Database::open(&path("replica"))?;
    assert!(!replica.confirmed(first)?);
    assert!(replica.write_once(&request(1)).is_err());
    db.fork(first.0)?;
    db.sync(&mut replica)?;
    assert!(replica.confirmed(first)?);
    assert!(replica.confirmed(different).is_err());
    assert!(replica.confirmed((first.0 - 1, first.1)).is_err());
    assert!(replica.write_once(&request(1)).is_err());
    replica.verify()
}

#[test]
fn proposals_are_invisible_until_committed_and_stale_cursors_fail() -> Result<()> {
    use yearwood::relational::Proposal;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("mirror");
    Database::create_replica(&path)?;
    let mut replica = Database::open(&path)?;
    let base = replica.cursor()?;
    let Proposal::New(commit) = replica.propose(&request(1), base)? else {
        panic!("new request")
    };
    let Proposal::New(stale) = replica.propose(&request(2), base)? else {
        panic!("new request")
    };
    assert_eq!(replica.head(0)?, 0);
    drop(replica);
    replica = Database::open(&path)?;
    assert_eq!(replica.cursor()?, base);
    let next = commit.cursor()?;
    replica.apply_commit(commit)?;
    assert!(replica.apply_commit(stale).is_err());
    assert!(replica.propose(&request(2), base).is_err());
    let Proposal::Existing(receipt) = replica.propose(&request(1), next)? else {
        panic!("expected retry")
    };
    assert_eq!(receipt, next);
    replica.verify()
}

#[test]
fn shared_flush_preserves_individual_history_and_retry_boundaries() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = |name: &str| dir.path().join(name);
    let mut grouped = Database::create(&path("grouped"))?;
    let mut single = Database::create(&path("single"))?;
    for db in [&mut grouped, &mut single] {
        db.fork(0)?;
        db.fork(1)?;
    }
    let root = request(9);
    let child = WriteRequest {
        branch: 1,
        expected: 1,
        ..root.clone()
    };
    let grandchild = WriteRequest {
        branch: 2,
        expected: 2,
        ..root.clone()
    };
    let rejected = WriteRequest {
        expected: 99,
        ..child.clone()
    };
    let inputs = [root.clone(), rejected, grandchild.clone()];
    let replies = grouped.write_group(&inputs)?;
    for (reply, batch) in replies.into_iter().zip(&inputs) {
        let reference = single.write_once(batch);
        if batch.branch == 1 {
            assert!(reference.is_err() && reply.is_err());
        } else {
            assert_eq!(reply?, reference?);
        }
    }
    assert_eq!(grouped.head(1)?, 1);
    assert!(
        grouped
            .write_group(&[child.clone(), child.clone()])
            .is_err()
    );
    let mut replies = grouped
        .write_group(&[root.clone(), child.clone(), grandchild.clone()])?
        .into_iter();
    for req in [root, child, grandchild] {
        assert_eq!(replies.next().unwrap()?, single.write_once(&req)?);
    }
    grouped.verify()?;
    for (db, archive) in [(&grouped, "g"), (&single, "s")] {
        db.export(&path(archive))?;
    }
    assert_eq!(std::fs::read(path("g"))?, std::fs::read(path("s"))?);
    Ok(())
}
