use anyhow::Result;
use yearwood::{
    Decision,
    relational::{Command, Command::*, FIXED, Memory, ORIGINAL},
};
fn setup() -> Vec<Command> {
    vec![
        Show {
            id: 1,
            title: "Night".into(),
            capacity: 3,
        },
        Buyer {
            id: 1,
            name: "Ada".into(),
        },
        Buyer {
            id: 2,
            name: "Sam".into(),
        },
        Rule {
            source: ORIGINAL.into(),
        },
    ]
}
fn book(id: u64, buyer: u32, quantity: u32) -> Command {
    Book {
        id,
        buyer,
        quantity,
        show: 1,
    }
}

#[test]
fn memory_replays_with_no_sqlite() -> Result<()> {
    let mut db = Memory::default();
    db.write(0, &setup())?;
    db.write(0, &[book(77, 1, 1), book(42, 1, 2), book(13, 2, 1)])?;
    let b = db.replay(5, 7, FIXED)?;
    assert_eq!(db.view(7, 1, 1)?.owned, 3);
    assert_eq!(db.view(db.head(b)?, 1, 1)?.owned, 1);
    assert_eq!(db.view(db.head(b)?, 1, 2)?.owned, 1);
    assert_eq!(
        db.write(b, &[book(42, 1, 2)])?[0].outcome.unwrap().decision,
        Decision::Limit
    );
    Ok(())
}

#[cfg(feature = "disk")]
mod persistent {
    use super::*;

    use yearwood::relational::Database;
    #[test]
    fn whole_database_forks_cut_off_future_siblings_and_rules() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("shop");
        let mut db = Database::create(&path)?;
        db.write(0, &setup())?;
        let first = book(u64::MAX, 1, 1);
        let r = db.write(0, &[first.clone(), book(4, 1, 2), book(7, 2, 1)])?;
        let b = db.replay(5, 7, FIXED)?;
        let tip = db.head(b)?;
        assert_eq!(db.view(5, 1, 1)?.owned, 1);
        assert_eq!(db.view(7, 1, 1)?.owned, 3);
        assert_eq!(db.view(tip, 1, 1)?.owned, 1);
        assert_eq!(db.view(tip, 1, 2)?.owned, 1);
        assert_eq!(
            db.receipt(tip, 4)?.unwrap().outcome.unwrap().decision,
            Decision::Limit
        );
        assert_eq!(
            db.receipt(7, 7)?.unwrap().outcome.unwrap().decision,
            Decision::Full
        );
        assert!(db.replay(6, tip, FIXED).is_err());
        let sibling = db.fork(5)?;
        let added = Show {
            id: 2,
            title: "Noon".into(),
            capacity: 500,
        };
        db.write(sibling, &[added, book(4, 2, 1)])?;
        let nested = db.fork(db.head(sibling)?)?;
        assert_eq!(db.view(nested, 2, 1)?.capacity, 500);
        assert!(db.view(tip, 2, 1).is_err());
        assert!(db.view(7, 2, 1).is_err());
        drop(db);
        let mut db = Database::open(&path)?;
        assert_eq!(db.write(nested, &[first])?[0], r[0]);
        assert!(db.write(nested, &[book(4, 1, 2)]).is_err());
        assert_eq!(
            db.write(0, &vec![book(u64::MAX, 1, 1); 64])?,
            vec![r[0].clone(); 64]
        );
        assert_eq!(db.head(0)?, 7);
        assert_eq!(db.head(nested)?, nested);
        Ok(())
    }

    #[test]
    fn batch_rolls_back_invalid_inputs_and_mid_commit_failure() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("shop");
        let mut db = Database::create(&path)?;
        db.write(0, &setup())?;
        for bad in [
            book(2, 88, 1),
            book(2, 1, 0),
            book(1, 2, 1),
            Book {
                id: 9,
                show: 44,
                buyer: 1,
                quantity: 1,
            },
            Rule {
                source: "broken".into(),
            },
        ] {
            assert!(db.write(0, &[book(1, 1, 1), bad]).is_err());
        }
        let always = Rule {
            source: "pub pure fn book(owned: Int, quantity: Int, free: Int) -> Int { 0 }".into(),
        };
        assert!(db.write(0, &[always, book(3, 1, 4)]).is_err());
        // A bad received digest aborts after row and index insertion.
        let replica_path = dir.path().join("replica");
        Database::create_replica(&replica_path)?;
        let mut replica = Database::open(&replica_path)?;
        let mut commit = serde_json::to_value(db.next_commit(replica.replica_cursor()?)?.unwrap())?;
        commit["digest"] = serde_json::json!([0, 1, 2, 3].repeat(8));
        assert!(
            replica
                .apply_commit(serde_json::from_value(commit)?)
                .is_err()
        );
        assert_eq!(replica.head(0)?, 0);
        replica.verify()?;
        drop(db);
        let mut db = Database::open(&path)?;
        assert_eq!(db.head(0)?, 4);
        assert!(db.at(5).is_err());
        assert_eq!(db.view(4, 1, 1)?.sold, 0);
        let request = book(1, 1, 1);
        let reply = db.write(0, std::slice::from_ref(&request))?;
        drop(db);
        let mut db = Database::open(&path)?;
        assert_eq!(db.write(0, &[request])?, reply);
        assert_eq!(db.head(0)?, 5);
        drop(db);
        let raw = redb::Database::open(&path)?;
        let tx = raw.begin_write()?;
        tx.open_table(redb::TableDefinition::<i64, &[u8]>::new("facts"))?
            .insert(1, &[0_u8; 32][..])?;
        tx.commit()?;
        drop(raw);
        let db = Database::open(&path)?;
        assert!(db.view(5, 1, 1).is_err());
        assert!(db.scan(|_| Ok(())).is_err());
        Ok(())
    }

    #[test]
    fn two_writers_compete_for_last_seat() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("shop");
        let mut db = Database::create(&path)?;
        db.write(0, &setup())?;
        db.write(0, &[book(0, 1, 1), book(3, 2, 1)])?;
        let barrier = std::sync::Barrier::new(2);
        let mut outcomes = std::thread::scope(|s| {
            let workers = [1, 2].map(|buyer| {
                s.spawn({
                    let mut db = db.clone();
                    let barrier = &barrier;
                    move || -> Result<_> {
                        barrier.wait();
                        Ok(db.write(0, &[book(buyer.into(), buyer, 1)])?[0]
                            .outcome
                            .unwrap()
                            .decision)
                    }
                })
            });
            workers.map(|worker| worker.join().unwrap().unwrap())
        });
        outcomes.sort_by_key(|d| *d == Decision::Full);
        assert_eq!(outcomes, [Decision::Sold, Decision::Full]);
        assert_eq!(db.view(db.head(0)?, 1, 2)?.sold, 3);
        Ok(())
    }
}
