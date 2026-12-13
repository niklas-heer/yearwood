#![cfg(feature = "sqlite")]
//! Compare visible rows with a copy-on-fork model that knows nothing about
//! the database's indexes or Morrow. A seed and step identify each action.
use anyhow::Result;
use yearwood::{
    Decision,
    relational::{Command::*, Database},
};

#[test]
fn seeded_forks_retries_and_aborts() -> Result<()> {
    for seed in 1..=4 {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("shop");
        let mut db = Database::create(&path)?;
        let mut setup: Vec<_> = (0..4)
            .map(|id| Show {
                id,
                title: format!("show {id}"),
                capacity: 7,
            })
            .collect();
        setup.extend((0..8).map(|id| Buyer {
            id,
            name: format!("buyer {id}"),
        }));
        db.write(0, &setup)?;
        let mut versions = vec![(db.head(0)?, [[0u32; 8]; 4])];
        let mut branches = vec![(0, 0)];
        let mut x = seed as u64;
        for step in 1..=64 {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
            if step % 5 == 0 {
                let (base, rows) = versions[x as usize % versions.len()];
                let branch = db.fork(base)?;
                branches.push((branch, versions.len()));
                versions.push((branch, rows));
            }
            let slot = (x >> 32) as usize % branches.len();
            let (branch, idx) = branches[slot];
            let (v, mut rows) = versions[idx];
            let show = (x >> 17) as usize % 4;
            let buyer = (x >> 7) as usize % 8;
            let quantity = 1 + (x as u32 % 2);
            let request = Book {
                id: x,
                show: show as u32,
                buyer: buyer as u32,
                quantity,
            };
            let before = rows[show].iter().sum::<u32>();
            let decision = if before + quantity > 7 {
                Decision::Full
            } else if rows[show][buyer] + quantity > 2 {
                Decision::Limit
            } else {
                rows[show][buyer] += quantity;
                Decision::Sold
            };
            if step % 7 == 0 {
                let conflict = Book {
                    id: x,
                    show: show as u32,
                    buyer: buyer as u32,
                    quantity: 3,
                };
                assert!(db.write(branch, &[request.clone(), conflict]).is_err());
                assert_eq!(db.head(branch)?, v);
            }
            let command = std::slice::from_ref(&request);
            let result = db.write(branch, command)?;
            let receipt = &result[0];
            assert_eq!(receipt.parent, v, "seed {seed} step {step}");
            assert_eq!(
                receipt.outcome.unwrap().decision,
                decision,
                "seed {seed} step {step}"
            );
            if step % 8 == 0 {
                drop(db);
                db = Database::open(&path)?;
                assert_eq!(
                    db.write(branch, command)?,
                    result,
                    "seed {seed} step {step}"
                );
                assert_eq!(db.head(branch)?, receipt.version);
            }
            branches[slot].1 = versions.len();
            versions.push((receipt.version, rows));
            for idx in [versions.len() - 1, (x >> 21) as usize % versions.len()] {
                let (version, seats) = versions[idx];
                let view = db.view(version, show as u32, buyer as u32)?;
                assert_eq!(
                    view.sold,
                    seats[show].iter().sum::<u32>(),
                    "seed {seed} step {step}"
                );
                assert_eq!(view.owned, seats[show][buyer], "seed {seed} step {step}");
            }
        }
        db.verify()?;
    }
    Ok(())
}
