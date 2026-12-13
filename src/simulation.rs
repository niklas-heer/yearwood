//! A single writer, one crash boundary per command, no clock or network.
use super::{
    Db, Decision, Policy, Request, Rules, Seats,
    storage::{Disk, Log},
};
use anyhow::{Context, Result, bail, ensure};
use std::cell::Cell;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Fault {
    #[default]
    Clean,
    FullDisk,
    LostReply,
    Prefix(usize),
}
pub struct Memory<'a> {
    pub bytes: Vec<u8>,
    pub fault: &'a Cell<Fault>,
}
impl Disk for Memory<'_> {
    fn contents(&mut self) -> Result<Vec<u8>> {
        Ok(self.bytes.clone())
    }
    fn truncate(&mut self, len: usize) -> Result<()> {
        self.bytes.truncate(len);
        Ok(())
    }
    fn append_sync(&mut self, bytes: &[u8]) -> Result<()> {
        let fault = self.fault.take();
        match fault {
            Fault::Clean | Fault::LostReply => self.bytes.extend(bytes),
            Fault::FullDisk => {}
            Fault::Prefix(n) => self.bytes.extend(&bytes[..n.min(bytes.len() - 1)]),
        }
        ensure!(fault == Fault::Clean, "injected {fault:?}");
        Ok(())
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Step {
    pub request: Request,
    pub fault: Fault,
}
pub fn trace(mut seed: u64) -> Result<Vec<Step>> {
    ensure!(seed != 0, "xorshift seed must be nonzero");
    let mut draw = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    (1..=6)
        .map(|id| {
            let buyer = u8::try_from(draw() % 4)?;
            let quantity = 1 + u8::try_from(draw() % 2)?;
            let kind = draw() % 4;
            let cut = usize::try_from(draw() % 128)?;
            let fault = match kind {
                0 => Fault::Clean,
                1 => Fault::FullDisk,
                2 => Fault::LostReply,
                3 => Fault::Prefix(cut),
                _ => bail!("invalid draw"),
            };
            Ok(Step {
                request: Request {
                    id,
                    buyer,
                    quantity,
                },
                fault,
            })
        })
        .collect()
}
#[derive(Debug, PartialEq, Eq)]
pub struct Run {
    pub first_difference: Option<usize>,
    pub answers: Vec<Decision>,
    pub seats: Seats,
    pub bytes: Vec<u8>,
}
pub fn run(steps: &[Step], policy: Policy, rules: &mut Rules) -> Result<Run> {
    let fault = Cell::new(Fault::Clean);
    let mut db = Db::create(Log(Memory {
        bytes: vec![],
        fault: &fault,
    }))?;
    let mut answers = Vec::new();
    let mut first_difference = None;
    // Independent model: three individual tickets and at most two per person.
    let mut owners = Vec::new();
    for (
        i,
        &Step {
            request: r,
            fault: failure,
        },
    ) in steps.iter().enumerate()
    {
        let qty = usize::from(r.quantity);
        let already = owners.iter().filter(|&&id| id == r.buyer).count();
        let expected = if owners.len() + qty > 3 {
            Decision::Full
        } else if already + qty > 2 {
            Decision::Limit
        } else {
            owners.extend(std::iter::repeat_n(r.buyer, qty));
            Decision::Sold
        };
        fault.set(failure);
        let attempt = db.book(0, r, policy, rules);
        if failure == Fault::Clean {
            ensure!(attempt? == i + 1, "missing acknowledgment");
        } else {
            ensure!(
                attempt.is_err() && fault.get() == Fault::Clean,
                "fault was not exercised"
            );
            ensure!(
                db.book(0, r, policy, rules).is_err(),
                "write after uncertain commit"
            );
        }
        db = Db::open(db.into_store())?;
        let survived = matches!(failure, Fault::Clean | Fault::LostReply);
        ensure!(
            db.head(0)? == i + usize::from(survived),
            "wrong durable prefix"
        );
        let v = db.book(0, r, policy, rules)?;
        ensure!(v == i + 1 && db.head(0)? == v, "duplicate or missing write");
        let node = db.at(v)?;
        let answer = node.receipt.context("missing result")?.decision;
        answers.push(answer);
        if answer != expected
            || owners.iter().any(|&id| {
                usize::from(node.seats.0[usize::from(id)])
                    != owners.iter().filter(|&&owner| owner == id).count()
            })
            || usize::from(node.seats.free()) + owners.len() != 3
        {
            first_difference.get_or_insert(i);
        }
    }
    let db = Db::open(db.into_store())?;
    ensure!(
        db.head(0)? == steps.len(),
        "final recovery lost transactions"
    );
    for (i, &answer) in answers.iter().enumerate() {
        let recorded = db.at(i + 1)?.receipt.context("lost receipt")?;
        ensure!(
            recorded.decision == answer && recorded.request == steps[i].request,
            "wrong historical receipt"
        );
    }
    Ok(Run {
        first_difference,
        answers,
        seats: db.at(db.head(0)?)?.seats,
        bytes: db.into_store().0.bytes,
    })
}

/// Remove steps while the original still disagrees with the reference.
pub fn reduce(steps: &[Step], rules: &mut Rules) -> Result<Vec<Step>> {
    let mut small = steps.to_vec();
    let mut i = 0;
    while i < small.len() {
        let mut candidate = small.clone();
        candidate.remove(i);
        if run(&candidate, Policy::Original, rules)?
            .first_difference
            .is_some()
        {
            small = candidate;
            i = 0;
        } else {
            i += 1;
        }
    }
    Ok(small)
}
