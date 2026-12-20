//! Yearwood’s three-seat ticket experiment. The on-disk format is unstable.
use anyhow::{Context, Result, bail, ensure};
use morrow::{HostValue, Instance, Limits, Linker, Vm};
use serde::{Deserialize, Serialize};
pub struct Rule {
    code: Instance<()>,
    vm: Vm,
}
impl Rule {
    pub fn new(source: &str) -> Result<Self> {
        let p = morrow::compile_single("ticket", source).map_err(|e| anyhow::anyhow!("{e:?}"))?;
        Ok(Self {
            code: Linker::new().instantiate(&p)?,
            vm: Vm::new(),
        })
    }
    pub fn run(&mut self, owned: u8, quantity: u8, free: u8) -> Result<Decision> {
        let args = [owned, quantity, free].map(|n| HostValue::Int(i64::from(n)));
        self.evaluate(&args)
    }
    fn evaluate(&mut self, args: &[HostValue]) -> Result<Decision> {
        let result = self.code.call(
            &mut self.vm,
            &mut (),
            "book",
            args,
            Limits {
                fuel: 1024,
                ..Limits::default()
            },
        )?;
        match result.value {
            HostValue::Int(0) => Ok(Decision::Sold),
            HostValue::Int(1) => Ok(Decision::Full),
            HostValue::Int(2) => Ok(Decision::Limit),
            _ => bail!("unknown decision"),
        }
    }
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Decision {
    Sold,
    Full,
    Limit,
}

pub mod relational;
pub mod simulation;
pub mod storage;
use std::collections::BTreeMap;
use storage::Store;

pub type Version = usize;
pub const CAPACITY: u8 = 3;
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Request {
    pub id: u64,
    pub buyer: u8,
    pub quantity: u8,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Policy {
    Original,
    Fixed,
    Revision(u16),
}

const RUNTIME_CONTRACT: &str = "morrow-lang 1";
const LEGACY_RUNTIME_CONTRACT: &str = "morrow-lang 1.1.0";

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Catalog {
    format: u8,
    runtime: String,
    original: String,
    fixed: String,
}
impl Default for Catalog {
    fn default() -> Self {
        Self {
            format: 1,
            runtime: RUNTIME_CONTRACT.into(),
            original: include_str!("../original.mr").into(),
            fixed: include_str!("../fixed.mr").into(),
        }
    }
}
pub struct Rules {
    catalog: Catalog,
    original: Rule,
    fixed: Rule,
}
impl Rules {
    pub fn bundled() -> Result<Self> {
        Self::compile(Catalog::default())
    }
    fn compile(catalog: Catalog) -> Result<Self> {
        ensure!(
            matches!(
                catalog.runtime.as_str(),
                RUNTIME_CONTRACT | LEGACY_RUNTIME_CONTRACT
            ),
            "incompatible recorded runtime"
        );
        Ok(Self {
            original: Rule::new(&catalog.original)?,
            fixed: Rule::new(&catalog.fixed)?,
            catalog,
        })
    }
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Seats(pub [u8; 4]);
impl Seats {
    pub fn free(self) -> u8 {
        CAPACITY - self.0.iter().sum::<u8>()
    }
    pub fn owned(self, r: Request) -> Result<u8> {
        ensure!((1..=2).contains(&r.quantity), "group must be 1 or 2");
        self.0
            .get(usize::from(r.buyer))
            .copied()
            .context("unknown buyer")
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Receipt {
    pub request: Request,
    pub policy: Policy,
    pub decision: Decision,
}
#[derive(Serialize, Deserialize)]
enum Event {
    Install { revision: u16, source: String },
    Fork { from: Version },
    Book { branch: Version, receipt: Receipt },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Snapshot {
    pub branch: Version,
    pub parent: Version,
    pub seats: Seats,
    pub receipt: Option<Receipt>,
}

pub struct Db<S> {
    store: S,
    catalog: Catalog,
    versions: Vec<Snapshot>,
    heads: BTreeMap<Version, Version>,
    by_request: BTreeMap<(Version, u64), Version>,
    revisions: BTreeMap<u16, (String, Option<Rule>)>,
    poisoned: bool,
}
impl<S: Store> Db<S> {
    pub fn create(mut store: S) -> Result<Self> {
        ensure!(store.load()?.is_empty(), "nonempty store");
        let catalog = Catalog::default();
        store.commit(0, &serde_json::to_vec(&catalog)?)?;
        Ok(Self::empty(store, catalog))
    }
    fn empty(store: S, catalog: Catalog) -> Self {
        Self {
            store,
            catalog,
            versions: vec![Snapshot {
                branch: 0,
                parent: 0,
                seats: Seats::default(),
                receipt: None,
            }],
            heads: BTreeMap::from([(0, 0)]),
            by_request: BTreeMap::new(),
            revisions: BTreeMap::new(),
            poisoned: false,
        }
    }
    /// Rebuild from facts alone. Historical reads never invoke the VM.
    pub fn open(mut store: S) -> Result<Self> {
        let mut records = store.load()?.into_iter();
        let catalog: Catalog = serde_json::from_slice(&records.next().context("missing catalog")?)?;
        ensure!(catalog.format == 1, "unsupported format");
        let mut db = Self::empty(store, catalog);
        for bytes in records {
            db.apply(serde_json::from_slice(&bytes)?, false)?;
        }
        Ok(db)
    }
    pub fn install(&mut self, revision: u16, source: String) -> Result<Version> {
        let mut rule = Rule::new(&source)?;
        rule.evaluate(&[
            HostValue::Int(0),
            HostValue::Int(1),
            HostValue::Int(3),
            HostValue::Int(1),
        ])?;
        self.apply(Event::Install { revision, source }, true)
    }
    pub fn rules(&self) -> Result<Rules> {
        Rules::compile(self.catalog.clone())
    }
    pub fn into_store(self) -> S {
        self.store
    }
    pub fn head(&self, branch: Version) -> Result<Version> {
        self.heads.get(&branch).copied().context("unknown branch")
    }
    pub fn at(&self, v: Version) -> Result<Snapshot> {
        self.versions.get(v).copied().context("unknown version")
    }
    pub fn history(&self, mut v: Version, base: Version) -> Result<Vec<(Version, Receipt)>> {
        self.at(v)?;
        let mut items = Vec::new();
        while v != base {
            ensure!(v > base, "base is not an ancestor");
            let s = self.at(v)?;
            if let Some(receipt) = s.receipt {
                items.push((v, receipt));
            }
            v = s.parent;
        }
        items.reverse();
        Ok(items)
    }
    fn previous(&self, mut v: Version, r: Request) -> Result<Option<Version>> {
        // A fork inherits only the prefix through its branch point. Jump
        // between branch roots so replay of a long suffix stays linearithmic.
        while v > 0 {
            let branch = self.at(v)?.branch;
            if let Some(&id) = self.by_request.get(&(branch, r.id))
                && id <= v
            {
                ensure!(
                    self.at(id)?.receipt.context("missing result")?.request == r,
                    "request ID reused with different payload"
                );
                return Ok(Some(id));
            }
            v = self.at(branch)?.parent;
        }
        Ok(None)
    }
    pub fn fork(&mut self, from: Version) -> Result<Version> {
        self.apply(Event::Fork { from }, true)
    }
    pub fn book(
        &mut self,
        branch: Version,
        request: Request,
        policy: Policy,
        rules: &mut Rules,
    ) -> Result<Version> {
        ensure!(!self.poisoned, "reopen after uncertain commit");
        let head = self.head(branch)?;
        if let Some(v) = self.previous(head, request)? {
            return Ok(v);
        }
        ensure!(
            rules.catalog == self.catalog,
            "rules differ from recorded catalog"
        );
        let seats = self.at(head)?.seats;
        let owned = seats.owned(request)?;
        let decision = match policy {
            Policy::Original => rules.original.run(owned, request.quantity, seats.free())?,
            Policy::Fixed => rules.fixed.run(owned, request.quantity, seats.free())?,
            Policy::Revision(v) => {
                let (source, compiled) = self.revisions.get_mut(&v).context("unknown revision")?;
                if compiled.is_none() {
                    *compiled = Some(Rule::new(source)?);
                }
                let args = [
                    i64::from(owned),
                    i64::from(request.quantity),
                    i64::from(seats.free()),
                    i64::try_from(request.id)?,
                ]
                .map(HostValue::Int);
                compiled.as_mut().context("missing rule")?.evaluate(&args)?
            }
        };
        self.apply(
            Event::Book {
                branch,
                receipt: Receipt {
                    request,
                    policy,
                    decision,
                },
            },
            true,
        )
    }
    fn apply(&mut self, event: Event, persist: bool) -> Result<Version> {
        ensure!(!self.poisoned, "reopen after uncertain commit");
        let next = self.versions.len();
        let (branch, parent, receipt) = match &event {
            Event::Install { revision, .. } => {
                ensure!(
                    !self.revisions.contains_key(revision),
                    "rule already installed"
                );
                (0, self.head(0)?, None)
            }
            Event::Fork { from } => (next, *from, None),
            Event::Book { branch, receipt } => (*branch, self.head(*branch)?, Some(*receipt)),
        };
        let mut seats = self.at(parent)?.seats;
        if let Some(receipt) = receipt {
            if let Policy::Revision(n) = receipt.policy {
                ensure!(self.revisions.contains_key(&n), "missing historical rule");
            }
            let r = receipt.request;
            ensure!(
                self.previous(parent, r)?.is_none(),
                "duplicate committed request"
            );
            let owned = seats.owned(r)?;
            if receipt.decision == Decision::Sold {
                ensure!(r.quantity <= seats.free(), "oversold show");
                seats.0[usize::from(r.buyer)] = owned + r.quantity;
            }
        }
        if persist {
            let data = serde_json::to_vec(&event)?;
            self.poisoned = true;
            self.store.commit(next, &data)?;
            self.poisoned = false;
        }
        if let Event::Install { revision, source } = event {
            self.revisions.insert(revision, (source, None));
        }
        self.versions.push(Snapshot {
            branch,
            parent,
            seats,
            receipt,
        });
        self.heads.insert(branch, next);
        if let Some(item) = receipt {
            self.by_request.insert((branch, item.request.id), next);
        }
        Ok(next)
    }
}

impl Db<storage::Log<std::fs::File>> {
    /// Index a complete log in one pass without allocating a copy of every record.
    /// A partial last record is an error here. No repair is attempted.
    pub fn stream(store: storage::Log<std::fs::File>) -> Result<Self> {
        use std::io::{BufRead, BufReader, Seek};
        let mut reader = BufReader::with_capacity(256 * 1024, store.0.try_clone()?);
        reader.rewind()?;
        let mut bytes = Vec::new();
        storage::read_frame(&mut reader, 0, &mut bytes)?;
        let catalog: Catalog = serde_json::from_slice(&bytes)?;
        ensure!(catalog.format == 1, "unsupported format");
        let mut db = Self::empty(store, catalog);
        while !reader.fill_buf()?.is_empty() {
            storage::read_frame(&mut reader, db.versions.len(), &mut bytes)?;
            db.apply(serde_json::from_slice(&bytes)?, false)?;
        }
        Ok(db)
    }
}
