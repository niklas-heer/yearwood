//! Versioned user tables and ticket relations. The transaction planner is independent of the file format.
use crate::{Decision, Rule};
use anyhow::{Context, Result, ensure};
use morrow::HostValue;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[cfg(feature = "disk")]
mod disk;
#[cfg(feature = "disk")]
pub use disk::{
    BranchReply, BranchRequest, Commit, CommitPage, Cursor, Database, DatabaseOptions,
    DecisionChange, Diff, Difference, Impact, ImpactSummary, Join, JoinedRow, Progress, Proposal,
    RangePage, RangeQuery, Totals, WriteRequest,
};

mod functions;
pub use functions::{Argument, Cell, Invocation};
mod tables;
use tables::TableHistory;
pub use tables::{Column, Filter, Page, Row, Schema, Value};

pub type Version = i64;
pub const ORIGINAL: &str = include_str!("../../original.mr");
pub const FIXED: &str = include_str!("../../fixed.mr");
pub const MAX_BATCH: usize = 10_000;
const MAX_MAPS: usize = 64;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Command {
    /// First fact of a transaction with remote cell reads. Each entry
    /// identifies the destination of the next command in source order.
    Exchange {
        id: u64,
        order: Vec<u8>,
    },
    Checkpoint {
        through: Version,
        tip: Version,
        replace: Option<String>,
    },
    Function {
        name: String,
        source: String,
    },
    /// Apply a pure integer function to independent rows of columnar inputs.
    Map {
        function: String,
        columns: Vec<Vec<i64>>,
    },
    Mapped {
        function: String,
        revision: Version,
        columns: Vec<Vec<i64>>,
        results: Vec<i64>,
    },
    Require {
        function: String,
        args: Vec<Argument>,
    },
    Checked {
        function: String,
        args: Vec<Argument>,
        revision: Version,
    },
    Call {
        call: Invocation,
    },
    Applied {
        call: Invocation,
        revision: Version,
        values: Row,
    },
    /// Written only by write_once. Clients cannot submit receipt records.
    WriteReceipt {
        id: u64,
        expected: Version,
        hash: [u8; 32],
    },
    CreateTable {
        table: String,
        schema: Schema,
    },
    AlterTable {
        table: String,
        schema: Schema,
        #[serde(default)]
        defaults: Row,
    },
    Put {
        table: String,
        key: String,
        values: Row,
    },
    Delete {
        table: String,
        key: String,
    },
    Show {
        id: u32,
        title: String,
        capacity: u32,
    },
    Buyer {
        id: u32,
        name: String,
    },
    Rule {
        source: String,
    },
    Book {
        id: u64,
        show: u32,
        buyer: u32,
        quantity: u32,
    },
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Outcome {
    pub rule: Version,
    pub decision: Decision,
    pub sold: u32,
    pub owned: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Record {
    pub version: Version,
    pub branch: Version,
    pub parent: Version,
    // Only a fork has no command. Only bookings have an outcome.
    pub command: Option<Command>,
    pub outcome: Option<Outcome>,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct View {
    pub title: String,
    pub name: String,
    pub capacity: u32,
    pub sold: u32,
    pub owned: u32,
}

// Indexes point back to the facts that last changed a row.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Key {
    Show(u32),
    Buyer(u32),
    Rule,
    Sold(u32),
    Owned(u32, u32),
    Request(u64),
    Write(u64),
}
impl Record {
    fn keys(&self, mut add: impl FnMut(Key)) {
        match self.command {
            Some(Command::WriteReceipt { id, .. }) => add(Key::Write(id)),
            Some(Command::Show { id, .. }) => add(Key::Show(id)),
            Some(Command::Buyer { id, .. }) => add(Key::Buyer(id)),
            Some(Command::Rule { .. }) => add(Key::Rule),
            Some(Command::Book {
                id, show, buyer, ..
            }) => {
                add(Key::Request(id));
                if self.outcome.is_some_and(|o| o.decision == Decision::Sold) {
                    add(Key::Sold(show));
                    add(Key::Owned(show, buyer));
                }
            }
            Some(
                Command::Exchange { .. }
                | Command::Checkpoint { .. }
                | Command::Function { .. }
                | Command::Call { .. }
                | Command::Require { .. }
                | Command::Checked { .. }
                | Command::AlterTable { .. }
                | Command::Applied { .. }
                | Command::Map { .. }
                | Command::Mapped { .. }
                | Command::CreateTable { .. }
                | Command::Put { .. }
                | Command::Delete { .. },
            )
            | None => {}
        }
    }
}

trait History: TableHistory {
    fn record(&self, v: Version) -> Result<Record>;
    fn local(&self, branch: Version, cutoff: Version, key: Key) -> Result<Option<Record>>;
    fn highest_root_request(&self) -> Result<Option<u64>> {
        Ok(None)
    }
}

// Discover ancestry only as far as a miss requires. Each subsequent row
// in the same transaction can reuse the branch IDs and version cutoffs.
#[derive(Default)]
struct Lineage {
    segments: Vec<(Version, Version)>,
    // This lineage belongs to one fixed historical version. Schema changes
    // inside a pending write are tracked separately in tables::Pending.
    definitions: HashMap<String, (Schema, Row)>,
}
impl Lineage {
    fn segment(
        &mut self,
        history: &dyn History,
        base: Version,
        depth: usize,
    ) -> Result<Option<(Version, Version)>> {
        ensure!(base >= 0, "invalid version");
        if depth == self.segments.len() {
            let v = match self.segments.last() {
                None => base,
                Some(&(0, _)) => return Ok(None),
                Some(&(branch, cutoff)) => {
                    let fork = history.record(branch)?;
                    ensure!(
                        fork.command.is_none() && fork.parent < branch && branch <= cutoff,
                        "bad ancestry"
                    );
                    fork.parent
                }
            };
            if v == 0 {
                return Ok(None);
            }
            self.segments.push((history.record(v)?.branch, v));
        }
        Ok(self.segments.get(depth).copied())
    }
    fn lookup(&mut self, history: &dyn History, base: Version, key: Key) -> Result<Option<Record>> {
        let mut depth = 0;
        while let Some((branch, v)) = self.segment(history, base, depth)? {
            if let Some(record) = history.local(branch, v, key)? {
                return Ok(Some(record));
            }
            depth += 1;
        }
        Ok(None)
    }
}

// Read an immutable base plus this transaction's writes. The cache cannot
// survive a rollback, a branch switch or another writer's commit.
struct Batch<'a> {
    history: &'a dyn History,
    base: Version,
    branch: Version,
    last: Version,
    root_high: Option<u64>,
    lineage: Lineage,
    functions: HashMap<String, functions::Function>,
    tables: tables::Pending,
    rows: HashMap<Key, Option<Record>>,
    changes: Vec<Record>,
    rule: Option<(Version, Rule)>,
}
impl<'a> Batch<'a> {
    fn new(history: &'a dyn History, base: Version, branch: Version, last: Version) -> Self {
        Self {
            history,
            base,
            branch,
            last,
            root_high: None,
            lineage: Lineage::default(),
            functions: Default::default(),
            tables: Default::default(),
            rows: HashMap::new(),
            changes: Vec::new(),
            rule: None,
        }
    }
    fn get(&mut self, key: Key) -> Result<Option<&Record>> {
        if let std::collections::hash_map::Entry::Vacant(slot) = self.rows.entry(key) {
            // Skip only proven misses. Pending IDs are already in rows.
            let new_id = matches!((key,self.root_high),(Key::Request(id),Some(high)) if id>high);
            slot.insert(if new_id {
                None
            } else {
                self.lineage.lookup(self.history, self.base, key)?
            });
        }
        Ok(self.rows[&key].as_ref())
    }
    fn view(&mut self, show: u32, buyer: u32) -> Result<View> {
        let Some(Command::Show {
            title, capacity, ..
        }) = self.get(Key::Show(show))?.and_then(|r| r.command.as_ref())
        else {
            anyhow::bail!("unknown show")
        };
        let (title, capacity) = (title.clone(), *capacity);
        let Some(Command::Buyer { name, .. }) = self
            .get(Key::Buyer(buyer))?
            .and_then(|r| r.command.as_ref())
        else {
            anyhow::bail!("unknown buyer")
        };
        let name = name.clone();
        let sold = self
            .get(Key::Sold(show))?
            .and_then(|r| r.outcome)
            .map_or(0, |o| o.sold);
        let owned = self
            .get(Key::Owned(show, buyer))?
            .and_then(|r| r.outcome)
            .map_or(0, |o| o.owned);
        ensure!(owned <= sold && sold <= capacity, "invalid inventory");
        Ok(View {
            title,
            name,
            capacity,
            sold,
            owned,
        })
    }
    fn append(&mut self, command: Option<Command>, outcome: Option<Outcome>) -> Result<Record> {
        self.last = self.last.checked_add(1).context("version overflow")?;
        let record = Record {
            version: self.last,
            branch: self.branch,
            parent: self.changes.last().map_or(self.base, |r| r.version),
            command,
            outcome,
        };
        record.keys(|key| {
            self.rows.insert(key, Some(record.clone()));
        });
        self.changes.push(record.clone());
        Ok(record)
    }
    fn apply(&mut self, cmd: &Command) -> Result<Record> {
        let mut outcome = None;
        match cmd {
            Command::Exchange { .. }
            | Command::Checkpoint { .. }
            | Command::WriteReceipt { .. }
            | Command::Checked { .. }
            | Command::Applied { .. }
            | Command::Mapped { .. } => {
                anyhow::bail!("reserved record")
            }
            Command::Function { name, source } => {
                let v = self.last.checked_add(1).context("version overflow")?;
                self.functions
                    .insert(name.clone(), functions::Function::compile(name, source, v)?);
            }
            Command::Map { function, columns } => return self.map(function, columns),
            Command::Require { function, args } => return self.require(function, args),
            Command::AlterTable {
                table,
                schema,
                defaults,
            } => {
                let cmd = self.tables.alter(
                    self.history,
                    &mut self.lineage,
                    self.base,
                    table,
                    schema,
                    defaults,
                )?;
                return self.append(Some(cmd), None);
            }
            Command::Call { call } => return self.call(call),
            Command::CreateTable { .. } | Command::Put { .. } | Command::Delete { .. } => {
                self.tables
                    .validate(self.history, &mut self.lineage, self.base, cmd)?;
            }
            Command::Show {
                id,
                title,
                capacity,
            } => {
                ensure!(
                    !title.is_empty() && title.len() <= 256 && *capacity > 0,
                    "invalid show"
                );
                ensure!(self.get(Key::Show(*id))?.is_none(), "duplicate show");
            }
            Command::Buyer { id, name } => {
                ensure!(!name.is_empty() && name.len() <= 256, "invalid buyer");
                ensure!(self.get(Key::Buyer(*id))?.is_none(), "duplicate buyer");
            }
            Command::Rule { source } => {
                ensure!(source.len() <= 16384, "rule too large");
                let mut rule = Rule::new(source)?;
                rule.run(0, 1, 3)?;
                let record = self.append(Some(cmd.clone()), None)?;
                self.rule = Some((record.version, rule));
                return Ok(record);
            }
            &Command::Book {
                id,
                show,
                buyer,
                quantity,
            } => {
                if let Some(old) = self.get(Key::Request(id))? {
                    ensure!(old.command.as_ref() == Some(cmd), "conflicting retry");
                    return Ok(old.clone());
                }
                ensure!(quantity > 0, "empty group");
                let View {
                    capacity,
                    mut sold,
                    mut owned,
                    ..
                } = self.view(show, buyer)?;
                if self.rule.is_none() {
                    let (v, source) = match self.get(Key::Rule)? {
                        Some(r) => {
                            let Some(Command::Rule { source }) = &r.command else {
                                anyhow::bail!("bad rule index")
                            };
                            (r.version, source.as_str())
                        }
                        None => (0, FIXED),
                    };
                    self.rule = Some((v, Rule::new(source)?));
                }
                let (rule, vm) = self.rule.as_mut().context("missing rule")?;
                let decision = vm.evaluate(
                    &[owned, quantity, capacity - sold].map(|n| HostValue::Int(i64::from(n))),
                )?;
                if decision == Decision::Sold {
                    ensure!(quantity <= capacity - sold, "rule oversold show");
                    sold += quantity;
                    owned += quantity;
                }
                outcome = Some(Outcome {
                    rule: *rule,
                    decision,
                    sold,
                    owned,
                });
            }
        }
        self.append(Some(cmd.clone()), outcome)
    }
}

fn plan(
    history: &dyn History,
    last: Version,
    base: Version,
    branch: Option<Version>,
    commands: &[Command],
) -> Result<(Vec<Record>, Vec<Record>)> {
    ensure!(commands.len() <= MAX_BATCH, "batch too large");
    ensure!(
        commands
            .iter()
            .filter(|c| matches!(c, Command::Map { .. }))
            .count()
            <= MAX_MAPS,
        "too many maps in a transaction"
    );
    let mut batch = Batch::new(
        history,
        base,
        branch.unwrap_or(last.checked_add(1).context("version overflow")?),
        last,
    );
    if branch == Some(0) && commands.len() > 32 {
        batch.root_high = history.highest_root_request()?;
    }
    if branch.is_none() {
        ensure!(base >= 0, "invalid base");
        if base != 0 {
            history.record(base)?;
        }
        batch.append(None, None)?;
    }
    let replies = commands
        .iter()
        .map(|cmd| batch.apply(cmd))
        .collect::<Result<_>>()?;
    Ok((batch.changes, replies))
}

fn replay(
    history: &dyn History,
    base: Version,
    mut tip: Version,
    source: &str,
) -> Result<Vec<Command>> {
    let mut commands = Vec::new();
    while tip != base {
        ensure!(tip > base && tip > 0, "base is not an ancestor");
        let record = history.record(tip)?;
        if let Some(cmd) = record.command.and_then(Command::replay_command)
            && !matches!(cmd, Command::Rule { .. })
        {
            ensure!(commands.len() < MAX_BATCH - 1, "replay too large");
            commands.push(cmd);
        }
        tip = record.parent;
    }
    commands.push(Command::Rule {
        source: source.into(),
    });
    commands.reverse();
    Ok(commands)
}

/// Small reference implementation. The persistent adapter uses the same planner.
#[derive(Default)]
pub struct Memory {
    log: Vec<Record>,
    heads: HashMap<Version, Version>,
}
impl History for Memory {
    fn record(&self, v: Version) -> Result<Record> {
        self.log
            .get(
                usize::try_from(v)?
                    .checked_sub(1)
                    .context("root has no record")?,
            )
            .cloned()
            .context("unknown version")
    }
    fn local(&self, branch: Version, cutoff: Version, key: Key) -> Result<Option<Record>> {
        Ok(self
            .log
            .iter()
            .rev()
            .find(|r| {
                let mut found = false;
                if r.branch == branch && r.version <= cutoff {
                    r.keys(|k| found |= k == key);
                }
                found
            })
            .cloned())
    }
}
impl Memory {
    pub fn head(&self, branch: Version) -> Result<Version> {
        if branch == 0 {
            return Ok(*self.heads.get(&0).unwrap_or(&0));
        }
        self.heads.get(&branch).copied().context("unknown branch")
    }
    pub fn view(&self, v: Version, show: u32, buyer: u32) -> Result<View> {
        Batch::new(self, v, 0, 0).view(show, buyer)
    }
    fn commit(
        &mut self,
        base: Version,
        branch: Option<Version>,
        commands: &[Command],
    ) -> Result<Vec<Record>> {
        let (changes, replies) = plan(self, self.log.len().try_into()?, base, branch, commands)?;
        if let Some(tip) = changes.last() {
            self.heads.insert(tip.branch, tip.version);
        }
        self.log.extend(changes);
        Ok(replies)
    }
    pub fn write(&mut self, branch: Version, commands: &[Command]) -> Result<Vec<Record>> {
        self.commit(self.head(branch)?, Some(branch), commands)
    }
    pub fn fork(&mut self, base: Version) -> Result<Version> {
        self.commit(base, None, &[])?;
        Ok(self.log.len().try_into()?)
    }
    pub fn replay(&mut self, base: Version, tip: Version, source: &str) -> Result<Version> {
        let commands = replay(self, base, tip, source)?;
        let branch = Version::try_from(self.log.len())? + 1;
        self.commit(base, None, &commands)?;
        Ok(branch)
    }
}
