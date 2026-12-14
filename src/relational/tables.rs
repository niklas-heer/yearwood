//! Schema and row visibility use the same branch cutoffs as bookings.
use super::*;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Column {
    Integer,
    Text,
    Boolean,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(untagged)]
pub enum Value {
    Integer(i64),
    Text(String),
    Boolean(bool),
}

pub type Row = BTreeMap<String, Value>;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Schema {
    pub columns: BTreeMap<String, Column>,
    #[serde(default)]
    pub indexes: BTreeSet<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Filter {
    pub column: String,
    pub value: Value,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct Page {
    pub rows: Vec<Record>,
    pub next: Option<String>,
}

pub(super) fn valid_name(s: &str) -> bool {
    (1..=64).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

impl Schema {
    fn check(&self) -> Result<()> {
        ensure!(
            (1..=64).contains(&self.columns.len()),
            "expected 1 to 64 columns"
        );
        ensure!(
            self.columns.keys().all(|name| valid_name(name)),
            "invalid column name"
        );
        ensure!(
            self.indexes
                .iter()
                .all(|name| self.columns.contains_key(name)),
            "unknown index column"
        );
        Ok(())
    }
    pub(super) fn check_value(&self, name: &str, value: &Value) -> Result<()> {
        let ty = match value {
            Value::Text(_) => Column::Text,
            Value::Integer(_) => Column::Integer,
            Value::Boolean(_) => Column::Boolean,
        };
        ensure!(
            self.columns.get(name) == Some(&ty),
            "unknown column or wrong type for {name}"
        );
        Ok(())
    }
    fn check_row(&self, row: &Row) -> Result<()> {
        ensure!(row.len() == self.columns.len(), "expected a complete row");
        for (name, value) in row {
            self.check_value(name, value)?;
        }
        Ok(())
    }
}

pub(super) trait TableHistory {
    // An empty primary key addresses the schema. User keys are never empty.
    fn local_row(
        &self,
        branch: Version,
        cutoff: Version,
        table: &str,
        key: &str,
    ) -> Result<Option<Record>>;
    fn candidates(
        &self,
        branch: Version,
        cutoff: Version,
        query: &Selection<'_>,
        after: &str,
    ) -> Result<Vec<String>>;
}
pub(super) struct Selection<'a> {
    pub table: &'a str,
    pub filter: Option<&'a Filter>,
    pub count: usize,
}

impl Record {
    pub(super) fn row_address(&self) -> Option<(&str, &str)> {
        match self.command.as_ref()? {
            Command::Function { name, .. } => Some(("$functions", name)),
            Command::Applied { call, .. } => Some((&call.target.table, &call.target.key)),
            Command::CreateTable { table, .. } | Command::AlterTable { table, .. } => {
                Some((table, ""))
            }
            Command::Put { table, key, .. } | Command::Delete { table, key } => Some((table, key)),
            _ => None,
        }
    }
    fn matches(&self, filter: Option<&Filter>) -> bool {
        match &self.command {
            Some(Command::Put { values, .. } | Command::Applied { values, .. }) => {
                filter.is_none_or(|f| values.get(&f.column) == Some(&f.value))
            }
            _ => false,
        }
    }
}

impl TableHistory for Memory {
    fn local_row(
        &self,
        branch: Version,
        cutoff: Version,
        table: &str,
        key: &str,
    ) -> Result<Option<Record>> {
        Ok(self
            .log
            .iter()
            .rev()
            .find(|r| {
                r.branch == branch && r.version <= cutoff && r.row_address() == Some((table, key))
            })
            .cloned())
    }
    fn candidates(
        &self,
        branch: Version,
        cutoff: Version,
        q: &Selection<'_>,
        after: &str,
    ) -> Result<Vec<String>> {
        let mut keys = BTreeSet::new();
        for r in &self.log {
            if r.branch == branch
                && r.version <= cutoff
                && let Some((t, k)) = r.row_address()
                && t == q.table
                && k > after
                // An absent column can acquire a default in a later schema.
                && r.values().is_some_and(|row|q.filter.is_none_or(|f|
                    row.get(&f.column).is_none_or(|value|value==&f.value)))
            {
                keys.insert(k);
            }
        }
        Ok(keys.into_iter().take(q.count).map(str::to_owned).collect())
    }
}

impl Lineage {
    pub(super) fn row(
        &mut self,
        h: &dyn History,
        v: Version,
        table: &str,
        key: &str,
    ) -> Result<Option<Record>> {
        let mut record = self.lookup_row(h, v, table, key)?;
        if let Some(Command::Put { values, .. } | Command::Applied { values, .. }) =
            record.as_mut().and_then(|r| r.command.as_mut())
        {
            let (_, defaults) = self.definition(h, v, table)?;
            fill(values, defaults);
        }
        Ok(record)
    }
    fn lookup_row(
        &mut self,
        h: &dyn History,
        v: Version,
        table: &str,
        key: &str,
    ) -> Result<Option<Record>> {
        let mut depth = 0;
        while let Some((branch, cutoff)) = self.segment(h, v, depth)? {
            if let Some(record) = h.local_row(branch, cutoff, table, key)? {
                return Ok(Some(record));
            }
            depth += 1;
        }
        Ok(None)
    }
    fn definition(&mut self, h: &dyn History, v: Version, table: &str) -> Result<&(Schema, Row)> {
        if !self.definitions.contains_key(table) {
            let def = match self.lookup_row(h, v, table, "")?.and_then(|r| r.command) {
                Some(Command::CreateTable { schema, .. }) => (schema, Row::new()),
                Some(Command::AlterTable {
                    schema, defaults, ..
                }) => (schema, defaults),
                _ => anyhow::bail!("unknown table {table}"),
            };
            self.definitions.insert(table.into(), def);
        }
        self.definitions
            .get(table)
            .context("missing table definition")
    }
    pub(super) fn schema(&mut self, h: &dyn History, v: Version, table: &str) -> Result<Schema> {
        Ok(self.definition(h, v, table)?.0.clone())
    }
}

#[derive(Default)]
pub(super) struct Pending {
    schemas: HashMap<String, Schema>,
    defaults: HashMap<String, Row>,
    pub(super) live: HashMap<(String, String), Option<Row>>,
}
fn fill(row: &mut Row, defaults: &Row) {
    for (col, value) in defaults {
        row.entry(col.clone()).or_insert_with(|| value.clone());
    }
}
impl Pending {
    pub fn fill(&self, table: &str, row: &mut Row) {
        if let Some(d) = self.defaults.get(table) {
            fill(row, d);
        }
    }
    pub fn alter(
        &mut self,
        h: &dyn History,
        lineage: &mut Lineage,
        v: Version,
        table: &str,
        schema: &Schema,
        delta: &Row,
    ) -> Result<Command> {
        schema.check()?;
        let mut defaults = self.defaults.get(table).cloned().unwrap_or_default();
        let old = if let Some(s) = self.schemas.get(table) {
            s.clone()
        } else {
            lineage.schema(h, v, table)?
        };
        if !self.defaults.contains_key(table)
            && let Some(Command::AlterTable {
                defaults: prior, ..
            }) = lineage.row(h, v, table, "")?.and_then(|r| r.command)
        {
            defaults = prior;
        }
        ensure!(
            old.columns
                .iter()
                .all(|(c, t)| schema.columns.get(c) == Some(t)),
            "cannot remove or retype a column"
        );
        for (c, value) in delta {
            schema.check_value(c, value)?;
            ensure!(
                !old.columns.contains_key(c) || defaults.get(c) == Some(value),
                "cannot change a historical default"
            );
            defaults.insert(c.clone(), value.clone());
        }
        ensure!(
            schema
                .columns
                .keys()
                .all(|c| old.columns.contains_key(c) || defaults.contains_key(c)),
            "missing column default"
        );
        let cmd = Command::AlterTable {
            table: table.into(),
            schema: schema.clone(),
            defaults: defaults.clone(),
        };
        ensure!(
            serde_json::to_vec(&cmd)?.len() <= 32768,
            "schema exceeds 32 KiB"
        );
        self.schemas.insert(table.into(), schema.clone());
        self.defaults.insert(table.into(), defaults);
        Ok(cmd)
    }
    pub fn validate(
        &mut self,
        h: &dyn History,
        lineage: &mut Lineage,
        v: Version,
        cmd: &Command,
    ) -> Result<()> {
        let (table, key) = match cmd {
            Command::CreateTable { table, schema } => {
                ensure!(valid_name(table), "invalid table name");
                schema.check()?;
                ensure!(
                    !self.schemas.contains_key(table) && lineage.row(h, v, table, "")?.is_none(),
                    "table already exists"
                );
                self.schemas.insert(table.clone(), schema.clone());
                return Ok(());
            }
            Command::Applied { call, .. } => (&call.target.table, &call.target.key),
            Command::Put { table, key, .. } | Command::Delete { table, key } => (table, key),
            _ => anyhow::bail!("expected a table command"),
        };
        ensure!(
            (1..=256).contains(&key.len()),
            "expected 1 to 256 key bytes"
        );
        let schema = match self.schemas.entry(table.clone()) {
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(lineage.schema(h, v, table)?)
            }
            std::collections::hash_map::Entry::Occupied(slot) => slot.into_mut(),
        };
        let address = (table.clone(), key.clone());
        if let Command::Put { values, .. } | Command::Applied { values, .. } = cmd {
            schema.check_row(values)?;
            ensure!(
                serde_json::to_vec(cmd)?.len() <= 32768,
                "row exceeds 32 KiB"
            );
            self.live.insert(address, Some(values.clone()));
        } else {
            let exists = match self.live.get(&address) {
                Some(live) => live.is_some(),
                None => lineage
                    .row(h, v, table, key)?
                    .is_some_and(|r| r.matches(None)),
            };
            ensure!(exists, "missing row");
            self.live.insert(address, None);
        }
        Ok(())
    }
}

pub(super) fn get(h: &dyn History, v: Version, table: &str, key: &str) -> Result<Option<Record>> {
    ensure!(!key.is_empty(), "empty key");
    let mut lineage = Lineage::default();
    lineage.schema(h, v, table)?;
    Ok(lineage.row(h, v, table, key)?.filter(|r| r.matches(None)))
}

// Merge a bounded page of keys from each visible segment. Old postings
// remain in history, so always recheck the newest visible row.
pub(super) fn select(
    h: &dyn History,
    v: Version,
    table: &str,
    filter: Option<&Filter>,
    after: &str,
    limit: usize,
) -> Result<Page> {
    ensure!((1..=256).contains(&limit), "limit must be 1 to 256");
    let mut lineage = Lineage::default();
    let schema = lineage.schema(h, v, table)?;
    if let Some(f) = filter {
        ensure!(schema.indexes.contains(&f.column), "column has no index");
        schema.check_value(&f.column, &f.value)?;
    }
    let q = Selection {
        table,
        filter,
        count: limit + 1,
    };
    let mut cursor = after.to_owned();
    let mut rows = Vec::new();
    let mut next = None;
    loop {
        let mut keys = BTreeSet::new();
        let mut depth = 0;
        while let Some((branch, cutoff)) = lineage.segment(h, v, depth)? {
            for key in h.candidates(branch, cutoff, &q, &cursor)? {
                keys.insert(key);
                if keys.len() > q.count {
                    keys.pop_last();
                }
            }
            depth += 1;
        }
        let more = keys.len() == q.count;
        for key in keys {
            if let Some(r) = lineage.row(h, v, table, &key)?
                && r.matches(filter)
            {
                if rows.len() == limit {
                    return Ok(Page { rows, next });
                }
                rows.push(r);
                if rows.len() == limit {
                    next = Some(key.clone());
                }
            }
            cursor = key;
        }
        if !more {
            return Ok(Page { rows, next: None });
        }
    }
}

impl Memory {
    pub fn schema(&self, v: Version, table: &str) -> Result<Schema> {
        Lineage::default().schema(self, v, table)
    }
    pub fn get(&self, v: Version, table: &str, key: &str) -> Result<Option<Record>> {
        get(self, v, table, key)
    }
    pub fn select(
        &self,
        v: Version,
        table: &str,
        filter: Option<&Filter>,
        after: &str,
        limit: usize,
    ) -> Result<Page> {
        select(self, v, table, filter, after, limit)
    }
}
