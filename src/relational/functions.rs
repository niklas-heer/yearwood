//! Versioned Morrow programs compute typed cells. Receivers index the saved
//! row without compiling the program. Replay re-reads every input instead.
use super::*;
use morrow::{Instance, Limits, Linker, Vm};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Cell {
    pub table: String,
    pub key: String,
    pub column: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum Argument {
    Cell(Cell),
    Literal(Value),
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Invocation {
    pub function: String,
    pub args: Vec<Argument>,
    pub target: Cell,
}

pub(super) struct Function {
    revision: Version,
    code: Instance<()>,
    vm: Vm,
}

impl Function {
    pub(super) fn compile(name: &str, source: &str, revision: Version) -> Result<Self> {
        ensure!(
            tables::valid_name(name) && source.len() <= 16384,
            "invalid function name or source length"
        );
        let p = morrow::compile_single("function", source).map_err(|e| anyhow::anyhow!("{e:?}"))?;
        ensure!(p.find_export("apply").is_some(), "missing apply export");
        Ok(Self {
            revision,
            code: Linker::new().instantiate(&p)?,
            vm: Vm::new(),
        })
    }
    fn run(&mut self, values: &[HostValue]) -> Result<Value> {
        let result = self.code.call(
            &mut self.vm,
            &mut (),
            "apply",
            values,
            Limits {
                fuel: 1024,
                ..Limits::default()
            },
        )?;
        match result.value {
            HostValue::Int(n) => Ok(Value::Integer(n)),
            HostValue::Bool(b) => Ok(Value::Boolean(b)),
            HostValue::String(s) => Ok(Value::Text(s)),
            _ => anyhow::bail!("apply must return a table scalar"),
        }
    }
}

impl Batch<'_> {
    pub(super) fn read_input(&mut self, cell: &Cell) -> Result<Row> {
        let row = match self
            .tables
            .live
            .get(&(cell.table.clone(), cell.key.clone()))
        {
            Some(row) => row.clone(),
            None => self
                .lineage
                .row(self.history, self.base, &cell.table, &cell.key)?
                .and_then(|r| r.values().cloned()),
        };
        let mut row = row.context("missing input row")?;
        self.tables.fill(&cell.table, &mut row);
        Ok(row)
    }

    fn load_function(&mut self, name: &str) -> Result<&mut Function> {
        if !self.functions.contains_key(name) {
            let r = self
                .lineage
                .row(self.history, self.base, "$functions", name)?
                .context("unknown function")?;
            let Some(Command::Function { source, .. }) = r.command else {
                anyhow::bail!("invalid function record")
            };
            self.functions.insert(
                name.to_owned(),
                Function::compile(name, &source, r.version)?,
            );
        }
        self.functions.get_mut(name).context("unknown function")
    }

    pub(super) fn map(&mut self, name: &str, columns: &[Vec<i64>]) -> Result<Record> {
        let n = columns.first().context("missing map inputs")?.len();
        ensure!(
            (1..=32).contains(&columns.len())
                && (1..=1024).contains(&n)
                && (columns.len() + 1) * n <= 4096
                && columns.iter().all(|c| c.len() == n),
            "invalid map dimensions"
        );
        let function = self.load_function(name)?;
        let revision = function.revision;
        let mut results = Vec::with_capacity(n);
        let mut args = Vec::with_capacity(columns.len());
        for i in 0..n {
            args.clear();
            args.extend(columns.iter().map(|column| HostValue::Int(column[i])));
            let Value::Integer(value) = function
                .run(&args)
                .with_context(|| format!("map row {i}"))?
            else {
                anyhow::bail!("map must return integers");
            };
            results.push(value);
        }
        self.append(
            Some(Command::Mapped {
                function: name.to_owned(),
                revision,
                columns: columns.to_vec(),
                results,
            }),
            None,
        )
    }

    pub(super) fn arguments(
        inputs: &[Argument],
        mut read: impl FnMut(&Cell) -> Result<Row>,
    ) -> Result<Vec<HostValue>> {
        ensure!(inputs.len() <= 32, "too many function inputs");
        let mut args = Vec::new();
        for arg in inputs {
            let value = match arg {
                Argument::Cell(c) => read(c)?.remove(&c.column).context("unknown input column")?,
                Argument::Literal(v) => v.clone(),
            };
            args.push(match value {
                Value::Integer(v) => HostValue::Int(v),
                Value::Text(v) => HostValue::String(v),
                Value::Boolean(v) => HostValue::Bool(v),
            });
        }
        Ok(args)
    }
    pub(super) fn require(&mut self, name: &str, inputs: &[Argument]) -> Result<Record> {
        let args = Self::arguments(inputs, |c| self.read_input(c))?;
        self.check_condition(name, inputs, args)
    }
    pub(super) fn check_condition(
        &mut self,
        name: &str,
        inputs: &[Argument],
        args: Vec<HostValue>,
    ) -> Result<Record> {
        let f = self.load_function(name)?;
        ensure!(
            f.run(&args)? == Value::Boolean(true),
            "condition {name} failed"
        );
        let cmd = Command::Checked {
            function: name.into(),
            args: inputs.to_vec(),
            revision: f.revision,
        };
        ensure!(
            serde_json::to_vec(&cmd)?.len() <= 32768,
            "check exceeds 32 KiB"
        );
        self.append(Some(cmd), None)
    }
    pub(super) fn call(&mut self, call: &Invocation) -> Result<Record> {
        let args = Self::arguments(&call.args, |c| self.read_input(c))?;
        self.apply_function(call, args)
    }
    pub(super) fn apply_function(
        &mut self,
        call: &Invocation,
        args: Vec<HostValue>,
    ) -> Result<Record> {
        let mut values = self.read_input(&call.target)?;
        let function = self.load_function(&call.function)?;
        values.insert(call.target.column.clone(), function.run(&args)?);
        let cmd = Command::Applied {
            call: call.clone(),
            revision: function.revision,
            values,
        };
        self.tables
            .validate(self.history, &mut self.lineage, self.base, &cmd)?;
        self.append(Some(cmd), None)
    }
}

impl Record {
    pub fn values(&self) -> Option<&Row> {
        match self.command.as_ref()? {
            Command::Put { values, .. } | Command::Applied { values, .. } => Some(values),
            _ => None,
        }
    }
}
impl Command {
    pub(super) fn replay_command(self) -> Option<Self> {
        match self {
            Self::Checkpoint { .. } | Self::WriteReceipt { .. } => None,
            Self::Mapped {
                function, columns, ..
            } => Some(Self::Map { function, columns }),
            Self::Checked { function, args, .. } => Some(Self::Require { function, args }),
            Self::Applied { call, .. } => Some(Self::Call { call }),
            other => Some(other),
        }
    }
}
