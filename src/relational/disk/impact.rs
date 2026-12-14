//! Pair replayed decisions with their immutable source records. No Morrow
//! invocation or assumption about contiguous branches is needed on reads.
use super::*;
use std::collections::BTreeMap;

#[derive(Debug, Serialize)]
pub struct DecisionChange {
    pub source: Version,
    pub replayed: Version,
    pub offset: usize,
    pub function: String,
    pub before: Value,
    pub after: Value,
}

#[derive(Default, Debug, Serialize)]
pub struct Totals {
    pub decisions: u64,
    pub changed: u64,
    pub numeric: u64,
    #[serde(serialize_with = "amount")]
    pub before: i128,
    #[serde(serialize_with = "amount")]
    pub after: i128,
    #[serde(serialize_with = "amount")]
    pub decreases: i128,
    #[serde(serialize_with = "amount")]
    pub increases: i128,
}

// Keep exact amounts even when a page sum exceeds the JSON integer range.
fn amount<S: serde::Serializer>(n: &i128, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_str(&n.to_string())
}

impl Totals {
    pub fn add(&mut self, before: i64, after: i64) {
        self.decisions += 1;
        self.changed += u64::from(before != after);
        self.numeric += 1;
        let (a, b) = (i128::from(before), i128::from(after));
        self.before += a;
        self.after += b;
        self.decreases += (a - b).max(0);
        self.increases += (b - a).max(0);
    }
}

#[derive(Debug, Serialize)]
pub struct Impact {
    pub previous: Option<Version>,
    pub totals: BTreeMap<String, Totals>,
    pub changes: Vec<DecisionChange>,
    pub next_offset: Option<usize>,
}

#[derive(Debug, Serialize)]
pub struct ImpactSummary {
    pub previous: Option<Version>,
    pub totals: BTreeMap<String, Totals>,
}

// Compare persisted inputs by reference. In particular, avoid duplicating
// entire vectors of arguments and outputs for each mapped command.
fn same_input(before: &Command, after: &Command) -> bool {
    use Command::*;
    match (before, after) {
        (
            Mapped {
                function: a,
                columns: x,
                ..
            },
            Mapped {
                function: b,
                columns: y,
                ..
            },
        ) => a == b && x == y,
        (
            Checked {
                function: a,
                args: x,
                ..
            },
            Checked {
                function: b,
                args: y,
                ..
            },
        ) => a == b && x == y,
        (Applied { call: a, .. }, Applied { call: b, .. }) => a == b,
        _ => before == after,
    }
}

impl Database {
    /// Compare one checkpoint to its source. Returns the preceding checkpoint
    /// on this branch. Sibling commits may occur between successive pages.
    pub fn compare_replay(
        &self,
        checkpoint: Version,
        mut visit: impl FnMut(&Record, &Record) -> Result<()>,
    ) -> Result<Option<Version>> {
        let s = self.snapshot()?;
        let head = s.record(checkpoint)?;
        let Some(Command::Checkpoint {
            through,
            tip,
            replace,
        }) = head.command
        else {
            anyhow::bail!("expected a replay checkpoint")
        };
        s.digest(checkpoint)?;
        let start = s
            .commits
            .range(..checkpoint)?
            .next_back()
            .context("missing commit")??
            .0
            .value()
            + 1;
        let first = s.record(start)?;
        if start == head.branch {
            ensure!(
                first.command.is_none() && through == first.parent,
                "invalid replay start"
            );
            return Ok(None);
        }
        let prior = s.record(first.parent)?;
        let Some(Command::Checkpoint {
            through: base,
            tip: old_tip,
            replace: old_replace,
        }) = prior.command
        else {
            anyhow::bail!("missing prior checkpoint")
        };
        ensure!(
            prior.branch == head.branch
                && tip == old_tip
                && replace == old_replace
                && base < through
                && through <= tip,
            "invalid replay range"
        );
        let visible = replay::segments(&s, s.record(head.branch)?.parent, tip)?;
        let mut next = start;
        for entry in s.facts.range(base + 1..=through)? {
            let (version, data) = entry?;
            let Some(source) = replay::visible_record(&visible, version.value(), data.value())?
            else {
                continue;
            };
            let Some(cmd) = source.command.as_ref() else {
                continue;
            };
            if !cmd.included_in_replay(&replace) {
                continue;
            }
            ensure!(next < checkpoint, "missing replay result");
            let result = s.record(next)?;
            ensure!(result.branch == head.branch, "invalid replay result");
            // Compare the exact input even when a changed output is later overwritten.
            ensure!(
                same_input(
                    cmd,
                    result.command.as_ref().context("missing replay command")?
                ),
                "replay inputs differ at {next}"
            );
            if matches!(
                cmd,
                Command::Mapped { .. } | Command::Applied { .. } | Command::Book { .. }
            ) {
                visit(&source, &result)?;
            }
            next += 1;
        }
        ensure!(next == checkpoint, "unexpected replay results");
        Ok(Some(prior.version))
    }

    /// Totals cover this entire checkpoint, including unchanged decisions.
    /// Offset and limit only affect the changed-decision sample.
    pub fn impact(&self, checkpoint: Version, offset: usize, limit: usize) -> Result<Impact> {
        ensure!((1..=256).contains(&limit), "invalid impact limit");
        let mut changes = Vec::new();
        let end = offset.saturating_add(limit);
        let summary = self.visit_changes(checkpoint, offset..end, |change| {
            changes.push(change);
            Ok(())
        })?;
        let count = summary.totals.values().map(|t| t.changed).sum::<u64>();
        Ok(Impact {
            previous: summary.previous,
            totals: summary.totals,
            changes,
            next_offset: (count > end as u64).then_some(end),
        })
    }

    /// Emit all changes for one checkpoint in source order. The summary
    /// is returned only after every pair has passed the input checks.
    pub fn stream_impact(
        &self,
        checkpoint: Version,
        visit: impl FnMut(DecisionChange) -> Result<()>,
    ) -> Result<ImpactSummary> {
        self.visit_changes(checkpoint, 0..usize::MAX, visit)
    }

    fn visit_changes(
        &self,
        checkpoint: Version,
        range: std::ops::Range<usize>,
        mut visit: impl FnMut(DecisionChange) -> Result<()>,
    ) -> Result<ImpactSummary> {
        let mut by_function = BTreeMap::<String, Totals>::new();
        let mut count = 0;
        let previous = self.compare_replay(checkpoint, |a, b| {
            let mut add = |name: &str, i, before: Value, after: Value| -> Result<()> {
                let totals = match by_function.get_mut(name) {
                    Some(t) => t,
                    None => by_function.entry(name.to_owned()).or_default(),
                };
                if let (Value::Integer(x), Value::Integer(y)) = (&before, &after) {
                    totals.add(*x, *y);
                } else {
                    totals.decisions += 1;
                    totals.changed += u64::from(before != after);
                }
                if before != after {
                    if range.contains(&count) {
                        visit(DecisionChange {
                            source: a.version,
                            replayed: b.version,
                            offset: i,
                            function: name.into(),
                            before,
                            after,
                        })?;
                    }
                    count += 1;
                }
                Ok(())
            };
            match (&a.command, &b.command) {
                (
                    Some(Command::Mapped {
                        function,
                        results: x,
                        ..
                    }),
                    Some(Command::Mapped { results: y, .. }),
                ) => {
                    ensure!(x.len() == y.len(), "mismatched map results");
                    for (i, (&x, &y)) in x.iter().zip(y).enumerate() {
                        add(function, i, Value::Integer(x), Value::Integer(y))?;
                    }
                }
                (
                    Some(Command::Applied {
                        call, values: x, ..
                    }),
                    Some(Command::Applied { values: y, .. }),
                ) => {
                    let col = &call.target.column;
                    add(
                        &call.function,
                        0,
                        x.get(col).context("missing source value")?.clone(),
                        y.get(col).context("missing replay value")?.clone(),
                    )?;
                }
                (Some(Command::Book { .. }), Some(Command::Book { .. })) => {
                    let answer = |r: &Record| -> Result<Value> {
                        Ok(Value::Text(format!(
                            "{:?}",
                            r.outcome.context("missing booking decision")?.decision
                        )))
                    };
                    add("$booking", 0, answer(a)?, answer(b)?)?;
                }
                _ => anyhow::bail!("invalid decision pair"),
            }
            Ok(())
        })?;
        Ok(ImpactSummary {
            previous,
            totals: by_function,
        })
    }
}
