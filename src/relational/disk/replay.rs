//! Replay an immutable source prefix in independently durable pages.
use super::*;
mod partitions;
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Progress {
    pub branch: Version,
    pub version: Version,
    pub through: Version,
    pub tip: Version,
}

#[derive(Debug, Serialize)]
pub struct Difference {
    pub key: String,
    pub before: Option<Row>,
    pub after: Option<Row>,
}
#[derive(Debug, Serialize)]
pub struct Diff {
    pub changes: Vec<Difference>,
    pub next: Option<String>,
}

// Each branch contributes one interval of global version numbers. A fork
// record belongs to the child, while its parent fixes the ancestor cutoff.
pub(super) fn segments(s: &Snapshot, base: i64, tip: i64) -> Result<HashMap<i64, i64>> {
    ensure!(base >= 0 && base <= tip, "invalid replay interval");
    let mut result = HashMap::new();
    let mut line = Lineage::default();
    let mut depth = 0;
    while let Some((b, v)) = line.segment(s, tip, depth)? {
        ensure!(v >= base, "base is not an ancestor");
        result.insert(b, v);
        if base >= b {
            ensure!(
                base == 0 || s.record(base)?.branch == b,
                "base is not an ancestor"
            );
            return Ok(result);
        }
        depth += 1;
    }
    ensure!(base == 0, "base is not an ancestor");
    Ok(result)
}

pub(super) fn visible_record(
    visible: &HashMap<i64, i64>,
    version: i64,
    data: &[u8],
) -> Result<Option<Record>> {
    let (branch, parent) = checked_header(version, data)?;
    if visible.get(&branch).is_none_or(|&cutoff| version > cutoff) {
        return Ok(None);
    }
    Ok(Some(unpack(version, branch, parent, &data[20..])?))
}

fn checkpoint(
    s: &Snapshot,
    mut records: Vec<Record>,
    progress: Progress,
    replace: Option<String>,
) -> Result<(Progress, Vec<Record>)> {
    let parent = records
        .last()
        .map(|r| r.version)
        .unwrap_or(s.heads.get(progress.branch)?.map_or(0, |v| v.value()));
    records.push(Record {
        branch: progress.branch,
        version: progress.version,
        parent,
        command: Some(Command::Checkpoint {
            through: progress.through,
            tip: progress.tip,
            replace,
        }),
        outcome: None,
    });
    Ok((progress, records))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum BranchRequest {
    Fork {
        from: Version,
    },
    StartReplay {
        from: Version,
        tip: Version,
        replacement: Command,
    },
    ResumeReplay {
        branch: Version,
        limit: Option<usize>,
    },
}

#[derive(Serialize)]
#[serde(untagged)]
pub enum BranchReply {
    Fork(Version),
    Replay(Progress),
}

impl Database {
    /// Build a branch operation on a caught-up replica. Only the coordinator
    /// can publish the resulting commit. A completed replay has no new facts.
    pub fn propose_branch(
        &self,
        request: BranchRequest,
        base: Cursor,
    ) -> Result<(BranchReply, Option<Commit>)> {
        let s = self.snapshot()?;
        ensure!(
            s.replica && s.cursor()? == base,
            "expected a synchronized replica"
        );
        let (reply, records) = match request {
            BranchRequest::Fork { from } => {
                let (records, _) = plan(&s, base.0, from, None, &[])?;
                (BranchReply::Fork(records[0].version), records)
            }
            BranchRequest::StartReplay {
                from,
                tip,
                replacement,
            } => {
                let (p, r) = Self::plan_start(&s, from, tip, replacement)?;
                (BranchReply::Replay(p), r)
            }
            BranchRequest::ResumeReplay { branch, limit } => {
                let (p, r) = Self::plan_resume(&s, branch, limit.unwrap_or(256), false)?;
                (BranchReply::Replay(p), r)
            }
        };
        let commit = if records.is_empty() {
            None
        } else {
            Some(Self::seal(&s, records)?)
        };
        Ok((reply, commit))
    }

    /// Start a writable fork with a replacement booking rule or named function.
    pub fn start_replay(&mut self, from: i64, tip: i64, replacement: Command) -> Result<Progress> {
        self.transaction(|s, tx| {
            ensure!(!s.replica, "read-only replica");
            let (progress, records) = Self::plan_start(s, from, tip, replacement)?;
            append(tx, s, &records)?;
            Ok(Mutation::Staged(progress))
        })
    }

    fn plan_start(
        s: &Snapshot,
        from: i64,
        tip: i64,
        replacement: Command,
    ) -> Result<(Progress, Vec<Record>)> {
        let replace = match &replacement {
            Command::Rule { .. } => None,
            Command::Function { name, .. } => Some(name.clone()),
            _ => anyhow::bail!("expected a rule or function"),
        };
        segments(s, from, tip)?;
        let last = s.cursor()?.0;
        let (records, _) = plan(s, last, from, None, &[replacement])?;
        let progress = Progress {
            branch: last + 1,
            version: last.checked_add(3).context("version overflow")?,
            through: from,
            tip,
        };
        checkpoint(s, records, progress, replace)
    }

    /// The checkpoint and every resulting write share a transaction. Retrying
    /// after a lost response continues from the latest committed position.
    pub fn resume_replay(&mut self, branch: i64, limit: usize) -> Result<Progress> {
        self.transaction(|s, tx| {
            ensure!(!s.replica, "read-only replica");
            let (progress, records) = Self::plan_resume(s, branch, limit, false)?;
            if records.is_empty() {
                return Ok(Mutation::Unchanged(progress));
            }
            append(tx, s, &records)?;
            Ok(Mutation::Staged(progress))
        })
    }

    fn plan_resume(
        s: &Snapshot,
        branch: i64,
        limit: usize,
        coordinated: bool,
    ) -> Result<(Progress, Vec<Record>)> {
        ensure!((1..=MAX_BATCH).contains(&limit), "invalid replay page size");
        let head = s.head(branch)?;
        let Some(Command::Checkpoint {
            mut through,
            tip,
            replace,
        }) = s.record(head)?.command
        else {
            anyhow::bail!("branch head is not a replay checkpoint")
        };
        if through == tip {
            return Ok((
                Progress {
                    branch,
                    version: head,
                    through,
                    tip,
                },
                Vec::new(),
            ));
        }
        let base = s.record(branch)?.parent;
        let visible = segments(s, base, tip)?;
        // Keep each source transaction together. The requested page
        // size is a target when the next transaction alone is larger.
        let target = tip.min(through.saturating_add(limit as i64));
        let mut end = if target == tip {
            tip
        } else if let Some((v, _)) = s
            .commits
            .range(through + 1..=target)?
            .next_back()
            .transpose()?
        {
            v.value()
        } else {
            let (v, _) = s
                .commits
                .range(through + 1..)?
                .next()
                .context("missing commit")??;
            tip.min(v.value())
        };
        let start = through;
        let mut commands = Vec::new();
        let mut maps = 0;
        let mut boundary = (through, 0);
        // Avoid publishing a checkpoint for each page of sibling traffic.
        // Bound extra work and never split the first relevant transaction.
        let scan_to = through.saturating_add(MAX_BATCH as i64);
        for entry in s.facts.range(through + 1..=tip)? {
            if through == end {
                if !commands.is_empty() || through >= scan_to {
                    break;
                }
                let (next, _) = s
                    .commits
                    .range(through + 1..)?
                    .next()
                    .context("missing commit")??;
                end = tip.min(next.value());
            }
            let (v, data) = entry?;
            ensure!(v.value() == through + 1, "missing source record");
            // Stop at the preceding commit if combining transactions
            // would exceed the planner's vector budget.
            if maps > 0 && s.commits.get(through)?.is_some() {
                boundary = (through, commands.len());
            }
            through = v.value();
            let Some(r) = visible_record(&visible, through, data.value())? else {
                continue;
            };
            if matches!(r.command, Some(Command::Exchange { .. })) {
                ensure!(
                    coordinated,
                    "cross-partition replay requires all partitions"
                );
                // Stop *before* this transaction. Other partitions may
                // still be working through earlier local transactions.
                through -= 1;
                ensure!(
                    s.commits.get(through)?.is_some(),
                    "invalid exchange boundary"
                );
                if through == start {
                    return Ok((
                        Progress {
                            branch,
                            version: head,
                            through,
                            tip,
                        },
                        vec![],
                    ));
                }
                end = through;
                break;
            }
            if let Some(cmd) = r
                .command
                .filter(|c| c.included_in_replay(&replace))
                .and_then(Command::replay_command)
            {
                if matches!(cmd, Command::Map { .. }) {
                    maps += 1;
                    if maps > MAX_MAPS {
                        ensure!(boundary.1 > 0, "oversized map transaction");
                        commands.truncate(boundary.1);
                        through = boundary.0;
                        break;
                    }
                }
                commands.push(cmd);
            }
        }
        ensure!(through == end || maps > MAX_MAPS, "short replay source");
        let last = s.cursor()?.0;
        let (records, _) = plan(s, last, head, Some(branch), &commands)?;
        let version = last
            .checked_add(records.len() as i64 + 1)
            .context("version overflow")?;
        checkpoint(
            s,
            records,
            Progress {
                branch,
                version,
                through,
                tip,
            },
            replace,
        )
    }

    /// Merge the common key range of two pages. A page may contain no
    /// differences and still have a continuation key.
    pub fn diff(
        &self,
        left: i64,
        right: i64,
        table: &str,
        after: &str,
        limit: usize,
    ) -> Result<Diff> {
        let s = self.snapshot()?;
        let a = tables::select(&s, left, table, None, after, limit)?;
        let b = tables::select(&s, right, table, None, after, limit)?;
        let next = a.next.into_iter().chain(b.next).min();
        let mut rows = BTreeMap::<String, [Option<Row>; 2]>::new();
        for (i, page) in [a.rows, b.rows].into_iter().enumerate() {
            for record in page {
                let (_, key) = record.row_address().context("missing row key")?;
                if next.as_ref().is_some_and(|end| key > end.as_str()) {
                    break;
                }
                rows.entry(key.to_owned()).or_default()[i] = record.values().cloned();
            }
        }
        let changes = rows
            .into_iter()
            .filter_map(|(key, [before, after])| {
                (before != after).then_some(Difference { key, before, after })
            })
            .collect();
        Ok(Diff { changes, next })
    }
}

impl Command {
    pub(super) fn included_in_replay(&self, replace: &Option<String>) -> bool {
        match self {
            Self::Function { name, .. } => replace.as_ref() != Some(name),
            Self::Rule { .. } => replace.is_some(),
            Self::Checkpoint { .. } | Self::WriteReceipt { .. } => false,
            _ => true,
        }
    }
}
