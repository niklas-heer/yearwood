//! Keep independent transactions local. A remote read needs one ordering
//! point on every partition, including those with no application writes.
use super::*;
mod resize;

const BROADCAST: u8 = 32;

fn route(key: &str, count: usize) -> usize {
    let hash = Sha256::digest(key.as_bytes());
    (u64::from_be_bytes(hash[..8].try_into().unwrap()) % count as u64) as usize
}

fn destination(cmd: &Command, n: usize) -> Result<(u8, bool)> {
    let cell_part = |a: &Argument| match a {
        Argument::Cell(c) => Some(route(&c.key, n)),
        Argument::Literal(_) => None,
    };
    let (part, args) = match cmd {
        Command::CreateTable { .. } | Command::AlterTable { .. } | Command::Function { .. } => {
            return Ok((BROADCAST, false));
        }
        Command::Put { key, .. } | Command::Delete { key, .. } => {
            return Ok((route(key, n) as u8, false));
        }
        Command::Applied { call, .. } | Command::Call { call } => {
            (route(&call.target.key, n), &call.args)
        }
        Command::Checked { args, .. } | Command::Require { args, .. } => {
            (args.iter().find_map(cell_part).unwrap_or(0), args)
        }
        _ => anyhow::bail!("expected a table mutation, function, call or require"),
    };
    Ok((
        part as u8,
        args.iter().filter_map(cell_part).any(|p| p != part),
    ))
}

fn snapshots(dbs: &[Database], branches: &[Version]) -> Result<Vec<Snapshot>> {
    ensure!(
        (1..=32).contains(&dbs.len()) && branches.len() == dbs.len(),
        "invalid partition set"
    );
    dbs.iter()
        .map(|db| {
            let s = db.snapshot()?;
            ensure!(s.replica, "expected partition replicas");
            Ok(s)
        })
        .collect()
}

// The stored arguments remain cell references. Only the VM sees the resolved
// values, including earlier results in this same transaction.
fn exchange(
    sources: &[Snapshot],
    branches: &[Version],
    id: u64,
    commands: &[Command],
) -> Result<Vec<Vec<Record>>> {
    let n = sources.len();
    ensure!(
        commands.len() < MAX_BATCH,
        "cross-partition batch too large"
    );
    let order = commands
        .iter()
        .map(|c| destination(c, n).map(|d| d.0))
        .collect::<Result<Vec<_>>>()?;
    let marker = Command::Exchange {
        id,
        order: order.clone(),
    };
    let mut batches = sources
        .iter()
        .zip(branches)
        .map(|(s, &b)| {
            let mut batch = Batch::new(s, s.head(b)?, b, s.cursor()?.0);
            batch.append(Some(marker.clone()), None)?;
            Ok(batch)
        })
        .collect::<Result<Vec<_>>>()?;
    for (cmd, p) in commands.iter().zip(order) {
        if p == BROADCAST {
            for b in &mut batches {
                b.apply(cmd)?;
            }
            continue;
        }
        let i = usize::from(p);
        let mut read = |cell: &Cell| batches[route(&cell.key, n)].read_input(cell);
        match cmd {
            Command::Call { call } => {
                let args = Batch::arguments(&call.args, &mut read)?;
                batches[i].apply_function(call, args)?;
            }
            Command::Require { function, args } => {
                let values = Batch::arguments(args, &mut read)?;
                batches[i].check_condition(function, args, values)?;
            }
            _ => {
                batches[i].apply(cmd)?;
            }
        }
    }
    Ok(batches.into_iter().map(|b| b.changes).collect())
}

impl Database {
    /// Return the partition that owns a primary key across all tables.
    pub fn partition_for(key: &str, count: usize) -> Result<usize> {
        ensure!((1..=32).contains(&count), "invalid partition count");
        Ok(route(key, count))
    }

    /// Plan against replicas at one directory snapshot. The caller must
    /// check the global receipt first, then compare every cursor and publish
    /// all commits and the receipt in one directory transaction.
    pub fn propose_partitions(
        dbs: &[Database],
        branches: &[Version],
        expected: &[Version],
        id: u64,
        commands: Vec<Command>,
    ) -> Result<Vec<Option<Commit>>> {
        let sources = snapshots(dbs, branches)?;
        let n = sources.len();
        ensure!(
            expected.len() == n,
            "supply one expected version per partition"
        );
        ensure!(!commands.is_empty(), "empty transaction");
        ensure!(
            !commands
                .iter()
                .any(|cmd| matches!(cmd, Command::Applied { .. } | Command::Checked { .. })),
            "reserved record"
        );
        for (i, s) in sources.iter().enumerate() {
            ensure!(
                s.head(branches[i])? == expected[i],
                "expected head differs on partition {i}"
            );
        }
        let mut parts = vec![vec![]; n];
        for cmd in &commands {
            let (part, remote) = destination(cmd, n)?;
            if remote {
                let changes = exchange(&sources, branches, id, &commands)?;
                return sources
                    .iter()
                    .zip(changes)
                    .map(|(s, records)| Self::seal(s, records).map(Some))
                    .collect();
            }
            if part == BROADCAST {
                for p in &mut parts {
                    p.push(cmd.clone());
                }
            } else {
                parts[usize::from(part)].push(cmd.clone());
            }
        }
        parts
            .into_iter()
            .enumerate()
            .map(|(i, commands)| {
                if commands.is_empty() {
                    return Ok(None);
                }
                let s = &sources[i];
                let request = WriteRequest {
                    branch: branches[i],
                    expected: expected[i],
                    id,
                    commands,
                };
                let Prepared::New(records) = Self::prepare(s, &request, s.cursor()?.0)? else {
                    anyhow::bail!("missing directory receipt")
                };
                Self::seal(s, records).map(Some)
            })
            .collect()
    }

    /// Local pages can advance independently up to the next exchange.
    /// Once every partition has arrived, replay the whole exchange at once.
    pub fn propose_partition_replay(
        dbs: &[Database],
        branches: &[Version],
        id: u64,
        limit: usize,
    ) -> Result<Vec<(Progress, Option<Commit>)>> {
        let sources = snapshots(dbs, branches)?;
        let mut pages = sources
            .iter()
            .zip(branches)
            .map(|(s, &b)| Self::plan_resume(s, b, limit, true))
            .collect::<Result<Vec<_>>>()?;
        if pages.iter().all(|(_, rows)| rows.is_empty())
            && pages.iter().any(|(p, _)| p.through != p.tip)
        {
            let mut steps = pages.iter().map(|(p, _)| p.clone()).collect::<Vec<_>>();
            let (commands, replace) = read_exchange(&sources, &mut steps)?;
            let changes = exchange(&sources, branches, id, &commands)?;
            for ((page, mut p), (s, rows)) in
                pages.iter_mut().zip(steps).zip(sources.iter().zip(changes))
            {
                p.version = rows
                    .last()
                    .context("missing exchange")?
                    .version
                    .checked_add(1)
                    .context("version overflow")?;
                *page = checkpoint(s, rows, p, replace.clone())?;
            }
        }
        sources
            .iter()
            .zip(pages)
            .map(|(s, (p, records))| {
                let commit = if records.is_empty() {
                    None
                } else {
                    Some(Self::seal(s, records)?)
                };
                Ok((p, commit))
            })
            .collect()
    }
}

// Merge the original per-partition facts in request order. Consume each
// broadcast once and check that all histories describe the same transaction.
fn read_exchange(
    sources: &[Snapshot],
    steps: &mut [Progress],
) -> Result<(Vec<Command>, Option<String>)> {
    let mut streams = vec![];
    let mut marker = None;
    let mut replacement = None;
    for (s, p) in sources.iter().zip(steps) {
        ensure!(p.through < p.tip, "missing partition exchange");
        let Some(Command::Checkpoint { replace, .. }) = s.record(p.version)?.command else {
            anyhow::bail!("missing checkpoint")
        };
        ensure!(
            replacement.get_or_insert(replace.clone()) == &replace,
            "inconsistent replacement"
        );
        let start = p.through + 1;
        let end = s
            .commits
            .range(start..=p.tip)?
            .next()
            .context("missing exchange commit")??
            .0
            .value();
        let first = s.record(start)?.command.context("missing exchange")?;
        ensure!(
            matches!(first, Command::Exchange { .. })
                && marker.get_or_insert_with(|| first.clone()) == &first,
            "mismatched exchanges"
        );
        let mut stream = Vec::new();
        for v in start + 1..=end {
            if let Some(cmd) = s.record(v)?.command.and_then(Command::replay_command) {
                stream.push(cmd);
            }
        }
        streams.push(stream.into_iter());
        p.through = end;
    }
    let Some(Command::Exchange { order, .. }) = marker else {
        anyhow::bail!("missing exchange")
    };
    let replace = replacement.context("missing replacement")?;
    let mut commands = vec![];
    for part in order {
        let i = if part == BROADCAST {
            0
        } else {
            usize::from(part)
        };
        let cmd = streams
            .get_mut(i)
            .and_then(Iterator::next)
            .context("short exchange")?;
        ensure!(
            destination(&cmd, sources.len())?.0 == part,
            "misplaced command"
        );
        if part == BROADCAST {
            for other in &mut streams[1..] {
                ensure!(
                    other.next().as_ref() == Some(&cmd),
                    "inconsistent broadcast"
                );
            }
        }
        if cmd.included_in_replay(&replace) {
            commands.push(cmd);
        }
    }
    ensure!(
        streams.iter().all(|s| s.len() == 0),
        "unexpected exchange command"
    );
    Ok((commands, replace))
}
