//! Reindex a branch between two pins without evaluating any user code.
//! Independent commands commute up to a shared schema, function or exchange.
use super::*;

struct Stream<'a> {
    source: &'a Snapshot,
    branch: Version,
    after: Version,
    end: Version,
    next: Option<Command>,
}

impl Stream<'_> {
    fn advance(&mut self) -> Result<Option<Command>> {
        let old = self.next.take();
        while self.after < self.end {
            self.after += 1;
            let r = self.source.record(self.after)?;
            if r.branch != self.branch {
                continue;
            }
            match r.command {
                None | Some(Command::Checkpoint { .. } | Command::WriteReceipt { .. }) => continue,
                cmd => self.next = cmd,
            }
            break;
        }
        Ok(old)
    }

    fn local(&self) -> bool {
        matches!(
            self.next,
            Some(
                Command::Applied { .. }
                    | Command::Checked { .. }
                    | Command::Put { .. }
                    | Command::Delete { .. }
            )
        )
    }
}

fn broadcast(streams: &mut [Stream]) -> Result<Command> {
    let cmd = streams[0].advance()?.context("missing broadcast")?;
    for stream in &mut streams[1..] {
        ensure!(
            stream.advance()?.as_ref() == Some(&cmd),
            "mismatched broadcast"
        );
    }
    Ok(cmd)
}

fn merge(streams: &mut [Stream], mut emit: impl FnMut(Command) -> Result<()>) -> Result<()> {
    while streams.iter().any(|s| s.next.is_some()) {
        for s in &mut *streams {
            while s.local() {
                emit(s.advance()?.context("missing row")?)?;
            }
        }
        if streams.iter().all(|s| s.next.is_none()) {
            break;
        }
        match broadcast(streams)? {
            Command::Exchange { order, .. } => {
                for part in order {
                    let cmd = if part == BROADCAST {
                        broadcast(streams)?
                    } else {
                        streams
                            .get_mut(usize::from(part))
                            .context("invalid exchange destination")?
                            .advance()?
                            .context("missing exchange input")?
                    };
                    ensure!(
                        destination(&cmd, streams.len())?.0 == part,
                        "invalid exchange route"
                    );
                    emit(cmd)?;
                }
            }
            cmd => emit(cmd)?,
        }
    }
    Ok(())
}

// The result is a private projection. Record order is explicit so a formerly
// local function can read another partition on a later counterfactual replay.
fn flush(targets: &mut [Database], branches: &[Version], id: u64, page: &[Command]) -> Result<()> {
    if page.is_empty() {
        return Ok(());
    }
    let order = page
        .iter()
        .map(|cmd| destination(cmd, targets.len()).map(|d| d.0))
        .collect::<Result<Vec<_>>>()?;
    for (i, (db, &branch)) in targets.iter_mut().zip(branches).enumerate() {
        let s = db.snapshot()?;
        ensure!(s.replica, "expected private replicas");
        let base = s.head(branch)?;
        let mut batch = Batch::new(&s, base, branch, s.cursor()?.0);
        batch.append(
            Some(Command::Exchange {
                id,
                order: order.clone(),
            }),
            None,
        )?;
        let mut revisions = HashMap::new();
        for (cmd, &part) in page.iter().zip(&order) {
            if part != BROADCAST && usize::from(part) != i {
                continue;
            }
            let mut fact = cmd.clone();
            match &mut fact {
                Command::Function { name, .. } => {
                    revisions.insert(
                        name.clone(),
                        batch.last.checked_add(1).context("version overflow")?,
                    );
                }
                Command::Applied {
                    call: Invocation { function, .. },
                    revision,
                    ..
                }
                | Command::Checked {
                    function, revision, ..
                } => {
                    *revision = match revisions.get(function) {
                        Some(&v) => v,
                        None => {
                            batch
                                .lineage
                                .row(&s, base, "$functions", function)?
                                .context("missing function revision")?
                                .version
                        }
                    };
                }
                _ => {}
            }
            batch.append(Some(fact), None)?;
        }
        let commit = Database::seal(&s, batch.changes)?;
        db.apply_commit(commit)?;
    }
    Ok(())
}

impl Database {
    /// Copy the recorded facts between two ordered branch cuts to private
    /// replicas. Only the coordinator may publish a finished layout.
    pub fn redistribute_interval(
        sources: &[Database],
        from: &[Version],
        to: &[Cursor],
        targets: &mut [Database],
        branches: &[Version],
        id: u64,
    ) -> Result<()> {
        let snapshots = snapshots(sources, from)?;
        ensure!(
            to.len() == sources.len()
                && (1..=32).contains(&targets.len())
                && targets.len() == branches.len(),
            "invalid layout"
        );
        let mut streams = vec![];
        for ((s, &after), &(end, digest)) in snapshots.iter().zip(from).zip(to) {
            ensure!(
                after >= 0 && after <= end && s.digest(end)? == digest,
                "invalid source cut"
            );
            let branch = if after == 0 {
                0
            } else {
                s.record(after)?.branch
            };
            ensure!(
                end == 0 || s.record(end)?.branch == branch,
                "wrong source branch"
            );
            let mut stream = Stream {
                source: s,
                branch,
                after,
                end,
                next: None,
            };
            stream.advance()?;
            streams.push(stream);
        }
        let mut page = vec![];
        let mut size = 0;
        merge(&mut streams, |cmd| {
            let bytes = serde_json::to_vec(&cmd)?.len();
            // Leave room for record headers and JSON Unicode escaping.
            if size + bytes > 96 * 1024 || page.len() >= 512 {
                flush(targets, branches, id, &page)?;
                page.clear();
                size = 0;
            }
            page.push(cmd);
            size += bytes;
            Ok(())
        })?;
        flush(targets, branches, id, &page)
    }
}
