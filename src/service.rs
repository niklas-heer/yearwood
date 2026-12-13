//! A local-only TCP service that speaks newline-delimited JSON.
//!
//! One worker thread owns the database and runs requests one at a time.
//! Connection threads validate each line and wait for the worker's answer,
//! which it sends only after `dispatch` has returned. See `docs/service.md`.

use anyhow::{Context, Result, anyhow, ensure};
use serde_json::{Value, json};
use std::{
    any::Any,
    io::{self, BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream, ToSocketAddrs},
    panic::{AssertUnwindSafe, catch_unwind},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc::{self, RecvTimeoutError, SyncSender, TrySendError},
    },
    thread,
    time::Duration,
};
use yearwood::relational::Database;

/// Longest accepted request line in bytes, excluding the newline.
const MAX_MESSAGE: usize = 64 * 1024;
const MAX_CONNECTIONS: usize = 64;
/// Requests waiting for the worker before new ones are refused as busy.
const QUEUE: usize = 64;
/// Close a connection that sends or accepts nothing for this long.
const IDLE: Duration = Duration::from_secs(60);
/// Stop waiting for the worker's answer after this long.
const ANSWER: Duration = Duration::from_secs(30);

type Job = (String, SyncSender<Value>);

/// Serve the database at `path` on a loopback `address` until the process ends.
/// Prints the bound address on stdout once the database has opened.
pub fn serve(path: &Path, address: &str) -> Result<()> {
    serve_with(path, address, || Ok(()))
}
fn serve_with(path: &Path, address: &str, start: impl FnOnce() -> Result<()>) -> Result<()> {
    let addresses: Vec<_> = address
        .to_socket_addrs()
        .with_context(|| format!("resolve {address}"))?
        .collect();
    ensure!(
        !addresses.is_empty() && addresses.iter().all(|a| a.ip().is_loopback()),
        "{address} is not a loopback address; the service only listens locally"
    );
    let listener = TcpListener::bind(&addresses[..]).with_context(|| format!("bind {address}"))?;
    let jobs = start_worker(path)?;
    start()?;
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{}", listener.local_addr()?)?;
    stdout.flush()?;
    drop(stdout);

    let open = Arc::new(AtomicUsize::new(0));
    for stream in listener.incoming() {
        let Ok(mut stream) = stream else {
            // Accept fails transiently, for example when file descriptors run out.
            thread::sleep(Duration::from_millis(50));
            continue;
        };
        let slot = Slot::take(&open);
        if slot.is_none() {
            if stream
                .set_write_timeout(Some(Duration::from_millis(100)))
                .is_ok()
            {
                let _ = send(&mut stream, &error("too many connections"));
            }
            continue;
        }
        let jobs = jobs.clone();
        thread::spawn(move || {
            let _slot = slot;
            let _ = connection(stream, &jobs);
        });
    }
    Ok(())
}

/// Start the thread that owns the database. `Database` need not be `Send`,
/// so the worker opens it itself and reports whether the first open worked.
fn start_worker(path: &Path) -> Result<SyncSender<Job>> {
    let (jobs, queue) = mpsc::sync_channel::<Job>(QUEUE);
    let (ready, opened) = mpsc::channel();
    let owned = path.to_owned();
    thread::Builder::new()
        .name("yearwood-database".into())
        .spawn(move || {
            let path = owned;
            let mut db = None;
            let first = Database::open(&path).map(|opened| db = Some(opened));
            let failed = first.is_err();
            let _ = ready.send(first);
            if failed {
                return;
            }
            for (line, answer) in queue {
                let result = catch_unwind(AssertUnwindSafe(|| run(&path, &mut db, &line)))
                    .unwrap_or_else(|panic| {
                        Err(anyhow!("database worker panicked: {}", text(&*panic)))
                    });
                let reply = match result {
                    Ok(value) => json!({ "ok": value }),
                    Err(e) => error(format!("{e:#}")),
                };
                let _ = answer.send(reply);
            }
        })
        .context("start database worker")?;
    opened
        .recv()
        .context("database worker stopped before opening")?
        .with_context(|| format!("open {}", path.display()))?;
    Ok(jobs)
}

/// Run one request. The database is taken out of `db` while it runs and put
/// back only on success, so an error or panic drops it and the next request
/// reopens it from disk.
fn run(path: &Path, db: &mut Option<Database>, line: &str) -> Result<Value> {
    let mut current = match db.take() {
        Some(current) => current,
        None => Database::open(path).context("reopen database")?,
    };
    let value = crate::dispatch(&mut current, line)?;
    *db = Some(current);
    Ok(value)
}

fn connection(stream: TcpStream, jobs: &SyncSender<Job>) -> io::Result<()> {
    stream.set_read_timeout(Some(IDLE))?;
    stream.set_write_timeout(Some(IDLE))?;
    let mut writer = stream.try_clone()?;
    let mut reader = BufReader::new(stream);
    let mut line = Vec::new();
    loop {
        line.clear();
        let limit = u64::try_from(MAX_MESSAGE + 1).unwrap_or(u64::MAX);
        if (&mut reader).take(limit).read_until(b'\n', &mut line)? == 0 {
            return Ok(());
        }
        let reply = if line.len() > MAX_MESSAGE && line.last() != Some(&b'\n') {
            reader.skip_until(b'\n')?;
            error(format!("message exceeds {MAX_MESSAGE} bytes"))
        } else if line.trim_ascii().is_empty() {
            continue;
        } else {
            answer(&line, jobs)
        };
        send(&mut writer, &reply)?;
    }
}

fn answer(line: &[u8], jobs: &SyncSender<Job>) -> Value {
    let Ok(line) = std::str::from_utf8(line.trim_ascii()) else {
        return error("message is not UTF-8");
    };
    if let Err(e) = serde_json::from_str::<Value>(line) {
        return error(format!("invalid JSON: {e}"));
    }
    let (reply, answered) = mpsc::sync_channel(1);
    match jobs.try_send((line.to_owned(), reply)) {
        Ok(()) => {}
        Err(TrySendError::Full(_)) => return error("service busy, retry later"),
        Err(TrySendError::Disconnected(_)) => return error("database worker stopped"),
    }
    match answered.recv_timeout(ANSWER) {
        Ok(reply) => reply,
        Err(RecvTimeoutError::Timeout) => {
            error("timed out waiting for the database; the request may still complete")
        }
        Err(RecvTimeoutError::Disconnected) => error("database worker stopped"),
    }
}

fn send(stream: &mut TcpStream, reply: &Value) -> io::Result<()> {
    let mut bytes = serde_json::to_vec(reply)?;
    bytes.push(b'\n');
    stream.write_all(&bytes)
}

fn error(message: impl Into<String>) -> Value {
    json!({ "error": message.into() })
}

fn text(panic: &(dyn Any + Send)) -> &str {
    panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("unknown cause")
}

/// One of the `MAX_CONNECTIONS` connection slots, released on drop.
struct Slot(Arc<AtomicUsize>);

impl Slot {
    fn take(open: &Arc<AtomicUsize>) -> Option<Self> {
        open.fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
            (n < MAX_CONNECTIONS).then_some(n + 1)
        })
        .ok()
        .map(|_| Self(Arc::clone(open)))
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Run the normal read service while a second connection follows a source.
/// Each reconnect resumes from the local committed digest.
pub fn follow(path: &Path, address: &str, source: std::net::SocketAddr) -> Result<()> {
    ensure!(source.ip().is_loopback(), "source must be on loopback");
    Database::open(path)?.replica_cursor()?;
    let local = path.to_owned();
    // Only start pulling after the listener binds and the database opens.
    serve_with(path, address, move || {
        thread::Builder::new()
            .name("yearwood-follower".into())
            .spawn(move || {
                loop {
                    let result = catch_unwind(|| follow_connection(&local, source));
                    match result {
                        Ok(Err(e)) => eprintln!("replication paused: {e:#}"),
                        Err(_) => eprintln!("replication worker panicked"),
                        Ok(Ok(())) => {}
                    }
                    thread::sleep(Duration::from_secs(1));
                }
            })?;
        Ok(())
    })
}
fn follow_connection(path: &Path, source: std::net::SocketAddr) -> Result<()> {
    #[derive(serde::Deserialize)]
    #[serde(untagged)]
    enum Response {
        Error {
            error: String,
        },
        Success {
            ok: Option<yearwood::relational::Commit>,
        },
    }
    let mut replica = Database::open(path)?;
    let mut stream = TcpStream::connect_timeout(&source, Duration::from_secs(3))?;
    stream.set_read_timeout(Some(IDLE))?;
    stream.set_write_timeout(Some(IDLE))?;
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut bytes = Vec::new();
    loop {
        send(
            &mut stream,
            &json!({"op":"changes","after":replica.replica_cursor()?}),
        )?;
        bytes.clear();
        (&mut reader)
            .take(8 * 1024 * 1024)
            .read_until(b'\n', &mut bytes)?;
        ensure!(
            bytes.last() == Some(&b'\n'),
            "source closed or reply too large"
        );
        match serde_json::from_slice::<Response>(&bytes)? {
            Response::Error { error } => anyhow::bail!("{error}"),
            Response::Success { ok: None } => thread::sleep(Duration::from_millis(250)),
            Response::Success { ok: Some(commit) } => replica.apply_commit(commit)?,
        }
    }
}
