//! Bounded JSON service. Local readers use committed snapshots while the
//! writer waits for storage. Cluster operations share a coordinator session.
mod access;
mod tls;
use anyhow::{Context, Result, anyhow, ensure};
use serde_json::{Value, json};
use std::{
    any::Any,
    io::{self, BufRead, BufReader, Read, Write},
    net::{Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs},
    panic::{AssertUnwindSafe, catch_unwind},
    path::Path,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc::{self, RecvTimeoutError, SyncSender, TrySendError},
    },
    thread,
    time::{Duration, Instant},
};
use yearwood::relational::{Commit, Cursor, Database, DatabaseOptions, WriteRequest};

/// Longest accepted request line in bytes, excluding the newline.
const MAX_MESSAGE: usize = 64 * 1024;
const MAX_CONNECTIONS: usize = 64;
/// Requests waiting for the worker before new ones are refused as busy.
const QUEUE: usize = 64;
/// Close a connection that sends or accepts nothing for this long.
const IDLE: Duration = Duration::from_secs(60);
/// Stop waiting for the worker's answer after this long.
const ANSWER: Duration = Duration::from_secs(30);

const POLL: Duration = Duration::from_millis(250);

/// Only connection threads wait here. A generation counter closes the
/// race between checking the log and going to sleep.
#[derive(Default)]
struct Updates {
    generation: Mutex<u64>,
    changed: Condvar,
}

impl Updates {
    fn notify(&self) {
        if let Ok(mut generation) = self.generation.lock() {
            *generation = generation.wrapping_add(1);
            self.changed.notify_all();
        }
    }

    fn wait(&self, before: u64) -> bool {
        let Ok(current) = self.generation.lock() else {
            return false;
        };
        self.changed
            .wait_timeout_while(current, POLL, |generation| *generation == before)
            .is_ok_and(|(generation, _)| *generation != before)
    }
}

pub(crate) struct Job {
    pub request: Value,
    grant: Option<Arc<access::Grant>>,
    answer: SyncSender<Value>,
}
impl Job {
    pub fn authorize(&self, db: &Database) -> Result<()> {
        if let Some(g) = &self.grant {
            ensure!(g.allows(db, &self.request), "permission denied");
        }
        Ok(())
    }
    pub fn read(&self, db: &mut Database) -> Result<Value> {
        self.authorize(db)?;
        let mut value = crate::dispatch(db, &self.request)?;
        if let Some(g) = &self.grant {
            g.restrict(&self.request, &mut value);
        }
        Ok(value)
    }
    fn reply(self, result: Result<Value>, stats: &Stats) {
        stats.requests.fetch_add(1, Ordering::Relaxed);
        stats
            .errors
            .fetch_add(usize::from(result.is_err()), Ordering::Relaxed);
        let reply = match result {
            Ok(value) => json!({"ok":value}),
            Err(e) => error(format!("{e:#}")),
        };
        let _ = self.answer.send(reply);
    }
}
#[derive(Default)]
struct Stats {
    stopping: Arc<AtomicBool>,
    requests: AtomicUsize,
    errors: AtomicUsize,
    busy_us: AtomicUsize,
    updates: Updates,
}
#[derive(Default)]
struct Groups {
    write_groups: u64,
    grouped_requests: u64,
}

pub(crate) fn open(path: &Path) -> Result<Database> {
    let mut options = DatabaseOptions::default();
    if let Some(value) = std::env::var_os("YEARWOOD_QUICK_REPAIR") {
        options.quick_repair = match value.to_str() {
            Some("1") => true,
            Some("0") => false,
            _ => anyhow::bail!("YEARWOOD_QUICK_REPAIR must be 0 or 1"),
        };
    }
    Database::open_with(path, options)
}

/// Serve the database at `path` on a loopback `address` until the process ends.
/// Prints the bound address on stdout once the database has opened.
pub fn serve(path: &Path, address: &str) -> Result<()> {
    serve_with(
        open(path)?,
        address,
        false,
        |db, job| job.read(db),
        |_| Ok(None),
    )
}
pub(crate) fn serve_with(
    db: Database,
    address: &str,
    cluster: bool,
    dispatch: impl FnMut(&mut Database, &Job) -> Result<Value> + Send + 'static,
    start: impl FnOnce(Arc<AtomicBool>) -> Result<Option<thread::JoinHandle<()>>>,
) -> Result<()> {
    let addresses: Vec<_> = address
        .to_socket_addrs()
        .with_context(|| format!("resolve {address}"))?
        .collect();
    let config = tls::server()?;
    let policy = access::load(config.is_some())?;
    ensure!(
        !cluster || config.is_some(),
        "cluster service requires YEARWOOD_TLS_DIR"
    );
    ensure!(
        !addresses.is_empty() && (cluster || addresses.iter().all(|a| a.ip().is_loopback())),
        "{address} is not a loopback address; the service only listens locally"
    );
    let listener = TcpListener::bind(&addresses[..]).with_context(|| format!("bind {address}"))?;
    let stats = Arc::new(Stats::default());
    let mut workers = Vec::new();
    let reads = (!cluster)
        .then(|| readers(db.clone(), stats.clone(), &mut workers))
        .transpose()?;
    let jobs = start_worker(db, dispatch, !cluster, stats.clone(), &mut workers)?;
    #[cfg(unix)]
    shutdown_on_signal(listener.local_addr()?, stats.clone())?;
    if let Some(worker) = start(stats.stopping.clone())? {
        workers.push(worker);
    }
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{}", listener.local_addr()?)?;
    stdout.flush()?;
    drop(stdout);

    let mut clients: Vec<(std::sync::Weak<TcpStream>, thread::JoinHandle<()>)> = Vec::new();
    for stream in listener.incoming() {
        if stats.stopping.load(Ordering::Acquire) {
            break;
        }
        let Ok(mut stream) = stream else {
            // Accept fails transiently, for example when file descriptors run out.
            thread::sleep(Duration::from_millis(50));
            continue;
        };
        clients.retain(|(_, handle)| !handle.is_finished());
        if clients.len() >= MAX_CONNECTIONS {
            if config.is_none()
                && stream
                    .set_write_timeout(Some(Duration::from_millis(100)))
                    .is_ok()
            {
                let _ = send(&mut stream, &error("too many connections"));
            }
            continue;
        }
        let jobs = jobs.clone();
        let stats = stats.clone();
        let reads = reads.clone();
        let config = config.clone();
        let policy = policy.clone();
        let Ok(socket) = stream.try_clone().map(Arc::new) else {
            continue;
        };
        let weak = Arc::downgrade(&socket);
        let handle = thread::spawn(move || {
            let _socket = socket;
            let _ = connection(stream, &jobs, reads.as_ref(), &stats, config, policy);
        });
        clients.push((weak, handle));
    }
    drop((listener, jobs, reads));
    // Stop reading new requests, but leave the reply half open for accepted jobs.
    for (socket, _) in &clients {
        if let Some(socket) = socket.upgrade() {
            let _ = socket.shutdown(Shutdown::Read);
        }
    }
    for (_, client) in clients {
        let _ = client.join();
    }
    for worker in workers {
        worker
            .join()
            .map_err(|_| anyhow!("database worker stopped unexpectedly"))?;
    }
    Ok(())
}

#[cfg(unix)]
fn shutdown_on_signal(mut address: SocketAddr, stats: Arc<Stats>) -> Result<()> {
    use signal_hook::{
        consts::{SIGINT, SIGTERM},
        iterator::Signals,
    };
    let mut signals = Signals::new([SIGINT, SIGTERM])?;
    if address.ip().is_unspecified() {
        address.set_ip(if address.is_ipv4() {
            std::net::Ipv4Addr::LOCALHOST.into()
        } else {
            std::net::Ipv6Addr::LOCALHOST.into()
        });
    }
    thread::Builder::new()
        .name("yearwood-shutdown".into())
        .spawn(move || {
            if signals.forever().next().is_some() {
                stats.stopping.store(true, Ordering::Release);
                stats.updates.notify();
                // Wake accept even when the server has no connected clients.
                let _ = TcpStream::connect_timeout(&address, Duration::from_secs(1));
            }
        })?;
    Ok(())
}

fn guarded<T>(f: impl FnOnce() -> Result<T>) -> Result<T> {
    catch_unwind(AssertUnwindSafe(f))
        .unwrap_or_else(|panic| Err(anyhow!("database worker panicked: {}", text(&*panic))))
}

fn readers(
    db: Database,
    stats: Arc<Stats>,
    workers: &mut Vec<thread::JoinHandle<()>>,
) -> Result<SyncSender<Job>> {
    let (jobs, queue) = mpsc::sync_channel::<Job>(QUEUE);
    let queue = Arc::new(Mutex::new(queue));
    for n in 0..4 {
        let (mut db, queue, stats) = (db.clone(), queue.clone(), stats.clone());
        workers.push(
            thread::Builder::new()
                .name(format!("yearwood-read-{n}"))
                .spawn(move || {
                    loop {
                        // Release the queue lock before taking a snapshot or executing a query.
                        let next = queue.lock().unwrap().recv();
                        let Ok(job) = next else { break };
                        let begin = Instant::now();
                        let result = guarded(|| job.read(&mut db));
                        job.reply(result, &stats);
                        stats
                            .busy_us
                            .fetch_add(begin.elapsed().as_micros() as usize, Ordering::Relaxed);
                    }
                })?,
        );
    }
    Ok(jobs)
}

fn start_worker(
    mut db: Database,
    mut dispatch: impl FnMut(&mut Database, &Job) -> Result<Value> + Send + 'static,
    local: bool,
    stats: Arc<Stats>,
    workers: &mut Vec<thread::JoinHandle<()>>,
) -> Result<SyncSender<Job>> {
    let (jobs, queue) = mpsc::sync_channel::<Job>(QUEUE);
    workers.push(thread::Builder::new()
        .name("yearwood-database".into())
        .spawn(move || {
            let started = Instant::now();
            let mut groups = Groups::default();
            let mut pending = None;
            while let Some(job) = pending.take().or_else(|| queue.recv().ok()) {
                let begin = Instant::now();
                if local && job.request["op"] == "write_once" {
                    pending = write_ready(&mut db, job, &queue, &stats, &mut groups);
                } else {
                    let result = guarded(|| {
                        if job.request["op"] == "metrics" {
                            job.authorize(&db)?;
                            return Ok(json!({
                                "uptime_seconds":started.elapsed().as_secs(),
                                "requests_total":stats.requests.load(Ordering::Relaxed),
                                "errors_total":stats.errors.load(Ordering::Relaxed),
                                "worker_microseconds_total":stats.busy_us.load(Ordering::Relaxed),
                                "write_groups_total":groups.write_groups,
                                "grouped_requests_total":groups.grouped_requests,
                                "local_version":db.cursor()?.0
                            }));
                        }
                        dispatch(&mut db, &job)
                    });
                    if result.is_ok()
                        && matches!(
                            job.request["op"].as_str(),
                            Some(
                                "write"
                                    | "write_once"
                                    | "fork"
                                    | "replay"
                                    | "start_replay"
                                    | "resume_replay"
                            )
                        )
                    {
                        stats.updates.notify();
                    }
                    job.reply(result, &stats);
                }
                stats
                    .busy_us
                    .fetch_add(begin.elapsed().as_micros() as usize, Ordering::Relaxed);
            }
        })?);
    Ok(jobs)
}

// Drain only ready requests. Never wait for more work or cross a barrier,
// a same-branch dependency, or a coordinator operation.
fn write_ready(
    db: &mut Database,
    first: Job,
    queue: &mpsc::Receiver<Job>,
    stats: &Stats,
    groups: &mut Groups,
) -> Option<Job> {
    let mut pending = Some(first);
    let mut jobs = Vec::new();
    let mut writes = Vec::new();
    let mut branches = std::collections::HashSet::new();
    for _ in 0..QUEUE {
        let Some(mut job) = pending.take().or_else(|| queue.try_recv().ok()) else {
            break;
        };
        if job.request["op"] != "write_once" || !branches.insert(job.request["branch"].as_i64()) {
            pending = Some(job);
            break;
        }
        let request = guarded(|| {
            job.authorize(db)?;
            job.request
                .as_object_mut()
                .context("missing request")?
                .remove("op");
            Ok(serde_json::from_value::<WriteRequest>(job.request.take())?)
        });
        match request {
            Ok(request) => {
                writes.push(request);
                jobs.push(job);
            }
            Err(e) => job.reply(Err(e), stats),
        }
    }
    if !writes.is_empty() {
        groups.write_groups += 1;
        groups.grouped_requests += writes.len() as u64;
        match guarded(|| db.write_group(&writes)) {
            Ok(replies) => {
                if replies.iter().any(Result::is_ok) {
                    stats.updates.notify();
                }
                for (job, result) in jobs.into_iter().zip(replies) {
                    job.reply(result.map(|cursor| json!(cursor)), stats);
                }
            }
            Err(e) => {
                for job in jobs {
                    job.reply(Err(anyhow!("{e:#}")), stats);
                }
            }
        }
    }
    pending
}

fn connection(
    stream: TcpStream,
    jobs: &SyncSender<Job>,
    reads: Option<&SyncSender<Job>>,
    stats: &Stats,
    config: Option<Arc<rustls::ServerConfig>>,
    policy: Option<access::Policy>,
) -> Result<()> {
    stream.set_read_timeout(Some(IDLE))?;
    stream.set_write_timeout(Some(IDLE))?;
    let (wire, grant) = tls::accept(stream, config, policy)?;
    let mut reader = BufReader::new(wire);
    let mut line = Vec::new();
    loop {
        line.clear();
        let limit = u64::try_from(MAX_MESSAGE + 1).unwrap_or(u64::MAX);
        if (&mut reader).take(limit).read_until(b'\n', &mut line)? == 0 {
            return Ok(());
        }
        if stats.stopping.load(Ordering::Acquire) {
            return Ok(());
        }
        let reply = if line.len() > MAX_MESSAGE && line.last() != Some(&b'\n') {
            reader.skip_until(b'\n')?;
            error(format!("message exceeds {MAX_MESSAGE} bytes"))
        } else if line.trim_ascii().is_empty() {
            continue;
        } else {
            answer(&line, jobs, reads, &stats.updates, grant.clone())
        };
        send(reader.get_mut(), &reply)?;
    }
}

fn answer(
    line: &[u8],
    jobs: &SyncSender<Job>,
    reads: Option<&SyncSender<Job>>,
    updates: &Updates,
    grant: Option<Arc<access::Grant>>,
) -> Value {
    let Ok(line) = std::str::from_utf8(line.trim_ascii()) else {
        return error("message is not UTF-8");
    };
    let request = match serde_json::from_str::<Value>(line) {
        Ok(request) => request,
        Err(e) => return error(format!("invalid JSON: {e}")),
    };
    let op = request.get("op").and_then(Value::as_str);
    let jobs = match (reads, op) {
        (
            Some(reader),
            Some(
                "impact" | "diff" | "schema" | "get" | "range" | "select" | "confirmed" | "cursor"
                | "changes" | "head" | "at" | "view" | "receipt",
            ),
        ) => reader,
        _ => jobs,
    };
    let before = if op == Some("changes") {
        updates.generation.lock().ok().map(|g| *g)
    } else {
        None
    };
    let reply = dispatch_job(&request, jobs, grant.clone());
    if let Some(generation) = before
        && reply.get("ok").is_some_and(Value::is_null)
        && updates.wait(generation)
    {
        return dispatch_job(&request, jobs, grant);
    }
    reply
}

fn dispatch_job(
    request: &Value,
    jobs: &SyncSender<Job>,
    grant: Option<Arc<access::Grant>>,
) -> Value {
    let (reply, answered) = mpsc::sync_channel(1);
    match jobs.try_send(Job {
        request: request.clone(),
        grant,
        answer: reply,
    }) {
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

fn send(stream: &mut impl Write, reply: &Value) -> io::Result<()> {
    let mut bytes = serde_json::to_vec(reply)?;
    bytes.push(b'\n');
    stream.write_all(&bytes)?;
    stream.flush()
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

/// Run the normal read service while a second connection follows a source.
/// Each reconnect resumes from the local committed digest.
pub fn follow(path: &Path, address: &str, source: SocketAddr) -> Result<()> {
    ensure!(source.ip().is_loopback(), "source must be on loopback");
    let local = open(path)?;
    local.replica_cursor()?;
    // Only start pulling after the listener binds and the database opens.
    serve_with(
        local.clone(),
        address,
        false,
        |db, job| job.read(db),
        move |stopping| {
            let worker = thread::Builder::new()
                .name("yearwood-follower".into())
                .spawn(move || {
                    while !stopping.load(Ordering::Acquire) {
                        let result = catch_unwind(AssertUnwindSafe(|| {
                            follow_connection(local.clone(), source, &stopping)
                        }));
                        if stopping.load(Ordering::Acquire) {
                            break;
                        }
                        match result {
                            Ok(Err(e)) => eprintln!("replication paused: {e:#}"),
                            Err(_) => eprintln!("replication worker panicked"),
                            Ok(Ok(())) => {}
                        }
                        thread::sleep(Duration::from_secs(1));
                    }
                })?;
            Ok(Some(worker))
        },
    )
}

pub fn changes(
    db: &Database,
    after: Cursor,
    offset: Option<usize>,
    replica: bool,
) -> Result<Value> {
    let page = db.commit_page(after, offset.unwrap_or_default(), replica)?;
    if offset.is_some() {
        Ok(serde_json::to_value(page)?)
    } else {
        Ok(serde_json::to_value(
            page.map(|p| p.complete(after)).transpose()?,
        )?)
    }
}

struct Peer(BufReader<Box<dyn tls::Wire>>);

impl Peer {
    fn connect(address: SocketAddr, timeout: Duration) -> Result<Self> {
        let stream = TcpStream::connect_timeout(&address, timeout.min(Duration::from_secs(3)))?;
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))?;
        Ok(Self(BufReader::new(tls::connect(stream)?)))
    }

    fn changes(&mut self, after: Cursor) -> Result<Option<Commit>> {
        const LIMIT: u64 = 8 * 1024 * 1024;
        let result = Commit::fetch(after, |offset| {
            self.call(
                &json!({"op":"changes","after":after,"offset":offset}),
                LIMIT,
            )
        });
        // Older local writers reject the extra field. Older cluster gateways
        // ignore it and return a whole commit without a page boundary.
        if let Err(e) = &result
            && (e.to_string().contains("unknown field `offset`")
                || e.to_string().contains("missing field `tip`"))
        {
            return self.call(&json!({"op":"changes","after":after}), LIMIT);
        }
        result
    }

    fn call<T: serde::de::DeserializeOwned>(&mut self, request: &Value, limit: u64) -> Result<T> {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "lowercase")]
        enum Reply<T> {
            Ok(T),
            Error(String),
        }
        send(self.0.get_mut(), request)?;
        let mut bytes = Vec::new();
        (&mut self.0).take(limit).read_until(b'\n', &mut bytes)?;
        ensure!(
            bytes.last() == Some(&b'\n'),
            "peer closed or reply too large"
        );
        match serde_json::from_slice(&bytes)? {
            Reply::Ok(value) => Ok(value),
            Reply::Error(message) => anyhow::bail!("{message}"),
        }
    }
}

/// Capture a fixed writer prefix while the service continues accepting edits.
pub fn snapshot(address: SocketAddr, dest: &Path, target: Option<Cursor>) -> Result<()> {
    ensure!(address.ip().is_loopback(), "expected loopback writer");
    let mut peer = Peer::connect(address, IDLE)?;
    let current: Cursor = peer.call(&json!({"op":"cursor"}), 4096)?;
    let target = target.unwrap_or(current);
    ensure!(target.0 <= current.0, "writer behind requested cursor");
    Database::snapshot_to(dest, target, |after| peer.changes(after))?;
    println!("{}", json!(target));
    Ok(())
}

fn follow_connection(
    mut replica: Database,
    source: SocketAddr,
    stopping: &AtomicBool,
) -> Result<()> {
    let mut peer = Peer::connect(source, IDLE)?;
    loop {
        if stopping.load(Ordering::Acquire) {
            return Ok(());
        }
        let after = replica.replica_cursor()?;
        let sent = Instant::now();
        match peer.changes(after)? {
            // Older writers return immediately when there are no changes.
            None => thread::sleep(POLL.saturating_sub(sent.elapsed())),
            Some(commit) => replica.apply_commit(commit)?,
        }
    }
}

/// Coordinate from the client. The writer must stay free to serve the
/// very changes that the readers need to confirm.
pub fn commit([writer, a, b]: [SocketAddr; 3], request: WriteRequest) -> Result<Value> {
    ensure!(
        [writer, a, b]
            .iter()
            .all(|p| p.ip().is_loopback() && p.port() != 0),
        "expected loopback addresses with nonzero ports"
    );
    ensure!(
        writer != a && writer != b && a != b,
        "expected three distinct addresses"
    );
    let mut body = serde_json::to_value(request)?;
    body["op"] = json!("write_once");
    ensure!(
        serde_json::to_vec(&body)?.len() <= MAX_MESSAGE,
        "request exceeds service limit"
    );
    let mut source = Peer::connect(writer, ANSWER).context("connect to writer")?;
    let cursor: Cursor = source
        .call(&body, 4096)
        .context("no writer receipt, retry the same request if the outcome is uncertain")?;
    ensure!(cursor.0 > 0, "invalid writer receipt");
    let check = json!({"op":"confirmed","cursor":cursor});
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut status = [String::new(), String::new()];
    let mut peers = [None, None];
    let mut delay = Duration::from_millis(2);
    loop {
        for (i, reader) in [a, b].into_iter().enumerate() {
            let reply = (|| -> Result<bool> {
                let mut peer = match peers[i].take() {
                    Some(peer) => peer,
                    None => Peer::connect(reader, Duration::from_millis(150))?,
                };
                let confirmed = peer.call(&check, 4096)?;
                peers[i] = Some(peer);
                Ok(confirmed)
            })();
            status[i] = match reply {
                Ok(true) => return Ok(json!({"cursor":cursor, "confirmed_by":reader})),
                Ok(false) => "behind".into(),
                Err(error) => error.to_string(),
            };
        }
        ensure!(
            Instant::now() < deadline,
            "writer committed version {}, no replica confirmed it ({a} {}, {b} {}). Retry the same request",
            cursor.0,
            status[0],
            status[1]
        );
        thread::sleep(delay);
        delay = (delay * 2).min(Duration::from_millis(50));
    }
}

/// A retry is safe only within the same cluster history. Check the binding
/// on the same authenticated connection that will carry the request.
pub fn cluster_call(scope: &str, addresses: &str, request: Value) -> Result<()> {
    ensure!(
        std::env::var_os("YEARWOOD_TLS_DIR").is_some(),
        "cluster client requires YEARWOOD_TLS_DIR"
    );
    ensure!(
        serde_json::to_vec(&request)?.len() <= MAX_MESSAGE,
        "request exceeds service limit"
    );
    let endpoints = addresses
        .split(',')
        .map(str::parse::<SocketAddr>)
        .collect::<Result<Vec<_>, _>>()?;
    ensure!(
        (1..=8).contains(&endpoints.len()) && endpoints.iter().all(|a| a.port() != 0),
        "expected one to eight endpoints"
    );
    let mut failures = Vec::new();
    for address in endpoints {
        let attempt = || -> Result<Value> {
            let mut peer = Peer::connect(address, ANSWER)?;
            let bound: String = peer.call(&json!({"op":"identity"}), 4096)?;
            ensure!(
                bound == scope,
                "expected cluster scope {scope}, got {bound}"
            );
            peer.call(&request, 8 * 1024 * 1024)
        };
        match attempt() {
            Ok(reply) => {
                println!("{reply}");
                return Ok(());
            }
            Err(e) => failures.push(format!("{address} {e:#}")),
        }
    }
    anyhow::bail!(
        "no confirmed response, retry mutations unchanged ({})",
        failures.join(", ")
    )
}
