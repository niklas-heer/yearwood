#![cfg(feature = "disk")]

use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Write},
    net::TcpStream,
    path::Path,
    process::{Child, Command, Stdio},
    thread,
};
use tempfile::tempdir;

fn yearwood(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_yearwood"));
    command.args(args);
    command
}

fn init(db: &Path) -> Result<()> {
    let out = yearwood(&["init", path(db)?]).output()?;
    ensure!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(())
}

fn path(p: &Path) -> Result<&str> {
    p.to_str().context("temporary path is not UTF-8")
}

/// A running `yearwood serve`, killed with SIGKILL when dropped.
struct Server {
    child: Child,
    address: String,
}

impl Server {
    fn start(db: &Path) -> Result<Self> {
        Self::launch(&["serve", path(db)?, "127.0.0.1:0"])
    }
    fn launch(args: &[&str]) -> Result<Self> {
        let mut child = yearwood(args).stdout(Stdio::piped()).spawn()?;
        let mut address = String::new();
        let stdout = child.stdout.take().context("no stdout")?;
        BufReader::new(stdout).read_line(&mut address)?;
        let address = address.trim().to_owned();
        let server = Self { child, address };
        ensure!(!server.address.is_empty(), "serve printed no address");
        Ok(server)
    }

    fn client(&self) -> Result<Client> {
        let stream = TcpStream::connect(&self.address)?;
        stream.set_read_timeout(Some(std::time::Duration::from_secs(5)))?;
        Ok(Client {
            reader: BufReader::new(stream.try_clone()?),
            writer: stream,
        })
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Client {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
}

impl Client {
    fn send(&mut self, bytes: &[u8]) -> Result<Value> {
        self.writer.write_all(bytes)?;
        self.writer.write_all(b"\n")?;
        let mut line = String::new();
        ensure!(self.reader.read_line(&mut line)? > 0, "connection closed");
        Ok(serde_json::from_str(&line)?)
    }

    fn call(&mut self, request: Value) -> Result<Value> {
        self.send(request.to_string().as_bytes())
    }
}

fn is_error(reply: &Value) -> bool {
    reply.get("error").is_some_and(Value::is_string) && reply.get("ok").is_none()
}

#[test]
fn answers_each_line_in_order_and_survives_bad_requests() -> Result<()> {
    let dir = tempdir()?;
    let db = dir.path().join("app.db");
    init(&db)?;
    let server = Server::start(&db)?;
    let mut client = server.client()?;

    assert_eq!(
        client.call(json!({"op": "head", "branch": 0}))?,
        json!({"ok": 0})
    );
    assert!(is_error(&client.send(b"{not json")?));
    assert!(is_error(&client.send(b"{\"op\":\"\xff\"}")?));
    assert!(is_error(&client.call(json!({"op": "no-such-op"}))?));
    assert!(is_error(&client.send(&vec![b'x'; 100_000])?));
    // Blank lines get no reply, so the next answer belongs to the fork.
    client.writer.write_all(b"\n  \n")?;
    assert_eq!(
        client.call(json!({"op": "fork", "from": 0}))?,
        json!({"ok": 1})
    );
    assert_eq!(
        client.call(json!({"op": "head", "branch": 0}))?,
        json!({"ok": 0})
    );
    Ok(())
}

#[test]
fn concurrent_clients_share_one_database() -> Result<()> {
    let dir = tempdir()?;
    let db = dir.path().join("app.db");
    init(&db)?;
    let server = Server::start(&db)?;
    let clients: Vec<_> = (0..8).map(|_| server.client()).collect::<Result<_>>()?;
    let mut forks = thread::scope(|scope| {
        let handles: Vec<_> = clients
            .into_iter()
            .map(|mut client| scope.spawn(move || client.call(json!({"op": "fork", "from": 0}))))
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("client thread panicked"))
            .collect::<Result<Vec<_>>>()
    })?;
    forks.sort_by_key(|reply| reply["ok"].as_u64());
    let expected: Vec<_> = (1..=8).map(|id| json!({"ok": id})).collect();
    assert_eq!(forks, expected);
    Ok(())
}

#[test]
fn acknowledged_writes_survive_a_killed_server() -> Result<()> {
    let dir = tempdir()?;
    let db = dir.path().join("app.db");
    init(&db)?;
    {
        let server = Server::start(&db)?;
        let mut client = server.client()?;
        for id in 1..=3 {
            assert_eq!(
                client.call(json!({"op": "fork", "from": 0}))?,
                json!({"ok": id})
            );
        }
    } // SIGKILL, with no chance to flush or clean up.
    let server = Server::start(&db)?;
    let mut client = server.client()?;
    assert_eq!(
        client.call(json!({"op": "fork", "from": 0}))?,
        json!({"ok": 4})
    );
    Ok(())
}

#[test]
fn refuses_remote_addresses_and_unopenable_databases() -> Result<()> {
    let dir = tempdir()?;
    let db = dir.path().join("app.db");
    init(&db)?;
    let missing = dir.path().join("missing").join("app.db");
    for (file, address) in [(&db, "0.0.0.0:0"), (&missing, "127.0.0.1:0")] {
        let out = yearwood(&["serve", path(file)?, address]).output()?;
        assert!(!out.status.success(), "serve {address} started");
        assert!(out.stdout.is_empty(), "serve {address} printed an address");
    }
    Ok(())
}

#[test]
fn cli_and_service_share_booking_receipts_after_restart() -> Result<()> {
    let dir = tempdir()?;
    let db = dir.path().join("shop");
    init(&db)?;
    let server = Server::start(&db)?;
    let mut c = server.client()?;
    let sale = json!({"op":"book","show":5,"buyer":7,"quantity":1,"id":42});
    let reply = c.call(json!({"op":"write","branch":0,"commands":[
        {"op":"show","id":5,"title":"Test","capacity":4},
        {"op":"buyer","id":7,"name":"Sam"},sale]}))?;
    assert_eq!(reply["ok"][2]["outcome"]["decision"], "Sold");
    drop(server);
    let request = json!({"op":"write","branch":0,"commands":[sale]});
    let out = yearwood(&["run", path(&db)?, &request.to_string()]).output()?;
    ensure!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stdout)?[0],
        reply["ok"][2]
    );
    let server = Server::start(&db)?;
    assert_eq!(
        server.client()?.call(json!({"op":"head","branch":0}))?,
        json!({"ok":3})
    );
    Ok(())
}

#[test]
fn follower_catches_up_after_a_disconnect_and_rejects_writes() -> Result<()> {
    use std::time::{Duration, Instant};
    use yearwood::relational::Database;
    let dir = tempdir()?;
    let db = dir.path().join("writer");
    let reader = dir.path().join("reader");
    init(&db)?;
    Database::create_replica(&reader)?;
    let writer = Server::start(&db)?;
    let mut client = writer.client()?;
    let source = writer.address.clone();
    let replica = Server::launch(&["follow", path(&reader)?, "127.0.0.1:0", &source])?;
    let mut reads = replica.client()?;
    let await_head = |reads: &mut Client, tip: i64| -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let got = reads.call(json!({"op":"head","branch":0}))?;
            if got == json!({"ok":tip}) {
                return Ok(());
            }
            ensure!(Instant::now() < deadline, "last head {got}, expected {tip}");
            thread::sleep(Duration::from_millis(25));
        }
    };
    let request = json!({"op":"write","branch":0,"commands":[
        {"op":"show","id":9,"title":"Night","capacity":5},
        {"op":"buyer","id":10,"name":"Ada"},
        {"op":"book","show":9,"buyer":10,"id":u64::MAX,"quantity":1}]});
    let sale = client.call(request)?;
    assert_eq!(sale["ok"][2]["version"], 3);
    await_head(&mut reads, 3)?;
    assert!(is_error(&reads.call(json!({"op":"fork","from":0}))?));
    drop(client);
    drop(writer);
    assert_eq!(
        reads.call(json!({"op":"receipt","version":3,"id":u64::MAX}))?["ok"],
        sale["ok"][2]
    );
    let writer = Server::launch(&["serve", path(&db)?, &source])?;
    let reply = writer
        .client()?
        .call(json!({"op":"write","branch":0,"commands":[
        {"op":"book","show":9,"buyer":10,"id":1,"quantity":2}]}))?;
    assert_eq!(reply["ok"][0]["outcome"]["decision"], "Limit");
    await_head(&mut reads, 4)?;
    assert_eq!(
        reads.call(json!({"op":"at","version":4}))?["ok"],
        reply["ok"][0]
    );
    assert!(Database::open(&db).is_err());
    drop(replica);
    Database::open(&reader)?.verify()
}

fn commit(writer: &Server, a: &str, b: &str, request: &Value) -> Command {
    yearwood(&["commit", &writer.address, a, b, &request.to_string()])
}

#[test]
fn competing_batches_cannot_both_replace_the_same_head() -> Result<()> {
    use yearwood::relational::Database;
    let dir = tempdir()?;
    let db = dir.path().join("writer");
    init(&db)?;
    let writer = Server::start(&db)?;
    let follow = |name: &str| -> Result<Server> {
        let file = dir.path().join(name);
        Database::create_replica(&file)?;
        Server::launch(&["follow", path(&file)?, "127.0.0.1:0", &writer.address])
    };
    let a = follow("a")?;
    let b = follow("b")?;
    let edit = |id| json!({"branch":0,"id":id,"expected":0,"commands":[{"op":"buyer","id":id,"name":"Lee"}]});
    for addr in ["192.0.2.1:7400", &writer.address, &a.address] {
        assert!(
            !commit(&writer, &a.address, addr, &edit(3))
                .output()?
                .status
                .success()
        );
    }
    let start = |id| {
        commit(&writer, &a.address, &b.address, &edit(id))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
    };
    let pending = [start(1)?, start(2)?];
    let mut winners = 0;
    for (i, p) in pending.into_iter().enumerate() {
        let out = p.wait_with_output()?;
        if out.status.success() {
            winners += 1;
            let response: Value = serde_json::from_slice(&out.stdout)?;
            assert_eq!(response["cursor"][0], 2);
            let reader = if response["confirmed_by"] == a.address {
                &a
            } else {
                assert_eq!(response["confirmed_by"], b.address);
                &b
            };
            let row = reader.client()?.call(json!({"op":"at","version":1}))?;
            assert_eq!(row["ok"]["command"]["id"], i + 1);
        } else {
            assert!(String::from_utf8_lossy(&out.stderr).contains("expected head 0, found 2"));
        }
    }
    assert_eq!(winners, 1);
    drop(writer);
    assert_eq!(Database::open(&db)?.head(0)?, 2);
    Ok(())
}

#[test]
fn unconfirmed_write_survives_restart_and_a_later_commit() -> Result<()> {
    use std::net::TcpListener;
    use yearwood::relational::Database;
    let dir = tempdir()?;
    let db = dir.path().join("writer");
    let file = dir.path().join("replica");
    init(&db)?;
    let writer = Server::start(&db)?;
    let unavailable = TcpListener::bind("127.0.0.1:0")?;
    let address = unavailable.local_addr()?.to_string();
    Database::create_replica(&file)?;
    // This replica stays at genesis until we start following the writer.
    let paused = Server::start(&file)?;
    let request = json!({"branch":0,"expected":0,"id":u64::MAX,"commands":[
        {"op":"create_table","table":"tasks","schema":{"columns":{"done":"boolean"},"indexes":["done"]}},
        {"op":"put","table":"tasks","key":"a","values":{"done":false}}]});
    let out = commit(&writer, &address, &paused.address, &request).output()?;
    assert!(!out.status.success());
    assert!(out.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&out.stderr)
            .contains("writer committed version 3, no replica confirmed")
    );
    drop(paused);
    drop(writer);
    let writer = Server::start(&db)?;
    let mut client = writer.client()?;
    assert_eq!(client.call(json!({"op":"head","branch":0}))?["ok"], 3);
    let edit =
        json!({"op":"write","branch":0,"commands":[{"op":"delete","table":"tasks","key":"a"}]});
    assert_eq!(client.call(edit)?["ok"][0]["version"], 4);
    let reader = Server::launch(&["follow", path(&file)?, "127.0.0.1:0", &writer.address])?;
    let out = commit(&writer, &address, &reader.address, &request).output()?;
    ensure!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let response: Value = serde_json::from_slice(&out.stdout)?;
    assert_eq!(response["cursor"][0], 3);
    assert_eq!(response["confirmed_by"], reader.address);
    let rows = reader.client()?.call(
        json!({"op":"select","table":"tasks","version":3,"filter":{"column":"done","value":false}}),
    )?;
    assert_eq!(rows["ok"]["rows"][0]["command"]["key"], "a");
    let mut conflict = request;
    conflict["commands"][1]["values"]["done"] = json!(true);
    let out = commit(&writer, &address, &reader.address, &conflict).output()?;
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("write ID conflict"));
    assert_eq!(client.call(json!({"op":"head","branch":0}))?["ok"], 4);
    drop(reader);
    let copy = Database::open(&file)?;
    assert!(copy.confirmed(serde_json::from_value(response["cursor"].clone())?)?);
    copy.verify()
}

#[test]
fn live_snapshot_stops_at_one_committed_prefix_and_rejects_divergence() -> Result<()> {
    use yearwood::relational::Database;
    let dir = tempdir()?;
    let db = dir.path().join("live");
    init(&db)?;
    let server = Server::start(&db)?;
    let mut client = server.client()?;
    let fork = json!({"op":"fork","from":0});
    client.call(fork.clone())?;
    let pin = client.call(json!({"op":"cursor"}))?["ok"].clone();
    client.call(fork.clone())?;
    let archive = dir.path().join("prefix");
    let capture = |cursor: &Value| {
        yearwood(&[
            "snapshot",
            &server.address,
            archive.to_str().unwrap(),
            &cursor.to_string(),
        ])
        .output()
    };
    let mut wrong = pin.clone();
    wrong[1][0] = json!(wrong[1][0].as_u64().unwrap() ^ 1);
    assert!(!capture(&wrong)?.status.success() && !archive.exists());
    assert!(capture(&pin)?.status.success());
    assert!(!capture(&pin)?.status.success());
    let copy = dir.path().join("restored");
    Database::restore(&archive, &copy)?;
    let restored = Database::open(&copy)?;
    assert_eq!(json!(restored.cursor()?), pin);
    assert_eq!(restored.head(1)?, 1);
    assert!(restored.head(2).is_err());
    let current = dir.path().join("current");
    assert!(
        yearwood(&["snapshot", &server.address, path(&current)?])
            .output()?
            .status
            .success()
    );
    drop(server);
    let offline = dir.path().join("offline");
    Database::open(&db)?.export(&offline)?;
    assert_eq!(std::fs::read(current)?, std::fs::read(offline)?);
    Ok(())
}

#[test]
fn large_stdin_transaction_reaches_snapshot_and_follower_as_one_commit() -> Result<()> {
    use std::time::{Duration, Instant};
    use yearwood::relational::{Commit, Database};
    let dir = tempdir()?;
    let source = dir.path().join("source");
    let replica = dir.path().join("replica");
    init(&source)?;
    Database::create_replica(&replica)?;
    let mut commands =
        vec![json!({"op":"create_table","table":"notes","schema":{"columns":{"text":"text"}}})];
    for key in 0..300 {
        commands.push(json!({"op":"put","table":"notes","key":key.to_string(),"values":{"text":"x".repeat(30000)}}));
    }
    let mut child = yearwood(&["run", path(&source)?, "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()?;
    serde_json::to_writer(
        child.stdin.take().unwrap(),
        &json!({"op":"write_once","id":7,"expected":0,"branch":0,"commands":commands}),
    )?;
    assert!(child.wait()?.success());
    let writer = Database::open(&source)?;
    let tip = writer.cursor()?;
    let base = Database::genesis_cursor();
    assert_eq!(tip.0, 302);
    assert_eq!(writer.next_commit(base)?.unwrap().cursor()?, tip);
    let interrupted = Commit::fetch(base, |offset| {
        if offset == 0 {
            writer.commit_page(base, 0, false)
        } else {
            Ok(None)
        }
    });
    assert!(interrupted.is_err());
    let repeated = Commit::fetch(base, |_| writer.commit_page(base, 0, false));
    assert!(repeated.is_err());
    let offline = dir.path().join("offline");
    writer.export(&offline)?;
    drop(writer);
    let server = Server::start(&source)?;
    let live = dir.path().join("live");
    assert!(
        yearwood(&["snapshot", &server.address, path(&live)?])
            .output()?
            .status
            .success()
    );
    assert!(std::fs::read(live)? == std::fs::read(offline)?);
    let follower = Server::launch(&["follow", path(&replica)?, "127.0.0.1:0", &server.address])?;
    let mut client = follower.client()?;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let reply = client.call(json!({"op":"cursor"}))?;
        if reply["ok"] == json!(tip) {
            break;
        }
        assert_eq!(reply["ok"], json!(base));
        ensure!(Instant::now() < deadline, "large commit stalled");
        thread::sleep(Duration::from_millis(25));
    }
    drop(follower);
    Database::open(&replica)?.verify()
}
