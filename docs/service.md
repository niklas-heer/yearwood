# Local service

`yearwood serve DB ADDRESS` lets several local programs share one database over TCP. Each request is one line of JSON, and each reply is one line of JSON. The service refuses to listen on anything but a loopback address, such as `127.0.0.1` or `::1`.

```sh
yearwood init app.db
yearwood serve app.db 127.0.0.1:0
```

The service opens the database, then prints the address it bound on stdout, for example `127.0.0.1:41234`. Port `0` asks the operating system for a free port. If the database does not open, the command exits with an error and prints nothing on stdout.

## Authenticate connections

Set `YEARWOOD_TLS_DIR` on each server, follower and `commit` client to enable mutual TLS. Give each process a private directory containing these PEM files.

- `ca.crt` contains the trusted certificate authorities.
- `identity.crt` contains the certificate chain for this process. A server needs the listening IP address in its subject alternative names. A follower acts as both client and server.
- `identity.key` contains the matching private key. Restrict its permissions to the service account.

Missing or invalid credentials stop startup when this variable is set. Use a dedicated authority. Set a [certificate policy](#restrict-a-client-certificate) to restrict clients. Otherwise, each client has all permissions on the service. Restart after rotating certificates. Run `python3 -B tools/test_tls.py target/release/yearwood` with OpenSSL 3 to exercise certificate refusal and confirmed writes.

Without this variable, the service uses plaintext loopback for local experiments. Anyone on the machine who can reach the port can access it. The [cluster service](cluster.md#serve-a-shard-to-application-clients) requires mutual TLS. Its connection to etcd has separate credentials.

## Supervise a writer

The [systemd user unit](../examples/yearwood.service) restarts a failed process after two seconds. It expects the binary in `~/.local/bin` or the system path and credentials under `~/.config/yearwood/tls`. To try it on Linux, first supply those credentials. Then run the following from the checkout with a new database path.

```sh
mkdir -p ~/.local/share/yearwood ~/.config/systemd/user
yearwood init ~/.local/share/yearwood/app.db
cp examples/yearwood.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user start yearwood
systemctl --user status yearwood
```

Stop the unit with `systemctl --user stop yearwood` before running offline commands on the same file. A process restart cannot resolve a persistent disk failure.

Use [online snapshots](s3.md#back-up-a-running-writer) to export a consistent archive without releasing the writer lock. The `cursor` operation returns a version and digest covering every branch.

## Protocol

Send one JSON value per line. The service answers every non-blank line in the order it arrived on that connection. Blank lines get no reply.

```text
> {"op":"head","branch":0}
< {"ok":0}
> {"op":"fork","from":0}
< {"ok":1}
> {not json
< {"error":"invalid JSON: key must be a string at line 1 column 2"}
```

A reply is either `{"ok": value}` or `{"error": "message"}`. The connection stays open after an error, so a client can send its next request. The service accepts the same operations as the `yearwood` command's request handler.

## Limits

| Limit | Value | What happens |
| --- | --- | --- |
| Request size | 64 KiB per line | The service skips the rest of that line and replies with an error. |
| Open connections | 64 | Extra connections close. Plaintext clients also get an error line. |
| Waiting requests | 64 | Extra requests get `service busy, retry later`. |
| Idle connection | 60 seconds | The service closes a connection that sends nothing, or does not read its reply. |
| Answer wait | 30 seconds | The client gets a timeout error. The request may still finish later. |

The service checks that each line is UTF-8 and valid JSON before it queues the request.

## How it works

Local writers and followers use four read workers and one worker for mutations and metrics. Each connection waits for its previous reply before sending another request to a worker. Concurrent reads see a committed snapshot and can finish while a write is waiting for storage. A read that starts after a write reply sees that commit or a later one on the same service. A cluster gateway serializes operations through its coordinator session.

The worker waits for the database to commit before it acknowledges a write. The tests kill the server after three acknowledged forks, restart it and check that the next fork gets ID 4.

If planning fails or panics, the transaction drops pending changes. A commit error blocks further use of that handle. Restart the service and retry with the same request ID. Stop the service before using file commands on its database.

## Known limits

- A request that hangs occupies one worker. A stalled writer blocks later writes. Clients then see timeouts and busy errors, and the process needs a restart.
- A timeout does not tell the client whether the request was applied. Use [write_once](coordination.md) to retry a batch safely.
- On Unix, SIGTERM and SIGINT stop admission and let workers finish queued jobs before closing the file. A blocked peer can delay shutdown. Set a stop timeout in the supervisor.
- The [recovery tests](recovery-tests.md) cover process termination and guest power cuts. Host storage remained powered.

## Trade write latency for crash recovery time

Set `YEARWOOD_QUICK_REPAIR=1` on `serve`, `follow` or `cluster-serve` to save allocator state and use two-phase commits. This costs extra writes and flushes. The default is off. The last durable commit determines how much work redb needs after a crash. Changing the setting on restart first affects the next commit. Use `Database::open_with` and `DatabaseOptions` to choose this behavior or change the 32 MiB page cache in an embedded application.

On Linux, run `python3 -B tools/restart.py target/release/yearwood`. The [test](../tools/restart.py) times startup through the first cursor read, then checks the final receipt and verifies every file. One warm run used four copies of the same synthetic database. Each finished at 35,655,680 bytes.

| Mode | Restart after SIGTERM | Restart after SIGKILL | Median write in the SIGKILL run |
| --- | --- | --- | --- |
| Default | 4.42 ms | 48.07 ms | 2.77 ms |
| Quick repair | 4.41 ms | 7.42 ms | 5.16 ms |

## Add a reader without sharing files

Start a writer on a trusted machine. In this example, `app.db` is a relational file created with `yearwood init`.

```sh
yearwood serve app.db 127.0.0.1:7400
```

In another terminal, create an empty replica and start a read service. Use a different filename and listening port for each additional reader.

```sh
yearwood replica reader.db
yearwood follow reader.db 127.0.0.1:7401 127.0.0.1:7400
```

The reader only opens its own file. It asks the writer for the next commit after its last version and SHA-256 digest. The writer checks that the digest matches its history. The reader checks the records and the next digest before committing them together. It serves the last committed version while catching up.

When a reader catches up, the writer holds its empty `changes` reply for up to 250 ms. A service write wakes the waiting connection, which checks the log again. The database worker remains free. The timer also lets readers detect closed connections.

After a disconnect it logs the failure and reconnects after one second. A different history stops progress. Compare branch heads before relying on a recent write. The listening address means the service is available, even if the source is offline.

Followers and snapshots fetch up to 4 MiB of stored records per page. Each request supplies the same previous cursor and a record offset. The receiver checks the boundary, record order and digest before publishing the complete transaction. It keeps one commit in memory. An interrupted transfer restarts at the last committed cursor. Older clients can still request one-message commits. Use [file sync](relational.md#serve-reads-from-another-file) to seed a large replica. Stop the follower before running file sync. A source must be a writer on a numeric loopback address. Only connect to a trusted local process. The digest cannot authenticate the writer.

## Restrict a client certificate

Set `YEARWOOD_ACL` to a private JSON file when starting a TLS listener. The service reads it at startup. Keys are lowercase SHA-256 fingerprints of the client leaf certificate in DER form. To calculate one, run `openssl x509 -in identity.crt -outform DER | sha256sum`. Replace the example key.

```json
{"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef":{"branches":[0],"read":["sales"],"write":["sales"],"monitor":true}}
```

With a policy, unlisted clients cannot connect. A restricted client can ask for service identity and the head of a listed branch. Reads require a version on that branch. The read list covers schema, get, select and range, including the joined table. Computed rows omit function arguments. Writes use `write_once` with only put and delete commands on listed tables. One forbidden command denies the whole request. A dedicated `{"replicate":true}` grant allows snapshots and replication of the **entire history** without write access. An explicit `{"admin":true}` grants full access, including replication, code installation and raw history. Without a policy every authenticated client retains that access. Restart listeners to change grants.

A monitor can send `{"op":"metrics"}`. The response includes uptime, local commit version, completed request count, errors and total worker microseconds. Counters start at process launch and cover jobs that reached the worker. They exclude connection failures and malformed input. On a follower compare the local version with the writer's to measure lag. Worker time adds the time spent on concurrent requests and can exceed elapsed time. A cluster service reports its local cache and automatically fetches missing versions before checking branch permissions.

Run `python3 -B tools/test_tls.py target/release/yearwood` to check authentication, access rules, counters and replication.

For a Prometheus node exporter textfile collector, schedule `python3 tools/metrics.py 127.0.0.1 7400 /path/to/collector/yearwood.prom` under the collector account. Use the same TLS environment as the client. The script replaces the file atomically and reports `yearwood_up 0` on connection failure. Alert on a missing file or stale `yearwood_scrape_timestamp_seconds` too.

## Share disk flushes across writers

The local service collects consecutive `write_once` requests already waiting in its queue. Each group can contain up to 64 distinct branches. A different mutation, a metrics request or a repeated branch ends the group. The service never waits for more clients to join. Cluster writes continue to use their coordinator.

Each request retains its own version, digest and retry receipt. Branches see their own parents. A rejected request creates no records. Successful requests share one durable file commit before any success reply. After an uncertain reply, retry using the original request. A group of retries alone requires no disk flush.

Embedded writers can call `Database::write_group`. The outer result reports storage failures. Inner results follow request order. The service exposes `write_groups_total` and `grouped_requests_total` to measure group size. Counts include retries and planning failures.

## Measure reads during writes

Run `python3 -B tools/mixed.py target/release/yearwood`. Four clients read the original version of a row while one client repeatedly overwrites it for five seconds. The test checks every answer and verifies the file after stopping the server.

On one Linux host, three paired runs compared the single worker at `fe47b4a` with the four read workers. Throughput includes client time. The writer also competes for CPU. It completed fewer writes in all three pairs.

| Run | Reads/s before and after | Read p99 in ms before and after | Writes/s before and after |
| --- | --- | --- | --- |
| 1 | 3,122 → 40,133 | 2.720 → 0.253 | 767 → 394 |
| 2 | 880 → 43,694 | 8.239 → 0.217 | 213 → 197 |
| 3 | 844 → 37,826 | 12.383 → 0.483 | 201 → 193 |
