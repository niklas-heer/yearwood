# Local service

`yearwood serve DB ADDRESS` lets several local programs share one database over TCP. Each request is one line of JSON, and each reply is one line of JSON. The service refuses to listen on anything but a loopback address, such as `127.0.0.1` or `::1`.

```sh
yearwood init app.db
yearwood serve app.db 127.0.0.1:0
```

The service opens the database, then prints the address it bound on stdout, for example `127.0.0.1:41234`. Port `0` asks the operating system for a free port. If the database does not open, the command exits with an error and prints nothing on stdout.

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
| Open connections | 64 | Extra connections get an error line and are closed. |
| Waiting requests | 64 | Extra requests get `service busy, retry later`. |
| Idle connection | 60 seconds | The service closes a connection that sends nothing, or does not read its reply. |
| Answer wait | 30 seconds | The client gets a timeout error. The request may still finish later. |

The service checks that each line is UTF-8 and valid JSON before it queues the request.

## How it works

One worker thread owns the database and runs requests one at a time. Each connection has its own thread, which sends requests to the worker through a bounded queue and waits for the answer.

The worker waits for the database to commit before it acknowledges a write. The tests kill the server after three acknowledged forks, restart it and check that the next fork gets ID 4.

If a request fails or panics, the worker drops its database handle and replies with an error. The next request opens the database again from disk, so no half-applied state in memory survives a failed request. If that reopen fails, the request gets an error and the worker tries again on the next one.

## Known limits

- A request that hangs blocks the worker. Clients then see timeouts and busy errors, and the process needs a restart.
- A timeout does not tell the client whether the request was applied. Use [write_once](coordination.md) to retry a batch safely.
- There is no authentication or encryption. Every local user who can reach the port can read and change the database.
- The process runs until it is stopped. It has no graceful shutdown.
- The tests cover process termination. Power loss remains untested.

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

When a reader catches up, the writer holds its empty `changes` reply for up to 250 ms. A service write wakes the waiting connection, which checks the log again. The database worker remains free. The timer lets readers notice writes from a separate embedded process.

After a disconnect it logs the failure and reconnects after one second. A different history stops progress. Compare branch heads before relying on a recent write. The listening address means the service is available, even if the source is offline.

Each transfer carries one commit. Use [file sync](relational.md#serve-reads-from-another-file) to seed a large replica or copy commits over 4 MiB of stored payload or 8 MiB of JSON. Stop the follower before running file sync. A source must be a writer on a numeric loopback address. Only connect to a trusted local process. The digest cannot authenticate the writer.
