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
- A timeout does not tell the client whether the request was applied. Read the state again before retrying a write.
- There is no authentication or encryption. Every local user who can reach the port can read and change the database.
- The process runs until it is stopped. It has no graceful shutdown.
- The tests cover process termination. Power loss remains untested.
