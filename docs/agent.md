# Try a change without touching the original branch

Run `yearwood pricing shop.db refunds.html` with two new paths and open the HTML file locally. Choose a discount or search for an order. The report works offline. Yearwood ran all three branches through Morrow, checked each row against the original version and verified the database before writing the report.

The shop has 24 synthetic orders. Fourteen qualify for a volume discount. A 10% discount would return $115.30. The original branch still holds the original charges at version 50.

## Give an agent a writable fork

Run `yearwood agent shop.db 50` and keep its standard input open. The first line tells you the branch ID and starting head. The session accepts one JSON request per line and returns either `ok` or `error`. Send `{"op":"head"}` to check the current head.

Here is a complete session on a fresh pricing demo. The program reads its assigned head before sending the edit.

```python
import json
import subprocess

with subprocess.Popen(
    ["yearwood", "agent", "shop.db", "50"],
    stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
) as agent:
    hello = json.loads(agent.stdout.readline())

    def ask(**request):
        print(json.dumps(request), file=agent.stdin, flush=True)
        reply = json.loads(agent.stdout.readline())
        if "error" in reply:
            raise RuntimeError(reply["error"])
        return reply["ok"]

    edit = {"op": "delete", "table": "orders", "key": "YW-8101"}
    tip, digest = ask(op="write_once", id=1, expected=hello["head"], commands=[edit])
    print(ask(op="diff", table="orders", left=50, right=tip))
    agent.stdin.close()
```

The session fills in its own branch for `head` and `write_once`. Requests that specify a different branch fail. Read operations include `schema`, `get`, `select`, `at`, `view`, `receipt` and `diff`. Use the same ID and payload to retry a batch within the session. See [batch receipts](coordination.md) and [function calls](functions.md).

Closing stdin leaves the branch in history. Record its ID to inspect it later. Starting another session creates another fork. All versions remain readable. The process owns the file and accepts trusted, local input up to 64 KiB per line. This limits accidental writes through this protocol. An agent with independent filesystem access can still modify files.

## Replay a correction

Start the session at the version before the orders. Send `start_replay` with a fixed source tip and a replacement function. Yearwood creates a new replay branch at the session base and switches the session to it. Earlier experiments remain readable. Record the returned branch number. Send `resume_replay` until `through` equals `tip`. The session supplies the branch. To continue after closing the process, the operator runs `yearwood agent-resume DB BRANCH` with that replay branch.

For the 24-order demo, run `yearwood agent shop.db 2` and send these two lines.

```json
{"op":"start_replay","tip":50,"replacement":{"op":"function","name":"price","source":"pub pure fn apply(total: Int, units: Int) -> Int { if units >= 3 { total * 90 / 100 } else { total } }"}}
{"op":"resume_replay"}
```

Use the returned `version` as the `checkpoint` in an `impact` request. The [large example](pricing.md) includes a complete agent client.

## Inspect individual decisions

Use `{"op":"impact","checkpoint":253129,"limit":20}` with your own checkpoint number. A final table diff can hide a charge that another write replaced. Impact compares the original and replayed outputs of each cell call, map row and booking. For bookings it compares the sale decision. Use `at` for inventory totals and rule revisions.

Each reply covers one checkpoint. It lists changed decisions and totals by function. Integer sums use decimal strings to preserve precision. When `next_offset` is present, repeat the request with that `offset` to see more changes. Count the totals only once per checkpoint. Follow `previous` until it is null, including across empty pages. The latest checkpoint comes first. The same operation works through the CLI, service and cluster client.

### Stream all changes in a checkpoint

For an offline export, run `yearwood impact-stream DB CHECKPOINT > changes.jsonl` with a closed database and the replay checkpoint number. Each changed decision occupies one line in source order. The last line has a `summary` with totals and the previous checkpoint. Require a successful exit and that final line before using the output. A late read or output error can leave a partial stream.

The Rust equivalent is `Database::stream_impact`. Its callback can stop the scan by returning an error. Both interfaces read each pair once. Use `impact` for a small sample. Each call to `impact` recomputes the totals for that checkpoint.

## Run untrusted code on a disposable copy

On Linux with user namespaces, bubblewrap, prlimit and GNU timeout, run `yearwood agent-isolated DB FROM`. Use the same JSON stream as `agent`. The operator exports and verifies a private copy before launching the worker. The agent can read **the entire copy**, including other branches. Give it only data it may see.

The worker starts with an empty environment, isolated network and PID namespaces, read-only system libraries and a writable scratch directory. It has 30 CPU seconds, 120 seconds of wall time and a 1 GiB address space. The per-file size limit allows 512 MiB above the initial copy size. Startup fails if isolation cannot be established. Results leave through the terminal. The disposable branch disappears on exit and cannot be resumed. Treat the output as untrusted. This mode costs a full export and restore. Ordinary embedded calls and trusted service administrators still run code in process.

Run `python3 -B tools/test_isolated.py target/release/yearwood` to check a Morrow call, a forbidden write scope and the original file. Add `--large` to exercise a copy above 512 MiB. Allow at least 3 GB of temporary disk space for that test.
