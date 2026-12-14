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

The session fills in its own branch for `head` and `write_once`. Requests that specify a different branch fail. The other available operations are `schema`, `get`, `select`, `at`, `view`, `receipt` and `diff`. Use the same ID and payload to retry a batch within the session. See [batch receipts](coordination.md) and [function calls](functions.md).

Closing stdin leaves the branch in history. Record its ID to inspect it later. Starting another session creates another fork. All versions remain readable. The process owns the file and accepts trusted, local input up to 64 KiB per line. This limits accidental writes through this protocol. An agent with independent filesystem access can still modify files.
