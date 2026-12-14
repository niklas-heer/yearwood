"""Exercise a single logical database across two real consensus groups."""

import concurrent.futures
import contextlib
import json
import subprocess
import sys
import tempfile
from pathlib import Path

from test_cluster import Group


def exercise(root, exe, east, west):
    config = root / "config.json"
    settings = {
        "directory": "east",
        "placement": ["east", "west"],
        "shards": {"east": east.config(), "west": west.config()},
    }
    config.write_text(json.dumps(settings))

    def run(data, cache="client", fail=False):
        result = subprocess.run(
            [exe, "partition", config, "demo", root / cache, json.dumps(data)],
            capture_output=True,
            check=False,
            timeout=30,
            text=True,
        )
        if fail:
            assert result.returncode and not result.stdout, result
            return
        if result.returncode:
            raise RuntimeError(result.stderr)
        return json.loads(result.stdout)

    state = run({"op": "create", "count": 2})
    assert [s["home"]["group"] for s in state] == ["west", "east"]
    create = {"op": "create_table", "table": "accounts", "schema": {"columns": {"balance": "integer"}}}

    def transfer(i, n, expected=3):
        commands = [
            {"op": "put", "table": "accounts", "key": k, "values": {"balance": v}}
            for k, v in [("a", n), ("d", 100 - n)]
        ]
        return {"op": "transact", "id": i, "expected": [expected, expected], "commands": commands}

    setup = transfer(1, 50, 0)
    setup["commands"].insert(0, create)
    receipt = run(setup)
    assert sorted(receipt) == ["0", "1"]
    assert run(setup, "other") == receipt
    scan = {"op": "scan", "table": "accounts"}
    original = run(scan)
    assert original["rows"] == {"a": {"balance": 50}, "d": {"balance": 50}}
    page = run({**scan, "limit": 1})
    assert page["next"] == "a"
    invalid = transfer(2, 10)
    invalid["commands"][1]["values"]["balance"] = "wrong"
    run(invalid, fail=True)
    assert run(scan) == original

    def race(n):
        try:
            return run(transfer(n, n), str(n))
        except RuntimeError as err:
            assert "concurrent" in str(err) or "expected head" in str(err), err
            return None

    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        results = list(pool.map(race, [11, 22]))
    assert sum(bool(r) for r in results) == 1, results
    winner = 11 if results[0] else 22
    assert run(transfer(winner, winner)) == (results[0] or results[1])
    run(transfer(winner, 99), fail=True)
    rows = run(scan, "fresh")["rows"]
    assert rows["a"]["balance"] == winner and rows["d"]["balance"] == 100 - winner
    historical = run({**scan, "after": page["next"], "snapshot": page["snapshot"]})
    assert historical["rows"] == {"d": {"balance": 50}}
    for i in [0, 1]:
        west.stop(i)
    run(transfer(55, 55, 5), fail=True)
    assert run({"op": "state"})[1]["tip"][0] == 5
    for i in [0, 1]:
        west.start(i)
    west.ready()
    assert run(scan)["rows"] == rows
    settings.update(placement=["east"], auto_rebalance=True)
    config.write_text(json.dumps(settings))
    moved = run({"op": "state"})
    assert moved[0]["epoch"] == 1 and moved[0]["home"]["group"] == "east"
    west.close()
    assert run(scan, "rebuilt")["rows"] == rows
    assert run(transfer(winner, winner)) == (results[0] or results[1])
    assert run(transfer(55, 55, 5))["1"][0] == 7
    assert run({"op": "get", "table": "accounts", "key": "a"})["command"]["values"]["balance"] == 55
    print("Atomic transfers, races, quorum loss, automatic migration and recovery passed")


def main():
    with tempfile.TemporaryDirectory() as work, contextlib.ExitStack() as stack:
        groups = []
        for name in ("east", "west"):
            group = Group(Path(work) / name, Path(sys.argv[2]).resolve())
            stack.callback(group.close)
            for i in range(3):
                group.start(i)
            group.ready()
            groups.append(group)
        exercise(Path(work), Path(sys.argv[1]).resolve(), *groups)


if __name__ == "__main__":
    main()
