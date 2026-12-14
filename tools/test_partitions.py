"""Exercise a single logical database across two real consensus groups."""

import concurrent.futures
import contextlib
import json
import subprocess
import sys
import tempfile
from pathlib import Path

from test_cluster import Group

from cluster import Partitions, Resize, bind_generation, check, entry


def exercise(root, exe, east, west):
    config = root / "config.json"
    settings = {
        "directory": "east",
        "placement": ["east", "west"],
        "shards": {"east": east.config(), "west": west.config()},
    }
    config.write_text(json.dumps(settings))

    def run(data, cache="client", fail=False, name="demo"):
        result = subprocess.run(
            [exe, "partition", config, name, root / cache, json.dumps(data)],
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

    repartition_test(lambda data, **opts: run(data, name="spread", **opts), config)
    replay_test(lambda data, **opts: run(data, name="trial", **opts))
    assert run({"op": "repartition", "buckets": 2}, name="trial")["ready"]
    archive = root / "parts.backup"
    digest = subprocess.check_output([exe, "cluster-backup", config, "+trial", archive], text=True, timeout=30).strip()
    restore = [exe, "cluster-restore", config, "+copy", archive]
    assert subprocess.run([*restore, "0" * 64], capture_output=True, check=False).returncode
    subprocess.run([*restore, digest], check=True, timeout=30)
    assert subprocess.run([*restore, digest], capture_output=True, check=False).returncode

    def recovered(data, **kwargs):
        return run(data, name="copy", cache="after-restore", **kwargs)

    assert recovered({"op": "scan", "table": "orders", "branch": 8})["rows"] == {
        "a": {"amount": 90},
        "d": {"amount": 90},
    }
    assert recovered({"op": "pin", "id": 2}) == run({"op": "pin", "id": 2}, name="trial")
    assert recovered({"op": "fork", "id": 6, "from": 2})["branch"] == 6
    assert recovered({"op": "fork", "id": 12, "from": 5})["branch"] == 12
    # Finish a second replay from the archived checkpoint. Its source is
    # itself a replay, so the remote references must have survived twice.
    expand = {"op": "resize", "count": 3, "id": 27}
    recovered(expand, fail=True)
    assert recovered({"op": "resume_replay", "id": 26, "branch": 25})["ready"]
    assert recovered({"op": "scan", "table": "orders", "branch": 25})["rows"] == {
        "a": {"amount": 2560},
        "d": {"amount": 640},
    }
    print("Partitioned backup, pinned history, branch receipts and new writes passed")
    scan_orders = {"op": "scan", "table": "orders"}
    snapshots = {b: recovered({**scan_orders, "branch": b})["rows"] for b in (0, 6, 8, 12, 16, 25)}
    old_pin = recovered({"op": "pin", "id": 2})
    result = recovered(expand)
    assert result["count"] == 3 and recovered(expand) == result
    assert len(recovered({"op": "head"})) == 3
    assert recovered({"op": "pin", "id": 2}) == old_pin
    assert recovered({**scan_orders, "at": 2})["rows"]["a"]["amount"] == 10
    for b, rows_before in snapshots.items():
        assert recovered({**scan_orders, "branch": b})["rows"] == rows_before
    change = {"op": "put", "table": "orders", "key": "a", "values": {"amount": 7}}
    tx = {"op": "transact", "id": 28, "expected": recovered({"op": "head"}), "commands": [change]}
    recovered(tx, fail=True)
    tx["layout"] = result["layout"]
    sent = recovered(tx)
    assert len(sent) == 1
    shrink = recovered({"op": "resize", "count": 1, "id": 29})
    assert shrink["count"] == 1 and len(recovered({"op": "head"})) == 1
    assert recovered(tx) == sent
    assert recovered(scan_orders)["rows"] == {"a": {"amount": 7}, "d": {"amount": 160}}
    assert recovered({**scan_orders, "at": 15})["rows"] == snapshots[0]
    assert recovered({**scan_orders, "branch": 25})["rows"] == snapshots[25]
    # Replay across a pre-resize boundary after two routing changes.
    replacement = {"op": "function", "name": "price", "source": "pub pure fn apply(n: Int) -> Int { n * 3 }"}
    state = recovered({"op": "start_replay", "from": 5, "tip": 15, "id": 30, "replacement": replacement})
    for key in range(31, 40):
        if state["ready"]:
            break
        state = recovered({"op": "resume_replay", "branch": 30, "id": key, "limit": 1})
    assert state["ready"]
    assert recovered({**scan_orders, "branch": 30})["rows"] == snapshots[16]
    resized = root / "resized.backup"
    digest = subprocess.check_output([exe, "cluster-backup", config, "+copy", resized], text=True, timeout=30).strip()
    subprocess.run([exe, "cluster-restore", config, "+restored", resized, digest], check=True, timeout=30)
    assert run({**scan_orders, "at": 15}, name="restored")["rows"] == snapshots[0]
    assert run({"op": "state"}, name="restored")[0]["layout"] != shrink["layout"]
    assert run(tx, name="restored") == sent
    print("Logical growth, shrink, pin translation, retries and replay across layouts passed")
    # A pin advances no row head. It must still prevent a stale cutover.
    run({"op": "create", "count": 1}, name="fence")
    scope = Partitions(config, "fence")
    bind_generation(scope)
    pending = Resize(scope, {"count": 2, "id": 2, "hash": [0] * 32, "bases": scope.state()})
    run({"op": "pin", "id": 1}, name="fence")
    try:
        pending.call({"op": "resize_finish", "tips": [None, None]})
    except ValueError as err:
        assert "concurrent change" in str(err)
    else:
        raise AssertionError("a concurrent pin was lost")
    assert len(run({"op": "state"}, name="fence")) == 1
    assert run({"op": "resize", "id": 2, "count": 2}, name="fence")["count"] == 2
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
    # A decision based on an outdated balance in a read-only partition must fail.
    partial = transfer(21, 51)
    partial["commands"] = partial["commands"][:1]
    for stale in ([2, 3], [3, 2]):
        run({**partial, "expected": stale}, fail=True)
    assert run(scan) == original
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
    run({"op": "scan", "table": "stock"}, name="spread", cache="missing-group", fail=True)
    assert run({"op": "state"})[1]["tip"][0] == 5
    for i in [0, 1]:
        west.start(i)
    west.ready()
    assert run(scan)["rows"] == rows
    settings.update(placement=["east"], auto_rebalance=True)
    config.write_text(json.dumps(settings))
    moved = run({"op": "state"})
    assert moved[0]["epoch"] == 1 and moved[0]["home"]["group"] == "east"
    merged = run({"op": "repartition", "buckets": 1}, name="spread")
    assert merged["ready"] and merged["state"][0]["home"]["group"] == "east"
    west.close()
    assert run({"op": "scan", "table": "stock"}, name="spread", cache="drained")["rows"]["a"]["qty"] == 6
    assert run(scan, "rebuilt")["rows"] == rows
    assert run(transfer(winner, winner)) == (results[0] or results[1])
    assert run(transfer(55, 55, 5))["1"][0] == 7
    assert run({"op": "get", "table": "accounts", "key": "a"})["command"]["values"]["balance"] == 55
    print("Atomic transfers, races, quorum loss, automatic migration and recovery passed")


def repartition_test(call, config):
    call({"op": "create", "count": 1})
    table = {"op": "create_table", "table": "stock", "schema": {"columns": {"qty": "integer"}}}
    scan = {"op": "scan", "table": "stock"}

    def write(i, expected, setup=False):
        commands = [table] if setup else []
        commands += [{"op": "put", "table": "stock", "key": k, "values": {"qty": i}} for k in ("a", "b")]
        return {"op": "transact", "id": i, "expected": [expected], "commands": commands}

    first = write(1, 0, True)
    receipt = call(first)
    pin = call({"op": "pin", "id": 2})
    call(write(3, 4))
    split = {"op": "repartition", "buckets": 2, "limit": 1}
    for invalid in [{"buckets": 0}, {"buckets": 33}, {"limit": False}]:
        call({**split, **invalid}, fail=True)
    page = call(split)
    assert not page["ready"] and page["copied"] == 1
    assert page["state"][0]["epoch"] == 0
    call(write(4, 7))
    # A new client continues at the previous copy boundary.
    assert not call(split, cache="second")["ready"]
    assert call(scan, cache="before-cut")["rows"]["a"]["qty"] == 4

    # Pause just before the epoch comparison. A competing writer must
    # win without forcing another copy of the three older commits.
    transport = Partitions(config, "spread")
    cas = transport.cas

    def race(checks, writes):
        if checks[0]["key"] == transport.key("part/0"):
            call(write(5, 10))
        return cas(checks, writes)

    transport.cas = race
    assert not transport.call(split)["ready"]
    done = call(split)
    assert done["ready"] and done["copied"] == 1
    assert call(split)["copied"] == 0
    home = done["state"][0]["home"]
    assert {h["group"] for h in home["buckets"]} == {"east", "west"}
    # Both keys were in one commit. Check their actual storage groups.
    edge = transport.router.read(transport.key("edge/0/0"))
    manifest = transport.client(home["buckets"][0]).read(transport.key("split/2/" + edge["digest"]))
    chunks = {i: transport.read_body(home["buckets"][i], digest) for i, digest in manifest["chunks"]}
    assert [r["command"]["key"] for r in chunks[1]] == ["a"]
    assert [r["command"]["key"] for r in chunks[0] if r["command"]["op"] == "put"] == ["b"]
    assert call(first) == receipt
    assert call({"op": "pin", "id": 2}) == pin
    assert call({**scan, "at": 2}, cache="after-cut")["rows"]["b"]["qty"] == 1
    assert call(scan)["rows"]["a"]["qty"] == 5
    image = call({"op": "checkpoint"})
    assert image[0]["cursor"][0] == 13
    call(write(6, 13))
    assert call(scan, cache="new-write")["rows"]["b"]["qty"] == 6
    key = transport.key("checkpoint/0")
    manifest = transport.router.read(key)
    damaged = {**manifest, "sha256": "0" * 64}

    assert transport.cas([check(key, manifest)], [entry(key, damaged)])
    call(scan, cache="corrupt-image", fail=True)
    assert transport.cas([check(key, damaged)], [entry(key, manifest)])
    assert call(scan, cache="corrupt-image")["rows"]["a"]["qty"] == 6
    print("Key redistribution, cutover race, verified checkpoints and suffix recovery passed")


def replay_test(call):
    call({"op": "create", "count": 2})

    def function(n):
        return {"op": "function", "name": "price", "source": f"pub pure fn apply(n: Int) -> Int {{ n * {n} }}"}

    def cell(k):
        return {"table": "orders", "key": k, "column": "amount"}

    def change(k, src):
        return {"op": "call", "call": {"function": "price", "args": [cell(src)], "target": cell(k)}}

    setup = [{"op": "create_table", "table": "orders", "schema": {"columns": {"amount": "integer"}}}, function(2)]
    setup.extend({"op": "put", "table": "orders", "key": k, "values": {"amount": 10}} for k in ("a", "d"))
    call({"op": "transact", "id": 1, "expected": [0, 0], "commands": setup})
    pin = {"op": "pin", "id": 2}
    base = call(pin)
    head = {"op": "head"}
    scan = {"op": "scan", "table": "orders"}
    for i in [3, 4]:
        call({"op": "transact", "id": i, "expected": call(head), "commands": [change("a", "a"), change("d", "d")]})
    assert call(pin) == base
    pinned = call({**scan, "at": 2})
    assert pinned["snapshot"] == base["snapshot"]
    assert pinned["rows"] == {"a": {"amount": 10}, "d": {"amount": 10}}
    assert call({"op": "get", "table": "orders", "key": "a", "at": 2})["command"]["values"] == {"amount": 10}
    call({**scan, "at": 2, "snapshot": base["snapshot"]}, fail=True)
    call({"op": "pin", "id": 5})
    original = call(scan)
    assert all(row["amount"] == 40 for row in original["rows"].values())
    fork = {"op": "fork", "id": 6, "from": 2}
    assert call(fork) == call(fork, cache="other")
    call({**scan, "branch": 6, "at": 2}, fail=True)
    call(
        {
            "op": "transact",
            "branch": 6,
            "id": 7,
            "expected": call({**head, "branch": 6}),
            "commands": [change("a", "a")],
        }
    )
    assert call({**scan, "branch": 6})["rows"] == {"a": {"amount": 20}, "d": {"amount": 10}}
    start = {"op": "start_replay", "id": 8, "from": 2, "tip": 5, "replacement": function(3)}
    assert not call(start)["ready"]
    page = {"op": "resume_replay", "id": 9, "branch": 8, "limit": 1}
    first = call(page)
    assert not first["ready"] and call(page, cache="restart") == first
    call({**scan, "branch": 8}, fail=True)
    assert call({**page, "id": 10}, cache="restart")["ready"]
    assert call({**scan, "branch": 8}, cache="cold")["rows"] == {"a": {"amount": 90}, "d": {"amount": 90}}
    assert call(scan) == original
    print("Partitioned fork, replay, retries, pinned scans and isolation passed")

    # Uneven source histories force one partition to wait at the exchange.
    call({"op": "transact", "id": 13, "expected": call(head), "commands": [change("a", "a")]})
    expected = call(head)
    greater = {"op": "function", "name": "greater", "source": "pub pure fn apply(a: Int, b: Int) -> Bool { a > b }"}
    check = {"op": "require", "function": "greater", "args": [cell("a"), cell("d")]}
    updates = [greater, function(2), change("d", "a"), change("a", "d")]
    tx = {"op": "transact", "id": 14, "expected": expected, "commands": [*updates, check]}
    call({**tx, "commands": [*updates, {**check, "args": list(reversed(check["args"]))}]}, fail=True)
    call({**tx, "commands": [{"op": "delete", "table": "orders", "key": "a"}, change("d", "a")]}, fail=True)
    assert call(head) == expected
    assert call(tx) == call(tx, cache="other")
    call({**tx, "commands": updates}, fail=True)
    assert call(scan)["rows"] == {"a": {"amount": 320}, "d": {"amount": 160}}
    assert call({"op": "get", "table": "orders", "key": "a"})["command"]["call"]["args"] == [cell("d")]
    call({"op": "pin", "id": 15})
    assert not call({**start, "from": 5, "tip": 15, "id": 16})["ready"]
    advance = {"op": "resume_replay", "branch": 16, "id": 17}
    assert not call(advance)["ready"]
    call({**scan, "branch": 16}, fail=True)
    done = {**advance, "id": 18, "limit": 1}
    reply = call(done, cache="restart")
    assert reply["ready"] and call(done) == reply
    assert call({**scan, "branch": 16})["rows"] == {"a": {"amount": 1080}, "d": {"amount": 360}}
    call({"op": "pin", "id": 24, "branch": 16})
    assert not call({**start, "from": 5, "tip": 24, "id": 25, "replacement": function(4)})["ready"]
    assert not call({**advance, "branch": 25, "id": 23})["ready"]
    print("Remote reads, atomic conditions, ordered calls and synchronized replay passed")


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
