"""Measure current reads and conditional writes through a local three-member group."""

import argparse
import contextlib
import json
import subprocess
import tempfile
import time
from pathlib import Path

from test_cluster import Group, certificates, identity, serve
from test_tls import connection


def measure(path, group, exe, name):
    path.mkdir()
    certificates(path)
    config, db = path / "config.json", path / "cache"
    config.write_text(json.dumps({"shards": {name: group.config()}}))
    subprocess.check_call([exe, "replica", db])
    with (
        serve(exe, identity(path, "node"), "cluster-serve", config, name, db, "127.0.0.1:0") as address,
        connection(path, address) as call,
    ):
        for op in ("head", "write_once"):
            samples = []
            for i in range(110):
                body = {"branch": 0}
                if op == "write_once":
                    body.update(expected=2 * i, id=i, commands=[{"op": "buyer", "id": i, "name": "Lee"}])
                start = time.perf_counter_ns()
                reply = call(op, **body)["ok"]
                samples.append((time.perf_counter_ns() - start) / 1e6)
                if op == "head":
                    assert reply == 0
                else:
                    assert reply[0] == 2 * i + 2
                    if i % 10 == 0:
                        assert call(op, **body)["ok"] == reply
            samples = sorted(samples[10:])
            print(
                json.dumps(
                    {"exe": str(exe), "op": op, "p50_ms": round(samples[49], 3), "p95_ms": round(samples[94], 3)}
                ),
                flush=True,
            )
        assert call("head", branch=0)["ok"] == 220
    subprocess.check_call([exe, "verify", db])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("etcd", type=Path)
    parser.add_argument("binaries", type=Path, nargs="+")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as work, contextlib.ExitStack() as stack:
        root = Path(work)
        group = Group(root / "group", args.etcd.resolve())
        stack.callback(group.close)
        for i in range(3):
            group.start(i)
        group.ready()
        for i, exe in enumerate(args.binaries):
            measure(root / str(i), group, exe.resolve(), f"shop{i}")
