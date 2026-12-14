"""Measure short historical ranges and compare archives across binary versions."""

import argparse
import json
import os
import socket
import statistics
import subprocess
import tempfile
import time
from pathlib import Path

from test_cluster import serve


def measure(exe, db, version):
    env = {k: v for k, v in os.environ.items() if not k.startswith("YEARWOOD_")}
    query = {"op": "range", "table": "t", "column": "n", "version": version, "lower": 9900, "upper": 9999, "limit": 10}
    with (
        serve(exe, env, "serve", db, "127.0.0.1:0") as addr,
        socket.create_connection(("127.0.0.1", int(addr.split(":")[1])), timeout=10) as sock,
        sock.makefile("rb") as stream,
    ):
        times = []
        for _ in range(55):
            start = time.perf_counter_ns()
            sock.sendall(json.dumps(query).encode() + b"\n")
            rows = json.loads(stream.readline())["ok"]["rows"]
            times.append((time.perf_counter_ns() - start) / 1e6)
            assert [r["values"]["n"] for r in rows] == list(range(9900, 9910))
        print(
            json.dumps(
                {
                    "file": db.name,
                    "version": version,
                    "median_ms": statistics.median(times[5:]),
                    "bytes": db.stat().st_size,
                }
            )
        )


def exercise(exe, db):
    def write(commands):
        request = {"op": "write", "commands": commands, "branch": 0}
        subprocess.check_output([exe, "run", db, json.dumps(request, separators=(",", ":"))])

    schema = {"columns": {"n": "integer"}, "indexes": ["n"]}
    subprocess.check_call([exe, "init", db])
    write([{"op": "create_table", "table": "t", "schema": schema}])
    for start in range(0, 10000, 1000):
        write([{"op": "put", "table": "t", "key": str(i), "values": {"n": i}} for i in range(start, start + 1000)])
    measure(exe, db, 10001)
    write([{"op": "alter_table", "table": "t", "schema": schema}])
    measure(exe, db, 10002)
    subprocess.check_call([exe, "verify", db])
    archive = db.with_suffix(".ywa")
    subprocess.check_call([exe, "export", db, archive])
    return archive


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("exe", type=Path)
    parser.add_argument("--previous", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as work:
        root = Path(work)
        current = exercise(args.exe, root / "current")
        if args.previous:
            old = exercise(args.previous, root / "previous")
            assert current.read_bytes() == old.read_bytes()
            subprocess.check_call([args.exe, "verify", root / "previous"])
            subprocess.check_call([args.previous, "restore", current, root / "copy"])
            subprocess.check_call([args.previous, "verify", root / "copy"])
