"""Measure pinned reads during a continuous stream of durable writes."""

import argparse
import concurrent.futures
import json
import os
import socket
import subprocess
import tempfile
import threading
import time
from pathlib import Path

from test_cluster import serve


def run(exe, readers, seconds):
    with tempfile.TemporaryDirectory() as work:
        db = Path(work) / "mixed"
        subprocess.run([exe, "init", db], check=True)
        setup = [
            {"op": "create_table", "table": "sales", "schema": {"columns": {"n": "integer"}}},
            {"op": "put", "table": "sales", "key": "x", "values": {"n": 0}},
        ]
        subprocess.run(
            [exe, "run", db, json.dumps({"op": "write", "branch": 0, "commands": setup})],
            check=True,
            stdout=subprocess.PIPE,
        )
        env = {k: v for k, v in os.environ.items() if not k.startswith("YEARWOOD_")}
        barrier = threading.Barrier(readers + 1, timeout=10)
        with serve(exe, env, "serve", db, "127.0.0.1:0") as address:
            port = int(address.split(":")[1])

            def client(number):
                times = []
                request = b'{"op":"get","version":2,"table":"sales","key":"x"}\n'
                with socket.create_connection(("127.0.0.1", port), timeout=30) as sock, sock.makefile("rb") as stream:
                    barrier.wait()
                    stop = time.monotonic() + seconds
                    while time.monotonic() < stop:
                        i = len(times) + 1
                        if number == 0:
                            command = {**setup[1], "values": {"n": i}}
                            request = (
                                json.dumps(
                                    {"op": "write_once", "id": i, "branch": 0, "expected": 2 * i, "commands": [command]}
                                ).encode()
                                + b"\n"
                            )
                        start = time.perf_counter_ns()
                        sock.sendall(request)
                        reply = json.loads(stream.readline())["ok"]
                        times.append(time.perf_counter_ns() - start)
                        if number == 0:
                            assert reply[0] == 2 * i + 2
                        else:
                            assert reply["command"] == setup[1]
                return times

            with concurrent.futures.ThreadPoolExecutor(readers + 1) as pool:
                writes, *results = pool.map(client, range(readers + 1))
        subprocess.run([exe, "verify", db], check=True, stdout=subprocess.PIPE)
        samples = sorted(t for worker in results for t in worker)
        latency = {f"p{p}_ms": round(samples[(len(samples) - 1) * p // 100] / 1e6, 3) for p in (50, 95, 99)}
        print(
            json.dumps(
                {
                    "exe": str(exe),
                    "readers": readers,
                    "reads_per_second": round(len(samples) / seconds),
                    "writes_per_second": round(len(writes) / seconds),
                    **latency,
                }
            )
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("exe", type=Path)
    parser.add_argument("--readers", type=int, default=4, choices=range(1, 64))
    parser.add_argument("--seconds", type=int, default=5)
    args = parser.parse_args()
    if args.seconds <= 0:
        parser.error("seconds must be positive")
    run(args.exe, args.readers, args.seconds)
