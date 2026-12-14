"""Measure concurrent durable writes, retries and historical reads on loopback."""

import argparse
import concurrent.futures
import json
import os
import socket
import subprocess
import tempfile
import time
from pathlib import Path

from test_cluster import serve


def run(exe, clients, batches):
    with tempfile.TemporaryDirectory() as work:
        db = Path(work) / "load"
        subprocess.run([exe, "init", db], check=True)
        env = {k: v for k, v in os.environ.items() if not k.startswith("YEARWOOD_")}
        with serve(exe, env, "serve", db, "127.0.0.1:0") as address:
            port = int(address.split(":")[1])

            def client(number):
                times = []
                with socket.create_connection(("127.0.0.1", port), timeout=30) as sock, sock.makefile("rb") as reader:

                    def call(request):
                        sock.sendall(json.dumps(request).encode() + b"\n")
                        reply = json.loads(reader.readline())
                        assert "ok" in reply, reply
                        return reply["ok"]

                    branch = call({"op": "fork", "from": 0})
                    head = branch
                    for i in range(batches):
                        cmd = {"op": "buyer", "id": i, "name": f"client-{number}"}
                        request = {"op": "write_once", "branch": branch, "expected": head, "id": i, "commands": [cmd]}
                        start = time.perf_counter_ns()
                        receipt = call(request)
                        times.append(time.perf_counter_ns() - start)
                        head = receipt[0]
                        if i % 10 == 0:
                            assert call(request) == receipt
                            assert call({"op": "at", "version": head - 1})["command"] == cmd
                        if i == 0:
                            first = request, receipt
                    assert call(first[0]) == first[1]
                    assert call({"op": "head", "branch": branch}) == head
                return times

            start = time.monotonic()
            with concurrent.futures.ThreadPoolExecutor(clients) as pool:
                results = list(pool.map(client, range(clients)))
            elapsed = time.monotonic() - start
        subprocess.run([exe, "verify", db], check=True)
        cursor = json.loads(subprocess.check_output([exe, "run", db, '{"op":"cursor"}']))
        assert cursor[0] == clients * (2 * batches + 1)
        samples = sorted(t for worker in results for t in worker)
        latency = {f"p{p}_ms": round(samples[(len(samples) - 1) * p // 100] / 1e6, 3) for p in (50, 95, 99, 100)}
        print(
            json.dumps(
                {
                    "clients": clients,
                    "commits": len(samples),
                    "seconds": round(elapsed, 3),
                    "commits_per_second": round(len(samples) / elapsed, 1),
                    "bytes": db.stat().st_size,
                    **latency,
                }
            )
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("exe", type=Path)
    parser.add_argument("--clients", type=int, default=8)
    parser.add_argument("--batches", type=int, default=1000)
    args = parser.parse_args()
    if not 1 <= args.clients <= 64 or args.batches < 1:
        parser.error("use 1 to 64 clients and at least one batch")
    run(args.exe, args.clients, args.batches)
