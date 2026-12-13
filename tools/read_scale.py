"""Measure checked historical reads on the 100,000-sale shuffled workload."""

import argparse
import concurrent.futures
import json
import socket
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path


@contextmanager
def service(exe, *args):
    with subprocess.Popen([exe, *args], stdout=subprocess.PIPE, text=True) as process:
        try:
            address = process.stdout.readline().strip()
            if not address:
                raise RuntimeError("service failed to bind")
            yield address
        finally:
            process.kill()


@contextmanager
def connection(address):
    host, port = address.split(":")
    with socket.create_connection((host, int(port)), timeout=10) as stream, stream.makefile("rb") as reader:

        def call(**request):
            stream.sendall(json.dumps(request).encode() + b"\n")
            reply = json.loads(reader.readline())
            if "error" in reply:
                raise RuntimeError(reply["error"])
            return reply["ok"]

        yield call


def wait_for_copy(address, tip):
    deadline = time.monotonic() + 30
    with connection(address) as call:
        while call(op="head", branch=0) != tip:
            if time.monotonic() >= deadline:
                raise TimeoutError("replica did not reach expected head")
            time.sleep(0.05)


def client(address, start, count):
    # Every reader uses a distinct, reproducible sequence of show and buyer IDs.
    times = []
    with connection(address) as call:
        for i in range(start, start + count):
            show = i % 10
            buyer = ((i // 10) * 7919) % 10000
            # 10,000 buyer definitions, then one show definition per 10,000 sales.
            version = 10000 + show * 10001 + 2 + buyer
            now = time.perf_counter_ns()
            row = call(op="view", version=version, show=show, buyer=buyer)
            times.append(time.perf_counter_ns() - now)
            if row != {"capacity": 10000, "title": str(show), "name": str(buyer), "owned": 1, "sold": buyer + 1}:
                raise ValueError(f"wrong join at {version}: {row}")
    return times


def measure(pool, addresses, count):
    start = time.perf_counter()
    jobs = [pool.submit(client, addresses[i % len(addresses)], i * count, count) for i in range(8)]
    times = sorted(t for job in jobs for t in job.result())
    elapsed = time.perf_counter() - start
    print(
        f"readers={len(addresses)} checks={len(times)} reads/s={len(times) / elapsed:.0f} "
        f"p50_us={times[len(times) // 2] / 1000:.0f} p99_us={times[len(times) * 99 // 100] / 1000:.0f}"
    )


def main(exe, db):
    with tempfile.TemporaryDirectory() as work:
        replicas = [Path(work) / f"reader{i}" for i in range(2)]
        for replica in replicas:
            subprocess.run([exe, "replica", replica], check=True)
        local = "127.0.0.1:0"
        with service(exe, "serve", db, local) as source:
            with connection(source) as call:
                tip = call(op="head", branch=0)
                if tip != 110010:
                    raise ValueError("use the fresh 100,000-sale shuffled database")
            with (
                service(exe, "follow", replicas[0], local, source) as first,
                service(exe, "follow", replicas[1], local, source) as second,
            ):
                for addr, replica in zip([first, second], replicas, strict=True):
                    wait_for_copy(addr, tip)
                    subprocess.run([exe, "verify", replica], check=True)
                with concurrent.futures.ProcessPoolExecutor(max_workers=8) as pool:
                    measure(pool, [first, second], 100)
                    for addresses in [[first], [first, second], [first, second], [second]]:
                        measure(pool, addresses, 2000)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("yearwood", type=Path)
    parser.add_argument("database", type=Path)
    args = parser.parse_args()
    main(args.yearwood.resolve(), args.database)
