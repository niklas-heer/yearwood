"""Time 20 sequential CLI writes with one writer and two local replicas."""

import argparse
import json
import statistics
import subprocess
import tempfile
import time
from pathlib import Path

from read_scale import connection, service, wait_for_copy


def measure(exe, writer, readers):
    times = []
    head = 0
    for i in range(20):
        buyer = {"op": "buyer", "id": i, "name": f"Buyer {i}"}
        request = json.dumps({"branch": 0, "expected": head, "id": i, "commands": [buyer]})
        start = time.perf_counter()
        reply = json.loads(subprocess.check_output([exe, "commit", writer, *readers, request], timeout=40))
        times.append((time.perf_counter() - start) * 1000)
        head += 2
        if reply["cursor"][0] != head or reply["confirmed_by"] not in readers:
            raise ValueError(f"unexpected receipt {reply}")
        with connection(reply["confirmed_by"]) as call:
            if call(op="at", version=head - 1)["command"] != buyer:
                raise ValueError(f"wrong buyer at {head - 1}")
    for reader in readers:
        wait_for_copy(reader, head)
    print(f"writes={len(times)} median_ms={statistics.median(times):.2f} max_ms={max(times):.2f}")


def main(exe):
    with tempfile.TemporaryDirectory() as work:
        source, a, b = [Path(work) / name for name in ("source", "a", "b")]
        subprocess.run([exe, "init", source], check=True)
        for reader in [a, b]:
            subprocess.run([exe, "replica", reader], check=True)
        local = "127.0.0.1:0"
        with (
            service(exe, "serve", source, local) as writer,
            service(exe, "follow", a, local, writer) as first,
            service(exe, "follow", b, local, writer) as second,
        ):
            measure(exe, writer, [first, second])
        for db in [source, a, b]:
            subprocess.run([exe, "verify", db], check=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("yearwood", type=Path)
    main(parser.parse_args().yearwood.resolve())
