"""Measure Linux process startup through a historical read of a synthetic pricing file."""

import argparse
import json
import os
import statistics
import subprocess
import time
from pathlib import Path


def run(exe, database):
    samples = []
    with database.open("rb") as file:
        for _ in range(10):
            os.fsync(file.fileno())
            os.posix_fadvise(file.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
            pages = int(subprocess.check_output(["fincore", "-rn", "-o", "PAGES", database]))
            if pages:
                raise RuntimeError(f"{pages} pages still cached, refusing to count this as a cold read")
            start = time.monotonic_ns()
            reply = subprocess.check_output([exe, "run", database, '{"op":"at","version":2}'])
            command = json.loads(reply)["command"]
            samples.append((time.monotonic_ns() - start) / 1e6)
            assert len(command["results"]) == 800 and command["results"][0] == 100
    print(json.dumps({"median_ms": statistics.median(samples), "max_ms": max(samples), "samples_ms": samples}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("exe", type=Path)
    parser.add_argument("database", type=Path)
    args = parser.parse_args()
    run(args.exe, args.database)
