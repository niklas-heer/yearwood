"""Compare clean shutdown and crash recovery on the same synthetic database."""

import argparse
import contextlib
import json
import os
import shutil
import signal
import socket
import statistics
import subprocess
import tempfile
import time
from pathlib import Path


@contextlib.contextmanager
def process(exe, db, quick):
    env = {k: v for k, v in os.environ.items() if not k.startswith("YEARWOOD_")}
    env["YEARWOOD_QUICK_REPAIR"] = str(int(quick))
    start = time.monotonic_ns()
    with subprocess.Popen([exe, "serve", db, "127.0.0.1:0"], env=env, stdout=subprocess.PIPE, text=True) as server:
        try:
            address = server.stdout.readline().strip()
            assert address
            with (
                socket.create_connection(("127.0.0.1", int(address.split(":")[1])), timeout=10) as sock,
                sock.makefile("rb") as stream,
            ):

                def ask(request):
                    sock.sendall(json.dumps(request).encode() + b"\n")
                    return json.loads(stream.readline())["ok"]

                cursor = ask({"op": "cursor"})
                yield server, ask, cursor, (time.monotonic_ns() - start) / 1e6
        finally:
            if server.poll() is None:
                server.kill()


def check(exe, db, quick, crash):
    with process(exe, db, quick) as (server, ask, cursor, _):
        samples = []
        for i in range(50):
            request = {
                "op": "write_once",
                "branch": 0,
                "expected": cursor[0],
                "id": i + 1,
                "commands": [{"op": "buyer", "id": i, "name": "Lee"}],
            }
            start = time.monotonic_ns()
            cursor = ask(request)
            samples.append((time.monotonic_ns() - start) / 1e6)
        # Keep the application connection idle and open during shutdown.
        if crash:
            server.kill()
        else:
            server.terminate()
        assert server.wait(timeout=10) == (-signal.SIGKILL if crash else 0)
    with process(exe, db, quick) as (server, ask, recovered, reopen):
        assert cursor == recovered == ask(request)
        server.send_signal(signal.SIGINT)
        assert server.wait(timeout=10) == 0
    subprocess.run([exe, "verify", db], check=True)
    print(
        json.dumps(
            {
                "quick": quick,
                "crash": crash,
                "bytes": db.stat().st_size,
                "median_write_ms": round(statistics.median(samples), 3),
                "restart_ms": round(reopen, 3),
            }
        ),
        flush=True,
    )


def run(exe, rows):
    with tempfile.TemporaryDirectory() as work:
        source = Path(work) / "source"
        subprocess.run([exe, "init", source], check=True)
        commands = [{"op": "create_table", "table": "notes", "schema": {"columns": {"text": "text"}}}]
        commands.extend(
            {"op": "put", "table": "notes", "key": str(i), "values": {"text": "x" * 30000}} for i in range(rows)
        )
        request = {"op": "write_once", "id": 0, "expected": 0, "branch": 0, "commands": commands}
        subprocess.run(
            [exe, "run", source, "-"], input=json.dumps(request), text=True, check=True, stdout=subprocess.PIPE
        )
        for quick in (False, True):
            for crash in (False, True):
                db = Path(work) / "copy"
                shutil.copyfile(source, db)
                check(exe, db, quick, crash)
                db.unlink()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("exe", type=Path)
    parser.add_argument("--rows", type=int, default=1000)
    args = parser.parse_args()
    if not 1 <= args.rows <= 9998:
        parser.error("use 1 to 9998 rows")
    run(args.exe, args.rows)
