"""Run untrusted Morrow in a disposable Linux namespace."""

import argparse
import json
import subprocess
import tempfile
from pathlib import Path


def main(exe):
    with tempfile.TemporaryDirectory() as work:
        db = Path(work) / "test"
        subprocess.run([exe, "init", db], check=True)
        commands = [
            {"op": "function", "name": "f", "source": "pub pure fn apply(n: Int) -> Int { n + 1 }"},
            {"op": "map", "function": "f", "columns": [[1, 2]]},
        ]
        data = [
            {"op": "write_once", "expected": 1, "id": 1, "commands": commands},
            {"op": "at", "version": 3},
            {"op": "head", "branch": 0},
        ]
        replies = subprocess.check_output(
            [exe, "agent-isolated", db, "0"], input="".join(json.dumps(r) + "\n" for r in data), text=True, timeout=15
        )
        hello, receipt, result, denied = map(json.loads, replies.splitlines())
        assert hello["branch"] == 1 and receipt["ok"][0] == 4
        assert result["ok"]["command"]["results"] == [2, 3] and "error" in denied
        assert json.loads(subprocess.check_output([exe, "run", db, '{"op":"cursor"}']))[0] == 0
        print("Isolated execution left the original history empty")


def check_large(exe):
    with tempfile.TemporaryDirectory() as work:
        db = Path(work) / "large"
        subprocess.run([exe, "init", db], check=True)
        commands = [{"op": "create_table", "table": "notes", "schema": {"columns": {"text": "text"}}}]
        head = 0
        for batch in range(20):
            commands.extend(
                {"op": "put", "table": "notes", "key": str(1000 * batch + i), "values": {"text": "x" * 30000}}
                for i in range(1000)
            )
            request = {"op": "write_once", "id": batch, "branch": 0, "expected": head, "commands": commands}
            head = json.loads(subprocess.check_output([exe, "run", db, "-"], input=json.dumps(request), text=True))[0]
            commands = []
        assert db.stat().st_size > 512 * 1024 * 1024
        op = {"op": "write_once", "expected": head + 1, "id": 44, "commands": [{"op": "buyer", "id": 4, "name": "Ada"}]}
        response = subprocess.check_output(
            [exe, "agent-isolated", db, str(head)], input=json.dumps(op) + "\n", text=True, timeout=180
        )
        hello, reply = map(json.loads, response.splitlines())
        assert hello["branch"] == head + 1 and reply["ok"][0] == head + 3
        assert json.loads(subprocess.check_output([exe, "run", db, '{"op":"head","branch":0}'])) == head
        print("Isolated writes work above 512 MiB and leave the source unchanged")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("exe", type=Path)
    parser.add_argument("--large", action="store_true")
    args = parser.parse_args()
    main(args.exe)
    if args.large:
        check_large(args.exe)
