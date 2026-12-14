"""Run untrusted Morrow in a disposable Linux namespace."""

import json
import subprocess
import sys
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


if __name__ == "__main__":
    main(sys.argv[1])
