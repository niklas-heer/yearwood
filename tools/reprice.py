"""Run an agent pricing experiment on the history from examples/pricing.rs."""

import argparse
import json
import subprocess
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("yearwood", type=Path)
    parser.add_argument("database", type=Path)
    parser.add_argument("report", type=Path)
    parser.add_argument(
        "--resume", type=int, help="continue this replay branch after an interruption"
    )
    args = parser.parse_args()
    exe = args.yearwood.resolve()
    if args.report.exists():
        parser.error("choose a new report path")
    tip = json.loads(
        subprocess.check_output([exe, "run", args.database, '{"op":"head","branch":0}'])
    )
    mode = "agent-resume" if args.resume is not None else "agent"
    with subprocess.Popen(
        [exe, mode, args.database, str(args.resume if args.resume is not None else 1)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    ) as agent:

        def ask(**op):
            print(json.dumps(op), file=agent.stdin, flush=True)
            result = json.loads(agent.stdout.readline())
            if "error" in result:
                raise RuntimeError(result["error"])
            return result["ok"]

        hello = json.loads(agent.stdout.readline())
        rule = {
            "op": "function",
            "name": "price",
            "source": (
                "pub pure fn apply(customer: Int, cents: Int, units: Int, day: Int) -> Int "
                "{ if units >= 3 { cents - cents / 10 } else { cents } }"
            ),
        }
        if args.resume is None:
            progress = ask(op="start_replay", tip=tip, replacement=rule)
            print(json.dumps(progress), flush=True)
        else:
            progress = ask(op="at", version=hello["head"])["command"]
            if ask(op="at", version=hello["branch"] + 1)["command"] != rule:
                raise RuntimeError("unexpected pricing function")
            if (
                progress["tip"] != tip
                or hello["from"] != 1
                or progress["replace"] != "price"
            ):
                raise RuntimeError(
                    "expected a pricing replay of the current original history"
                )
        while progress["through"] < tip:
            progress = ask(op="resume_replay", limit=40)
        checkpoint = ask(op="head")
        print(json.dumps(ask(op="impact", checkpoint=checkpoint, limit=1)), flush=True)
        agent.stdin.close()
        if agent.wait():
            raise RuntimeError("agent failed")
    if (
        json.loads(
            subprocess.check_output(
                [exe, "run", args.database, '{"op":"head","branch":0}']
            )
        )
        != tip
    ):
        raise RuntimeError("source head changed")
    subprocess.run(
        [exe, "refunds", args.database, str(checkpoint), "price", "0", args.report],
        check=True,
    )


if __name__ == "__main__":
    main()
