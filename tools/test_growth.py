"""Carry a single embedded history through agent replay, failover and live S3 recovery."""

import argparse
import contextlib
import json
import logging
import subprocess
import sys
import tempfile
from pathlib import Path

import boto3
from moto.server import ThreadedMotoServer
from test_cluster import Group, certificates, identity, serve


def check(work, exe, pricing, group, url):
    def run(*args, env=None):
        return subprocess.check_output([exe, *args], text=True, env=env, timeout=90).strip()

    source, report = work / "shop", work / "before.html"
    subprocess.run([pricing, source, "100001"], check=True, timeout=60)
    experiment = subprocess.check_output(
        [sys.executable, Path(__file__).with_name("reprice.py"), exe, source, report], text=True, timeout=60
    )
    summary = json.loads(experiment.splitlines()[-1])
    assert summary["totals"]["decreases"] == "61156899"
    print("Agent replayed 100,001 orders. The source branch stayed at version 127.", flush=True)

    certificates(work)
    service, client = identity(work, "node"), identity(work, "agent")
    store = boto3.client(
        "s3", endpoint_url=url, region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test"
    )
    for bucket in ("growth-live", "growth-backups"):
        store.create_bucket(Bucket=bucket)
    settings = group.config()
    settings["objects"] = {"bucket": "growth-live", "endpoint_url": url}
    config = work / "cluster.json"
    config.write_text(json.dumps({"directory": "east", "placement": ["east"], "shards": {"east": settings}}))
    tenant = "@store"
    placement = json.loads(run("cluster", config, tenant, source, '{"op":"placement"}'))
    scope = f"{placement['cluster_id']}/{tenant}"
    original = json.loads(run("run", source, '{"op":"cursor"}'))
    assert json.loads(run("cluster", config, tenant, source, '{"op":"seed"}')) == original
    a, b = work / "a", work / "b"
    for path in (a, b):
        run("replica", path)
    options = ["cluster-serve", config, tenant]
    local = "127.0.0.1:0"

    def ask(addresses, op):
        return json.loads(run("cluster-call", scope, addresses, json.dumps(op), env=client))

    write = {
        "op": "write_once",
        "branch": 0,
        "expected": summary["source"],
        "id": 88,
        "commands": [{"op": "buyer", "id": 900, "name": "Lin"}],
    }
    restored = work / "recovered"
    with serve(exe, service, *options, b, local) as second:
        with serve(exe, service, *options, a, local) as first:
            assert ask(first, {"op": "cursor"}) == original
            receipt = ask(first, write)
            assert receipt[0] == original[0] + 2
            group.stop(group.leader)
        group.ready()
        pair = first + "," + second
        assert ask(pair, write) == receipt
        assert ask(second, {"op": "cursor"}) == receipt
        print("Lost the first service and etcd leader. The other service returned the same receipt.", flush=True)
        args = ["--endpoint-url", url]
        catalog = work / "trusted"
        point = json.loads(run("s3", "protect", "--live", *args, second, "growth-backups", catalog, env=client))
        assert ask(second, {"op": "fork", "from": 1, "id": 17}) == receipt[0] + 1
        assert json.loads(run("s3", "recover", *args, "growth-backups", catalog, restored)) == point
    run("verify", restored)
    assert json.loads(run("run", restored, '{"op":"cursor"}')) == receipt
    assert json.loads(run("run", restored, json.dumps(write))) == receipt
    after = work / "after.html"
    meta = json.loads(run("refunds", restored, str(summary["checkpoint"]), "price", "0", after))
    assert meta == summary and report.read_bytes() == after.read_bytes()
    print("The restored cursor excludes a later fork. Every customer and refund matched byte for byte.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("yearwood", type=Path)
    parser.add_argument("pricing", type=Path)
    parser.add_argument("etcd", type=Path)
    args = parser.parse_args()
    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    with tempfile.TemporaryDirectory() as work, contextlib.ExitStack() as cleanup:
        group = Group(Path(work) / "cluster", args.etcd.resolve())
        cleanup.callback(group.close)
        for i in range(3):
            group.start(i)
        group.ready()
        server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
        server.start()
        cleanup.callback(server.stop)
        host, port = server.get_host_and_port()
        check(Path(work), args.yearwood.resolve(), args.pricing.resolve(), group, f"http://{host}:{port}")


if __name__ == "__main__":
    main()
