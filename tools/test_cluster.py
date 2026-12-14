"""Exercise the release binary against two independent three-member etcd groups."""

import argparse
import concurrent.futures
import contextlib
import hashlib
import http.client
import json
import os
import shutil
import socket
import ssl
import subprocess
import tempfile
import time
from pathlib import Path


def certificates(path):
    def openssl(*args):
        subprocess.run(["openssl", *args], cwd=path, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)

    for name in ["ca", "node", "agent"]:
        args = [
            "-new",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-nodes",
            "-keyout",
            f"{name}.key",
            "-subj",
            f"/CN={name}",
        ]
        if name == "ca":
            openssl(
                "req",
                *args,
                "-x509",
                "-days",
                "1",
                "-out",
                "ca.crt",
                "-addext",
                "basicConstraints=critical,CA:TRUE",
                "-addext",
                "keyUsage=critical,keyCertSign,cRLSign",
                "-addext",
                "subjectKeyIdentifier=hash",
            )
        else:
            openssl("req", *args, "-out", f"{name}.csr", "-addext", "subjectAltName=IP:127.0.0.1")
            openssl(
                "x509",
                "-req",
                "-in",
                f"{name}.csr",
                "-CA",
                "ca.crt",
                "-CAkey",
                "ca.key",
                "-CAcreateserial",
                "-days",
                "1",
                "-copy_extensions",
                "copy",
                "-out",
                f"{name}.crt",
            )


def identity(path, name):
    directory = path / name
    directory.mkdir()
    for src, dest in [("ca.crt", "ca.crt"), (f"{name}.crt", "identity.crt"), (f"{name}.key", "identity.key")]:
        shutil.copy(path / src, directory / dest)
    return {**os.environ, "YEARWOOD_TLS_DIR": str(directory)}


@contextlib.contextmanager
def serve(exe, env, *args):
    with subprocess.Popen([exe, *args], env=env, stdout=subprocess.PIPE, text=True) as process:
        try:
            address = process.stdout.readline().strip()
            if not address:
                raise RuntimeError("no listening address")
            yield address
        finally:
            process.kill()


def ports(count):
    with contextlib.ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(count)]
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]


class Group:
    def __init__(self, path, exe):
        self.path = path
        self.exe = exe
        self.nodes = {}
        self.path.mkdir()
        certificates(path)
        self.tls = ssl.create_default_context(cafile=str(path / "ca.crt"))
        self.tls.load_cert_chain(path / "agent.crt", path / "agent.key")
        self.ports = ports(6)
        self.clients = [f"https://127.0.0.1:{port}" for port in self.ports[:3]]
        self.peers = [f"https://127.0.0.1:{port}" for port in self.ports[3:]]

    def start(self, i):
        args = [
            self.exe,
            "--name",
            f"n{i}",
            "--data-dir",
            f"member{i}",
            "--initial-cluster",
            ",".join(f"n{k}={url}" for k, url in enumerate(self.peers)),
            "--initial-cluster-token",
            self.path.name,
            "--listen-client-urls",
            self.clients[i],
            "--advertise-client-urls",
            self.clients[i],
            "--listen-peer-urls",
            self.peers[i],
            "--initial-advertise-peer-urls",
            self.peers[i],
            "--log-level",
            "error",
            "--snapshot-count",
            "1000",
        ]
        for prefix in ("--", "--peer-"):
            args.extend(
                [
                    prefix + "cert-file",
                    "node.crt",
                    prefix + "key-file",
                    "node.key",
                    prefix + "trusted-ca-file",
                    "ca.crt",
                    prefix + "client-cert-auth=true",
                ]
            )
        self.nodes[i] = subprocess.Popen(args, cwd=self.path, stdout=subprocess.DEVNULL)

    def stop(self, i):
        process = self.nodes.pop(i)
        process.kill()
        process.wait()

    def close(self):
        for i in list(self.nodes):
            self.stop(i)

    def ready(self):
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            for i, process in self.nodes.items():
                if process.poll() is not None:
                    raise RuntimeError("etcd stopped during startup")
                conn = http.client.HTTPSConnection("127.0.0.1", self.ports[i], context=self.tls, timeout=1)
                try:
                    conn.request("POST", "/v3/maintenance/status", b"{}", {"Content-Type": "application/json"})
                    r = json.loads(conn.getresponse().read())
                    if r.get("leader") and r["leader"] == r["header"]["member_id"]:
                        self.leader = i
                        self.cluster_id = r["header"]["cluster_id"]
                        return
                except ssl.SSLCertVerificationError:
                    raise
                except (OSError, http.client.HTTPException):
                    pass
                finally:
                    conn.close()
            time.sleep(0.1)
        raise TimeoutError("no leader")

    def config(self):
        return {
            "cluster_id": self.cluster_id,
            "endpoints": [self.clients[self.leader]] + [e for i, e in enumerate(self.clients) if i != self.leader],
            "ca": str(self.path / "ca.crt"),
            "cert": str(self.path / "agent.crt"),
            "key": str(self.path / "agent.key"),
        }


def test(work, exe, east, west, objects):
    config = work / "config.json"
    config.write_text(json.dumps({"shards": {"east": east.config(), "west": west.config()}}))
    a, b, c, d, seed = [work / name for name in ["a", "b", "c", "d", "source"]]
    for path in (a, b, c, d):
        subprocess.run([exe, "replica", path], check=True)
    subprocess.run([exe, "init", seed], check=True)
    subprocess.run(
        [exe, "run", seed, '{"op":"write","branch":0,"commands":[{"op":"buyer","id":0,"name":"Seed"}]}'],
        check=True,
        capture_output=True,
    )

    def call(path, op, shard="east", settings=config, fail=False):
        out = subprocess.run(
            [exe, "cluster", settings, shard, path, json.dumps(op)],
            check=False,
            capture_output=True,
            timeout=30,
            text=True,
        )
        if fail:
            assert out.returncode and not out.stdout, out
            return out.stderr
        if out.returncode:
            raise RuntimeError(out.stderr)
        return json.loads(out.stdout)

    def batch(i, expected):
        return {
            "op": "write_once",
            "branch": 0,
            "id": i,
            "expected": expected,
            "commands": [{"op": "buyer", "id": i, "name": "Lee"}],
        }

    head = {"op": "head", "branch": 0}
    assert call(seed, {"op": "seed"})[0] == 1
    assert call(seed, {"op": "seed"})[0] == 1
    assert call(a, head) == 1
    assert call(c, head, "west") == 0
    bad = work / "wrong.json"
    bad.write_text(
        json.dumps(
            {
                "shards": {
                    "east": {**east.config(), "key": str(west.path / "agent.key"), "cert": str(west.path / "agent.crt")}
                }
            }
        )
    )
    call(b, batch(1, 1), settings=bad, fail=True)
    assert call(b, head) == 1
    bad.write_text(json.dumps({"shards": {"east": {**east.config(), "cluster_id": "0"}}}))
    assert "unexpected etcd cluster" in call(b, batch(1, 1), settings=bad, fail=True)
    print("seed, certificate refusal and cluster identity passed", flush=True)

    def compete(args):
        path, i = args
        try:
            return i, call(path, batch(i, 1))
        except RuntimeError as err:
            if "expected head 1, found 3" not in str(err):
                raise
            return i, None

    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        results = list(pool.map(compete, [(a, 1), (b, 2)]))
    [(winner, cursor)] = [(i, c) for i, c in results if c is not None]
    assert cursor[0] == 3
    assert call(a, head) == call(b, head) == 3
    assert call(b, batch(winner, 1)) == cursor
    print("competing writers and idempotent retry passed", flush=True)
    fork = {"op": "fork", "id": 44, "from": 1}
    branch = call(a, fork)
    assert branch == 4
    assert "branch ID conflict" in call(b, {**fork, "from": 0}, fail=True)
    source = {
        "op": "write_once",
        "branch": branch,
        "expected": branch,
        "id": 2,
        "commands": [
            {"op": "function", "name": "price", "source": "pub pure fn apply(total: Int) -> Int { total }"},
            {"op": "map", "function": "price", "columns": [[101, 202, 303]]},
        ],
    }
    cut = call(b, source)[0]
    tip = call(b, {**source, "expected": cut, "id": 3, "commands": source["commands"][1:]})[0]
    start = {
        "op": "start_replay",
        "from": branch,
        "tip": tip,
        "id": 45,
        "replacement": {
            "op": "function",
            "name": "price",
            "source": "pub pure fn apply(total: Int) -> Int { total - 10 }",
        },
    }
    p = call(a, start)
    dead = east.leader
    east.stop(dead)
    east.ready()
    assert call(d, fork) == branch and call(b, start) == p
    resume = {"op": "resume_replay", "branch": p["branch"]}
    first_page = {**resume, "id": 46, "limit": 1}
    page = call(b, first_page)
    assert page["through"] == cut
    result = call(b, resume)
    assert call(d, first_page) == page
    assert "branch ID conflict" in call(d, {**first_page, "limit": 2}, fail=True)
    assert result["through"] == tip and call(d, resume) == result
    impact = call(a, {"op": "impact", "checkpoint": result["version"]})
    assert impact["totals"]["price"]["decreases"] == "30"
    assert call(b, {"op": "head", "branch": branch}) == tip
    print("distributed fork, replay, failover receipts and impact passed", flush=True)
    after = result["version"] + 2
    assert call(a, batch(3, 3))[0] == after
    assert call(d, batch(winner, 1)) == cursor
    assert call(d, head) == after
    print("leader loss, replica rebuild and retry passed", flush=True)
    second = east.leader
    east.stop(second)
    call(a, batch(4, after), fail=True)
    assert call(c, batch(8, 0), "west")[0] == 2
    print("lost quorum refused writes, independent shard accepted writes", flush=True)
    east.start(second)
    east.start(dead)
    east.ready()
    assert call(b, head) == after
    assert call(b, batch(4, after))[0] == after + 2
    assert call(a, head) == after + 2
    assert call(c, head, "west") == 2
    # The first commit originated in an embedded file. Repartition a
    # page, append to the new placement, then continue from another client.
    config.write_text(
        json.dumps({"placement": ["east", "west"], "shards": {"east": east.config(), "west": west.config()}})
    )
    split = {"op": "repartition", "buckets": 2, "limit": 1}
    wrong = json.loads(config.read_text())
    wrong["shards"]["west"]["cluster_id"] = "1"
    bad.write_text(json.dumps(wrong))
    assert "unexpected etcd cluster" in call(a, split, settings=bad, fail=True)
    initial = call(a, split)
    assert not initial["ready"] and initial["through"] == 1
    assert {g["group"] for g in initial["home"]["buckets"]} == {"east", "west"}
    image = call(a, {"op": "checkpoint"})
    assert image["cursor"][0] == initial["end"]
    later = call(a, {"op": "fork", "id": 9999, "from": 1})
    assert later > initial["end"]
    final = call(b, {**split, "limit": 1024})
    assert final["ready"] and final["end"] == initial["end"]
    assert call(b, split)["copied"] == 0
    rebuilt = work / "rebuilt"
    started = call(rebuilt, {"op": "bootstrap"})
    assert started["checkpoint"] == image["cursor"] and started["cursor"][0] == later
    call(rebuilt, {"op": "bootstrap"}, fail=True)
    assert call(rebuilt, {"op": "fork", "id": 9999, "from": 1}) == later
    assert call(rebuilt, batch(winner, 1)) == cursor
    assert call(rebuilt, {"op": "cursor"}) == call(a, {"op": "cursor"})
    subprocess.run([exe, "verify", rebuilt], check=True)
    print("Seeded history, new fork during redistribution and cold reconstruction passed", flush=True)
    recovered = work / "recovered"
    subprocess.run([exe, "replica", recovered], check=True)
    backup = work / "coordinated"
    checksum = subprocess.check_output([exe, "cluster-backup", config, "east", backup], timeout=30, text=True).strip()
    restore_config = work / "restore-config"
    restore_config.write_text(
        json.dumps(
            {"directory": "east", "placement": ["west"], "shards": {"east": east.config(), "west": west.config()}}
        )
    )
    subprocess.run([exe, "cluster-restore", restore_config, "@recovered", backup, checksum], check=True, timeout=30)

    def restored(q):
        return call(recovered, q, "@recovered", restore_config)

    assert restored(fork) == branch and restored(start) == p and restored(head) == after + 2
    assert restored(first_page) == page
    assert restored(batch(winner, 1)) == cursor
    assert restored({"op": "repartition", "buckets": 2})["ready"]
    assert restored(batch(1000, after + 2))[0] == later + 2
    assert call(b, head) == after + 2
    print("Coordinated restore into a fresh tenant and durable branch IDs passed", flush=True)
    routing = {"directory": "east", "placement": ["east"], "shards": {"east": east.config(), "west": west.config()}}
    config.write_text(json.dumps(routing))
    one, two, three = [work / n for n in ("one", "two", "three")]
    for path in (one, two, three):
        subprocess.run([exe, "replica", path], check=True)
    placement = {"op": "placement"}
    assert "allocate this tenant" in call(one, head, "@one", fail=True)
    assert call(one, placement, "@one")["shard"] == "east"
    assert call(one, batch(1, 0), "@one")[0] == 2
    routing["placement"] = ["west"]
    config.write_text(json.dumps(routing))
    assert call(one, placement, "@one")["shard"] == "east"
    assert call(one, head, "@one") == 2
    assert call(two, placement, "@two")["shard"] == "west"
    assert call(two, head, "@two") == 0
    assert call(two, batch(2, 0), "@two")[0] == 2
    assert call(three, placement, "@three")["shard"] == "west"
    assert call(three, head, "@three") == 0
    routing["shards"]["west"]["cluster_id"] = "1"
    config.write_text(json.dumps(routing))
    assert "placement conflicts" in call(two, head, "@two", fail=True)
    print("stable tenant placement, isolation and cluster replacement refusal passed", flush=True)
    check_gateways(work, exe, east)
    if objects:
        check_objects(work, exe, east, call)
    for path in (a, b, c, d, one, two, three):
        subprocess.run([exe, "verify", path], check=True)
    print("recovery, independent histories and full verification passed")


def check_gateways(work, exe, group):
    service = work / "service"
    service.mkdir()
    certificates(service)
    server = identity(service, "node")
    client = identity(service, "agent")
    config = service / "config.json"
    config.write_text(json.dumps({"shards": {"edge": group.config()}}))
    a, b = [service / name for name in ("a", "b")]
    for path in (a, b):
        subprocess.run([exe, "replica", path], check=True)
    args = ["cluster-serve", config, "edge"]
    scope = f"{group.cluster_id}/edge"
    local = "127.0.0.1:0"
    plain = subprocess.run(
        [exe, *args, a, local],
        env={k: v for k, v in os.environ.items() if k != "YEARWOOD_TLS_DIR"},
        timeout=5,
        capture_output=True,
        check=False,
    )
    assert plain.returncode and not plain.stdout

    def request(endpoints, body, expected=scope, fail=False):
        result = subprocess.run(
            [exe, "cluster-call", expected, endpoints, json.dumps(body)],
            env=client,
            capture_output=True,
            timeout=15,
            check=False,
        )
        if fail:
            assert result.returncode and not result.stdout
            return result.stderr
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    write = {
        "op": "write_once",
        "branch": 0,
        "expected": 0,
        "id": 5,
        "commands": [{"op": "buyer", "id": 9, "name": "Ada"}],
    }
    with serve(exe, server, *args, b, local) as second:
        with serve(exe, server, *args, a, local) as first:
            endpoints = first + "," + second
            assert b"expected cluster scope" in request(endpoints, write, scope + "x", True)
            assert request(first, {"op": "head", "branch": 0}) == 0
            assert b"operator operation" in request(first, {"op": "seed"}, fail=True)
            assert b"operator operation" in request(first, {"op": "repartition", "buckets": 2}, fail=True)
            receipt = request(first, write)
            assert receipt[0] == 2
        # The first endpoint is now dead. The other replica must catch up
        # before acknowledging the original ID or accepting a new edit.
        assert request(endpoints, write) == receipt
        assert request(endpoints, {"op": "fork", "from": 2, "id": 1}) == 3
        archive = service / "backup"
        subprocess.run([exe, "snapshot", second, archive], env=client, check=True, stdout=subprocess.PIPE)
        copy = service / "copy"
        subprocess.run([exe, "restore", archive, copy], check=True)
        assert subprocess.check_output([exe, "run", copy, '{"op":"head","branch":3}']).strip() == b"3"
        with serve(exe, server, *args, a, local) as restarted:
            assert request(restarted, {"op": "head", "branch": 3}) == 3
        # Authorize against the requested version, even when it first
        # arrives on another gateway. A later fork is outside this grant.
        acl = service / "access.json"
        fingerprint = hashlib.sha256(ssl.PEM_cert_to_DER_cert((service / "agent.crt").read_text())).hexdigest()
        acl.write_text(json.dumps({fingerprint: {"branches": [0], "read": ["sales"]}}))
        with serve(exe, {**server, "YEARWOOD_ACL": str(acl)}, *args, a, local) as limited:
            schema = {"columns": {"n": "integer"}}
            create = {"op": "create_table", "table": "sales", "schema": schema}
            assert request(second, {**write, "id": 6, "expected": 2, "commands": [create]})[0] == 5
            historical = {"op": "schema", "table": "sales", "version": 5}
            assert request(limited, historical)["columns"] == schema["columns"]
            assert request(second, {"op": "fork", "from": 5, "id": 2}) == 6
            assert b"permission denied" in request(limited, {**historical, "version": 6}, fail=True)
            group.stop(0)
            group.stop(1)
            assert request(limited, historical)["columns"] == schema["columns"]
            group.start(0)
            group.start(1)
            group.ready()
    print("mutual TLS, scope refusal, endpoint loss, confirmed retry, online backup and restart passed", flush=True)


def check_objects(work, exe, group, call):
    import logging

    import boto3
    from moto.server import ThreadedMotoServer

    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    try:
        host, port = server.get_host_and_port()
        url = f"http://{host}:{port}"
        bucket = "cluster-objects"
        client = boto3.client(
            "s3", endpoint_url=url, region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test"
        )
        client.create_bucket(Bucket=bucket)
        config = work / "objects.json"
        inline = work / "inline.json"
        inline.write_text(json.dumps({"shards": {"big": group.config()}}))
        config.write_text(
            json.dumps({"shards": {"big": {**group.config(), "objects": {"bucket": bucket, "endpoint_url": url}}}})
        )
        seed, reader, other = [work / name for name in ("seed-large", "restore-large", "second-large")]
        subprocess.run([exe, "init", seed], check=True)
        for file in (reader, other):
            subprocess.run([exe, "replica", file], check=True)
        commands = [
            {
                "op": "function",
                "name": "price",
                "source": "pub pure fn apply(total: Int) -> Int { 100000000000000000 + total }",
            }
        ]
        commands.extend([{"op": "map", "function": "price", "columns": [[1] * 800]}] * 64)
        body = json.dumps({"op": "write", "branch": 0, "commands": commands}, separators=(",", ":"))
        subprocess.run([exe, "run", seed, body], check=True, stdout=subprocess.DEVNULL)
        assert "768 KiB" in call(seed, {"op": "seed"}, "big", inline, fail=True)
        assert call(seed, {"op": "seed"}, "big", config)[0] == 65
        [blob] = client.list_objects_v2(Bucket=bucket)["Contents"]
        assert blob["Size"] > 768 * 1024
        key = blob["Key"]
        original = client.get_object(Bucket=bucket, Key=key)["Body"].read()
        client.put_object(Bucket=bucket, Key=key, Body=original[:-1] + b"!")
        head = {"op": "head", "branch": 0}
        assert "damaged commit object" in call(reader, head, "big", config, fail=True)
        client.delete_object(Bucket=bucket, Key=key)
        call(reader, head, "big", config, fail=True)
        assert subprocess.check_output([exe, "run", reader, json.dumps(head)]).strip() == b"0"
        client.put_object(Bucket=bucket, Key=key, Body=original)
        assert call(reader, head, "big", config) == 65
        start = {
            "op": "start_replay",
            "from": 0,
            "tip": 65,
            "id": 2,
            "replacement": {
                "op": "function",
                "name": "price",
                "source": "pub pure fn apply(total: Int) -> Int { 100000000000000001 + total }",
            },
        }
        p = call(reader, start, "big", config)
        end = call(reader, {"op": "resume_replay", "branch": p["branch"]}, "big", config)
        result = call(other, {"op": "impact", "checkpoint": end["version"], "limit": 1}, "big", config)
        assert result["totals"]["price"]["changed"] == 51200 and result["totals"]["price"]["increases"] == "51200"
        for file in (reader, other):
            subprocess.run([exe, "verify", file], check=True)
        # Extend this history with a single commit larger than a transport part.
        commands = [{"op": "create_table", "table": "notes", "schema": {"columns": {"text": "text"}}}]
        commands.extend(
            {"op": "put", "table": "notes", "key": str(i), "values": {"text": "x" * 30000}} for i in range(300)
        )
        write = {"op": "write_once", "branch": 0, "expected": 65, "commands": commands, "id": 900}
        receipt = json.loads(
            subprocess.check_output(
                [exe, "cluster", config, "big", reader, "-"], input=json.dumps(write), text=True, timeout=30
            )
        )
        assert receipt[0] > 300
        assert call(other, head, "big", config) == receipt[0]
        settings = json.loads(config.read_text())
        settings["placement"] = ["big"]
        config.write_text(json.dumps(settings))
        split = {"op": "repartition", "buckets": 2}
        assert call(reader, split, "big", config)["ready"]
        # The coordinated backup must reconstruct the >8 MiB commit from
        # row groups before the source bucket is emptied.
        client.create_bucket(Bucket="backups")
        opts = ["--cluster-config", config, "--endpoint-url", url]
        manifest = subprocess.check_output(
            [exe, "s3", "backup", *opts, "big", "backups", "complete"], timeout=60, text=True
        ).strip()
        for obj in client.list_objects_v2(Bucket=bucket)["Contents"]:
            client.delete_object(Bucket=bucket, Key=obj["Key"])
        settings = json.loads(config.read_text())
        settings["shards"]["again"] = settings["shards"]["big"]
        config.write_text(json.dumps(settings))
        subprocess.run(
            [exe, "s3", "restore", *opts, "--manifest-sha256", manifest, "backups", "complete", "again"],
            check=True,
            timeout=60,
        )
        cold = work / "cold"
        subprocess.run([exe, "replica", cold], check=True)
        assert call(cold, head, "again", config) == receipt[0]
        assert call(cold, {"op": "at", "version": receipt[0] - 1}, "again", config)["command"] == commands[-1]
        assert call(cold, start, "again", config) == p
        assert call(cold, {"op": "impact", "checkpoint": end["version"], "limit": 1}, "again", config) == result
        print("Recovered large objects and coordinator receipts from a separate bucket")

        print("large commits, damaged and missing objects, repair and remote replay passed")
    finally:
        server.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("yearwood", type=Path)
    parser.add_argument("etcd", type=Path)
    parser.add_argument("--objects", action="store_true", help="also run the Moto object-store test")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as work, contextlib.ExitStack() as stack:
        groups = []
        for name in ("east", "west"):
            group = Group(Path(work) / name, args.etcd.resolve())
            stack.callback(group.close)
            for i in range(3):
                group.start(i)
            group.ready()
            groups.append(group)
        test(Path(work), args.yearwood.resolve(), *groups, args.objects)


if __name__ == "__main__":
    main()
