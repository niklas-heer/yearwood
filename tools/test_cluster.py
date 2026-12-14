"""Exercise the release binary against two independent three-member etcd groups."""

import argparse
import concurrent.futures
import contextlib
import http.client
import json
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


def test(work, exe, east, west):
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
    tip = call(b, source)[0]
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
    result = call(b, resume)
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
    for path in (a, b, c, d):
        subprocess.run([exe, "verify", path], check=True)
    print("recovery, independent histories and full verification passed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("yearwood", type=Path)
    parser.add_argument("etcd", type=Path)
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
        test(Path(work), args.yearwood.resolve(), *groups)


if __name__ == "__main__":
    main()
