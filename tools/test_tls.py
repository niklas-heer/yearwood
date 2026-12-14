"""Check the real TLS listener, follower and commit client on loopback."""

import argparse
import contextlib
import hashlib
import json
import shutil
import socket
import ssl
import subprocess
import tempfile
from pathlib import Path

from test_cluster import certificates, identity, serve


@contextlib.contextmanager
def connection(path, address):
    ctx = ssl.create_default_context(cafile=path / "ca.crt")
    ctx.load_cert_chain(path / "agent.crt", path / "agent.key")
    with (
        socket.create_connection(("127.0.0.1", int(address.split(":")[1])), timeout=5) as raw,
        ctx.wrap_socket(raw, server_hostname="127.0.0.1") as sock,
        sock.makefile("rb") as stream,
    ):

        def request(op, **data):
            sock.sendall(json.dumps({"op": op, **data}).encode() + b"\n")
            return json.loads(stream.readline())

        yield request


def main(exe):
    with tempfile.TemporaryDirectory() as work:
        path = Path(work)
        certificates(path)
        server = identity(path, "node")
        client = identity(path, "agent")
        other = path / "untrusted"
        other.mkdir()
        certificates(other)
        invalid = identity(other, "agent")
        # Trust the server, present a certificate signed by a different CA.
        shutil.copy(path / "ca.crt", other / "agent" / "ca.crt")
        db, a, b = [path / name for name in ("source", "first", "second")]
        subprocess.run([exe, "init", db], check=True)
        for reader in [a, b]:
            subprocess.run([exe, "replica", reader], check=True)
        local = "127.0.0.1:0"
        with (
            serve(exe, server, "serve", db, local) as writer,
            serve(exe, server, "follow", a, local, writer) as first,
            serve(exe, server, "follow", b, local, writer) as second,
        ):
            with socket.create_connection(("127.0.0.1", int(writer.split(":")[1])), timeout=3) as raw:
                raw.sendall(b'{"op":"fork","from":0}\n')
                try:
                    assert b'"ok"' not in raw.recv(512)
                except ConnectionResetError:
                    pass
            payload = {"branch": 0, "expected": 0, "id": 1, "commands": [{"op": "buyer", "id": 9, "name": "Lee"}]}
            command = [exe, "commit", writer, first, second, json.dumps(payload)]
            result = subprocess.run(
                [*command[:-1], json.dumps({**payload, "id": 2})],
                env=invalid,
                check=False,
                capture_output=True,
                timeout=10,
            )
            assert result.returncode and not result.stdout
            response = json.loads(subprocess.check_output(command, env=client, timeout=10))
            assert response["cursor"][0] == 2
            assert response["confirmed_by"] in (first, second)
        for file in [db, a, b]:
            subprocess.run([exe, "verify", file], check=True)
        acl = path / "permissions.json"
        fingerprint = hashlib.sha256(ssl.PEM_cert_to_DER_cert((path / "agent.crt").read_text())).hexdigest()
        backup = hashlib.sha256(ssl.PEM_cert_to_DER_cert((path / "node.crt").read_text())).hexdigest()
        acl.write_text(
            json.dumps(
                {
                    backup: {"replicate": True},
                    fingerprint: {"branches": [0], "read": ["sales"], "write": ["sales"], "monitor": True},
                }
            )
        )
        setup = {
            "op": "write",
            "branch": 0,
            "commands": [{"op": "create_table", "table": "sales", "schema": {"columns": {"n": "integer"}}}],
        }
        subprocess.run([exe, "run", db, json.dumps(setup)], check=True, capture_output=True)
        with serve(exe, {**server, "YEARWOOD_ACL": str(acl)}, "serve", db, local) as address:
            archive = path / "backup"
            subprocess.run([exe, "snapshot", address, archive], env=server, check=True, capture_output=True, timeout=10)
            assert archive.stat().st_size > 0
            denied = subprocess.run(
                [exe, "snapshot", address, path / "denied"], env=client, check=False, capture_output=True, timeout=10
            )
            assert denied.returncode and not (path / "denied").exists()
            dest = path / "yearwood.prom"
            subprocess.run(
                ["python3", Path(__file__).with_name("metrics.py"), *address.split(":"), dest], env=client, check=True
            )
            assert "yearwood_up 1" in dest.read_text()
            with connection(path, address) as request:
                assert request("head", branch=0)["ok"] == 3
                cmd = {"op": "put", "table": "sales", "key": "a", "values": {"n": 1}}
                for forbidden in [dict(cmd, table="hidden"), {"op": "function", "name": "f", "source": "bad"}]:
                    assert (
                        "permission denied"
                        in request("write_once", branch=0, id=2, expected=3, commands=[cmd, forbidden])["error"]
                    )
                assert request("write_once", branch=0, id=2, expected=3, commands=[cmd])["ok"][0] == 5
                assert request("get", table="sales", version=5, key="a")["ok"]["command"]["values"] == {"n": 1}
                assert "error" in request("range", table="sales", version=5, join={"table": "hidden"})
                assert "error" in request("head", branch=1)
                assert "error" in request("at", version=1)
                assert request("metrics")["ok"]["errors_total"] == 6
                missing = request("schema", table="sales", version=0)
                assert "error" in missing and "permission denied" not in missing["error"]
        # A table grant should expose a computed result without revealing
        # the source argument or allowing access to the underlying decision.
        cell = {"table": "sales", "key": "a", "column": "n"}
        setup["commands"] = [
            {"op": "function", "name": "reduce", "source": "pub pure fn apply(n: Int) -> Int { n / 10 }"},
            {"op": "call", "call": {"function": "reduce", "args": [1234], "target": cell}},
        ]
        subprocess.run([exe, "run", db, json.dumps(setup)], check=True, capture_output=True)
        with (
            serve(exe, {**server, "YEARWOOD_ACL": str(acl)}, "serve", db, local) as address,
            connection(path, address) as request,
        ):
            projected = request("get", table="sales", version=7, key="a")["ok"]
            assert projected["command"] == {"op": "put", "key": "a", "table": "sales", "values": {"n": 123}}
            assert request("select", table="sales", version=7)["ok"]["rows"] == [projected]
        acl.write_text(json.dumps({backup: {"replicate": True}}))
        with serve(exe, {**server, "YEARWOOD_ACL": str(acl)}, "serve", db, local) as address:
            attempt = subprocess.run(
                [exe, "snapshot", address, path / "unknown"], env=client, check=False, capture_output=True, timeout=10
            )
            assert attempt.returncode and not (path / "unknown").exists()
        acl.write_text(json.dumps({fingerprint: {"unknown": True}}))
        failed = subprocess.run(
            [exe, "serve", db, local],
            env={**server, "YEARWOOD_ACL": str(acl)},
            capture_output=True,
            check=False,
            timeout=5,
        )
        assert failed.returncode and not failed.stdout
        print("Scoped table access and worker metrics passed")
        print("TLS peer authentication, replication and confirmed writes passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("yearwood", type=Path)
    main(parser.parse_args().yearwood.resolve())
