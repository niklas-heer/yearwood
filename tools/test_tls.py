"""Check the real TLS listener, follower and commit client on loopback."""

import argparse
import contextlib
import json
import os
import shutil
import socket
import subprocess
import tempfile
from pathlib import Path

from test_cluster import certificates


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
        print("TLS peer authentication, replication and confirmed writes passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("yearwood", type=Path)
    main(parser.parse_args().yearwood.resolve())
