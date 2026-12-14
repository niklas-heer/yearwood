"""Run tools/s3.py against a loopback Moto server over real HTTP.

A stub stands in for the yearwood executable: `export` copies the database
and `restore` copies the archive, both refusing to overwrite. See docs/s3.md
for the command that runs these tests.
"""

import contextlib
import hashlib
import io
import json
import logging
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import boto3
import s3 as transport
from moto import mock_aws
from moto.server import ThreadedMotoServer

SCRIPT = Path(__file__).with_name("s3.py")
EXE = Path(os.environ.get("YEARWOOD_TEST_EXE", "target/debug/yearwood")).resolve()
BUCKET = "backups"
STUB = """\
import shutil, sys
command, source, target = sys.argv[1:]
with open(source, "rb") as src, open(target, "xb") as dst:
    shutil.copyfileobj(src, dst)
"""


class S3Transport(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.env = dict(
            os.environ,
            AWS_ACCESS_KEY_ID="test",
            AWS_SECRET_ACCESS_KEY="test",
            AWS_DEFAULT_REGION="us-east-1",
            AWS_CONFIG_FILE=os.devnull,
            AWS_SHARED_CREDENTIALS_FILE=os.devnull,
        )
        os.environ.update({k: cls.env[k] for k in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_DEFAULT_REGION")})
        logging.getLogger("werkzeug").setLevel(logging.ERROR)
        cls.server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
        cls.server.start()
        host, port = cls.server.get_host_and_port()
        cls.endpoint = f"http://{host}:{port}"

    @classmethod
    def tearDownClass(cls):
        cls.server.stop()

    def setUp(self):
        self.s3 = boto3.client("s3", endpoint_url=self.endpoint, region_name="us-east-1")
        self.s3.create_bucket(Bucket=BUCKET)
        self.addCleanup(self.empty_bucket)
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.work = Path(work.name)
        self.stub = self.work / "yearwood"
        self.stub.write_text(f"#!{sys.executable}\n{STUB}")
        self.stub.chmod(0o700)
        self.db = self.work / "show.db"
        self.db.write_bytes(b"synthetic history\n" * 1000)

    def empty_bucket(self):
        for item in self.s3.list_objects_v2(Bucket=BUCKET).get("Contents", []):
            self.s3.delete_object(Bucket=BUCKET, Key=item["Key"])
        self.s3.delete_bucket(Bucket=BUCKET)

    def run_tool(self, *args, endpoint=None):
        return subprocess.run(
            [sys.executable, SCRIPT, self.stub, *args[:1], "--endpoint-url", endpoint or self.endpoint, *args[1:]],
            check=False,
            env=self.env,
            capture_output=True,
            text=True,
        )

    def backup(self, name="nightly", db=None):
        result = self.run_tool("backup", db or self.db, BUCKET, name)
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout.strip()

    def restore(self, digest, name="nightly", target="restored.db"):
        return self.run_tool("restore", "--manifest-sha256", digest, BUCKET, name, self.work / target)

    def keys(self):
        return sorted(item["Key"] for item in self.s3.list_objects_v2(Bucket=BUCKET).get("Contents", []))

    def manifest(self, name="nightly"):
        return self.s3.get_object(Bucket=BUCKET, Key=f"manifests/{name}.json")["Body"].read()

    def assert_failed(self, result, message, target="restored.db"):
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(message, result.stderr)
        self.assertFalse((self.work / target).exists())

    def test_recover_skips_damaged_points_and_never_replaces(self):
        catalog = self.work / "trusted"
        original = self.db.read_bytes()
        first = self.run_tool("protect", self.db, BUCKET, catalog)
        self.assertEqual(first.returncode, 0, first.stderr)
        self.db.write_bytes(b"later")
        second = self.run_tool("protect", self.db, BUCKET, catalog)
        name = json.loads(second.stdout)["name"]
        self.s3.delete_object(Bucket=BUCKET, Key=f"manifests/{name}.json")
        target = self.work / "recovered"
        response = self.run_tool("recover", BUCKET, catalog, target)
        self.assertEqual(response.returncode, 0, response.stderr)
        self.assertEqual(json.loads(response.stdout), json.loads(first.stdout))
        self.assertIn("skipping", response.stderr)
        self.assertEqual(target.read_bytes(), original)
        self.assertNotEqual(self.run_tool("recover", BUCKET, catalog, target).returncode, 0)
        self.assertEqual(target.read_bytes(), original)

    def test_multiple_parts(self):
        data = b"x" * (8 * 1024 * 1024) + b"tail"
        self.db.write_bytes(data)
        digest = self.backup()
        self.assertEqual(len(json.loads(self.manifest())["archive"]["parts"]), 2)
        result = self.restore(digest)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual((self.work / "restored.db").read_bytes(), data)

    def test_cli_history(self):
        exe = EXE
        source = self.work / "shop"
        dest = self.work / "copy"

        def run(*args):
            return subprocess.check_output([exe, *args], env=self.env, text=True).strip()

        run("init", source)
        commands = [
            {"op": "show", "id": 1, "title": "Night", "capacity": 3},
            {"op": "buyer", "id": 1, "name": "Ada"},
            {"op": "book", "show": 1, "buyer": 1, "id": 1, "quantity": 1},
        ]
        run("run", source, json.dumps({"op": "write", "branch": 0, "commands": commands}))
        run("run", source, '{"op":"fork","from":3}')
        schema = {"columns": {"buyer": "integer"}, "indexes": ["buyer"]}
        commands = [
            {"op": "create_table", "table": "orders", "schema": schema},
            {"op": "put", "table": "orders", "key": "a", "values": {"buyer": 1}},
        ]
        batch = json.dumps({"op": "write_once", "branch": 4, "expected": 4, "id": 8, "commands": commands})
        cursor = run("run", source, batch)
        digest = run("s3", "backup", "--endpoint-url", self.endpoint, source, BUCKET, "shop")
        run("s3", "restore", "--endpoint-url", self.endpoint, "--manifest-sha256", digest, BUCKET, "shop", dest)
        run("verify", dest)
        query = '{"op":"receipt","version":4,"id":1}'
        self.assertEqual(run("run", dest, query), run("run", source, query))
        self.assertEqual(run("run", dest, batch), cursor)
        select = {"op": "select", "version": 7, "table": "orders", "filter": {"column": "buyer", "value": 1}}
        page = json.loads(run("run", dest, json.dumps(select)))
        self.assertEqual([row["command"] for row in page["rows"]], [commands[1]])
        self.assertEqual(run("run", dest, '{"op":"head","branch":4}'), "7")

    def test_live_writer_backup(self):
        exe = EXE
        source = self.work / "source"
        copy = self.work / "copy"

        def run(*args):
            return subprocess.check_output([exe, *args], text=True, env=self.env, timeout=20).strip()

        run("init", source)
        run("run", source, '{"op":"fork","from":0}')
        with subprocess.Popen(
            [exe, "serve", source, "127.0.0.1:0"], stdout=subprocess.PIPE, text=True, env=self.env
        ) as server:
            try:
                address = server.stdout.readline().strip()
                digest = run("s3", "backup", "--live", "--endpoint-url", self.endpoint, address, BUCKET, "live")
                run("s3", "restore", "--endpoint-url", self.endpoint, "--manifest-sha256", digest, BUCKET, "live", copy)
                self.assertEqual(run("run", copy, '{"op":"head","branch":1}'), "1")
                self.assertIsNone(server.poll())
            finally:
                server.kill()

    def test_round_trip_restores_identical_bytes(self):
        digest = self.backup()
        blob = hashlib.sha256(self.db.read_bytes()).hexdigest()
        self.assertEqual(self.keys(), [f"blobs/sha256/{blob}", "manifests/nightly.json"])
        self.assertEqual(hashlib.sha256(self.manifest()).hexdigest(), digest)
        self.assertEqual(json.loads(self.manifest())["archive"]["size"], self.db.stat().st_size)

        result = self.restore(digest)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, "")
        self.assertEqual((self.work / "restored.db").read_bytes(), self.db.read_bytes())

    def test_backups_share_content_but_names_are_never_replaced(self):
        digest = self.backup()
        before = self.manifest()
        self.assertEqual(self.backup("weekly"), digest)
        self.assertEqual(len(self.keys()), 3)

        other = self.work / "other.db"
        other.write_bytes(b"different synthetic history\n")
        result = self.run_tool("backup", other, BUCKET, "nightly")
        self.assertEqual(result.returncode, 1)
        self.assertIn("already exists", result.stderr)
        self.assertEqual(self.manifest(), before)

    def test_corrupt_existing_blob_blocks_manifest(self):
        blob = hashlib.sha256(self.db.read_bytes()).hexdigest()
        self.s3.put_object(Bucket=BUCKET, Key=f"blobs/sha256/{blob}", Body=b"not the archive")
        result = self.run_tool("backup", self.db, BUCKET, "nightly")
        self.assertEqual(result.returncode, 1)
        self.assertIn("does not match", result.stderr)
        self.assertEqual(self.keys(), [f"blobs/sha256/{blob}"])

    def test_restore_rejects_replaced_manifest(self):
        digest = self.backup()
        other = self.work / "other.db"
        other.write_bytes(b"different synthetic history\n")
        self.backup("other", other)
        self.s3.put_object(Bucket=BUCKET, Key="manifests/nightly.json", Body=self.manifest("other"))
        self.assert_failed(self.restore(digest), "expected " + digest)

    def test_restore_rejects_corrupt_blob(self):
        digest = self.backup()
        key = "blobs/sha256/" + json.loads(self.manifest())["archive"]["parts"][0]
        damaged = bytearray(self.db.read_bytes())
        damaged[100] ^= 1
        self.s3.put_object(Bucket=BUCKET, Key=key, Body=bytes(damaged))
        self.assert_failed(self.restore(digest), "does not match")

        self.s3.put_object(Bucket=BUCKET, Key=key, Body=self.db.read_bytes() + b"x")
        self.assert_failed(self.restore(digest), "larger than expected")

    def test_restore_rejects_missing_objects(self):
        digest = self.backup()
        self.s3.delete_object(Bucket=BUCKET, Key="blobs/sha256/" + json.loads(self.manifest())["archive"]["parts"][0])
        self.assert_failed(self.restore(digest), "is missing")
        self.assert_failed(self.restore(digest, name="absent"), "manifests/absent.json is missing")

    def test_restore_never_overwrites(self):
        digest = self.backup()
        existing = self.work / "restored.db"
        existing.write_bytes(b"keep me")
        result = self.restore(digest)
        self.assertEqual(result.returncode, 1)
        self.assertIn("already exists", result.stderr)
        self.assertEqual(existing.read_bytes(), b"keep me")

    def test_rejects_remote_endpoint_and_bad_names(self):
        result = self.run_tool("backup", self.db, BUCKET, "nightly", endpoint="https://s3.amazonaws.com")
        self.assertEqual(result.returncode, 2)
        self.assertIn("127.0.0.1", result.stderr)
        result = self.run_tool("backup", self.db, BUCKET, "../escape")
        self.assertEqual(result.returncode, 2)
        self.assertEqual(self.keys(), [])


class RegionalTransport(unittest.TestCase):
    def test_regional_sdk_round_trip(self):
        with mock_aws(), tempfile.TemporaryDirectory() as work:
            self.work = Path(work)
            self.stub = self.work / "yearwood"
            self.stub.write_text(f"#!{sys.executable}\n{STUB}")
            self.stub.chmod(0o700)
            self.db = self.work / "example"
            self.db.write_bytes(b"sample")
            bucket = "regional-backup"
            transport.client(None, "us-east-1").create_bucket(Bucket=bucket)
            out = io.StringIO()
            args = ["--aws-region", "us-east-1"]
            with contextlib.redirect_stdout(out):
                self.assertEqual(transport.main([self.stub, "backup", *args, str(self.db), bucket, "shop"]), 0)
            target = self.work / "restored"
            self.assertEqual(
                transport.main(
                    [
                        self.stub,
                        "restore",
                        *args,
                        "--manifest-sha256",
                        out.getvalue().strip(),
                        bucket,
                        "shop",
                        str(target),
                    ]
                ),
                0,
            )
            self.assertEqual(target.read_bytes(), self.db.read_bytes())


if __name__ == "__main__":
    unittest.main()
