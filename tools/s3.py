"""Back up and restore Yearwood archives through S3.

Usage: s3.py YEARWOOD_EXE {backup,restore} ...

`yearwood s3 ...` runs this script with the path of the running executable
first. The script calls that executable for `export` and `restore`, so every
archive check stays in Yearwood. See docs/s3.md.
"""

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path
from urllib.parse import urlsplit

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

CHUNK = 1024 * 1024
PART = 8 * CHUNK
MAX_MANIFEST = 1024 * 1024
LOOPBACK_HOSTS = {"127.0.0.1", "::1", "localhost"}
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
HEX = re.compile(r"[0-9a-f]{64}")
FORMAT = "yearwood-s3-backup"


class Failure(Exception):
    pass


def blob_key(digest):
    return f"blobs/sha256/{digest}"


def manifest_key(name):
    return f"manifests/{name}.json"


def local_endpoint(url):
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https") or parts.hostname not in LOOPBACK_HOSTS:
        raise argparse.ArgumentTypeError("must be an http(s) URL on 127.0.0.1, ::1 or localhost")
    return url


def backup_name(value):
    if not NAME.fullmatch(value):
        raise argparse.ArgumentTypeError("use 1-128 letters, digits, '.', '_' or '-', starting with a letter or digit")
    return value


def sha256_hex(value):
    if not HEX.fullmatch(value):
        raise argparse.ArgumentTypeError("must be 64 lowercase hex digits")
    return value


LOCATIONS = ("fsn1", "nbg1", "hel1")


def client(endpoint, aws_region, hetzner_location=None):
    if hetzner_location is not None:
        if hetzner_location not in LOCATIONS:
            raise Failure("invalid Hetzner location")
        access = os.environ.get("YEARWOOD_S3_ACCESS_KEY_ID")
        secret = os.environ.get("YEARWOOD_S3_SECRET_ACCESS_KEY")
        if not access or not secret:
            raise Failure("missing Yearwood object storage credentials")
        return boto3.client(
            "s3",
            endpoint_url=f"https://{hetzner_location}.your-objectstorage.com",
            region_name=hetzner_location,
            aws_access_key_id=access,
            aws_secret_access_key=secret,
            config=Config(
                proxies={},
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                request_checksum_calculation="when_required",
                response_checksum_validation="when_required",
                connect_timeout=10,
                read_timeout=30,
                retries={"mode": "standard", "total_max_attempts": 3},
            ),
        )
    if aws_region is not None:
        if not re.fullmatch(r"[a-z][a-z0-9-]{1,61}[0-9]", aws_region):
            raise Failure("invalid AWS region")
        return boto3.client(
            "s3",
            region_name=aws_region,
            config=Config(ignore_configured_endpoint_urls=True, retries={"mode": "standard"}),
        )
    region = boto3.session.Session().region_name or "us-east-1"
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name=region,
        aws_access_key_id="local-test",
        aws_secret_access_key="local-test",
        config=Config(proxies={}, s3={"addressing_style": "path"}, retries={"mode": "standard"}),
    )


def error_code(error):
    return error.response.get("Error", {}).get("Code", "")


def put_new(s3, bucket, key, body):
    """Write key only if it does not exist. Return False if it already existed."""
    try:
        s3.put_object(Bucket=bucket, Key=key, Body=body, IfNoneMatch="*")
        return True
    except ClientError as error:
        if (
            error_code(error) in ("PreconditionFailed", "412")
            or error.response["ResponseMetadata"]["HTTPStatusCode"] == 412
        ):
            return False
        raise


def read_object(s3, bucket, key, sink, limit):
    """Stream an object into sink. Return its SHA-256 and size, or fail past limit."""
    try:
        body = s3.get_object(Bucket=bucket, Key=key)["Body"]
    except ClientError as error:
        if error_code(error) in ("NoSuchKey", "404"):
            raise Failure(f"s3://{bucket}/{key} is missing") from None
        raise
    digest = hashlib.sha256()
    size = 0
    with body:
        for chunk in body.iter_chunks(CHUNK):
            size += len(chunk)
            if size > limit:
                raise Failure(f"s3://{bucket}/{key} is larger than expected")
            digest.update(chunk)
            sink(chunk)
    return digest.hexdigest(), size


def check_object(s3, bucket, key, digest, size, sink=lambda chunk: None):
    got_digest, got_size = read_object(s3, bucket, key, sink, size)
    if (got_digest, got_size) != (digest, size):
        raise Failure(f"s3://{bucket}/{key} does not match SHA-256 {digest} and {size} bytes")


def run_yearwood(exe, *args):
    result = subprocess.run([exe, *args], check=False, stdout=sys.stderr)
    if result.returncode != 0:
        raise Failure(f"yearwood {args[0]} exited with status {result.returncode}")


def backup(args):
    s3 = client(args.endpoint_url, args.aws_region, args.hetzner_location)
    with tempfile.TemporaryDirectory(prefix="yearwood-s3-") as work:
        archive = os.path.join(work, "archive")
        if args.cluster_config:
            run_yearwood(args.exe, "cluster-backup", args.cluster_config, args.db, archive)
        else:
            run_yearwood(args.exe, "snapshot" if args.live else "export", args.db, archive)
        parts = []
        size = os.stat(archive).st_size
        with open(archive, "rb") as file:
            while data := file.read(PART):
                digest = hashlib.sha256(data).hexdigest()
                key = blob_key(digest)
                put_new(s3, args.bucket, key, data)
                check_object(s3, args.bucket, key, digest, len(data))
                parts.append(digest)

    manifest = (
        json.dumps(
            {
                "format": FORMAT + ("-cluster" if args.cluster_config else ""),
                "version": 1,
                "archive": {"parts": parts, "size": size},
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
        + b"\n"
    )
    if len(manifest) > MAX_MANIFEST:
        raise Failure("manifest too large")
    manifest_digest = hashlib.sha256(manifest).hexdigest()
    if not put_new(s3, args.bucket, manifest_key(args.name), manifest):
        raise Failure(f"backup {args.name!r} already exists in bucket {args.bucket!r}")
    check_object(s3, args.bucket, manifest_key(args.name), manifest_digest, len(manifest))
    if args.command == "backup":
        print(manifest_digest)
    return manifest_digest


def parse_manifest(data, cluster=False):
    try:
        manifest = json.loads(data)
        archive = manifest["archive"]
        parts, size = archive["parts"], archive["size"]
    except (ValueError, TypeError, KeyError) as error:
        raise Failure(f"manifest is malformed: {error}") from None
    valid = (
        manifest.get("format") == FORMAT + ("-cluster" if cluster else "")
        and manifest.get("version") == 1
        and type(size) is int
        and size > 0
        and isinstance(parts, list)
        and len(parts) == (size + PART - 1) // PART
        and all(isinstance(d, str) and HEX.fullmatch(d) for d in parts)
    )
    if not valid:
        raise Failure("manifest is not a version 1 Yearwood S3 backup")
    return parts, size


def restore(args):
    if not args.cluster_config and os.path.lexists(args.new_db):
        raise Failure(f"{args.new_db} already exists")
    s3 = client(args.endpoint_url, args.aws_region, args.hetzner_location)
    chunks = []
    digest, _ = read_object(s3, args.bucket, manifest_key(args.name), chunks.append, MAX_MANIFEST)
    if digest != args.manifest_sha256:
        raise Failure(f"manifest for {args.name!r} has SHA-256 {digest}, expected {args.manifest_sha256}")
    parts, size = parse_manifest(b"".join(chunks), bool(args.cluster_config))

    with tempfile.TemporaryDirectory(prefix="yearwood-s3-") as work:
        archive = os.path.join(work, "archive")
        with open(archive, "xb") as file:
            for digest in parts:
                length = min(PART, size)
                check_object(s3, args.bucket, blob_key(digest), digest, length, file.write)
                size -= length
        if args.cluster_config:
            with open(archive, "rb") as file:
                sha = hashlib.file_digest(file, "sha256").hexdigest()
            run_yearwood(args.exe, "cluster-restore", args.cluster_config, args.new_db, archive, sha)
        else:
            run_yearwood(args.exe, "restore", archive, args.new_db)


def protect(args):
    # Publish a recovery point only after a real restore into a fresh file.
    catalog = Path(args.catalog)
    catalog.mkdir(mode=0o700, parents=True, exist_ok=True)
    args.name = f"auto-{time.time_ns():020d}-{uuid.uuid4().hex}"
    args.manifest_sha256 = backup(args)
    with tempfile.TemporaryDirectory() as work:
        args.new_db = os.path.join(work, "probe")
        restore(args)
    record = {"name": args.name, "bucket": args.bucket, "sha256": args.manifest_sha256}
    with tempfile.NamedTemporaryFile(dir=catalog, mode="w") as file:
        json.dump(record, file)
        file.flush()
        os.fsync(file.fileno())
        os.link(file.name, catalog / (args.name + ".json"))
    fd = os.open(catalog, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    print(json.dumps(record))


def recover(args):
    if os.path.lexists(args.new_db):
        raise Failure("recovery requires a new path")
    for path in sorted(Path(args.catalog).glob("auto-*.json"), reverse=True):
        try:
            record = json.loads(path.read_bytes())
            if record["bucket"] != args.bucket or record["name"] != path.stem or not NAME.fullmatch(path.stem):
                raise Failure("wrong recovery point")
            args.name = path.stem
            args.manifest_sha256 = sha256_hex(record["sha256"])
            restore(args)
        except (
            ClientError,
            BotoCoreError,
            Failure,
            KeyError,
            ValueError,
            TypeError,
            argparse.ArgumentTypeError,
        ) as error:
            if os.path.lexists(args.new_db):
                raise Failure("check destination after interrupted publication") from error
            print(f"skipping {path.name} ({type(error).__name__})", file=sys.stderr)
            continue
        print(json.dumps(record))
        return
    raise Failure("no verified recovery point available")


def parser():
    top = argparse.ArgumentParser(prog="yearwood s3", description="Back up Yearwood archives to S3.")
    top.set_defaults(cluster_config=None)
    commands = top.add_subparsers(dest="command", required=True)

    def command(name, help_text, run):
        sub = commands.add_parser(name, help=help_text, description=help_text)
        sub.set_defaults(run=run)
        destination = sub.add_mutually_exclusive_group(required=True)
        destination.add_argument("--endpoint-url", type=local_endpoint, help="loopback S3 endpoint")
        destination.add_argument("--aws-region", help="use AWS S3 and the SDK credential chain in this region")
        destination.add_argument("--hetzner-location", choices=LOCATIONS, help="use Hetzner Object Storage")
        return sub

    sub = command("backup", "Export DB and store it as a new named backup. Prints the manifest SHA-256.", backup)
    mode = sub.add_mutually_exclusive_group()
    mode.add_argument("--cluster-config", help="read a coordinated shard, @tenant or +partitioned database")
    mode.add_argument("--live", action="store_true", help="read from a running writer at ADDRESS")
    sub.add_argument("db", metavar="DB_OR_ADDRESS")
    sub.add_argument("bucket", metavar="BUCKET")
    sub.add_argument("name", metavar="NAME", type=backup_name)

    sub = command("restore", "Verify a named backup and restore it into a new database.", restore)
    sub.add_argument("--cluster-config", help="publish in a fresh coordinator namespace")
    sub.add_argument("--manifest-sha256", required=True, type=sha256_hex, help="digest printed by backup")
    sub.add_argument("bucket", metavar="BUCKET")
    sub.add_argument("name", metavar="NAME", type=backup_name)
    sub.add_argument("new_db", metavar="NEW_DB")
    sub = command("protect", "Back up, test a restore and save a trusted recovery point.", protect)
    sub.add_argument("--live", action="store_true")
    sub.add_argument("db")
    sub.add_argument("bucket")
    sub.add_argument("catalog")
    sub = command("recover", "Restore the newest healthy point from a trusted local catalog.", recover)
    sub.add_argument("bucket")
    sub.add_argument("catalog")
    sub.add_argument("new_db")
    return top


def main(argv):
    if not argv:
        print("usage: s3.py YEARWOOD_EXE {backup,restore} ...", file=sys.stderr)
        return 2
    args = parser().parse_args(argv[1:])
    args.exe = argv[0]
    try:
        args.run(args)
    except (Failure, OSError) as error:
        print(f"yearwood s3: error: {error}", file=sys.stderr)
        return 1
    except (ClientError, BotoCoreError) as error:
        print(
            f"yearwood s3: {type(error).__name__} {error_code(error) if isinstance(error, ClientError) else ''}",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
