"""Opt-in hosted round trip. Create a fresh private bucket and remove it after the check."""

import argparse
import secrets
import subprocess
import tempfile
import time
from pathlib import Path

from botocore.exceptions import BotoCoreError, ClientError
from s3 import LOCATIONS, client, error_code, put_new


def run(exe, location):
    store = client(None, None, location)
    bucket = "yearwood-test-" + secrets.token_hex(16)
    options = ["--hetzner-location", location]
    with tempfile.TemporaryDirectory() as work:
        root = Path(work)

        def command(*args, fail=False):
            result = subprocess.run([exe, *args], check=False, text=True, capture_output=True, timeout=120)
            if bool(result.returncode) != fail:
                raise RuntimeError(f"unexpected {args[0]} result ({result.returncode})")
            return result.stdout.strip()

        original = root / "original"
        restored = root / "restored"
        command("pricing", original, root / "report.html")
        command("export", original, root / "before")
        store.create_bucket(Bucket=bucket, ACL="private")
        print("Created private test bucket", bucket, flush=True)
        try:
            store.get_waiter("bucket_exists").wait(Bucket=bucket, WaiterConfig={"Delay": 2, "MaxAttempts": 15})
            if not put_new(store, bucket, "probe", b"original") or put_new(store, bucket, "probe", b"replacement"):
                raise RuntimeError("store ignored conditional writes")
            print("Conditional writes verified", flush=True)
            digest = command("s3", "backup", *options, original, bucket, "demo")
            command("s3", "backup", *options, original, bucket, "demo", fail=True)
            command("s3", "restore", *options, "--manifest-sha256", "0" * 64, bucket, "demo", restored, fail=True)
            if restored.exists():
                raise RuntimeError("untrusted restore published a file")
            command("s3", "restore", *options, "--manifest-sha256", digest, bucket, "demo", restored)
            command("verify", restored)
            command("export", restored, root / "after")
            if (root / "before").read_bytes() != (root / "after").read_bytes():
                raise RuntimeError("archive mismatch")
            print("Hosted backup, collision refusal, wrong digest refusal and byte-identical restore passed")
        finally:
            for attempt in range(10):
                try:
                    for obj in store.list_objects_v2(Bucket=bucket).get("Contents", []):
                        key = obj["Key"]
                        if key in ("probe", "manifests/demo.json") or key.startswith("blobs/sha256/"):
                            store.delete_object(Bucket=bucket, Key=key)
                    store.delete_bucket(Bucket=bucket)
                    break
                except ClientError as error:
                    if attempt == 9:
                        raise
                    print(
                        "Retrying cleanup",
                        error.operation_name,
                        error.response["ResponseMetadata"]["HTTPStatusCode"],
                        flush=True,
                    )
                    time.sleep(2)
            store.get_waiter("bucket_not_exists").wait(Bucket=bucket, WaiterConfig={"Delay": 2, "MaxAttempts": 15})
            print("Removed test bucket", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("yearwood", type=Path)
    parser.add_argument("--create-disposable-bucket", choices=LOCATIONS, required=True)
    args = parser.parse_args()
    try:
        run(args.yearwood.resolve(), args.create_disposable_bucket)
    except ClientError as error:
        raise SystemExit(
            f"Object store {error.operation_name} returned {error.response['ResponseMetadata']['HTTPStatusCode']} {error_code(error)}"
        ) from None
    except BotoCoreError as error:
        raise SystemExit(type(error).__name__) from None
