"""Private JSON pipe between Yearwood and the etcd v3 HTTPS gateway."""

import base64
import http.client
import json
import re
import ssl
import sys
from pathlib import Path
from urllib.parse import urlsplit


def encode(data):
    return base64.b64encode(data).decode("ascii")


def canonical(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True).encode()


class Shard:
    def __init__(self, path, name):
        if not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", name):
            raise ValueError("invalid shard")
        config = json.loads(path.read_text())["shards"][name]
        self.prefix = f"/yearwood/{name}/"
        self.cluster = str(config["cluster_id"])
        self.tls = ssl.create_default_context(cafile=str(path.parent / config["ca"]))
        self.tls.load_cert_chain(path.parent / config["cert"], path.parent / config["key"])
        self.endpoints = [urlsplit(u) for u in config["endpoints"]]
        for addr in self.endpoints:
            if addr.scheme != "https" or not addr.hostname or addr.username or addr.path not in ("", "/"):
                raise ValueError("expected an HTTPS endpoint")
        self.tip = self.key("tip")

    def key(self, suffix):
        return encode((self.prefix + suffix).encode())

    def request(self, method, data):
        # Never replay a mutation against a different cluster. Check the
        # destination on the same connection before submitting a transaction.
        for endpoint in self.endpoints:
            connection = http.client.HTTPSConnection(endpoint.hostname, endpoint.port, context=self.tls, timeout=3)
            try:
                if method == "txn":
                    self.post(connection, "range", {"key": self.tip})
                    if connection.sock is None:
                        raise OSError("endpoint closed before transaction")
                return self.post(connection, method, data)
            except (OSError, http.client.HTTPException):
                continue
            finally:
                connection.close()
        raise RuntimeError("no healthy authenticated endpoint")

    def post(self, connection, method, data):
        connection.request("POST", "/v3/kv/" + method, canonical(data), {"Content-Type": "application/json"})
        response = connection.getresponse()
        raw = response.read(2_000_000)
        if response.status >= 500 or response.status == 408:
            raise OSError("etcd unavailable")
        if response.status != 200:
            raise RuntimeError(f"etcd HTTP status {response.status}")
        result = json.loads(raw)
        if str(result["header"]["cluster_id"]) != self.cluster:
            raise ValueError("unexpected etcd cluster")
        return result

    def read(self, key):
        result = self.request("range", {"key": key})
        if not result.get("kvs"):
            return None
        return json.loads(base64.b64decode(result["kvs"][0]["value"], validate=True))

    def publish(self, message):
        base = message["base"]
        data = canonical(message["commit"])
        if len(data) > 768 * 1024:
            raise ValueError("commit exceeds the 768 KiB cluster limit")
        key = self.key(str(base[0] if base else 0))
        check = (
            {"target": "VERSION", "version": "0"} if not base else {"target": "VALUE", "value": encode(canonical(base))}
        )
        transaction = {
            "compare": [
                {"key": self.tip, "result": "EQUAL", **check},
                {"key": key, "result": "EQUAL", "target": "VERSION", "version": "0"},
            ],
            "success": [
                {"request_put": {"key": key, "value": encode(data)}},
                {"request_put": {"key": self.tip, "value": encode(canonical(message["tip"]))}},
            ],
        }
        if receipt := message.get("receipt"):
            receipt_key = self.key("branches/" + str(receipt["id"]))
            transaction["compare"].append({"key": receipt_key, "result": "EQUAL", "target": "VERSION", "version": "0"})
            transaction["success"].append({"request_put": {"key": receipt_key, "value": encode(canonical(receipt))}})
        return self.request("txn", transaction).get("succeeded", False)

    def call(self, message):
        if message["op"] == "branch_reply":
            return self.read(self.key("branches/" + str(message["id"])))
        if message["op"] == "head":
            return self.read(self.tip)
        if message["op"] == "next":
            record = self.read(self.key(str(message["after"])))
            if record is None:
                raise ValueError("missing shard commit")
            return record
        if message["op"] == "publish":
            return self.publish(message)
        raise ValueError("unknown cluster operation")


def main():
    shard = Shard(Path(sys.argv[1]), sys.argv[2])
    for line in sys.stdin:
        print(json.dumps(shard.call(json.loads(line))), flush=True)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError, KeyError, TypeError) as error:
        sys.exit(f"cluster transport failed: {error}")
