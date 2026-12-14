"""Private JSON pipe between Yearwood and the etcd v3 HTTPS gateway."""

import base64
import hashlib
import http.client
import json
import re
import secrets
import ssl
import sys
import zlib
from pathlib import Path
from urllib.parse import urlsplit


def encode(data):
    return base64.b64encode(data).decode("ascii")


def canonical(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True).encode()


MAX_BODY = 8 * 1024 * 1024
MAX_PARTS = 8


class Objects:
    """Immutable commit bodies. Only their checked addresses enter consensus."""

    def __init__(self, config):
        import boto3
        from botocore.config import Config

        self.bucket = config["bucket"]
        if set(config) == {"bucket", "endpoint_url"}:
            url = config["endpoint_url"]
            address = urlsplit(url)
            if (
                address.scheme not in ("http", "https")
                or address.hostname not in ("127.0.0.1", "::1", "localhost")
                or address.username is not None
                or address.path not in ("", "/")
                or address.query
                or address.fragment
            ):
                raise ValueError("expected loopback object store")
            self.client = boto3.client(
                "s3",
                endpoint_url=url,
                region_name="us-east-1",
                aws_access_key_id="local-test",
                aws_secret_access_key="local-test",
                config=Config(proxies={}, s3={"addressing_style": "path"}, retries={"mode": "standard"}),
            )
        elif set(config) == {"bucket", "aws_region"} and re.fullmatch(
            r"[a-z][a-z0-9-]{1,61}[0-9]", config["aws_region"]
        ):
            self.client = boto3.client(
                "s3",
                region_name=config["aws_region"],
                config=Config(ignore_configured_endpoint_urls=True, retries={"mode": "standard"}),
            )
        else:
            raise ValueError("configure a bucket and one object store endpoint")

    def get(self, ref):
        if "parts" in ref:
            parts = ref["parts"]
            if not isinstance(parts, list) or not 2 <= len(parts) <= MAX_PARTS:
                raise ValueError("invalid commit part count")
            data = b"".join(self.get_part(part) for part in parts)
            if len(data) != ref["size"] or hashlib.sha256(data).hexdigest() != ref["sha256"]:
                raise ValueError("damaged commit object sequence")
            return data
        return self.get_part(ref)

    def get_part(self, ref):
        digest = ref["sha256"]
        size = ref["size"]
        if not re.fullmatch("[0-9a-f]{64}", digest) or type(size) is not int or not 0 < size <= MAX_BODY:
            raise ValueError("invalid commit reference")
        with self.client.get_object(Bucket=self.bucket, Key="commits/sha256/" + digest)["Body"] as body:
            data = body.read(size + 1)
        if len(data) != size or hashlib.sha256(data).hexdigest() != digest:
            raise ValueError("damaged commit object")
        return data

    def put(self, data):
        if not 0 < len(data) <= MAX_BODY * MAX_PARTS:
            raise ValueError("commit exceeds the 64 MiB object transport limit")
        parts = [self.put_part(data[i : i + MAX_BODY]) for i in range(0, len(data), MAX_BODY)]
        ref = (
            parts[0]
            if len(parts) == 1
            else {"size": len(data), "sha256": hashlib.sha256(data).hexdigest(), "parts": parts}
        )
        return canonical({"object": ref})

    def put_part(self, data):
        from botocore.exceptions import ClientError

        digest = hashlib.sha256(data).hexdigest()
        try:
            self.client.put_object(Bucket=self.bucket, Key="commits/sha256/" + digest, Body=data, IfNoneMatch="*")
        except ClientError as error:
            if error.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
                raise
        ref = {"sha256": digest, "size": len(data)}
        self.get_part(ref)
        return ref


def valid_name(name):
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", name):
        raise ValueError("invalid shard or tenant name")
    return name


class Shard:
    def __init__(self, path, name, config, tenant=None, directory=False):
        self.path = path
        self.bodies = self.target = None
        self.name = valid_name(name)
        self.prefix = f"/yearwood/{name}/" if tenant is None else f"/yearwood-tenants/{valid_name(tenant)}/"
        self.objects = Objects(config["objects"]) if "objects" in config and not directory else None
        self.cluster = str(config["cluster_id"])
        self.tls = ssl.create_default_context(cafile=str(path.parent / config["ca"]))
        self.tls.load_cert_chain(path.parent / config["cert"], path.parent / config["key"])
        self.endpoints = [urlsplit(u) for u in config["endpoints"]]
        for addr in self.endpoints:
            if addr.scheme != "https" or not addr.hostname or addr.username or addr.path not in ("", "/"):
                raise ValueError("expected an HTTPS endpoint")
        self.tip = self.key("tip")
        self.connection = None

    def key(self, suffix):
        return encode((self.prefix + suffix).encode())

    def request(self, method, data):
        # Reuse only a socket whose previous response identified this cluster.
        # Each transport processes one request at a time.
        cached, self.connection = self.connection, None
        for endpoint in [None, *self.endpoints]:
            if endpoint is None:
                if cached is None or cached.sock is None:
                    continue
                connection = cached
            else:
                connection = http.client.HTTPSConnection(endpoint.hostname, endpoint.port, context=self.tls, timeout=3)
            submitted = False
            try:
                if method == "txn":
                    if connection.sock is None:
                        self.post(connection, "range", {"key": self.tip})
                        if connection.sock is None:
                            raise OSError("endpoint closed before transaction")
                    submitted = any("request_put" in op for op in data.get("success", []))
                result = self.post(connection, method, data)
                if connection.sock is not None:
                    self.connection = connection
                return result
            except (OSError, http.client.HTTPException) as error:
                if submitted:
                    raise RuntimeError("transaction outcome unknown, retry the same request") from error
            finally:
                if connection is not self.connection:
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

    def read_many(self, *keys):
        result = self.request("txn", {"success": [{"request_range": {"key": k}} for k in keys]})
        return [
            decode_value(kvs[0]) if (kvs := part["response_range"].get("kvs")) else None for part in result["responses"]
        ]

    def head(self):
        # Pin the routing decision alongside the tip. Even a writer that
        # cached a previous placement must compare it before publishing.
        tip, self.target = self.read_many(self.tip, self.key("storage"))
        return tip

    def storage(self):
        if self.bodies is None:
            self.bodies = Bodies(self.path, self.name, self.prefix, objects=True)
        return self.bodies

    def load(self, entry):
        if entry is None:
            raise ValueError("missing shard commit")
        if "home" in entry:
            return self.storage().fetch(entry["home"], entry["address"])
        if "object" in entry:
            if not self.objects:
                raise ValueError("this history requires the configured object store")
            return json.loads(self.objects.get(entry["object"]))
        return entry

    def locate(self, commit):
        return {"home": self.target, "address": self.storage().stage(self.target, commit)}

    def repartition(self, message):
        count, limit = move_options(message)
        target = self.storage().home(0, count)
        placement = self.key("storage")
        progress = self.key("move")
        tip, self.target, page = self.read_many(self.tip, placement, progress)
        if not tip:
            raise ValueError("seed or write the history first")
        if self.target != target:
            # Check every destination's TLS and cluster identity before
            # routing any live writer to the new groups.
            checked = set()
            for group in target.get("buckets", [target]):
                if group["group"] not in checked:
                    self.storage().client(group).read(placement)
                    checked.add(group["group"])
            # Switch incoming writes first. Commits up to this exact tip
            # remain readable at their individual locations while we move.
            page = {"through": 0, "end": tip[0]}
            result = self.request(
                "txn",
                {
                    "compare": [check(self.tip, tip), check(placement, self.target)],
                    "success": [entry(placement, target), entry(progress, page)],
                },
            )
            if not result.get("succeeded"):
                raise ValueError("concurrent write or migration, retry")
            self.target = target
        copied = 0
        while page["through"] < page["end"] and copied < limit:
            key = self.key(str(page["through"]))
            commit = self.load(self.read(key))
            after = commit["records"][-1]["version"]
            if not page["through"] < after <= page["end"]:
                raise ValueError("invalid shard commit boundary")
            next_page = {**page, "through": after}
            # Only the physical address changes. Publish it and the
            # checkpoint atomically after reading back the entire commit.
            result = self.request(
                "txn",
                {
                    "compare": [check(placement, target), check(progress, page)],
                    "success": [entry(key, self.locate(commit)), entry(progress, next_page)],
                },
            )
            if not result.get("succeeded"):
                raise ValueError("concurrent migration, retry")
            page = next_page
            copied += 1
        return {**page, "home": target, "copied": copied, "ready": page["through"] == page["end"]}

    def publish(self, message):
        base = message["base"]
        if self.target:
            data = canonical(self.locate(message["commit"]))
        else:
            data = canonical(message["commit"])
            if self.objects:
                data = self.objects.put(data)
            elif len(data) > 768 * 1024:
                raise ValueError("commit exceeds the 768 KiB cluster limit")
        key = self.key(str(base[0] if base else 0))
        condition = (
            {"target": "VERSION", "version": "0"} if not base else {"target": "VALUE", "value": encode(canonical(base))}
        )
        transaction = {
            "compare": [
                {"key": self.tip, "result": "EQUAL", **condition},
                check(self.key("storage"), self.target),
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
        if message["op"] in ("placement", "resolve"):
            return {"shard": self.name, "cluster_id": self.cluster}
        if message["op"] == "branch_reply":
            return self.read(self.key("branches/" + str(message["id"])))
        if message["op"] == "head":
            return self.head()
        if message["op"] == "repartition":
            return self.repartition(message)
        if message["op"] == "next":
            return self.load(self.read(self.key(str(message["after"]))))
        if message["op"] == "publish":
            return self.publish(message)
        raise ValueError("unknown cluster operation")


def entry(key, value):
    return {"request_put": {"key": key, "value": encode(canonical(value))}}


def check(key, value=None):
    if value is None:
        return {"key": key, "result": "EQUAL", "target": "VERSION", "version": "0"}
    return {"key": key, "result": "EQUAL", "target": "VALUE", "value": encode(canonical(value))}


def move_options(msg):
    count = msg["buckets"]
    limit = msg.get("limit", 64)
    if type(count) is not int or not 1 <= count <= 32 or type(limit) is not int or not 1 <= limit <= 1024:
        raise ValueError("expected 1 to 32 buckets and a limit of 1 to 1024 commits")
    return count, limit


class Bodies:
    """Immutable row fragments shared by shard and partition transports."""

    def __init__(self, path, name, prefix, objects=False):
        self.path = path
        config = json.loads(path.read_text())
        self.shards = config["shards"]
        self.pool = sorted(set(config.get("placement", [])))
        self.name = valid_name(name)
        self.prefix = prefix
        self.clients = {}
        self.objects = objects

    def key(self, suffix):
        return encode((self.prefix + suffix).encode())

    def home(self, i, count=1):
        if not self.pool:
            raise ValueError("empty placement pool")
        ranked = sorted(
            self.pool,
            key=lambda group: hashlib.sha256(f"{self.name}/{i}/{valid_name(group)}".encode()).digest(),
            reverse=True,
        )
        homes = [{"group": name, "cluster": str(self.shards[name]["cluster_id"])} for name in ranked]
        if self.objects:
            for home in homes:
                if "objects" in self.shards[home["group"]]:
                    home["objects"] = True
        if count == 1:
            return homes[0]
        return {"buckets": [homes[j % len(homes)] for j in range(count)]}

    def client(self, home):
        group = home["group"]
        if group not in self.clients:
            self.clients[group] = Shard(self.path, group, self.shards[group], directory=not self.objects)
        client = self.clients[group]
        if client.cluster != home["cluster"]:
            raise ValueError("partition cluster identity changed")
        if home.get("objects") and client.objects is None:
            raise ValueError("this storage group requires the configured object store")
        return client

    def read_body(self, home, digest):
        data = self.client(home).read(self.key(("object/" if home.get("objects") else "data/") + digest))
        if home.get("objects") and data is not None:
            data = json.loads(self.client(home).objects.get(data["object"]))
        if data is None or hashlib.sha256(canonical(data)).hexdigest() != digest:
            raise ValueError("missing or damaged partition payload")
        return data

    def put_body(self, home, data):
        raw = canonical(data)
        digest = hashlib.sha256(raw).hexdigest()
        if home.get("objects"):
            data = json.loads(self.client(home).objects.put(raw))
        elif len(raw) > 768 * 1024:
            raise ValueError("storage fragment exceeds 768 KiB, configure an object store")
        key = self.key(("object/" if home.get("objects") else "data/") + digest)
        self.client(home).request("txn", {"compare": [check(key)], "success": [entry(key, data)]})
        return digest

    def fetch(self, home, digest):
        if "buckets" not in home:
            return self.read_body(home, digest)
        buckets = home["buckets"]
        manifest = self.client(buckets[0]).read(self.key(f"split/{len(buckets)}/{digest}"))
        if not manifest:
            raise ValueError("missing partition manifest")
        records = []
        for i, body in manifest["chunks"]:
            records.extend(self.read_body(buckets[i], body))
        records.sort(key=lambda r: r["version"])
        data = {"records": records, "digest": manifest["digest"]}
        if hashlib.sha256(canonical(data)).hexdigest() != digest:
            raise ValueError("damaged partition manifest")
        return data

    @staticmethod
    def bucket(record, count):
        command = record["command"] or {}
        if command.get("op") == "applied":
            command = command["call"]["target"]
        key = command.get("key")
        if key is None:
            return 0
        # The first eight bytes already select the logical partition.
        return int.from_bytes(hashlib.sha256(key.encode()).digest()[8:16], "big") % count

    def stage(self, home, data):
        raw = canonical(data)
        if self.objects and len(raw) > MAX_BODY * MAX_PARTS:
            raise ValueError("commit exceeds the 64 MiB object transport limit")
        if not self.objects and len(raw) > 768 * 1024:
            raise ValueError("partition commit exceeds 768 KiB")
        if "buckets" not in home:
            digest = self.put_body(home, data)
        else:
            digest = hashlib.sha256(raw).hexdigest()
            buckets = home["buckets"]
            rows = {}
            for record in data["records"]:
                rows.setdefault(self.bucket(record, len(buckets)), []).append(record)
            chunks = [[i, self.put_body(buckets[i], records)] for i, records in sorted(rows.items())]
            manifest = {"digest": data["digest"], "chunks": chunks}
            key = self.key(f"split/{len(buckets)}/{digest}")
            self.client(buckets[0]).request("txn", {"compare": [check(key)], "success": [entry(key, manifest)]})
        # Verify the complete commit, including objects left by an interrupted move.
        self.fetch(home, digest)
        return digest


class Partitions(Bodies):
    def __init__(self, path, name):
        super().__init__(path, name, f"/yearwood-partitions/{name}/")
        config = json.loads(path.read_text())
        self.automatic = config.get("auto_rebalance") is True
        directory = config["directory"]
        self.router = Shard(path, directory, self.shards[directory], directory=True)
        self.layout = self.anchor = self.key("count")
        self.marker = None

    def cas(self, checks, writes):
        return self.router.request("txn", {"compare": checks, "success": writes}).get("succeeded", False)

    def state(self, with_revision=False):
        n = self.router.read(self.layout)
        if type(n) is not int or not 1 <= n <= 32:
            raise ValueError("create the partitioned database first")
        reads = [{"request_range": {"key": self.key(f"part/{i}")}} for i in range(n)]
        response = self.router.request("txn", {"success": reads})
        bases = [
            json.loads(base64.b64decode(r["response_range"]["kvs"][0]["value"], validate=True))
            for r in response["responses"]
        ]

        return (bases, response["header"]["revision"]) if with_revision else bases

    def migrate(self, i, old, target, budget):
        # A concurrent append cannot change an already verified prefix.
        # Save that prefix separately so writes need not wait for the copy.
        key = self.key(f"part/{i}")
        progress = self.key(f"move/{i}")
        previous = self.router.read(progress)
        move = {"epoch": old["epoch"], "target": target}
        after = previous["through"] if previous and previous["move"] == move else 0
        tip = old["tip"][0] if old["tip"] else 0
        if after > tip:
            raise ValueError("migration checkpoint ahead of source")
        copied = 0
        while after < tip and copied < budget:
            edge = self.router.read(self.key(f"edge/{i}/{after}"))
            if not edge or not after < edge["end"] <= tip:
                raise ValueError("invalid edge")
            data = self.fetch(old["home"], edge["digest"])
            if self.stage(target, data) != edge["digest"]:
                raise ValueError("migration changed commit")
            after = edge["end"]
            copied += 1
            if copied % 64 == 0 or copied == budget or after == tip:
                current = {"move": move, "through": after}
                if not self.cas([check(progress, previous)], [entry(progress, current)]):
                    raise ValueError("concurrent migration, retry")
                previous = current
        if after == tip:
            updated = {**old, "home": target, "epoch": old["epoch"] + 1}
            if not self.cas([check(key, old), check(progress, previous)], [entry(key, updated)]):
                return copied, False
        return copied, after == tip

    def rebalance(self, count=None, limit=None):
        copied = 0
        ready = True
        for i, old in enumerate(self.state()):
            n = count or len(old["home"].get("buckets", [old["home"]]))
            home = self.home(i, n)
            if old["home"] == home:
                continue
            budget = limit - copied if limit is not None else sys.maxsize
            if budget == 0:
                ready = False
                break
            moved, complete = self.migrate(i, old, home, budget)
            copied += moved
            if not complete:
                if limit is None:
                    raise ValueError("concurrent write or migration, retry rebalance")
                ready = False
                break
        state = self.state()
        if limit is None:
            return state
        ready = ready and all(b["home"] == self.home(i, count) for i, b in enumerate(state))
        return {"ready": ready, "copied": copied, "state": state}

    def call(self, msg):
        op = msg["op"]
        if op == "create":
            n = msg["count"]
            if type(n) is not int or not 1 <= n <= 32:
                raise ValueError("expected 1 to 32 partitions")
            writes = [entry(self.layout, n)] + [
                entry(self.key(f"part/{i}"), {"home": self.home(i), "epoch": 0, "tip": None}) for i in range(n)
            ]
            if not self.cas([check(self.layout)], writes) and self.router.read(self.layout) != n:
                raise ValueError("use resize to change the partition count")
            return self.state()
        if op == "state":
            return self.rebalance() if self.automatic else self.state()
        if op == "rebalance":
            return self.rebalance()
        if op == "repartition":
            return self.rebalance(*move_options(msg))
        if op == "next":
            edge = self.router.read(self.key(f"edge/{msg['part']}/{msg['after']}"))
            return self.fetch(msg["home"], edge["digest"])
        if op == "branch":
            return self.router.read(self.key(f"branch/{msg['id']}"))
        receipt = self.key(f"receipt/{msg['id']}")
        if op == "pin":
            point = self.router.read(receipt)
            if point is None or point.get("kind") != "pin":
                raise ValueError("unknown snapshot ID")
            return point.get("point", point["tips"]["snapshot"])
        prior = self.router.read(receipt)
        if prior:
            if prior["hash"] != msg["hash"]:
                raise ValueError("conflicting transaction id")
            return prior["tips"]
        if op == "receipt":
            return None
        if op != "publish":
            raise ValueError("unknown partition operation")
        checks = [check(receipt), check(self.anchor, self.marker)]
        writes = [entry(self.key("latest"), msg["id"])]
        tips = {}
        for i, base in enumerate(msg.get("guard", [])):
            checks.append(check(self.key(f"part/{i}"), base))
        if "descriptor" in msg:
            descriptor = msg["descriptor"]
            key = self.key(f"branch/{descriptor['id']}")
            checks.append(check(key, msg.get("previous")))
            writes.append(entry(key, descriptor))
        for part in msg["parts"]:
            i, base, tip = part["part"], part["base"], part["tip"]
            key = self.key(f"part/{i}")
            after = base["tip"][0] if base["tip"] else 0
            edge = self.key(f"edge/{i}/{after}")
            digest = self.stage(base["home"], part["commit"])
            if "guard" not in msg:
                checks.append(check(key, base))
            elif msg["guard"][i] != base:
                raise ValueError("inconsistent partition base")
            checks.append(check(edge))
            writes.extend([entry(key, {**base, "tip": tip}), entry(edge, {"end": tip[0], "digest": digest})])
            tips[str(i)] = tip
        tips = msg.get("reply", tips)
        writes.append(entry(receipt, {"kind": msg["kind"], "hash": msg["hash"], "tips": tips}))
        if not self.cas(checks, writes):
            raise ValueError("concurrent write or migration, retry transaction")
        return tips


def connect(path, name, allocate):
    if name.startswith("+"):
        return Partitions(path, name[1:])
    settings = json.loads(path.read_text())
    shards = settings["shards"]
    if not name.startswith("@"):
        return Shard(path, name, shards[name])
    tenant = valid_name(name[1:])
    directory = settings["directory"]
    router = Shard(path, directory, shards[directory], directory=True)
    key = router.key("tenants/" + tenant)
    placement = router.read(key)
    if placement is None:
        if not allocate:
            raise ValueError("allocate this tenant with the placement operation first")
        # Rendezvous hashing chooses an initial home. Record the winner so
        # that adding capacity never silently moves an existing database.
        pool = settings["placement"]
        if not isinstance(pool, list) or not pool:
            raise ValueError("expected a nonempty placement list")
        selected = max(pool, key=lambda group: hashlib.sha256(f"{tenant}/{valid_name(group)}".encode()).digest())
        choice = {"shard": selected, "cluster_id": str(shards[selected]["cluster_id"])}
        router.request(
            "txn",
            {
                "compare": [{"key": key, "result": "EQUAL", "target": "VERSION", "version": "0"}],
                "success": [{"request_put": {"key": key, "value": encode(canonical(choice))}}],
            },
        )
        placement = router.read(key)
    target = placement["shard"]
    if target not in shards or str(shards[target]["cluster_id"]) != placement["cluster_id"]:
        raise ValueError("tenant placement conflicts with configuration")
    return Shard(path, target, shards[target], tenant)


def decode_value(item):
    return json.loads(base64.b64decode(item["value"], validate=True))


def bind_generation(scope):
    # A restored namespace is immutable as a routing decision. New commits
    # continue inside the published generation, including after a reconnect.
    partitioned = isinstance(scope, Partitions)
    owner = scope.router if partitioned else scope
    root = scope.layout if partitioned else scope.tip
    marker = owner.read(root)
    if partitioned:
        scope.marker = marker
    if isinstance(marker, dict):
        generation = marker["generation"]
        if not re.fullmatch("[0-9a-f]{32}", generation):
            raise ValueError("invalid generation")
        scope.prefix += f"generation/{generation}/"
        if partitioned:
            scope.layout = scope.key("count")
        else:
            scope.tip = scope.key("tip")


class Recovery:
    """Transport for an operator-only archive of one logical namespace."""

    def __init__(self, scope):
        self.scope = scope
        self.partitioned = isinstance(scope, Partitions)
        self.owner = scope.router if self.partitioned else scope
        self.root = scope.layout if self.partitioned else scope.tip
        self.names = ("branch/", "receipt/") if self.partitioned else ("branches/",)

    def metadata(self, revision):
        for name in self.names:
            prefix = (self.scope.prefix + name).encode()
            start = prefix
            while True:
                result = self.owner.request(
                    "range",
                    {
                        "key": encode(start),
                        "range_end": encode(prefix + b"\xff"),
                        "revision": revision,
                        "sort_order": "ASCEND",
                        "sort_target": "KEY",
                        "limit": "16",
                    },
                )
                page = []
                for item in result.get("kvs", []):
                    key = base64.b64decode(item["key"], validate=True)
                    start = key + b"\0"
                    page.append([name + key[len(prefix) :].decode(), decode_value(item)])
                if page:
                    yield page
                if not result.get("more"):
                    break

    def capture(self):
        # Capture placement and tips at one revision. Commit bodies and
        # successor references are immutable. Receipt pages use this revision.
        scope = self.scope
        if self.partitioned:
            self.bases, revision = scope.state(with_revision=True)
            tips = [b["tip"] for b in self.bases]
        else:
            result = self.owner.request("range", {"key": self.root})
            revision = result["header"]["revision"]
            tips = [decode_value(result["kvs"][0]) if result.get("kvs") else None]
        self.pages = self.metadata(revision)
        return {"format": "yearwood-cluster-1", "partitioned": self.partitioned, "tips": tips}

    def begin(self, header):
        if header["partitioned"] != self.partitioned or self.owner.read(self.root) is not None:
            raise ValueError("restore requires a new destination of the same kind")
        scope = self.scope
        self.generation = secrets.token_hex(16)
        scope.prefix += f"generation/{self.generation}/"
        if self.partitioned:
            scope.layout = scope.key("count")
            self.bases = [{"home": scope.home(i), "epoch": 0, "tip": None} for i in range(len(header["tips"]))]
        else:
            scope.tip = scope.key("tip")
        self.header = header
        return True

    def stage(self, msg):
        scope = self.scope
        if not self.partitioned:
            return scope.publish(msg)
        i = msg["part"]
        base = self.bases[i]
        if base["tip"] != msg["base"]:
            raise ValueError("unexpected recovery cursor")
        digest = scope.stage(base["home"], msg["commit"])
        after = msg["base"][0] if msg["base"] else 0
        key = scope.key(f"edge/{i}/{after}")
        tip = msg["tip"]
        if not scope.cas([check(key)], [entry(key, {"digest": digest, "end": tip[0]})]):
            raise ValueError("duplicate recovery edge")
        base["tip"] = tip
        return True

    def publish(self):
        scope = self.scope
        if self.partitioned:
            writes = [entry(scope.layout, len(self.bases))] + [
                entry(scope.key(f"part/{i}"), b) for i, b in enumerate(self.bases)
            ]
            if not scope.cas([check(scope.layout)], writes):
                raise ValueError("recovery layout exists")
            tips = [b["tip"] for b in scope.state()]
        else:
            tips = [scope.read(scope.tip)]
        if tips != self.header["tips"]:
            raise ValueError("recovered tips differ")
        marker = {"generation": self.generation}
        self.owner.request("txn", {"compare": [check(self.root)], "success": [entry(self.root, marker)]})
        return self.owner.read(self.root) == marker

    def call(self, msg):
        op = msg["op"]
        if op == "capture":
            return self.capture()
        if op == "metadata":
            return next(self.pages, [])
        if op == "next":
            if self.partitioned:
                msg["home"] = self.bases[msg["part"]]["home"]
            return self.scope.call(msg)
        if op == "recover":
            return self.begin(msg["header"])
        if op == "stage":
            return self.stage(msg)
        if op == "restore_metadata":
            writes = []
            for suffix, value in msg["page"]:
                if not any(suffix.startswith(p) and re.fullmatch("[0-9]+", suffix[len(p) :]) for p in self.names):
                    raise ValueError("unexpected coordinator key")
                if self.partitioned and value.get("kind") == "resize":
                    for base in self.bases:
                        base["layout"] = self.generation
                writes.append(entry(self.scope.key(suffix), value))
            return self.owner.request("txn", {"success": writes}).get("succeeded", False)
        if op == "finish":
            return self.publish()
        raise ValueError("invalid recovery operation")


class Resize:
    """Build new independent logs without exposing partial projections."""

    def __init__(self, source, request):
        self.source = source
        self.request = request
        self.latest = source.key("latest")
        last = source.router.read(self.latest)
        old, revision = source.state(with_revision=True)
        if old != request["bases"]:
            raise ValueError("concurrent change, retry resize")
        # Pins do not advance a partition. Fence them as well as all tips.
        self.guards = [
            check(source.anchor, source.marker),
            check(self.latest, last),
            check(source.key(f"receipt/{request['id']}")),
        ]
        self.guards.extend(check(source.key(f"part/{i}"), base) for i, base in enumerate(old))
        self.pages = Recovery(source).metadata(revision)
        self.target = Partitions(source.path, source.name)
        self.generation = secrets.token_hex(16)
        self.target.prefix += f"generation/{self.generation}/"
        self.target.layout = self.target.key("count")
        self.loader = Recovery(self.target)
        self.loader.bases = [
            {"home": self.target.home(i), "epoch": 0, "tip": None, "layout": self.generation}
            for i in range(request["count"])
        ]

    def call(self, msg):
        target = self.target
        op = msg["op"]
        if op == "resize_metadata":
            page = next(self.pages, [])
            if page and not target.cas([], [entry(target.key(key), value) for key, value in page]):
                raise ValueError("metadata copy failed")
            return page
        if op == "resize_stage":
            return self.loader.stage(msg)
        if op == "resize_point":
            key = target.key(f"receipt/{msg['id']}")
            pin = target.router.read(key)
            if not pin or pin["kind"] != "pin":
                raise ValueError("unknown source pin")
            return target.cas([], [entry(key, {**pin, "point": msg["point"]})])
        if op == "resize_branch":
            return target.cas([], [entry(target.key(f"branch/{msg['id']}"), msg["branch"])])
        if op != "resize_finish":
            raise ValueError("unknown resize operation")
        bases = self.loader.bases
        if [b["tip"] for b in bases] != msg["tips"]:
            raise ValueError("wrong projected tips")
        reply = {"layout": self.generation, "count": len(bases)}
        receipt = {"kind": "resize", "hash": self.request["hash"], "tips": reply}
        writes = [entry(target.layout, len(bases)), entry(target.key(f"receipt/{self.request['id']}"), receipt)]
        writes.extend(entry(target.key(f"part/{i}"), base) for i, base in enumerate(bases))
        if not target.cas([check(target.layout)], writes):
            raise ValueError("layout already staged")
        if not self.source.cas(self.guards, [entry(self.source.anchor, {"generation": self.generation})]):
            raise ValueError("concurrent change, retry resize")
        return reply


class ReplicaImage:
    """Optional prebuilt replica. Only the directory can publish a verified prefix."""

    CHUNK = 512 * 1024

    def __init__(self, scope, part):
        if isinstance(scope, Partitions):
            self.owner = scope.router
            self.tip = scope.key(f"part/{part}")
            self.partitioned = True
        else:
            self.owner = scope
            self.tip = scope.tip
            self.partitioned = False
        self.key = scope.key(f"checkpoint/{part}")
        self.scope = scope

    def save(self, path, cursor):
        parts = []
        image = hashlib.sha256()
        size = 0
        with path.open("rb") as source:
            while raw := source.read(self.CHUNK):
                size += len(raw)
                image.update(raw)
                compressed = zlib.compress(raw, 1)
                digest = hashlib.sha256(compressed).hexdigest()
                key = self.scope.key("pages/" + digest)
                data = encode(compressed)
                self.owner.request("txn", {"compare": [check(key)], "success": [entry(key, data)]})
                if self.owner.read(key) != data:
                    raise ValueError("damaged checkpoint chunk")
                parts.append(digest)
        current = self.owner.read(self.tip)
        if (current["tip"] if self.partitioned else current) != cursor:
            raise ValueError("head changed, retry checkpoint")
        manifest = {"cursor": cursor, "size": size, "chunks": parts, "sha256": image.hexdigest()}
        if len(canonical(manifest)) > 768 * 1024:
            raise ValueError("checkpoint manifest too large")
        result = self.owner.request(
            "txn", {"compare": [check(self.tip, current)], "success": [entry(self.key, manifest)]}
        )
        if not result.get("succeeded"):
            raise ValueError("concurrent change, retry checkpoint")
        return {"cursor": cursor, "bytes": size, "chunks": len(parts)}

    def load(self, path):
        manifest = self.owner.read(self.key)
        if not manifest:
            return None
        image = hashlib.sha256()
        remaining = manifest["size"]
        with path.open("xb") as out:
            for digest in manifest["chunks"]:
                data = self.owner.read(self.scope.key("pages/" + digest))
                if not data:
                    raise ValueError("missing checkpoint chunk")
                compressed = base64.b64decode(data, validate=True)
                if hashlib.sha256(compressed).hexdigest() != digest:
                    raise ValueError("damaged checkpoint chunk")
                block = zlib.decompressobj()
                raw = block.decompress(compressed, self.CHUNK + 1)
                if not block.eof or block.unused_data or len(raw) != min(remaining, self.CHUNK):
                    raise ValueError("invalid checkpoint size")
                image.update(raw)
                out.write(raw)
                remaining -= len(raw)
        if remaining or image.hexdigest() != manifest["sha256"]:
            raise ValueError("incomplete or damaged checkpoint")
        return manifest["cursor"]


def main():
    shard = None
    for line in sys.stdin:
        message = json.loads(line)
        if shard is None:
            op = message["op"]
            shard = connect(Path(sys.argv[1]), sys.argv[2], op in ("placement", "recover"))
            if op != "recover":
                bind_generation(shard)
            if op in ("capture", "recover"):
                shard = Recovery(shard)
        if message["op"] == "resize_begin":
            shard = Resize(shard, message)
            result = True
        elif message["op"] in ("save_image", "load_image"):
            image = ReplicaImage(shard, message["part"])
            path = Path(message["path"])
            result = image.save(path, message["cursor"]) if message["op"] == "save_image" else image.load(path)
        else:
            result = shard.call(message)
        print(json.dumps(result, separators=(",", ":")), flush=True)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError, KeyError, TypeError) as error:
        sys.exit(f"cluster transport failed: {error}")
