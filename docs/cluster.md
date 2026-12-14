# Coordinate writes across machines

Use `yearwood cluster` to share a history across clients with separate local files. Each shard has its own ordered history. One etcd group agrees on the next commit for that shard. The clients can use any healthy member. A three-member group can keep committing after one member fails.

This is an experimental integration. The etcd fault tests used real processes on a single Linux host. The [two-machine test](recovery-tests.md#recover-a-lost-reply-on-two-machines) covered the separate follower protocol. Before relying on it, test your network, storage capacity, certificate rotation and disaster recovery. The local `commit` command uses a different protocol and cannot elect a leader.

## Run the fault test

Use Python 3.11 or later, OpenSSL 3 and an etcd 3.6 server binary. The test creates temporary certificates and six server directories. It binds only to loopback and stops every process it started. No existing cluster or credentials are required.

```sh
cargo build --locked --release
python3 -B tools/test_cluster.py target/release/yearwood "$(command -v etcd)"
```

The [test](../tools/test_cluster.py) starts two independent three-member groups. It checks a seed and retry, rejects a client certificate from a different authority and rejects an unexpected cluster ID. Two writers race from one head. The test kills the elected leader and writes again after a new election. It rebuilds an empty replica and retries the winning request. With a second member down, writes fail on that shard while another shard still accepts them. The test restarts both members and verifies every local copy.

## Connect a client

Each endpoint must run the [etcd v3 HTTPS gateway](https://etcd.io/docs/v3.6/dev-guide/api_grpc_gateway/). Require [mutual TLS](https://etcd.io/docs/v3.6/op-guide/security/) for clients and peers. Restrict each client to a trusted group. The client certificate authenticates the holder to etcd. Anyone with direct write access to the namespace can bypass Yearwood. Keep keys outside the repository and restrict file access to the client account.

Supply a private JSON file with the decimal cluster ID from the endpoint status. Replace the example addresses, ID and file paths. Relative paths resolve from the configuration file.

```json
{
  "shards": {
    "east": {
      "cluster_id": "123456789",
      "endpoints": ["https://one.example:2379", "https://two.example:2379", "https://three.example:2379"],
      "ca": "ca.crt",
      "cert": "client.crt",
      "key": "client.key"
    }
  }
}
```

Use a dedicated replica file per shard and client. To move an existing history, first stop local writes and seed an empty shard. Repeat the seed command after an interruption. Keep other writers offline until it finishes. Skip seeding for a new empty history.

```sh
yearwood cluster config.json east existing.db '{"op":"seed"}'
yearwood replica east.db
yearwood cluster config.json east east.db '{"op":"head","branch":0}'
```

For an empty history, the first batch can expect version 0. For a seeded history, use the actual head and choose an unused batch ID.

```sh
yearwood cluster config.json east east.db '{"op":"write_once","branch":0,"expected":0,"id":71,"commands":[{"op":"buyer","id":9,"name":"Lee"}]}'
```

Successful writes return a [retry receipt](coordination.md). If a response goes missing, retry the same request unchanged on any synchronized client. Reads accept `head`, `at`, `receipt`, `view`, `schema`, `get`, `select` and `diff`. Use `run` on a closed local replica for offline reads. It may lag.

## Start a replica from a checkpoint

A checkpoint saves a verified copy of a replica with indexes already built. Use a dedicated replica that no service has open. Run the first command on a caught-up client and the second on a new client with an unused path.

```sh
yearwood cluster config.json east east.db '{"op":"checkpoint"}'
yearwood cluster config.json east new.db '{"op":"bootstrap"}'
yearwood verify new.db
```

The first command catches up the replica, copies the closed file and verifies the copy. It compresses the file in 512 KiB chunks, reads each chunk back and publishes the manifest if the shard tip still matches. Retry if a writer advanced the tip during verification.

The new client checks every chunk and the full file digest, opens the indexes and checks the recorded cursor. It then applies only later commits. The reply reports the starting checkpoint and final cursor. Without a checkpoint it starts at version zero. A damaged checkpoint stops the download. Publish a new checkpoint from a verified replica or create a blank replica with `yearwood replica` to fetch the log directly.

For partitioned tables, run `yearwood partition config.json demo cache '{"op":"checkpoint"}'`. New cache directories automatically use the latest checkpoint of each partition. Every read still checks the requested snapshot. One failed checkpoint can leave earlier partitions with newer images.

Checkpoints require trusted operators and compatible native database formats. They transfer the complete indexed file and consume space in the coordinator's etcd group. Old chunks remain there. Check quotas before uploading. Keep [portable backups](#recover-a-coordinated-history) for recovery.

## Ordering and limits

The client reads the shard tip and storage placement together, catches up its replica and checks the requested branch head before planning. It sends an [etcd transaction](https://etcd.io/docs/v3.6/learning/api/#transaction) that checks the previous tip, placement and absence of a successor. The transaction publishes the commit or its verified address together with the new tip. A lost comparison causes a refresh. The local file stays unchanged until the client learns of a committed decision. Independent clients can recover the same prefix without rerunning Morrow.

- Add shards by assigning independent databases to separate groups in the configuration. Choose a shard directly or use [tenant placement](#place-independent-histories-automatically). Branch IDs, receipts and transactions stay inside it. For atomic writes and automatic moves across groups, create a [partitioned database](partitions.md).
- The default transport needs Python 3 and limits an inline commit to 768 KiB of compact JSON before base64 encoding. Large embedded commits may exceed this limit. Test seeding before switching clients.
- By default the entire history occupies space in etcd as well as local replicas. [Object storage](#keep-large-commits-in-object-storage) limits etcd growth to references and receipts. Monitor the backend quota. The 100-million-request embedded measurement does not establish cluster capacity.
- The client checks certificates and cluster identity. It assumes administrators preserve the shard keys and never roll the cluster back under active clients. Protect and back up the authoritative group. A local archive recovers a known prefix only.

## Branch and replay through the coordinator

Use the same shard and a dedicated replica on each client. The coordinator supports `fork`, `start_replay`, `resume_replay` and [decision comparisons](agent.md#inspect-individual-decisions). Add a unique unsigned `id` to each `fork` or `start_replay` request. For a retryable replay page, give `resume_replay` a fresh ID as well. These operations share one ID space per shard, separate from batch IDs.

For example, start at version 2 of a seeded pricing demo and replay the original orders through version 50.

```sh
yearwood cluster config.json east east.db '{"op":"start_replay","id":9,"from":2,"tip":50,"replacement":{"op":"function","name":"price","source":"pub pure fn apply(total: Int, units: Int) -> Int { if units >= 3 { total - total / 10 } else { total } }"}}'
```

Use the returned branch in a request such as `{"op":"resume_replay","branch":207,"limit":40,"id":10}`. Advance the ID for each new page. Repeat the same ID and body after a lost reply. A completed replay returns its final checkpoint without writing a new receipt. Continue until `through` equals `tip`. Pass the final checkpoint version to `impact`. The original branch stays writable throughout.

The client plans the changes against a synchronized replica. A single conditional etcd transaction publishes the commit, new cursor and branch creation receipt together. Retrying creation after losing a reply returns the same branch even on another client. Reusing an ID with different input fails. Use a [coordinated backup](#recover-a-coordinated-history) when recovering the cluster. A database export contains the branches and checkpoints but omits the coordinator's branch creation receipts.

## Place independent histories automatically

Give each customer database a tenant name. Add `"directory":"east"` and `"placement":["east","west"]` alongside the top-level `shards` field. Configure both groups. Use the same directory on every client.

```sh
yearwood replica shop7.db
yearwood cluster config.json @shop7 shop7.db '{"op":"placement"}'
yearwood cluster config.json @shop7 shop7.db '{"op":"head","branch":0}'
```

The first command using `placement` selects a group by hashing the tenant name with each candidate and choosing the largest hash. A conditional directory write records the winner and cluster ID. Concurrent allocators read back the same choice. A read before allocation fails. Each tenant has its own branch and receipt namespace. Use a separate local file for each one.

Add groups to the placement list to accept new databases. Existing assignments stay fixed even when you remove a group from that list. Keep the assigned group in `shards`. A missing group or changed ID stops the client. This distributes independent databases. A single busy database still has one commit order.

The directory must have quorum when a client resolves a tenant. Back up the directory with its assignments. Replacing it with an empty directory could split a tenant across groups. These names separate histories. All authorized etcd clients still need to trust one another.

## Spread a seeded history across groups

After [seeding a local file](#connect-a-client), you can keep the shard running while distributing its table rows across groups. The coordinator stays on its original group. All clients keep the same scope, logical commit order, branch numbers and retry receipts.

Upgrade every client and service first. Add both groups to `shards` and set `"placement":["east","west"]`. Keep the old groups and any object buckets accessible until the copy finishes and existing readers have caught up. Run this operator command from a trusted client. Use a shard name or an existing tenant name such as `@shop7`.

```sh
yearwood cluster config.json east east.db '{"op":"repartition","buckets":2,"limit":64}'
```

Repeat the command until `ready` is true. Each invocation moves up to `limit` commits (1 to 1,024). The reply shows `copied` for this invocation, the last version moved in `through` and the original cutoff in `end`. New writes go to the selected groups as soon as the coordinator records the cutoff. Concurrent appends leave `end` unchanged. The client verifies each old commit at its new location before updating that address and the checkpoint together. If a target is unavailable, restore access and run the same command again. Switching targets starts a fresh pass.

Choose 1 to 32 [storage buckets](partitions.md#spread-existing-rows-across-groups). Table puts, deletes and Morrow results follow the row key. Other records, including vector calculations, use bucket zero. Each target group uses its configured object store or holds fragments in etcd. Allow 768 KiB per inline fragment and 64 MiB per assembled commit. For large histories, configure object storage on every target before starting. Keep the bucket assigned to each group stable. The operator command checks group identity. It cannot guarantee that future writes will fit.

Use a [checkpoint](#start-a-replica-from-a-checkpoint) to skip replaying earlier commits on a fresh replica. Check it with `yearwood verify` and compare its cursor with the source before retiring a group. Keep the original coordinator running. Use [coordinated backup and restore](#recover-a-coordinated-history) to move the coordinator to a different namespace. The `cluster-serve` endpoint refuses placement changes.

## Keep large commits in object storage

Add an `objects` field inside the chosen shard configuration. For a test with an existing [Moto bucket](s3.md), use the following value.

```json
{"bucket":"cluster-objects","endpoint_url":"http://127.0.0.1:5000"}
```

For regional S3 use `aws_region` in place of `endpoint_url`. If any group in the configuration uses object storage, install uv on every client. Yearwood uses it to run boto3. Each new commit uses one or more immutable objects under `commits/sha256/`. The client checks the stored bytes before publishing the digest and size in etcd. Readers check both before applying a commit. Existing inline entries remain readable. Each object holds up to 8 MiB. The transport accepts up to eight parts per commit, or 64 MiB of compact JSON with non-ASCII characters escaped. For multiple parts it checks each part and the assembled length and digest. Allow memory for the complete transaction on both sides. Larger embedded transactions still need offline transfer.

Keep the bucket available to every client and protect it separately from the directory and etcd keys. A lost comparison can leave an unused object. Yearwood never deletes one. A missing object stops a replica at the last verified commit. Repair it from a trusted copy with the same digest. The bucket now holds live history. Take independent backups.

The combined test uses disposable storage. Set `TMPDIR` to an existing disk directory with space for six etcd members.

```sh
uv run --no-project --with boto3==1.44.23 --with 'moto[server]==5.2.7' \
  python -B tools/test_cluster.py target/release/yearwood "$(command -v etcd)" --objects
```

The test seeds a commit larger than the inline limit, corrupts it, removes it and restores it. It checks that a new replica stays empty until repair. A second client then compares 51,200 recalculated charges. The test adds a nine-megabyte transaction, backs up the whole scope, deletes the live objects and restores from a separate bucket.

## Serve a shard to application clients

Run two Yearwood services on separate replica files. Only the services need the cluster configuration and etcd keys. Give each service and client its own [TLS identity](service.md#authenticate-connections). Both `cluster-serve` and `cluster-call` require mutual TLS. Use a dedicated certificate authority for the applications that can read and write this history. Without a [certificate policy](service.md#restrict-a-client-certificate), every trusted client can submit changes and read all versions.

```sh
yearwood replica primary.db
yearwood replica fallback.db
YEARWOOD_TLS_DIR=./node-a yearwood cluster-serve config.json east primary.db 127.0.0.1:7400
```

In a second terminal, start the other endpoint.

```sh
YEARWOOD_TLS_DIR=./node-b yearwood cluster-serve config.json east fallback.db 127.0.0.1:7401
```

In a third terminal, use the actual decimal cluster ID and shard name. For an assigned tenant, use its placement cluster ID followed by `/@shop7`.

```sh
export YEARWOOD_TLS_DIR=./client
scope=123456789/east
addresses=127.0.0.1:7400,127.0.0.1:7401
yearwood cluster-call "$scope" "$addresses" '{"op":"head","branch":0}'
```

The client checks the scope on each authenticated connection before sending the request. It tries up to eight numeric addresses in order. If no endpoint confirms a mutation, keep the same ID and payload for the retry. Without a page ID, a timed-out replay may already have advanced. Its next call continues from the latest checkpoint.

The service catches up before announcing its address. Current heads and writes require a majority. The service can answer queries about versions it has already verified during a quorum outage. For newer versions it first catches up, then checks the certificate grant against the requested branch. A local replica can lag.

The service accepts the [JSON line protocol](service.md#protocol) with cluster operations. Run `seed` and `placement` directly as the operator. Run [online backup](s3.md#back-up-a-running-writer) from a local client with its own certificate. For a remote service, bind an explicit interface and use the matching IP address in the certificate. Keep the listener on a trusted network. Automated tests use loopback.

## Measure coordinator requests

Each gateway keeps an authenticated connection to the coordinator. It checks the cluster ID on that connection before sending a mutation and validates each response. A lost transaction reply leaves the result uncertain. Retry with the original ID and body.

Run `python3 -B tools/cluster_scale.py "$(command -v etcd)" target/release/yearwood`. You can supply several binaries. Each uses a fresh history on the same three-member group. One authenticated client asks for the current head and then submits conditional writes. The script discards ten warmups per operation, times 100 requests and checks retry receipts outside the timed interval.

In one local run, reusing connections reduced median head latency from 3.72 to 1.66 ms. Median write latency fell from 26.42 to 17.48 ms. The corresponding p95s fell from 5.14 to 2.76 ms and from 52.99 to 31.41 ms. The baseline was `22c41d0`. All processes shared a host with another storage test.

## Recover a coordinated history

Use `cluster-backup` to capture a shard, an `@tenant` or a `+partitioned` database while clients keep writing. This operator command includes the coordinator's retry receipts and the contents of referenced commit objects. For partitioned tables it also saves pins, branch mappings and replay progress. It leaves out credentials, unused objects and unrelated tenants.

```sh
digest=$(yearwood cluster-backup config.json +demo demo.ywc)
yearwood cluster-restore recovery.json +restored demo.ywc "$digest"
yearwood partition recovery.json restored empty-cache '{"op":"state"}'
```

For a single history, use a configured shard name or `@tenant` on both sides. A restore can move a shard into a new tenant. For partitioned data both names must start with `+`. The new configuration chooses the physical storage groups. It can use different machines, certificates and buckets. Keep the digest separate from the archive and protect both. Archive contents include all branches in plaintext.

The operator pins the source tips at one etcd revision. Immutable commit links supply the history. Receipts come from the same directory revision. If etcd compacts it before the last receipt page arrives, take a fresh backup. Yearwood rebuilds and verifies a temporary replica of each history before publishing the archive. Budget disk space for the archive and the largest replica.

Restore checks a private copy against the trusted digest. It stages the recovered history under a fresh prefix, verifies the records and indexes, then claims the destination in one conditional operation. A failed transfer can leave unreachable staging keys or a tenant allocation. It cannot replace an existing history. Use a fresh cache and check the new scope before switching clients. Keep the original groups and their own infrastructure backups until you have tested recovery.

To store this archive on S3, add `--cluster-config` to [backup and restore](s3.md). The following example uses the local emulator.

```sh
digest=$(yearwood s3 backup --cluster-config config.json --endpoint-url http://127.0.0.1:5000 east backups east-1)
yearwood s3 restore --cluster-config recovery.json --endpoint-url http://127.0.0.1:5000 --manifest-sha256 "$digest" backups east-1 @restored
```

The S3 command returns the manifest digest. Keep it with the backup name. Use a bucket independent of live commit storage. Automated `protect` and `recover` drills still operate on application archives. Restoring a coordinated backup requires an explicit new destination.
