# Coordinate writes across machines

Use `yearwood cluster` to share a history across clients with separate local files. Each shard has its own ordered history. One etcd group agrees on the next commit for that shard. The clients can use any healthy member. A three-member group can keep committing after one member fails.

This is an experimental integration. All measured failures used real processes on a single Linux host. Before relying on it, test your network, storage capacity, certificate rotation and disaster recovery. The local `commit` command uses a different protocol and cannot elect a leader.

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

## Ordering and limits

The client reads the shard tip, catches up its replica and checks the requested branch head before planning. It sends an [etcd transaction](https://etcd.io/docs/v3.6/learning/api/#transaction) that compares the previous tip and checks that no successor exists. The transaction writes the complete commit and new tip together. A lost comparison causes a refresh. The local file stays unchanged until the client learns of a committed decision. Independent clients can recover the same prefix without rerunning Morrow.

- Add shards by assigning independent databases to separate groups in the configuration. The caller chooses the shard. Branch IDs, receipts and transactions stay inside it. There are no cross-shard transactions or automatic moves.
- The transport needs Python 3 and limits a commit to 768 KiB of compact JSON before base64 encoding. Large embedded commits may exceed this limit. Test seeding before switching clients.
- The entire history occupies space in etcd as well as local replicas. Monitor the backend quota. The 100-million-request embedded measurement does not establish cluster capacity.
- The client checks certificates and cluster identity. It assumes administrators preserve the shard keys and never roll the cluster back under active clients. Protect and back up the authoritative group. A local archive recovers a known prefix only.

## Branch and replay through the coordinator

Use the same shard and a dedicated replica on each client. The coordinator supports `fork`, `start_replay`, `resume_replay` and [decision comparisons](agent.md#inspect-individual-decisions). Add a unique unsigned `id` to each `fork` or `start_replay` request. The two operations share one ID space per shard, separate from batch IDs.

For example, start at version 2 of a seeded pricing demo and replay the original orders through version 50.

```sh
yearwood cluster config.json east east.db '{"op":"start_replay","id":9,"from":2,"tip":50,"replacement":{"op":"function","name":"price","source":"pub pure fn apply(total: Int, units: Int) -> Int { if units >= 3 { total - total / 10 } else { total } }"}}'
```

Use the returned branch in a request such as `{"op":"resume_replay","branch":207,"limit":40}`. Each successful call advances one page or returns the completed checkpoint. Continue until `through` equals `tip`. Pass the final checkpoint version to `impact`. The original branch stays writable throughout.

The client plans the changes against a synchronized replica. A single conditional etcd transaction publishes the commit, new cursor and branch creation receipt together. Retrying creation after losing a reply returns the same branch even on another client. Reusing an ID with different input fails. Keep the etcd keys when recovering the cluster. A database export contains the branches and checkpoints but omits the coordinator's branch creation receipts.
