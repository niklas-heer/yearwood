# One hundred million requests

The [paged experiment](../src/paged.rs) stores ticket versions and branch heads in a new SQLite format. The [milestone executable](../examples/milestone.rs) takes a request count. Use Linux with a systemd user manager, cgroup v2, util-linux and about 10 GB of free space. Run these commands from this crate in Bash. For a smoke test set `n=10000` and `trials=1`. Reduce the final two workloads to 10,000 requests each.

```bash
set -e
cargo build --release --locked --example milestone
mkdir -p scratch
work=$(mktemp -d "$PWD/scratch/milestone.XXXXXXXX")
n=100000000
trials=20
run_milestone() {
    systemd-run --user -q --wait --pipe --collect \
        -p MemoryMax=256000000 -p MemorySwapMax=0 -- \
        /usr/bin/prlimit --as=256000000 -- "$PWD/target/release/examples/milestone" "$@"
}
cold_milestone() {
    for file in "$3" "$3-wal"; do
        if test -f "$file"; then
            run_milestone evict "$2" "$file" "$4"
            test "$(fincore -nr -o PAGES "$file")" -eq 0
        fi
    done
    run_milestone "$@"
}
for shape in wide linear; do
    db="$work/$shape"
    run_milestone create "$shape" "$db" "$n"
    run_milestone verify "$shape" "$db" "$n"
    if test "$shape" = linear; then
        for action in retry index oldest; do
            cold_milestone "$action" "$shape" "$db" "$n"
        done
    fi
    for ((trial=0; trial<trials; trial++)); do
        cold_milestone probe "$shape" "$db" "$n"
    done
    for action in random extend resume; do
        cold_milestone "$action" "$shape" "$db" "$n"
    done
done
run_milestone single linear "$work/single" 1000
for shape in ordered mixed; do
    run_milestone create "$shape" "$work/$shape" 1000000
done
```

* `wide` forks a show every ten requests. `linear` appends to branch zero. Each commit groups up to 10,000 decisions. `verify` scans every version and branch head against the expected workload. It also checks the first ten million wide results against the original digest.
* `retry` tests progressively older requests. `index` builds an optional index over consecutive request IDs per branch and block. `oldest` repeats the probes and includes the first request. Without the index the last probe walks the entire history.
* `probe` times startup through the first historical read in microseconds from entry to Rust main. `random` times 10,000 checked lookups. Eviction uses file-specific advice. The page count check stops the run if pages remain resident.
* `extend` forks after the first booking, retries it, changes the second request and exits after commit without closing SQLite. `resume` checks both histories and retries the change. These commands alter the expected version count. Run them last.
* `single` commits each booking individually and verifies the file. The last two runs interleave 10,000 branches with the request index enabled from the start. Only `mixed` permutes the IDs. Both retry the first request on every branch after reopening.

Check `memory.max`, `memory.swap.max` and `memory.events` in the output. The kernel charges cached file pages to the group. `VmHWM` reports peak process residency separately. Remove only the new work directory when finished.

## Relational workload

The [relational example](../examples/relational.rs) creates 256 buyers and one 512-seat show per 10,000 requests. Each show gets one batch of 10,000 single-seat requests in buyer order. Each buyer gets two seats. The remaining requests receive a full-show decline. The long run therefore has 5.12 million sales and 94.88 million declines.

On Linux use the same systemd and cgroup setup as above. Allow at least 12 GB free for this experiment alone. Run `sample` once before `depth`. It appends 1,000 nested forks, each with a write, and leaves branch zero unchanged.

```bash
set -euo pipefail
cargo build --locked --release --example relational --example milestone
mkdir -p scratch
work=$(mktemp -d "$PWD/scratch/shop.XXXXXXXX")
n=100000000
db="$work/shop"
run_shop() {
    systemd-run --user -q --wait --pipe --collect \
        -p MemoryMax=256000000 -p MemorySwapMax=0 -- \
        /usr/bin/prlimit --as=256000000 -- "$PWD/target/release/examples/relational" "$@"
}
run_shop create "$db" "$n"
run_shop verify "$db" "$n"
for trial in {1..20}; do
    target/release/examples/milestone evict linear "$db" "$n"
    test "$(fincore -nr -o PAGES "$db")" = 0
    run_shop probe "$db" "$n"
done
run_shop sample "$db" "$n"
run_shop depth "$db" "$n"
run_shop shuffled "$work/shuffled" 100000
```

For a smoke test set `n=10000`. The count must be a multiple of 10,000. The verifier checks each booking's request, outcome, totals, parent and version against the workload. It scans the records. The separate CLI command `yearwood verify` checks the derived indexes and commit chain.

The cold probe starts at entry to Rust main. It opens the database, checks the head and joins the first sale to its show and buyer. It checks the seat counts and both labels. Historical reads never compile a rule. The original four-byte experiment includes compilation and reads a single record, so the two probes do different work.

The fork probe counts indexed row payload bytes on the child before its first write. It reports file growth for the SQLite write-ahead log (WAL) separately. WAL growth can undercount physical writes when SQLite reuses space. The depth probe takes 21 samples per level on the same connection. The shuffled run permutes unsigned request IDs by multiplying by an odd number. It sells every seat, reopens and retries each batch in reverse order.

### Observations on one Linux host

On 2026-12-14 the first relational implementation processed and verified all 100 million requests under a 256,000,000-byte cgroup limit with swap disabled. Bulk writes took 406.6 seconds in 10,000 booking commits plus two setup commits. The file used 8,064,294,912 bytes. Peak process residency was 52,720 KiB. The cgroup reached its limit including cached pages with zero out-of-memory kills. Verification took 35 seconds.

Across 20 cold starts, the median first join took 3.377 ms and the slowest took 38.985 ms. Across 10,000 random receipt reads the median was 103 microseconds and the 99th percentile was 406 microseconds. Retrying the first request took 499 microseconds.

The original linear workload on this host took 99.3 seconds to write 100 million requests. Its file used 4,312,842,240 bytes before building the optional retry index. It keeps four seat counts and fills one show after three sales. Neither run measures individual durable write latency or predicts performance with many active writers.

On the large relational file a fork added zero indexed row bytes and grew the WAL by 12,392 bytes. The first new buyer grew it by another 16,480 bytes. The shuffled run wrote 100,000 sales in 2.21 seconds and checked all retries in 0.65 seconds. These timings include other activity on the host. Repeat them on the hardware and workload you plan to use.

The original lookup walked the same branches once per row. The reader now shares ancestry across rows and pins one SQLite snapshot. In a paired run through 1,000 forks, the median join fell from 97.1 ms to 28.8 ms. The same optimized join took 63 microseconds at depth one. The cost still grows with depth. The bulk and cold results above predate this change.

### Read scaling on loopback

After the shuffled run, build the release CLI and run the [read test](../tools/read_scale.py) with Python 3.10 or later. Leave the source idle during the test.

```bash
cargo build --release --locked
python3 tools/read_scale.py target/release/yearwood "$work/shuffled"
```

The test starts a writer and two followers on separate files. It waits for both readers to reach version 110,010 and verifies their indexes. After a warmup, eight client processes check 16,000 historical joins per trial over persistent TCP connections. Each result must match the show, buyer, inventory and seat ownership at that version.

On the same host, four trials in order gave the following results. Other processes shared the machine. These short runs measure local read throughput with warm caches. They give no estimate of distributed write throughput or lag during sustained writes.

| Reader processes | Joins per second | Median round trip | 99th percentile |
| --- | ---: | ---: | ---: |
| 1 | 26,608 | 281 µs | 450 µs |
| 2 | 46,655 | 159 µs | 257 µs |
| 2 | 47,419 | 158 µs | 257 µs |
| 1 | 23,227 | 307 µs | 699 µs |

### Verify and restore the large history

Allow about 30 GB free in total for the source, archive, restored file and temporary files. After the relational run above, use the same shell and the release CLI.

```bash
run_capped() {
    systemd-run --user -q --wait --pipe --collect \
        -p MemoryMax=256000000 -p MemorySwapMax=0 -- \
        /usr/bin/prlimit --as=256000000 -- "$PWD/target/release/yearwood" "$@"
}
run_capped verify "$db"
run_capped export "$db" "$work/shop.ywa"
run_capped restore "$work/shop.ywa" "$work/restored.db"
for file in "$db" "$work/restored.db"; do
    run_capped run "$file" '{"op":"head","branch":0}'
    run_capped run "$file" '{"op":"view","version":100010256,"show":9999,"buyer":255}'
    run_capped run "$file" '{"op":"receipt","version":100012256,"id":1}'
done
```

These version numbers assume 100 million requests followed by the nested fork probe. The source and restored root both ended at version 100,010,256. Show 9,999 sold 512 seats and buyer 255 owned two. The deepest branch returned the first receipt at version 10,257.

The measured source included two runs of the fork probe. Export took 75.8 seconds and wrote 5,701,459,779 bytes. Restore took 405.8 seconds including index verification. Both ran under the same memory limit as the bulk workload. The restore used the original branch-head check. The current verifier avoids sorting the history and passed a separate full check on the source. These timings cover local files. The [S3 tests](s3.md) used smaller histories.
