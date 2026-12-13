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
