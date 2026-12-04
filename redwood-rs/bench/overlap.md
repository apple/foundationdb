# Read a pinned snapshot during durable writes

The [Rust example](../examples/overlap.rs) measures how much time one writer and several readers can save by working together. The reference uses one thread. It commits every update, then reads the old snapshot. The other runs overlap the same work with 1, 2, 4 or 8 reader threads.

## Run on Linux

Run from `redwood-rs` in Bash. Pick nine allowed CPUs on distinct physical cores. Replace the sample CPU IDs below with your selection. Set `DISK` to a directory on a block device that supports direct I/O.

```bash
set -euo pipefail
cargo build --offline --release --example overlap
taskset -pc $$
lscpu -e=CPU,CORE,SOCKET,NODE
DISK=/path/to/disk
cpus=(23 26 27 28 29 30 31 24 25)
work=$(mktemp -d "$DISK/overlap.XXXXXXXX")
echo 'round,readers,read_s,write_s,overlap_s,total_s,read_bytes,old_hash,new_hash' > overlap.csv
for round in 1 2 3; do
  counts=(0 1 2 4 8)
  if (( round == 2 )); then counts=(8 4 2 1 0); fi
  for n in "${counts[@]}"; do
    selected=$(IFS=,; echo "${cpus[*]:0:n+1}")
    row=$(target/release/examples/overlap "$work/store" "$selected")
    echo "$round,$row" >> overlap.csv
    rm "$work/store"
  done
done
rmdir "$work"
```

CPU 23 runs the writer in this example. A reader count of 0 means that CPU also runs the reads. All other counts use one extra CPU per reader. A coordinator thread inherits the writer's CPU and calls [`SharedSnapshot::run`](../src/parallel.rs). It waits for the reader threads to finish. It issues no queries or mutations. The program checks each thread's CPU assignment.

## Work and checks

1. Create 393,216 ordered rows in a fresh file. Each key has 32 bytes and each value has 100 bytes. Close the store. Require a file of at least 32 MiB.
2. Start the total timer, reopen with [direct I/O](../docs/direct.md) and pin the current snapshot. The writer gets a 2 MiB cache. The readers use a separate 2 MiB total budget. Concurrent readers can share cached branch pages within that budget. These budgets exclude other allocations.
3. Visit 2,048 groups of 192 rows in a fixed scattered order. In each group, the writer replaces row 64 and clears rows 65 and 66. It waits for a durable commit every 256 groups. Row numbers start at zero.
4. The readers check the original keys and values of rows 64 through 67 in each group. The total work stays at 2,048 range reads. Require at least 4 MiB of aggregate reader storage reads from `/proc/thread-self/io`.
5. Join the readers, close the store and stop the total timer. Reopen once more and compare every surviving row with the expected value. The 4,096 deleted keys must be absent.

Every run checks both digests. The old result covers 8,192 sampled rows and has digest `17442443983720624128`. The new result covers all 389,120 surviving rows and has digest `844085229958853504`. Each digest sums the rotated products of the value IDs with 1,099,511,628,211, using 64-bit wrapping arithmetic. The sum is independent of worker order.

## Read the timing columns

- `read_s` spans the first reader's start through the last reader's finish. It includes row validation.
- `write_s` covers the mutations and all eight commits.
- `overlap_s` is the intersection of those two elapsed-time intervals. A concurrent run fails unless **all** reader intervals and the writer interval share some time. This measures overlapping activity, including I/O waits.
- `total_s` includes reopen, coordinator and reader setup, joining and close. It excludes initial file creation and final validation.

Compare median total time and writer time separately. Concurrent reads can delay commits. The example verifies correctness and overlap without requiring a speedup. Device caches are outside its control.
