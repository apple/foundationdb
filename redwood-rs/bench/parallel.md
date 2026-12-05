# Measure Rust read scaling

Compare one, two, four, and eight readers of one committed version.
Run this test after the [single-core comparison](fragmented.md).
The baseline here is **one Rust worker**. The driver keeps the file,
work, expected results, and total reader cache budget fixed.

## Run

Use a Linux block device with direct I/O support. Select eight allowed
CPU IDs on distinct cores. Prefer one NUMA node so all workers have
similar access to memory. Run from the repository root.

```sh
cargo build --manifest-path redwood-rs/Cargo.toml --offline --release \
  --example fragmented --example parallel
python3 -B -m unittest discover -s redwood-rs/bench -p test_parallel.py
taskset -pc $$
lscpu -e=CPU,SOCKET,CORE,NODE
CPUS=26,27,28,29,30,31,24,25
DISK=/path/to/disk
BIN=redwood-rs/target/release/examples
PYTHONPATH=redwood-rs/bench python3 -B -m parallel "$BIN/fragmented" "$BIN/parallel" \
  "$DISK" --cpus "$CPUS" --rounds 3 > parallel.csv 2> parallel.log
```

Expect 132 CSV rows and a summary in the log. Each round visits all
four worker counts. The first count rotates. A run with N workers
uses the first N CPUs in the list. The [driver](parallel.py) checks
Linux package and core IDs. Each [worker](../examples/common/affinity.rs)
pins itself and verifies its allowed CPU before and after the queries.

## Hold the work fixed

The driver [prepares](fragmented.md#change-the-file) one file with
239,056 live rows. Every run uses this file. Each phase opens the
store again, checks `O_DIRECT`, and shares the same committed view
across its workers. The writer cache budget is zero. The reader
caches share **2 MiB total**. The first query can load a small
[shared index](../docs/parallel.md#avoid-repeated-index-reads). Cold
timings and byte counts include that work. Workers divide the rest
of the budget equally. Pinned pages, I/O buffers, and
thread overhead are additional.

The [example](../examples/parallel.rs) divides each workload into eight
fixed input sequences. Each worker owns one or more sequences. The
driver checks the row count and a combined hash in sequence order.
The workers check all returned keys, values, missing points, and range
flags against the [expected data](../examples/common/fragmented.rs).

| Workload | Requests per phase | Cache and access pattern |
| --- | ---: | --- |
| warm point | 2,097,152 | Eight disjoint windows of 1,024 key positions. Visit every position in a fixed permutation. |
| warm forward and reverse | 32,768 each | The same windows, in ranges of 64 positions. |
| cold random | 4,096 | Uniform points with replacement, including misses. |
| cold forward and reverse | 1,024 each | Disjoint intervals of 64 positions in shuffled order. |
| cold sweep and reverse sweep | 256 each | Scan the whole store in intervals of 1,024 positions. |
| grouped random, forward, and reverse | Same counts as the corresponding cold phases | Divide each batch of 64 requests among all workers. |

Warm phases make one untimed pass and repeat each sequence 256 times.
The driver requires zero storage reads by the workers during the timed
pass. Cold phases use the [serial probes and minimum byte counts](fragmented.md#check-the-reads).
The count sums `read_bytes` from each worker’s `/proc/thread-self/io`.
It includes page prefetch.

For grouped reads, a batch takes eight requests from each of the eight
sequences. With four workers, each worker receives 16 requests. It
prefetches the relevant pages, reads and checks its results, then waits
for its peers. All worker counts use the same 64 requests per batch.
In the other cold phases each worker can advance independently.

## Interpret the two times

* `seconds` spans the earliest worker start to the latest worker finish
  after all workers are ready. It includes checks, prefetch, and waits
  between groups.
* `total_seconds` starts before opening the file and ends after all
  threads join and the store closes. It includes affinity setup, the
  warmup pass when applicable, and shutdown. It excludes preparing the
  file and generating the input sequences.

The log reports median times and divides each one-worker median by the
corresponding median for N workers. Values above 1 indicate a speedup.
The exit code checks validity. It does not require a speedup.

On warm data, work includes CPU time for validation and hashing. On
cold data, more readers can also increase I/O concurrency. Fixed
batches limit application requests, but the device queue depth and
cache misses can still change. Linux-reported cores may be virtual.
This test measures read throughput without a concurrent writer.
