# Direct reads after reopen

**Rust met the median throughput target in all five phases against both
C++ page sizes.** All 24 runs passed the content, checksum and storage-read
checks. Both engines read a store with 132 MiB of logical data and an 8 MiB
engine cache. Each phase began with a fresh reopen. Rust used 4 KiB pages.
C++ used its default 8 KiB pages and then 4 KiB pages.

## Query times

The [raw measurements](cold.csv) include six alternating pairs per page
size. Times are median seconds. The ratio divides the C++ median query time
by the Rust median query time. The next column uses the median of each
run's reopen time plus query time. The final column counts pairs where
Rust finished the queries at least as fast as C++.

| C++ page KiB | Phase | C++ s | Rust s | Ratio | With reopen | Rust wins |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 8 | Point | 3.551 | 3.202 | 1.109× | 1.118× | 6/6 |
| 8 | Forward | 3.285 | 1.959 | 1.677× | 1.692× | 6/6 |
| 8 | Reverse | 3.364 | 1.903 | 1.768× | 1.793× | 6/6 |
| 8 | Sweep | 1.419 | 0.807 | 1.759× | 1.796× | 6/6 |
| 8 | Random | 6.712 | 6.105 | 1.099× | 1.105× | 6/6 |
| 4 | Point | 3.351 | 3.090 | 1.085× | 1.094× | 6/6 |
| 4 | Forward | 4.677 | 1.878 | 2.491× | 2.505× | 6/6 |
| 4 | Reverse | 4.744 | 1.893 | 2.506× | 2.521× | 6/6 |
| 4 | Sweep | 1.820 | 0.773 | 2.354× | 2.391× | 6/6 |
| 4 | Random | 6.472 | 5.920 | 1.093× | 1.098× | 6/6 |

## Storage reads

Reopen time and byte count are medians across phases.
The other columns give median storage reads during the named phase.
The Rust row pools both sets of six runs.

| Engine | Reopen ms | Reopen bytes | Point MiB | Forward MiB | Reverse MiB | Sweep MiB | Random MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| C++ 8 KiB | 32.74 | 1,069,056 | 64.52 | 59.59 | 60.02 | 111.52 | 121.01 |
| C++ 4 KiB | 30.95 | 532,480 | 32.52 | 44.46 | 44.93 | 114.52 | 61.50 |
| Rust 4 KiB | 1.10 | 8,192 | 32.51 | 45.71 | 45.71 | 111.82 | 62.18 |

## Why the sweep improved

The [first sweep](cold-initial.md) waited for each 4 KiB leaf read. The
[scan](../src/tree.rs) now groups adjacent leaves. The [pager](../src/pager.rs)
reads the group in one request and checks each page. Against default C++
pages, the Rust median fell from 10.426 s to 0.807 s.

A separate [system call count](cold-reads.csv) recorded 28,505 Rust
`pread64` calls in the initial sweep and 1,455 in the new sweep.
Total bytes rose from 111.35 MiB to 111.82 MiB. Each engine still returned
the same 1,048,576 keys and values.

Rust now reads two headers on reopen. It checks the tree path on each read
and [rebuilds the free list](../src/lib.rs) before the first commit. A
read-only session skips that work. The cost to resume writing moves to
the first commit and is outside these timings.

To reproduce the counts, build the Rust example at the
[initial revision](https://github.com/apple/foundationdb/commit/8ca68eaec4d3ec86978998d2a7d37808b63521eb)
and again at the tested revision. In each checkout, use a new database path.

```sh
strace -f -s 32 -e trace=pread64,openat,write -o reads.log \
  taskset -c "$CPU" redwood-rs/target/release/examples/cold "$DISK/store"
```

In each phase, the first two opens of `/proc/self/io` bracket the reopen.
The next two bracket the queries. We counted `pread64` calls within each
pair of opens and summed their return values. The sums matched the byte
counters. None of the trace timings enter the comparison.

## Conditions and validation

We compared the [tested revision](https://github.com/apple/foundationdb/commit/13efca206722b70be9466984f31d92c03c945d9b)
against the unchanged [C++ engine](https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp).
The source hashes on the test machine matched those revisions. The
[commands and workload](../bench/cold.md) use the same probes in both engines.

- Measurements ran on 2026-12-03 from 23:24:08 to 23:31:13 UTC. Each
  process used CPU 26 on an AMD EPYC Milan VM running Linux 6.8.0-147.
  Samples of the baseline processes showed that the one Rust thread and
  all three C++ threads could run only on that CPU.
- Each process created a fresh file on the same ext4 virtual block device.
  The programs checked `O_DIRECT` on the file descriptors and reported
  `read_bytes` from `/proc/self/io`. C++ range prefetch was enabled.
- C++ used Clang 18.1.3 Release with `-O3 -mavx`, libstdc++ and the
  system allocator. Rust 1.98.0 used Release with thin LTO and one code
  generation unit. Neither timed build used a sanitizer or a profiler.
- All 31 Linux Rust tests passed with `TMPDIR` on ext4 and
  `cargo test --offline --release`. All five Python driver tests passed.

Direct I/O bypasses the Linux file data cache. The counters cannot show
which reads reached physical media. The VM, device and hypervisor caches
were outside our control. These results cover serial reads from a store
loaded in key order. Fragmented leaves may offer fewer chances to combine
reads. We did not measure cold writes, concurrent readers or tail latency.
See the separate [warm regression check](warm-after-cold.md).
