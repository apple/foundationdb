# Batches of 64 independent reads on one CPU

**Rust met all six median targets.** It won each read phase in every
pair, including random points where the [first grouped version](grouped-initial.md)
missed both targets. All [24 runs](grouped.csv) passed the layout,
content, checksum and storage I/O checks.

## Elapsed time

The [grouped workload](../bench/fragmented.md#submit-64-reads-together-on-one-cpu)
uses the same updates, range clears and probes as the
[serial test](fragmented.md). C++ issues 64 reads before it waits.
Rust prefetches the pages for 64 reads and then retrieves the results.
Both engines check each group in the same order. Times include prefetch
and checks. The number of device requests in flight can differ.

The times are medians. The ratio divides C++ time by Rust time. A ratio
below 1 means Rust was slower. The next column uses the median of each
run's phase time plus reopen time. The last column counts pairs where
Rust finished the phase at least as fast as C++.

| C++ KiB | Phase | C++ ms | Rust ms | Ratio | With reopen | Rust wins |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 8 | forward | 63.37 | 45.01 | 1.408× | 2.016× | 6/6 |
| 8 | reverse | 62.06 | 43.95 | 1.412× | 2.050× | 6/6 |
| 8 | random | 93.35 | 82.94 | 1.125× | 1.466× | 6/6 |
| 4 | forward | 74.54 | 41.14 | 1.812× | 2.508× | 6/6 |
| 4 | reverse | 76.43 | 42.23 | 1.810× | 2.437× | 6/6 |
| 4 | random | 86.48 | 75.55 | 1.145× | 1.511× | 6/6 |

We ran six alternating pairs per C++ page size on 2026-12-04 from
07:05:02 to 07:05:23 UTC. We used the same [machine, build settings
and direct I/O mode](fragmented.md#conditions). The five setup phases
also appear in the CSV. Only the three grouped phases count toward the
decision. The times measure complete batches and exclude final close.
They cannot establish latency for individual requests.

## What changed

[The tree](../src/tree.rs) gives branch pages priority in the cache.
It can fetch a small index in one step. [The Linux I/O path](../src/disk.rs)
can now submit up to 256 requests for a grouped read. It resubmits
remaining requests after a short submission.

In a separate [system call count](grouped-io.csv), 4,096 random points
went from 22 synchronous reads and 86 batch submissions to one and
65. Each range phase went from 64 batch submissions to 17. We used
the [counting procedure](fragmented.md#how-rust-reduced-the-waits)
with `--grouped` after the Rust database path.

The driver and both benchmark programs matched
[faaec143e8](https://github.com/apple/foundationdb/commit/faaec143e87e80d8bb6f87168741b02863f66e41).
These are the SHA-256 prefixes of the three Rust files that changed in
the tested build.

| File | SHA-256 prefix |
| --- | --- |
| `src/disk.rs` | `5ea6eed188373318` |
| `src/pager.rs` | `5ee9911ee95eebe7` |
| `src/tree.rs` | `d9b19235599901cb` |

All 36 Linux Rust tests passed in debug and Release. Formatting,
Clippy and 12 Python tests passed.
