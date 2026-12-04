# First comparison with grouped reads

**Rust missed four of six median targets.** Both engines passed the
checks for all [24 runs](grouped-initial.csv). Rust met the targets when
we included reopen time, but the decision uses the query time alone.

The [grouped workload](../bench/fragmented.md#submit-64-reads-together-on-one-cpu)
starts each phase with a reopen. It submits 64 requests at a time on one
CPU. Both engines must return the same data in the same order as in
the [serial comparison](fragmented.md). The CSV includes the five setup
phases. This test scores only the three grouped read phases.

The times are medians. The ratio divides C++ time by Rust time. A ratio
below 1 means Rust was slower. The next column uses the median of each
run's phase time plus reopen time. The last column counts pairs where
Rust finished the phase at least as fast as C++.

| C++ KiB | Phase | C++ ms | Rust ms | Ratio | With reopen | Rust wins |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 8 | forward | 61.15 | 64.58 | **0.947×** | 1.395× | 1/6 |
| 8 | reverse | 61.12 | 66.62 | **0.917×** | 1.347× | 3/6 |
| 8 | random | 92.81 | 98.78 | **0.940×** | 1.247× | 1/6 |
| 4 | forward | 75.46 | 65.83 | 1.146× | 1.579× | 6/6 |
| 4 | reverse | 76.16 | 66.22 | 1.150× | 1.579× | 6/6 |
| 4 | random | 91.83 | 99.25 | **0.925×** | 1.213× | 0/6 |

We ran six alternating pairs per C++ page size on 2026-12-04 from
07:02:00 to 07:02:21 UTC. We used the same [machine, build settings
and direct I/O mode](fragmented.md#conditions). All 36 Linux Rust
tests passed in debug and Release. Clippy and 12 Python tests passed.
The SHA-256 of `src/tree.rs` was
`ece0b5af7fa276ef4f5339943cf99a88e38c471b4fb8a08b204a41dd2ec5782f`.

In a separate run, the 4,096 random queries made 22 synchronous reads
and submitted 86 asynchronous batches. Each range phase made one
synchronous read and submitted 64 batches. We used the
[system call counting procedure](fragmented.md#how-rust-reduced-the-waits)
with `--grouped` after the Rust database path.
