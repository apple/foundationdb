# Single-core comparison with the shared-index build

**Rust reached the C++ median throughput for 94 of 94 phase
comparisons.** We ran the same [six workloads](single-thread.md) with
the [shared-index build](https://github.com/apple/foundationdb/commit/087ec93ae2d8236284e9e38eb342a01000b4ad96).
Each process could use CPU 26 only. The Rust tests used the single-thread
API. The [parallel results](shared.md) use separate read workers.

## Throughput

Each CSV contains every trial. The lowest and highest ratios divide the
C++ median time by the Rust median time for the same phase. A ratio
of 1 means equal throughput. Pair wins count individual phase timings
where Rust finished at least as fast. Only the read phases count in the
grouped and extent tests.

| Workload | C++ KiB | Phases passed | Lowest | Phase with lowest ratio | Highest | Pair wins |
| --- | ---: | ---: | ---: | --- | ---: | ---: |
| [warm](retest-shared/warm.csv) | 8 | 6/6 | 1.185× | mixed | 2.231× | 18/18 |
| [warm](retest-shared/warm.csv) | 4 | 6/6 | 1.801× | mixed | 2.372× | 18/18 |
| [cold](retest-shared/cold.csv) | 8 | 5/5 | 1.089× | random | 1.945× | 15/15 |
| [cold](retest-shared/cold.csv) | 4 | 5/5 | 1.095× | random | 2.661× | 15/15 |
| [shapes](retest-shared/shapes.csv) | 8 | 12/12 | 1.036× | low point | 2.062× | 69/72 |
| [shapes](retest-shared/shapes.csv) | 4 | 12/12 | 1.051× | low prefix | 3.081× | 70/72 |
| [fragmented](retest-shared/fragmented.csv) | 8 | 13/13 | 1.072× | clear | 3.314× | 39/39 |
| [fragmented](retest-shared/fragmented.csv) | 4 | 13/13 | 1.057× | random | 3.425× | 39/39 |
| [grouped](retest-shared/grouped.csv) | 8 | 3/3 | 1.112× | random | 1.387× | 17/18 |
| [grouped](retest-shared/grouped.csv) | 4 | 3/3 | 1.163× | random | 1.755× | 18/18 |
| [extents](retest-shared/extents.csv) | 8 | 8/8 | 1.126× | random | 3.372× | 24/24 |
| [extents](retest-shared/extents.csv) | 4 | 8/8 | 1.029× | point | 3.386× | 24/24 |

Rust was faster in 366 of 372 paired timings. The six slower timings
were for point or prefix reads in the shape trials and for grouped
random reads. The narrowest median lead was 2.9% for point reads on
fragmented extents with 4 KiB C++ pages.
Including measured reopen time also met every median target.
For example, the full forward scan after scattered updates took
207 ms in Rust and 371 ms in C++ with 8 KiB pages. Both returned
239,056 rows.

## Commands and checks

Use the [warm](../bench/README.md), [ordered cold](../bench/cold.md),
[record shape](../bench/shapes.md) and [fragmented](../bench/fragmented.md)
commands for each C++ page size. We selected six pairs per size for
grouped reads and record shapes because the [previous comparison](retest.md)
had small leads in those short tests. The other four workloads used
three pairs per size. We ran warm with `--direct` and fragmented in
default mode, with `--grouped` and with `--extents`.

All 96 runs passed the content checks. Both engines verified direct
I/O. The cold queries met the storage-read thresholds. Each extent
copy matched the original file's length and SHA-256. We checked the
saved counts, expected hashes and phase lists again after timing.

The trials ran on 2026-12-04 from 07:30:18 to 07:38:33 UTC under the
same [build and machine conditions](fragmented.md#conditions).
The SHA-256 hashes of the engine and benchmark sources matched the
tested revision. We also tested the two test-only files updated during
the measurements. Host and device caches were outside our control.

## Linux correctness checks

To repeat the checks, run these commands from `redwood-rs`, with `TMPDIR` on
the same ext4 device. The C++ test binary included the optional
benchmark and layout probe.

```sh
cargo test --offline
cargo test --offline --release
cargo fmt --check
cargo clippy --offline --all-targets -- -D warnings
python3 -B -m unittest discover -s bench -p 'test_*.py'
../build/bin/fdbserver_kvstore_test --seed 42 --filter /redwood/correctness/
```

All **40 Rust tests** passed in each profile, including four parallel
reader tests. Formatting, Clippy and **16 Python driver tests** passed.
We checked all 42 source and test file hashes after the tests.

All **four C++ tests** selected by the prefix passed on CPU 26 in a
private temporary directory on ext4.

- `/redwood/correctness/btreeCloseWithQueuedCommits`
- `/redwood/correctness/unit/RedwoodRecordRef`
- `/redwood/correctness/unit/pageCacheResize`
- `/redwood/correctness/unit/readOnlyPageFuture`

The prefix excludes the `Lredwood` tests. This check did not run a
distributed FoundationDB cluster.
