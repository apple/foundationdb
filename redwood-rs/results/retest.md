# Single-core check after adding parallel readers

**Rust met all 94 single-core median throughput targets again.** The
[tested engine](https://github.com/apple/foundationdb/commit/a5805c70c2838fcce752b4fa10e2c08b22e59d97)
supports shared snapshots. These trials used one logical CPU and the
same public storage calls as the [original comparisons](single-thread.md).
No Rust read workers ran during these trials.

## Results

Each linked CSV contains all three alternating pairs for each page size.
The ratio divides C++ median time by Rust median time for the same phase.
A phase passes at 1 or higher. Pair wins count individual phase timings
where Rust finished at least as fast as C++. Untimed checks and setup
writes for the grouped and extent trials are excluded from these counts.

| Workload | C++ KiB | Phases passed | Lowest | Phase with lowest ratio | Highest | Pair wins |
| --- | ---: | ---: | ---: | --- | ---: | ---: |
| [warm](retest/warm.csv) | 8 | 6/6 | 1.226× | mixed | 2.297× | 18/18 |
| [warm](retest/warm.csv) | 4 | 6/6 | 1.715× | mixed | 2.401× | 18/18 |
| [cold](retest/cold.csv) | 8 | 5/5 | 1.084× | random | 2.044× | 15/15 |
| [cold](retest/cold.csv) | 4 | 5/5 | 1.095× | random | 2.666× | 15/15 |
| [shapes](retest/shapes.csv) | 8 | 12/12 | 1.064× | low prefix | 2.244× | 36/36 |
| [shapes](retest/shapes.csv) | 4 | 12/12 | 1.088× | low point | 3.400× | 36/36 |
| [fragmented](retest/fragmented.csv) | 8 | 13/13 | 1.115× | random | 3.658× | 39/39 |
| [fragmented](retest/fragmented.csv) | 4 | 13/13 | 1.085× | random | 3.559× | 39/39 |
| [grouped](retest/grouped.csv) | 8 | 3/3 | 1.285× | random | 1.529× | 9/9 |
| [grouped](retest/grouped.csv) | 4 | 3/3 | 1.044× | random | 1.913× | 9/9 |
| [extents](retest/extents.csv) | 8 | 8/8 | 1.109× | random | 3.281× | 24/24 |
| [extents](retest/extents.csv) | 4 | 8/8 | 1.049× | point | 3.121× | 23/24 |

Rust won 281 of 282 paired phase timings. C++ won one of three
point trials with fragmented extents and 4 KiB pages.
Including measured reopen time also met every median target.
The narrowest median lead was 4.4% for random reads in groups of 64
against 4 KiB C++. Short storage tests can vary between runs.

## Validation and conditions

Each of the 72 runs passed its driver's content checks. Both programs
verified direct I/O. Extent copies matched their original file hashes.
All recorded cold-read phases met their driver’s storage-read thresholds.
We also checked the saved CSV counts, checksums and phase lists.

We ran the [warm](../bench/README.md), [ordered cold](../bench/cold.md),
[record shape](../bench/shapes.md) and [fragmented](../bench/fragmented.md)
commands with `--pairs 3` and each C++ page size. We used `--direct`
for warm reads and writes. We ran the fragmented driver in its default
mode, with `--grouped` and with `--extents`.

The trials ran on 2026-12-04 from 07:13:33 to 07:21:07 UTC under
the same [machine and build conditions](fragmented.md#conditions).
We verified SHA-256 hashes of the Rust engine and both sets of
benchmark sources against the tested revision. These results apply to
these workloads and this VM. Host and device caches were outside our
control.
