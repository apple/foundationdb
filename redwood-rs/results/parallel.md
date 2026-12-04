# How read throughput changes with more Rust workers

**Eight workers completed warm queries 6.62–7.72 times as fast as
one worker.** Independent cold points and short ranges improved
3.73–3.90 times. Four workers were fastest on full scans. With 64
requests per group, four and eight workers were slower than one.

These comparisons use the [same Rust engine](https://github.com/apple/foundationdb/commit/a5805c70c2838fcce752b4fa10e2c08b22e59d97)
at all worker counts. See the separate [one-core C++ comparison](retest.md)
and [concurrent writer timings](overlap.csv).

## What the workers share

Each worker reads the same committed version through a
[shared snapshot](../docs/parallel.md). The total reader cache budget
is 2 MiB. With eight workers, each worker has 256 KiB. They have
separate decoded pages and I/O buffers. Root pages, live views and
buffers can take additional memory.

Consider the 4,096 random points. One worker took 1,421 ms to issue
and check them one at a time. Eight workers took 364 ms. When one
worker could issue requests in groups of 64, it took only 86 ms.
Splitting each group among eight workers raised that time to 378 ms.
It also increased storage reads from 14.97 to 52.07 MiB.

With grouped reads, the number of requests per group stays fixed.
Workers wait for their peers before starting the next group.
Smaller local caches and duplicate page reads can offset any gain
from dividing the work. These measurements do not isolate the cost
of each effect.

## How to read the tables

Each time is the median of three rounds. The speedup columns divide the
one-worker median by the median for the indicated number of workers.
A ratio below 1 means the extra workers took longer. Query time includes
result checks, prefetch and waits between groups. The second table also
includes open, thread setup, warmup, joining and close. The third sums
storage reads across the workers. Warm queries read zero storage bytes.

## Query time

| Phase | 1 reader ms | 2 readers | 4 readers | 8 readers | 8 readers ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| warm_point | 820.7 | 1.99× | 3.86× | 7.40× | 111.0 |
| warm_forward | 86.5 | 2.00× | 3.81× | 6.62× | 13.1 |
| warm_reverse | 87.5 | 2.04× | 3.74× | 7.72× | 11.3 |
| forward | 471.5 | 1.77× | 2.89× | 3.81× | 123.8 |
| grouped_forward | 39.6 | 0.92× | 0.30× | 0.32× | 122.2 |
| reverse | 474.4 | 1.75× | 2.83× | 3.73× | 127.3 |
| grouped_reverse | 41.4 | 1.02× | 0.32× | 0.34× | 121.6 |
| sweep | 213.0 | 1.83× | 2.82× | 2.67× | 79.7 |
| reverse_sweep | 221.6 | 1.84× | 3.10× | 2.83× | 78.3 |
| random | 1,421.2 | 1.85× | 3.01× | 3.90× | 364.2 |
| grouped_random | 86.3 | 1.15× | 0.30× | 0.23× | 377.8 |

## Time including setup and close

| Phase | 1 reader ms | 2 readers | 4 readers | 8 readers | 8 readers ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| warm_point | 958.2 | 1.96× | 3.58× | 6.00× | 159.6 |
| warm_forward | 170.8 | 1.92× | 2.47× | 2.76× | 61.9 |
| warm_reverse | 161.0 | 1.70× | 2.17× | 3.11× | 51.8 |
| forward | 507.1 | 1.74× | 2.48× | 3.05× | 166.1 |
| grouped_forward | 72.8 | 1.10× | 0.44× | 0.46× | 158.2 |
| reverse | 499.0 | 1.73× | 2.45× | 2.98× | 167.7 |
| grouped_reverse | 81.7 | 1.43× | 0.50× | 0.50× | 163.0 |
| sweep | 232.6 | 1.69× | 2.15× | 1.96× | 118.8 |
| reverse_sweep | 241.9 | 1.63× | 2.26× | 2.18× | 111.0 |
| random | 1,449.0 | 1.84× | 2.78× | 3.57× | 406.0 |
| grouped_random | 106.7 | 1.16× | 0.34× | 0.25× | 427.7 |

## MiB read during queries

| Phase | 1 reader | 2 | 4 | 8 |
| --- | ---: | ---: | ---: | ---: |
| forward | 12.32 | 15.36 | 21.20 | 28.82 |
| grouped_forward | 11.02 | 11.32 | 17.64 | 25.23 |
| reverse | 12.32 | 15.36 | 21.20 | 28.89 |
| grouped_reverse | 11.02 | 11.32 | 17.65 | 25.12 |
| sweep | 30.47 | 31.21 | 31.98 | 34.25 |
| reverse_sweep | 30.46 | 31.11 | 31.69 | 33.25 |
| random | 14.97 | 17.38 | 30.79 | 66.91 |
| grouped_random | 14.97 | 15.96 | 24.95 | 52.07 |

## Conditions and validation

The [driver](../bench/parallel.md) prepared one fragmented file with
7,600 leaves in 6,074 runs. It rotated the order of worker counts over
three rounds. Every phase began with a fresh open using direct I/O.
The workload kept the queries and expected results constant.

All [132 measurements](parallel.csv) passed the content, checksum and
aggregate storage-read checks. Readers were pinned to the first N
CPUs from `26,27,28,29,30,31,24,25`. Linux reported eight distinct
cores on one socket and NUMA node. Each worker verified its assignment
before and after the queries. We could not check how the hypervisor
scheduled the virtual CPUs or which reads reached physical storage.

The trials ran on 2026-12-04 from 07:22:16 to 07:22:53 UTC with the
same [Rust compiler, build settings and filesystem](fragmented.md#conditions).
The benchmark sources had the following SHA-256 prefixes.

| File | SHA-256 prefix |
| --- | --- |
| `bench/parallel.py` | `268e829f33fe7522` |
| `examples/parallel.rs` | `28ee227ba870605b` |
| `examples/common/affinity.rs` | `a0bef39c7a6ecf51` |

All 39 Linux Rust tests passed in debug and Release. Formatting, Clippy
and 16 Python driver tests passed.
