# Parallel reads with a shared index

**Eight Rust workers finished independent cold points and short ranges
7.69–8.00 times as fast as one worker.** Grouped reads improved by
1.13–1.15 times. When we included setup and close, those grouped times
were close to one worker's times. Full scans still had smaller gains
than independent points. Warm queries improved by 7.06–7.39 times.

## What changed for random reads?

With [private caches](parallel.md), eight workers read 52.07 MiB to
answer 4,096 grouped random points. Their local caches had to hold
separate copies of the branches used to find the leaves. The queries
took 378 ms, compared with 86 ms on one worker.

Now a [worker group](../docs/parallel.md#avoid-repeated-index-reads)
can share the branches below the root if they fit. The first lookup
loads them. Other workers keep local references to the same immutable
page data. The group charges those pages to the 2 MiB cache budget
and divides the remaining cache among workers.

Eight workers now read 16.04 MiB and took 74 ms for those same points.
One worker read 14.97 MiB and took 85 ms. Sharing did not improve every
workload. With eight workers the forward sweep rose from 80 ms to
93 ms. The two versions ran in separate trials on the same machine.
The measurements cannot isolate the cause of every timing difference.

## How to read the tables

The baseline in each row is **one Rust worker on this build**. Each
speedup divides the one-worker median by the median for that number
of workers. A ratio below 1 favors one worker. Query time includes
checking the results and loading the shared index in cold phases.
Warm phases preload the working set and read zero storage bytes in
the query interval.

The second table also includes opening, thread setup, warmup, joining
and closing. The third gives the median of each run's combined worker
storage reads. It includes speculative reads. For grouped phases, all
workers together get 64 requests and wait between groups. Independent
readers can continue without that wait.

## Query time

| Phase | 1 reader ms | 2 readers | 4 readers | 8 readers | 8 readers ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| warm_point | 806.2 | 1.91× | 3.84× | 7.06× | 114.3 |
| warm_forward | 90.7 | 1.99× | 3.86× | 7.39× | 12.3 |
| warm_reverse | 90.6 | 1.94× | 3.84× | 7.25× | 12.5 |
| forward | 476.0 | 2.31× | 4.49× | 7.69× | 61.9 |
| grouped_forward | 45.8 | 1.19× | 1.16× | 1.13× | 40.6 |
| reverse | 475.4 | 2.34× | 4.51× | 8.00× | 59.4 |
| grouped_reverse | 44.8 | 1.19× | 1.17× | 1.15× | 38.8 |
| sweep | 216.2 | 1.82× | 2.17× | 2.33× | 92.9 |
| reverse_sweep | 224.1 | 2.03× | 2.33× | 2.48× | 90.3 |
| random | 1,438.4 | 2.01× | 3.99× | 7.90× | 182.0 |
| grouped_random | 84.9 | 1.15× | 1.23× | 1.15× | 74.0 |

## Time including setup and close

| Phase | 1 reader ms | 2 readers | 4 readers | 8 readers | 8 readers ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| warm_point | 936.3 | 1.86× | 3.64× | 6.42× | 145.7 |
| warm_forward | 157.8 | 1.50× | 2.27× | 2.79× | 56.5 |
| warm_reverse | 156.5 | 1.50× | 2.16× | 3.21× | 48.7 |
| forward | 492.3 | 2.13× | 3.73× | 4.93× | 99.9 |
| grouped_forward | 65.5 | 1.02× | 1.05× | 1.03× | 63.7 |
| reverse | 492.9 | 2.14× | 3.45× | 5.05× | 97.7 |
| grouped_reverse | 67.7 | 1.08× | 1.09× | 0.97× | 69.5 |
| sweep | 232.8 | 1.65× | 1.73× | 1.79× | 129.8 |
| reverse_sweep | 240.8 | 1.73× | 1.90× | 1.88× | 128.1 |
| random | 1,456.4 | 1.98× | 3.78× | 7.06× | 206.3 |
| grouped_random | 107.9 | 1.07× | 1.17× | 1.00× | 107.4 |

## MiB read during queries

| Phase | 1 reader | 2 | 4 | 8 |
| --- | ---: | ---: | ---: | ---: |
| forward | 12.29 | 11.12 | 11.20 | 11.34 |
| grouped_forward | 11.02 | 11.07 | 11.12 | 11.14 |
| reverse | 12.30 | 11.13 | 11.18 | 11.36 |
| grouped_reverse | 11.02 | 11.07 | 11.12 | 11.14 |
| sweep | 30.46 | 30.84 | 34.72 | 35.38 |
| reverse_sweep | 30.48 | 30.59 | 33.75 | 35.03 |
| random | 14.97 | 15.48 | 15.85 | 16.06 |
| grouped_random | 14.97 | 15.46 | 15.82 | 16.04 |

## Conditions and validation

The [driver](../bench/parallel.md) ran with `--rounds 6` on 2026-12-04
from 07:28:59 to 07:30:01 UTC. It rotated the order of the four worker
counts. Each phase reopened the same fragmented file with 7,600 leaves
in 6,074 runs. All [264 measurements](shared.csv) passed the data,
checksum, CPU assignment and storage-read checks.

The engine and benchmark hashes matched
[087ec93ae2](https://github.com/apple/foundationdb/commit/087ec93ae2d8236284e9e38eb342a01000b4ad96).
We used the [same CPU list and VM](parallel.md#conditions-and-validation)
as in the first three rounds with private caches. Host and device caches
were outside our control. Root pages,
I/O buffers and live views take memory outside the reader cache budget.

The [one-core check](retest-shared.md) compares the same engine to C++.
The [overlap test](overlap.md) measures one writer and up to eight
readers on separate CPUs.
