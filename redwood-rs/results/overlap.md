# Read the old snapshot while a writer commits

**Eight readers and one writer finished in 264 ms.** One thread did the same work in 957 ms. The writer's eight durable commits took 174 ms with eight readers and 114 ms on its own. The shorter total time came with a 52% increase in writer time.

## Shared branch pages

[Each trial](overlap-shared.csv) used a [fresh store](../bench/overlap.md) with 393,216 rows. The writer changed 2,048 values and removed 4,096 keys. The readers checked 8,192 old rows. After reopen, a full scan verified all 389,120 remaining rows. All 15 trials passed. In each parallel trial, the writer and all the readers were active at the same time.

Each cell gives the median of three trials. Total time starts at reopen and includes thread startup and shutdown. It excludes file creation and the final verification. Overlap is the time common to the writer and at least one reader. Each speedup compares total time with the serialized reference.

| Readers | CPUs | Read ms | Write ms | Overlap ms | Total ms | Speedup | Reader MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Serialized | 1 | 808 | 114 | 0 | 957 | 1.00× | 8.82 |
| 1 | 2 | 816 | 121 | 121 | 878 | 1.09× | 8.82 |
| 2 | 3 | 441 | 160 | 160 | 492 | 1.94× | 8.88 |
| 4 | 5 | 267 | 162 | 162 | 334 | 2.86× | 9.20 |
| 8 | 9 | 188 | 174 | 173 | 264 | 3.62× | 9.80 |

The [shared-index build](https://github.com/apple/foundationdb/commit/087ec93ae2d8236284e9e38eb342a01000b4ad96) ran on 2026-12-04 from 07:30:01 to 07:30:18 UTC. The writer used CPU 23. The readers used the first N CPUs from `26,27,28,29,30,31,24,25`. Linux reported separate cores. The coordinator used the writer's CPU. We verified direct I/O on the [same Linux dev VM](fragmented.md#conditions). The writer had a 2 MiB cache. All readers together had another 2 MiB.

## Independent caches

The [earlier build](https://github.com/apple/foundationdb/commit/1bcc19cd44535a05cf5e140e0fa0030278fbfd77) started independent readers. It ran on the same machine from 07:22:53 to 07:23:11 UTC. All [15 trials](overlap.csv) passed. Eight readers used 36.48 MiB of storage reads, compared with 9.80 MiB with the shared index. They finished in 285 ms. The writer took 138 ms. Both the index policy and worker launch code changed. The results cannot isolate their separate effects. Three trials do not establish a bound on commit latency.
