# Warm reads and durable writes with direct I/O

**Rust met all six median targets against both C++ page sizes.** It
finished every timed phase faster in all six pairs. The narrowest
median lead was 23.9% for mixed writes against 8 KiB C++.

The [driver](../bench/README.md) used `--direct --pairs 3` with each
page size. Both engines verified `O_DIRECT` after creation and reopen.
This resolves the difference in file modes in the [previous warm
comparison](warm-after-cold.md). The workload fits in the 256 MiB
engine cache, and a full scan warms that cache before the timed reads.

Times are medians. The ratio divides C++ time by Rust time. The last
column counts pairs where Rust finished at least as fast as C++.

| C++ KiB | Phase | C++ ms | Rust ms | Ratio | Rust wins |
| ---: | --- | ---: | ---: | ---: | ---: |
| 8 | insert | 251.04 | 150.19 | 1.672× | 3/3 |
| 8 | point | 612.87 | 300.35 | 2.040× | 3/3 |
| 8 | forward | 251.37 | 134.43 | 1.870× | 3/3 |
| 8 | reverse | 292.51 | 124.98 | 2.340× | 3/3 |
| 8 | overwrite | 1,855.61 | 1,137.70 | 1.631× | 3/3 |
| 8 | mixed | 839.15 | 677.51 | 1.239× | 3/3 |
| 4 | insert | 397.59 | 152.47 | 2.608× | 3/3 |
| 4 | point | 667.72 | 263.02 | 2.539× | 3/3 |
| 4 | forward | 267.98 | 123.72 | 2.166× | 3/3 |
| 4 | reverse | 318.67 | 124.82 | 2.553× | 3/3 |
| 4 | overwrite | 2,474.60 | 1,171.00 | 2.113× | 3/3 |
| 4 | mixed | 1,268.66 | 667.90 | 1.899× | 3/3 |

Both engines agreed on counts and hashes in all [12 runs](direct-compare.csv).
In mixed writes, they issued 16,384 range clears and 49,152 sets. Each
store contained 167,172 keys after reopen. The checks after overwrite,
after reopen and for limits were untimed.

We ran the comparison on 2026-12-04 from 06:55:53 to 06:56:49 UTC.
See the [build, revision and test conditions](fragmented.md#conditions).
