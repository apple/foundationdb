# Ordered cold reads after adding batched I/O

**Rust met the median target for all five phases against both C++ page
sizes.** Both engines passed the byte, row count, checksum and
storage-read checks in all [12 runs](cold-after-fragmented.csv).

The [ordered workload](../bench/cold.md) inserts 1,048,576 rows in key
order. The 132 MiB of logical data exceeds the 8 MiB engine cache. Each
measurement starts with an independent reopen and runs one query at a
time. Both engines verify direct I/O.

The times are medians. The ratio divides C++ time by Rust time. A ratio
below 1 means Rust was slower. The next column uses the median of each
run's phase time plus reopen time. The last column counts pairs where
Rust finished the phase at least as fast as C++.

| C++ KiB | Phase | C++ ms | Rust ms | Ratio | With reopen | Rust wins |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 8 | point | 3,499.75 | 3,101.75 | 1.128× | 1.139× | 3/3 |
| 8 | forward | 3,229.48 | 1,757.63 | 1.837× | 1.854× | 3/3 |
| 8 | reverse | 3,243.81 | 1,798.70 | 1.803× | 1.817× | 3/3 |
| 8 | sweep | 1,389.97 | 714.19 | 1.946× | 1.985× | 3/3 |
| 8 | random | 6,464.70 | 5,909.02 | 1.094× | 1.099× | 3/3 |
| 4 | point | 3,381.63 | 3,106.47 | 1.089× | 1.099× | 3/3 |
| 4 | forward | 4,714.39 | 1,818.16 | 2.593× | 2.608× | 3/3 |
| 4 | reverse | 4,726.98 | 1,822.20 | 2.594× | 2.611× | 3/3 |
| 4 | sweep | 1,818.63 | 693.12 | 2.624× | 2.664× | 3/3 |
| 4 | random | 6,497.42 | 5,942.35 | 1.093× | 1.098× | 3/3 |

We ran three alternating pairs per C++ page size on 2026-12-04 from
06:56:49 to 07:00:19 UTC. See the [build, revision and test
conditions](fragmented.md#conditions). The [earlier ordered
comparison](cold.md) used six pairs per size before Rust batched
nonadjacent disk reads.
