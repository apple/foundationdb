# Cold reads on files split into hundreds of ext4 extents

**Rust met all 16 median targets and finished each read phase faster
in every pair.** Both engines passed the row, checksum, storage-read
and layout checks in all [12 runs](extents.csv).

## Two kinds of fragmentation

The [serial test](fragmented.md) measured jumps between leaf addresses
in key order. A file can have thousands of these jumps even when ext4
stores it in one continuous region. This test also splits each file
into many separate regions, called extents.

After the updates and range clears, the
[driver](../bench/fragmented.md#read-a-file-with-fragmented-filesystem-extents)
copied each database in 256 KiB chunks with 64 KiB gaps. It removed the
gaps, checked that the length and SHA-256 matched the original and ran
`filefrag -s`. The table gives the counts across all trials.

| Engine | File bytes | Original extents | Copy extents |
| --- | ---: | ---: | ---: |
| C++ 8 KiB | 163,840,000 | 2–5 | 625–630 |
| C++ 4 KiB | 81,920,000 | 1 | 313 |
| Rust 4 KiB | 51,871,744 | 2 | 198 |

The gaps were spaced equally in both file formats. C++ [reserves extra
space](shapes.md#median-space-after-insertion), so the same spacing
yielded more extents. These counts describe the ext4 virtual block
device. They cannot show physical media placement.

## Elapsed time

A new process ran the reads and reopened the copy before each phase.
It used direct I/O and a 2 MiB engine cache. The copy, its verification and the five
write phases fall outside the read comparison. Copying and hashing
can warm caches below the filesystem. The two full scans checked
all 239,056 surviving rows.

The times are medians. The ratio divides C++ time by Rust time. A ratio
below 1 means Rust was slower. The next column uses the median of each
run's phase time plus reopen time. The last column counts pairs where
Rust finished the phase at least as fast as C++.

| C++ KiB | Phase | C++ ms | Rust ms | Ratio | With reopen | Rust wins |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 8 | point | 864.62 | 759.47 | 1.138× | 1.180× | 3/3 |
| 8 | forward | 924.41 | 460.30 | 2.008× | 2.068× | 3/3 |
| 8 | reverse | 873.64 | 484.70 | 1.802× | 1.862× | 3/3 |
| 8 | sweep | 361.54 | 211.87 | 1.706× | 1.835× | 3/3 |
| 8 | reverse_sweep | 338.37 | 228.91 | 1.478× | 1.602× | 3/3 |
| 8 | random | 1,604.82 | 1,406.08 | 1.141× | 1.162× | 3/3 |
| 8 | prefix | 35.09 | 10.54 | 3.328× | 5.604× | 3/3 |
| 8 | limited | 461.79 | 387.67 | 1.191× | 1.264× | 3/3 |
| 4 | point | 800.88 | 749.51 | 1.069× | 1.107× | 3/3 |
| 4 | forward | 1,068.05 | 457.31 | 2.335× | 2.394× | 3/3 |
| 4 | reverse | 1,098.88 | 458.04 | 2.399× | 2.458× | 3/3 |
| 4 | sweep | 607.84 | 214.11 | 2.839× | 2.963× | 3/3 |
| 4 | reverse_sweep | 674.21 | 229.55 | 2.937× | 3.057× | 3/3 |
| 4 | random | 1,542.74 | 1,436.77 | 1.074× | 1.093× | 3/3 |
| 4 | prefix | 38.51 | 10.75 | 3.581× | 5.769× | 3/3 |
| 4 | limited | 448.18 | 391.98 | 1.143× | 1.215× | 3/3 |

We used `--extents --pairs 3` for both C++ page sizes on 2026-12-04
from 07:08:22 to 07:09:37 UTC. The engines matched
[38f3257df5](https://github.com/apple/foundationdb/commit/38f3257df595b8664c60afc3710add798699ad40).
See the [build and machine details](fragmented.md#conditions).
The added benchmark code had these SHA-256 prefixes.

| File | SHA-256 prefix |
| --- | --- |
| `bench/fragmented.py` | `8ae4228f0e861cbf` |
| `bench/kvstore/RedwoodCompare.cpp` | `064bc432dac25f4c` |
| `examples/fragmented.rs` | `425e010dd6e2b95b` |

All 36 Linux Rust tests passed in Release. Clippy and 13 Python tests
passed.
