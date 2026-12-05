# Short prefixes, long prefixes and large values

**Rust met the median target in all 12 phases against both C++ page
sizes.** Both engines passed the content and storage-read checks. The
narrowest lead was 5.3% for low-prefix point reads against 8 KiB C++.
Rust won five of those six pairs.

The [low-prefix workload](../bench/shapes.md) puts the record number
first in a 128-byte key. Consecutive keys usually share only three
bytes. This leaves room for fewer child pointers per branch. Rust now
[allows these branches to span extra blocks](../src/page.rs) and
[batches branch reads](../src/tree.rs). For 512 point reads, the median
Rust time fell from [256 ms](fragmented-initial.md) to 189 ms in the
8 KiB comparison.

We ran six alternating pairs per page size on 2026-12-04 from 06:52:35
to 06:53:37 UTC. See the [raw results](shapes.csv) and
[build, revision and test conditions](fragmented.md#conditions).
Each engine had a 2 MiB cache and used direct I/O. The timings cover
eight durable commits per profile and three separate sets of reads after
reopen. The queries sample each file.

The times are medians. The ratio divides C++ time by Rust time. A ratio
below 1 means Rust was slower. The next column uses the median of each
run's phase time plus reopen time. The last column counts pairs where
Rust finished the phase at least as fast as C++.

## Median elapsed time

| C++ page KiB | Profile | Phase | C++ ms | Rust ms | Ratio | With reopen | Rust wins |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 8 | low | insert | 93.4 | 51.5 | 1.812× | 1.812× | 6/6 |
| 8 | low | point | 199.3 | 189.3 | 1.053× | 1.222× | 5/6 |
| 8 | low | prefix | 199.7 | 185.8 | 1.075× | 1.226× | 6/6 |
| 8 | low | range | 244.3 | 209.6 | 1.166× | 1.324× | 6/6 |
| 8 | high | insert | 69.2 | 37.0 | 1.869× | 1.869× | 6/6 |
| 8 | high | point | 191.1 | 176.8 | 1.081× | 1.232× | 6/6 |
| 8 | high | prefix | 184.9 | 174.0 | 1.063× | 1.242× | 5/6 |
| 8 | high | range | 205.4 | 181.4 | 1.132× | 1.286× | 6/6 |
| 8 | overflow | insert | 107.4 | 50.3 | 2.137× | 2.137× | 6/6 |
| 8 | overflow | point | 283.1 | 181.0 | 1.564× | 1.710× | 6/6 |
| 8 | overflow | prefix | 257.0 | 176.5 | 1.456× | 1.610× | 6/6 |
| 8 | overflow | range | 264.1 | 207.0 | 1.276× | 1.416× | 6/6 |
| 4 | low | insert | 160.2 | 61.7 | 2.595× | 2.595× | 6/6 |
| 4 | low | point | 205.2 | 184.5 | 1.112× | 1.263× | 6/6 |
| 4 | low | prefix | 203.3 | 189.8 | 1.071× | 1.218× | 6/6 |
| 4 | low | range | 292.6 | 207.8 | 1.408× | 1.539× | 6/6 |
| 4 | high | insert | 113.0 | 43.6 | 2.589× | 2.589× | 6/6 |
| 4 | high | point | 187.5 | 173.8 | 1.079× | 1.215× | 6/6 |
| 4 | high | prefix | 191.7 | 180.2 | 1.064× | 1.221× | 6/6 |
| 4 | high | range | 235.1 | 182.2 | 1.291× | 1.449× | 6/6 |
| 4 | overflow | insert | 184.7 | 54.8 | 3.370× | 3.370× | 6/6 |
| 4 | overflow | point | 278.7 | 181.4 | 1.536× | 1.678× | 6/6 |
| 4 | overflow | prefix | 267.9 | 179.6 | 1.491× | 1.647× | 6/6 |
| 4 | overflow | range | 330.5 | 198.5 | 1.665× | 1.802× | 6/6 |

## Median space after insertion

| Engine | Profile | File MiB | Allocated MiB | Leaves | 4 KiB blocks | Runs | Remapped leaves |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| C++ 8 KiB | low | 156.25 | 156.25 | 2,138 | 4,276 | 22 | 0 |
| C++ 8 KiB | high | 156.25 | 156.25 | 1,120 | 2,240 | 22 | 0 |
| C++ 8 KiB | overflow | 156.25 | 156.25 | 512 | 6,144 | 22 | 0 |
| C++ 4 KiB | low | 78.12 | 78.13 | 4,370 | 4,370 | 27 | 0 |
| C++ 4 KiB | high | 78.12 | 78.13 | 2,344 | 2,344 | 26 | 0 |
| C++ 4 KiB | overflow | 78.12 | 78.13 | 1,023 | 6,144 | 27 | 0 |
| Rust | low | 17.75 | 17.75 | 4,370 | 4,370 | 8 | 0 |
| Rust | high | 9.29 | 9.29 | 2,344 | 2,344 | 8 | 0 |
| Rust | overflow | 27.19 | 27.19 | 1,536 | 6,912 | 21 | 0 |

The Rust row for each profile pools both sets of six runs. The block
column counts only live leaves. For short and long prefixes, the two
engines used the same number of leaf blocks with 4 KiB pages. Rust used
12.5% more leaf blocks for the overflow profile than either C++ layout.
The Rust overflow range reads also grew from 7.53 MiB to 12.74 MiB
after batching.

C++ [extends the file](https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L2647-L2663)
in units of [20,000 pages](https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/core/ServerKnobs.cpp#L1402).
This accounts for the large file and allocated sizes. Those sizes
include spare capacity.
