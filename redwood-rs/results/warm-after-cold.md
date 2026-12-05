# Warm regression check after the cold-read changes

**Rust still met all six median throughput targets.** The
[24 runs](warm-after-cold.csv) reproduced the counts and checksums in the
[earlier warm comparison](performance.md). These measurements check the
[corrected revision](https://github.com/apple/foundationdb/commit/13efca206722b70be9466984f31d92c03c945d9b)
on the [same workloads](../bench/README.md).

Each table entry gives the median seconds from six alternating pairs.
The ratio divides the C++ median time by the Rust median time. The last
column counts pairs where Rust finished the phase at least as fast as C++.

| C++ page KiB | Phase | C++ s | Rust s | Ratio | Rust wins |
| ---: | --- | ---: | ---: | ---: | ---: |
| 8 | Insert | 0.260 | 0.200 | 1.300× | 6/6 |
| 8 | Point | 0.634 | 0.277 | 2.290× | 6/6 |
| 8 | Forward | 0.251 | 0.118 | 2.132× | 6/6 |
| 8 | Reverse | 0.299 | 0.121 | 2.469× | 6/6 |
| 8 | Overwrite | 1.853 | 1.290 | 1.437× | 6/6 |
| 8 | Mixed | 0.850 | 0.747 | 1.137× | 6/6 |
| 4 | Insert | 0.365 | 0.213 | 1.712× | 6/6 |
| 4 | Point | 0.656 | 0.280 | 2.344× | 6/6 |
| 4 | Forward | 0.275 | 0.126 | 2.179× | 6/6 |
| 4 | Reverse | 0.318 | 0.125 | 2.542× | 6/6 |
| 4 | Overwrite | 2.497 | 1.294 | 1.930× | 6/6 |
| 4 | Mixed | 1.213 | 0.768 | 1.580× | 6/6 |

We ran this comparison after the [cold tests](cold.md) on 2026-12-03,
from 23:31:17 to 23:33:11 UTC. We used the same machine, ext4 volume,
CPU 26 and Release build settings. The warm workload fits in the 256 MiB
engine cache. It includes writes and uses the engines' usual I/O modes,
buffered for Rust and direct for C++. It does not establish write parity
under matched I/O modes. These timings are separate from the cold results.
