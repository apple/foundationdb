# Single-thread performance

**Rust met the C++ median throughput target in all 94 comparisons before we added threads.** Each of 47 phases ran against the C++ default of 8 KiB and again at 4 KiB. The table gives the lowest and highest Rust/C++ throughput ratios across phases. Higher is faster. A ratio of 1 means equal time for equal work.

| Workload and detailed results | Phases | Pairs per size | C++ 8 KiB | C++ 4 KiB |
| --- | ---: | ---: | ---: | ---: |
| [Warm reads, bulk insert, dense updates, mixed clears and sets](direct-compare.md) | 6 | 3 | 1.24–2.34× | 1.90–2.61× |
| [Ordered file, cold points, ranges and sweep](cold-after-fragmented.md) | 5 | 3 | 1.09–1.95× | 1.09–2.62× |
| [Sparse writes, first commit after reopen, fragmented reads](fragmented.md) | 13 | 6 | 1.11–3.20× | 1.07–3.45× |
| [Low and high prefix sharing, empty and multi-block values](shapes.md) | 12 | 6 | 1.05–2.14× | 1.06–3.37× |
| [Fragmented points and ranges, 64 requests per group](grouped.md) | 3 | 6 | 1.13–1.41× | 1.14–1.81× |
| [Fragmented tree and filesystem, eight reads after reopen](extents.md) | 8 | 3 | 1.14–3.33× | 1.07–3.58× |

The [final build](retest-shared.md) also passed all 94 comparisons on one core. Rust won 366 of 372 paired phase timings in that run. Its narrowest median lead was 2.9% for point reads on the fragmented ext4 file with 4 KiB C++ pages. See the [multi-thread report](multi-thread.md) for scaling on this build.

## What changed

After a random update, neighboring keys can live far apart. In the [baseline](fragmented-initial.md), Rust waited between reads. Its forward sweep took 2.33 s. The pager now combines neighboring blocks and submits scattered requests together. The same sweep took **215 ms** for Rust and **375 ms** for default C++. The sparse overwrite fell from 412 ms to 35 ms. Wider branches and index reads in groups closed the gap for long keys. See the [system-call counts](fragmented-io.csv).

Both files fragmented. In key order, Rust went from 32 to 6,074 runs of consecutive leaf blocks. Default C++ went from 118 to 3,808–3,809 runs. Both sweep directions checked all 239,056 surviving rows. A separate test spread byte-identical copies across 198 ext4 extents for Rust and 625–630 for default C++. Separate checks covered missing keys, prefixes, row and byte limits, and reinsertion after a clear.

Rust also missed [four grouped-read targets](grouped-initial.md). The cache now gives small index pages priority. For 1,024 short ranges, this cut [batch submissions](grouped-io.csv) from 64 to 17.

## Conditions and limits

Both engines used one logical CPU on the same [Linux dev VM](fragmented.md#conditions). Both checked `O_DIRECT`. The cold phases opened fresh stores, with data larger than the engine cache. Linux storage counters confirmed reads. The timings include result checks. Each ratio divides C++ median time by Rust median time. Rust won 447 of 450 paired phase timings. Adding reopen time where measured also met every median target. The first four rows use [05e5456f0e](https://github.com/apple/foundationdb/commit/05e5456f0e0028457cf431b857a65c395895c58b). The last two use the [engine with grouped reads](https://github.com/apple/foundationdb/commit/38f3257df595b8664c60afc3710add798699ad40).

For large values, Rust used [12.5% more live leaf blocks](shapes.md) and read more bytes after prefetch. File formats, cache accounting and I/O scheduling differ. Host and device caches were outside our control. These tests cover the standalone workloads listed above. They do not measure tail latency, long-running cleanup, FDB server performance or power-loss recovery.
