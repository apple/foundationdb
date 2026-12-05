# Multi-thread performance

**Eight Rust workers read independent cold points and short ranges 7.69–8.00× as fast as one.** Including setup and shutdown, the gain was 4.93–7.06×. Groups of 64 already overlapped I/O on one worker. Extra workers gave them little benefit.

## Eight readers compared with one

Each range below shows the lowest and highest speedup across the named phases. A speedup of 1 means equal time. The [full results](shared.md) include 2 and 4 workers and [all 264 timings](shared.csv).

| Workload | Query speedup | Including setup and shutdown |
| --- | ---: | ---: |
| Warm points and short ranges | 7.06–7.39× | 2.79–6.42× |
| Independent cold points and short ranges | 7.69–8.00× | 4.93–7.06× |
| Full cold scans in both directions | 2.33–2.48× | 1.79–1.88× |
| Cold groups of 64 requests | 1.13–1.15× | 0.97–1.03× |

The [first implementation](parallel.md) gave workers separate indexes. Eight workers read 52.07 MiB for 4,096 grouped random lookups. [Sharing small branch pages](../docs/parallel.md#avoid-repeated-index-reads) cut that to 16.04 MiB within the same 2 MiB total cache. This removed the large query slowdown. For short grouped jobs, start with one worker. Four workers gave the best total time in these trials.

## While the writer commits

[Eight readers and one writer](overlap.md) finished in **264 ms**, down from **957 ms** on one thread. Total speedup was 3.62×. The writer took **52% longer** to complete eight durable commits. Readers saw the old rows throughout. Reopen returned the new rows. This test used nine CPUs. Commits remain serial.

## What we verified

- The [read trials](../bench/parallel.md) used six rounds on the Linux dev VM. Each worker had a distinct CPU. The file had 6,074 runs of consecutive leaf blocks. Every worker count did the same work with direct I/O. Warm queries recorded zero storage reads. The cold timings include loading the index.
- Result checks ran inside the timers. Total time also includes open, thread setup, any warmup and close. Independent readers can increase the number of I/O requests in flight. Grouped tests keep 64 requests in each batch.
- After index sharing, the [same engine met all 94 targets against C++ on one core](retest-shared.md). [Concurrent tests](parallel-tests.md) check the version pin, lock, corruption and page reuse.

Parallel speedups compare Rust with itself. The [single-thread report](single-thread.md) compares Rust with C++. These results cover one VM and storage device. They do not establish production throughput or tail latency.
