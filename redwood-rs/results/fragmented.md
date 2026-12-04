# Sparse writes and cold reads on fragmented files

**Rust met the median target for all 13 phases against both C++ page
sizes.** Both engines passed the content, layout and storage I/O checks
in all [24 runs](fragmented.csv). One pair favored C++ on overwrite.
The narrowest median lead was 7.2% for random points against 4 KiB C++.

## Did the files become fragmented?

Yes. In the [workload](../bench/fragmented.md), both engines started with
ordered inserts. Each engine then filled gaps, overwrote values, cleared
ranges and committed another update after reopening. For example, key 128
became an empty value and keys 129 through 135 disappeared. Both full
scans checked all 239,056 surviving rows in opposite directions.

The [C++](../bench/kvstore/RedwoodLayout.inc) and [Rust](../src/layout.rs)
walkers counted runs of consecutive 4 KiB leaf blocks in key order.
There is a jump between file offsets at the end of each run except the
last. The table shows the observed ranges. C++ resolved remapped pages
at the committed version. Rust used direct file offsets.

| Engine | Initial runs | Final runs | Final leaves | Final leaf blocks |
| --- | ---: | ---: | ---: | ---: |
| C++ 8 KiB | 118 | 3,808–3,809 | 4,272 | 8,544 |
| C++ 4 KiB | 146 | 6,400–6,403 | 7,761 | 7,761 |
| Rust 4 KiB | 32 | 6,074 | 7,600 | 7,600 |

The layout differs across engines. The leaf counts describe where
pages are in each file. They cannot show where the device placed the
file. In separate untimed runs, `filefrag -s` reported one ext4
extent for each C++ file and two for Rust. The thousands of jumps
above occur in key order within the files. We kept a hard link to
each C++ database so we could inspect it after the runner removed
its temporary directory.

## Phase times

We ran six alternating pairs per C++ page size. Each store had a 2 MiB
page cache. We issued the reads one query at a time. The prefix phase
repeatedly reads a small working set. Each other read phase touches
more data than the cache can hold.

The times are medians. The ratio divides C++ time by Rust time. A ratio
below 1 means Rust was slower. The next column uses the median of each
run's phase time plus reopen time. The last column counts pairs where
Rust finished the phase at least as fast as C++.

| C++ KiB | Phase | C++ ms | Rust ms | Ratio | With reopen | Rust wins |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 8 | insert | 236.75 | 114.46 | 2.068× | 2.068× | 6/6 |
| 8 | fill | 114.39 | 43.17 | 2.650× | 2.650× | 6/6 |
| 8 | overwrite | 48.95 | 34.93 | 1.401× | 1.401× | 6/6 |
| 8 | clear | 49.75 | 41.33 | 1.204× | 1.204× | 6/6 |
| 8 | after_reopen | 52.26 | 35.92 | 1.455× | 2.222× | 6/6 |
| 8 | point | 867.00 | 741.50 | 1.169× | 1.210× | 6/6 |
| 8 | forward | 924.17 | 474.37 | 1.948× | 2.007× | 6/6 |
| 8 | reverse | 873.44 | 474.36 | 1.841× | 1.900× | 6/6 |
| 8 | sweep | 374.72 | 215.48 | 1.739× | 1.884× | 6/6 |
| 8 | reverse_sweep | 356.71 | 233.07 | 1.531× | 1.653× | 6/6 |
| 8 | random | 1,601.18 | 1,436.34 | 1.115× | 1.135× | 6/6 |
| 8 | prefix | 33.36 | 10.43 | 3.199× | 5.482× | 6/6 |
| 8 | limited | 460.89 | 388.44 | 1.187× | 1.260× | 6/6 |
| 4 | insert | 288.07 | 117.31 | 2.456× | 2.456× | 6/6 |
| 4 | fill | 86.31 | 39.18 | 2.203× | 2.203× | 6/6 |
| 4 | overwrite | 45.62 | 37.82 | 1.206× | 1.206× | 5/6 |
| 4 | clear | 51.18 | 39.59 | 1.293× | 1.293× | 6/6 |
| 4 | after_reopen | 48.38 | 36.36 | 1.331× | 2.071× | 6/6 |
| 4 | point | 810.57 | 719.64 | 1.126× | 1.166× | 6/6 |
| 4 | forward | 1,078.94 | 455.66 | 2.368× | 2.428× | 6/6 |
| 4 | reverse | 1,107.97 | 460.59 | 2.406× | 2.464× | 6/6 |
| 4 | sweep | 586.87 | 216.89 | 2.706× | 2.830× | 6/6 |
| 4 | reverse_sweep | 634.75 | 219.15 | 2.896× | 3.017× | 6/6 |
| 4 | random | 1,510.76 | 1,409.36 | 1.072× | 1.092× | 6/6 |
| 4 | prefix | 35.33 | 10.24 | 3.450× | 5.759× | 6/6 |
| 4 | limited | 444.46 | 379.41 | 1.171× | 1.247× | 6/6 |

Each sparse write phase includes one durable commit. `after_reopen`
also measures the work Rust defers until the first commit. Reopen time
itself appears separately in the CSV. The phase times include checking
results. We did not measure individual request latency.

## How Rust reduced the waits

The [initial Rust sweep](fragmented-initial.md) took 2,333 ms in the
8 KiB comparison. The revised sweep took 215 ms despite the same
6,074 runs. [The tree](../src/tree.rs) selects groups of pages and
[the pager](../src/pager.rs) combines adjacent addresses.
[Linux kernel asynchronous I/O](../src/disk.rs) submits independent
reads together from one thread. Sparse writes can also fetch old
leaves across multiple branches together.

In a separate [system call count](fragmented-io.csv), the sweep went
from 6,259 synchronous reads to 40 synchronous reads and 318 batch submissions
for 3,538 asynchronous requests. Median storage reads went
from 29.93 to 30.47 MiB. Forward ranges read 12.32 MiB, up from
11.33 MiB. Batching can fetch more data than a query returns.

To reproduce the counts, build the Rust example at
[108e81f826](https://github.com/apple/foundationdb/commit/108e81f82624cef8190cd188cf188d14d2e2fa29)
and the tested revision. Use a new file each time.

```sh
strace -s 24 -e trace=io_submit,io_setup,pread64,pwrite64,openat,write \
  -o calls.log taskset -c "$CPU" redwood-rs/target/release/examples/fragmented "$DISK/store"
```

For each `FRAG` line, the second and third of the preceding four opens
of `/proc/self/io` delimit the work. Count the system calls in that
interval. For each `io_submit`, its return value counts the requests
submitted. The comparison excludes trace timings.

## Conditions

The measurements ran on 2026-12-04 from 06:53:37 to 06:55:53 UTC.
The SHA-256 hashes of both engines and their benchmarks matched
[05e5456f0e](https://github.com/apple/foundationdb/commit/05e5456f0e0028457cf431b857a65c395895c58b).
The only C++ engine changes enabled the optional layout probe.

- We used CPU 26 of an AMD EPYC Milan virtual machine running Linux
  6.8.0-147. Each trial created fresh databases on the same ext4 virtual
  block device. We used a private tmpfs for the runner's trace directory.
- Both programs checked `O_DIRECT`. This bypasses the Linux file data
  cache. It does not flush device or host caches.
- C++ used Clang 18.1.3 Release with `-O3 -mavx`, libstdc++ and the
  system allocator. Range prefetch was on. Rust 1.98.0 used the crate's
  Release profile with thin LTO and one code generation unit. No
  sanitizer, profiler or build ran during the measurements.
- All 35 Rust tests passed in debug and Release with the test files
  on ext4. Formatting, Clippy with `--all-targets -- -D warnings` and
  11 Python tests passed.

See the same build's [record size and prefix checks](shapes.md),
[warm direct reads and writes](direct-compare.md) and
[ordered cold reads](cold-after-fragmented.md).
