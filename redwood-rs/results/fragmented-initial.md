# Initial single-core comparison on fragmented files

**Rust missed the median target for eight fragmented phases and three
low-prefix reads.** These trials compare the engines before the Rust
changes to batch disk requests. Both engines passed the content, layout
and storage I/O checks in three alternating pairs per workload.

## Sparse updates and reads after reopen

In the [fragmented workload](../bench/fragmented.md), both stores began
with most leaves in key order. An ascending run ends where the next leaf
block is at a nonadjacent file offset. The [raw results](fragmented-initial.csv)
show how many runs the updates created.

| Engine | Runs after insert | Runs after updates | Final leaves |
| --- | ---: | ---: | ---: |
| C++ 8 KiB | 118 | 3,808–3,810 | 4,272 |
| Rust 4 KiB | 32 | 6,074 | 7,600 |

The Rust sweep took 2.33 s to return 239,056 rows. C++ took 0.37 s.
The [original Rust pager](https://github.com/apple/foundationdb/blob/5bd41f48ec76438052f285624bc10799875bf44f/redwood-rs/src/pager.rs)
could combine adjacent reads but waited between runs.

The times are medians. The ratio divides C++ time by Rust time. A ratio
below 1 means Rust was slower. The next column uses the median of each
run's phase time plus reopen time. The last column counts pairs where
Rust finished the phase at least as fast as C++.

| C++ KiB | Phase | C++ ms | Rust ms | Ratio | With reopen | Rust wins |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 8 | insert | 247.09 | 114.08 | 2.166× | 2.166× | 3/3 |
| 8 | fill | 119.20 | 411.41 | **0.290×** | **0.290×** | 0/3 |
| 8 | overwrite | 51.22 | 412.42 | **0.124×** | **0.124×** | 0/3 |
| 8 | clear | 48.10 | 475.53 | **0.101×** | **0.101×** | 0/3 |
| 8 | after_reopen | 51.05 | 427.32 | **0.119×** | **0.203×** | 0/3 |
| 8 | point | 876.18 | 751.10 | 1.167× | 1.204× | 3/3 |
| 8 | forward | 924.45 | 1,008.70 | **0.916×** | **0.945×** | 0/3 |
| 8 | reverse | 871.40 | 1,029.46 | **0.846×** | **0.874×** | 0/3 |
| 8 | sweep | 369.64 | 2,333.34 | **0.158×** | **0.171×** | 0/3 |
| 8 | reverse_sweep | 347.85 | 2,365.31 | **0.147×** | **0.160×** | 0/3 |
| 8 | random | 1,595.17 | 1,441.44 | 1.107× | 1.158× | 3/3 |
| 8 | prefix | 33.70 | 9.83 | 3.428× | 6.290× | 3/3 |
| 8 | limited | 445.05 | 421.96 | 1.055× | 1.122× | 3/3 |

## Key prefixes and large values

With [128-byte keys](../bench/shapes.md) that differ near the start,
Rust missed all three read targets. It met the other nine targets in the
[shape trials](shapes-initial.csv).

| C++ KiB | Phase | C++ ms | Rust ms | Ratio | With reopen | Rust wins |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 8 | low insert | 90.66 | 49.28 | 1.840× | 1.840× | 3/3 |
| 8 | low point | 198.99 | 256.29 | **0.776×** | **0.919×** | 0/3 |
| 8 | low prefix | 201.32 | 250.78 | **0.803×** | **0.903×** | 0/3 |
| 8 | low range | 234.40 | 284.38 | **0.824×** | **0.926×** | 0/3 |
| 8 | high insert | 69.04 | 36.38 | 1.898× | 1.898× | 3/3 |
| 8 | high point | 185.62 | 175.27 | 1.059× | 1.213× | 3/3 |
| 8 | high prefix | 186.22 | 179.61 | 1.037× | 1.198× | 3/3 |
| 8 | high range | 207.99 | 185.71 | 1.120× | 1.270× | 3/3 |
| 8 | overflow insert | 107.00 | 53.87 | 1.986× | 1.986× | 3/3 |
| 8 | overflow point | 282.88 | 183.24 | 1.544× | 1.689× | 3/3 |
| 8 | overflow prefix | 266.00 | 179.86 | 1.479× | 1.633× | 3/3 |
| 8 | overflow range | 262.77 | 234.57 | 1.120× | 1.238× | 3/3 |

## Conditions

We ran both comparisons on 2026-12-04 from 06:48:13 to 06:49:22 UTC
with `--pairs 3 --cpp-page-size 8192`. The SHA-256 hashes of the Rust
engine files matched [5bd41f48ec](https://github.com/apple/foundationdb/commit/5bd41f48ec76438052f285624bc10799875bf44f).
The C++ build used that revision's optional leaf layout probe.

- We used CPU 26 of an AMD EPYC Milan virtual machine running Linux
  6.8.0-147. Each trial created fresh databases on the same ext4 virtual
  block device. We used a private tmpfs for the runner's trace directory.
- Both programs checked `O_DIRECT`. This bypasses the Linux file data
  cache. It does not flush device or host caches.
- C++ used Clang 18.1.3 Release with `-O3 -mavx`, libstdc++ and the
  system allocator. Range prefetch was on. Rust 1.98.0 used the crate's
  Release profile with thin LTO and one code generation unit. No
  sanitizer, profiler or build ran during the measurements.
- All 32 Linux Rust tests and 11 Python driver tests passed. Clippy
  passed with `--offline --all-targets -- -D warnings`.
