# Single-core results

**Rust met the median throughput target in all six phases** against C++ with
both 4 KiB and 8 KiB pages. All 24 runs passed the same data checks. The
[raw results](performance.csv) include the counts, times and checksums. The
[workload](../bench/README.md) describes the commands and decision rule.

The table gives median elapsed seconds across six runs per engine in each
comparison. The ratio is C++ time divided by Rust time for the same number
of operations. Rust always used 4 KiB pages.

| Phase | C++ 4 KiB | Rust | Ratio | C++ 8 KiB | Rust | Ratio |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Insert | 0.324 | 0.205 | 1.58× | 0.256 | 0.215 | 1.19× |
| Point | 0.636 | 0.264 | 2.40× | 0.610 | 0.255 | 2.40× |
| Forward | 0.270 | 0.117 | 2.31× | 0.242 | 0.111 | 2.17× |
| Reverse | 0.310 | 0.121 | 2.57× | 0.292 | 0.110 | 2.65× |
| Overwrite | 2.421 | 1.301 | 1.86× | 1.876 | 1.387 | 1.35× |
| Mixed | 1.218 | 0.750 | 1.62× | 0.855 | 0.746 | 1.15× |

## What changed

In the [initial comparison](performance-initial.md), Rust missed the mixed
write target against the default 8 KiB C++ pages. The
[allocator](../src/pager.rs) now prefers adjacent free blocks so the pager
can combine more writes. It can leave smaller gaps for later use. In this
workload, the Rust file grew from 70,803,456 to 80,560,128 bytes, about 14%.

The mixed write median fell from 0.850 s to 0.746 s in the 8 KiB comparison.
Individual times ranged from 0.718 to 0.835 s for Rust and 0.821 to 0.884 s
for C++. Rust was slower in one mixed pair, one overwrite pair and two
insert pairs. All other pairs favored Rust. These short runs measure a
specific system and workload. They do not establish a latency guarantee or
parity on larger working sets.

## Validation

- After overwrites, both engines returned 262,144 rows with full-scan
  checksum `2644786043250715266`.
- After mixed writes and reopening, both returned 167,172 rows with
  full-scan checksum `11836958746874580630`.
- The checksum of 1,024 prefix and range probes matched, including the `more` flags.
- All 26 Rust tests passed under `cargo test --release --offline` on Linux.

### Standalone build on macOS arm64

All 26 tests passed with rustc 1.98.0 in debug and release and with
rustc 1.91.1 in debug. `cargo fmt --check` and
`cargo clippy --offline --all-targets -- -D warnings` passed on 1.98.0.
The README commands returned the expected output. A separate Cargo project
used the library as a path dependency and ran the orders example offline.
The minimum declared compiler version, 1.89, was not tested.

## Conditions and evidence

The timed runs took place on 2026-12-03 from 22:16:49 to 22:18:45 UTC.
Each process ran on CPU 26 of an AMD EPYC Milan Linux VM with kernel
6.8.0-147. Both engines used fresh files on the same ext4 volume and
256 MiB cache budgets. The test runner's trace directory was on tmpfs.

A separate sample of `/proc/<pid>/task/*/status` showed that all three C++
threads and the single Rust thread could run only on CPU 26.
`/proc/<pid>/fdinfo` showed that C++ used `O_DIRECT` and Rust used buffered
I/O. The C++ [pager recovery event](https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L2455-L2478)
reported the selected logical and physical page size on both creation and
reopen. These local checks were separate from the CSV measurements.

C++ used the unmodified engine at `25d8e2c080` with Clang 18.1.3,
`-O3 -DNDEBUG -mavx`, libstdc++ and the system allocator. Rust 1.98.0
used the crate's Release profile with thin LTO and one code generation
unit. Neither build used a sanitizer or profiler. We verified source
hashes on the test machine. A final Clippy edit to the allocator condition
produced a byte-identical Rust benchmark executable. Its SHA-256 was
`09a3bd8b85e054387a6f92ac186475607d19073c58957a084b4e33c8c002877f`.
