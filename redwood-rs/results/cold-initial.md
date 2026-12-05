# Initial direct reads after reopen

**Rust missed the full-scan target with both C++ page sizes.** It also
missed the forward and reverse range targets with 8 KiB C++ pages. Point
reads were faster in Rust. Both engines used direct I/O, an 8 MiB engine
cache and 132 MiB of logical data. All counts, checksums and minimum
storage-read checks passed in the [12 runs](cold-initial.csv).

Each time is the median across three alternating pairs. The first ratio
divides the C++ median query time by the Rust median query time. The
second includes reopening in each run's time. The last column counts
pairs where Rust finished the queries at least as fast as C++.

| C++ page KiB | Phase | C++ s | Rust s | Ratio | With reopen | Rust wins |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 8 | Point | 3.447 | 3.066 | 1.124× | 1.094× | 3/3 |
| 8 | Forward | 3.372 | 4.202 | 0.802× | 0.789× | 0/3 |
| 8 | Reverse | 3.230 | 4.029 | 0.802× | 0.826× | 0/3 |
| 8 | Sweep | 1.369 | 10.426 | 0.131× | 0.134× | 0/3 |
| 8 | Random | 6.408 | 5.857 | 1.094× | 1.080× | 3/3 |
| 4 | Point | 3.437 | 3.064 | 1.122× | 1.095× | 3/3 |
| 4 | Forward | 4.662 | 4.295 | 1.085× | 1.062× | 3/3 |
| 4 | Reverse | 4.648 | 4.119 | 1.128× | 1.108× | 3/3 |
| 4 | Sweep | 1.754 | 10.481 | 0.167× | 0.169× | 0/3 |
| 4 | Random | 6.380 | 5.887 | 1.084× | 1.070× | 3/3 |

The sweep illustrates the problem. Rust and C++ with 8 KiB pages both
read about 111 MiB. Rust waited for each 4 KiB leaf separately. C++
[prefetched siblings](https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L7664-L7722).
Rust also rebuilt the free list on each reopen, even for a read-only phase.
Its median reopen took 105 ms across all phases and read 1,077,248 bytes.

## Conditions

We ran the [Linux comparison](../bench/cold.md) with `--pairs 3` on
2026-12-03 from 23:10:56 to 23:15:55 UTC. All processes used CPU 26
on an AMD EPYC Milan VM, Linux 6.8.0-147, and fresh files on an ext4
virtual block device. The Linux page cache was bypassed. The device and
hypervisor caches were outside the test's control.

The Rust engine source matched `9864e36e93`. The C++ engine source
matched `25d8e2c080`. C++ used Clang 18.1.3 Release with `-O3 -mavx`,
libstdc++ and the system allocator. Rust 1.98.0 used the crate's Release
profile. Neither build used a sanitizer or profiler. All 28 Linux Rust
tests passed with `TMPDIR` on ext4 and `cargo test --offline --release`.

All five [driver tests](../bench/test_cold.py) passed on macOS. They check
the protocol, checksum calculation, CPU launch, I/O thresholds and decision rule.
