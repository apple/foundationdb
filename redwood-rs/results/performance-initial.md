# Initial single-core comparison

Rust passed all six phases against 4 KiB C++ pages. It missed the mixed
write target against the default 8 KiB C++ pages. The medians were
0.850 s for Rust and 0.830 s for C++. This gap was small compared with
the variation across runs.

The [raw results](performance-initial.csv) contain six alternating pairs per
C++ page size. All counts and checksums matched. The table shows the ratio
of median throughput, Rust divided by C++. Rust used 4 KiB pages throughout.

| Phase | 4 KiB C++ | 8 KiB C++ |
| --- | ---: | ---: |
| Insert | 1.637 | 1.234 |
| Point | 2.498 | 2.293 |
| Forward | 2.413 | 2.129 |
| Reverse | 2.880 | 2.511 |
| Overwrite | 1.774 | 1.310 |
| Mixed | 1.473 | **0.977** |

The [workload and commands](../bench/README.md) use one CPU and identical
operations. Measurements ran from 22:08:56 to 22:10:51 UTC on 2026-12-03
on Linux 6.8, AMD EPYC Milan, CPU 26, and ext4. Clang 18.1.3 used
Release, `-O3 -mavx`, libstdc++ and the system allocator. Rust 1.98.0
used Release with thin LTO. Neither used sanitizers or a profiler.
We verified source hashes against C++ `25d8e2c080` and Rust `29c23ae70d`.
All 25 Rust tests passed on Linux with `cargo test --release --offline`.

In a separate diagnostic run, the three C++ threads and one Rust thread
sampled in `/proc` could run only on CPU 26. The C++ database file used
`O_DIRECT`. The Rust file used buffered I/O. Three Rust trials on a RAM
filesystem reduced the mixed write median to 0.418 s. Those trials are
excluded from the comparison because the writes were not durable.
