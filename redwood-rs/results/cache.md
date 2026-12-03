# Packed values and shared key indexes

All 25 Rust tests passed in debug and release with rustc 1.98.0 on macOS arm64. Formatting and Clippy passed. The new [page test](../src/page.rs) checks that equal-length replacements share the immutable index, leave the old values intact and survive decoding. A missing key or a change in length takes the normal merge path.

## Local Rust comparison

Four pairs ran the same [workload](../examples/compare.rs) with the previous Rust layout at `777e174a8e` and with this change. Each process used a fresh file. The order alternated. All nine phases matched in count and checksum across all eight runs. See [individual timings](cache.csv).

| Phase | Before, median seconds | After, median seconds | Throughput ratio |
| --- | ---: | ---: | ---: |
| Insert | 0.2948 | 0.2835 | 1.04 |
| Point | 0.5160 | 0.2923 | 1.77 |
| Forward | 0.1309 | 0.0832 | 1.57 |
| Reverse | 0.1220 | 0.0831 | 1.47 |
| Overwrite | 1.7088 | 1.5898 | 1.07 |
| Mixed | 0.9193 | 1.3231 | 0.69 |

Read times improved. Mixed writes were slower. The write results varied widely. This local check had no CPU affinity or load isolation and cannot establish parity with C++.

To repeat, copy the same `examples/compare.rs` into both source revisions. Its SHA-256 in this run was `63f2d9c92eeeb7ff0ae75bab550e87b3d65cd54ff4ca5185cabf28eef4a68e6d`. In each crate, use `cargo build --offline --release --example compare` and run `target/release/examples/compare` with the path of a new file. Divide each before median by the corresponding after median.
