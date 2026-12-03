# Single-threaded tree and read API

On macOS arm64 with rustc 1.98.0, 14 library tests and four engine tests passed in both debug and release. Clippy passed with warnings denied.

The [seeded model test](../tests/engine.rs) started with 14,000 keys. It applied 10,800 mixed mutations in 36 batches. For each commit, six held snapshots and six reopens, it verified the tree from disk and compared a full scan, 32 point reads and 32 limited scans with a `BTreeMap`. It used cache budgets of zero, 8 KiB, 64 KiB and 16 MiB.

Separate tests covered a 1 MiB value, 65,535-byte keys, collapse to a single leaf, binary keys, present empty values, range limits, version gaps, lock lifetime and results that outlive the store. These checks use a Rust reference model.

Run from `redwood-rs`.

```sh
cargo test --offline --lib --test engine
cargo test --offline --release --lib --test engine
cargo clippy --offline --lib --test engine -- -D warnings
```
