# Rust storage contract checks

On macOS with rustc 1.98.0, all three [contract tests](../tests/contract.rs) passed in debug and release builds. All four [engine tests](../tests/engine.rs) passed in debug. Clippy and rustfmt passed.

* The order example matched all six [specified range results](../docs/cpp-spec.md#conformance-example) at version 14 and after reopen. The reader at version 10 kept the previous values. Pending changes stayed invisible.
* Binary keys below the five-byte sentinel sorted correctly. A single-key clear preserved its exclusive upper boundary. Overlapping clears removed earlier sets and preserved later sets.
* A descending insert test exposed a split bug. With 5,000-byte keys and one commit per key, the old rule allowed internal pages with only two links to split into two links and one link. Commit 65 hit the depth limit. With a minimum capacity of four links, all 80 commits succeeded. After reopen, the tree had fewer than 160 nodes and every row matched.

The three contract tests use Rust files with the shared page cache disabled. They compare the results with the documented C++ behavior. They do not run the C++ engine or check file interchange.

Run from `redwood-rs`.

```sh
cargo test --test contract --test engine
cargo test --release --test contract
cargo clippy --test contract -- -D warnings
rustfmt --check --edition 2024 tests/contract.rs
```
