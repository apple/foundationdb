# Standalone process and restart

All three [process tests](../tests/cli.rs) passed in debug and release builds with rustc 1.98.0 on `aarch64-apple-darwin`. Clippy and formatting passed. The [command-line example](../docs/cli.md) produced the documented output with the release binary.

- A writer acknowledged version 0 with values 8 and 2. It accepted an overwrite and a range clear without committing them. Reads still returned 8 and 2. The test killed the writer and checked for Unix signal 9. A new process verified version 0, read the original values and committed version 1. A third process verified version 1 and read 5 and 5.
- The binary key test checked empty bytes, a reverse scan, a row limit, an exclusive upper bound and discard of pending changes at end of input.
- Five malformed commands stopped execution before a subsequent commit. The store remained empty.

The kill occurred between commits. This test does not cover power loss or interruption during a sync. See the separate [pager checks](pager.md) for simulated torn writes.

Run from `redwood-rs`.

```sh
cargo test --offline --test cli
cargo test --offline --release --test cli
cargo clippy --offline --bin redwood --test cli -- -D warnings
rustfmt --edition 2024 --check src/main.rs tests/cli.rs
```
