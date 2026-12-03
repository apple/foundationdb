# Grouped reads and the first commit after reopen

The [initial comparison](cold-initial.md) measured a 10.43 s median Rust
full scan with a separate read for each missing leaf. The [pager](../docs/pager.md)
can now read adjacent leaves together. A reader can start after checking
the root headers. The writer reconstructs the free list before it changes
any pages.

## Three regression checks

- [Ancestor bounds](../src/bounds_tests.rs). In a four-level tree, the
  root splits at key `64` in hex. A damaged branch on the left contains
  `c8`. Its checksum is valid. Before the bound check, the test failed.
  A scan ending at `65` returned `00, c8, 64`. With the fix, both
  scan directions and a point lookup on the damaged path report
  `InvalidData`. A lookup on the right still succeeds.
- [Damaged backup](../tests/engine.rs). The current tree is readable.
  Before the first allocation, the writer detects damage to the backup
  root. It rejects the commit and retry. The database stays byte-for-byte
  unchanged.
- [Read limits](../tests/engine.rs). A damaged leaf outside the result
  does not break a limited scan. An exact read or scan that needs the
  damaged leaf reports the error.

## Local checks

All 31 tests passed on macOS arm64 with rustc 1.98.0 in debug and
release and 1.91.1 in debug. Formatting, Clippy and all five Python
driver tests passed. Run from `redwood-rs`.

```sh
cargo fmt --check
cargo clippy --all-targets --offline -- -D warnings
cargo test --offline
cargo test --offline --release
python3 -B -m unittest discover -s bench -p test_cold.py
```

The macOS tests exercise buffered I/O. On supported Linux systems, the
read-limit regression also runs with direct I/O. Select a disk that
supports it by setting `TMPDIR` before running Cargo.
