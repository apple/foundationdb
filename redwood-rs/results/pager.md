# Durable pager

All 11 [pager tests](../src/pager.rs) passed on `aarch64-apple-darwin` with warnings denied. The checks ran on rustc 1.91.1 and 1.98.0 without optimization, and on 1.98.0 with `-O`. Formatting and Clippy passed on 1.98.0.

- The allocator completed 5,000 seeded requests and releases without overlapping live runs. The free runs merged back into one run.
- Six replacements preserved a pinned version. A separate test reopened after each of 16 replacements and used at most five 4 KiB blocks, including the two header blocks.
- Recovery handled a damaged current header, a partially written header, an unpublished file tail and a page shared by both roots.
- The tests rejected a competing lock, unsupported format, malformed tree walk, wrong page ID, corrupted payload and truncated file. A failed write blocked retries until reopen.
- The checksum tests compared CRC32C with a fixed reference value and a software implementation. Payload tests crossed both the page and batch boundaries.

The fault tests changed file bytes and forced a write through a read-only descriptor. They did not simulate loss of power or a device that ignores sync. These checks cover the pager in isolation.

Run from `redwood-rs` with the desired toolchain active.

```sh
rustc --edition 2024 -D warnings --test src/pager.rs -o /tmp/redwood-pager-tests
/tmp/redwood-pager-tests
rustc --edition 2024 -D warnings -O --test src/pager.rs -o /tmp/redwood-pager-tests
/tmp/redwood-pager-tests
rustfmt --check --edition 2024 src/pager.rs
clippy-driver --edition 2024 -D warnings --test src/pager.rs -o /tmp/redwood-pager-tests
```
