# Direct I/O

The [integration test](../tests/direct.rs) passed with rustc 1.98.0 on x86-64 Linux 6.8.0-147 with ext4. It found one database descriptor with `O_DIRECT` on creation and reopen. It found one without the flag after the switch to buffered mode. All 200 surviving 4,000-byte values and the 128,009-byte value matched.

On AArch64 macOS, `cargo test --offline --test direct --test cli --lib` passed all 21 tests with rustc 1.98.0. The alignment test checked the header and 512 successive batch sizes. The unsupported-platform test found no database file after the error. These checks did not exercise AArch64 Linux or measure throughput.

Run the [mode check](../docs/direct.md#check-the-selected-mode) on the target filesystem.
