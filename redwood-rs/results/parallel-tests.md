# Concurrent snapshot checks

All 39 Rust tests passed in debug and Release on macOS. The three new [parallel tests](../tests/parallel.rs) also passed 16 more times in Release. Clippy passed for the library and tests. The [two-order example](../docs/parallel.md#run-two-readers) passed as a Rust documentation test.

| Test | What it checked |
| --- | --- |
| Version lifetime | A reader asked for version 17 and got commit 10. A shared handle and a worker-local reader kept that version and the file lock after history expired and the writer closed. Reopen returned commit 45. |
| Concurrent commits | Readers with different cache budgets kept reading the original 32 rows during eight rounds of clears and writes. After they finished, 16 more commits stayed within two rounds of additional file space. Reopen recovered the final rows. |
| Worker failures | Results followed worker index order. Invalid worker counts failed. All workers finished even when a callback returned an error or panicked. The handle remained usable. |

The tests exercise selected schedules. They cannot rule out all races. The macOS run used buffered I/O. On supported Linux systems the concurrent commit test requests direct I/O.

## After sharing branch pages

All 40 Rust tests passed on macOS in debug and Release. All 16 Python driver tests, Clippy, formatting and the documentation example also passed.

- The fourth [parallel test](../tests/parallel.rs) used four workers to check 320 leaves after the writer pruned the old version. Later it damaged a branch in the closed file. Each reader could use the healthy branch. A read of the damaged branch returned an error.
- The [key boundary test](../src/bounds_tests.rs) checked that two workers used the same backing allocation for a branch. Both rejected a descendant with a key outside its ancestor's interval.
