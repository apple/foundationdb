# Scattered I/O checks

The [baseline](fragmented-initial.md) exposed slow sparse commits, scans and long-key reads. This revision groups independent I/O requests on one thread. It also fits more child links under a branch when keys share little text. See the [pager](../docs/pager.md#how-the-pager-groups-reads) and [I/O rules](../docs/direct.md).

- The [transfer test](../src/disk.rs) writes three blocks out of order, forces a short read beyond the end of the file, then checks all three blocks again.
- The [page test](../src/page.rs) checks branch sizes and decoding for three key widths.
- The [sparse update test](../tests/direct.rs) removes whole branches, inserts keys into gaps and updates multi-block leaves. It checks the current, held and reopened versions against an ordered map.

All 35 Rust tests passed on macOS in debug and Release. The macOS tests use positional I/O. On the Linux dev VM, all 34 Release tests in the build before the sparse update test passed, including native asynchronous I/O. Clippy passed on both systems. The performance comparison records the full Linux retest separately.
