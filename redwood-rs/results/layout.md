# Leaf layout check

Each inspector walks the committed leaf links in key order. A **run** is a sequence of consecutive 4 KiB file blocks. A gap or a step backwards starts a new run. The count measures fragmentation within the tree. It does not describe how the filesystem or device maps those file blocks to media.

- [Rust](../src/layout.rs) uses the block address and span in each child link.
- The opt-in [C++ inspector](../bench/kvstore/RedwoodLayout.inc) resolves one-page links at the committed version. A multi-page link already has physical addresses. See the [tree](https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L6058-L6064) and [pager snapshot](https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L4062-L4081).

All 32 Rust tests passed on x86-64 Linux with the test directory on ext4. The layout test wrote three two-block leaves in one run. Replacing the middle leaf produced three runs. The older snapshot still had one run. After close and reopen, the current layout still had three runs. To repeat the test, run `cargo test --offline --lib count_runs_at_each_snapshot` from the crate directory.

This test exercises the Rust inspector. The comparison workload checks the C++ counts separately.
