# Standalone Redwood in Rust

This experimental engine implements Redwood's ordered key-value operations and snapshot reads in a single Rust process. The writer runs on one thread. You can read a committed version on several threads. It uses a **new file format** and cannot read or write C++ Redwood files. It has no FoundationDB server dependency and no external Rust crates.

- [How C++ Redwood works](docs/how-it-works.md) follows three orders through a commit, a scan and recovery.
- [C++ specification](docs/cpp-spec.md) defines the storage contract and links to a fixed source revision.
- [Rust file format](docs/pager.md) explains allocation, sync order, recovery and filesystem assumptions.
- [Parallel readers](docs/parallel.md) shows how to split reads across workers while the writer commits.
- [Standalone commands](docs/cli.md) include an example that closes and reopens a store.
- [Single-thread performance report](results/single-thread.md) covers matched direct I/O on ordered and fragmented files, warm reads, grouped requests and durable writes. The [final one-core retest](results/retest-shared.md) checks the same workloads on the build with a shared index.
- [Multi-thread performance report](results/multi-thread.md) compares 1, 2, 4 and 8 readers. It includes the effect on a concurrent writer.
- [Cold reads on one CPU](bench/cold.md) use [Linux direct I/O](docs/direct.md) in both engines. See the [first cold comparison](results/cold.md), [initial measurements](results/cold-initial.md) and [read-path tests](results/reads.md).
- [Warm single-core comparison](bench/README.md) describes the workloads and the pass criteria. See the [original measurements](results/performance.md) and [retest](results/warm-after-cold.md).

## Run

Use Rust 1.89 or later on a local Unix filesystem. Run from this directory.

```sh
cargo test --offline
cargo build --offline --release
dir=$(mktemp -d)
printf 'set 01 08\ncommit\n' | target/release/redwood "$dir/store"
printf 'verify\nget 01\n' | target/release/redwood "$dir/store"
```

The first process should print `pending` and `committed 0`. The second should print `verified 0 1` and `value 08`. Both commands leave the database in `$dir/store`.

## Use the library

A writer needs to save several changes together. A reader must never see half of them. In the [orders example](docs/how-it-works.md), one reader opens version 10. A writer removes order 101 and marks order 102 as paid. Only readers of the new version should see these changes.

Each commit saves a new tree root. Each reader holds the root it started with. Here is the same example with a fresh database path.

```rust
use redwood::Store;

fn orders(path: &std::path::Path) -> std::io::Result<()> {
    let mut store = Store::open(path)?;
    store.set(b"order/101", b"new")?;
    store.set(b"order/102", b"new")?;
    store.set(b"order/103", b"")?;
    store.commit_at(10, 10)?;
    let old = store.snapshot();

    store.clear(b"order/101", b"order/103")?;
    store.set(b"order/102", b"paid")?;
    store.commit_at(14, 10)?;

    assert_eq!(old.get(b"order/101")?, Some(b"new".to_vec()));
    let current = store.snapshot();
    assert_eq!(current.get(b"order/101")?, None);
    assert_eq!(current.get_prefix(b"order/102", 2)?, Some(b"pa".to_vec()));
    assert_eq!(current.get(b"order/103")?, Some(vec![]));
    Ok(())
}
```

Use `commit()` for consecutive versions starting at zero. Use `commit_at(version, oldest)` to keep history in memory. An existing snapshot can outlive the writer and delay page reuse. A value from `get_ref` or a range from `range_ref` keeps its leaf data alive without holding the file open. The default shared cache budget is 64 MiB. Use `Store::open_with_cache` to change it. The budget excludes pending mutations, allocator bookkeeping and data retained by readers.

## What the port preserves and changes

| Area | Rust behavior |
| --- | --- |
| [Mutation buffer](src/batch.rs) | Collect sets in an arena. At commit, sort them and keep the last set for each key. Discard sets covered by a later clear. Merge overlapping clear intervals before visiting the tree. |
| [Tree updates](src/tree.rs) | Reuse unchanged child links. Merge changes into affected leaves and write new paths to the root. Unlink fully cleared subtrees and collect their page IDs during the commit. |
| [Page encoding](src/page.rs) | Compress each key against its immediate predecessor. Index decoded keys and keep values in the encoded page. A same-size overwrite copies the packed page and reuses the key index. C++ uses ancestor deltas in `DeltaTree2`. |
| [Storage](src/pager.rs) | Use physical links, checksummed blocks and two alternating root headers. Rebuild free space before the first commit after open. C++ uses logical remapping and persistent queues. |
| [Reads](src/lib.rs) | Seek by unsigned byte order. Support exact and prefix reads and half-open scans in both directions. Include the row that reaches the byte limit. Set `more` when either limit is reached. |
| [Version retention](src/lib.rs) | For a cutoff in a version gap, Rust keeps the preceding commit. C++ can expire it. Rust can prune through the current commit immediately. Both preserve held readers and recover only the latest selected commit on reopen. |

The supported key space ends before five `ff` bytes. Keys may contain up to 65,535 bytes and values up to 1 MiB. Invalid arguments return errors. An I/O error during commit requires closing and reopening the store. Check the recovered version before deciding whether to retry.

## Scope and limits

Each public call waits for its I/O. Buffered I/O is the default. On Linux, `Store::open_direct` requests `O_DIRECT`. On x86-64 Linux, one thread can submit several direct reads or writes together. It has no Flow adapter, parallel commits, encryption, simulation integration or automatic migration. The cost of the first commit after open grows with the number of live pages. The file reuses freed space but does not shrink. Sparse leaves can remain after clears. Corruption of the newest root header can cause recovery to select an older commit. See the [recovery limits](docs/pager.md#commit-and-recovery).

The [milestone results](results/) distinguish model tests, process termination, simulated file damage and measured comparisons with the real C++ engine. Single-core results apply to the workloads and machine tested.
