# Read one version on several threads

A report can read faster when several people split the work. They must all read the same copy. Suppose a writer removes order 101 and marks order 102 as paid in one commit. Two workers that start on opposite sides of that commit could report a state that never existed.

Give both workers the same [shared snapshot](../src/parallel.rs). It holds one committed root. If the report starts before the commit, both workers still see the old orders. The writer can publish new pages while they read.

## Run two readers

Use a new database file. This example returns one owned value per worker, in worker order.

```rust
use redwood::Store;

fn main() -> std::io::Result<()> {
    let mut store = Store::open("orders")?;
    store.set(b"order/101", b"open")?;
    store.set(b"order/102", b"open")?;
    store.commit()?;
    let report = store.snapshot().share();

    let keys = [b"order/101", b"order/102"];
    let rows = std::thread::scope(|scope| -> std::io::Result<_> {
        let readers = scope.spawn(|| report.run(2, 8 << 20, |i, view| view.get(keys[i])));
        store.clear(keys[0], keys[1])?;
        store.set(keys[1], b"paid")?;
        store.commit()?;
        readers.join().unwrap()
    })?;

    assert_eq!(rows, vec![Some(b"open".to_vec()), Some(b"open".to_vec())]);
    assert_eq!(store.snapshot().get(keys[0])?, None);
    Ok(())
}
```

## When a page can be reused

```mermaid
sequenceDiagram
    participant W as Writer
    participant S as Shared snapshot
    participant R as Workers
    W->>S: Pin the root before the two changes
    S->>R: Give each reader a reference to that root
    W->>W: Write and sync new pages, then publish a new root
    R->>R: Read both old orders
    R-->>S: Drop local readers
    S-->>W: Last reference to the old version expires
    W->>W: Reuse retired pages once both headers and history allow it
```

The [writer](../src/lib.rs) holds a weak reference to each past version. The store's history, each shared handle and each local snapshot keep a strong reference to their version. The [pager](../src/pager.rs) checks the oldest live version at commit. An old reader can delay reuse and increase file size. Even after the writer closes, the last reader keeps the file lock.

## Choose how to run work

- `SharedSnapshot::run` starts 1 to 256 scoped workers. It charges shared branch pages to the given cache budget and divides the rest among workers. Each callback processes its own part of the input. For example, worker 0 can scan orders below 102 and worker 1 can scan the rest. A single range call still runs on one worker.
- If you already have threads, send a cloned handle to each one. Call `reader(cache_bytes)` once per thread to keep a local cache across calls. Set each budget yourself. These independent readers do not share an index.
- Workers share the open file and use explicit offsets. They can overlap I/O. Each worker keeps its own leaf cache and scratch buffers. Root pages, live views, buffers and the writer's cache use additional memory.
- Read-only handles cannot publish changes. Keep the writer on its original thread. To see a later commit, obtain a new shared snapshot.
- `run` joins all workers. It returns results in worker order or the first I/O error in that order. A worker panic propagates to the caller. Return owned values, counts or digests. The zero-copy views stay on their worker.

## Avoid repeated index reads

Several workers can need the same branch page to find different leaves. With a small cache per worker, each may read that branch many times. A group started by `run` can keep one copy of the index pages just below the root.

On the first lookup, one worker [loads the branches](../src/tree.rs) for the group. The others wait for that step. Each worker gets a local reference to the same immutable key index and encoded data. It can then look up a branch without waiting for the other workers. A group uses only the root and file boundary of its pinned version.

This step applies when there is more than one worker and the root points to branches. Their file blocks must fit within 1 MiB and one eighth of the budget. The group keeps at most one third of the budget for decoded branches and local page wrappers. Missing pages use the normal read path. The usual height and key checks still apply. The shared pages expire with the group.

See the [concurrent tests](../tests/parallel.rs) for pinned versions, page reuse, file locks and worker failure.
