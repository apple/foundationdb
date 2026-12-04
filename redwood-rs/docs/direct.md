# Run with Linux direct I/O

Use `Store::open_direct(path, cache_bytes)` on x86-64 or AArch64 Linux to request `O_DIRECT` on the database file. Use a local disk filesystem that supports direct I/O with 4,096-byte alignment. The [store API](../src/lib.rs) keeps buffered file I/O as the default for `Store::open` and `Store::open_with_cache`.

```rust
use redwood::Store;

fn main() -> std::io::Result<()> {
    let mut store = Store::open_direct("accounts", 64 << 20)?;
    store.set(b"Alice", b"5")?;
    store.commit()?;
    assert_eq!(store.snapshot().get(b"Alice")?.as_deref(), Some(&b"5"[..]));
    Ok(())
}
```

The flag asks Linux to bypass the file page cache. It does not disable Redwood's cache of decoded tree pages. Set `cache_bytes` to 0 to disable that shared cache. A snapshot can still hold the root page and a read result can hold leaf pages.

The [pager](../src/pager.rs) sets the flag on creation and reopen. All database reads and writes use the same descriptor, including the two root headers and the allocation checks before the first commit. The pager aligns buffers, lengths and file offsets to 4,096 bytes. Direct I/O does not change the [file format or two-sync commit protocol](pager.md). Close all snapshots and the store before changing modes.

Other platforms return `ErrorKind::Unsupported`. If the filesystem rejects the open or an I/O request, the pager returns the error. It never retries with a buffered descriptor. A filesystem can accept the flag without bypassing its cache. For a disk benchmark, check the filesystem and device as well as the descriptor flags.

## Overlap scattered requests on one thread

On 64-bit x86 Linux, the [transfer code](../src/disk.rs) uses native asynchronous I/O for a direct transfer with more than one file range. The caller submits the batch and waits for all completions. The kernel can process requests together. The caller keeps the aligned buffer until every request finishes. If a request fails, the caller destroys the queue before releasing the buffer.

Single ranges use positional I/O. So do buffered transfers and AArch64 transfers. The store API waits for each batch in all modes. A commit still syncs data before it publishes a header. A failed speculative read leaves the page out of the cache. If the scan needs it, a normal read checks it again.

## Check the selected mode

Run the [integration test](../tests/direct.rs) from `redwood-rs`. On Linux, set `TMPDIR` to an existing directory on the disk being tested. This example uses the current directory.

```sh
TMPDIR="$PWD" cargo test --offline --test direct
```

On supported Linux architectures, the test uses `/proc/self/fdinfo` to check the descriptor flags after creation and reopen. It checks every surviving row after a range clear, switches to buffered I/O for an update, then reads it back with direct I/O. On other platforms, the test checks for an explicit error and no new file.

See the [direct I/O test results](../results/direct.md).
