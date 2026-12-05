# How the Rust pager keeps a commit intact

**Problem.** If the computer stops halfway through saving a change, a reader could see half the change.

**Example.** Alice has 8 tokens and Bob has 2. Alice sends Bob 3. If the store overwrites Alice's page first, a restart could show Alice with 5 and Bob with 2.

**Solution.** Write the changed pages in free space. Save the address of the new tree only after those pages reach storage. Keep the old address in a separate block.

**Same transfer.** The old address leads to the pages with 8 and 2. The new address leads to the pages with 5 and 5. If the new address is only partly written, its checksum can fail. In that case, the store can reopen at the old address. A reader that already holds the old snapshot continues to see 8 and 2.

## Commit and recovery

The [C++ pager](https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L3647-L3722) saves a backup header and then replaces the primary header. The [standalone Rust pager](../src/pager.rs) alternates between two header slots. It uses a separate file format. It cannot open a C++ Redwood database. It does not implement page remapping or encryption.

1. The tree writes new pages and lists the pages they replace. The pager groups adjacent writes and can submit several groups together. Unchanged pages stay in place. The new root is the address of the top page of the new tree.
2. The pager writes the remaining batch and calls `File::sync_data`. A crash here leaves the current root intact.
3. It writes the new root, version and file boundary to the other header slot. It calls `File::sync_data` again.
4. After the second sync succeeds, the pager publishes the new root in memory. The former current slot becomes the backup.

An error during either write or sync blocks further commits until reopen. If the process stops after the header write but before it reports success, recovery can select either version. An uncertain commit must be checked after reopen.

On open, the pager verifies both headers and chooses the highest version with a valid checksum. It ignores a slot with a bad checksum. It fails if both checksums are bad. An I/O error, a valid checksum on an unsupported format, an inconsistent header, or a truncated file also causes open to fail. A data page with a bad checksum causes an error when read. The store does not roll back to hide a data error.

Recovery cannot distinguish a torn header from damage to a previously durable header. Losing the newest header can therefore roll back a completed commit. CRC32C detects many forms of accidental damage. It cannot authenticate data or detect a stale but intact page from an earlier use of the same ID.

## When a page can be reused

Suppose the transfer replaces Alice's page in version 7. Version 6 can still reach her old page. The pager records 7 as the first version that does **not** need it. The old page becomes free only after both conditions hold.

- The backup version is at least 7.
- The oldest snapshot the tree retains is at least 7, or there are no retained snapshots.

The tree must retire each displaced page exactly once and pass the oldest retained version to the pager. A long-lived snapshot can delay reuse and increase file size. Page IDs can repeat after reuse. A cache must replace or evict any old entry for the reused ID.

Before the first commit after open, the tree enumerates the page IDs reachable from each distinct root. The pager sorts these IDs, checks bounds and rejects overlapping pages. The two trees can share the same page. Pages reachable only from the backup stay reserved until the next commit. Gaps in the combined list are free. Bytes past the committed file boundary are ignored and may be overwritten.

This design avoids writing a free list on every commit. A reader can start after header recovery. It checks the height and key interval of each child it visits. The last child uses the upper bound its parent inherited from the level above. This check also applies to cached pages. A damaged branch outside the read path may first cause an error during the initial commit. Before it can allocate or retire pages, the writer must finish the walk for both roots. This costs memory proportional to the live page count and time to walk the branches and sort the IDs. To check every page of the selected tree before reading, call `Snapshot::verify()`. During normal operation the pager merges adjacent free runs. It does not shrink the file.

### How the pager groups writes

A batch of adjacent blocks can use one file write. Reusing many isolated blocks can break that batch into many small writes. For a file of at least 1 MiB, the pager first tries to extend the current batch into the next free block. If fewer than one fifth of the blocks are free, it looks for a free run of at least eight blocks (32 KiB). If there is no such run, it appends to the file. Short free runs can then merge with blocks freed by later commits.

When at least one fifth of the blocks are free, the pager can use even a one-block run. Smaller files, files at the format limit and multi-block records use the smallest run that fits. This rule trades file space for fewer small writes. It does not bound the space held by snapshots or guarantee a maximum file size.

## File format 1

All integers are unsigned and little-endian. Blocks contain 4,096 bytes. The first two blocks are header slots 0 and 1. Each has the following layout.

| Byte offset | Length | Contents |
| --- | --- | --- |
| 0 | 8 | ASCII `REDWOODR` |
| 8 | 4 | Format number, currently 1 |
| 12 | 4 | Slot number |
| 16 | 8 | Tree commit version plus 1 |
| 24 | 8 | Root page ID, or 0 for an empty tree |
| 32 | 8 | Index of the first block beyond the committed data area |
| 40 | 4,052 | Reserved, written as zero |
| 4,092 | 4 | CRC32C of the preceding 4,092 bytes |

The [store](../src/lib.rs) calls the initial empty tree version −1. The pager stores that version as 0. The first automatic commit has tree version 0 and stored version 1. The store shifts snapshot versions by the same amount before passing them to the pager.

The low 40 bits of a page ID hold its first block index. The high 24 bits hold the number of consecutive blocks. The pager accepts 1 to 4,096 blocks per page. The highest file boundary is 2⁴⁰ blocks. A single block has room for 4,080 payload bytes. Larger pages have one header for the entire run.

| Byte offset | Length | Contents |
| --- | --- | --- |
| 0 | 4 | CRC32C of the length, ID and payload |
| 4 | 4 | Payload length in bytes |
| 8 | 8 | Page ID |
| 16 | Variable | Payload, then zero padding to a block boundary |

The reader checks that the stored ID matches the requested ID and that the payload uses exactly the encoded number of blocks. Padding is outside the checksum.

### Tree payload

The [tree page codec](../src/page.rs) writes a one-byte height, a two-byte row count and the rows in ascending key order. A leaf has height 1. Each level above the leaves adds one to the height. A branch row stores the first key in a child and uses the child's eight-byte page ID as its value. A leaf row stores the user key and value.

Each row has the following fields in order.

| Length in bytes | Contents |
| --- | --- |
| 2 | Number of key bytes to copy from the start of the previous key |
| 2 | Number of remaining key bytes |
| 2 | Value length, or 65,535 if the length needs the next field |
| 4, only if the preceding field is 65,535 | Full value length |
| Variable | Remaining key bytes |
| Variable | Value bytes |

The first row stores the whole key. If two consecutive keys are `account/Alice` and `account/Bob`, the second row reuses 8 bytes and stores `Bob`. There is no compression across page boundaries. The reader expands the keys once per load.

A normal leaf fits in one block. A large row can span blocks. Long keys with little shared text can also leave very few links in a branch. In that case, the writer can use up to four blocks to fit more links. It stops extending the branch at 128 links. Four very large links can still exceed this space so a split can keep two links on each side.

### How the pager groups reads

Suppose a range crosses three leaves that occupy consecutive blocks. Reading one leaf at a time waits for storage three times. The [scan](../src/lib.rs) uses the child links in the parent to request all three blocks in one read. It can return the rows in either direction. It checks the ID, length and checksum of each block before decoding the page.

Now suppose updates move the middle leaf. The scan needs blocks 41, 90 and 43, in that order. The [tree](../src/tree.rs) finds missing pages in the interval. The pager sorts their addresses and joins adjacent blocks. In this case it still needs three reads. With [Linux native asynchronous I/O](direct.md), one thread can submit all three at once. The scan uses the decoded pages in key order.

Each scan group contains up to 32 missing leaves under one parent. Each leaf can span several blocks. The group covers at most 1 MiB and at most one quarter of the cache budget in file bytes. Row and byte limits can shorten it. Decoded pages count against the cache. On a branch miss, the reader can also fetch nearby branches. Before a sparse update, the tree groups reads for leaves it must change. It skips leaves it can keep or discard whole. With direct I/O it can collect leaf IDs from several parents and read up to 64 pages per batch. During the first commit after reopen, it also groups reads of branch pages.

A scan can reach a limit before it needs the last leaf in a group. If an early read fails, the scan loads any required page normally and reports errors from that read. Damage to a leaf outside the result need not fail a limited scan. [Regression tests](../tests/engine.rs) cover both cases.

### Prepare a group of independent reads

Call `Snapshot::prefetch_ranges` with pairs of lower and upper keys. Equal keys request a point. Other pairs cover a half-open range. For example, `(b"A", b"D")` covers A through C for single-letter keys. Read the values with the usual snapshot methods.

The [tree](../src/tree.rs) walks one level at a time. It skips duplicate requests for the same page. Each level can fetch up to 256 blocks and use up to half the cache budget in file bytes. With a small index and a large group, it can first fetch the whole level above the leaves. During the group, the cache gives index pages and requested leaves priority. The budget still applies. The hint can omit pages or fetch pages the caller never uses. Normal reads check child bounds and report errors.

## Filesystem assumptions

Use a local Unix filesystem that supports exclusive advisory file locks, hard links, positional reads and writes, and file and directory sync. The device must honor sync requests. Other programs must respect the lock and keep the file and its directory in place.

To create a file, the pager locks a temporary file in the same directory, writes both empty headers and syncs the file. It links the file at the requested path without replacing an existing file. It then removes the temporary name. An interrupted creation may leave a `.redwood-*.init` file. On every open, the pager syncs the database and its parent directory before it allows reuse. This also completes publication if a prior process stopped just before a sync.

See the [pager test results](../results/pager.md) for the recovery cases exercised so far.
