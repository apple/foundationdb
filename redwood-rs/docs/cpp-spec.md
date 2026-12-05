# C++ Redwood storage engine specification

This document describes `SSD_REDWOOD_V1` at FoundationDB revision `25d8e2c080fd4403e99638bad7ae538f2c0f6023`. Start with [How Redwood works](how-it-works.md) for a worked example. The first two sections specify observable behavior. The remaining sections describe the C++ implementation, its disk format, and how to check a port. Matching the read API alone does not establish file compatibility.

## Storage interface

The [storage contract] and [concurrency contract] apply to one store. The [Redwood adapter] wraps `VersionedBTree` and `DWALPager`. FoundationDB transaction conflict checks, replication, and distributed recovery are outside this interface.

### Data and writes

* Model each committed view as a sorted map from byte strings to byte strings. Compare keys lexicographically by unsigned byte, then by length if one is a prefix. The tree covers `[empty, FF FF FF FF FF)` in hex. The upper bound is a sentinel. An empty value is present. Missing is a separate state. [Byte order], [tree bounds], [presence flag].
* Wait for `init()` before use. Repeated calls return the initialization future. A new tree starts empty at `invalidVersion = -1`. The adapter assigns the first commit version 0 and increments by one per call. After recovery it starts at the recovered version plus one. [Initial version], [version constants], [new pager], [adapter versions].
* `set(k,v)` stages a replacement. `clear([a,b))` requires `a < b` and removes every key `a <= k < b`. To clear only `k`, use the exclusive end `k` followed by byte `00`. Apply operations in call order. A later set inside a clear restores that one key. A later clear removes earlier sets in its interval. [Write paths], [single-key interval].
* `commit()` seals the pending batch, including an empty batch. Later writes enter a fresh batch. Commits finish in submission order. For a disk store, a successful future means the batch is atomically durable. Reads use the last published snapshot and cannot see pending writes. A read overlapping a commit uses one snapshot throughout. The adapter accepts the `sequential` argument without changing this path. [Batch handoff], [adapter commit], [publication].
* Wait for a successful commit before closing if the last batch must survive. `close()` releases resources and retains the file. `dispose()` also requests deletion. Shutdown can cancel outstanding work. Capture `onClosed()` before shutdown and wait for it. Observe errors on the operation future and through `getError()`. [Adapter shutdown], [tree cancellation], [file release].

### Reads

| Operation | Result |
| --- | --- |
| `readValue(k)` | The value of exactly `k`, or absent. |
| `readValuePrefix(k,n)`, `n >= 0` | Absent if missing. Otherwise the first `min(n, len(value))` bytes. A zero-length result is present. |
| `readRange([a,b), rows, bytes)` | Ordered pairs with `a <= key < b`, plus the flag `more`. Require `bytes > 0`. Both limits default to `1 << 30`. |

The following rule specifies the range result for valid limits. Count only the lengths of the key and value. Include the whole row that reaches or crosses the byte limit. If the last matching row hits either limit, `more` is still true. A continuation can therefore return no rows.

```text
if rows == 0: return [], false
visit matching keys in ascending order if rows > 0, descending otherwise
for each matching (key, value):
    append (key, value) to output
    bytes -= len(key) + len(value)
    if len(output) == abs(rows) or bytes <= 0: return output, true
return output, false
```

Forward scans start at the first key greater than or equal to `a`. Reverse scans start at the last key strictly below `b`. To continue, start after the last returned key in the forward direction or use that key as the new exclusive end in reverse. Keep the same snapshot if the pages of results must describe one view. Separate adapter calls can observe intervening commits. [Forward scan], [reverse scan and flag], [byte count], [default flag], [continuation].

The adapter retains the memory backing its returned rows and values. A borrowed tree cursor record has a shorter lifetime. Copy it before changing pages if it must survive that move. [Point and prefix reads], [range ownership], [cursor lifetime].

## Versioned tree interface

This layer accepts caller-supplied versions. The adapter only exposes latest reads.

* Write versions increase and can skip numbers. Repeating the last committed version is a no-op only with zero pending mutations. The pager asserts that a new commit advances the version. [Version checks], [pager checks].
* A cursor obtains the retained snapshot with the largest commit version at or below the requested version. The lookup returns the newest for a future version and throws `version_invalid` if there is no predecessor. The cursor takes the root from that snapshot. [Selection], [root lookup].
* The caller can advance the oldest readable version. The pager requires a nondecreasing value no greater than the preceding committed version. The tree captures the target when sealing a batch. The adapter sets the next target **after** submitting the current batch. A caller must not rely on lookup below the advertised oldest readable version, even if a pinned snapshot still makes it possible. [Retention contract], [target and reuse cutoff], [adapter ordering].
* The pager drops old snapshots from the front only while it owns the last reference and a newer snapshot exists. An active reader can delay reuse. Reopening restores the recovered commit as the only initial snapshot. Historical snapshot handles do not survive a restart. [Expiry], [reopen].

### Conformance example

Set `order/101 = new`, `order/102 = new`, and `order/103 = ""`. Commit at version 10 and hold a snapshot. Clear `[order/101, order/103)`, then set `order/102 = paid`. Commit at 14. Before publication, the latest view still contains all three rows. The held view remains unchanged. A lookup for version 12 selects 10 while 10 is retained.

In version 14, `101` is absent, the two-byte value prefix of `102` is `pa`, and `103` has a present empty value. The remaining rows occupy 13 and 9 bytes. For `[order/101, order/104)`, expect the following suffixes.

| Rows | Bytes | Returned suffixes in order | `more` |
| ---: | ---: | --- | --- |
| 0 | 100 | none | false |
| 3 | 12 | 102 | true |
| 3 | 22 | 102, 103 | true |
| 2 | 100 | 102, 103 | true |
| -3 | 10 | 103, 102 | true |
| -3 | 100 | 103, 102 | false |

## Tree and page algorithms

1. **Coalesce writes.** The selected mutation buffer is an adaptive radix tree. A boundary records a change to the key itself and a separate flag to clear the interval up to the next boundary. When a new boundary splits a cleared interval, it inherits the clear. A set affects only the boundary value. A range clear drops interior boundaries. [Boundary fields], [buffer selection], [insert and erase].
2. **Visit affected subtrees.** Partition the mutations by child range. Skip unchanged ranges. Unlink fully cleared children. Free leaf children through the pager and queue deeper subtrees for later traversal. Recurse for partial changes and merge the resulting links in key order. [Subtree decisions], [lazy clear].
3. **Update a leaf.** Work on a copy. A same-size replacement can overwrite the copied value bytes. Insert or mark records deleted if the page can accept the change. Otherwise merge surviving and new records into sorted pages. The split algorithm estimates compressed sizes, permits multiple blocks, and can balance free space between the last two pages. [Leaf updates], [leaf results], [split rules].
4. **Repair parent links.** A parent record gives a lower bound and an array of child page IDs. The next boundary supplies the child's upper bound. A separator between leaves can end after the first distinguishing byte. A boundary without a child can preserve an adjacent page's key compression after deletion. Build more root levels if needed. Replace a completely removed root with an empty leaf. [Boundaries], [links], [root changes].
5. **Read through a cursor.** Keep the path from the snapshot root. An exact lookup chooses the child for the key, then tests equality at the leaf. A missing child or unequal leaf key is a miss. Scans walk within a leaf, ascend to find the next or previous child, skip empty links, and descend again. Prefetch can request sibling pages early. [Seeks], [prefetch and movement].

### Compressed records

A [tree page] stores the offset of its binary search tree, its height (1 for a leaf), and a key/value byte count. Internal records compare by key and then optional value. The [record comparator] does not use a per-record commit version.

Each page contains a `DeltaTree2`. At build time it chooses a balanced split point. Each record borrows the longer common prefix from its lower or upper ancestor, with ties going to the lower one. At the outer edges, the base can be a page boundary. Changing such a boundary without re-encoding the page could change decoded keys. [Construction], [decoding], [bounds and cache].

A delta contains one flag byte, three unsigned lengths, the value bytes, and the key suffix. The flags specify lower base (`0x80`), deleted (`0x40`), present value (`0x20`), and length format (`flags & 3`). A deleted node may still supply prefix bytes to descendants. The child offsets within a page are relative to the start of its binary tree. They use 16 bits each, or 32 if the capacity exceeds 65,535 bytes. [Delta layout], [encoder], [tree layout], [offset threshold], [capacity test].

| Length format | Prefix bits | Suffix bits | Value bits | Condition |
| ---: | ---: | ---: | ---: | --- |
| 0 | 8 | 8 | 8 | Both key lengths fit in 8 bits and value length < 256 |
| 1 | 8 | 8 | 16 | Both key lengths fit in 8 bits and value length is 256 to 65,535 |
| 2 | 8 | 8 | 32 | Both key lengths fit in 8 bits and value length >= 65,536 |
| 3 | 16 | 16 | 32 | Either key length exceeds 255 |

## Pager and durable state

### Page addressing and reuse

A single-block atomic update writes to a new physical ID, appends `(version, original ID, new ID)` to the remap queue, and returns the original logical ID. A read selects the newest mapping at or before its snapshot version. Without a mapping it reads the original ID. The cache indexes pages by physical ID and shares pending reads. A multi-block update allocates a new array of IDs and replaces the link. [Single-block write], [address translation], [cache], [multi-block write].

Allocation tries the free list, eligible delayed frees, then file growth. The reuse cutoff is the earlier of the last committed retention target and the oldest remaining snapshot. Cleanup can discard superseded mappings, copy a replacement back to the original ID, or keep a replacement that a parent now references directly. It delays reuse when an in-flight read could still need the block. [Allocation], [detach], [cleanup cases], [read race].

### File layout

| Object | Fields and checks |
| --- | --- |
| File geometry | Primary and backup headers use 4,096-byte blocks 0 and 1. For ordinary pages, round logical size up to a multiple of 4,096. The file offset is the physical ID times the block size used for that page. An extent holds a whole number of pages. New store defaults are 8 KiB logical pages and 32 MiB extents. [Block size], [rounding], [header writes], [file offsets], [defaults]. |
| Page envelope | Header version 1. Includes type, offsets, first physical ID, and write metadata. The normal `XXHash64` encoding uses XXH3-64. The header checksum covers the headers with the checksum field zeroed. The payload checksum uses the physical ID as seed. Reads check the recorded physical ID. [Version], [layout and checksums], [verification]. |
| Pager commit header | Format 10. Stores geometry, page and queue counts, committed and oldest versions, free and delayed-free queues, extent queues, remap queue, and the tree's commit record. [Pager fields]. |
| Tree commit record | Format 17. Stores encoding, height, root ID array, lazy delete queue state, and a legacy encryption field. [Tree fields]. |

These fields describe the main structures. A compatible reader also needs the exact FoundationDB object serialization, queue codecs, and legacy format rules. Test file interchange separately in both directions before using a port on existing files.

### Commit on an existing disk file

1. Finish tree updates. Stop lazy deletion, flush its queue, and serialize the tree header.
2. Write the last committed header to backup block 1. Stop remap cleanup, flush the pager queues, and wait for outstanding writes.
3. Sync the file. The replacement pages, queue changes, and backup header are now durable.
4. Write the new primary header to block 0 and sync again.
5. Publish the new snapshot, expire eligible snapshots, resume cleanup, and complete the commit.

For a new file, atomic creation hides the file until the final sync, so the pager skips the first sync. Memory-only mode skips file writes and syncs. [Tree commit], [pager commit], [memory-only writes].

### Recovery and failure boundaries

| Condition | C++ behavior |
| --- | --- |
| Existing file shorter than two header blocks | Fail with `storage_engine_not_initialized`. |
| Valid primary | Use it. Recovery does not compare version numbers in both headers. |
| Primary page header version or encoding unsupported, page decoding failed, or header checksum failed | Try the backup. If valid, restore and sync block 0 before continuing. |
| Wrong physical page ID, other primary read errors, or invalid backup | Propagate the error. |
| Unsupported pager or tree format | Reject the file. A tree encoding mismatch also fails outside the legacy simulation case. |
| Data page fails verification | Report the read error. Header fallback does not repair data pages. |

The pager opens the file with a lock, restores queue states, and rebuilds the mapping table. The tree restores its root and lazy delete queue. After an interrupted commit, the caller cannot infer the outcome from a missing acknowledgment. Reopen and inspect the recovered commit. A checksum can detect damage but cannot restore missing data. [Open and fallback], [queue recovery], [tree recovery], [data page errors].

## Checks for a port

Use an independent sorted map per committed version. Replay the same inputs and compare key order, value bytes, absence, and `more`. Include binary keys, prefix-related keys, an empty key, empty values, overlapping clears, empty commits, cursor gaps, page splits, large values, and reads held across commits. Check the conformance example before and after reopen. For crash tests, interrupt writes at each durability boundary and reject mixed batches. Test corrupt headers separately from corrupt data pages.

Useful C++ references include [exact reads and retained values], [forward and reverse verification], [reopen and space reclamation], and [close with queued commits].

For timing, the C++ suites cover [buffer inserts], [batched sets and scans], [prefix compression and ordered inserts], and [random ranges of different widths]. Some tests delete a fixed filename. Use an isolated working directory. Keep memory-only and durable runs separate. Match inputs, batch sizes, returned rows, timing boundaries, and CPU affinity. Include the final commit in write time. Report cache and working-set sizes.

[storage contract]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/include/fdbserver/kvstore/IKeyValueStore.h#L47-L74
[concurrency contract]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/include/fdbserver/kvstore/IKeyValueStore.h#L144-L161
[Redwood adapter]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L7819-L7866
[Byte order]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/flow/include/flow/Arena.h#L497-L510
[tree bounds]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L7816-L7817
[presence flag]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L4344-L4365
[Initial version]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L1962-L1964
[version constants]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbclient/include/fdbclient/FDBTypes.h#L591-L596
[new pager]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L2411-L2448
[adapter versions]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L7857-L7866
[Write paths]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L5034-L5061
[single-key interval]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbclient/include/fdbclient/FDBTypes.h#L616-L627
[Batch handoff]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L7294-L7339
[adapter commit]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L7914-L7922
[publication]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L3690-L3718
[Adapter shutdown]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L7868-L7928
[tree cancellation]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L5279-L5291
[file release]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L3775-L3797
[Forward scan]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L7948-L8026
[reverse scan and flag]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L8027-L8087
[byte count]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbclient/include/fdbclient/FDBTypes.h#L477-L483
[default flag]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbclient/include/fdbclient/FDBTypes.h#L839-L844
[continuation]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbclient/include/fdbclient/FDBTypes.h#L798-L806
[Point and prefix reads]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L8089-L8125
[range ownership]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L8012-L8017
[cursor lifetime]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L7405-L7414
[Version checks]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L7312-L7329
[pager checks]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L3724-L3729
[Selection]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L4115-L4122
[root lookup]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L7790-L7811
[Retention contract]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/IPager.h#L705-L711
[target and reuse cutoff]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L3352-L3365
[adapter ordering]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L7914-L7920
[Expiry]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L4096-L4113
[reopen]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L2372-L2394
[Boundary fields]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L5371-L5397
[buffer selection]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L5490-L5496
[insert and erase]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/ArtMutationBuffer.h#L96-L146
[Subtree decisions]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L6984-L7107
[lazy clear]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L5094-L5176
[Leaf updates]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L6614-L6721
[leaf results]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L6846-L6916
[split rules]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L5674-L5796
[Boundaries]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L5818-L5844
[links]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L4246-L4266
[root changes]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L7364-L7398
[Seeks]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L7614-L7663
[prefetch and movement]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L7663-L7787
[tree page]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L4686-L4714
[record comparator]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L4282-L4298
[Construction]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/DeltaTree.h#L1698-L1724
[decoding]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/DeltaTree.h#L1212-L1230
[bounds and cache]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L6078-L6119
[Delta layout]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L4307-L4380
[encoder]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L4607-L4655
[tree layout]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/DeltaTree.h#L944-L976
[offset threshold]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/DeltaTree.h#L1011-L1012
[capacity test]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/DeltaTree.h#L1666-L1676
[Single-block write]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L2767-L2790
[address translation]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L3158-L3206
[cache]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L3060-L3093
[multi-block write]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L6172-L6201
[Allocation]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L2533-L2555
[detach]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L2819-L2855
[cleanup cases]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L3396-L3429
[read race]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L3494-L3506
[Block size]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L3970-L3982
[rounding]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L2151-L2173
[header writes]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L2689-L2708
[file offsets]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L2637-L2640
[defaults]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/core/ServerKnobs.cpp#L1390-L1400
[Version]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/IPager.h#L207-L214
[layout and checksums]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/IPager.h#L246-L334
[verification]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/IPager.h#L514-L538
[Pager fields]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L3900-L3936
[Tree fields]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L4982-L5011
[Tree commit]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L7387-L7403
[pager commit]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L3647-L3729
[memory-only writes]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L2618-L2623
[Open and fallback]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L2190-L2296
[queue recovery]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L2298-L2394
[tree recovery]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L5212-L5262
[data page errors]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L2910-L2962
[exact reads and retained values]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L10201-L10325
[forward and reverse verification]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L8193-L8359
[reopen and space reclamation]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L10673-L10739
[close with queued commits]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L10082-L10140
[buffer inserts]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L9831-L9859
[batched sets and scans]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L10992-L11163
[prefix compression and ordered inserts]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L11515-L11545
[random ranges of different widths]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L11585-L11633
