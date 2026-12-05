# How C++ Redwood keeps a consistent copy of your data

## The problem

A reader may still be looking at yesterday’s orders when a writer saves today’s changes. Each reader needs a complete, consistent list. If the machine loses power, the list on disk must also make sense. Copying every order for every change would do too much work.

## Three orders, two readers

At version 10, three keys exist. A writer clears the range from `order/101` up to, but excluding, `order/103`. The writer then sets `order/102` to `paid` and commits version 14. These are example version numbers for the lower-level tree.

| Key | Reader holding version 10 | New reader after commit 14 |
| --- | --- | --- |
| `order/101` | `new` | absent |
| `order/102` | `new` | `paid` |
| `order/103` | empty value | empty value |

Suppose a scan reads the first order before the commit and the second one after it. If the scan sees both `101 = new` and `102 = paid`, it has returned a list that never existed.

## The solution

Redwood gives each reader a **snapshot**, a view fixed at one commit. It writes changed pages elsewhere and records where to find them. It makes the new view available once the changes are safe on disk. Old readers can finish using the old pages. [Snapshot lookup] and [commit order] implement this rule.

## A comparison with SQLite

Consider SQLite in write-ahead log (WAL) mode. Both engines let a reader finish an old view while a writer saves a new one. Both can move changed data back later. A long read can delay that work. The two engines track the change to `order/102` in different ways.

| Question | SQLite in WAL mode | C++ Redwood |
| --- | --- | --- |
| Where does the new page go? | SQLite appends it to a separate WAL file. | Redwood can write it to a free page in the same file and record a mapping. |
| How does the reader pick a copy? | It remembers the end of a committed part of the log. It uses the last copy up to that point, or the original page. | It remembers the tree root and version. For a mapped page, it uses the last mapping up to that version. |
| How does the writer mark a commit? | It appends a commit marker to the WAL. | It replaces the primary header after saving the previous header. |

See sections 2 to 2.2 of [SQLite’s account of commits and readers](https://www.sqlite.org/wal.html), [Redwood’s page log], and the [header write sequence].

## Architecture and data flow

The storage interface accepts sets, clears, and reads. It assigns versions and reads the latest commit. The tree below it can also take an explicit version. The **pager** finds, stores, and reuses pages in one file. The arrows show the data each component passes to the next. [Storage interface], [commit batch], [cursor root].

```mermaid
flowchart TD
    Writer -->|sets and clears| Buffer[Mutation buffer]
    Buffer -->|sealed batch| Tree[Tree update]
    Tree -->|pages and root| Pager[Pager and page cache]
    Pager <-->|pages and headers| Disk[(File)]
    Reader -->|key or range| Read[Snapshot cursor]
    Read -->|ID and version| Pager
    Pager -->|page| Read
    Read -->|ordered rows| Reader
```

### What each structure holds

The order numbers are part of the key we chose. Redwood sees only bytes. It has no built-in order or status fields. The following table shows the data model behind the example.

| Structure | Main fields | Example |
| --- | --- | --- |
| [Leaf record] | Key bytes and value bytes | `order/102`, `paid` |
| [Mutation boundary] | Change at the key, optional value, clear flag for the gap after it | Set `102` to `paid`, keep clearing up to `103` |
| [Internal record] | Lower key boundary and child page IDs | Route these orders to leaf 40 |
| [Snapshot] | Version and commit record with the root | Start a read at the root for 10 |
| [Page mapping] | Version, original ID, new ID | At 14, read page 85 for logical page 40 |
| [Pager header] | Version, tree commit record, page sizes, queue states | Find the root and mappings for 14 after restart |

## Follow the orders through Redwood

### 1. Find a page, then find a key

Redwood organizes the file as a **B+ tree**. A search starts at the top page, the root. Each internal page directs the search to a smaller key range. The bottom pages, called leaves, hold the keys and values. A small tree can have just one leaf as its root. [Page types] and [exact lookup] show how the search works.

Inside a page, a second, binary search tree saves space. For example, if the search has already decoded `order/102`, it can reconstruct `order/101` from the first eight bytes (`order/10`) and the suffix `1`. A record borrows bytes from one of two keys that bound its search, which may include a page boundary. Redwood can thus seek to a key without first decoding every earlier order. It can also cache decoded keys. [Prefix selection] and [decode cache] describe the two steps.

### 2. Combine the changes

The writer first records changes in memory. The clear marks the start and end of the range to remove. The later set adds an exception for `102`. Any other key inside the range still gets cleared. The boundary at `103` protects that order. Reads still see version 10. [Buffered changes] and [boundary insertion] preserve this order.

At commit, Redwood walks the affected parts of the tree. It can skip an untouched branch or remove a whole branch covered by a clear. If a leaf runs out of space, Redwood can split it and change the links above it. [Subtree decisions] and [page splitting] cover these cases.

### 3. Keep both views

Suppose the orders share one leaf that still fits in a single page. A **logical page ID** is the name used in the tree. A **physical page ID** tells the pager where to read from the file. Here is one possible update with illustrative IDs.

```text
                         parent links to logical page 40
                                      |
                    +-----------------+-----------------+
                    |                                   |
          reader at version 10                reader at version 14
                    |                                   |
           physical page 40                    physical page 85
           order/101 = new                     order/102 = paid
           order/102 = new                     order/103 = ""
           order/103 = ""
```

The pager records “from version 14, find page 40 at page 85.” The parent can keep the same link. The old scan still finds both `new` values. A new scan sees `102 = paid` and the empty value for `103`. The mapping and the replacement page form Redwood’s **delayed write-ahead log**. [Page update] and [version lookup] show both sides of the mapping.

### 4. Save the new view and recover after a crash

For an existing file, Redwood first saves the changed pages, the mapping, and a backup of the old header. A header describes a commit and points to its tree. Redwood asks the operating system to make these writes durable. It then writes the new primary header and asks again. Only then does it publish version 14. [Disk commit] also describes the first-commit exception.

If a crash interrupts the primary header write and its checksum fails, Redwood tries the backup. If it recovers version 10, both orders still say `new`. If it recovers version 14, `101` is absent and `102` says `paid`. It rebuilds the page mappings from the saved queue. [Recovery rules] and [mapping recovery] explain when this works.

The sequence below shows one possible ordering. Time runs down the page. The second sync must finish before the writer gets success. The old reader can finish later.

```mermaid
sequenceDiagram
    participant R as Reader
    participant W as Writer
    participant T as Tree and pager
    participant F as File
    R->>T: Open cursor at 10
    W->>T: Clear 101 through 102, set 102 to paid
    W->>T: Commit 14
    T->>F: Write page 85, mapping, backup header 10
    F-->>T: First sync completes
    T->>F: Write primary header 14
    F-->>T: Second sync completes
    T-->>W: Commit 14 succeeds
    R->>T: Read 102 with held cursor
    T-->>R: new
    R->>T: Read 102 with latest cursor
    T-->>R: paid
```

#### Which state survives?

This chart follows one batch in an existing file. During a commit, the writer can stage more changes for the next batch. The labels describe steps in this example.

```mermaid
stateDiagram-v2
    state "Version 10 visible" as Published10
    state "Version 14 visible" as Published14
    state "New pages durable" as PagesSafe
    state "Updating primary" as SavingHeader
    state "Open failed" as OpenFailed
    [*] --> Published10
    Published10 --> Staged: clear then set
    Staged --> Writing: commit seals batch
    Writing --> PagesSafe: first sync
    PagesSafe --> SavingHeader: write primary
    SavingHeader --> Published14: second sync and publish
    SavingHeader --> Recovery: crash during header update
    Recovery --> Published10: recover old header
    Recovery --> Published14: recover new primary
    Recovery --> OpenFailed: no usable header
```

Before Redwood starts to replace the primary header, version 10 is the committed view. After a successful commit, version 14 is the durable view. If a crash prevents the writer from getting a reply, the writer must check which version survived. A failed [data page check] is a read error. The backup header cannot repair damaged orders.

### 5. Reuse space

After the old reader finishes and the tree no longer needs version 10, the pager can copy page 85 back to 40 and eventually reuse 85. A later update can make the copy unnecessary. A long-lived reader can therefore delay reuse of disk space. [Cleanup decisions] and [page reuse] explain why.

## Check the result

Try these inputs on version 14. `""` means a value of length zero.

| Input | Expected output |
| --- | --- |
| Read `order/101` | Absent |
| Read the first two bytes of `order/102` | `pa` |
| Read `order/103` | `""` |
| Scan `[order/101, order/104)` with row limit `-3` and byte limit `100` | `103 = ""`, then `102 = paid`. `more = false`. |
| Same scan with row limit `3` and byte limit `12` | `102 = paid`. `more = true`. |

A negative row limit reverses the scan. The last query returns a whole row of 13 bytes, even though the byte limit is 12. Redwood tests the byte count after it adds each row. [Forward scan] and [reverse scan] show the stop conditions.

The [C++ specification](cpp-spec.md) gives the exact range, version, and recovery rules. It also distinguishes the lower-level tree from the storage interface that always reads the latest commit.

[Snapshot lookup]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L4096-L4122
[commit order]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L3647-L3718
[Redwood’s page log]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L1966-L1975
[header write sequence]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L3647-L3715
[Storage interface]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L7914-L7958
[commit batch]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L7294-L7362
[cursor root]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L7790-L7811
[Leaf record]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L4226-L4246
[Mutation boundary]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L5371-L5397
[Internal record]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L4246-L4266
[Snapshot]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L4058-L4085
[Page mapping]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L2071-L2092
[Pager header]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L3900-L3917
[Page types]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L4686-L4714
[exact lookup]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L7629-L7661
[Prefix selection]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/DeltaTree.h#L1698-L1721
[decode cache]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L6078-L6119
[Buffered changes]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L5034-L5061
[boundary insertion]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/ArtMutationBuffer.h#L132-L146
[Subtree decisions]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L6984-L7085
[page splitting]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L5712-L5796
[Page update]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L2767-L2790
[version lookup]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L3158-L3197
[Disk commit]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L3647-L3715
[Recovery rules]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L2219-L2265
[mapping recovery]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L2338-L2394
[data page check]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L2941-L2962
[Cleanup decisions]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L3396-L3429
[page reuse]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L2533-L2555
[Forward scan]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L7998-L8009
[reverse scan]: https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L8053-L8087
