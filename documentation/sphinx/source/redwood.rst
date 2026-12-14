.. _redwood-storage-engine:

######################
Redwood Storage Engine
######################

The Redwood storage engine (``ssd-redwood-1``) is a copy-on-write B+Tree with prefix compression, designed specifically with FoundationDB's unique design and architecture in mind.

Design Overview
===============

FoundationDB's design and implementation impose a number of unique requirements and non-requirements for the storage engine used in the Storage Server (SS). These were used to guide Redwood's design.

Row Size
--------

By default, FoundationDB allows 10KB keys and 100KB values, meaning that proper large-row handling is a core requirement for certain use cases. Most B-Trees cannot fit items this large in a single page, and implement special large-value handling. For example, SQLite creates a linked list of overflow pages for large values, which results in a large number of sequential page reads, and thus high latency.

Prefix-Compressibility of Client Workloads
------------------------------------------

Clients mapping complex data models onto FoundationDB's sorted key-value store often end up with significant disk space overhead due to repeated key prefixes. This happens for a variety of reasons; for hierarchical data, it is common to use key prefix duplication as a way of encoding hierarchy across many key-value pairs, such that related sub-records appear next to one another on disk. Sequences are often modeled using an integer sequence counter (which may be logical, wall time, or a FoundationDB Versionstamp), for which the most significant bytes are duplicated across virtually every key-value record in the sequence.

Large Range Writes
------------------

Batch-oriented client workloads can also be common, including large sequential data ingests, and clearing large amounts of data with a single clear range operation. But, even if the client workload does not have these characteristics, the internal storage engine's workload does, because of how data movement (fetch) is implemented. FoundationDB multiplexes all of a storage server's shards into a single storage engine, meaning that moving a shard to a storage server results in a large sequential insert to the storage engine, and moving a shard away from a storage server results in a large range clear to the storage engine.

Commits
-------

Because Transaction Logs handle commit durability, the commit latency of the SS's storage engine is not visible to users. In fact, the storage server batches many updates into a single commit.

Simulation and Threads
----------------------

FoundationDB is single-threaded, and the confidence from deterministic simulation is paramount for FoundationDB's development team to quickly iterate on large changes, and fix rare bugs. Building a FoundationDB-native storage engine that is natively single threaded and deterministically simulation testable is a big win for performance and simplicity.

Architecture
============

Redwood is a copy-on-write B+Tree which uses a binary search tree as an in-page search structure for key-value pairs.

.. image:: images/redwood-btree-architecture.png
   :alt: A B-tree whose pages each contain a binary search tree

This overall structure is read-optimized: a reader starts with a B-tree root and traverses a series of in-page binary search trees (providing optimal search for variable-sized records). There is no LSM-style 'just in time' merge step, and a reader never needs to 'traverse over' records to enforce snapshot isolation (i.e. the reader never encounters rows which are logically overwritten as of the read version, or logically take effect later than the read version).

Redwood's in-page binary search tree, called a **delta tree**, implements a prefix-borrowing scheme which optimally deduplicates prefixes: for any two keys in the tree, any shared prefix between those keys has been stored exactly once, and all other copies have been replaced with a space-efficient borrow specifier. Prefix-compressed keys are reconstructed just-in-time on first read, and the resulting reconstructed keys are cached alongside the delta tree in a structure called a **decode cache**.

The B-tree of delta trees is updated using an LSM-like batch update process for commits. Storage servers submit batches of writes to Redwood, consisting of point-sets and range-clears, in version order; Redwood flattens all of these updates and sorts them in key order, yielding a single key-ordered view which must be applied on top of the current state of the B-tree. Redwood then walks both this view and the B-tree in key order in tandem, applying buffered writes to the tree to create new updated copies of B-tree pages. The entire batch of page updates is then committed to a write-ahead log on disk in a crash-consistent manner. The resulting process is like an LSM-tree with only one level, where every batch of "L0" updates is checkpointed by merging all updates directly into the main L1 tree, producing a new L1. Eager merging provides lower read amplification than a traditional full LSM-tree, but at the cost of higher write amplification. In practice, many FoundationDB workloads exhibit enough write locality that the write amplification of eagerly merging is acceptable.

The page updates mentioned above are carried out in a copy-on-write fashion. In Redwood's B-tree, child pointers are stable **logical IDs** which dynamically map to a **physical ID** (equivalent to a disk address). At any given point in time, most pages are **identity-mapped**, meaning each such page's physical ID is implicitly equal to its own logical ID. When a writer reads, modifies and then tries to write an updated B-tree page, the new contents are written to an arbitrary new location on disk, and a **remap entry** is recorded durably to remember that a new version of the logical page now exists at a new physical address. Eventually, once the old contents of the page are no longer needed (all readers using it have finished), the updated page contents are copied back to the page's original identity-mapped location, overwriting the old contents with the newer contents. Doing so allows the remap entry to be deleted, returning the page to its identity-mapped state and finally completing the write. The 'other' page to which the new contents were temporarily staged is recycled to Redwood's free list for future reuse. Unlike many B-Trees, redwood avoids the use of sibling pointers, as this would significantly complicate the remap algorithm, and is not needed for efficient range traversal given redwood's B+ Tree structure and high branching factor.

This copy-on-write protocol, which primarily exists to make the B-tree crash-consistent, is also used to implement snapshot isolation. The **remap table**, which tracks all active logical-to-physical remappings in memory, is itself snapshot-isolated, thus providing snapshot isolation to the B-tree as a whole: readers at a given snapshot version see the page remappings that existed as of that snapshot version, but ignore page remappings which took effect after the reader's snapshot version, thus causing the reader not to see newer B-tree writes which have been staged out-of-place. The remap table is backed by an on-disk data structure called the **remap queue**, which stores the remap entries in chronological order using an on-disk singly linked list of buffers. This queue is read in full on startup to recover the full state of Redwood's remap table in memory, but only the remap entries are read - not the updated pages themselves.

Concurrently with accepting new writes (which push entries onto the remap queue), a garbage collection process called **remap cleanup** asynchronously pops remap entries off the head of the queue, and cleans them up by copying the remapped page's contents back to the original location, then dropping the remap entry (restoring the page's original identity mapping). To reduce write amplification overhead, remap cleanup has several copy-elision heuristics which detect that a page copy-back is redundant and can be skipped. To help make these heuristics effective more often, the remap queue has a configured minimum target size, called the **remap window**. Remap cleanup of a page is predicated on the corresponding read snapshot version no longer being needed.

The copy-on-write system outlined above can alternately be conceived of as an on-disk data structure called a **delayed write-ahead-log** (**DWAL**) which runs in front of a B-tree with stable node pointers:

.. image:: images/redwood-dwal.png
   :alt: A DWAL of updated pages in front of a B-tree, with each log entry pointing at the B-tree page it will eventually replace

When a page is updated, the new contents are appended to the DWAL, by allocating an arbitrary page frame to store the updated page contents, staging the new contents to that location, and then appending a log record which points to the updated page. Once the WAL append is known durable, at any time the page can be lazily copied into the tree and popped from the head of the log, allowing the DWAL's disk space to be reclaimed. In the interim, reads to the page are temporarily redirected directly to the log; just-in-time redirection on read is made acceptably fast using the in-memory page-ordered remap table. Since readers can be redirected to the log's updated copy of the page indefinitely, the final step of copying the log's copy of a page back into the main tree can be delayed indefinitely, providing the "delay" referred to by the name "delayed write-ahead log."

Redwood incorporates several small (but key) optimizations that aim to improve upon known operational issues encountered using SQLite. Like SQLite, for example, Redwood splits large key-value pairs across multiple B-tree pages, but unlike SQLite's linked list of overflow pages which must be read sequentially, Redwood stores all child page pointers in the parent so the corresponding subpages may all be fetched in parallel. A **lazy clear** system absorbs the cost of clearing large tree ranges by only excising the cleared subtree from the main B-tree eagerly (causing the deletion to take effect immediately from a user's point of view), and then lazily enumerating all pages within the subtree for deletion, reclaiming space in the background.

This design maps back to the previously stated design goals as follows:

* A read-optimized search structure: a reader traverses a single B+Tree of binary search trees
* Batch updates: Redwood's write path is an LSM-like key-ordered merge step
* Perfect prefix compression: implemented in the binary search tree (delta trees)
* Better large KV handling: all child IDs are stored in the parent, allowing for parallel fetch
* Better large range deletion: high throughput without impacting concurrent reads and writes
* Faster WAL recovery: only the remap entries in the remap queue need to be read on startup
* An on-disk MVCC system: achieved by delaying remap cleanup for as long as needed

Best Practices and Limitations
==============================

Best Practices
--------------

Redwood's default configuration has good performance, so tuning is not usually necessary, but this section includes the most impactful and likely-to-be-tuned knobs.

Immutable Knobs
~~~~~~~~~~~~~~~

Several knobs are fixed for a given B-Tree, and the knob value is recorded when the Redwood instance is created. Changing these knobs only impacts new Redwood instances in the cluster, so migrating requires use of the :ref:`perpetual storage wiggle <perpetual-storage-wiggle>` to replace all old instances with new ones.

The most important is the Redwood page size (``REDWOOD_DEFAULT_PAGE_SIZE``). It defaults to ``8KB`` to balance increases branching factor and effective throughput of batch operations with write amplification on small page updates without write locality. In general, the configured size should align with the underlying block device.

Mutable Knobs
~~~~~~~~~~~~~

Most knobs can be changed and will apply immediately upon bounce by ``fdbmonitor``.

* **Page cache** (``--cache-memory`` or ``PAGE_CACHE_4K``) - Redwood will internally size its page cache to this value. This should be configured smaller than overall ``memory`` to allow extra memory overhead for storage server structures and write + read processing.
* **Remap queue size** (``REDWOOD_REMAP_CLEANUP_WINDOW_BYTES``). Defaults to ``4GB``. Increasing this knob causes higher disk space overhead and modest increases to memory usage and recovery time, but lower write amplification as Redwood can elide more copies. Decreasing reverses these tradeoffs.
* **File growth rate** (``REDWOOD_PAGEFILE_GROWTH_SIZE_PAGES``). Defaults to ``20000``, or 160MB at a time with 8KB pages. Redwood grows the file in batches when full. For very small Redwood instances this can increase disk space amplification, which can be mitigated by decreasing the knob value. One tradeoff is that ``fallocate()`` blocks the run loop, meaning smaller growth sizes lead to more frequent slow tasks and increased tail read latency.
* **Read pre-fetching** (``REDWOOD_KVSTORE_RANGE_PREFETCH``). Defaults to ``true``. Significantly improves large range reads and sequential scans, but can waste the I/O on certain short or point-like range reads.

Known Limitations
-----------------

Redwood has several primary known limitations in its design that are usually not a concern, but are worth documenting. They are fixable, but have not yet been addressed due to their infrequency and the complexity tradeoffs involved.

Redwood never proactively reclaims disk space. When pages are freed in Redwood, they are returned to an internal free list, so the available space is reclaimed, but the Redwood file on disk is never truncated. FoundationDB is usually the sole application on its host, so this is usually not a problem. But, if running FoundationDB/Redwood on a host that has other competing users of disk space, this may be something to monitor.

Redwood also has several "sparseness" pathologies.
Each commit always adds an entire page to the remap queue, even if there is only one new remap record in the commit. Over a sequence of many tiny/empty commits, Redwood's remap queue can get fragmented. This results in read amplification on Redwood startup, which increases the time it takes Redwood, and thus a storage server, to recover from restart. The storage server already targets batch commits, so this is usually not a problem. But, in a FoundationDB cluster where storage nodes can be completely write-idle for large amounts of time, for example a completely idle FoundationDB cluster, or a FoundationDB cluster serving a read-only workload, storage server restart time may degrade.
Redwood has no page merge, meaning siblings can be arbitrarily sparse, and will continue to exist unmerged as long as they are not empty.

All of these pathologies can be mitigated by periodically recycling redwood instances using the :ref:`perpetual storage wiggle <perpetual-storage-wiggle>`.

References
==========

* `Future of FoundationDB Storage Engines - Steve Atherton, Apple <https://www.youtube.com/watch?v=nlus1Z7TVTI>`_
* `Redwood Storage Engine Update - Steve Atherton, Apple <https://www.youtube.com/watch?v=5iqKu1pVDvE>`_
