# Native Change Data Capture (CDC)

## Objective

Native Change Data Capture (CDC) provides a FoundationDB-native mechanism for
reading committed mutations for a registered set of key ranges. A client
registers a named stream, creates a consumer for that name, consumes batches of
mutations, and acknowledges processed versions. The implementation persists
enough state to retain unread TLog data and to resume stream service after CDC
proxy failure or transaction-system recovery. An optional ordered stream divides
delivery across fixed key-range partitions while preserving one logical identity,
commit-version-ordered consumer, cursor, and acknowledgement.

## Background

This design describes the native C++ interface, its C and Python bindings, and
its server implementation. The feature is disabled by default behind `ENABLE_NATIVE_CDC`;
the native CDC workloads explicitly enable it, and simulation may randomly
enable it. The client interface is exposed through the native C++ API and C and
Python bindings; it does not expose an external protocol compatibility guarantee.

The implementation uses the following terms:

* A **stream** is a durable named registration for a fixed set of user key ranges.
* A **cursor** identifies one stream and the version through which a consumer
  has read.
* A **CDC tag** is a TLog tag with locality `tagLocalityCDC`. Commit proxies
  append these tags to mutations covered by registered streams.
* A **CDC proxy** reads tagged TLog mutation streams, filters mutations to a
  registered range set, serves consumers, and coordinates acknowledgement-driven
  log popping.

CDC is not implemented as a storage server change feed. It captures mutations
in the transaction logging path, which lets an acknowledged consumer retain
and release its own log history without changing user data storage.

## Requirements

Native CDC is intended to provide:

* Durable, named registrations for non-empty sets of half-open `[begin, end)`
  ranges in normal user key space. A stream captures the union of its ranges
  and excludes the gaps between them.
* A consumer API in which a client only needs a stream name after
  registration, rather than repeating its registered ranges on every read.
* Ordered mutation batches identified by FoundationDB commit versions.
* Optional fixed delivery partitions whose reads can run across CDC proxies,
  with complete commit-version groups and one durable acknowledgement for the
  combined stream.
* Durable acknowledgements that determine how much CDC-tagged TLog history may
  be popped.
* Correct retention when several streams share a CDC tag, including streams
  whose ranges overlap or whose consumers advance at different rates.
* Replacement and recovery of CDC proxies without losing active stream
  ownership or prematurely releasing log data.
* Finite cleanup when streams are removed, so an old stream does not require
  CDC infrastructure forever.
* Bounded CDC proxy memory use. A slow or stopped consumer may retain tagged
  TLog history, but it must not require the serving proxy to buffer all unread
  history in memory.
* Isolation from ordinary user data durability. CDC may increase commit-proxy,
  TLog, and CDC-proxy work for covered ranges, but it must not change the
  normal storage-server durability path for committed user mutations.

The initial performance and capacity targets are:

* Average delivery staleness below 100ms when CDC proxies and TLogs have
  enough configured capacity for the registered streams.
* CDC proxy throughput high enough that CDC consumption is not the limiting
  factor for an otherwise healthy transaction subsystem.
* TLog overhead strictly lower than an alternative design that duplicates every
  covered mutation into storage-server-backed data, such as backup V1.
* Routing overhead proportional to the number of matched CDC tags rather than
  to the number of registered streams in the common single-range case.
* Explicit blast-radius control for abandoned consumers: unread CDC-tagged TLog
  data may grow until acknowledgement or stream removal, so production use must
  pair CDC streams with administrative visibility and policy for deleting or
  expiring streams whose consumers have stopped.

The current implementation does not attempt to provide:

* Exactly-once side effects in the consumer. A consumer must make its output
  and its checkpointed cursor consistent if it needs exactly-once processing.
* A single transactional operation that acknowledges a stream and updates
  arbitrary application state. Such an API would be useful for queue-like
  transactional asynchronous processing pipelines, but the initial interface
  leaves that composition to the consumer.
* Dynamic stream range changes. A name is registered for an immutable range
  set; changing membership requires removing and registering a stream.
* Adaptive splitting or merging of ordered stream partitions. Their boundaries
  are fixed at registration.
* Throughput-aware assignment of streams across CDC proxies.
* Language-specific bindings beyond the C and Python APIs.

## Client interface

The native C++ client-facing declarations are in `fdbclient/NativeCdc.h`;
value types and the thread-safe surface shared with language bindings are in
`fdbclient/NativeCdcClient.h`; durable metadata operations used by server
roles live in `fdbserver/core`, while shared client validation and
acknowledgement helpers remain in `fdbclient`; cursor and wire
request types are in `fdbclient/CDCProxyInterface.h`. The public C binding is
declared in `bindings/c/foundationdb/fdb_c.h` and documented in
`documentation/sphinx/source/api-c.rst`. The Python binding is documented in
`documentation/sphinx/source/api-python.rst`.
`CDCStreamId` is a `uint64_t` typedef. CDC tag IDs are 16-bit, so one
configured tag pool can contain at most 65,536 distinct tags.

```cpp
Future<CDCStreamId> registerNativeCdcStreamClient(Database cx, Key name, std::vector<KeyRange> ranges);
Future<CDCStreamId> registerNativeCdcOrderedStreamClient(
    Database cx, Key name, std::vector<KeyRange> ranges, std::vector<Key> splitPoints);
Future<Void> removeNativeCdcStreamClient(Database cx, Key name);
Future<std::vector<NativeCdcStreamInfo>> listNativeCdcStreamsClient(Database cx);

Future<Reference<NativeCdcConsumer>> createNativeCdcConsumer(Database cx, Key name);
Reference<NativeCdcConsumer> resumeNativeCdcConsumer(Database cx, CDCCursor position);
```

`registerNativeCdcStreamClient()` accepts a non-empty vector of `KeyRange`
values, each interpreted with FoundationDB's usual half-open `[begin, end)`
semantics. Registration sorts the ranges and merges overlaps, duplicates, and
adjacent intervals into a canonical union. All ranges share one stream identity,
CDC tag assignment, proxy owner, cursor, and durable acknowledgement watermark.
Registration and removal are low-rate control-plane operations intended for
stable stream lifecycles, not per-request stream churn. The initial
implementation does not define a supported registrations-per-second target:
each change can scan global CDC metadata and wake a full durable ownership
rescan. Applications should register long-lived streams and reuse them.

`registerNativeCdcOrderedStreamClient()` adds fixed physical partitions to the
same range-union contract. Its C binding is
`fdb_database_register_cdc_ordered_stream()`. Python selects this registration
mode with `Database.register_cdc_stream(..., split_points=[...])`; omitted or
`None` split points use ordinary registration, while an empty list creates an
ordered stream with one physical partition. All modes use the existing
create, resume, consume, acknowledge, and position interfaces afterward.

A stream registration contains:

```cpp
struct NativeCdcStreamInfo {
	Key name;
	CDCStreamId streamId;
	std::vector<KeyRange> ranges;
	Version minVersion;
};
```

The durable identity of a stream is its `CDCStreamId`, not its name. Names are
used to create and manage streams. Creating a consumer resolves the current
stream ID once, so removing a name and later registering the same name does
not silently redirect an existing consumer to a different stream.

`NativeCdcConsumer` is a client-side, reference-counted reader object. It
holds the client's `Database` handle and current delivered position and
exposes consumption and acknowledgement operations:

```cpp
class NativeCdcConsumer : public ReferenceCounted<NativeCdcConsumer> {
public:
	Future<CDCConsumeReply> consume();
	Future<Void> acknowledge();
	const CDCCursor& position() const;
};
```

`CDCCursor` remains a small serializable position token used by CDC proxy
requests and by callers that need to checkpoint or resume a consumer. It does
not contain a `Database` handle or other process-local state:

```cpp
struct CDCCursor {
	CDCStreamId streamId;
	Version lastConsumedVersion;
};
```

`lastConsumedVersion` is initialized to `invalidVersion`. A consume response
returns both mutations and a new `lastConsumedVersion`:

```cpp
struct VersionedMutationsRef {
	Version version;
	VectorRef<MutationRef> mutations;
};

struct CDCConsumeReply {
	VectorRef<VersionedMutationsRef> mutations;
	Version lastConsumedVersion;
};
```

A typical consumer loop is:

```cpp
co_await registerNativeCdcStreamClient(
    db, "orders"_sr, { KeyRangeRef("order/"_sr, "order0"_sr), KeyRangeRef("payment/"_sr, "payment0"_sr) });
Reference<NativeCdcConsumer> consumer = co_await createNativeCdcConsumer(db, "orders"_sr);

while (true) {
	CDCConsumeReply reply = co_await consumer->consume();
	for (auto const& versionedMutations : reply.mutations) {
		// Apply all mutations for versionedMutations.version.
	}

	co_await consumer->acknowledge();
}
```

`consume()` advances `consumer->position()` to the returned delivered
position, but does not change durable retention. The acknowledgement means
that the consumer no longer requires CDC mutations through
`consumer->position().lastConsumedVersion`. Internally, acknowledgement
advances the stream's persisted minimum required version to
`lastConsumedVersion + 1`. That persisted watermark is the
`\xff\x02/cdc/minVersion/<streamId>` storage-backed system key described below.
Therefore the consumer must not call
`acknowledge()` before it has durably processed all mutations represented
through the delivered position, and must not issue another `consume()` if it
still needs to retry processing the previous reply from that same in-memory
consumer. A consumer restarted from its last durably checkpointed position
can use `resumeNativeCdcConsumer()`.
If the assigned CDC proxy is replaced while an in-memory consumer holds an
unacknowledged delivered position, the native client rewinds its next consume
to the last successful durable acknowledgement. The replacement may therefore
redeliver mutations that the application processed but did not acknowledge.
Only one `consume()` or `acknowledge()` operation may be outstanding on a
`NativeCdcConsumer`; concurrent operations are rejected because they would
race updates to its delivered position and acknowledgement proof.
The server accepts an acknowledgement beyond its current transaction read
version only when the owning CDC proxy has read through that position from its
tagged log stream. A resumed consumer may reissue an acknowledgement already
represented by the durable watermark, and a replacement proxy reconciles its
in-memory frontier to that watermark. The client commits the durable
acknowledgement before sending the proxy RPC, so the proxy's subsequent
transactional metadata read observes that commit. A fabricated future position
cannot pre-pop mutations that have not reached a proxy or the database read
version.

### Registration and removal semantics

`registerNativeCdcStreamClient()` accepts a non-empty stream name and between
1 and 1,024 non-empty ranges entirely within normal user keys. The encoded
canonical range set must fit within FoundationDB's value-size limit.
Registration of an existing name with the same canonical union is idempotent,
regardless of input order, duplication, overlap, or adjacent subdivisions.
Registering an existing name with a different union is rejected. Listing a
stream returns its canonical ranges in key order.

Registration establishes an initial minimum version using the registration
transaction's commit version. Mutations committed after the registration has
become visible are routed to the stream's CDC tag. The initial minimum version
also supplies the first retention watermark for its TLog history.
When CDC admission is disabled, this gate applies only to creation of a new
name. Repeating an existing same-name/same-range-set registration remains
idempotent, including repair of a missing durable owner, so an administrator can
still drain state created while the feature was enabled.

`removeNativeCdcStreamClient()` removes the named stream and schedules final
release of tagged log history that was protected by the removed stream.
Removal explicitly relinquishes any unread history for that stream while still
respecting the retention needs of other streams sharing its tags. Stream
removal is terminal for existing consumers. Stale consume or acknowledgement
operations return an error instead of waiting indefinitely for an owner that
will never be assigned again.

### Ordered registration and delivery

An ordered stream has one logical ID and between 1 and 64 private physical
stream IDs. After canonicalizing the registered range union, registration
accepts up to 63 strictly increasing split points inside its outer bounds.
Each physical partition receives the intersection of that union with one
interval between successive split points. Gaps remain excluded. A split may
lie in a gap or at an existing range boundary, but creating an empty physical
partition is rejected. Registration is idempotent only when the name,
canonical ranges, and exact split points match. Registration mode and split
points are immutable.

For example, ranges `[a,f)` and `[m,z)` split at `c` and `t` produce three
partitions: `{[a,c)}`, `{[c,f),[m,t)}`, and `{[t,z)}`. Each physical stream
retains its own ordinary CDC range filtering, tag history, and proxy owner.
The logical stream has no physical owner or tag. Partition IDs are internal
delivery identities: public create/resume and acknowledgement operations use
the logical ID, and removal uses its registered name and logical ID.

The native client reads physical partitions concurrently and merges their
results. A partition's returned cursor certifies that its complete mutation
prefix, including empty version gaps, has been read through that version.
The minimum certified frontier across all partitions bounds the logical
cursor. A quiet partition must establish its frontier before later versions
from other partitions can be emitted; absence of mutations alone is not a
completion signal.

Each returned version group contains all selected mutations at that commit
version across every partition. Within a partition, mutation order is
preserved. Mutations from different partitions at the same version use stable
partition order; the API does not reconstruct the original cross-range
mutation order or individual transaction boundaries. A spanning clear is
clipped independently by the intersected partitions and can appear as several
fragments in one version group. This ordering is sufficient for applying
mutations to their disjoint selected key ranges. A downstream system needing
atomic publication across ranges must still apply or publish the complete
group atomically itself.

The client retains at most one current reply per partition and bounds retained
read-ahead with `NATIVE_CDC_ORDERED_BUFFER_BYTES` (64 MiB by default). Each
physical consume RPC receives a byte quota derived from that shared budget,
so concurrent reads cannot each request the full client budget. A logical
reply is limited by `NATIVE_CDC_ORDERED_REPLY_BYTES` (10 MiB by default) and
never splits a commit-version group. A single physical version group that
cannot fit its RPC quota, or a merged group that cannot fit the logical reply
limit, fails with `server_overloaded`. A physical consume also fails with
`server_overloaded` when unacknowledged proxy buffers leave insufficient room
for its next read, since partitions cannot acknowledge independently to release
that capacity. These failures preserve the group's durable acknowledgement.
The retained-memory accounting estimates
records and payload bytes; transport and allocator overhead and batches still
held by the application are additional memory.

The client sends ordered registration to a CDC proxy through its
`registerOrderedStream` RPC. The client and proxy both require every published
CDC proxy to advertise ordered-stream support. The proxy invokes server-core
metadata helpers to create the logical name, group metadata, all children,
inverse parent mappings, and initial acknowledgement versionstamps in one
transaction. It chooses distinct initial tags within the group and requires
enough tags in the configured pool. An existing shared tag keeps its current
proxy owner, which must still be published; newly owned tags are spread across
the currently published proxies. Distinct tags therefore do not guarantee
distinct owners or balanced measured load.

The client reads shared group metadata and acknowledges logical version `V`
by validating the immutable group and advancing every child's durable minimum
to `V + 1` in one transaction. All children must have the same durable minimum
before that update. Delivery or read-ahead of one child never independently
acknowledges it. Removal goes through a published CDC proxy that supports
ordered streams. Its server-core transaction atomically removes the logical
stream and every child and records final-pop work for the union of their
historical tags. Other streams sharing those tags retain their normal
minimum-watermark protection.

### Consumption and expiration

Consumption is ordered by commit version. A single-key mutation is returned
only if its key is in one of the registered ranges. A clear range is intersected
with every selected interval it overlaps and emits one clear for each non-empty
intersection, in key order within each physical stream. These fragments remain
in the original mutation position relative to other mutations from the same
commit version in that physical stream. For example,
a stream selecting `[a,c)` and `[x,z)` returns `[b,c)` and `[x,y)` for a clear
of `[b,y)`, and never clears the unselected gap `[c,x)`.

A single cursor and acknowledgement cover all selected ranges. The consumer
must process every range through the acknowledged version; a slow range holds
back retention for the whole stream. Consumers that need independent progress
or lifecycle management should use separate streams.

For an active stream, unacknowledged CDC mutations are retained by its durable
minimum version: TLogs must not pop tagged data that the stream may still
consume. A slow consumer therefore retains its unread history rather than
expiring solely because of age. This is a correctness guarantee, but it is also
the main operational risk of the feature: a consumer that stops acknowledging
can cause CDC-tagged TLog disk usage to grow until the stream is acknowledged,
removed, or eventually governed by a higher-level administrative expiration
policy. The design bounds proxy memory for such a stream; it does not bound
TLog retention for an active unacknowledged stream by age.

This makes slow-consumer observability part of the production requirement, not
just an optimization. Operators need visibility into per-stream acknowledgement
lag, oldest required version, CDC tag safe-pop distance, proxy buffer pressure,
filtered bytes, and TLog retention attributable to CDC tags. The immediate
mitigations are to fix the consumer, advance the acknowledgement if the
application can safely discard history, or remove the stream. Until a
higher-level expiration policy exists, an unmanaged abandoned stream can retain
TLog data indefinitely and eventually exhaust the TLog capacity allocated to
its CDC tags.

Each CDC proxy emits a periodic `CDCProxyMetrics` event containing its oldest
required stream and version, acknowledgement lag, minimum safe-pop version and
distance from the log end, retained and cumulative filtered bytes, buffer
permits and waiters, active consume demand, and acknowledgement-pop progress.
The oldest stream ID identifies the first consumer to investigate when the
aggregate lag grows.

Consumption returns `transaction_too_old` when a consumer supplies a cursor
older than the stream's already acknowledged durable watermark. The proxy also
treats discovery that an active stream's required tagged data has nevertheless
already been popped as `transaction_too_old`; that condition indicates a
retention invariant violation rather than a supported expiration policy.

The native client methods retry transient endpoint and routing failures such as
a CDC proxy replacement. Invalid stream operations, already-acknowledged
cursor positions, and retention invariant violations are terminal errors for
that request.

## Design overview

The data path is:

```mermaid
flowchart LR
    client["Client"] <-->|"consume / acknowledge"| proxy["CDC Proxy"]
    proxy <-->|"peek / pop"| tlogs["TLogs"]

    commits["User commits"] --> commitProxy["Commit Proxies"]
    commitProxy -->|"ordinary and CDC tags"| tlogs

    controller["Cluster Controller"] -->|"assigned streams"| proxy
    metadata["Transaction state store<br/>and system key storage"] -->|"durable stream and acknowledgement state"| proxy
    metadata -->|"durable CDC routing metadata"| commitProxy
```

Commit proxies keep a routing table derived from durable CDC metadata. For
each committed user mutation, the commit proxy determines which registered CDC
ranges include that mutation and appends the corresponding CDC tags to the
mutation sent to TLogs. A transaction continues to follow its ordinary
replication tags as well; CDC tags are additional log destinations used by CDC
consumers.

CDC proxies do not participate in committing user transactions. They consume
the extra tagged log streams, buffer readable results, filter shared tagged
data back to each stream's registered range set, and pop data after durable
acknowledgement permits it.

The cluster controller recruits CDC proxies, publishes their interfaces, and
keeps durable stream-to-proxy ownership consistent with current endpoints.

Ordered streams reuse this physical data path for each partition. Their client
merger coordinates version completion and acknowledgement; it does not forward
all partitions through a designated CDC proxy. The following sections describe
the durable state, routing, buffering, lifecycle, and recovery details.

## Durable state

CDC uses two categories of system data. Routing and recovery-critical metadata
is stored in the transaction state store, where commit proxies and recovery
can reconstruct it in transaction order. Acknowledgement and final-pop
watermarks are stored as regular storage-server-backed system keys, because
they are durable progress values rather than commit routing configuration.

### Transaction state metadata

These keys are in the metadata portion of system key space and are represented
in transaction state:

| Key | Value | Purpose |
| --- | --- | --- |
| `\xff/cdc/name/<name>` | `CDCStreamId` | Resolves a user-visible name to its durable stream identity. |
| `\xff/cdc/maxStreamId` | `CDCStreamId` | Allocates monotonic stream identifiers. |
| `\xff/cdc/keys/<streamId>` | `std::vector<KeyRange>` | Stores the canonical immutable registered range set for an active stream. |
| `\xff/cdc/tagHistory/<streamId>/<version>/<tag>` | empty or commit versionstamp | Records initial assignments and exact committed live-retag boundaries. |
| `\xff/cdc/proxies/<streamId>/<proxyId>` | empty | Stores the CDC proxy assigned to an active stream. |
| `\xff/cdc/proxyAssignmentChange` | version/change signal | Wakes ownership monitoring when durable assignments change. |
| `\xff/cdc/retiredTagPop/<tag>` | empty | Retains recovery-visible pending final-pop work after removal. |

Tag history is versioned so the data model can support a stream moving between
tags without forgetting which old log streams may still contain unread
mutations. The initial history entry uses the registration transaction's read version as a
conservative inclusive lower bound. The versionstamped `minVersion` uses the
commit version, and the proxy starts at the maximum of those two values, so the
earlier history boundary cannot expose pre-registration mutations.

A live retag preserves that key layout, but writes a ten-byte commit
versionstamp in the value. Its key uses the transaction read version only to
order successive assignments; readers use the committed version from the value
as the exact cutover. Empty values retain their original interpretation. A
retag transaction reads and revalidates its previous history, so its read version
is later than that history key and the key order remains monotonic.

### Storage-backed system data

These keys are in the storage-server-backed `\xff\x02` system key range rather
than transaction state:

| Key | Value | Purpose |
| --- | --- | --- |
| `\xff\x02/cdc/minVersion/<streamId>` | `Version` | Earliest version that an active stream may still require. |
| `\xff\x02/cdc/retiredTagPopVersion/<tag>` | `Version` | Final pop watermark required after a stream using a tag is removed. |
| `\xff\x02/cdc/tagLoad/<tag>` | assignment generation, sample version, expiry version, sampled write rate | Advisory producer-load estimate used for placement. |
| `\xff\x02/cdc/tagOwner/<tag>` | `CDCStreamId` | Derived representative stream used to look up a current tag's proxy owner. |
| `\xff\x02/cdc/orderedStream/<logicalId>` | schema version, canonical ranges, split points, physical stream IDs | Immutable ordered-stream membership and partition geometry. |
| `\xff\x02/cdc/orderedParent/<childId>` | schema version, logical stream ID | Identifies a private physical partition's logical parent. |

An ordered name points to its separate logical ID in `cdc/name`. That ID has
no `cdc/keys`, tag history, proxy assignment, or independent `minVersion` row.
Its children have ordinary physical rows and no registered names. The group
and inverse-parent codecs reject unknown schema versions, malformed or trailing
bytes, invalid partition geometry, and duplicate child identities. Group
metadata must fit in one value. Reading a group also checks each child's exact
ranges, inverse parent, and common durable minimum; inconsistent state is an
error rather than a partially available stream.

The initial `minVersion` is written with a versionstamp at stream
registration. When a consumer acknowledges processing through version `V`, the
stored value advances monotonically to `V + 1`. A CDC proxy may pop tagged
mutations before this watermark only when doing so is safe for every live
stream sharing that tag.

The retired-tag marker and watermark are deliberately split between transaction
state and regular system storage. The marker tells recovery that a CDC proxy
must still be recruited to finish durable cleanup; the watermark bounds the
actual final pop to perform.

## Stream creation and assignment

The client routes registration to a CDC proxy, which runs a durable metadata
transaction through the server-core helpers. Ordinary registration proceeds as
follows:

1. It validates the stream name, range count, normal key ranges, and encoded
   metadata size, and canonicalizes the range union.
2. It checks whether the name is already registered and applies the idempotent
   same-name/same-range-set rule, even when admission is disabled.
3. For a new name, it validates the feature knob.
4. It allocates a new monotonically increasing `CDCStreamId`.
5. It selects a CDC tag from `NATIVE_CDC_TAG_COUNT` tags (256 by default).
   With fresh, complete write-load samples for the current assignment generation,
   it chooses the least-loaded tag, breaking ties by stream count then tag ID.
   Otherwise it uses the least populated tag, breaking ties by tag ID. An unused
   tag has zero current load; a missing sample for an occupied tag is unknown,
   not zero.
6. It records the stream name, canonical ranges, initial tag history entry, and
   versionstamped initial minimum version.
7. It records an available CDC proxy owner and signals assignment monitoring.

The tag allocator bounds the number of distinct CDC log streams while allowing
many user streams. Several streams may therefore share one tag intentionally.
This makes filtering and acknowledgement coordination required correctness
properties rather than exceptional cases.

The current proxy assignment at registration uses an available CDC proxy; it
does not yet balance by stream traffic, memory use, or consumer lag.

Registration reuses a tag's owner through a persisted representative stream.
The lookup validates, in the registration transaction, that the representative
is active and still uses that current tag, then reads its authoritative
per-stream proxy assignment. Proxy replacement therefore does not require a
second ownership update. A missing or stale entry is reconstructed from active
stream metadata; registration on an unused tag establishes its first
representative. Removing the representative clears the entry without disturbing
other streams or their retained history.

This index avoids repeated global ownership discovery for stable shared tags.
It is derived storage-backed system data, not routing or retention authority,
and can be discarded and rebuilt. Existing streams need no eager migration;
validation also rejects stale representatives left by older metadata writers.
The allocator's stream-count scan remains necessary, and ownership discovery
still scans global metadata when the representative is absent or invalid.

### Balancing ownership between live CDC proxies

Live CDC proxies can own unequal numbers of active streams. The balancer reduces
this stream-count skew while preserving ownership of each shared current-tag
group. It does not balance producer bytes, filtering cost, or consumer lag, and
cannot divide one hot stream among proxies. Groups with mixed owners are left
unchanged; repairing their ownership is outside this policy. Throughput-aware
proxy placement needs measured load and a separate policy; the opt-in
tag-retagging controller can inform a later version.

`CDC_PROXY_REBALANCE_ENABLED` is disabled by default. When enabled, the cluster
controller makes at most one live ownership move per
`CDC_PROXY_REBALANCE_INTERVAL` (60 seconds by default) while fully recovered.
It groups active streams by their current CDC tag and moves a complete group
only when that strictly reduces the stream-count difference between two
published proxies. The controller
skips a pass when the metadata exceeds 512 active streams or assignments, or
2,048 tag-history rows, or one MiB in any of those three ranges. Each pass has
a five-second transaction timeout and at most three attempts. It skips
individual groups larger than 64 streams or
with an in-progress versionstamped tag transition. These are conservative
balancer limits, not CDC registration or cluster capacity limits.

The move validates durable streams, tags, and owners in one transaction, changes
every member's assignment, and signals the existing ownership monitor. Its
publication wakes the old proxy to drop buffered state and the new proxy to
reload from durable acknowledgement watermarks. Clients may replay delivered
but unacknowledged mutations, as with proxy replacement. Tag routing, stream
identities, acknowledgement, and safe-pop metadata do not change. Disabling the
balancer or CDC admission stops future moves without requiring a stream drain.

### Throughput-aware placement and live retagging

`NATIVE_CDC_TAG_BALANCING_ENABLED` defaults to `true` and enables producer-load
sampling for initial placement when native CDC admission is enabled. Moving an
existing stream additionally requires `NATIVE_CDC_LIVE_RETAGGING_ENABLED`, which
defaults to `false`. Pending-history finalization and retired-tag cleanup remain
active when admission, sampling, or live retagging is disabled.
The controller measures producer writes with the existing storage-server range metrics,
not consumer read traffic. The controller divides registered ranges into
disjoint segments and counts each tag once per segment. Candidate moves use
the marginal load removed from the source tag and added to the destination;
overlapping streams cannot create a fictitious improvement by counting the
same shared-tag writes twice. These metrics are sampled write-cost estimates,
not exact tagged TLog bytes, and range-clear attribution follows the existing
storage-metrics contract.

Before constructing the overlap model, the controller bounds projected entries
by `2 * streamCount * totalRangeCount`. This bounds coverage memberships and
tag-prefix entries, including the prefix sentinel, without expanding the ranges.
`NATIVE_CDC_TAG_MODEL_MAX_ENTRIES` defaults to 2,000,000; an over-budget pass skips
sampling and moves while pending-history cleanup continues. This conservative
bound can reject configurations whose actual overlap would fit. It limits model
entries, not exact resident bytes: coverage copies and tree-node overhead add
memory costs.

Sampling requests are additionally bounded by stream count, shard count, request
concurrency, and a deadline. A failed, incomplete, or expired sample is not usable
for placement.
Publishing samples and applying a move both revalidate the durable assignment
generation and the data-distributor lock. Registration, removal, ownership
repair, and retagging invalidate the previous generation's comparisons.

The default sampling interval is 30 seconds, sample lifetime 90 seconds, and
per-stream move cooldown 300 seconds. A move must improve the predicted maximum
load of the source/destination pair by at least 20 percent and 10,000 bytes per
second. At most one move commits per pass. Moving a lone hot stream to an empty
tag does not improve that maximum and is not a balancing action. The controller
only uses destinations owned by the same proxy or unused tags; proxy load
balancing remains separate.

A move commits the target history row at version `C`. The old tag serves
versions below `C`, and the target serves versions starting at `C`. Consumers
refresh history even when the owner has not changed. Delivery is bounded by the
metadata snapshot's read version, so an old-tag read cannot skip across a
cutover that committed after that snapshot. Existing unacknowledged delivery
positions remain valid on the same owner.

Each stream has at most one pending move. The controller preserves both history
rows until the durable minimum required version reaches `C`. It then atomically
replaces them with one canonical empty-valued target row at `C` and records
retired-pop work for the old tag. The existing shared-tag, recovery, and final-pop
checks govern physical cleanup. This keeps history bounded even when a consumer
stops acknowledging. A separate cleanup worker pages through durable streams;
`NATIVE_CDC_RETAG_CLEANUP_INTERVAL` defaults to 30 seconds. Assignment changes
trigger another traversal without restarting one in progress. Pending histories
are revisited even when an acknowledgement notification is lost.

Disabling balancing stops sampling and new moves, but not finalization of
pending histories or retired cleanup. Disabling CDC admission also stops new
moves. Existing streams remain consumable and removable in either case.

### Metadata lifecycle example

Assume a client registers stream name `orders` for range
`["order/", "order0")`, the registration reads at version `995`, commits at
version `1000`, allocates stream ID `7`, selects CDC tag `tagLocalityCDC:3`, and
assigns proxy `P1`.
Registration writes:

* Transaction state `\xff/cdc/name/orders -> 7`.
* Transaction state `\xff/cdc/keys/7 -> { ["order/", "order0") }`.
* Transaction state `\xff/cdc/tagHistory/7/995/tagLocalityCDC:3 -> empty`.
* Transaction state `\xff/cdc/proxies/7/P1 -> empty` and the assignment-change
  signal.
* Storage-backed system key `\xff\x02/cdc/minVersion/7 -> 1000`.

If the consumer later acknowledges mutations through version `1200`,
`\xff\x02/cdc/minVersion/7` advances to `1201`. If the stream is then removed
at version `1500`, removal deletes the active name, ranges, proxy, tag-history,
and `minVersion` rows, and writes retired final-pop work for
`tagLocalityCDC:3`: a transaction-state `\xff/cdc/retiredTagPop/<tag>` marker
and a storage-backed `\xff\x02/cdc/retiredTagPopVersion/<tag>` watermark for
the removal version. CDC proxies finish that retired work only after it is safe
with respect to any other live stream that also used the tag, then clear both
retired rows.

## Commit routing

Each commit proxy has a `CDCRoutingTable`, reconstructed from active stream
ranges and tag history in transaction state. Changes to CDC stream metadata
are applied in commit order along with other transaction state mutations, so
the routing decision for later mutations observes committed registration and
removal changes.

For a single-key mutation, the routing table returns CDC tags for all active
stream ranges containing that key. For a clear-range mutation, it returns tags
for all active stream ranges intersecting the cleared interval. These CDC tags
are appended in both the tag-determination and log-writing portions of commit
proxy processing.

The cost of a broad clear range is proportional to the number of CDC stream
ranges and tags it intersects, not to the number of keys in the cleared range.
The logged CDC payload remains a clear-range mutation on each relevant tag, and
the CDC proxy later clips that clear to the consumer's registered ranges. A
clear that spans many CDC ranges can therefore add many CDC tag destinations
and later produce many per-stream clipped clears. Commit-proxy and CDC-proxy
metrics should make this visible by reporting CDC routing matches, CDC tag
fanout, filtered bytes, and consumer lag.

A shared CDC tag is a multiplexed log stream. A mutation routed because of
stream A may be read by the proxy serving stream B if both share the tag.
Consequently, the CDC proxy filters every read mutation against B's registered
range set before returning it to B's consumer. Filtering splits clear ranges
at unselected gaps. A clear intersecting multiple ranges of one stream receives
that stream's CDC tag only once.

Shared-tag false positives are expected, especially when
`NATIVE_CDC_TAG_COUNT` is small or active streams are unevenly distributed. The
performance impact shows up as extra TLog bytes read by CDC proxies, extra
filtering work, and buffer pressure before discarded mutations are released.
This is part of the capacity model rather than a correctness exception.

Routing at commit time has two important implications:

* CDC observes mutations once their commits enter the transaction logging
  path, without scanning storage server data.
* Registering CDC does not change normal durability for the user mutation; it
  adds tagged log data whose retention is controlled separately by consumers.

For remote-region replication, a log router uses `tagLocalityRemoteLog` only to
index its local forwarding queue. The forwarded payload remains the complete
serialized source message, so the remote TLog reparses and indexes the original
CDC tag. CDC acknowledgement pops therefore apply to the remote TLog copy as
well as the primary and satellite copies.

Satellite epochs precompute a finite table of replication-policy teams. A CDC
tag ID within the epoch's configured pool uses its corresponding table entry;
a larger valid durable tag ID is folded into the available CDC entries. This
keeps routing safe if process-local tag-count knobs differ or a later process
encounters a tag allocated under a larger pool, while preserving the direct
mapping for the normally configured IDs.

## CDC proxy read path

A CDC proxy owns a set of active stream IDs. For each owned stream it loads:

* The canonical registered key ranges.
* The durable minimum required version.
* Its current CDC tag and versioned tag history.

The proxy reads data from TLogs through `LogSystemConsumer::peekSingle()`.
When a stream has historical assignments, the proxy uses the history to select
the tag appropriate for the version interval it is reading. It filters
mutations to the registered range set and stores versioned mutation batches in a
per-stream in-memory buffer.

All raw peek windows and stream buffers owned by one CDC proxy share a
`CDC_PROXY_BUFFER_BYTES` budget (1 GB by default). A replicated log read may
retain one separately capped reply arena from every candidate TLog it consults.
CDC history cursors therefore disable cross-generation constructor prefetch,
report the maximum number of reply arenas one active generation can retain,
and cap each reply at the smaller of `MAXIMUM_PEEK_BYTES` and
`CDC_PROXY_BUFFER_BYTES / (retainedReplyCount + 1)`. The proxy reserves the aggregate raw reply
budget plus one reply-sized materialization window before issuing a peek.
It marks these delivery cursors with the same per-reply limit; recovery
cursors remain uncapped so that transaction-system replay is not constrained
by a delivery memory knob. If materialization needs a larger window, the reader
releases its cursor and reservation before retrying with the full required
reservation. Competing readers cannot hold partial reservations while waiting
for each other to release capacity. The pass retains the aggregate raw reservation
while filtering and copying, then releases it and transfers
only accepted filtered bytes to the stream buffers. Acknowledgement or stream
removal releases those retained permits. The usable retained-batch capacity is
the configured CDC budget minus this topology-dependent raw reservation; a
configuration too small to hold both fails the affected consume with
`server_overloaded`. This applies
backpressure before ordinary peek batches arrive, rather than allowing each
stream, replica reply, received batch, or filtered expansion to independently
overshoot the proxy limit. A slow consumer does not require the proxy to buffer
its entire retained history in memory: durable acknowledgement state and tagged
TLog retention are the source of resumability, while the proxy buffer is a
delivery optimization.

One tagged TLog message can match many overlapping streams. The proxy estimates
that expansion, including clear fragments across disjoint ranges, per stream
and commit version, materializes only a subset that fits the current bounded
pass, and reopens the tag cursor for the remaining streams. It never requests
raw-plus-retained permits beyond
`CDC_PROXY_BUFFER_BYTES`. If the filtered mutations for one stream at one
commit version exceed the capacity remaining after the raw peek reservation,
that consume fails with `server_overloaded`; operators must configure the
budget to hold both the largest raw peek and the largest supported filtered
transaction for one stream.

The TLog applies the requested reply limit at complete commit-version boundaries.
When several individually valid versions would exceed one raw reply, it
returns the prefix and leaves the next version for a later peek. It reports an
oversized CDC peek only when one complete version cannot fit by itself; a
multi-version batch must not permanently overload a stream merely because the
ordinary TLog batching target is larger than the CDC reply budget.

A consume operation supplies a cursor. The proxy returns buffered or newly
peeked data after the cursor position and a position through which the
consumer may acknowledge after processing. If a stream is removed while a
consume is blocked, reconciliation wakes the request and it fails rather than
waiting on a data-change trigger for an inactive stream.
Each reply is also bounded by `CDC_PROXY_CONSUME_REPLY_BYTES` (10 MB by
default) and contains only complete commit-version groups. If more buffered
data is available, the reply stops before the next version and advances
`lastConsumedVersion` only through the delivered prefix, including any empty
version gap before that next mutation. If one complete filtered version cannot
fit in the reply budget, the consume fails with `server_overloaded`. The bound
applies to the combined mutations across every selected range; a version is
never split by range to fit a reply.
The owning proxy accepts a cursor only when the position has already been
delivered by that owner or is covered by the stream's durable acknowledgement
watermark. A fabricated or otherwise unproven cursor is rejected instead of
making the proxy buffer every intervening mutation while trying to reach it;
positions beyond the metadata transaction's read version are explicitly
classified as invalid. A proven delivered cursor remains valid if that read
version briefly lags the tagged-log frontier. After an owner restart, a new
consumer must resume from its last acknowledged checkpoint. An existing native
consumer detects the replacement and automatically rewinds an unacknowledged
later position to that durable checkpoint. Only one consume RPC may be active
for a stream because all consumers would share the same durable acknowledgement
frontier; overlapping logical consumers are rejected. Native consumers attach a
stable identity to consume RPCs. A transport retry with that identity cancels
the preceding server request before starting another, so a lost connection
does not turn one consumer into two. The identity is an optional trailing RPC
field; requests from older clients retain the strict overlap rejection.

The proxy reports `cdc_consumer_busy` when a different consumer holds a request
lease. This is not a session lock. Two handles can deliver the same mutations
in successive requests, and both can advance the same durable watermark.
Callers must ensure the previous reader has stopped and cancel pending futures
before handing over a stream. Closing a handle alone leaves those futures alive.
After a known handoff the replacement can retry `cdc_consumer_busy` with bounded
backoff and an application deadline. Do not retry `client_invalid_operation`
as a lease conflict. Older proxies can return that generic code for overlap.

When no later version is available, `consume()` is intentionally a client-side
long poll. Each server request has a bounded
`CDC_PROXY_CONSUME_POLL_TIMEOUT` lease; an idle lease returns an unchanged empty
position and the native client transparently renews it. Ownership changes and
stream removal still wake the current request immediately. Canceling the public
future therefore leaves at most one server request, whose read demand is
released when its bounded lease expires. Database-info changes unrelated to the
stream do not abandon or duplicate that request.

## Acknowledgement and tag popping

Acknowledgement is per stream, while TLog popping is per CDC tag. This
distinction is the core retention rule.

For every active stream `S`, `minVersion(S)` is the first version its consumer
may still need. For a tag `T`, the safe pop watermark is:

```text
safePop(T) = min(minVersion(S)) for every live stream S whose history uses T
```

Popping tag `T` through `safePop(T)` discards versions older than the minimum
required by any live stream using that tag. A fast consumer therefore cannot
pop mutations still needed by a slower stream sharing its tag.

The proxy recomputes these minima from durable active stream metadata and
acknowledgement rows. It does not rely solely on its in-memory owned-stream
set, because shared tags and replacement proxies must preserve the same global
retention decision.

Acknowledgement notifications are level-triggered and coalesced for at least
`CDC_PROXY_POP_MIN_INTERVAL` (100 ms by default). A notification received
during a durable-state scan schedules one later pass but does not cancel the
safe scan already in flight. Only replacement of the log-system generation
cancels an outstanding pop attempt. This both guarantees progress under
continuous acknowledgement traffic and bounds the frequency of the global
metadata scan.

### Removing a stream

Removing a stream eliminates its active name, ranges, tag history, minimum
version, and ownership rows. Removal must not unconditionally pop each tag in
the removed history: a different live stream may share a tag and still need
older data.

Before deleting active state, removal writes pending final-pop state for each
historical tag:

* A transaction-state retired-tag marker, which survives recovery and makes
  outstanding cleanup discoverable.
* A versionstamped storage-backed retired-tag watermark, which identifies the
  upper bound of tagged history protected by the removed stream.

The CDC proxy processes retired work together with active acknowledgement
watermarks. If a retired tag is also used by a live stream, its attempted pop
is capped at that live stream's `safePop` value. Only when it is possible to
pop through the complete retired watermark is the retired operation eligible
for completion.

### Completing retired work

Retired final-pop state is durable work, not permanent stream state. After
issuing a complete retired pop, a CDC proxy waits for every targeted current
TLog to report that the tag has been popped through the required watermark.
It then transactionally clears both the retired marker and its stored
watermark.

The cleanup transaction rereads the watermark before clearing it. If a newer
stream removal has advanced the retired watermark for the same tag while the
earlier pop was in progress, the newer work is retained rather than erased by
the older completion.

This establishes the lifecycle invariant:

```text
no live streams and no pending retired final pops
    implies no durable CDC proxy requirement
```

Without this completion protocol, removing any stream would leave a retired
marker forever, causing later recoveries to recruit CDC proxies indefinitely
and repeatedly replay already-completed final pops.

## Failure handling and recovery

### CDC proxy failure

CDC proxies are consumers of durable state and tagged logs, not authorities
for committed application data. If a CDC proxy fails, the cluster controller
can recruit a replacement, publish the replacement interface, and durably
reassign affected streams. The replacement reloads stream state and resumes
reading at durable acknowledgement watermarks.

The cluster controller monitors durable proxy assignment rows and repairs
stale owner identifiers when endpoints are replaced or the controller itself
is reconstructed. Clients obtain the currently published owner for their
stream ID and retry transient proxy/routing failures.
If a live stream temporarily has no published owner during repair, its client
operation waits for a new assignment. Removal is terminal and wakes that wait;
callers may cancel or externally bound the operation when they need a local
deadline.

For an ordered consumer, cancellation or replacement of any partition owner
invalidates unacknowledged client read-ahead. The client cancels the pending
partition operations, rereads the group's common durable minimum, and rewinds
all partitions to that acknowledged frontier before resuming the merge. This
can redeliver complete versions already processed but not acknowledged. Mixing
one replacement partition's replay with other partitions' later buffered
prefixes would break the common-cursor contract. The application must retain
the existing discipline of durably processing a returned batch before
acknowledging it.

Canceling an acknowledgement has the same reconciliation rule: if its atomic
metadata update committed, the next operation observes that common progress;
otherwise it can replay the unacknowledged suffix. A later consume also checks
the logical registration before returning a previously buffered suffix, so a
completed removal cannot be hidden by local read-ahead.

### Transaction-system recovery

During full recovery, active stream ranges, tag history, and pending retired
markers are present in transaction state. Active history tags are added to the
set of log tags that recovery must preserve; otherwise TLog generations could
discard CDC data that an active consumer has not yet acknowledged.

That retention can intentionally keep recovery at `ALL_LOGS_RECRUITED`. New
TLogs consider a recovered tag complete only after its pop advances beyond the
recovery boundary, while an active stream must not pop beyond its durable
acknowledgement. If an active consumer still needs history below that boundary,
the old TLog generation and the less-than-`FULLY_RECOVERED` state remain until
the consumer acknowledges past it or the stream is removed. The cluster can
accept commits in this state, but recovery-state health remains self-healing,
snapshot requests that require full recovery are rejected, and log-router
monitoring that waits for full recovery does not start.

CDC proxy recruitment is required during recovery when either:

* Native CDC is enabled and streams may be served, or
* Durable CDC state remains, including retired final-pop work that must be
  completed even after admission of new CDC activity is disabled.

When the knob is disabled and recovery finds neither active streams nor
retired work, no CDC proxies are published. This makes stream removal and
retired-pop completion observable as a finite drain rather than a permanent
cluster role.

## Rollout and migration considerations

Native CDC is unreleased. The multi-range metadata and client interfaces replace
the earlier single-range representation without a compatibility decoder or API
overload. Test deployments using the earlier representation must remove their
streams and finish retired cleanup before upgrading. Upgrade every CDC-capable
server binary and client before registering streams in the new format; mixed
old and new CDC implementations are unsupported, and existing cursors do not
bridge that change.

Ordered registration is additive for current multi-range CDC clients. Its
optional external-client symbol returns `unsupported_operation` when an older
loaded client lacks ordered registration. Existing ordinary registrations keep
their format. A logical ordered ID deliberately has no physical range or owner
row: an older client cannot interpret it as one child and silently consume a
partial feed. Such clients remain incompatible with ordered names and may fail
or wait for an owner they cannot resolve; use ordered-capable clients for the
whole lifecycle.

Before creating ordered streams, upgrade CDC clients and serving proxies to
support ordered registration, removal, and partition consume byte quotas.
The CDC proxy interface advertises `supportsOrderedStreams`; new interfaces
set it during endpoint initialization, while older decoded interfaces default
to false. Both the client and server reject ordered registration while any
published proxy lacks that capability. The new `registerOrderedStream`
endpoint uses index 9 without changing the protocol gate for ordinary paths.
A proxy that ignores a partition quota cannot establish the client read-ahead
bound.

This admission check does not replace the retagging rollout requirement:
CDC-serving and log-recovery binaries must still understand commit-stamped
histories before live retagging is enabled. Keep ordered-capable clients and proxies
available to drain and remove ordered streams before a rollback. Removing an
ordered name starts ordinary retired-tag cleanup for every child; the logical
metadata disappearing alone does not establish physical log reclamation.

### Feature gating

`ENABLE_NATIVE_CDC` defaults to false. In simulation it may be randomly enabled
under buggification; workloads that depend on CDC set it explicitly.

The feature knob gates new stream registration. Listing, consumer creation and
resume, consumption, acknowledgement, and removal remain available for
streams persisted while native CDC was enabled. Internal cleanup and recovery
paths likewise continue handling durable CDC state. This is necessary because
disabling new use of a feature cannot safely abandon log-retention obligations
for already registered or recently removed streams. An idempotent registration
of an existing name is also allowed while disabled; only allocation of a new
stream is rejected. Admission follows the cluster-controller-published feature
state rather than a serving proxy's process-local knob, so a proxy retained to
drain durable state cannot admit a new stream because its local configuration
differs.

`NATIVE_CDC_TAG_COUNT` controls the bounded tag pool used for new stream
allocation and defaults to 256. It must be between 1 and 65,536 inclusive.
The upper bound comes from the 16-bit CDC tag ID representation; it is an
encoding limit, not an operational target. The default leaves a modest pool
for spreading tags across anticipated CDC proxies and tolerating uneven
per-tag write traffic without creating tens of thousands of TLog streams.
Deployments should size the pool using the expected CDC proxy count, traffic
skew, and acceptable shared-tag filtering overhead. Invalid values reject new
registration and are not used to size recovery routing tables; tags already
present in durable metadata remain recoverable. Simulation may reduce the
count so shared-tag behavior is exercised frequently. The cluster controller
publishes the effective count in `ClientDBInfo`, and CDC proxies allocate from
that published value rather than their process-local copy of the knob.

Native CDC must be enabled only after every process in the cluster supports the
`withNativeCdc` protocol version. Once streams or retired-pop records exist, a
rollback must keep CDC-capable binaries available until those records have been
consumed or removed and retired cleanup has completed. Disabling the knob stops
new allocation but is not a rollback mechanism for already durable CDC state.

Live tag balancing has an additional compatibility gate: every process that
may serve CDC, including readers and recovery binaries, must support
commit-stamped history values before `NATIVE_CDC_LIVE_RETAGGING_ENABLED` is
enabled. The original `withNativeCdc` capability alone does not establish this,
and this capability is not negotiated automatically. Live retagging defaults
to disabled; leave it disabled throughout a mixed-version rollout. Initial
placement can continue sampling with `NATIVE_CDC_TAG_BALANCING_ENABLED` enabled.

A release that includes retag-aware readers, routing, recovery, retention, and
cleanup can safely retain pending transitions when rolling back from a later
balancing implementation. Such a rollback disables new moves while existing
consumers advance and cleanup drains their history. To return to pre-retag CDC
binaries, first disable new moves, acknowledge or remove streams with pending
transitions, and wait until all retained history rows have canonical empty
values. Keep retag-capable replacement binaries available until that state is
verified; disabling the knob alone does not make an older replacement safe.
Downgrading to a binary without CDC still requires the complete stream and
retired-work drain above.

## Correctness properties

The implementation is structured around the following properties:

* **Registration identity:** a consumer's cursor binds to a stream ID, so
  reuse of a removed stream name cannot cause an existing consumer to read a
  new stream.
* **Range correctness:** CDC proxies return only mutations within a stream's
  registered range union, even when its tag is shared with other streams.
* **Acknowledgement monotonicity:** durable minimum required versions advance
  only forward.
* **Shared-tag retention:** tagged data is popped no farther than the minimum
  durable watermark of all active streams that may require it.
* **Removal safety:** deleting one stream cannot pop unread data required by
  another stream using the same tag.
* **Finite retired cleanup:** removal retains enough state to finish final
  pops through failure and recovery, then removes that state after completion.
* **No age-based expiration:** an active stream's unread tagged mutations
  remain protected until acknowledgement or explicit stream removal.
  `transaction_too_old` for required active history indicates either a stale
  already-acknowledged cursor or a violated retention invariant.
* **Failure visibility:** a removed stream fails consume and acknowledgement
  requests rather than leaving them blocked indefinitely.
* **Recovery retention:** active CDC tag history is included in recovery's
  required log data, and pending cleanup retains CDC proxy availability until
  it has been completed.

`NativeCdcRetagCompatibility` commits synthetic retags around intervening user
writes, verifies replay after proxy replacement and transaction-system recovery,
and checks shared-tag retention and returning to an old tag. It covers the
reader/cleanup contract without a load-driven move policy.
`NativeCdcRetaggingMemoryBound` verifies a pending retag with a 4.5 KiB proxy
budget and competing reader reservations, then acknowledges and checks history
finalization and retired cleanup. Neither fixture qualifies simultaneous
mixed-version processes or throughput under balancing.

### Retagging resource regression

`NativeCdcRetaggingMemoryBound` exercises a pending committed retag with a
4.5 KiB proxy budget and 1,152-byte raw peeks. A simulation barrier holds the old-tag
reader and another stream's destination-tag reader after both have reserved
their peek windows and selected batches requiring additional materialization
capacity. Both must deliver complete versions before either acknowledges,
without consume-lease expiry or proxy replacement releasing their reservations.
The test checks buffered bytes, active permits, and the peak permit count.

During a bounded acknowledgement pause, the test rereads actual TLog payloads
on both tags, records their logical retained bytes and age, and verifies that
they remain readable. It then acknowledges through the measured history and
waits for TLog pop completion, history finalization, and retired metadata
cleanup, with production live retagging disabled throughout. This checks logical
retention, not physical disk reclamation or an unconditional retention bound for
an indefinitely paused consumer.

This deterministic regression complements the producer-load retagging fixture.
It does not qualify oscillating traffic during forced hot-shard relocation,
production tail latency, or throughput with balancing enabled versus disabled.

## Current limitations and future work

The controller makes tag decisions from bounded sampled producer load.
It does not establish an unrestricted stream-count or throughput envelope.

* Producer-write metrics are estimates with the storage-metrics sampling window
  and mutation-attribution semantics. They do not measure exact TLog traffic or
  consumer filtering CPU. Missing or stale comparisons fall back to stream counts.
* Registration selects an available CDC proxy without balancing aggregate
  proxy throughput, buffer memory, lag, or number of active readers.
* Assignment mutations use one coalescing change key that wakes a full durable
  ownership rescan. This is appropriate for low-rate control-plane changes but
  should be sharded if registration and removal throughput becomes material.
* Registration metadata discovery, acknowledgement safe-pop calculation,
  ownership publication, and failed-proxy reassignment each scan global CDC
  metadata in one transaction. The scans page their reads but do not split the
  transaction, so stream-count growth is bounded by FoundationDB transaction
  size and lifetime limits until these paths are sharded or incrementally
  maintained.
* The controller limits sampling to `NATIVE_CDC_TAG_MAX_STREAMS` (1,000 by
  default) and the projected overlap-model entry budget above. These are
  balancing-work limits, not a supported cluster stream-count guarantee or an
  admission quota. Larger configurations need separate scaling
  qualification. Pending-history cleanup is independent of sampling eligibility.
* One pending move per stream and conservative cooldown/hysteresis intentionally
  favor stability over rapid reaction. Cross-proxy placement and migration remain
  future work.
* Ordered streams fix their partition boundaries at registration. A hot key or
  badly skewed partition remains limited by one physical reader; adaptive splits
  and merges are future work. Existing tag balancing moves whole physical
  streams and does not subdivide a hot partition.
* Ordered delivery still merges and returns every mutation through one client
  consumer. Client CPU, transport, sink capacity, TLog placement, shared-tag
  reads, and broad-clear fanout can become the next bottleneck. A single slow
  partition holds back the logical completion frontier and acknowledgement.
* The ordered-stream implementation does not establish 500,000 mutations/second
  capacity. Qualification requires sustained end-to-end measurements at the
  intended mutation sizes, partition skew, clear-range frequency, proxy and
  TLog topology, and acknowledgement cadence, including catch-up after failure.
* The CDC client surface does not yet provide language-specific bindings beyond
  the C and Python APIs or a higher-level consumer checkpoint abstraction. Administrative
  status and identity-guarded removal are available through `fdbcli`.

These improvements must preserve the acknowledgement and retired-pop
invariants above. In particular, moving a stream between tags cannot forget an
old tag until all data protected by that assignment has either been
acknowledged and popped or retained as finite final-pop work.

## Alternatives considered

### Storage-server-backed change feeds

CDC could duplicate every covered mutation into storage-server-backed data,
similar to backup V1, and serve consumers from that copy. That approach avoids
introducing CDC-specific TLog tags, but it adds a second write and storage path
for every covered mutation and couples CDC retention to storage-server data.
Native CDC instead retains the existing logged mutation through a dedicated
tag and releases that history after durable acknowledgement.

### One TLog tag per stream

Assigning every stream a unique TLog tag would eliminate shared-tag filtering
and reduce safe-pop calculation to one stream. It would also make TLog tag and
cursor cardinality grow without bound as streams are registered. The bounded
tag pool caps that log-system state; shared-tag filtering and the minimum
acknowledgement watermark are the deliberate cost of that bound.

### Age-based expiration

Automatically popping history after a fixed age would bound the effect of an
abandoned consumer, but it would silently violate the stated retention
contract for a slow active stream. The initial design therefore requires an
acknowledgement or explicit removal before releasing required history and
treats administrative expiration policy as future work.

### Independent streams and alternative partitioning

Independent range streams allow downstream workers to advance and acknowledge
separately. They are appropriate when the application can manage those cursors
and does not need one complete ordered feed. The ordered interface instead
preserves a scalar cursor and common acknowledgement, accepting coordination
and client merging costs.

Hashing keys across physical streams can reduce range skew, but a clear range
then needs hash-aware filtering or fanout across all relevant buckets. Fixed
key ranges reuse ordinary CDC filtering and clear clipping. Hashing whole
transactions or striping by log source would require additional ordering and
identity machinery; replicated TLogs are not disjoint mutation partitions.
Increasing buffering or optimizing one proxy can improve local capacity but
does not change the physical stream as the unit of ownership.

## Testing considerations

The implementation includes codec and metadata tests for CDC system keys and
simulation workloads for the end-to-end behavior.

The basic native CDC workload covers:

* Registering, listing, consuming, acknowledging, and removing streams.
* Name-based consumer creation, including end-to-end clear-range clipping.
* Canonical multi-range registration, equivalent same-name registrations, and
  rejection of incompatible same-name registrations.
* Gap exclusion for shared-tag mutations, ordered clear splitting across
  disjoint intervals, and replay of a complete unacknowledged multi-range
  version after proxy replacement using one cursor and acknowledgement.
* Multi-range unread history retained across transaction-system recovery and
  new commits routed through the recovered range metadata.
* Targeted CDC proxy termination, durable reassignment, and recovery of stream
  service, including independent publication when two proxies fail together.
* Errors for stale consume and acknowledgement requests after removal.
* Deterministic creation of retired final-pop state, transaction-system
  recovery while that state is durable, and eventual collection afterward.
* Bounded raw-plus-filtered proxy memory, consume-lease cleanup after client
  cancellation and unrelated assignment changes, and rejection of concurrent
  consumers for one stream.
* Version-boundary chunking for multi-version raw peeks and retained consume
  replies, including resume from a durable cursor after unacknowledged data
  accumulates in the proxy.
* Oversized raw-peek rejection scoped to consumers blocked at that version, so
  a same-tag stream registered at a later frontier continues to make progress.

Unit coverage checks the CDC recovery-recruitment truth table with the feature
enabled and disabled, both with and without durable CDC state. The process-static
knob transition is covered by a paired restart simulation that creates durable
CDC work while enabled, restarts with registration disabled, and drains the
existing stream and its retired state. A separate paired restart preserves a
pending retag, consumes exact-version mutations from both sides of the cutover,
and verifies acknowledgement-driven finalization with admission and balancing
both disabled before removing the stream.

Throughput-policy units cover disjoint and overlapping ranges, same-owner
destinations, incomplete measurements, cooldowns, and fair cleanup pagination
under assignment churn. Proxy units cover in-place history reconciliation and
delivery bounds. The throughput-retagging simulation uses normal user writes
to drive measured placement and repeated live moves, keeps old-tag data
unacknowledged across proxy replacement and transaction-system recovery, and
checks shared-tag retention and the exact committed cutover boundary.

`NativeCdcRetagCompatibility` commits synthetic retags around intervening user
writes, verifies replay after proxy replacement and transaction-system recovery,
and checks shared-tag retention and returning to an old tag. It covers the
reader/cleanup contract without a load-driven move policy.
`NativeCdcRetaggingMemoryBound` verifies a pending retag with a 4.5 KiB proxy
budget, verifies both streams deliver before acknowledgement, then acknowledges
and checks history finalization and retired cleanup. Neither fixture qualifies
simultaneous mixed-version processes or throughput under balancing.

The shared-tag workload forces streams to share routing tags and verifies both
range filtering and acknowledgement coordination. In particular, removing one
stream while another shared-tag stream is behind must not pop the unread
mutations needed by the remaining consumer.

The simulation configurations enable CDC explicitly when testing these
behaviors, while the default-disabled `ENABLE_NATIVE_CDC` knob and randomized
simulation admission exercise the requirement that clusters without active or
pending CDC work do not recruit CDC proxies or retain CDC TLog tags. The data
distributor retains a low-rate metadata-generation check for pending-history
finalization.

Ordered-stream coverage adds partition-geometry and malformed-codec tests,
bounded merge tests with skewed and empty prefixes, and checks that no partial
commit-version group is emitted. Distributed validation must exercise atomic
registration, common acknowledgement and removal, cross-boundary clears,
partition-owner replacement, cancellation and replay, transaction-system
recovery, and preservation of another stream sharing a retired tag. Tests
should compare against an independent expected mutation history and verify
that public child operations cannot advance one partition's acknowledgement.
These correctness checks do not establish throughput or memory-overhead limits
for a production workload.

## Observability and supportability considerations

The `CDCProxyMetrics` event described under consumption and expiration is the
primary operational signal. Production support should alert on growing
acknowledgement lag, safe-pop distance, CDC-attributed TLog retention, and proxy
buffer pressure. The oldest required stream ID identifies the first consumer
to investigate. Because the initial implementation has no automatic stream
expiration, operators must repair the consumer, explicitly discard its
processed history, or remove the stream before retained CDC history exhausts
the capacity allocated to its tags.

The cluster controller also counts `CDCProxyAssignmentScans`, which measures
how often the global durable ownership scan actually runs. This makes the
low-rate control-plane assumption for registration, removal, and assignment
changes observable.

The `fdbcli` CDC commands expose the retention control plane without changing
its acknowledgement or removal semantics:

| Operator need | Command or signal | Interpretation |
| --- | --- | --- |
| Find a stalled consumer | `cdc status [json]` joins stream names, IDs, ranges, durable watermarks, owners, and shared-tag blockers. | Metadata is one transactional snapshot; proxy buffer and recovery samples are advisory and explicitly unavailable on timeout. |
| Stop retaining abandoned history | `cdc remove <NAME> <EXPECTED_STREAM_ID> CONFIRM-DATA-LOSS` | The expected ID protects a same-name replacement. Removal relinquishes unread history, not user data, and retains final-pop work until safe cleanup. |
| Prevent new CDC load while draining existing work | Disable `ENABLE_NATIVE_CDC` through the deployment's existing configuration procedure, then inspect `cdc status`. | Admission-off is distinct from active work, pending retired cleanup, and a fully drained metadata snapshot. |
| Correlate an operator action | Enable CLI tracing with `--log --log-dir <incident-dir>`; removal attempt/result traces and the `NativeCdcStreamRemoved` server event identify the stream and operation. | Preserve trace logs with the operator's change record; traces are not a durable exactly-once audit log. |

Status reads the existing metadata ranges in one transaction and inherits their
stream-count and transaction-lifetime limits. It is intended for low-rate
administration, not a high-frequency per-stream metrics poll. The production
proxy status endpoint is trusted, accepts at most 256 stream IDs per request,
and snapshots only existing memory. It performs no metadata scans or retention
changes. The client uses bounded requests and reports unavailable proxy samples
without discarding the durable status result. The interface adds an endpoint
without changing existing serialized fields or endpoint offsets; older proxies
can continue serving CDC while the new status sample is unavailable.

Ordered status includes both the logical parent and physical children. The
parent's `partitions` array identifies its child IDs, and each child carries
`ordered_parent_stream_id`; the child's displayed name is its parent's
administrative context, not a separately registered removable name. The parent
reports the range union, common durable minimum, and union of tags. Its null
`owner_proxy_id` is expected for an aggregate, while `owner_published` is true
only when every child has a published owner. Inspect individual children to
locate a missing owner or delayed reader.

Proxy buffer and read-demand samples and tag blocking IDs remain physical
stream measurements. Do not add an ordered parent's summary to its children
when counting streams, tags, or memory. To remove an ordered stream, use its
logical name and parent ID; the identity guard rejects that name paired with a
child ID. All children are removed together, so an operator cannot discard one
partition's retained history while preserving the logical stream contract.

The status view deliberately does not report per-stream TLog disk bytes. Shared
tags and replicated log files make proxy buffer bytes and version distance
insufficient for that attribution. `safe_pop_version` is a permissible exclusive
pop frontier, not a physical-reclamation measurement. Pair CDC status with normal
TLog free-space, spilling, and cluster recovery telemetry. Old-generation counts
and recovery state do not by themselves prove that CDC caused the recovery delay.

If a downstream consumer is wedged while CDC-retained TLog history pushes the
cluster toward unacceptable spilling, automatic expiration is still the wrong
default because it silently violates the retention contract. The operator must
choose explicitly between preserving history while repairing the consumer, or
removing the stream, accepting the CDC gap, and rebuilding downstream state from
a full database scan. Disabling admission alone does not release history held
by existing streams.

### Stalled-consumer and drain procedure

1. Run `cdc status json` and retain the snapshot with the incident record. Check
   `metadata_complete`, each stream's `owner_published`, and proxy sampling errors
   before interpreting missing information. Identify lagging streams and the
   `blocking_stream_ids` on their shared tags.
2. Compare successive durable watermarks with producer traffic, proxy buffer
   pressure, and TLog disk headroom. Set warning and critical thresholds from the
   deployment's measured write rate, disk budget, and consumer repair time;
   version distance is neither elapsed time nor retained bytes. Alert on stalled
   watermarks with shrinking disk headroom, persistently unavailable owners,
   sustained buffer waiters, or retired work that does not make progress.
3. If history is required, repair the consumer and resume from its last durable
   checkpoint. Do not acknowledge data that has not been durably processed.
   Disabling admission can prevent new streams but does not stop an existing
   stream's retained history from growing.
4. If history can be discarded, stop the affected downstream consumer, record
   its name and exact stream ID, and start `fdbcli` with
   `--log --log-dir <incident-dir>` before using the guarded removal command with
   explicit loss confirmation. CLI tracing is off by default; preserve the command
   output and trace logs with the operator's change record. Keep trusted
   administrative access restricted using the deployment's existing network/TLS
   controls. A changed stream ID requires a
   fresh operator decision; do not retry removal by name alone. After an error or
   interruption, inspect status: cancellation does not prove the removal was not
   committed.
5. Observe retired-tag cleanup and the unaffected consumers. Shared tags may
   remain pinned by another stream. Check normal cluster recovery and disk
   telemetry separately: an empty active list is not cleanup completion, and a
   complete, drained metadata snapshot is not proof that disk reclamation has
   already finished.
6. To rebuild downstream state, register a new stream before establishing a
   supported consistent snapshot at version `V`. Retain the new stream's history
   while loading that snapshot into a replacement destination, then apply CDC
   mutations after `V` and durably checkpoint before acknowledging. A scan across
   unrelated read versions followed by registration can miss concurrent writes.
   Use a supported snapshot/export protocol within its read-version constraints,
   or quiesce writers if the downstream system cannot coordinate snapshot and
   CDC positions. Cut over only after the replacement has caught up.

For feature rollback, disable admission and keep CDC-capable binaries until
`metadata_complete` and `metadata_drained` are both true: no active registrations
or retired cleanup may remain. Catching up and acknowledging a stream does not
remove its registration; remove it after safely processing its history. Check
normal cluster health as well. Neither admission-off nor consumer catch-up alone
permits a downgrade to binaries that do not support durable CDC state.

Before production rollout, exercise the procedure under sustained writes with
two shared-tag streams, one stopped consumer, proxy replacement, and transaction
system recovery. Require independent mutation checks for the healthy stream,
finite retired cleanup, and return to full recovery after the blocking history
is released. The tooling and deterministic lifecycle tests are prerequisites;
they do not establish a deployment's capacity thresholds, sustained-load results,
or mixed-version upgrade/rollback qualification.
