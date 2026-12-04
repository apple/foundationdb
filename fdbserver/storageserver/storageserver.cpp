/*
 * storageserver.cpp
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2013-2026 Apple Inc. and the FoundationDB project authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <cinttypes>
#include <deque>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <type_traits>
#include <unordered_map>

#include "fdbclient/BulkLoading.h"
#include "fdbclient/Knobs.h"
#include "flow/ApiVersion.h"
#include "flow/Buggify.h"
#include "flow/Platform.h"
#include "flow/network.h"
#include "fmt/format.h"
#include "fdbclient/Audit.h"
#include "fdbclient/CommitTransaction.h"
#include "fdbclient/FDBTypes.h"
#include "fdbrpc/fdbrpc.h"
#include "fdbrpc/LoadBalance.h"
#include "fdbserver/core/AccumulativeChecksumUtil.h"
#include "fdbserver/core/BulkDumpUtil.h"
#include "fdbserver/core/BulkLoadUtil.h"
#include "fdbserver/checkpoint/BulkSstFiles.h"
#include "fdbserver/checkpoint/Checkpoint.h"
#include "fdbserver/core/FDBSimulationPolicy.h"
#include "fdbserver/kvstore/IKeyValueStore.h"
#include "fdbserver/core/Knobs.h"
#include "fdbserver/kvstore/FDBExecHelper.h"
#include "fdbserver/core/LatencyBandConfig.h"
#include "fdbserver/core/LogProtocolMessage.h"
#include "fdbserver/core/MoveKeys.h"
#include "fdbserver/core/MutationTracking.h"
#include "fdbserver/core/OTELSpanContextMessage.h"
#include "MappedKeyPlan.h"
#include "ReadLatencySamples.h"
#include "fdbserver/core/RecoveryState.h"
#include "fdbserver/checkpoint/RocksDBCheckpointUtils.h"
#include "fdbserver/core/SpanContextMessage.h"
#include "fdbserver/storageserver/StorageCorruptionBug.h"
#include "fdbserver/core/StorageMetrics.h"
#include "fdbserver/core/TLogInterface.h"
#include "fdbserver/logsystem/LogSystemConsumer.h"
#include "TransactionTagCounter.h"
#include "fdbserver/core/WaitFailure.h"
#include "flow/ActorCollection.h"
#include "flow/Arena.h"
#include "flow/Deque.h"
#include "flow/Error.h"
#include "flow/Hash3.h"
#include "flow/Histogram.h"
#include "flow/PriorityMultiLock.h"
#include "flow/IRandom.h"
#include "flow/IndexedSet.h"
#include "flow/ScopeExit.h"
#include "flow/SystemMonitor.h"
#include "flow/Trace.h"
#include "fdbclient/Tracing.h"
#include "flow/Util.h"
#include "fdbclient/Atomic.h"
#include "fdbclient/AuditUtils.h"
#include "fdbclient/CommitProxyInterface.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/KeyBackedTypes.h"
#include "fdbclient/KeyRangeMap.h"
#include "fdbclient/NativeAPI.h"
#include "fdbclient/Notified.h"
#include "fdbclient/SimulationCapabilities.h"
#include "fdbclient/StatusClient.h"
#include "fdbclient/StorageServerShard.h"
#include "fdbclient/SystemData.h"
#include "fdbclient/TransactionLineage.h"
#include "fdbclient/Tuple.h"
#include "fdbclient/VersionedMap.h"
#include "fdbrpc/sim_validation.h"
#include "fdbrpc/Smoother.h"
#include "fdbrpc/Stats.h"
#include "fdbserver/logsystem/LogSystem.h"
#include "fdbserver/logsystem/LogSystemFactory.h"
#include "fdbserver/core/ServerDBInfo.h"
#include "fdbserver/core/DataMovement.h"
#include "fdbserver/storageserver/StorageServer.h"
#include "fdbserver/core/WorkerInterface.h"
#include "StorageServerUtils.h"
#include "StorageServerRangeTransfer.h"
#include "flow/CoroUtils.h"
#include "flow/TDMetric.h"
#include "flow/genericactors.h"

#ifdef WITH_ROCKSDB
#include "fdbserver/core/FDBRocksDBVersion.h"
#else
#define FDB_ROCKSDB_MAJOR 0
#define FDB_ROCKSDB_MINOR 0
#define FDB_ROCKSDB_PATCH 0
#endif

#ifndef __INTEL_COMPILER
#pragma region Data Structures
#endif

#define SHORT_CIRCUT_ACTUAL_STORAGE 0

namespace {
enum ChangeServerKeysContext { CSK_UPDATE, CSK_RESTORE, CSK_ASSIGN_EMPTY, CSK_FALL_BACK };

std::string changeServerKeysContextName(const ChangeServerKeysContext& context) {
	switch (context) {
	case CSK_UPDATE:
		return "Update";
	case CSK_RESTORE:
		return "Restore";
	case CSK_ASSIGN_EMPTY:
		return "AssignEmpty";
	case CSK_FALL_BACK:
		return "FallBackToFetchKeys";
	default:
		ASSERT(false);
	}
	return "UnknownContext";
}

bool canReplyWith(Error e) {
	switch (e.code()) {
	case error_code_transaction_too_old:
	case error_code_future_version:
	case error_code_wrong_shard_server:
	case error_code_process_behind:
	case error_code_watch_cancelled:
	case error_code_server_overloaded:
	// getMappedRange related exceptions that are not retriable:
	case error_code_mapper_bad_index:
	case error_code_mapper_no_such_key:
	case error_code_mapper_bad_range_decriptor:
	case error_code_quick_get_key_values_has_more:
	case error_code_quick_get_value_miss:
	case error_code_quick_get_key_values_miss:
	case error_code_get_mapped_key_values_has_more:
	case error_code_key_not_tuple:
	case error_code_value_not_tuple:
	case error_code_mapper_not_tuple:
		// case error_code_all_alternatives_failed:
		return true;
	default:
		return false;
	}
}

template <class Req>
Optional<ReadType> trackedReadType(Req const& req)
    requires requires(Req req) {
	    { req.options } -> std::same_as<Optional<ReadOptions>&>;
    }
{
	if (!SERVER_KNOBS->TRACK_READ_LATENCIES_PER_TYPE) {
		return {};
	}
	return req.options.map([](auto const& options) { return options.type; });
}

} // namespace

#define PERSIST_PREFIX "\xff\xff"

FDB_BOOLEAN_PARAM(UnlimitedCommitBytes);
FDB_BOOLEAN_PARAM(MoveInFailed);
FDB_BOOLEAN_PARAM(MoveInUpdatesSpilled);

// Immutable
static const KeyValueRef persistFormat(PERSIST_PREFIX "Format"_sr, "FoundationDB/StorageServer/1/4"_sr);
static const KeyValueRef persistShardAwareFormat(PERSIST_PREFIX "Format"_sr, "FoundationDB/StorageServer/1/5"_sr);
static const KeyRangeRef persistFormatReadableRange("FoundationDB/StorageServer/1/2"_sr,
                                                    "FoundationDB/StorageServer/1/6"_sr);
static const KeyRef persistID = PERSIST_PREFIX "ID"_sr;
static const KeyRef persistTssPairID = PERSIST_PREFIX "tssPairID"_sr;
static const KeyRef persistSSPairID = PERSIST_PREFIX "ssWithTSSPairID"_sr;
static const KeyRef persistTssQuarantine = PERSIST_PREFIX "tssQ"_sr;

// (Potentially) change with the durable version or when fetchKeys completes
static const KeyRef persistVersion = PERSIST_PREFIX "Version"_sr;
static const KeyRangeRef persistShardAssignedKeys =
    KeyRangeRef(PERSIST_PREFIX "ShardAssigned/"_sr, PERSIST_PREFIX "ShardAssigned0"_sr);
static const KeyRangeRef persistShardAvailableKeys =
    KeyRangeRef(PERSIST_PREFIX "ShardAvailable/"_sr, PERSIST_PREFIX "ShardAvailable0"_sr);
static const KeyRangeRef persistByteSampleKeys = KeyRangeRef(PERSIST_PREFIX "BS/"_sr, PERSIST_PREFIX "BS0"_sr);
static const KeyRangeRef persistByteSampleSampleKeys =
    KeyRangeRef(PERSIST_PREFIX "BS/"_sr PERSIST_PREFIX "BS/"_sr, PERSIST_PREFIX "BS/"_sr PERSIST_PREFIX "BS0"_sr);
static const KeyRef persistLogProtocol = PERSIST_PREFIX "LogProtocol"_sr;
static const KeyRef persistPrimaryLocality = PERSIST_PREFIX "PrimaryLocality"_sr;
// data keys are unmangled (but never start with PERSIST_PREFIX because they are always in allKeys)

static const KeyRangeRef persistStorageServerShardKeys =
    KeyRangeRef(PERSIST_PREFIX "StorageServerShard/"_sr, PERSIST_PREFIX "StorageServerShard0"_sr);

// Checkpoint related prefixes.
static const KeyRangeRef persistCheckpointKeys =
    KeyRangeRef(PERSIST_PREFIX "Checkpoint/"_sr, PERSIST_PREFIX "Checkpoint0"_sr);
static const KeyRangeRef persistPendingCheckpointKeys =
    KeyRangeRef(PERSIST_PREFIX "PendingCheckpoint/"_sr, PERSIST_PREFIX "PendingCheckpoint0"_sr);
static const std::string serverCheckpointFolder = "serverCheckpoints";
static const std::string checkpointBytesSampleTempFolder = "/metadata_temp";
static const std::string fetchedCheckpointFolder = "fetchedCheckpoints";
static const std::string serverBulkDumpFolder = "bulkDumpFiles";
static const std::string serverBulkLoadFolder = "bulkLoadFiles";
static const std::string serverFetchKeysSstFolder = "fetchKeysSstFiles";
static const std::string invalidTeamId = "InvalidTeam";

static const KeyRangeRef persistBulkLoadTaskKeys =
    KeyRangeRef(PERSIST_PREFIX "BulkLoadTask/"_sr, PERSIST_PREFIX "BulkLoadTask0"_sr);

// Accumulative checksum related prefix
static const KeyRangeRef persistAccumulativeChecksumKeys =
    KeyRangeRef(PERSIST_PREFIX "AccumulativeChecksum/"_sr, PERSIST_PREFIX "AccumulativeChecksum0"_sr);

inline Key encodePersistAccumulativeChecksumKey(uint16_t acsIndex) {
	BinaryWriter wr(Unversioned());
	wr.serializeBytes(persistAccumulativeChecksumKeys.begin);
	wr << bigEndian16(acsIndex);
	return wr.toValue();
}

inline uint16_t decodePersistAccumulativeChecksumKey(const Key& key) {
	uint16_t acsIndex;
	BinaryReader rd(key.removePrefix(persistAccumulativeChecksumKeys.begin), Unversioned());
	rd >> acsIndex;
	return bigEndian16(acsIndex);
}

// MoveInUpdates caches new updates of a move-in shard, before that shard is ready to accept writes.
struct MoveInUpdates {
	MoveInUpdates() : spilled(MoveInUpdatesSpilled::False) {}
	MoveInUpdates(UID id,
	              Version version,
	              struct StorageServer* data,
	              IKeyValueStore* store,
	              MoveInUpdatesSpilled spilled);

	void addMutation(Version version, bool fromFetch, MutationRef const& mutation, bool allowSpill);

	bool hasNext() const;

	std::vector<Standalone<VerUpdateRef>> next(const int byteLimit);
	const std::deque<Standalone<VerUpdateRef>>& getUpdatesQueue() const { return this->updates; }

	UID id;
	Version lastRepliedVersion;
	std::deque<Standalone<VerUpdateRef>> updates;
	std::vector<Standalone<VerUpdateRef>> spillBuffer;
	struct StorageServer* data;
	IKeyValueStore* store;
	KeyRange range;
	bool fail;
	MoveInUpdatesSpilled spilled;
	size_t size;
	Future<Void> loadFuture;
	Severity logSev;

private:
	static Future<Void> loadUpdates(MoveInUpdates* self, Version begin, Version end);

	Key getPersistKey(const Version version, const int idx) const;
};

Future<Void> MoveInUpdates::loadUpdates(MoveInUpdates* self, Version begin, Version end) {
	ASSERT(self->spilled);
	if (begin >= end) {
		self->spilled = MoveInUpdatesSpilled::False;
		co_return;
	}

	const Key beginKey = persistUpdatesKey(self->id, begin), endKey = persistUpdatesKey(self->id, end);
	TraceEvent(self->logSev, "MoveInUpdatesLoadBegin", self->id)
	    .detail("BeginVersion", begin)
	    .detail("EndVersion", end)
	    .detail("BeginKey", beginKey)
	    .detail("EndKey", endKey);
	ASSERT(beginKey < endKey);
	RangeResult res = co_await self->store->readRange(KeyRangeRef(beginKey, endKey),
	                                                  SERVER_KNOBS->FETCH_SHARD_UPDATES_BYTE_LIMIT,
	                                                  SERVER_KNOBS->FETCH_SHARD_UPDATES_BYTE_LIMIT);
	std::vector<Standalone<VerUpdateRef>> restored;
	for (int i = 0; i < res.size(); ++i) {
		const Version version = decodePersistUpdateVersion(res[i].key.removePrefix(self->range.begin));
		auto vur = BinaryReader::fromStringRef<Standalone<VerUpdateRef>>(res[i].value, IncludeVersion());
		ASSERT(version == vur.version);
		TraceEvent(self->logSev, "MoveInUpdatesLoadedMutations", self->id)
		    .detail("Version", version)
		    .detail("Mutations", vur.mutations.size());
		restored.push_back(std::move(vur));
	}

	if (!res.more) {
		for (int i = restored.size() - 1; i >= 0; --i) {
			if (self->updates.empty() || restored[i].version < self->updates.front().version) {
				self->updates.push_front(std::move(restored[i]));
			}
		}
		self->spilled = MoveInUpdatesSpilled::False;
	} else {
		ASSERT(self->spillBuffer.empty());
		std::swap(self->spillBuffer, restored);
	}

	self->loadFuture = Future<Void>();
	TraceEvent(self->logSev, "MoveInUpdatesLoadEnd", self->id)
	    .detail("MinVersion", restored.empty() ? invalidVersion : restored.front().version)
	    .detail("MaxVersion", restored.empty() ? invalidVersion : restored.back().version)
	    .detail("VersionCount", restored.size())
	    .detail("LastBatch", !res.more);
}

bool MoveInUpdates::hasNext() const {
	return this->spilled || (!this->updates.empty() && this->updates.back().version > this->lastRepliedVersion);
}

// MoveInShard corresponds to a move-in physical shard, a class representation of MoveInShardMetaData.
struct MoveInShard {
	std::shared_ptr<MoveInShardMetaData> meta;
	struct StorageServer* server;
	std::shared_ptr<MoveInUpdates> updates;
	bool isRestored;
	Version transferredVersion;
	ConductBulkLoad conductBulkLoad = ConductBulkLoad::False;

	Future<Void> fetchClient; // holds FetchShard() actor
	Promise<Void> fetchComplete;
	Promise<Void> readWrite;

	Severity logSev = static_cast<Severity>(SERVER_KNOBS->PHYSICAL_SHARD_MOVE_LOG_SEVERITY);

	MoveInShard() = default;
	MoveInShard(StorageServer* server,
	            const UID& id,
	            const UID& dataMoveId,
	            const Version version,
	            const ConductBulkLoad conductBulkLoad,
	            MoveInPhase phase);
	MoveInShard(StorageServer* server,
	            const UID& id,
	            const UID& dataMoveId,
	            const Version version,
	            const ConductBulkLoad conductBulkLoad);
	MoveInShard(StorageServer* server, MoveInShardMetaData meta);
	~MoveInShard();

	UID id() const { return this->meta->id; }
	UID dataMoveId() const { return this->meta->dataMoveId; }
	void setPhase(const MoveInPhase& phase) { this->meta->setPhase(phase); }
	MoveInPhase getPhase() const { return this->meta->getPhase(); }
	const std::vector<KeyRange>& ranges() const { return this->meta->ranges; }
	const std::vector<CheckpointMetaData>& checkpoints() const { return this->meta->checkpoints; }
	std::string destShardIdString() const { return this->meta->destShardIdString(); }
	void addRange(const KeyRangeRef range);
	void removeRange(const KeyRangeRef range);
	void cancel(const MoveInFailed failed = MoveInFailed::False);
	bool isDataTransferred() const { return meta->getPhase() >= MoveInPhase::ApplyingUpdates; }
	bool isDataAndCFTransferred() const { throw not_implemented(); }
	bool failed() const { return this->getPhase() == MoveInPhase::Cancel || this->getPhase() == MoveInPhase::Error; }
	void setHighWatermark(const Version version) { this->meta->highWatermark = version; }
	Version getHighWatermark() const { return this->meta->highWatermark; }

	void addMutation(Version version, bool fromFetch, MutationRef const& mutation);

	KeyRangeRef getAffectedRange(const MutationRef& mutation) const;

	std::string toString() const { return meta != nullptr ? meta->toString() : "Empty"; }
};

struct AddingShard : NonCopyable {
	KeyRange keys;
	Future<Void> fetchClient; // holds FetchKeys() actor
	Promise<Void> fetchComplete;
	Promise<Void> readWrite;
	DataMovementReason reason;
	SSBulkLoadMetadata ssBulkLoadMetadata;
	std::string teamId;

	// During the Fetching phase, it saves newer mutations whose version is greater or equal to fetchClient's
	// fetchVersion, while the shard is still busy catching up with fetchClient. It applies these updates after fetching
	// completes.
	std::deque<Standalone<VerUpdateRef>> updates;

	struct StorageServer* server;
	Version transferredVersion;
	Version fetchVersion;

	// To learn more details of the phase transitions, see function fetchKeys(). The phases below are sorted in
	// chronological order and do not go back.
	enum Phase {
		WaitPrevious,
		// During Fetching phase, it fetches data before fetchVersion and write it to storage, then let updater know it
		// is ready to update the deferred updates` (see the comment of member variable `updates` above).
		Fetching,
		// During the FetchingCF phase, the shard data is transferred but the remaining change feed data is still being
		// transferred. This is equivalent to the waiting phase for non-changefeed data.
		// TODO(gglass): remove FetchingCF.  Probably requires some refactoring of permanent logic,
		// not just flat out removal of CF-specific logic, so come back to this.
		FetchingCF,
		// During Waiting phase, it sends updater the deferred updates, and wait until they are durable.
		Waiting
		// The shard's state is changed from adding to readWrite then.
	};

	Phase phase;

	AddingShard(StorageServer* server,
	            KeyRangeRef const& keys,
	            DataMovementReason reason,
	            const SSBulkLoadMetadata& ssBulkLoadMetadata);

	// When fetchKeys "partially completes" (splits an adding shard in two), this is used to construct the left half
	AddingShard(AddingShard* prev, KeyRange const& keys)
	  : keys(keys), fetchClient(prev->fetchClient), server(prev->server), transferredVersion(prev->transferredVersion),
	    fetchVersion(prev->fetchVersion), phase(prev->phase), reason(prev->reason),
	    ssBulkLoadMetadata(prev->ssBulkLoadMetadata) {}
	~AddingShard() {
		if (!fetchComplete.isSet())
			fetchComplete.send(Void());
		if (!readWrite.isSet())
			readWrite.send(Void());
	}

	void addMutation(Version version, bool fromFetch, MutationRef const& mutation);

	bool isDataTransferred() const { return phase >= FetchingCF; }
	bool isDataAndCFTransferred() const { return phase >= Waiting; }

	SSBulkLoadMetadata getSSBulkLoadMetadata() const { return ssBulkLoadMetadata; }
};

class ShardInfo : public ReferenceCounted<ShardInfo>, NonCopyable {
private:
	ShardInfo(KeyRange keys, std::unique_ptr<AddingShard>&& adding, StorageServer* readWrite)
	  : adding(std::move(adding)), readWrite(readWrite), keys(keys), shardId(0LL), desiredShardId(0LL), version(0) {}
	ShardInfo(KeyRange keys, std::shared_ptr<MoveInShard> moveInShard)
	  : adding(nullptr), readWrite(nullptr), moveInShard(moveInShard), keys(keys),
	    shardId(moveInShard->meta->destShardId()), desiredShardId(moveInShard->meta->destShardId()),
	    version(moveInShard->meta->createVersion) {}

	// A shard has 4 mutual exclusive states: adding, moveInShard, readWrite and notAssigned.
	std::unique_ptr<AddingShard> adding;
	struct StorageServer* readWrite;
	std::shared_ptr<MoveInShard> moveInShard; // The shard is being moved in via physical-shard-move.
	KeyRange keys;
	uint64_t changeCounter;
	uint64_t shardId;
	uint64_t desiredShardId;
	std::string teamId = invalidTeamId;
	Version version;

public:
	static ShardInfo* newNotAssigned(KeyRange keys) { return new ShardInfo(keys, nullptr, nullptr); }
	static ShardInfo* newReadWrite(KeyRange keys, StorageServer* data) { return new ShardInfo(keys, nullptr, data); }
	static ShardInfo* newAdding(StorageServer* data,
	                            KeyRange keys,
	                            DataMovementReason reason,
	                            const SSBulkLoadMetadata& ssBulkLoadMetadata) {
		return new ShardInfo(keys, std::make_unique<AddingShard>(data, keys, reason, ssBulkLoadMetadata), nullptr);
	}
	static ShardInfo* addingSplitLeft(KeyRange keys, AddingShard* oldShard) {
		return new ShardInfo(keys, std::make_unique<AddingShard>(oldShard, keys), nullptr);
	}

	static ShardInfo* newShard(StorageServer* data, const StorageServerShard& shard);

	static bool canMerge(const ShardInfo* l, const ShardInfo* r) {
		if (l == nullptr || r == nullptr || l->keys.end != r->keys.begin || l->version == invalidVersion ||
		    r->version == invalidVersion) {
			return false;
		}
		if (l->getShardId() != r->getShardId() || l->getDesiredShardId() != r->getDesiredShardId()) {
			return false;
		}
		return (l->isReadable() && r->isReadable()) || (!l->assigned() && !r->assigned());
	}

	StorageServerShard toStorageServerShard() const {
		StorageServerShard::ShardState st = StorageServerShard::NotAssigned;
		Optional<UID> moveInShardId;
		if (this->isReadable()) {
			st = StorageServerShard::ReadWrite;
		} else if (!this->assigned()) {
			st = StorageServerShard::NotAssigned;
		} else if (this->getAddingShard()) {
			st = this->getAddingShard()->phase == AddingShard::Waiting ? StorageServerShard::ReadWritePending
			                                                           : StorageServerShard::Adding;
		} else {
			ASSERT(this->getMoveInShard());
			const MoveInPhase phase = this->getMoveInShard()->getPhase();
			if (phase == MoveInPhase::ReadWritePending) {
				st = StorageServerShard::ReadWritePending;
			} else if (phase == MoveInPhase::Complete) {
				st = StorageServerShard::ReadWrite;
			} else {
				st = StorageServerShard::MovingIn;
			}
			// Clear moveInShardId if the data move is complete.
			if (phase != MoveInPhase::ReadWritePending && phase != MoveInPhase::Complete) {
				moveInShardId = this->getMoveInShard()->id();
			}
		}
		return StorageServerShard(this->keys, this->version, this->shardId, this->desiredShardId, st, moveInShardId);
	}

	// Copies necessary information from `shard`.
	void populateShard(const StorageServerShard& shard) {
		this->version = shard.version;
		this->shardId = shard.id;
		this->desiredShardId = shard.desiredId;
	}

	// Returns true if the current shard is merged with `other`.
	bool mergeWith(const ShardInfo* other) {
		if (!canMerge(this, other)) {
			return false;
		}
		this->keys = KeyRangeRef(this->keys.begin, other->range().end);
		this->version = std::max(this->version, other->getVersion());
		return true;
	}

	void validate() const {
		// TODO: Complete this.
	}

	bool isReadable() const { return readWrite != nullptr; }
	bool notAssigned() const { return !readWrite && !adding && !moveInShard; }
	bool assigned() const { return readWrite || adding || moveInShard; }

	KeyRange range() const { return keys; }
	uint64_t getShardId() const { return shardId; }
	uint64_t getDesiredShardId() const { return desiredShardId; }
	uint64_t getChangeCounter() const { return changeCounter; }
	AddingShard* getAddingShard() const { return adding.get(); }
	std::shared_ptr<MoveInShard> getMoveInShard() const { return moveInShard; }
	Version getVersion() const { return version; }
	std::string getTeamId() const { return teamId; }

	void setChangeCounter(uint64_t shardChangeCounter) { changeCounter = shardChangeCounter; }
	void setShardId(uint64_t id) { shardId = id; }
	void setDesiredShardId(uint64_t id) { desiredShardId = id; }

	bool isInVersionedData() const {
		return readWrite || (adding && adding->isDataTransferred()) ||
		       (moveInShard && moveInShard->isDataTransferred());
	}
	bool isCFInVersionedData() const { return readWrite || (adding && adding->isDataAndCFTransferred()); }
	bool isReadWritePending() const {
		return isCFInVersionedData() || (moveInShard && (moveInShard->getPhase() == MoveInPhase::ReadWritePending ||
		                                                 moveInShard->getPhase() == MoveInPhase::Complete));
	}
	void addMutation(Version version, bool fromFetch, MutationRef const& mutation);
	bool isFetched() const {
		return readWrite || (adding && adding->fetchComplete.isSet()) ||
		       (moveInShard && moveInShard->fetchComplete.isSet());
	}

	bool isFetching() const {
		if (adding) {
			return !adding->fetchComplete.isSet();
		}
		if (moveInShard) {
			return !moveInShard->fetchComplete.isSet();
		}
		return false;
	}

	std::string debugDescribeState() const {
		if (notAssigned()) {
			return "NotAssigned";
		} else if (adding && !adding->isDataAndCFTransferred()) {
			return "AddingFetchingCF";
		} else if (adding && !adding->isDataTransferred()) {
			return "AddingFetching";
		} else if (adding) {
			return "AddingTransferred";
		} else if (moveInShard) {
			return moveInShard->meta->toString();
		} else {
			return "ReadWrite";
		}
	}
};

struct StorageServerDisk {
	explicit StorageServerDisk(struct StorageServer* data, IKeyValueStore* storage) : data(data), storage(storage) {}

	IKeyValueStore* getKeyValueStore() const { return this->storage; }

	void makeNewStorageServerDurable(const bool shardAware);
	bool makeVersionMutationsDurable(Version& prevStorageVersion,
	                                 Version newStorageVersion,
	                                 int64_t& bytesLeft,
	                                 UnlimitedCommitBytes unlimitedCommitBytes,
	                                 int64_t& clearRangesLeft,
	                                 const UID& ssId,
	                                 bool verbose = false);
	void makeVersionDurable(Version version);
	void makeAccumulativeChecksumDurable(const AccumulativeChecksumState& acsState);
	void clearAccumulativeChecksumState(const AccumulativeChecksumState& acsState);
	void makeTssQuarantineDurable();
	Future<bool> restoreDurableState();

	void changeLogProtocol(Version version, ProtocolVersion protocol);

	void writeMutation(MutationRef mutation);
	void writeKeyValue(KeyValueRef kv);
	void clearRange(KeyRangeRef keys);
	bool clearRangeIfNotEmpty(KeyRangeRef keys);

	Future<Void> addRange(KeyRangeRef range, std::string id) {
		return storage->addRange(range, id, !SERVER_KNOBS->SHARDED_ROCKSDB_DELAY_COMPACTION_FOR_DATA_MOVE);
	}

	std::vector<std::string> removeRange(KeyRangeRef range) { return storage->removeRange(range); }

	void markRangeAsActive(KeyRangeRef range) { storage->markRangeAsActive(range); }

	Future<Void> replaceRange(KeyRange range, Standalone<VectorRef<KeyValueRef>> data) {
		// Akanksha: calls IKeyValueStore::replaceRange to clear the range.
		return storage->replaceRange(range, data);
	}

	void persistRangeMapping(KeyRangeRef range, bool isAdd) { storage->persistRangeMapping(range, isAdd); }

	CoalescedKeyRangeMap<std::string> getExistingRanges() { return storage->getExistingRanges(); }

	Future<Void> getError() { return storage->getError(); }
	Future<Void> init() { return storage->init(); }
	Future<Void> canCommit() { return storage->canCommit(); }
	Future<Void> commit() { return storage->commit(); }

	void logRecentRocksDBBackgroundWorkStats(UID ssId, std::string logReason) {
		return storage->logRecentRocksDBBackgroundWorkStats(ssId, logReason);
	}

	// SOMEDAY: Put readNextKeyInclusive in IKeyValueStore
	// Read the key that is equal or greater then 'key' from the storage engine.
	// For example, readNextKeyInclusive("a") should return:
	//  - "a", if key "a" exist
	//  - "b", if key "a" doesn't exist, and "b" is the next existing key in total order
	//  - allKeys.end, if keyrange [a, allKeys.end) is empty
	Future<Key> readNextKeyInclusive(KeyRef key, Optional<ReadOptions> options = Optional<ReadOptions>()) {
		++(*kvScans);
		return readFirstKey(storage, KeyRangeRef(key, allKeys.end), options);
	}
	Future<Optional<Value>> readValue(KeyRef key, Optional<ReadOptions> options = Optional<ReadOptions>()) {
		++(*kvGets);
		return storage->readValue(key, options);
	}
	Future<Optional<Value>> readValuePrefix(KeyRef key,
	                                        int maxLength,
	                                        Optional<ReadOptions> options = Optional<ReadOptions>()) {
		++(*kvGets);
		return storage->readValuePrefix(key, maxLength, options);
	}
	Future<RangeResult> readRange(KeyRangeRef keys,
	                              int rowLimit = 1 << 30,
	                              int byteLimit = 1 << 30,
	                              Optional<ReadOptions> options = Optional<ReadOptions>()) {
		++(*kvScans);
		return storage->readRange(keys, rowLimit, byteLimit, options);
	}

	Future<CheckpointMetaData> checkpoint(const CheckpointRequest& request) { return storage->checkpoint(request); }

	Future<Void> restore(const std::vector<CheckpointMetaData>& checkpoints) { return storage->restore(checkpoints); }

	Future<Void> restore(const std::string& shardId,
	                     const std::vector<KeyRange>& ranges,
	                     const std::vector<CheckpointMetaData>& checkpoints) {
		return storage->restore(shardId, ranges, checkpoints);
	}

	Future<Void> deleteCheckpoint(const CheckpointMetaData& checkpoint) {
		return storage->deleteCheckpoint(checkpoint);
	}

	KeyValueStoreType getKeyValueStoreType() const { return storage->getType(); }
	StorageBytes getStorageBytes() const { return storage->getStorageBytes(); }
	std::tuple<size_t, size_t, size_t> getSize() const { return storage->getSize(); }

	// The following are pointers to the Counters in StorageServer::counters of the same names.
	Counter* kvCommitLogicalBytes;
	Counter* kvClearRanges;
	Counter* kvClearSingleKey;
	Counter* kvGets;
	Counter* kvScans;
	Counter* kvCommits;

private:
	struct StorageServer* data;
	IKeyValueStore* storage;
	void writeMutations(const VectorRef<MutationRef>& mutations, Version debugVersion, const char* debugContext);
	void writeMutationsBuggy(const VectorRef<MutationRef>& mutations, Version debugVersion, const char* debugContext);

	static Future<Key> readFirstKey(IKeyValueStore* storage, KeyRangeRef range, Optional<ReadOptions> options) {
		RangeResult r = co_await storage->readRange(range, 1, 1 << 30, options);
		if (!r.empty())
			co_return r[0].key;
		else
			co_return range.end;
	}
};

struct UpdateEagerReadInfo {
	std::vector<KeyRef> keyBegin;
	std::vector<Key> keyEnd; // these are for ClearRange

	std::vector<std::pair<KeyRef, int>> keys;
	std::vector<Optional<Value>> value;

	Arena arena;
	bool enableClearRangeEagerReads;

	explicit UpdateEagerReadInfo(bool enableClearRangeEagerReads)
	  : enableClearRangeEagerReads(enableClearRangeEagerReads) {}

	void addMutations(VectorRef<MutationRef> const& mutations) {
		for (auto& m : mutations)
			addMutation(m);
	}

	void addMutation(MutationRef const& m) {
		// SOMEDAY: Theoretically we can avoid a read if there is an earlier overlapping ClearRange
		if (m.type == MutationRef::ClearRange && !m.param2.startsWith(systemKeys.end) && enableClearRangeEagerReads) {
			keyBegin.push_back(m.param2);
		} else if (m.type == MutationRef::CompareAndClear) {
			if (enableClearRangeEagerReads)
				keyBegin.push_back(keyAfter(m.param1, arena));
			if (!keys.empty() && keys.back().first == m.param1) {
				// Don't issue a second read, if the last read was equal to the current key.
				// CompareAndClear is likely to be used after another atomic operation on same key.
				keys.back().second = std::max(keys.back().second, m.param2.size() + 1);
			} else {
				keys.emplace_back(m.param1, m.param2.size() + 1);
			}
		} else if ((m.type == MutationRef::AppendIfFits) || (m.type == MutationRef::ByteMin) ||
		           (m.type == MutationRef::ByteMax)) {
			keys.emplace_back(m.param1, CLIENT_KNOBS->VALUE_SIZE_LIMIT);
		} else if (isAtomicOp((MutationRef::Type)m.type)) {
			keys.emplace_back(m.param1, m.param2.size());
		}
	}

	void finishKeyBegin() {
		if (enableClearRangeEagerReads) {
			std::sort(keyBegin.begin(), keyBegin.end());
			keyBegin.resize(std::unique(keyBegin.begin(), keyBegin.end()) - keyBegin.begin());
		}
		std::sort(keys.begin(), keys.end(), [](const std::pair<KeyRef, int>& lhs, const std::pair<KeyRef, int>& rhs) {
			return (lhs.first < rhs.first) || (lhs.first == rhs.first && lhs.second > rhs.second);
		});
		keys.resize(std::unique(keys.begin(),
		                        keys.end(),
		                        [](const std::pair<KeyRef, int>& lhs, const std::pair<KeyRef, int>& rhs) {
			                        return lhs.first == rhs.first;
		                        }) -
		            keys.begin());
		// value gets populated in doEagerReads
	}

	Optional<Value>& getValue(KeyRef key) {
		int i = std::lower_bound(keys.begin(),
		                         keys.end(),
		                         std::pair<KeyRef, int>(key, 0),
		                         [](const std::pair<KeyRef, int>& lhs, const std::pair<KeyRef, int>& rhs) {
			                         return lhs.first < rhs.first;
		                         }) -
		        keys.begin();
		ASSERT(i < keys.size() && keys[i].first == key);
		return value[i];
	}

	KeyRef getKeyEnd(KeyRef key) {
		int i = std::lower_bound(keyBegin.begin(), keyBegin.end(), key) - keyBegin.begin();
		ASSERT(i < keyBegin.size() && keyBegin[i] == key);
		return keyEnd[i];
	}
};

const int VERSION_OVERHEAD =
    64 + sizeof(Version) + sizeof(Standalone<VerUpdateRef>) + // mutationLog, 64b overhead for map
    2 * (64 + sizeof(Version) +
         sizeof(Reference<VersionedMap<KeyRef, ValueOrClearToRef>::PTreeT>)); // versioned map [ x2 for
                                                                              // createNewVersion(version+1) ], 64b
                                                                              // overhead for map

static int mvccStorageBytes(MutationRef const& m) {
	return mvccStorageBytes(m.param1.size() + m.param2.size());
}

struct FetchInjectionInfo {
	Arena arena;
	std::vector<VerUpdateRef> changes;
};

class ServerWatchMetadata : public ReferenceCounted<ServerWatchMetadata> {
public:
	Key key;
	Optional<Value> value;
	Version version;
	Future<Version> watch_impl;
	Promise<Version> versionPromise;
	// Number of watchValueSendReply coroutines still serving this shared watch.
	int watchReplyCount{ 0 };
	Optional<TagSet> tags;
	Optional<UID> debugID;
	SpanContext spanContext;

	ServerWatchMetadata(Key key,
	                    Optional<Value> value,
	                    Version version,
	                    Optional<TagSet> tags,
	                    Optional<UID> debugID,
	                    SpanContext spanContext)
	  : key(key), value(value), version(version), tags(tags), debugID(debugID), spanContext(spanContext) {}
};

struct BusiestWriteTagContext {
	const std::string busiestWriteTagTrackingKey;
	UID ratekeeperID;
	Reference<EventCacheHolder> busiestWriteTagEventHolder;
	double lastUpdateTime;
	// True once an idle (reported=false) update has already been logged, so we don't repeat it
	// every TAG_MEASUREMENT_INTERVAL while nothing changes. Cleared as soon as a real busy tag is
	// reported again, or the ratekeeper changes.
	bool wasIdleLastUpdate;

	explicit BusiestWriteTagContext(const UID& thisServerID)
	  : busiestWriteTagTrackingKey(thisServerID.toString() + "/BusiestWriteTag"), ratekeeperID(UID()),
	    busiestWriteTagEventHolder(makeReference<EventCacheHolder>(busiestWriteTagTrackingKey)), lastUpdateTime(-1),
	    wasIdleLastUpdate(false) {}
};

struct SSBulkLoadMetrics {
public:
	SSBulkLoadMetrics() : ongoingTasks(0) {}
	void addTask() { ongoingTasks++; }
	void removeTask() { ongoingTasks--; }
	int getOngoingTasks() const { return ongoingTasks; }

private:
	int ongoingTasks = 0;
};

struct StorageServer : public IStorageMetricsService {
	using VersionedData = VersionedMap<KeyRef, ValueOrClearToRef>;

private:
	// versionedData contains sets and clears.

	// * Nonoverlapping: No clear overlaps a set or another clear, or adjoins another clear.
	// ~ Clears are maximal: If versionedData.at(v) contains a clear [b,e) then
	//      there is a key data[e]@v, or e==allKeys.end, or a shard boundary or former boundary at e

	// * Reads are possible: When k is in a readable shard, for any v in [storageVersion, version.get()],
	//      storage[k] + versionedData.at(v)[k] = database[k] @ v    (storage[k] might be @ any version in
	//      [durableVersion, storageVersion])

	// * Transferred shards are partially readable: When k is in an adding, transferred shard, for any v in
	// [transferredVersion, version.get()],
	//      storage[k] + versionedData.at(v)[k] = database[k] @ v

	// * versionedData contains versions [storageVersion(), version.get()].  It might also contain version
	// (version.get()+1), in which changeDurableVersion may be deleting ghosts, and/or it might
	//      contain later versions if applyUpdate is on the stack.

	// * Old shards are erased: versionedData.atLatest() has entries (sets or intersecting clears) only for keys in
	// readable or adding,transferred shards.
	//   Earlier versions may have extra entries for shards that *were* readable or adding,transferred when those
	//   versions were the latest, but they eventually are forgotten.

	// * Old mutations are erased: All items in versionedData.atLatest() have insertVersion() > durableVersion(), but
	// views
	//   at older versions may contain older items which are also in storage (this is OK because of idempotency)

	VersionedData versionedData;
	std::map<Version, Standalone<VerUpdateRef>> mutationLog; // versions (durableVersion, version]

public:
	struct PendingNewShard {
		PendingNewShard(uint64_t shardId, KeyRangeRef range) : shardId(format("%016llx", shardId)), range(range) {}

		std::string toString() const {
			return fmt::format("PendingNewShard: [ShardID]: {} [Range]: {}",
			                   this->shardId,
			                   Traceable<KeyRangeRef>::toString(this->range));
		}

		std::string shardId;
		KeyRange range;
	};

	std::map<Version, std::vector<CheckpointMetaData>> pendingCheckpoints; // Pending checkpoint requests
	std::unordered_map<UID, CheckpointMetaData> checkpoints; // Existing and deleting checkpoints
	std::unordered_map<UID, ICheckpointReader*> liveCheckpointReaders; // Active checkpoint readers
	std::map<Version, std::vector<PendingNewShard>>
	    pendingAddRanges; // Pending requests to add ranges to physical shards
	std::map<Version, std::vector<KeyRange>>
	    pendingRemoveRanges; // Pending requests to remove ranges from physical shards

	bool shardAware; // True if the storage server is aware of the physical shards.

	LocalityData locality; // Storage server's locality information.

	// Histograms
	struct FetchKeysHistograms {
		const Reference<Histogram> latency;
		const Reference<Histogram> bytes;
		const Reference<Histogram> bandwidth;
		const Reference<Histogram> bytesPerCommit;

		FetchKeysHistograms()
		  : latency(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
		                                    FETCH_KEYS_LATENCY_HISTOGRAM,
		                                    Histogram::Unit::milliseconds)),
		    bytes(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
		                                  FETCH_KEYS_BYTES_HISTOGRAM,
		                                  Histogram::Unit::bytes)),
		    bandwidth(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
		                                      FETCH_KEYS_BYTES_PER_SECOND_HISTOGRAM,
		                                      Histogram::Unit::bytes_per_second)),
		    bytesPerCommit(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
		                                           FETCH_KEYS_BYTES_PER_COMMIT_HISTOGRAM,
		                                           Histogram::Unit::bytes)) {}
	} fetchKeysHistograms;

	Reference<Histogram> tlogCursorReadsLatencyHistogram;
	Reference<Histogram> ssVersionLockLatencyHistogram;
	Reference<Histogram> eagerReadsLatencyHistogram;
	Reference<Histogram> fetchKeysPTreeUpdatesLatencyHistogram;
	Reference<Histogram> tLogMsgsPTreeUpdatesLatencyHistogram;
	Reference<Histogram> storageUpdatesDurableLatencyHistogram;
	Reference<Histogram> storageCommitLatencyHistogram;
	Reference<Histogram> ssDurableVersionUpdateLatencyHistogram;
	// Histograms of requests sent to KVS.
	Reference<Histogram> readRangeBytesReturnedHistogram;
	Reference<Histogram> readRangeBytesLimitHistogram;
	Reference<Histogram> readRangeKVPairsReturnedHistogram;

	// watch map operations
	Reference<ServerWatchMetadata> getWatchMetadata(KeyRef key) const;
	KeyRef setWatchMetadata(Reference<ServerWatchMetadata> metadata);
	void deleteWatchMetadata(KeyRef key);
	void clearWatchMetadata();

	std::vector<StorageServerShard> getStorageServerShards(KeyRangeRef range);
	std::shared_ptr<MoveInShard> getMoveInShard(const UID& dataMoveId,
	                                            const Version version,
	                                            const ConductBulkLoad conductBulkLoad);

	class CurrentRunningFetchKeys {
		std::unordered_map<UID, double> startTimeMap;
		std::unordered_map<UID, KeyRange> keyRangeMap;

		static const StringRef emptyString;
		static const KeyRangeRef emptyKeyRange;

	public:
		void recordStart(const UID id, const KeyRange& keyRange) {
			startTimeMap[id] = now();
			keyRangeMap[id] = keyRange;
		}

		void recordFinish(const UID id) {
			startTimeMap.erase(id);
			keyRangeMap.erase(id);
		}

		std::pair<double, KeyRange> longestTime() const {
			if (numRunning() == 0) {
				return { -1, emptyKeyRange };
			}

			const double currentTime = now();
			double longest = 0;
			UID UIDofLongest;
			for (const auto& kv : startTimeMap) {
				const double currentRunningTime = currentTime - kv.second;
				if (longest <= currentRunningTime) {
					longest = currentRunningTime;
					UIDofLongest = kv.first;
				}
			}
			if (buggify()) {
				UIDofLongest = deterministicRandom()->randomUniqueID();
			}
			auto it = keyRangeMap.find(UIDofLongest);
			if (it != keyRangeMap.end()) {
				return { longest, it->second };
			}
			return { -1, emptyKeyRange };
		}

		int numRunning() const { return startTimeMap.size(); }
	} currentRunningFetchKeys;

	Tag tag;
	std::vector<std::pair<Version, Tag>> history;
	std::vector<std::pair<Version, Tag>> allHistory;
	Version poppedAllAfter;
	std::map<Version, Arena>
	    freeable; // for each version, an Arena that must be held until that version is < oldestVersion
	Arena lastArena;
	double cpuUsage;
	double diskUsage;

	std::map<Version, Standalone<VerUpdateRef>> const& getMutationLog() const { return mutationLog; }
	std::map<Version, Standalone<VerUpdateRef>>& getMutableMutationLog() { return mutationLog; }
	VersionedData const& data() const { return versionedData; }
	VersionedData& mutableData() { return versionedData; }

	mutable double old_rate = 1.0;
	double currentRate() const {
		auto versionLag = version.get() - durableVersion.get();
		double res;
		if (versionLag >= SERVER_KNOBS->STORAGE_DURABILITY_LAG_HARD_MAX) {
			res = 0.0;
		} else if (versionLag > SERVER_KNOBS->STORAGE_DURABILITY_LAG_SOFT_MAX) {
			res =
			    1.0 -
			    (double(versionLag - SERVER_KNOBS->STORAGE_DURABILITY_LAG_SOFT_MAX) /
			     double(SERVER_KNOBS->STORAGE_DURABILITY_LAG_HARD_MAX - SERVER_KNOBS->STORAGE_DURABILITY_LAG_SOFT_MAX));
		} else {
			res = 1.0;
		}
		if (res != old_rate) {
			TraceEvent(SevDebug, "LocalRatekeeperChange", thisServerID)
			    .detail("Old", old_rate)
			    .detail("New", res)
			    .detail("NonDurableVersions", versionLag);
			old_rate = res;
		}
		return res;
	}

	void addMutationToMutationLogOrStorage(
	    Version ver,
	    MutationRef m); // Appends m to mutationLog@ver, or to storage if ver==invalidVersion

	// Update the byteSample, and write the updates to the mutation log@ver, or to storage if ver==invalidVersion
	void byteSampleApplyMutation(MutationRef const& m, Version ver);
	void byteSampleApplySet(KeyValueRef kv, Version ver);
	void byteSampleApplyClear(KeyRangeRef range, Version ver);

	void popVersion(Version v, bool popAllTags = false) {
		if (logSystem && !isTss()) {
			if (v > poppedAllAfter) {
				popAllTags = true;
				poppedAllAfter = std::numeric_limits<Version>::max();
			}

			std::vector<std::pair<Version, Tag>>* hist = &history;
			std::vector<std::pair<Version, Tag>> allHistoryCopy;
			if (popAllTags) {
				allHistoryCopy = allHistory;
				hist = &allHistoryCopy;
			}

			while (!hist->empty() && v > hist->back().first) {
				logSystem->pop(v, hist->back().second);
				hist->pop_back();
			}
			if (!hist->empty()) {
				logSystem->pop(v, hist->back().second);
			} else {
				logSystem->pop(v, tag);
			}
		}
	}

	Standalone<VerUpdateRef>& addVersionToMutationLog(Version v) {
		// return existing version...
		auto m = mutationLog.find(v);
		if (m != mutationLog.end())
			return m->second;

		// ...or create a new one
		auto& u = mutationLog[v];
		u.version = v;
		if (lastArena.getSize() >= 65536)
			lastArena = Arena(4096);
		u.arena() = lastArena;
		counters.bytesInput += VERSION_OVERHEAD;
		return u;
	}

	MutationRef addMutationToMutationLog(Standalone<VerUpdateRef>& mLV, MutationRef const& m) {
		byteSampleApplyMutation(m, mLV.version);
		counters.bytesInput += mvccStorageBytes(m);
		return mLV.push_back_deep(mLV.arena(), m);
	}

	void setTssPair(UID pairId) {
		tssPairID = Optional<UID>(pairId);

		// Set up tss fault injection here, only if we are in simulated mode and with fault injection.
		// With fault injection enabled, the tss will start acting normal for a bit, then after the specified delay
		// start behaving incorrectly.
		if (g_network->isSimulated() && !g_simulator->speedUpSimulation &&
		    fdbSimulationHasCapability(FDBSimulationCapability::StorageReplicaFaultInjection)) {
			tssFaultInjectTime = now() + deterministicRandom()->randomInt(60, 300);
			TraceEvent(SevWarnAlways, "TSSInjectFaultEnabled", thisServerID)
			    .detail("Mode", static_cast<int>(fdbSimulationPolicyState().tssMode))
			    .detail("At", tssFaultInjectTime.get());
		}
	}

	// If a TSS is "in quarantine", it means it has incorrect data. It is effectively in a "zombie" state where it
	// rejects all read requests and ignores all non-private mutations and data movements, but otherwise is still part
	// of the cluster. The purpose of this state is to "freeze" the TSS state after a mismatch so a human operator can
	// investigate, but preventing a new storage process from replacing the TSS on the worker. It will still get removed
	// from the cluster if it falls behind on the mutation stream, or if its tss pair gets removed and its tag is no
	// longer valid.
	bool isTSSInQuarantine() const { return tssPairID.present() && tssInQuarantine; }

	void startTssQuarantine() {
		if (!tssInQuarantine) {
			// persist quarantine so it's still quarantined if rebooted
			storage.makeTssQuarantineDurable();
		}
		tssInQuarantine = true;
	}

	StorageServerDisk storage;

	KeyRangeMap<Reference<ShardInfo>> shards;
	KeyRangeMap<SSBulkLoadMetadata> ssBulkLoadMetadataMap; // store the latest bulkload task on ranges
	uint64_t shardChangeCounter; // max( shards->changecounter )

	// newestAvailableVersion[k]
	//   == invalidVersion -> k is unavailable at all versions
	//   <= storageVersion -> k is unavailable at all versions (but might be read anyway from storage if we are in the
	//   process of committing makeShardDurable)
	//   == v              -> k is readable (from storage+versionedData) @ [storageVersion,v], and not being updated
	//   when version increases
	//   == latestVersion  -> k is readable (from storage+versionedData) @ [storageVersion,version.get()], and thus
	//   stays available when version increases
	CoalescedKeyRangeMap<Version> newestAvailableVersion;

	CoalescedKeyRangeMap<Version> newestDirtyVersion; // Similar to newestAvailableVersion, but includes (only) keys
	                                                  // that were only partly available (due to cancelled fetchKeys)

	// The following are in rough order from newest to oldest
	Version lastTLogVersion, lastVersionWithData, restoredVersion, prevVersion;
	NotifiedVersion version;
	NotifiedVersion desiredOldestVersion; // We can increase oldestVersion (and then durableVersion) to this version
	                                      // when the disk permits
	NotifiedVersion oldestVersion; // See also storageVersion()
	NotifiedVersion durableVersion; // At least this version will be readable from storage after a power failure
	// In the event of the disk corruption, sqlite and redwood will either not recover, recover to durableVersion
	// but be unable to read some data, or they could lose the last commit. If we lose the last commit, the storage
	// might not be able to peek from the tlog (depending on when it sent the last pop). So this version just keeps
	// track of the version we committed to the storage engine before we did commit durableVersion.
	Version storageMinRecoverVersion = 0;
	Version rebootAfterDurableVersion;
	int8_t primaryLocality;
	NotifiedVersion knownCommittedVersion;

	Deque<std::pair<Version, Version>> recoveryVersionSkips;
	int64_t versionLag; // An estimate for how many versions it takes for the data to move from the logs to this storage
	                    // server

	Optional<UID> sourceTLogID; // the tLog from which the latest batch of versions were fetched

	ProtocolVersion logProtocol;

	Reference<LogSystemConsumer> logSystem;
	Reference<IReplayPeekCursor> logCursor;

	// The version the cluster starts on. This value is not persisted and may
	// not be valid after a recovery.
	Version initialClusterVersion = 1;
	UID thisServerID;
	Optional<UID> tssPairID; // if this server is a tss, this is the id of its (ss) pair
	Optional<UID> ssPairID; // if this server is an ss, this is the id of its (tss) pair
	Optional<double> tssFaultInjectTime;
	bool tssInQuarantine;

	Key sk;
	Reference<AsyncVar<ServerDBInfo> const> db;
	Database cx;

	// counters must be declared before every member that can own an actor (actors, watchMap, …): cancelling those
	// actors runs CountedSection destructors that touch these counters, so counters must outlive them
	struct Counters : CommonStorageCounters {

		Counter allQueries, systemKeyQueries, getKeyQueries, getValueQueries, getRangeQueries, getRangeSystemKeyQueries,
		    getRangeStreamQueries, lowPriorityQueries, rowsQueried, watchQueries, emptyQueries;

		// How the watches counted by watchQueries ended. Exactly one is incremented per watch, so
		// watchQueries == triggeredWatches + timedOutWatches + erroredWatches + numWatches.
		Counter triggeredWatches, timedOutWatches, erroredWatches;

		// counters related to getMappedRange queries
		Counter getMappedRangeBytesQueried, finishedGetMappedRangeSecondaryQueries, getMappedRangeQueries,
		    finishedGetMappedRangeQueries;

		// Bytes pulled from TLogs, it counts the size of the key value pairs, e.g., key-value pair ("a", "b") is
		// counted as 2 Bytes.
		Counter logicalBytesInput;
		// Bytes pulled from TLogs for moving-in shards, it counts the mutations sent to the moving-in shard during
		// Fetching and Waiting phases.
		Counter logicalBytesMoveInOverhead;
		// Bytes committed to the underlying storage engine by SS, it counts the size of key value pairs.
		Counter kvCommitLogicalBytes;
		// Count of all clearRange operations to the storage engine.
		Counter kvClearRanges;
		// Count of all clearRange operations on a singlekeyRange(key delete) to the storage engine.
		Counter kvClearSingleKey;
		// ClearRange operations issued by FDB, instead of from users, e.g., ClearRange operations to remove a shard
		// from a storage server, as in removeDataRange().
		Counter kvSystemClearRanges;
		// Bytes of the mutations that have been removed from memory because they durable. The counting is same as
		// bytesInput, instead of the actual bytes taken in the storages, so that (bytesInput - bytesDurable) can
		// reflect the current memory footprint of MVCC.
		Counter bytesDurable;
		// Count of all fetchKey clearRange operations to the storage engine.
		Counter kvClearRangesInFetchKeys;

		Counter sampledBytesCleared;
		Counter atomicMutations;
		Counter updateBatches, updateVersions;
		Counter loops;
		Counter fetchWaitingMS, fetchWaitingCount, fetchExecutingMS, fetchExecutingCount;
		Counter readsRejected;
		Counter wrongShardServer;
		Counter fetchedVersions;
		Counter fetchesFromLogs;
		// The following counters measure how many of lookups in the getMappedRangeQueries are effective. "Miss"
		// means fallback if fallback is enabled, otherwise means failure (so that another layer could implement
		// fallback).
		Counter quickGetValueHit, quickGetValueMiss, quickGetKeyValuesHit, quickGetKeyValuesMiss;

		// The number of logical bytes returned from storage engine, in response to readRange operations.
		Counter kvScanBytes;
		// The number of logical bytes returned from storage engine, in response to readValue operations.
		Counter kvGetBytes;
		// The number of keys read from storage engine by eagerReads.
		Counter eagerReadsKeys;
		// The count of readValue operation to the storage engine.
		Counter kvGets;
		// The count of readValue operation to the storage engine.
		Counter kvScans;
		// The count of commit operation to the storage engine.
		Counter kvCommits;
		// The count of ChangeServerKeys actions.
		Counter changeServerKeysAssigned;
		Counter changeServerKeysUnassigned;

		// The count of 'set' inserted to pTree. The actual ptree.insert() number could be higher, because of the range
		// clear split, see metric pTreeClearSplits.
		Counter pTreeSets;
		// The count of clear range inserted to pTree
		Counter pTreeClears;
		// If set is within a range of clear, the clear is split. It's tracking the number of splits, the split could be
		// expensive.
		Counter pTreeClearSplits;

		ReadLatencySamples readLatencySamples;
		std::unique_ptr<LatencySample> updateLatencySample;
		LatencyBands readLatencyBands;
		std::unique_ptr<LatencySample> ingestDurationLatencySample;

		explicit Counters(StorageServer* self)
		  : CommonStorageCounters("StorageServer", self->thisServerID.toString(), &self->metrics),
		    allQueries("QueryQueue", cc), systemKeyQueries("SystemKeyQueries", cc), getKeyQueries("GetKeyQueries", cc),
		    getValueQueries("GetValueQueries", cc), getRangeQueries("GetRangeQueries", cc),
		    getRangeSystemKeyQueries("GetRangeSystemKeyQueries", cc),
		    getMappedRangeQueries("GetMappedRangeQueries", cc), getRangeStreamQueries("GetRangeStreamQueries", cc),
		    lowPriorityQueries("LowPriorityQueries", cc), rowsQueried("RowsQueried", cc),
		    watchQueries("WatchQueries", cc), triggeredWatches("TriggeredWatches", cc),
		    timedOutWatches("TimedOutWatches", cc), erroredWatches("ErroredWatches", cc),
		    emptyQueries("EmptyQueries", cc), logicalBytesInput("LogicalBytesInput", cc),
		    logicalBytesMoveInOverhead("LogicalBytesMoveInOverhead", cc),
		    kvCommitLogicalBytes("KVCommitLogicalBytes", cc), kvClearRanges("KVClearRanges", cc),
		    kvClearSingleKey("KVClearSingleKey", cc), kvSystemClearRanges("KVSystemClearRanges", cc),
		    bytesDurable("BytesDurable", cc), sampledBytesCleared("SampledBytesCleared", cc),
		    atomicMutations("AtomicMutations", cc), updateBatches("UpdateBatches", cc),
		    updateVersions("UpdateVersions", cc), loops("Loops", cc), fetchWaitingMS("FetchWaitingMS", cc),
		    fetchWaitingCount("FetchWaitingCount", cc), fetchExecutingMS("FetchExecutingMS", cc),
		    fetchExecutingCount("FetchExecutingCount", cc), readsRejected("ReadsRejected", cc),
		    wrongShardServer("WrongShardServer", cc), fetchedVersions("FetchedVersions", cc),
		    fetchesFromLogs("FetchesFromLogs", cc), quickGetValueHit("QuickGetValueHit", cc),
		    quickGetValueMiss("QuickGetValueMiss", cc), quickGetKeyValuesHit("QuickGetKeyValuesHit", cc),
		    quickGetKeyValuesMiss("QuickGetKeyValuesMiss", cc), kvScanBytes("KVScanBytes", cc),
		    kvGetBytes("KVGetBytes", cc), eagerReadsKeys("EagerReadsKeys", cc), kvGets("KVGets", cc),
		    kvScans("KVScans", cc), kvCommits("KVCommits", cc),
		    getMappedRangeBytesQueried("GetMappedRangeBytesQueried", cc),
		    finishedGetMappedRangeQueries("FinishedGetMappedRangeQueries", cc),
		    finishedGetMappedRangeSecondaryQueries("FinishedGetMappedRangeSecondaryQueries", cc),
		    pTreeSets("PTreeSets", cc), pTreeClears("PTreeClears", cc), pTreeClearSplits("PTreeClearSplits", cc),
		    changeServerKeysAssigned("ChangeServerKeysAssigned", cc),
		    changeServerKeysUnassigned("ChangeServerKeysUnassigned", cc),
		    kvClearRangesInFetchKeys("KvClearRangesInFetchKeys", cc), readLatencySamples(self->thisServerID),
		    updateLatencySample(std::make_unique<LatencySample>("UpdateLatencyMetrics",
		                                                        self->thisServerID,
		                                                        SERVER_KNOBS->LATENCY_METRICS_LOGGING_INTERVAL,
		                                                        SERVER_KNOBS->LATENCY_SKETCH_ACCURACY)),
		    readLatencyBands("ReadLatencyBands", self->thisServerID, SERVER_KNOBS->STORAGE_LOGGING_DELAY),
		    ingestDurationLatencySample(std::make_unique<LatencySample>("IngestDurationMetrics",
		                                                                self->thisServerID,
		                                                                SERVER_KNOBS->LATENCY_METRICS_LOGGING_INTERVAL,
		                                                                SERVER_KNOBS->LATENCY_SKETCH_ACCURACY)) {
			specialCounter(cc, "LastTLogVersion", [self]() { return self->lastTLogVersion; });
			specialCounter(cc, "Version", [self]() { return self->version.get(); });
			specialCounter(cc, "StorageVersion", [self]() { return self->storageVersion(); });
			specialCounter(cc, "DurableVersion", [self]() { return self->durableVersion.get(); });
			specialCounter(cc, "DesiredOldestVersion", [self]() { return self->desiredOldestVersion.get(); });
			specialCounter(cc, "VersionLag", [self]() { return self->versionLag; });
			specialCounter(cc, "LocalRate", [self] { return int64_t(self->currentRate() * 100); });

			specialCounter(
			    cc, "FetchKeysFetchActive", [self]() { return self->fetchKeysParallelismLock.activePermits(); });
			specialCounter(cc, "FetchKeysWaiting", [self]() { return self->fetchKeysParallelismLock.waiters(); });
			specialCounter(cc, "ServeFetchCheckpointActive", [self]() {
				return self->serveFetchCheckpointParallelismLock.activePermits();
			});
			specialCounter(cc, "ServeFetchCheckpointWaiting", [self]() {
				return self->serveFetchCheckpointParallelismLock.waiters();
			});
			specialCounter(cc, "ServeValidateStorageActive", [self]() {
				return self->serveAuditStorageParallelismLock.activePermits();
			});
			specialCounter(cc, "ServeValidateStorageWaiting", [self]() {
				return self->serveAuditStorageParallelismLock.waiters();
			});
			specialCounter(
			    cc, "ServerBulkDumpActive", [self]() { return self->serveBulkDumpParallelismLock.activePermits(); });
			specialCounter(
			    cc, "ServerBulkDumpWaiting", [self]() { return self->serveBulkDumpParallelismLock.waiters(); });
			specialCounter(cc, "QueryQueueMax", [self]() { return self->getAndResetMaxQueryQueueSize(); });
			specialCounter(cc, "ActiveWatches", [self]() { return self->numWatches; });
			specialCounter(cc, "WatchBytes", [self]() { return self->watchBytes; });
			specialCounter(cc, "KvstoreSizeTotal", [self]() { return std::get<0>(self->storage.getSize()); });
			specialCounter(cc, "KvstoreNodeTotal", [self]() { return std::get<1>(self->storage.getSize()); });
			specialCounter(cc, "KvstoreInlineKey", [self]() { return std::get<2>(self->storage.getSize()); });
		}
	} counters;

private:
	using WatchMapKey = Key;
	using WatchMapKeyHasher = boost::hash<WatchMapKey>;
	using WatchMapValue = Reference<ServerWatchMetadata>;
	using WatchMap_t = std::unordered_map<WatchMapKey, WatchMapValue, WatchMapKeyHasher>;
	WatchMap_t watchMap; // keep track of server watches

public:
	class GetValueQuery {
	public:
		GetValueQuery(GetValueRequest request, Counters& counters)
		  : request(std::move(request)), count(counters.allQueries, counters.finishedQueries) {}
		GetValueQuery(GetValueQuery&& other) : request(std::move(other.request)) { count = std::move(other.count); }

		GetValueRequest& getRequest() { return request; }

	private:
		GetValueRequest request;
		CountedSection count;
	};

	ActorCollection actors;

	CoalescedKeyRangeMap<bool, int64_t, KeyBytesMetric<int64_t>> byteSampleClears;
	AsyncVar<bool> byteSampleClearsTooLarge;
	Future<Void> byteSampleRecovery;
	Future<Void> durableInProgress;

	AsyncMap<Key, bool> watches;
	int64_t watchBytes;
	int64_t numWatches;
	AsyncVar<bool> noRecentUpdates;
	double lastUpdate;

	std::string folder;
	std::string checkpointFolder;
	std::string fetchedCheckpointFolder;
	std::string bulkDumpFolder;
	std::string bulkLoadFolder;
	std::string fetchKeysSstFolder;

	// defined only during splitMutations()/addMutation()
	UpdateEagerReadInfo* updateEagerReads;

	FlowLock durableVersionLock;
	FlowLock fetchKeysParallelismLock;
	int64_t fetchKeysBytesBudget;
	AsyncVar<bool> fetchKeysBudgetUsed;
	int64_t fetchKeysTotalCommitBytes;
	std::vector<Promise<FetchInjectionInfo*>> readyFetchKeys;

	ThroughputLimiter fetchKeysLimiter;

	FlowLock serveFetchCheckpointParallelismLock;

	std::unordered_map<UID, std::shared_ptr<MoveInShard>> moveInShards;

	Reference<PriorityMultiLock> ssLock;
	std::vector<int> readPriorityRanks;

	Future<PriorityMultiLock::Lock> getReadLock(const Optional<ReadOptions>& options) {
		int readType = (int)(options.present() ? options.get().type : ReadType::NORMAL);
		readType = std::clamp<int>(readType, 0, readPriorityRanks.size() - 1);
		return ssLock->lock(readPriorityRanks[readType]);
	}

	Optional<PriorityMultiLock::Releaser> tryGetReadLock(const Optional<ReadOptions>& options) {
		int readType = (int)(options.present() ? options.get().type : ReadType::NORMAL);
		readType = std::clamp<int>(readType, 0, readPriorityRanks.size() - 1);
		return ssLock->tryLock(readPriorityRanks[readType]);
	}

	FlowLock serveAuditStorageParallelismLock;

	// Serializes ValidateStorageServerShard audits against each other. They drive
	// shardAssignmentHistory / trackShardAssignmentMinVersion, single-instance state on this server
	// (startTrackShardAssignment() ASSERTs tracking is off), so two concurrent ssshard audits corrupt
	// each other's view of which ranges moved. Exclusion must not depend on
	// SERVE_AUDIT_STORAGE_PARALLELISM. Held only by ssshard audits; other types stay parallel.
	FlowLock ssShardAuditExclusionLock;

	// Shared by every concurrent audit task on this server. It must NOT be per-task: the knob is named
	// AUDIT_STORAGE_RATE_PER_SERVER_MAX, and a per-task limiter would multiply the allowance by
	// SERVE_AUDIT_STORAGE_PARALLELISM, against a server that is also serving reads.
	Reference<IRateControl> auditStorageRateLimiter;

	FlowLock serveBulkDumpParallelismLock;

	int64_t instanceID;

	Promise<Void> otherError;
	Promise<Void> coreStarted;
	bool shuttingDown;

	Promise<Void> registerInterfaceAcceptingRequests;
	Future<Void> interfaceRegistered;

	bool behind;
	bool versionBehind;

	bool debug_inApplyUpdate;
	double debug_lastValidateTime;

	int64_t lastBytesInputEBrake;
	Version lastDurableVersionEBrake;

	int maxQueryQueue;
	Deque<GetValueQuery> pendingDefaultGetValues;
	Deque<GetValueQuery> pendingLowPriorityGetValues;
	bool defaultGetValueDispatchScheduled = false;
	bool lowPriorityGetValueDispatchScheduled = false;
	int getAndResetMaxQueryQueueSize() {
		int val = maxQueryQueue;
		maxQueryQueue = 0;
		return val;
	}

	TransactionTagCounter transactionTagCounter;
	BusiestWriteTagContext busiestWriteTagContext;

	Optional<LatencyBandConfig> latencyBandConfig;

	// Bytes read from storage engine when a storage server starts.
	int64_t bytesRestored = 0;

	Reference<EventCacheHolder> storageServerSourceTLogIDEventHolder;

	std::shared_ptr<AccumulativeChecksumValidator> acsValidator = nullptr;

	std::shared_ptr<SSBulkLoadMetrics> bulkLoadMetrics = nullptr;

	StorageServer(IKeyValueStore* storage,
	              Reference<AsyncVar<ServerDBInfo> const> const& db,
	              StorageServerInterface const& ssi)
	  : shardAware(false), locality(ssi.locality),
	    tlogCursorReadsLatencyHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                            TLOG_CURSOR_READS_LATENCY_HISTOGRAM,
	                                                            Histogram::Unit::milliseconds)),
	    ssVersionLockLatencyHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                          SS_VERSION_LOCK_LATENCY_HISTOGRAM,
	                                                          Histogram::Unit::milliseconds)),
	    eagerReadsLatencyHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                       EAGER_READS_LATENCY_HISTOGRAM,
	                                                       Histogram::Unit::milliseconds)),
	    fetchKeysPTreeUpdatesLatencyHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                                  FETCH_KEYS_PTREE_UPDATES_LATENCY_HISTOGRAM,
	                                                                  Histogram::Unit::milliseconds)),
	    tLogMsgsPTreeUpdatesLatencyHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                                 TLOG_MSGS_PTREE_UPDATES_LATENCY_HISTOGRAM,
	                                                                 Histogram::Unit::milliseconds)),
	    storageUpdatesDurableLatencyHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                                  STORAGE_UPDATES_DURABLE_LATENCY_HISTOGRAM,
	                                                                  Histogram::Unit::milliseconds)),
	    storageCommitLatencyHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                          STORAGE_COMMIT_LATENCY_HISTOGRAM,
	                                                          Histogram::Unit::milliseconds)),
	    ssDurableVersionUpdateLatencyHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                                   SS_DURABLE_VERSION_UPDATE_LATENCY_HISTOGRAM,
	                                                                   Histogram::Unit::milliseconds)),
	    readRangeBytesReturnedHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                            SS_READ_RANGE_BYTES_RETURNED_HISTOGRAM,
	                                                            Histogram::Unit::bytes)),
	    readRangeBytesLimitHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                         SS_READ_RANGE_BYTES_LIMIT_HISTOGRAM,
	                                                         Histogram::Unit::bytes)),
	    readRangeKVPairsReturnedHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                              SS_READ_RANGE_KV_PAIRS_RETURNED_HISTOGRAM,
	                                                              Histogram::Unit::countLinear)),
	    tag(invalidTag), poppedAllAfter(std::numeric_limits<Version>::max()), cpuUsage(0.0), diskUsage(0.0),
	    storage(this, storage), shardChangeCounter(0), lastTLogVersion(0), lastVersionWithData(0), restoredVersion(0),
	    prevVersion(0), rebootAfterDurableVersion(std::numeric_limits<Version>::max()),
	    primaryLocality(tagLocalityInvalid), knownCommittedVersion(0), versionLag(0), logProtocol(0),
	    thisServerID(ssi.id()), tssInQuarantine(false), db(db), actors(false),
	    trackShardAssignmentMinVersion(invalidVersion), byteSampleClears(false, "\xff\xff\xff"_sr),
	    durableInProgress(Void()), watchBytes(0), numWatches(0), noRecentUpdates(false), lastUpdate(now()),
	    updateEagerReads(nullptr), fetchKeysParallelismLock(SERVER_KNOBS->FETCH_KEYS_PARALLELISM),
	    fetchKeysBytesBudget(SERVER_KNOBS->STORAGE_FETCH_BYTES), fetchKeysBudgetUsed(false),
	    fetchKeysTotalCommitBytes(0), fetchKeysLimiter(SERVER_KNOBS->STORAGE_FETCH_KEYS_RATE_LIMIT),
	    serveFetchCheckpointParallelismLock(SERVER_KNOBS->SERVE_FETCH_CHECKPOINT_PARALLELISM),
	    ssLock(makeReference<PriorityMultiLock>(SERVER_KNOBS->STORAGE_SERVER_READ_CONCURRENCY,
	                                            SERVER_KNOBS->STORAGESERVER_READ_PRIORITIES)),
	    serveAuditStorageParallelismLock(SERVER_KNOBS->SERVE_AUDIT_STORAGE_PARALLELISM), ssShardAuditExclusionLock(1),
	    auditStorageRateLimiter(makeReference<SpeedLimit>(SERVER_KNOBS->AUDIT_STORAGE_RATE_PER_SERVER_MAX, 1)),
	    serveBulkDumpParallelismLock(SERVER_KNOBS->SS_SERVE_BULKDUMP_PARALLELISM),
	    instanceID(deterministicRandom()->randomUniqueID().first()), shuttingDown(false), behind(false),
	    versionBehind(false), debug_inApplyUpdate(false), debug_lastValidateTime(0), lastBytesInputEBrake(0),
	    lastDurableVersionEBrake(0), maxQueryQueue(0),
	    transactionTagCounter(ssi.id(),
	                          /*maxTagsTracked=*/SERVER_KNOBS->SS_THROTTLE_TAGS_TRACKED,
	                          /*minRateTracked=*/SERVER_KNOBS->MIN_TAG_READ_PAGES_RATE *
	                              CLIENT_KNOBS->TAG_THROTTLING_PAGE_SIZE),
	    busiestWriteTagContext(ssi.id()), counters(this),
	    storageServerSourceTLogIDEventHolder(
	        makeReference<EventCacheHolder>(ssi.id().toString() + "/StorageServerSourceTLogID")),
	    acsValidator(CLIENT_KNOBS->ENABLE_MUTATION_CHECKSUM && CLIENT_KNOBS->ENABLE_ACCUMULATIVE_CHECKSUM &&
	                         !SERVER_KNOBS->ENABLE_VERSION_VECTOR && !SERVER_KNOBS->ENABLE_VERSION_VECTOR_TLOG_UNICAST
	                     ? std::make_shared<AccumulativeChecksumValidator>()
	                     : nullptr),
	    bulkLoadMetrics(std::make_shared<SSBulkLoadMetrics>()) {
		readPriorityRanks = parseStringToVector<int>(SERVER_KNOBS->STORAGESERVER_READTYPE_PRIORITY_MAP, ',');
		ASSERT(readPriorityRanks.size() > (int)ReadType::MAX);
		version.initMetric("StorageServer.Version"_sr, counters.cc.getId());
		oldestVersion.initMetric("StorageServer.OldestVersion"_sr, counters.cc.getId());
		durableVersion.initMetric("StorageServer.DurableVersion"_sr, counters.cc.getId());
		desiredOldestVersion.initMetric("StorageServer.DesiredOldestVersion"_sr, counters.cc.getId());

		newestAvailableVersion.insert(allKeys, invalidVersion);
		newestDirtyVersion.insert(allKeys, invalidVersion);
		if (storage->shardAware()) {
			addShard(ShardInfo::newShard(this, StorageServerShard::notAssigned(allKeys)));
		} else {
			addShard(ShardInfo::newNotAssigned(allKeys));
		}

		cx = openDBOnServer(db, TaskPriority::DefaultEndpoint, LockAware::True);

		this->storage.kvCommitLogicalBytes = &counters.kvCommitLogicalBytes;
		this->storage.kvClearRanges = &counters.kvClearRanges;
		this->storage.kvClearSingleKey = &counters.kvClearSingleKey;
		this->storage.kvGets = &counters.kvGets;
		this->storage.kvScans = &counters.kvScans;
		this->storage.kvCommits = &counters.kvCommits;
	}

	//~StorageServer() { fclose(log); }

	// Puts the given shard into shards.  The caller is responsible for adding shards
	//   for all ranges in shards.getAffectedRangesAfterInsertion(newShard->keys)), because these
	//   shards are invalidated by the call.
	void addShard(ShardInfo* newShard) {
		ASSERT(!newShard->range().empty());
		newShard->setChangeCounter(++shardChangeCounter);
		// TraceEvent("AddShard", this->thisServerID).detail("KeyBegin", newShard->keys.begin).detail("KeyEnd", newShard->keys.end).detail("State",newShard->isReadable() ? "Readable" : newShard->notAssigned() ? "NotAssigned" : "Adding").detail("Version", this->version.get());
		/*auto affected = shards.getAffectedRangesAfterInsertion( newShard->keys, Reference<ShardInfo>() );
		for(auto i = affected.begin(); i != affected.end(); ++i)
		    shards.insert( *i, Reference<ShardInfo>() );*/

		if (shardAware && newShard->notAssigned()) {
			auto sh = shards.intersectingRanges(newShard->range());
			for (auto it = sh.begin(); it != sh.end(); ++it) {
				if (it->value().isValid() && !it->value()->notAssigned()) {
					TraceEvent(SevVerbose, "StorageServerAddShardClear")
					    .detail("NewShardRange", newShard->range())
					    .detail("Range", it->value()->range())
					    .detail("ShardID", format("%016llx", it->value()->getShardId()))
					    .detail("NewShardID", format("%016llx", newShard->getDesiredShardId()))
					    .detail("NewShardActualID", format("%016llx", newShard->getShardId()));
				}
			}
		}

		Reference<ShardInfo> rShard(newShard);
		shards.insert(newShard->range(), rShard);
	}
	void addMutation(Version version,
	                 bool fromFetch,
	                 MutationRef const& mutation,
	                 KeyRangeRef const& shard,
	                 UpdateEagerReadInfo* eagerReads);
	void setInitialVersion(Version ver) {
		version = ver;
		desiredOldestVersion = ver;
		oldestVersion = ver;
		durableVersion = ver;
		storageMinRecoverVersion = ver;
		lastVersionWithData = ver;
		restoredVersion = ver;

		mutableData().createNewVersion(ver);
		mutableData().forgetVersionsBefore(ver);
	}

	bool isTss() const { return tssPairID.present(); }

	bool isSSWithTSSPair() const { return ssPairID.present(); }

	void setSSWithTssPair(UID idOfTSS) { ssPairID = Optional<UID>(idOfTSS); }

	void clearSSWithTssPair() { ssPairID = Optional<UID>(); }

	// This is the maximum version that might be read from storage (the minimum version is durableVersion)
	Version storageVersion() const { return oldestVersion.get(); }

	bool isReadable(KeyRangeRef const& keys) const override {
		auto sh = shards.intersectingRanges(keys);
		for (auto i = sh.begin(); i != sh.end(); ++i)
			if (!i->value()->isReadable())
				return false;
		return true;
	}

	void checkChangeCounter(uint64_t oldShardChangeCounter, KeyRef const& key) {
		if (oldShardChangeCounter != shardChangeCounter && shards[key]->getChangeCounter() > oldShardChangeCounter) {
			CODE_PROBE(true, "shard change during getValueQ");
			throw wrong_shard_server();
		}
	}

	void checkChangeCounter(uint64_t oldShardChangeCounter, KeyRangeRef const& keys) {
		if (oldShardChangeCounter != shardChangeCounter) {
			auto sh = shards.intersectingRanges(keys);
			for (auto i = sh.begin(); i != sh.end(); ++i) {
				if (i->value()->getChangeCounter() > oldShardChangeCounter) {
					CODE_PROBE(true, "shard change during range operation");
					throw wrong_shard_server();
				}
			}
		}
	}

	Counter::Value queueSize() const { return counters.bytesInput.getValue() - counters.bytesDurable.getValue(); }

	// penalty used by loadBalance() to balance requests among SSes. We prefer SS with less write queue size.
	double getPenalty() const override {
		double localRate = currentRate();
		return std::max(std::max(1.0,
		                         (queueSize() - (SERVER_KNOBS->TARGET_BYTES_PER_STORAGE_SERVER -
		                                         2.0 * SERVER_KNOBS->SPRING_BYTES_STORAGE_SERVER)) /
		                             SERVER_KNOBS->SPRING_BYTES_STORAGE_SERVER),
		                (localRate < 1e-6 ? 1e6 : 1.0 / localRate));
	}

	// Normally the storage server prefers to serve read requests over making mutations
	// durable to disk. However, when the storage server falls to far behind on
	// making mutations durable, this function will change the priority to prefer writes.
	bool useLowPriorityRead() const {
		return (version.get() - durableVersion.get() > SERVER_KNOBS->LOW_PRIORITY_DURABILITY_LAG) ||
		       (queueSize() > SERVER_KNOBS->LOW_PRIORITY_STORAGE_QUEUE_BYTES);
	}

	Future<Void> getQueryDelay() {
		if (useLowPriorityRead()) {
			++counters.lowPriorityQueries;
			return delay(0, TaskPriority::LowPriorityRead);
		}
		return delay(0, TaskPriority::DefaultEndpoint);
	}

	template <class Reply>
	using isLoadBalancedReply = std::is_base_of<LoadBalancedReply, Reply>;

	template <class Reply>
	    requires(isLoadBalancedReply<Reply>::value)
	void sendErrorWithPenalty(const ReplyPromise<Reply>& promise, const Error& err, double penalty) {
		if (err.code() == error_code_wrong_shard_server) {
			++counters.wrongShardServer;
		}
		Reply reply;
		reply.error = err;
		reply.penalty = penalty;
		promise.send(reply);
	}

	template <class Reply>
	    requires(!isLoadBalancedReply<Reply>::value)
	void sendErrorWithPenalty(const ReplyPromise<Reply>& promise, const Error& err, double) {
		if (err.code() == error_code_wrong_shard_server) {
			++counters.wrongShardServer;
		}
		promise.sendError(err);
	}

	template <class Request>
	bool shouldRead(const Request& request) {
		auto rate = currentRate();
		if (isTSSInQuarantine() || (rate < SERVER_KNOBS->STORAGE_DURABILITY_LAG_REJECT_THRESHOLD &&
		                            deterministicRandom()->random01() >
		                                std::max(SERVER_KNOBS->STORAGE_DURABILITY_LAG_MIN_RATE,
		                                         rate / SERVER_KNOBS->STORAGE_DURABILITY_LAG_REJECT_THRESHOLD))) {
			sendErrorWithPenalty(request.reply, server_overloaded(), getPenalty());
			++counters.readsRejected;
			return false;
		}
		return true;
	}

	template <class Request, class HandleFunction>
	Future<Void> readGuard(const Request& request, const HandleFunction& fun) {
		bool read = shouldRead(request);
		if (!read) {
			return Void();
		}
		return fun(this, request);
	}

	void getSplitPoints(SplitRangeRequest const& req) override {
		try {
			metrics.getSplitPoints(req, {});
		} catch (Error& e) {
			req.reply.sendError(e);
		}
	}

	void maybeInjectTargetedRestart(Version v) {
		// inject an SS restart at most once per test
		if (g_network->isSimulated() && !g_simulator->speedUpSimulation &&
		    now() > fdbSimulationPolicyState().injectTargetedSSRestartTime &&
		    rebootAfterDurableVersion == std::numeric_limits<Version>::max()) {
			CODE_PROBE(true, "Injecting SS targeted restart", probe::decoration::rare);
			TraceEvent("SimSSInjectTargetedRestart", thisServerID).detail("Version", v);
			rebootAfterDurableVersion = v;
			fdbSimulationPolicyState().injectTargetedSSRestartTime = std::numeric_limits<double>::max();
		}
	}

	bool maybeInjectDelay() {
		if (g_network->isSimulated() && !g_simulator->speedUpSimulation &&
		    now() > fdbSimulationPolicyState().injectSSDelayTime) {
			CODE_PROBE(true, "Injecting SS targeted delay", probe::decoration::rare);
			TraceEvent("SimSSInjectDelay", thisServerID).log();
			fdbSimulationPolicyState().injectSSDelayTime = std::numeric_limits<double>::max();
			return true;
		}
		return false;
	}

	Future<Void> waitMetricsForReal(const WaitMetricsRequest& req) override;

	void addActor(Future<Void> future) override { actors.add(future); }

	void getStorageMetrics(const GetStorageMetricsRequest& req) override {
		StorageBytes sb = storage.getStorageBytes();
		metrics.getStorageMetrics(req,
		                          sb,
		                          counters.bytesInput.getRate(),
		                          versionLag,
		                          lastUpdate,
		                          counters.bytesDurable.getValue(),
		                          counters.bytesInput.getValue(),
		                          bulkLoadMetrics->getOngoingTasks());
	}

	void getSplitMetrics(const SplitMetricsRequest& req) override { this->metrics.splitMetrics(req); }

	void getHotRangeMetrics(const ReadHotSubRangeRequest& req) override { this->metrics.getReadHotRanges(req); }

	int64_t getHotShardsMetrics(const KeyRange& range) override { return this->metrics.getHotShards(range); }

	// Used for recording shard assignment history for auditStorage
	std::vector<std::pair<Version, KeyRange>> shardAssignmentHistory;
	Version trackShardAssignmentMinVersion; // == invalidVersion means tracking stopped

	std::string printShardAssignmentHistory() {
		std::string toPrint = "";
		for (const auto& [version, range] : shardAssignmentHistory) {
			toPrint = toPrint + std::to_string(version) + " ";
		}
		return toPrint;
	}

	void startTrackShardAssignment(Version startVersion) {
		ASSERT(startVersion != invalidVersion);
		ASSERT(trackShardAssignmentMinVersion == invalidVersion);
		trackShardAssignmentMinVersion = startVersion;
		return;
	}

	void stopTrackShardAssignment() { trackShardAssignmentMinVersion = invalidVersion; }

	std::vector<std::pair<Version, KeyRangeRef>> getShardAssignmentHistory(Version early, Version later) {
		std::vector<std::pair<Version, KeyRangeRef>> res;
		for (const auto& shardAssignment : shardAssignmentHistory) {
			if (shardAssignment.first >= early && shardAssignment.first <= later) {
				TraceEvent(SevVerbose, "ShardAssignmentHistoryGetOne", thisServerID)
				    .detail("Keys", shardAssignment.second)
				    .detail("Version", shardAssignment.first);
				res.push_back(shardAssignment);
			} else {
				TraceEvent(SevVerbose, "ShardAssignmentHistoryGetSkip", thisServerID)
				    .detail("Keys", shardAssignment.second)
				    .detail("Version", shardAssignment.first)
				    .detail("EarlyVersion", early)
				    .detail("LaterVersion", later);
			}
		}
		TraceEvent(SevVerbose, "ShardAssignmentHistoryGetDone", thisServerID)
		    .detail("EarlyVersion", early)
		    .detail("LaterVersion", later)
		    .detail("HistoryTotalSize", shardAssignmentHistory.size())
		    .detail("HistoryTotal", printShardAssignmentHistory());
		return res;
	}
};

const StringRef StorageServer::CurrentRunningFetchKeys::emptyString = ""_sr;
const KeyRangeRef StorageServer::CurrentRunningFetchKeys::emptyKeyRange =
    KeyRangeRef(StorageServer::CurrentRunningFetchKeys::emptyString,
                StorageServer::CurrentRunningFetchKeys::emptyString);

// If and only if key:=value is in (storage+versionedData),    // NOT ACTUALLY: and key < allKeys.end,
//   and H(key) < |key+value|/bytesPerSample,
//     let sampledSize = max(|key+value|,bytesPerSample)
//     persistByteSampleKeys.begin()+key := sampledSize is in storage
//     (key,sampledSize) is in byteSample

// So P(key is sampled) * sampledSize == |key+value|

void StorageServer::byteSampleApplyMutation(MutationRef const& m, Version ver) {
	if (m.type == MutationRef::ClearRange)
		byteSampleApplyClear(KeyRangeRef(m.param1, m.param2), ver);
	else if (m.type == MutationRef::SetValue)
		byteSampleApplySet(KeyValueRef(m.param1, m.param2), ver);
	else
		ASSERT(false); // Mutation of unknown type modifying byte sample
}

// watchMap Operations
Reference<ServerWatchMetadata> StorageServer::getWatchMetadata(KeyRef key) const {
	const WatchMapKey mapKey(key);
	const auto it = watchMap.find(mapKey);
	if (it == watchMap.end())
		return Reference<ServerWatchMetadata>();
	return it->second;
}

KeyRef StorageServer::setWatchMetadata(Reference<ServerWatchMetadata> metadata) {
	KeyRef keyRef = metadata->key.contents();
	watchMap[keyRef] = metadata;
	return keyRef;
}

void StorageServer::deleteWatchMetadata(KeyRef key) {
	const WatchMapKey mapKey(key);
	watchMap.erase(mapKey);
}

void StorageServer::clearWatchMetadata() {
	watchMap.clear();
}

#ifndef __INTEL_COMPILER
#pragma endregion
#endif

/////////////////////////////////// Validation ///////////////////////////////////////
#ifndef __INTEL_COMPILER
#pragma region Validation
#endif
bool validateRange(StorageServer::VersionedData::ViewAtVersion const& view,
                   KeyRangeRef range,
                   Version version,
                   UID id,
                   Version minInsertVersion) {
	// * Nonoverlapping: No clear overlaps a set or another clear, or adjoins another clear.
	// * Old mutations are erased: All items in versionedData.atLatest() have insertVersion() > durableVersion()

	//TraceEvent("ValidateRange", id).detail("KeyBegin", range.begin).detail("KeyEnd", range.end).detail("Version", version);
	KeyRef k;
	bool ok = true;
	bool kIsClear = false;
	auto i = view.lower_bound(range.begin);
	if (i != view.begin())
		--i;
	for (; i != view.end() && i.key() < range.end; ++i) {
		ASSERT(i.insertVersion() > minInsertVersion);
		if (kIsClear && i->isClearTo() ? i.key() <= k : i.key() < k) {
			TraceEvent(SevError, "InvalidRange", id)
			    .detail("Key1", k)
			    .detail("Key2", i.key())
			    .detail("Version", version);
			ok = false;
		}
		// ASSERT( i.key() >= k );
		kIsClear = i->isClearTo();
		k = kIsClear ? i->getEndKey() : i.key();
	}
	return ok;
}

void validate(StorageServer* data, bool force = false) {
	try {
		if (!data->shuttingDown && (force || (EXPENSIVE_VALIDATION))) {
			data->newestAvailableVersion.validateCoalesced();
			data->newestDirtyVersion.validateCoalesced();

			for (auto s = data->shards.ranges().begin(); s != data->shards.ranges().end(); ++s) {
				TraceEvent(SevVerbose, "ValidateShard", data->thisServerID)
				    .detail("Range", s->range())
				    .detail("ShardID", format("%016llx", s->value()->getShardId()))
				    .detail("DesiredShardID", format("%016llx", s->value()->getDesiredShardId()))
				    .detail("ShardRange", s->value()->range())
				    .detail("ShardState", s->value()->debugDescribeState())
				    .log();
				ASSERT(s->value()->range() == s->range());
				ASSERT(!s->value()->range().empty());
				if (data->shardAware) {
					s->value()->validate();
				}
			}

			for (auto s = data->shards.ranges().begin(); s != data->shards.ranges().end(); ++s) {
				if (s->value()->isReadable()) {
					auto ar = data->newestAvailableVersion.intersectingRanges(s->range());
					for (auto a = ar.begin(); a != ar.end(); ++a) {
						TraceEvent(SevVerbose, "ValidateShardReadable", data->thisServerID)
						    .detail("Range", s->range())
						    .detail("ShardRange", s->value()->range())
						    .detail("ShardState", s->value()->debugDescribeState())
						    .detail("AvailableRange", a->range())
						    .detail("AvailableVersion", a->value())
						    .log();
						ASSERT(a->value() == latestVersion);
					}
				}
			}

			// * versionedData contains versions [storageVersion(), version.get()].  It might also contain version
			// (version.get()+1), in which changeDurableVersion may be deleting ghosts, and/or it might
			//      contain later versions if applyUpdate is on the stack.
			ASSERT(data->data().getOldestVersion() == data->storageVersion());
			ASSERT(data->data().getLatestVersion() == data->version.get() ||
			       data->data().getLatestVersion() == data->version.get() + 1 ||
			       (data->debug_inApplyUpdate && data->data().getLatestVersion() > data->version.get()));

			auto latest = data->data().atLatest();

			// * Old shards are erased: versionedData.atLatest() has entries (sets or clear *begins*) only for keys in
			// readable or adding,transferred shards.
			for (auto s = data->shards.ranges().begin(); s != data->shards.ranges().end(); ++s) {
				ShardInfo* shard = s->value().getPtr();
				if (!shard->isInVersionedData()) {
					auto beginNext = latest.lower_bound(s->begin());
					auto endNext = latest.lower_bound(s->end());
					if (beginNext != endNext) {
						TraceEvent(SevError, "VF", data->thisServerID)
						    .detail("LastValidTime", data->debug_lastValidateTime)
						    .detail("KeyBegin", s->begin())
						    .detail("KeyEnd", s->end())
						    .detail("DbgState", shard->debugDescribeState())
						    .detail("FirstKey", beginNext.key())
						    .detail("LastKey", endNext != latest.end() ? endNext.key() : "End"_sr)
						    .detail("FirstInsertV", beginNext.insertVersion())
						    .detail("LastInsertV", endNext != latest.end() ? endNext.insertVersion() : invalidVersion);
					}
					ASSERT(beginNext == endNext);
				}

				if (shard->assigned() && data->shardAware) {
					TraceEvent(SevVerbose, "ValidateAssignedShard", data->thisServerID)
					    .detail("Range", shard->range())
					    .detailf("ShardID", "%016llx", shard->getShardId())
					    .detailf("DesiredShardID", "%016llx", shard->getDesiredShardId())
					    .detail("State", shard->debugDescribeState());
					ASSERT(shard->getShardId() != 0UL && shard->getDesiredShardId() != 0UL);
				}
			}

			latest.validate();
			validateRange(latest, allKeys, data->version.get(), data->thisServerID, data->durableVersion.get());

			data->debug_lastValidateTime = now();
		}
	} catch (...) {
		TraceEvent(SevError, "ValidationFailure", data->thisServerID)
		    .detail("LastValidTime", data->debug_lastValidateTime);
		throw;
	}
}
#ifndef __INTEL_COMPILER
#pragma endregion
#endif

void updateProcessStats(StorageServer* self) {
	if (g_network->isSimulated()) {
		// diskUsage and cpuUsage are not relevant in the simulator,
		// and relying on the actual values could break seed determinism
		self->cpuUsage = 100.0;
		self->diskUsage = 100.0;
		return;
	}

	SystemStatistics sysStats = getSystemStatistics();
	if (sysStats.initialized) {
		self->cpuUsage = 100 * sysStats.processCPUSeconds / sysStats.elapsed;
		self->diskUsage = 100 * std::max(0.0, (sysStats.elapsed - sysStats.processDiskIdleSeconds) / sysStats.elapsed);
	}
}

///////////////////////////////////// Queries /////////////////////////////////
#ifndef __INTEL_COMPILER
#pragma region Queries
#endif

Future<Version> waitForVersionActor(StorageServer* data, Version version, SpanContext spanContext) {
	Span span("SS:WaitForVersion"_loc, spanContext);
	auto res = co_await timeout(data->version.whenAtLeast(version), SERVER_KNOBS->FUTURE_VERSION_DELAY);
	if (res.present()) {
		// FIXME: A bunch of these can block with or without the following delay 0.
		// wait( delay(0) );  // don't do a whole bunch of these at once
		if (version < data->oldestVersion.get()) {
			throw transaction_too_old(); // just in case
		}
		co_return version;
	} else {
		if (deterministicRandom()->random01() < 0.001) {
			TraceEvent(SevWarn, "ShardServerFutureVersion1000x", data->thisServerID)
			    .detail("Version", version)
			    .detail("MyVersion", data->version.get())
			    .detail("ServerID", data->thisServerID);
		}
		throw future_version();
	}
}

// Find the latest commit version of the given tag.
Version getLatestCommitVersion(VersionVector& ssLatestCommitVersions, Tag& tag) {
	Version commitVersion =
	    ssLatestCommitVersions.hasVersion(tag) ? ssLatestCommitVersions.getVersion(tag) : invalidVersion;
	return commitVersion;
}

// Returns only successful, immediately readable versions so the common read path can avoid allocating a
// Future<Version>.
Optional<Version> tryGetReadyReadVersion(Version currentVersion,
                                         Version oldestVersion,
                                         Version commitVersion,
                                         Version readVersion) {
	ASSERT(commitVersion == invalidVersion || commitVersion < readVersion);

	if (readVersion == latestVersion) {
		readVersion = std::max(Version(1), currentVersion);
	}
	if (readVersion < oldestVersion || readVersion <= 0) {
		return {};
	}
	if (commitVersion == invalidVersion) {
		return readVersion <= currentVersion ? Optional<Version>(readVersion) : Optional<Version>();
	}
	if (commitVersion < oldestVersion) {
		return currentVersion < readVersion ? currentVersion : readVersion;
	}
	return commitVersion <= currentVersion ? Optional<Version>(commitVersion) : Optional<Version>();
}

TEST_CASE("/fdbserver/storageserver/tryGetReadyReadVersion") {
	const Version currentVersion = 100;
	const Version oldestVersion = 90;

	ASSERT(tryGetReadyReadVersion(currentVersion, oldestVersion, invalidVersion, 95) == Optional<Version>(95));
	ASSERT(tryGetReadyReadVersion(currentVersion, oldestVersion, invalidVersion, latestVersion) ==
	       Optional<Version>(currentVersion));
	ASSERT(!tryGetReadyReadVersion(currentVersion, oldestVersion, invalidVersion, 89).present());
	ASSERT(!tryGetReadyReadVersion(currentVersion, oldestVersion, invalidVersion, 0).present());
	ASSERT(!tryGetReadyReadVersion(currentVersion, oldestVersion, invalidVersion, 101).present());

	ASSERT(tryGetReadyReadVersion(currentVersion, oldestVersion, 80, 99) == Optional<Version>(99));
	ASSERT(tryGetReadyReadVersion(currentVersion, oldestVersion, 80, 110) == Optional<Version>(currentVersion));
	ASSERT(tryGetReadyReadVersion(currentVersion, oldestVersion, 95, 110) == Optional<Version>(95));
	ASSERT(!tryGetReadyReadVersion(currentVersion, oldestVersion, 105, 110).present());
	return Void();
}

Future<Version> waitForVersion(StorageServer* data, Version version, SpanContext spanContext) {
	if (version == latestVersion) {
		version = std::max(Version(1), data->version.get());
	}

	if (version < data->oldestVersion.get() || version <= 0) {
		// TraceEvent(SevDebug, "WFVThrow", data->thisServerID).detail("Version", version).detail("OldestVersion", data->oldestVersion.get());
		return transaction_too_old();
	} else if (version <= data->version.get()) {
		return version;
	}

	if ((data->behind || data->versionBehind) && version > data->version.get()) {
		return process_behind();
	}

	if (deterministicRandom()->random01() < 0.001) {
		TraceEvent("WaitForVersion1000x").log();
	}
	return waitForVersionActor(data, version, spanContext);
}

Future<Version> waitForVersion(StorageServer* data,
                               Version commitVersion,
                               Version readVersion,
                               SpanContext spanContext) {
	ASSERT(commitVersion == invalidVersion || commitVersion < readVersion);

	if (commitVersion == invalidVersion) {
		return waitForVersion(data, readVersion, spanContext);
	}

	if (readVersion == latestVersion) {
		readVersion = std::max(Version(1), data->version.get());
	}

	if (readVersion < data->oldestVersion.get() || readVersion <= 0) {
		return transaction_too_old();
	} else {
		// It is correct to read any version between [commitVersion, readVersion],
		// because version vector guarantees no mutations between them.
		if (commitVersion < data->oldestVersion.get()) {
			if (data->version.get() < readVersion) {
				// Majority of the case, try using higher version to avoid
				// transaction_too_old error when oldestVersion advances.
				// BTW, any version in the range [oldestVersion, data->version.get()] is valid in this case.
				return data->version.get();
			} else {
				ASSERT(readVersion >= data->oldestVersion.get());
				return readVersion;
			}
		} else if (commitVersion <= data->version.get()) {
			return commitVersion;
		}
	}

	if ((data->behind || data->versionBehind) && commitVersion > data->version.get()) {
		return process_behind();
	}

	if (deterministicRandom()->random01() < 0.001) {
		TraceEvent("WaitForVersion1000x");
	}
	return waitForVersionActor(data, std::max(commitVersion, data->oldestVersion.get()), spanContext);
}

Future<Version> waitForVersionNoTooOld(StorageServer* data, Version version) {
	// This could become an Actor transparently, but for now it just does the lookup
	if (version == latestVersion)
		version = std::max(Version(1), data->version.get());
	if (version <= data->version.get())
		co_return version;
	auto res = co_await timeout(data->version.whenAtLeast(version), SERVER_KNOBS->FUTURE_VERSION_DELAY);
	if (res.present()) {
		co_return version;
	} else {
		if (deterministicRandom()->random01() < 0.001) {
			TraceEvent(SevWarn, "ShardServerFutureVersion1000x", data->thisServerID)
			    .detail("Version", version)
			    .detail("MyVersion", data->version.get())
			    .detail("ServerID", data->thisServerID);
		}
		throw future_version();
	}
}

std::vector<StorageServerShard> StorageServer::getStorageServerShards(KeyRangeRef range) {
	std::vector<StorageServerShard> res;
	for (auto t : this->shards.intersectingRanges(range)) {
		res.push_back(t.value()->toStorageServerShard());
	}
	return res;
}

static Error dataMoveConflictError(const bool isTss) {
	if (isTss && g_network->isSimulated()) {
		// TSS data move conflicts can happen in both sim and prod, but in sim,
		// the sev40s cause failures of Joshua tests. We have been using please_reboot
		// as means to avoid sev40s, but semantically this is undesired because rebooting
		// will not fix/heal the TSS.
		// TODO: think of a proper TSS move conflict error that does not trigger
		// reboot but also avoids sev40. And throw that error regardless of sim or prod.
		return please_reboot();
	}
	return data_move_conflict();
}

std::shared_ptr<MoveInShard> StorageServer::getMoveInShard(const UID& dataMoveId,
                                                           const Version version,
                                                           const ConductBulkLoad conductBulkLoad) {
	for (auto& [id, moveInShard] : this->moveInShards) {
		if (moveInShard->dataMoveId() == dataMoveId && moveInShard->meta->createVersion == version) {
			return moveInShard;
		}
	}

	const UID id = deterministicRandom()->randomUniqueID();
	std::shared_ptr<MoveInShard> shard = std::make_shared<MoveInShard>(this, id, dataMoveId, version, conductBulkLoad);
	auto [it, inserted] = this->moveInShards.emplace(id, shard);
	ASSERT(inserted);
	TraceEvent(SevDebug, "SSNewMoveInShard", this->thisServerID)
	    .detail("MoveInShard", shard->toString())
	    .detail("ConductBulkLoad", conductBulkLoad);
	return shard;
}

void beginGetValueQ(StorageServer* data, const GetValueRequest& req) {
	++data->counters.getValueQueries;
	if (req.key.startsWith(systemKeys.begin)) {
		++data->counters.systemKeyQueries;
	}
	data->maxQueryQueue = std::max<int>(
	    data->maxQueryQueue, data->counters.allQueries.getValue() - data->counters.finishedQueries.getValue());
}

template <class Iterator>
int getValueReadPath(Iterator&& item, KeyRef key) {
	if (item && item->isValue() && item.key() == key) {
		return 1;
	}
	if (item && item->isClearTo() && item->getEndKey() > key) {
		return 0;
	}
	return 2;
}

TEST_CASE("/fdbserver/storageserver/getValueReadPath") {
	struct Entry {
		bool value;
		bool clear;
		KeyRef end;
		bool isValue() const { return value; }
		bool isClearTo() const { return clear; }
		KeyRef getEndKey() const { return end; }
	};
	struct Iterator {
		const Entry* entry;
		KeyRef itemKey;
		explicit operator bool() const { return entry != nullptr; }
		const Entry* operator->() const { return entry; }
		KeyRef key() const { return itemKey; }
	};

	const Entry value{ true, false, StringRef() };
	const Entry coveringClear{ false, true, "z"_sr };
	const Entry expiredClear{ false, true, "m"_sr };
	ASSERT_EQ(getValueReadPath(Iterator{ nullptr, StringRef() }, "m"_sr), 2);
	ASSERT_EQ(getValueReadPath(Iterator{ &value, "m"_sr }, "m"_sr), 1);
	ASSERT_EQ(getValueReadPath(Iterator{ &value, "a"_sr }, "m"_sr), 2);
	ASSERT_EQ(getValueReadPath(Iterator{ &coveringClear, "a"_sr }, "m"_sr), 0);
	ASSERT_EQ(getValueReadPath(Iterator{ &expiredClear, "a"_sr }, "m"_sr), 2);
	return Void();
}

int64_t replyGetValueQ(StorageServer* data, GetValueRequest& req, Version version, int path, Optional<Value>& value) {
	DEBUG_MUTATION("ShardGetValue",
	               version,
	               MutationRef(MutationRef::DebugKey, req.key, value.present() ? value.get() : "<null>"_sr),
	               data->thisServerID);
	DEBUG_MUTATION("ShardGetPath",
	               version,
	               MutationRef(MutationRef::DebugKey,
	                           req.key,
	                           path == 0   ? "0"_sr
	                           : path == 1 ? "1"_sr
	                                       : "2"_sr),
	               data->thisServerID);

	int64_t resultSize = 0;
	if (value.present()) {
		++data->counters.rowsQueried;
		resultSize = value.get().size();
		data->counters.bytesQueried += resultSize;
	} else {
		++data->counters.emptyQueries;
	}

	if (SERVER_KNOBS->READ_SAMPLING_ENABLED) {
		int64_t bytesReadPerKSecond =
		    value.present() ? std::max((int64_t)(req.key.size() + value.get().size()), SERVER_KNOBS->EMPTY_READ_PENALTY)
		                    : SERVER_KNOBS->EMPTY_READ_PENALTY;
		data->metrics.notifyBytesReadPerKSecond(req.key, bytesReadPerKSecond);
	}

	if (req.options.present() && req.options.get().debugID.present()) {
		g_traceBatch.addEvent("GetValueDebug",
		                      req.options.get().debugID.get().first(),
		                      "getValueQ.AfterRead",
		                      req.spanContext.traceID,
		                      req.spanContext.spanID); //.detail("TaskID", g_network->getCurrentTask());
	}

	GetValueReply reply(std::move(value), /*cached=*/false);
	reply.penalty = data->getPenalty();
	req.reply.send(std::move(reply));
	return resultSize;
}

void finishGetValueQ(StorageServer* data, const GetValueRequest& req, int64_t resultSize) {
	// Key size is not included in "BytesQueried", but still contributes to cost.
	data->transactionTagCounter.addRequest(req.tags, req.key.size() + resultSize);

	double duration = g_network->timer() - req.requestTime();
	Optional<ReadType> readType = trackedReadType(req);
	data->counters.readLatencySamples.samplePair(
	    duration, ReadLatencySamples::READ, ReadLatencySamples::READ_VALUE, readType);
	if (data->latencyBandConfig.present()) {
		int maxReadBytes =
		    data->latencyBandConfig.get().readConfig.maxReadBytes.orDefault(std::numeric_limits<int>::max());
		data->counters.readLatencyBands.addMeasurement(duration, 1, Filtered(resultSize > maxReadBytes));
	}
}

int64_t finishGetValueQStorageRead(StorageServer* data,
                                   GetValueRequest& req,
                                   Version version,
                                   uint64_t changeCounter,
                                   Optional<Value> value) {
	data->counters.kvGetBytes += value.expectedSize();
	if (version < data->storageVersion()) {
		CODE_PROBE(true, "transaction_too_old after readValue");
		throw transaction_too_old();
	}
	data->checkChangeCounter(changeCounter, req.key);
	return replyGetValueQ(data, req, version, 2, value);
}

Future<Void> getValueQStorageRead(StorageServer* data,
                                  StorageServer::GetValueQuery query,
                                  Span span,
                                  PriorityMultiLock::Releaser readLock,
                                  Version version,
                                  uint64_t changeCounter,
                                  Future<Optional<Value>> valueFuture) {
	Span activeSpan(std::move(span));
	StorageServer::GetValueQuery activeQuery(std::move(query));
	GetValueRequest& req = activeQuery.getRequest();
	int64_t resultSize = 0;
	try {
		PriorityMultiLock::Releaser heldReadLock(std::move(readLock));
		Optional<Value> value = co_await valueFuture;
		resultSize = finishGetValueQStorageRead(data, req, version, changeCounter, std::move(value));
	} catch (Error& e) {
		if (!canReplyWith(e))
			throw;
		data->sendErrorWithPenalty(req.reply, e, data->getPenalty());
	}

	finishGetValueQ(data, req, resultSize);
}

Future<Void> getValueQImpl(StorageServer* data,
                           StorageServer::GetValueQuery query,
                           Span span,
                           bool externallyDispatched,
                           Optional<PriorityMultiLock::Releaser> immediateReadLock = {}) {
	// A completed Future can outlive the operation, so keep the active span in body scope.
	Span activeSpan(std::move(span));
	StorageServer::GetValueQuery activeQuery(std::move(query));
	GetValueRequest& req = activeQuery.getRequest();
	int64_t resultSize = 0;
	// Temporarily disabled -- this path is hit a lot
	// getCurrentLineage()->modify(&TransactionLineage::txID) = req.spanContext.first();

	try {
		// Keep the immediate holder scoped like the queued holder so reentrant lock wakeups retain their ordering.
		Optional<PriorityMultiLock::Releaser> heldReadLock = std::move(immediateReadLock);
		if (!externallyDispatched) {
			beginGetValueQ(data, req);
		}

		// Active load balancing runs at a very high priority (to obtain accurate queue lengths)
		// so we need to downgrade here
		if (!externallyDispatched) {
			co_await data->getQueryDelay();
		}
		Optional<PriorityMultiLock::Lock> queuedReadLock;
		if (!heldReadLock.present()) {
			queuedReadLock = co_await data->getReadLock(req.options);
		}

		// Track time from requestTime through now as read queueing wait time
		double queueWaitEnd = g_network->timer();
		Optional<ReadType> readType = trackedReadType(req);
		data->counters.readLatencySamples.sample(
		    queueWaitEnd - req.requestTime(), ReadLatencySamples::READ_QUEUE_WAIT, readType);

		if (req.options.present() && req.options.get().debugID.present()) {
			g_traceBatch.addEvent("GetValueDebug",
			                      req.options.get().debugID.get().first(),
			                      "getValueQ.DoRead",
			                      req.spanContext.traceID,
			                      req.spanContext.spanID); //.detail("TaskID", g_network->getCurrentTask());
		}

		Optional<Value> v;
		Version commitVersion = getLatestCommitVersion(req.ssLatestCommitVersions, data->tag);
		Version version = co_await waitForVersion(data, commitVersion, req.version, req.spanContext);
		data->counters.readLatencySamples.sample(
		    g_network->timer() - queueWaitEnd, ReadLatencySamples::READ_VERSION_WAIT, readType);

		if (req.options.present() && req.options.get().debugID.present()) {
			g_traceBatch.addEvent("GetValueDebug",
			                      req.options.get().debugID.get().first(),
			                      "getValueQ.AfterVersion",
			                      req.spanContext.traceID,
			                      req.spanContext.spanID); //.detail("TaskID", g_network->getCurrentTask());
		}

		uint64_t changeCounter = data->shardChangeCounter;

		if (!data->shards[req.key]->isReadable()) {
			//TraceEvent("WrongShardServer", data->thisServerID).detail("Key", req.key).detail("Version", version).detail("In", "getValueQ");
			throw wrong_shard_server();
		}

		auto i = StorageServer::VersionedData::lastLessOrEqualAt(data->data().getRoot(version), version, req.key);
		int path = getValueReadPath(i, req.key);
		if (path == 1) {
			v = (Value)i->getValue();
		} else if (path == 2) {
			Optional<Value> vv = co_await data->storage.readValue(req.key, req.options);
			data->counters.kvGetBytes += vv.expectedSize();
			// Validate that while we were reading the data we didn't lose the version or shard
			if (version < data->storageVersion()) {
				CODE_PROBE(true, "transaction_too_old after readValue");
				throw transaction_too_old();
			}
			data->checkChangeCounter(changeCounter, req.key);
			v = std::move(vv);
		}

		resultSize = replyGetValueQ(data, req, version, path, v);
	} catch (Error& e) {
		if (!canReplyWith(e))
			throw;
		data->sendErrorWithPenalty(req.reply, e, data->getPenalty());
	}

	finishGetValueQ(data, req, resultSize);
}

Future<Void> getValueQ(StorageServer* data, GetValueRequest req) {
	Span span("SS:getValue"_loc, req.spanContext);
	return getValueQImpl(data, StorageServer::GetValueQuery(std::move(req), data->counters), std::move(span), false);
}

Optional<Future<Void>> getValueQDispatched(StorageServer* data, StorageServer::GetValueQuery query) {
	GetValueRequest& req = query.getRequest();
	int64_t resultSize = 0;
	try {
		Optional<PriorityMultiLock::Releaser> readLock = data->tryGetReadLock(req.options);
		if (!readLock.present()) {
			Span span("SS:getValue"_loc, req.spanContext);
			return getValueQImpl(data, std::move(query), std::move(span), true);
		}

		double queueWaitEnd = g_network->timer();
		Version commitVersion = getLatestCommitVersion(req.ssLatestCommitVersions, data->tag);
		Optional<Version> readyVersion =
		    tryGetReadyReadVersion(data->version.get(), data->oldestVersion.get(), commitVersion, req.version);
		double versionWaitEnd = g_network->timer();
		if (!readyVersion.present()) {
			Span span("SS:getValue"_loc, req.spanContext);
			return getValueQImpl(data, std::move(query), std::move(span), true, std::move(readLock));
		}

		Version version = readyVersion.get();
		Optional<ReadType> readType = trackedReadType(req);
		data->counters.readLatencySamples.sample(
		    queueWaitEnd - req.requestTime(), ReadLatencySamples::READ_QUEUE_WAIT, readType);
		data->counters.readLatencySamples.sample(
		    versionWaitEnd - queueWaitEnd, ReadLatencySamples::READ_VERSION_WAIT, readType);

		uint64_t changeCounter = data->shardChangeCounter;
		if (!data->shards[req.key]->isReadable()) {
			throw wrong_shard_server();
		}

		auto i = StorageServer::VersionedData::lastLessOrEqualAt(data->data().getRoot(version), version, req.key);
		int path = getValueReadPath(i, req.key);
		if (path == 2) {
			Future<Optional<Value>> valueFuture = data->storage.readValue(req.key, req.options);
			if (!valueFuture.isReady()) {
				Span span("SS:getValue"_loc, req.spanContext);
				return getValueQStorageRead(data,
				                            std::move(query),
				                            std::move(span),
				                            std::move(readLock.get()),
				                            version,
				                            changeCounter,
				                            std::move(valueFuture));
			}
			resultSize = finishGetValueQStorageRead(data, req, version, changeCounter, valueFuture.get());
		} else {
			Optional<Value> value;
			if (path == 1) {
				value = (Value)i->getValue();
			}
			resultSize = replyGetValueQ(data, req, version, path, value);
		}
	} catch (Error& e) {
		if (!canReplyWith(e)) {
			return Future<Void>(e);
		}
		data->sendErrorWithPenalty(req.reply, e, data->getPenalty());
	}

	finishGetValueQ(data, req, resultSize);
	return {};
}

// Pessimistic estimate of the overhead bytes used by each watch. Watch key
// references are stored in an AsyncMap<Key,bool>, and coroutine frames must be
// kept alive until the watch is finished. Each watch coroutine records the
// exact frame size passed to the Flow coroutine allocator before it starts.
extern size_t WATCH_OVERHEAD_WATCHQ, WATCH_OVERHEAD_WATCHIMPL;

Future<Version> watchWaitForValueChange(coro::FrameSizeRecorder, StorageServer* data, SpanContext parent, KeyRef key) {
	Location spanLocation = "SS:watchWaitForValueChange"_loc;
	Span span(spanLocation, parent);
	Reference<ServerWatchMetadata> metadata = data->getWatchMetadata(key);
	if (metadata->debugID.present()) {
		g_traceBatch.addEvent("WatchValueDebug",
		                      metadata->debugID.get().first(),
		                      "watchValueSendReply.Before",
		                      metadata->spanContext.traceID,
		                      metadata->spanContext.spanID); //.detail("TaskID", g_network->getCurrentTask());
	}

	Version originalMetadataVersion = metadata->version;
	co_await waitForVersionNoTooOld(data, metadata->version);
	if (metadata->debugID.present()) {
		g_traceBatch.addEvent("WatchValueDebug",
		                      metadata->debugID.get().first(),
		                      "watchValueSendReply.AfterVersion",
		                      metadata->spanContext.traceID,
		                      metadata->spanContext.spanID); //.detail("TaskID", g_network->getCurrentTask());
	}

	Version minVersion = data->data().latestVersion;
	Future<Void> watchFuture = data->watches.onChange(metadata->key);
	ReadOptions options;
	while (true) {
		try {
			metadata = data->getWatchMetadata(key);
			Version latest = data->version.get();
			options.debugID = metadata->debugID;

			CODE_PROBE(latest >= minVersion && latest < data->data().latestVersion,
			           "Starting watch loop with latestVersion > data->version",
			           probe::decoration::rare);
			GetValueRequest getReq(span.context, metadata->key, latest, metadata->tags, options, VersionVector());
			Future<Void> getValue = getValueQ(
			    data, getReq); // we are relying on the delay zero at the top of getValueQ, if removed we need one here
			GetValueReply reply = co_await getReq.reply.getFuture();
			span = Span(spanLocation, parent);

			if (reply.error.present()) {
				ASSERT(reply.error.get().code() != error_code_future_version);
				throw reply.error.get();
			}
			if (buggify()) {
				throw transaction_too_old();
			}

			DEBUG_MUTATION("ShardWatchValue",
			               latest,
			               MutationRef(MutationRef::DebugKey,
			                           metadata->key,
			                           reply.value.present() ? StringRef(reply.value.get()) : "<null>"_sr),
			               data->thisServerID);

			if (metadata->debugID.present()) {
				g_traceBatch.addEvent("WatchValueDebug",
				                      metadata->debugID.get().first(),
				                      "watchValueSendReply.AfterRead",
				                      metadata->spanContext.traceID,
				                      metadata->spanContext.spanID); //.detail("TaskID", g_network->getCurrentTask());
			}

			// If the version we read is less than minVersion, then we may fail to be notified of any changes that occur
			// up to or including minVersion. To prevent that, we'll check the key again once the version reaches our
			// minVersion.
			Version waitVersion = minVersion;
			if (reply.value != metadata->value) {
				if (latest >= metadata->version) {
					co_return latest; // fire watch
				} else if (metadata->version > originalMetadataVersion) {
					// another watch came in and raced in case 2 and updated the version. simply just wait and read
					// again at the higher version to confirm
					CODE_PROBE(true, "racing watches for same value at different versions", probe::decoration::rare);
					if (metadata->version > waitVersion) {
						waitVersion = metadata->version;
					}
				}
			}

			if (data->watchBytes > SERVER_KNOBS->MAX_STORAGE_SERVER_WATCH_BYTES) {
				CODE_PROBE(true, "Too many watches, reverting to polling");
				throw watch_cancelled();
			}

			int64_t watchBytes =
			    (metadata->key.expectedSize() + metadata->value.expectedSize() + key.expectedSize() +
			     sizeof(Reference<ServerWatchMetadata>) + sizeof(ServerWatchMetadata) + WATCH_OVERHEAD_WATCHIMPL);

			data->watchBytes += watchBytes;
			try {
				if (latest < waitVersion) {
					// if we need to wait for a higher version because of a race, wait for that version
					watchFuture = watchFuture || data->version.whenAtLeast(waitVersion);
				}
				if (buggify()) {
					// Simulate a trigger on the watch that results in the loop going around without the value changing
					watchFuture = watchFuture || delay(deterministicRandom()->random01());
				}

				if (metadata->debugID.present()) {
					g_traceBatch.addEvent("WatchValueDebug",
					                      metadata->debugID.get().first(),
					                      "watchValueSendReply.WaitChange",
					                      metadata->spanContext.traceID,
					                      metadata->spanContext.spanID);
				}
				co_await watchFuture;
				data->watchBytes -= watchBytes;
			} catch (Error& e) {
				data->watchBytes -= watchBytes;
				throw;
			}
		} catch (Error& e) {
			if (e.code() != error_code_transaction_too_old) {
				throw e;
			}

			CODE_PROBE(true, "Reading a watched key failed with transaction_too_old");
		}

		watchFuture = data->watches.onChange(metadata->key);

		co_await data->version.whenAtLeast(data->data().latestVersion);
	}
}

Future<Version> watchWaitForValueChange(StorageServer* data, SpanContext parent, KeyRef key) {
	auto watch = watchWaitForValueChange(coro::FrameSizeRecorder{ &WATCH_OVERHEAD_WATCHIMPL }, data, parent, key);
	ASSERT(WATCH_OVERHEAD_WATCHIMPL > 0);
	return watch;
}

void finishWatchValueReply(StorageServer* data, Reference<ServerWatchMetadata> metadata) {
	ASSERT_GT(metadata->watchReplyCount, 0);
	if (--metadata->watchReplyCount != 0) {
		return;
	}

	// Coroutine race/timeout helpers retain transient copies of the response future, so its reference count does
	// not identify the last live reply. Only remove the entry if this is still the metadata currently mapped for
	// the key; a newer watch may already have replaced it.
	Reference<ServerWatchMetadata> currentMetadata = data->getWatchMetadata(metadata->key.contents());
	if (currentMetadata.getPtr() == metadata.getPtr()) {
		data->deleteWatchMetadata(metadata->key.contents());
		metadata->watch_impl.cancel();
	}
}

Future<Void> watchValueSendReply(coro::FrameSizeRecorder,
                                 StorageServer* data,
                                 WatchValueRequest req,
                                 Reference<ServerWatchMetadata> metadata,
                                 SpanContext spanContext) {
	Span span("SS:watchValue"_loc, spanContext);
	double startTime = now();
	Future<Version> resp = metadata->versionPromise.getFuture();
	++data->counters.watchQueries;
	++data->numWatches;
	data->watchBytes += WATCH_OVERHEAD_WATCHQ;

	while (true) {
		double timeoutDelay = -1;
		if (data->noRecentUpdates.get()) {
			timeoutDelay = std::max(CLIENT_KNOBS->FAST_WATCH_TIMEOUT - (now() - startTime), 0.0);
		} else if (!buggify()) {
			timeoutDelay = std::max(CLIENT_KNOBS->WATCH_TIMEOUT - (now() - startTime), 0.0);
		}

		try {
			if (timeoutDelay < 0) {
				auto res = co_await race(resp, data->noRecentUpdates.onChange());
				if (res.index() == 0) {
					Version ver = std::get<0>(res);

					// fire watch
					req.reply.send(WatchValueReply{ ver });
					++data->counters.triggeredWatches;
					finishWatchValueReply(data, metadata);
					--data->numWatches;
					data->watchBytes -= WATCH_OVERHEAD_WATCHQ;
					co_return;
				}
				if (res.index() != 1) {
					UNREACHABLE();
				}
				continue;
			}

			auto res = co_await race(timeout(resp, timeoutDelay), data->noRecentUpdates.onChange());
			if (res.index() == 0) {
				Optional<Version> response = std::get<0>(res);
				if (response.present()) {
					// fire watch
					req.reply.send(WatchValueReply{ response.get() });
					++data->counters.triggeredWatches;
				} else {
					// watch timed out
					data->sendErrorWithPenalty(req.reply, timed_out(), data->getPenalty());
					++data->counters.timedOutWatches;
				}
				finishWatchValueReply(data, metadata);
				--data->numWatches;
				data->watchBytes -= WATCH_OVERHEAD_WATCHQ;
				co_return;
			}
			if (res.index() != 1) {
				UNREACHABLE();
			}
		} catch (Error& e) {
			data->watchBytes -= WATCH_OVERHEAD_WATCHQ;
			finishWatchValueReply(data, metadata);
			--data->numWatches;
			++data->counters.erroredWatches;

			if (!canReplyWith(e))
				throw e;
			data->sendErrorWithPenalty(req.reply, e, data->getPenalty());
			co_return;
		}
	}
}

Future<Void> watchValueSendReply(StorageServer* data,
                                 WatchValueRequest req,
                                 Reference<ServerWatchMetadata> metadata,
                                 SpanContext spanContext) {
	auto watch = watchValueSendReply(
	    coro::FrameSizeRecorder{ &WATCH_OVERHEAD_WATCHQ }, data, std::move(req), std::move(metadata), spanContext);
	ASSERT(WATCH_OVERHEAD_WATCHQ > 0);
	return watch;
}

void addWatchValueReply(StorageServer* data,
                        WatchValueRequest req,
                        Reference<ServerWatchMetadata> metadata,
                        SpanContext spanContext) {
	++metadata->watchReplyCount;
	data->actors.add(watchValueSendReply(data, std::move(req), std::move(metadata), spanContext));
}

// Finds a checkpoint.
Future<Void> getCheckpointQ(StorageServer* self, GetCheckpointRequest req) {
	// Wait until the desired version is durable.
	co_await self->durableVersion.whenAtLeast(req.version + 1);

	TraceEvent(SevDebug, "ServeGetCheckpointVersionSatisfied", self->thisServerID)
	    .detail("Version", req.version)
	    .detail("Ranges", describe(req.ranges))
	    .detail("Format", static_cast<int>(req.format));
	ASSERT(req.ranges.size() == 1);
	for (const auto& range : req.ranges) {
		if (!self->isReadable(range)) {
			req.reply.sendError(wrong_shard_server());
			co_return;
		}
	}

	try {
		auto it = self->checkpoints.begin();
		for (; it != self->checkpoints.end(); ++it) {
			const CheckpointMetaData& md = it->second;
			if (md.version == req.version && md.format == req.format && req.actionId == md.actionId &&
			    md.hasRanges(req.ranges) && md.getState() == CheckpointMetaData::Complete) {
				req.reply.send(md);
				TraceEvent(SevDebug, "ServeGetCheckpointEnd", self->thisServerID).detail("Checkpoint", md.toString());
				break;
			}
		}

		if (it == self->checkpoints.end()) {
			req.reply.sendError(checkpoint_not_found());
		}
	} catch (Error& e) {
		if (!canReplyWith(e)) {
			throw;
		}
		req.reply.sendError(e);
	}
}

// Delete the checkpoint from disk, as well as all related persisted meta data.
Future<Void> deleteCheckpointQ(StorageServer* self, Version version, CheckpointMetaData checkpoint) {
	co_await delay(0, TaskPriority::Low);

	co_await self->durableVersion.whenAtLeast(version);

	TraceEvent(SevInfo, "DeleteCheckpointBegin", self->thisServerID).detail("Checkpoint", checkpoint.toString());

	self->checkpoints.erase(checkpoint.checkpointID);

	try {
		co_await deleteCheckpoint(checkpoint);
	} catch (Error& e) {
		// TODO: Handle errors more gracefully.
		throw;
	}

	Key persistCheckpointKey(persistCheckpointKeys.begin.toString() + checkpoint.checkpointID.toString());
	Key pendingCheckpointKey(persistPendingCheckpointKeys.begin.toString() + checkpoint.checkpointID.toString());
	auto& mLV = self->addVersionToMutationLog(self->data().getLatestVersion());
	self->addMutationToMutationLog(
	    mLV, MutationRef(MutationRef::ClearRange, pendingCheckpointKey, keyAfter(pendingCheckpointKey)));
	self->addMutationToMutationLog(
	    mLV, MutationRef(MutationRef::ClearRange, persistCheckpointKey, keyAfter(persistCheckpointKey)));
	TraceEvent(SevInfo, "DeleteCheckpointEnd", self->thisServerID).detail("Checkpoint", checkpoint.toString());
}

// Serves FetchCheckpointRequests.
Future<Void> fetchCheckpointQ(StorageServer* self, FetchCheckpointRequest req) {
	TraceEvent("ServeFetchCheckpointBegin", self->thisServerID)
	    .detail("CheckpointID", req.checkpointID)
	    .detail("Token", req.token);

	ICheckpointReader* reader = nullptr;
	int64_t totalSize = 0;
	Optional<Error> errToThrow;

	req.reply.setByteLimit(SERVER_KNOBS->CHECKPOINT_TRANSFER_BLOCK_BYTES);

	// Returns error is the checkpoint cannot be found.
	const auto it = self->checkpoints.find(req.checkpointID);
	if (it == self->checkpoints.end()) {
		req.reply.sendError(checkpoint_not_found());
		TraceEvent("ServeFetchCheckpointNotFound", self->thisServerID).detail("CheckpointID", req.checkpointID);
		co_return;
	}

	try {
		reader = newCheckpointReader(it->second, CheckpointAsKeyValues::False, deterministicRandom()->randomUniqueID());
		co_await reader->init(req.token);

		while (true) {
			Standalone<StringRef> data = co_await reader->nextChunk(CLIENT_KNOBS->REPLY_BYTE_LIMIT);
			co_await req.reply.onReady();
			FetchCheckpointReply reply(req.token);
			reply.data = data;
			req.reply.send(reply);
			totalSize += data.size();
		}
	} catch (Error& e) {
		if (e.code() == error_code_end_of_stream || e.code() == error_code_checkpoint_not_found) {
			req.reply.sendError(e);
			TraceEvent("ServeFetchCheckpointEnd", self->thisServerID)
			    .error(e)
			    .detail("CheckpointID", req.checkpointID)
			    .detail("TotalSize", totalSize)
			    .detail("Token", req.token);
		} else if (e.code() != error_code_operation_obsolete) {
			TraceEvent(SevWarnAlways, "ServerFetchCheckpointFailure")
			    .errorUnsuppressed(e)
			    .detail("CheckpointID", req.checkpointID)
			    .detail("Token", req.token);
			if (canReplyWith(e)) {
				req.reply.sendError(e);
			}
			errToThrow = e;
		}
	}

	if (reader != nullptr) {
		co_await reader->close();
	}
	if (errToThrow.present()) {
		throw errToThrow.get();
	}
}

// Serves FetchCheckpointKeyValuesRequest, reads local checkpoint and sends it to the client over wire.
Future<Void> fetchCheckpointKeyValuesQ(StorageServer* self, FetchCheckpointKeyValuesRequest req) {
	co_await self->serveFetchCheckpointParallelismLock.take(TaskPriority::DefaultYield);
	FlowLock::Releaser holder(self->serveFetchCheckpointParallelismLock);

	TraceEvent("ServeFetchCheckpointKeyValuesBegin", self->thisServerID)
	    .detail("CheckpointID", req.checkpointID)
	    .detail("Range", req.range);

	req.reply.setByteLimit(SERVER_KNOBS->CHECKPOINT_TRANSFER_BLOCK_BYTES);

	// Returns error if the checkpoint cannot be found.
	const auto it = self->checkpoints.find(req.checkpointID);
	if (it == self->checkpoints.end()) {
		req.reply.sendError(checkpoint_not_found());
		TraceEvent("ServeFetchCheckpointNotFound", self->thisServerID).detail("CheckpointID", req.checkpointID);
		co_return;
	}

	ICheckpointReader* reader = nullptr;
	auto crIt = self->liveCheckpointReaders.find(req.checkpointID);
	if (crIt != self->liveCheckpointReaders.end()) {
		reader = crIt->second;
	} else {
		reader = newCheckpointReader(it->second, CheckpointAsKeyValues::True, deterministicRandom()->randomUniqueID());
		self->liveCheckpointReaders[req.checkpointID] = reader;
	}

	std::unique_ptr<ICheckpointIterator> iter;
	try {
		co_await reader->init(BinaryWriter::toValue(req.range, IncludeVersion()));
		iter = reader->getIterator(req.range);

		while (true) {
			RangeResult res = co_await iter->nextBatch(CLIENT_KNOBS->REPLY_BYTE_LIMIT, CLIENT_KNOBS->REPLY_BYTE_LIMIT);
			if (!res.empty()) {
				TraceEvent(SevDebug, "FetchCheckpontKeyValuesReadRange", self->thisServerID)
				    .detail("CheckpointID", req.checkpointID)
				    .detail("FirstReturnedKey", res.front().key)
				    .detail("LastReturnedKey", res.back().key)
				    .detail("Size", res.size());
			} else {
				TraceEvent(SevInfo, "FetchCheckpontKeyValuesEmptyRange", self->thisServerID)
				    .detail("CheckpointID", req.checkpointID);
			}

			co_await req.reply.onReady();
			FetchCheckpointKeyValuesStreamReply reply;
			reply.arena.dependsOn(res.arena());
			for (int i = 0; i < res.size(); ++i) {
				reply.data.push_back(reply.arena, res[i]);
			}

			req.reply.send(reply);
		}
	} catch (Error& e) {
		if (e.code() == error_code_end_of_stream || e.code() == error_code_checkpoint_not_found) {
			req.reply.sendError(e);
			TraceEvent(SevInfo, "ServeFetchCheckpointKeyValuesEnd", self->thisServerID)
			    .error(e)
			    .detail("CheckpointID", req.checkpointID)
			    .detail("Range", req.range);
		} else {
			TraceEvent(SevWarnAlways, "ServerFetchCheckpointKeyValuesFailure")
			    .errorUnsuppressed(e)
			    .detail("CheckpointID", req.checkpointID)
			    .detail("Range", req.range);
			if (canReplyWith(e)) {
				req.reply.sendError(e);
			}
		}
	}

	iter.reset();
	if (!reader->inUse()) {
		self->liveCheckpointReaders.erase(req.checkpointID);
		co_await reader->close();
	}
}

size_t WATCH_OVERHEAD_WATCHQ;
size_t WATCH_OVERHEAD_WATCHIMPL;

Future<Void> getShardState_impl(StorageServer* data, GetShardStateRequest req) {
	ASSERT(req.mode != GetShardStateRequest::NO_WAIT);

	while (true) {
		std::vector<Future<Void>> onChange;

		for (auto t : data->shards.intersectingRanges(req.keys)) {
			if (!t.value()->assigned()) {
				onChange.push_back(delay(SERVER_KNOBS->SHARD_READY_DELAY));
				break;
			}

			if (req.mode == GetShardStateRequest::READABLE && !t.value()->isReadable()) {
				if (t.value()->getAddingShard()) {
					onChange.push_back(t.value()->getAddingShard()->readWrite.getFuture());
				} else {
					ASSERT(t.value()->getMoveInShard());
					onChange.push_back(t.value()->getMoveInShard()->readWrite.getFuture());
				}
			}

			if (req.mode == GetShardStateRequest::FETCHING && !t.value()->isFetched()) {
				if (t.value()->getAddingShard()) {
					onChange.push_back(t.value()->getAddingShard()->fetchComplete.getFuture());
				} else {
					ASSERT(t.value()->getMoveInShard());
					onChange.push_back(t.value()->getMoveInShard()->fetchComplete.getFuture());
				}
			}
		}

		if (onChange.empty()) {
			GetShardStateReply rep(data->version.get(), data->durableVersion.get());
			if (req.includePhysicalShard) {
				rep.shards = data->getStorageServerShards(req.keys);
			}
			req.reply.send(rep);
			co_return;
		}

		co_await waitForAll(onChange);
		co_await delay(0); // onChange could have been triggered by cancellation, let things settle before rechecking
	}
}

Future<Void> getShardStateQ(StorageServer* data, GetShardStateRequest req) {
	auto res = co_await timeout(getShardState_impl(data, req), g_network->isSimulated() ? 10 : 60);
	if (!res.present()) {
		data->sendErrorWithPenalty(req.reply, timed_out(), data->getPenalty());
	}
}

KeyRef addPrefix(KeyRef const& key, Optional<KeyRef> prefix, Arena& arena) {
	if (prefix.present()) {
		return key.withPrefix(prefix.get(), arena);
	} else {
		return key;
	}
}

KeyValueRef removePrefix(KeyValueRef const& src, Optional<KeyRef> prefix) {
	if (prefix.present()) {
		return KeyValueRef(src.key.removePrefix(prefix.get()), src.value);
	} else {
		return src;
	}
}

// Combines data from base (at an older version) with sets from newer versions in [start, end) and appends the first (up
// to) |limit| rows to output If limit<0, base and output are in descending order, and start->key()>end->key(), but
// start is still inclusive and end is exclusive
void merge(Arena& arena,
           VectorRef<KeyValueRef, VecSerStrategy::String>& output,
           VectorRef<KeyValueRef> const& vm_output,
           RangeResult const& base,
           int& vCount,
           int limit,
           bool stopAtEndOfBase,
           int& pos,
           int limitBytes) {
	ASSERT(limit != 0);
	// Add a dependency of the new arena on the result from the KVS so that we don't have to copy any of the KVS
	// results.
	arena.dependsOn(base.arena());

	bool forward = limit > 0;
	if (!forward)
		limit = -limit;
	int adjustedLimit = limit + output.size();
	int accumulatedBytes = 0;
	KeyValueRef const* baseStart = base.begin();
	KeyValueRef const* baseEnd = base.end();
	while (baseStart != baseEnd && vCount > 0 && output.size() < adjustedLimit && accumulatedBytes < limitBytes) {
		if (forward ? baseStart->key < vm_output[pos].key : baseStart->key > vm_output[pos].key) {
			output.push_back(arena, *baseStart++);
		} else {
			output.push_back_deep(arena, vm_output[pos]);
			if (baseStart->key == vm_output[pos].key)
				++baseStart;
			++pos;
			vCount--;
		}
		accumulatedBytes += sizeof(KeyValueRef) + output.end()[-1].expectedSize();
	}
	while (baseStart != baseEnd && output.size() < adjustedLimit && accumulatedBytes < limitBytes) {
		output.push_back(arena, *baseStart++);
		accumulatedBytes += sizeof(KeyValueRef) + output.end()[-1].expectedSize();
	}
	if (!stopAtEndOfBase) {
		while (vCount > 0 && output.size() < adjustedLimit && accumulatedBytes < limitBytes) {
			output.push_back_deep(arena, vm_output[pos]);
			accumulatedBytes += sizeof(KeyValueRef) + output.end()[-1].expectedSize();
			++pos;
			vCount--;
		}
	}
}

static inline void copyOptionalValue(Arena* a,
                                     GetValueReqAndResultRef& getValue,
                                     const Optional<Value>& optionalValue) {
	getValue.result = optionalValue.castTo<ValueRef>();
	if (optionalValue.present()) {
		a->dependsOn(optionalValue.get().arena());
	}
}
Future<GetValueReqAndResultRef> quickGetValue(StorageServer* data,
                                              StringRef key,
                                              Version version,
                                              Arena* a,
                                              // To provide span context, tags, debug ID to underlying lookups.
                                              GetMappedKeyValuesRequest* pOriginalReq) {
	GetValueReqAndResultRef getValue;
	double getValueStart = g_network->timer();
	getValue.key = key;

	if (data->shards[key]->isReadable()) {
		try {
			// TODO: Use a lower level API may be better? Or tweak priorities?
			GetValueRequest req(
			    pOriginalReq->spanContext, key, version, pOriginalReq->tags, pOriginalReq->options, VersionVector());
			// Note that it does not use readGuard to avoid server being overloaded here. Throttling is enforced at the
			// original request level, rather than individual underlying lookups. The reason is that throttle any
			// individual underlying lookup will fail the original request, which is not productive.
			data->actors.add(getValueQ(data, req));
			GetValueReply reply = co_await req.reply.getFuture();
			if (!reply.error.present()) {
				++data->counters.quickGetValueHit;
				copyOptionalValue(a, getValue, reply.value);
				const double duration = g_network->timer() - getValueStart;
				data->counters.readLatencySamples.sample(
				    duration, ReadLatencySamples::MAPPED_RANGE_LOCAL, trackedReadType(*pOriginalReq));
				co_return getValue;
			}
			// Otherwise fallback.
		} catch (Error& e) {
			// Fallback.
		}
	}
	// Otherwise fallback.

	++data->counters.quickGetValueMiss;
	if (SERVER_KNOBS->QUICK_GET_VALUE_FALLBACK) {
		Transaction tr(data->cx);
		tr.setVersion(version);
		// TODO: is DefaultPromiseEndpoint the best priority for this?
		tr.trState->taskID = TaskPriority::DefaultPromiseEndpoint;
		Future<Optional<Value>> valueFuture = tr.get(key, Snapshot::True);
		// TODO: async in case it needs to read from other servers.
		Optional<Value> valueOption = co_await valueFuture;
		copyOptionalValue(a, getValue, valueOption);
		double duration = g_network->timer() - getValueStart;
		data->counters.readLatencySamples.sample(
		    duration, ReadLatencySamples::MAPPED_RANGE_REMOTE, trackedReadType(*pOriginalReq));
		co_return getValue;
	} else {
		throw quick_get_value_miss();
	}
}

// If limit>=0, it returns the first rows in the range (sorted ascending), otherwise the last rows (sorted descending).
// readRange has O(|result|) + O(log |data|) cost
Future<GetKeyValuesReply> readRange(StorageServer* data,
                                    Version version,
                                    KeyRange range,
                                    int limit,
                                    int* pLimitBytes,
                                    SpanContext parentSpan,
                                    Optional<ReadOptions> options) {
	GetKeyValuesReply result;
	StorageServer::VersionedData::ViewAtVersion view = data->data().at(version);
	StorageServer::VersionedData::iterator vCurrent = view.end();
	KeyRef readBegin;
	KeyRef readEnd;
	Key readBeginTemp;
	int vCount = 0;
	Span span("SS:readRange"_loc, parentSpan);
	int resultLogicalSize = 0;
	int logicalSize = 0;

	// for caching the storage queue results during the first PTree traversal
	VectorRef<KeyValueRef> resultCache;

	// for remembering the position in the resultCache
	int pos = 0;

	result.cached = false;

	// if (limit >= 0) we are reading forward, else backward
	if (limit >= 0) {
		// We might care about a clear beginning before start that
		//  runs into range
		vCurrent = view.lastLessOrEqual(range.begin);
		if (vCurrent && vCurrent->isClearTo() && vCurrent->getEndKey() > range.begin)
			readBegin = vCurrent->getEndKey();
		else
			readBegin = range.begin;

		// We can get lower_bound from the result of lastLessOrEqual
		if (vCurrent) {
			if (vCurrent.key() != readBegin) {
				++vCurrent;
			}
		} else {
			// There's nothing less than or equal to readBegin in view, so
			// begin() is the first thing greater than readBegin, or end().
			// Either way that's the correct result for lower_bound.
			vCurrent = view.begin();
		}
		if (EXPENSIVE_VALIDATION) {
			ASSERT(vCurrent == view.lower_bound(readBegin));
		}

		while (limit > 0 && *pLimitBytes > 0 && readBegin < range.end) {
			ASSERT(!vCurrent || vCurrent.key() >= readBegin);
			ASSERT(data->storageVersion() <= version);

			/* Traverse the PTree further, if there are no unconsumed resultCache items */
			if (pos == resultCache.size()) {
				if (vCurrent) {
					auto b = vCurrent;
					--b;
					ASSERT(!b || b.key() < readBegin);
				}

				// Read up to limit items from the view, stopping at the next clear (or the end of the range)
				int vSize = 0;
				while (vCurrent && vCurrent.key() < range.end && !vCurrent->isClearTo() && vCount < limit &&
				       vSize < *pLimitBytes) {
					// Store the versionedData results in resultCache
					resultCache.emplace_back(result.arena, vCurrent.key(), vCurrent->getValue());
					vSize += sizeof(KeyValueRef) + resultCache.cback().expectedSize();
					++vCount;
					++vCurrent;
				}
			}

			// Read the data on disk up to vCurrent (or the end of the range)
			readEnd = vCurrent ? std::min(vCurrent.key(), range.end) : range.end;
			RangeResult atStorageVersion =
			    co_await data->storage.readRange(KeyRangeRef(readBegin, readEnd), limit, *pLimitBytes, options);
			logicalSize = atStorageVersion.logicalSize();
			data->counters.kvScanBytes += logicalSize;
			resultLogicalSize += logicalSize;
			data->readRangeBytesLimitHistogram->sample(*pLimitBytes);

			ASSERT(atStorageVersion.size() <= limit);
			if (data->storageVersion() > version) {
				DisabledTraceEvent("SS_TTO", data->thisServerID)
				    .detail("StorageVersion", data->storageVersion())
				    .detail("Oldest", data->oldestVersion.get())
				    .detail("Version", version)
				    .detail("Range", range);
				throw transaction_too_old();
			}

			// merge the sets in resultCache with the sets on disk, stopping at the last key from disk if there is
			// 'more'
			int prevSize = result.data.size();
			merge(result.arena,
			      result.data,
			      resultCache,
			      atStorageVersion,
			      vCount,
			      limit,
			      atStorageVersion.more,
			      pos,
			      *pLimitBytes);
			limit -= result.data.size() - prevSize;

			for (auto i = result.data.begin() + prevSize; i != result.data.end(); i++) {
				*pLimitBytes -= sizeof(KeyValueRef) + i->expectedSize();
			}

			if (limit <= 0 || *pLimitBytes <= 0) {
				break;
			}

			// Setup for the next iteration
			// If we hit our limits reading from disk but then combining with MVCC gave us back more room

			// if there might be more data, begin reading right after what we already found to find out
			if (atStorageVersion.more) {
				ASSERT(atStorageVersion.end()[-1].key.size() == result.data.end()[-1].key.size() &&
				       atStorageVersion.end()[-1].key.endsWith(result.data.end()[-1].key));

				readBegin = readBeginTemp = keyAfter(atStorageVersion.end()[-1].key);
			}

			// if vCurrent is a clear, skip it.
			else if (vCurrent && vCurrent->isClearTo()) {
				ASSERT(vCurrent->getEndKey() > readBegin);
				// next disk read should start at the end of the clear
				readBegin = vCurrent->getEndKey();
				++vCurrent;
			} else {
				ASSERT(readEnd == range.end);
				break;
			}
		}
	} else {
		vCurrent = view.lastLess(range.end);

		// A clear might extend all the way to range.end
		if (vCurrent && vCurrent->isClearTo() && vCurrent->getEndKey() >= range.end) {
			readEnd = vCurrent.key();
			--vCurrent;
		} else {
			readEnd = range.end;
		}

		while (limit < 0 && *pLimitBytes > 0 && readEnd > range.begin) {
			ASSERT(!vCurrent || vCurrent.key() < readEnd);
			ASSERT(data->storageVersion() <= version);

			/* Traverse the PTree further, if there are no unconsumed resultCache items */
			if (pos == resultCache.size()) {
				if (vCurrent) {
					auto b = vCurrent;
					++b;
					ASSERT(!b || b.key() >= readEnd);
				}

				vCount = 0;
				int vSize = 0;
				while (vCurrent && vCurrent.key() >= range.begin && !vCurrent->isClearTo() && vCount < -limit &&
				       vSize < *pLimitBytes) {
					// Store the versionedData results in resultCache
					resultCache.emplace_back(result.arena, vCurrent.key(), vCurrent->getValue());
					vSize += sizeof(KeyValueRef) + resultCache.cback().expectedSize();
					++vCount;
					--vCurrent;
				}
			}

			readBegin = vCurrent ? std::max(vCurrent->isClearTo() ? vCurrent->getEndKey() : vCurrent.key(), range.begin)
			                     : range.begin;
			RangeResult atStorageVersion =
			    co_await data->storage.readRange(KeyRangeRef(readBegin, readEnd), limit, *pLimitBytes, options);
			logicalSize = atStorageVersion.logicalSize();
			data->counters.kvScanBytes += logicalSize;
			resultLogicalSize += logicalSize;
			data->readRangeBytesLimitHistogram->sample(*pLimitBytes);

			ASSERT(atStorageVersion.size() <= -limit);
			if (data->storageVersion() > version) {
				DisabledTraceEvent("SS_TTO", data->thisServerID)
				    .detail("StorageVersion", data->storageVersion())
				    .detail("Oldest", data->oldestVersion.get())
				    .detail("Version", version)
				    .detail("Range", range);
				throw transaction_too_old();
			}

			int prevSize = result.data.size();
			merge(result.arena,
			      result.data,
			      resultCache,
			      atStorageVersion,
			      vCount,
			      limit,
			      atStorageVersion.more,
			      pos,
			      *pLimitBytes);
			limit += result.data.size() - prevSize;

			for (auto i = result.data.begin() + prevSize; i != result.data.end(); i++) {
				*pLimitBytes -= sizeof(KeyValueRef) + i->expectedSize();
			}

			if (limit >= 0 || *pLimitBytes <= 0) {
				break;
			}

			if (atStorageVersion.more) {
				ASSERT(atStorageVersion.end()[-1].key.size() == result.data.end()[-1].key.size() &&
				       atStorageVersion.end()[-1].key.endsWith(result.data.end()[-1].key));

				readEnd = atStorageVersion.end()[-1].key;
			} else if (vCurrent && vCurrent->isClearTo()) {
				ASSERT(vCurrent.key() < readEnd);
				readEnd = vCurrent.key();
				--vCurrent;
			} else {
				ASSERT(readBegin == range.begin);
				break;
			}
		}
	}
	data->readRangeBytesReturnedHistogram->sample(resultLogicalSize);
	data->readRangeKVPairsReturnedHistogram->sample(result.data.size());

	// all but the last item are less than *pLimitBytes
	ASSERT(result.data.empty() || *pLimitBytes + result.data.end()[-1].expectedSize() + sizeof(KeyValueRef) > 0);
	result.more = limit == 0 || *pLimitBytes <= 0; // FIXME: Does this have to be exact?
	result.version = version;
	co_return result;
}

Future<Key> findKey(StorageServer* data,
                    KeySelectorRef sel,
                    Version version,
                    KeyRange range,
                    int64_t* pOffset,
                    SpanContext parentSpan,
                    Optional<ReadOptions> options)
// Attempts to find the key indicated by sel in the data at version, within range.
// Precondition: selectorInRange(sel, range)
// If it is found, offset is set to 0 and a key is returned which falls inside range.
// If the search would depend on any key outside range OR if the key selector offset is too large (range read returns
// too many bytes), it returns either
//   a negative offset and a key in [range.begin, sel.getKey()], indicating the key is (the first key <= returned key) +
//   offset, or a positive offset and a key in (sel.getKey(), range.end], indicating the key is (the first key >=
//   returned key) + offset-1
// The range passed in to this function should specify a shard.  If range.begin is repeatedly not the beginning of a
// shard, then it is possible to get stuck looping here
{
	ASSERT(version != latestVersion);
	ASSERT(selectorInRange(sel, range) && version >= data->oldestVersion.get());

	// Count forward or backward distance items, skipping the first one if it == key and skipEqualKey
	bool forward = sel.offset > 0; // If forward, result >= sel.getKey(); else result <= sel.getKey()
	int sign = forward ? +1 : -1;
	bool skipEqualKey = sel.orEqual == forward;
	int64_t distance = forward ? sel.offset : 1 - int64_t(sel.offset);
	// readRange takes a signed row limit; INT_MIN cannot be safely negated there.
	int rowLimit = std::min<int64_t>(distance + skipEqualKey, std::numeric_limits<int>::max()) * sign;
	Span span("SS.findKey"_loc, parentSpan);

	// Don't limit the number of bytes if this is a trivial key selector (there will be at most two items returned from
	// the read range in this case)
	int maxBytes{ 0 };
	if (sel.offset <= 1 && sel.offset >= 0) {
		maxBytes = std::numeric_limits<int>::max();
	} else {
		maxBytes = (g_network->isSimulated() &&
		            fdbSimulationHasCapability(FDBSimulationCapability::LimitStorageServerReadBytes) && buggify())
		               ? SERVER_KNOBS->BUGGIFY_LIMIT_BYTES
		               : SERVER_KNOBS->STORAGE_LIMIT_BYTES;
	}

	GetKeyValuesReply rep = co_await readRange(data,
	                                           version,
	                                           forward ? KeyRangeRef(sel.getKey(), range.end)
	                                                   : KeyRangeRef(range.begin, keyAfter(sel.getKey())),
	                                           rowLimit,
	                                           &maxBytes,
	                                           span.context,
	                                           options);
	bool more = rep.more && rep.data.size() != distance + skipEqualKey;

	// If we get only one result in the reverse direction as a result of the data being too large, we could get stuck in
	// a loop
	if (more && !forward && rep.data.size() == 1) {
		CODE_PROBE(true, "Reverse key selector returned only one result in range read");
		maxBytes = std::numeric_limits<int>::max();
		GetKeyValuesReply rep2 = co_await readRange(
		    data, version, KeyRangeRef(range.begin, keyAfter(sel.getKey())), -2, &maxBytes, span.context, options);
		rep = rep2;
		more = rep.more && rep.data.size() != distance + skipEqualKey;
		ASSERT(rep.data.size() == 2 || !more);
	}

	int64_t index = distance - 1;
	if (skipEqualKey && !rep.data.empty() && rep.data[0].key == sel.getKey())
		++index;

	if (index < rep.data.size()) {
		*pOffset = 0;

		if (SERVER_KNOBS->READ_SAMPLING_ENABLED) {
			int64_t bytesReadPerKSecond =
			    std::max((int64_t)rep.data[index].key.size(), SERVER_KNOBS->EMPTY_READ_PENALTY);
			data->metrics.notifyBytesReadPerKSecond(sel.getKey(), bytesReadPerKSecond);
		}

		co_return rep.data[index].key;
	} else {
		if (SERVER_KNOBS->READ_SAMPLING_ENABLED) {
			int64_t bytesReadPerKSecond = SERVER_KNOBS->EMPTY_READ_PENALTY;
			data->metrics.notifyBytesReadPerKSecond(sel.getKey(), bytesReadPerKSecond);
		}

		// FIXME: If range.begin=="" && !forward, return success?
		*pOffset = index - rep.data.size() + 1;
		if (!forward)
			*pOffset = -*pOffset;

		if (more) {
			CODE_PROBE(true, "Key selector read range had more results");

			ASSERT(!rep.data.empty());
			Key returnKey = forward ? keyAfter(rep.data.back().key) : rep.data.back().key;

			// This is possible if key/value pairs are very large and only one result is returned on a last less than
			// query SOMEDAY: graceful handling of exceptionally sized values
			ASSERT(returnKey != sel.getKey());
			co_return returnKey;
		} else {
			co_return forward ? range.end : range.begin;
		}
	}
}

KeyRange getShardKeyRange(StorageServer* data, const KeySelectorRef& sel)
// Returns largest range such that the shard state isReadable and selectorInRange(sel, range) or wrong_shard_server if
// no such range exists
{
	auto i = sel.isBackward() ? data->shards.rangeContainingKeyBefore(sel.getKey())
	                          : data->shards.rangeContaining(sel.getKey());
	auto fullRange = data->shards.ranges();
	if (!i->value()->isReadable())
		throw wrong_shard_server();
	ASSERT(selectorInRange(sel, i->range()));
	Key begin, end;
	if (sel.isBackward()) {
		end = i->range().end;
		while (i != fullRange.begin() && i.value()->isReadable()) {
			begin = i->range().begin;
			--i;
		}
		if (i.value()->isReadable()) {
			begin = i->range().begin;
		}
	} else {
		begin = i->range().begin;
		while (i != fullRange.end() && i.value()->isReadable()) {
			end = i->range().end;
			++i;
		}
	}
	return KeyRangeRef(begin, end);
}

void maybeInjectConsistencyScanCorruption(UID thisServerID, GetKeyValuesRequest const& req, GetKeyValuesReply& reply) {
	if (fdbSimulationPolicyState().consistencyScanState != FDBSimConsistencyScanState::Enabled_InjectCorruption ||
	    !req.options.present() || !req.options.get().consistencyCheckStartVersion.present() ||
	    !fdbSimulationPolicyState().consistencyScanCorruptRequestKey.present()) {
		return;
	}

	UID destination = req.reply.getEndpoint().token;

	ASSERT(fdbSimulationPolicyState().consistencyScanInjectedCorruptionType.present() ==
	       fdbSimulationPolicyState().consistencyScanInjectedCorruptionDestination.present());
	// if we already injected a corruption, reinject it if this request was a retransmit of the same one we corrupted
	// could also check that this storage sent the corruption but the reply endpoints should be globally unique so this
	// covers it
	if (fdbSimulationPolicyState().consistencyScanInjectedCorruptionDestination.present() &&
	    (fdbSimulationPolicyState().consistencyScanInjectedCorruptionDestination.get() != destination)) {
		return;
	}

	CODE_PROBE(true, "consistency check injecting corruption");
	CODE_PROBE(fdbSimulationPolicyState().consistencyScanInjectedCorruptionDestination.present() &&
	               fdbSimulationPolicyState().consistencyScanInjectedCorruptionDestination.get() == destination,
	           "consistency check re-injecting corruption after retransmit",
	           probe::decoration::rare);

	fdbSimulationPolicyState().consistencyScanInjectedCorruptionDestination = destination;
	// FIXME: reinject same type of corruption once we enable other types

	// FIXME: code probe for each type?

	if (true /*deterministicRandom()->random01() < 0.3*/) {
		// flip more flag
		reply.more = !reply.more;
		fdbSimulationPolicyState().consistencyScanInjectedCorruptionType =
		    FDBSimConsistencyScanCorruptionType::FlipMoreFlag;
	} else {
		// FIXME: weird memory issues when messing with actual response data, enable and figure out later
		ASSERT(false);
		// make deep copy of request, since some of the underlying memory can reference storage engine data directly
		GetKeyValuesReply copy = reply;
		reply = GetKeyValuesReply();
		reply.more = copy.more;
		reply.cached = copy.cached;
		reply.version = copy.version;
		reply.data.append_deep(reply.arena, copy.data.begin(), copy.data.size());

		if (reply.data.empty()) {
			// add row to empty response
			fdbSimulationPolicyState().consistencyScanInjectedCorruptionType =
			    FDBSimConsistencyScanCorruptionType::AddToEmpty;
			reply.data.push_back_deep(reply.arena,
			                          KeyValueRef(fdbSimulationPolicyState().consistencyScanCorruptRequestKey.get(),
			                                      "consistencyCheckCorruptValue"_sr));
		} else if (deterministicRandom()->coinflip() || reply.data.back().value.empty()) {
			// change value in non-empty response
			fdbSimulationPolicyState().consistencyScanInjectedCorruptionType =
			    FDBSimConsistencyScanCorruptionType::RemoveLastRow;
			reply.data.pop_back();
		} else {
			// chop off last byte of first value
			fdbSimulationPolicyState().consistencyScanInjectedCorruptionType =
			    FDBSimConsistencyScanCorruptionType::ChangeFirstValue;

			reply.data[0].value = reply.data[0].value.substr(0, reply.data[0].value.size() - 1);
		}
	}

	TraceEvent(SevWarnAlways, "InjectedConsistencyScanCorruption", thisServerID)
	    .detail("CorruptionType", fdbSimulationPolicyState().consistencyScanInjectedCorruptionType.get())
	    .detail("Version", req.version)
	    .detail("Count", reply.data.size());
}

Future<Void> getKeyValuesQ(StorageServer* data, GetKeyValuesRequest req)
// Throws a wrong_shard_server if the keys in the request or result depend on data outside this server OR if a large
// selector offset prevents all data from being read in one range read
{
	Span span("SS:getKeyValues"_loc, req.spanContext);
	int64_t resultSize = 0;

	getCurrentLineage()->modify(&TransactionLineage::txID) = req.spanContext.traceID;

	CountedSection cs(data->counters.allQueries, data->counters.finishedQueries);
	++data->counters.getRangeQueries;
	if (req.begin.getKey().startsWith(systemKeys.begin)) {
		++data->counters.systemKeyQueries;
		++data->counters.getRangeSystemKeyQueries;
	}
	data->maxQueryQueue = std::max<int>(
	    data->maxQueryQueue, data->counters.allQueries.getValue() - data->counters.finishedQueries.getValue());

	// Active load balancing runs at a very high priority (to obtain accurate queue lengths)
	// so we need to downgrade here
	co_await data->getQueryDelay();
	PriorityMultiLock::Lock readLock = co_await data->getReadLock(req.options);

	// Track time from requestTime through now as read queueing wait time
	double queueWaitEnd = g_network->timer();
	data->counters.readLatencySamples.sample(
	    queueWaitEnd - req.requestTime(), ReadLatencySamples::READ_QUEUE_WAIT, trackedReadType(req));

	try {
		if (req.options.present() && req.options.get().debugID.present()) {
			g_traceBatch.addEvent("TransactionDebug",
			                      req.options.get().debugID.get().first(),
			                      "storageserver.getKeyValues.Before",
			                      req.spanContext.traceID,
			                      req.spanContext.spanID);
		}

		Version commitVersion = getLatestCommitVersion(req.ssLatestCommitVersions, data->tag);
		Version version = co_await waitForVersion(data, commitVersion, req.version, span.context);
		DisabledTraceEvent("VVV", data->thisServerID)
		    .detail("Version", version)
		    .detail("ReqVersion", req.version)
		    .detail("Oldest", data->oldestVersion.get())
		    .detail("VV", req.ssLatestCommitVersions.toString())
		    .detail("DebugID",
		            req.options.present() && req.options.get().debugID.present() ? req.options.get().debugID.get()
		                                                                         : UID());
		data->counters.readLatencySamples.sample(
		    g_network->timer() - queueWaitEnd, ReadLatencySamples::READ_VERSION_WAIT, trackedReadType(req));

		uint64_t changeCounter = data->shardChangeCounter;
		//		try {
		KeyRange shard = getShardKeyRange(data, req.begin);

		if (req.options.present() && req.options.get().debugID.present()) {
			g_traceBatch.addEvent("TransactionDebug",
			                      req.options.get().debugID.get().first(),
			                      "storageserver.getKeyValues.AfterVersion",
			                      req.spanContext.traceID,
			                      req.spanContext.spanID);
		}
		//.detail("ShardBegin", shard.begin).detail("ShardEnd", shard.end);
		//} catch (Error& e) { TraceEvent("WrongShardServer", data->thisServerID).detail("Begin",
		// req.begin.toString()).detail("End", req.end.toString()).detail("Version", version).detail("Shard",
		//"None").detail("In", "getKeyValues>getShardKeyRange"); throw e; }

		if (!selectorInRange(req.end, shard) && !(req.end.isFirstGreaterOrEqual() && req.end.getKey() == shard.end)) {
			/* TraceEvent(SevWarn, "WrongShardServer1", data->thisServerID)
			    .detail("Begin", req.begin.toString())
			    .detail("End", req.end.toString())
			    .detail("Version", version)
			    .detail("ShardBegin", shard.begin)
			    .detail("ShardEnd", shard.end)
			    .detail("In", "getKeyValues>checkShardExtents"); */
			throw wrong_shard_server();
		}

		int64_t offset1 = 0;
		int64_t offset2{ 0 };
		Future<Key> fBegin = req.begin.isFirstGreaterOrEqual()
		                         ? Future<Key>(req.begin.getKey())
		                         : findKey(data, req.begin, version, shard, &offset1, span.context, req.options);
		Future<Key> fEnd = req.end.isFirstGreaterOrEqual()
		                       ? Future<Key>(req.end.getKey())
		                       : findKey(data, req.end, version, shard, &offset2, span.context, req.options);
		Key begin = co_await fBegin;
		Key end = co_await fEnd;

		if (req.options.present() && req.options.get().debugID.present()) {
			g_traceBatch.addEvent("TransactionDebug",
			                      req.options.get().debugID.get().first(),
			                      "storageserver.getKeyValues.AfterKeys",
			                      req.spanContext.traceID,
			                      req.spanContext.spanID);
		}
		//.detail("Off1",offset1).detail("Off2",offset2).detail("ReqBegin",req.begin.getKey()).detail("ReqEnd",req.end.getKey());

		// Offsets of zero indicate begin/end keys in this shard, which obviously means we can answer the query
		// An end offset of 1 is also OK because the end key is exclusive, so if the first key of the next shard is the
		// end the last actual key returned must be from this shard. A begin offset of 1 is also OK because then either
		// begin is past end or equal to end (so the result is definitely empty)
		if ((offset1 && offset1 != 1) || (offset2 && offset2 != 1)) {
			CODE_PROBE(true, "wrong_shard_server due to offset");
			// We could detect when offset1 takes us off the beginning of the database or offset2 takes us off the end,
			// and return a clipped range rather than an error (since that is what the NativeAPI.getRange will do anyway
			// via its "slow path"), but we would have to add some flags to the response to encode whether we went off
			// the beginning and the end, since it needs that information.
			/* TraceEvent(SevWarn, "WrongShardServer2", data->thisServerID)
			    .detail("Begin", req.begin.toString())
			    .detail("End", req.end.toString())
			    .detail("Version", version)
			    .detail("ShardBegin", shard.begin)
			    .detail("ShardEnd", shard.end)
			    .detail("In", "getKeyValues>checkOffsets")
			    .detail("BeginKey", begin)
			    .detail("EndKey", end)
			    .detail("BeginOffset", offset1)
			    .detail("EndOffset", offset2); */
			throw wrong_shard_server();
		}

		if (begin >= end) {
			if (req.options.present() && req.options.get().debugID.present()) {
				g_traceBatch.addEvent("TransactionDebug",
				                      req.options.get().debugID.get().first(),
				                      "storageserver.getKeyValues.Send",
				                      req.spanContext.traceID,
				                      req.spanContext.spanID);
			}
			//.detail("Begin",begin).detail("End",end);

			GetKeyValuesReply none;
			none.version = version;
			none.more = false;
			none.penalty = data->getPenalty();

			data->checkChangeCounter(changeCounter,
			                         KeyRangeRef(std::min<KeyRef>(req.begin.getKey(), req.end.getKey()),
			                                     std::max<KeyRef>(req.begin.getKey(), req.end.getKey())));

			if (g_network->isSimulated()) {
				maybeInjectConsistencyScanCorruption(data->thisServerID, req, none);
			}
			req.reply.send(none);
		} else {
			int remainingLimitBytes = req.limitBytes;

			double kvReadRange = g_network->timer();
			GetKeyValuesReply _r = co_await readRange(
			    data, version, KeyRangeRef(begin, end), req.limit, &remainingLimitBytes, span.context, req.options);
			const double duration = g_network->timer() - kvReadRange;
			data->counters.readLatencySamples.sample(duration, ReadLatencySamples::KV_READ_RANGE, trackedReadType(req));
			GetKeyValuesReply r = _r;

			if (req.options.present() && req.options.get().debugID.present()) {
				g_traceBatch.addEvent("TransactionDebug",
				                      req.options.get().debugID.get().first(),
				                      "storageserver.getKeyValues.AfterReadRange",
				                      req.spanContext.traceID,
				                      req.spanContext.spanID);
			}
			//.detail("Begin",begin).detail("End",end).detail("SizeOf",r.data.size());
			data->checkChangeCounter(
			    changeCounter,
			    KeyRangeRef(std::min<KeyRef>(begin, std::min<KeyRef>(req.begin.getKey(), req.end.getKey())),
			                std::max<KeyRef>(end, std::max<KeyRef>(req.begin.getKey(), req.end.getKey()))));
			if (EXPENSIVE_VALIDATION) {
				for (int i = 0; i < r.data.size(); i++) {
					ASSERT(r.data[i].key >= begin && r.data[i].key < end);
				}
				ASSERT(r.data.size() <= std::abs(req.limit));
			}

			// For performance concerns, the cost of a range read is billed to the start key and end key of the range.
			int64_t totalByteSize = 0;
			for (int i = 0; i < r.data.size(); i++) {
				totalByteSize += r.data[i].expectedSize();
			}

			if (req.taskID.present() && req.taskID.get() == TaskPriority::FetchKeys) {
				data->counters.kvFetchServed += r.data.size();
				data->counters.kvFetchBytesServed +=
				    totalByteSize + (8LL - static_cast<int64_t>(sizeof(KeyValueRef))) * r.data.size();
			}

			if (totalByteSize > 0 && SERVER_KNOBS->READ_SAMPLING_ENABLED) {
				int64_t bytesReadPerKSecond = std::max(totalByteSize, SERVER_KNOBS->EMPTY_READ_PENALTY) / 2;
				data->metrics.notifyBytesReadPerKSecond(r.data[0].key, bytesReadPerKSecond);
				data->metrics.notifyBytesReadPerKSecond(r.data[r.data.size() - 1].key, bytesReadPerKSecond);
			}

			r.penalty = data->getPenalty();
			if (g_network->isSimulated()) {
				maybeInjectConsistencyScanCorruption(data->thisServerID, req, r);
			}
			req.reply.send(r);

			resultSize = req.limitBytes - remainingLimitBytes;
			data->counters.bytesQueried += resultSize;
			data->counters.rowsQueried += r.data.size();
			if (r.data.empty()) {
				++data->counters.emptyQueries;
			}
		}
	} catch (Error& e) {
		if (!canReplyWith(e))
			throw;
		data->sendErrorWithPenalty(req.reply, e, data->getPenalty());
	}

	data->transactionTagCounter.addRequest(req.tags, resultSize);

	double duration = g_network->timer() - req.requestTime();
	data->counters.readLatencySamples.samplePair(
	    duration, ReadLatencySamples::READ, ReadLatencySamples::READ_RANGE, trackedReadType(req));
	if (data->latencyBandConfig.present()) {
		int maxReadBytes =
		    data->latencyBandConfig.get().readConfig.maxReadBytes.orDefault(std::numeric_limits<int>::max());
		int maxSelectorOffset =
		    data->latencyBandConfig.get().readConfig.maxKeySelectorOffset.orDefault(std::numeric_limits<int>::max());
		data->counters.readLatencyBands.addMeasurement(
		    duration,
		    1,
		    Filtered(resultSize > maxReadBytes || std::abs(int64_t(req.begin.offset)) > maxSelectorOffset ||
		             std::abs(int64_t(req.end.offset)) > maxSelectorOffset));
	}
}

Future<GetRangeReqAndResultRef> quickGetKeyValues(StorageServer* data,
                                                  StringRef prefix,
                                                  Version version,
                                                  Arena* a,
                                                  // To provide span context, tags, debug ID to underlying lookups.
                                                  GetMappedKeyValuesRequest* pOriginalReq) {
	GetRangeReqAndResultRef getRange;
	double getValuesStart = g_network->timer();
	getRange.begin = firstGreaterOrEqual(KeyRef(*a, prefix));
	getRange.end = firstGreaterOrEqual(strinc(prefix, *a));
	if (pOriginalReq->options.present() && pOriginalReq->options.get().debugID.present()) {
		g_traceBatch.addEvent("TransactionDebug",
		                      pOriginalReq->options.get().debugID.get().first(),
		                      "storageserver.quickGetKeyValues.Before",
		                      pOriginalReq->spanContext.traceID,
		                      pOriginalReq->spanContext.spanID);
	}
	try {
		// TODO: Use a lower level API may be better?
		GetKeyValuesRequest req;
		req.spanContext = pOriginalReq->spanContext;
		req.options = pOriginalReq->options;
		req.arena = *a;
		req.begin = getRange.begin;
		req.end = getRange.end;
		req.version = version;
		// TODO: Validate when the underlying range query exceeds the limit.
		// TODO: Use remainingLimit, remainingLimitBytes rather than separate knobs.
		req.limit = SERVER_KNOBS->QUICK_GET_KEY_VALUES_LIMIT;
		req.limitBytes = SERVER_KNOBS->QUICK_GET_KEY_VALUES_LIMIT_BYTES;
		req.options = pOriginalReq->options;
		// TODO: tweak priorities in req.options.get().type?
		req.tags = pOriginalReq->tags;
		req.ssLatestCommitVersions = VersionVector();

		// Note that it does not use readGuard to avoid server being overloaded here. Throttling is enforced at the
		// original request level, rather than individual underlying lookups. The reason is that throttle any individual
		// underlying lookup will fail the original request, which is not productive.
		data->actors.add(getKeyValuesQ(data, req));
		GetKeyValuesReply reply = co_await req.reply.getFuture();
		if (!reply.error.present()) {
			++data->counters.quickGetKeyValuesHit;
			// Convert GetKeyValuesReply to RangeResult.
			a->dependsOn(reply.arena);
			getRange.result = RangeResultRef(reply.data, reply.more);
			const double duration = g_network->timer() - getValuesStart;
			data->counters.readLatencySamples.sample(
			    duration, ReadLatencySamples::MAPPED_RANGE_LOCAL, trackedReadType(*pOriginalReq));
			if (pOriginalReq->options.present() && pOriginalReq->options.get().debugID.present()) {
				g_traceBatch.addEvent("TransactionDebug",
				                      pOriginalReq->options.get().debugID.get().first(),
				                      "storageserver.quickGetKeyValues.AfterLocalFetch",
				                      pOriginalReq->spanContext.traceID,
				                      pOriginalReq->spanContext.spanID);
			}
			co_return getRange;
		}
		// Otherwise fallback.
	} catch (Error& e) {
		// Fallback.
	}

	++data->counters.quickGetKeyValuesMiss;
	if (SERVER_KNOBS->QUICK_GET_KEY_VALUES_FALLBACK) {
		Transaction tr(data->cx);
		tr.setVersion(version);
		if (pOriginalReq->options.present() && pOriginalReq->options.get().debugID.present()) {
			tr.debugTransaction(pOriginalReq->options.get().debugID.get());
		}
		// TODO: is DefaultPromiseEndpoint the best priority for this?
		tr.trState->taskID = TaskPriority::DefaultPromiseEndpoint;
		Future<RangeResult> rangeResultFuture =
		    tr.getRange(prefixRange(prefix), GetRangeLimits::ROW_LIMIT_UNLIMITED, Snapshot::True);
		// TODO: async in case it needs to read from other servers.
		RangeResult rangeResult = co_await rangeResultFuture;
		a->dependsOn(rangeResult.arena());
		getRange.result = rangeResult;
		const double duration = g_network->timer() - getValuesStart;
		data->counters.readLatencySamples.sample(
		    duration, ReadLatencySamples::MAPPED_RANGE_REMOTE, trackedReadType(*pOriginalReq));
		if (pOriginalReq->options.present() && pOriginalReq->options.get().debugID.present()) {
			g_traceBatch.addEvent("TransactionDebug",
			                      pOriginalReq->options.get().debugID.get().first(),
			                      "storageserver.quickGetKeyValues.AfterRemoteFetch",
			                      pOriginalReq->spanContext.traceID,
			                      pOriginalReq->spanContext.spanID);
		}
		co_return getRange;
	} else {
		throw quick_get_key_values_miss();
	}
}

struct AuditGetShardInfoRes {
	Version readAtVersion;
	UID serverId;
	std::vector<KeyRange> ownRanges;
	AuditGetShardInfoRes() = default;
	AuditGetShardInfoRes(Version readAtVersion, UID serverId, std::vector<KeyRange> ownRanges)
	  : readAtVersion(readAtVersion), serverId(serverId), ownRanges(ownRanges) {}
};

// Given an input server, get ranges with in the input range
// from the perspective of SS->shardInfo
// Input: (1) SS ID; (2) within range
// Return AuditGetShardInfoRes including: (1) version of the read; (2) ranges of the SS
AuditGetShardInfoRes getThisServerShardInfo(StorageServer* data, KeyRange range) {
	std::vector<KeyRange> ownRange;
	for (auto& t : data->shards.intersectingRanges(range)) {
		KeyRange alignedRange = t.value()->range() & range;
		if (alignedRange.empty()) {
			TraceEvent(g_network->isSimulated() ? SevError : SevWarnAlways,
			           "SSAuditStorageReadShardInfoEmptyAlignedRange",
			           data->thisServerID)
			    .detail("Range", range);
			throw audit_storage_cancelled();
		}
		TraceEvent(SevVerbose, "SSAuditStorageGetThisServerShardInfo", data->thisServerID)
		    .detail("AlignedRange", alignedRange)
		    .detail("Range", t.value()->range())
		    .detail("AtVersion", data->version.get())
		    .detail("AuditServer", data->thisServerID)
		    .detail("ReadWrite", t.value()->isReadable() ? "True" : "False")
		    .detail("Adding", t.value()->isFetching() ? "True" : "False");
		if (t.value()->assigned()) {
			ownRange.push_back(alignedRange);
		}
	}
	return AuditGetShardInfoRes(data->version.get(), data->thisServerID, ownRange);
}

// Check consistency between StorageServer->shardInfo and ServerKeys system key space
Future<Void> auditStorageServerShardQ(StorageServer* data, AuditStorageRequest req) {
	ASSERT(req.getType() == AuditType::ValidateStorageServerShard);
	// trackShardAssignment is only correct when at most one auditStorageServerShardQ runs at a time, so
	// take the exclusion lock before the shared permit -- waiting on a peer ssshard audit must not sit on
	// a permit the other audit types are competing for. The check below is the tripwire for this
	// invariant and deliberately fails simulation, so reintroducing concurrency shows up loudly.
	co_await data->ssShardAuditExclusionLock.take(TaskPriority::DefaultYield);
	FlowLock::Releaser ssShardHolder(data->ssShardAuditExclusionLock);
	co_await data->serveAuditStorageParallelismLock.take(TaskPriority::DefaultYield);
	// Constructed BEFORE the tripwire below: the early co_return there would otherwise leak a permit,
	// and this lock is shared by every audit type, so enough leaks exhaust it permanently and every
	// later audit on this server blocks in take() forever.
	FlowLock::Releaser holder(data->serveAuditStorageParallelismLock);
	if (data->trackShardAssignmentMinVersion != invalidVersion) {
		// Another auditStorageServerShardQ is running, or a previous one was cancelled before reaching
		// its stopTrackShardAssignment() -- that call is plain code at the end of the function, not a
		// destructor, so cancellation skips it and leaves tracking on.
		req.reply.sendError(audit_storage_cancelled());
		TraceEvent(g_network->isSimulated() ? SevError : SevWarnAlways,
		           "ExistStorageServerShardAuditExit") // unexpected
		    .detail("NewAuditId", req.id)
		    .detail("NewAuditType", req.getType())
		    .detail("TrackShardAssignmentMinVersion", data->trackShardAssignmentMinVersion);
		co_return;
	}
	// The stopTrackShardAssignment() calls below are plain statements, so a cancelled audit destroys the
	// coroutine frame without running any of them and strands trackShardAssignmentMinVersion set, which
	// trips the check above for every later ssshard audit on this server. Idempotent, so it coexists with
	// the early stops that close the tracking window before the audit finishes.
	ScopeExit stopTrackingOnExit([data]() { data->stopTrackShardAssignment(); });
	TraceEvent(SevInfo, "SSAuditStorageSsShardBegin", data->thisServerID)
	    .detail("AuditId", req.id)
	    .detail("AuditRange", req.range);
	AuditStorageState res(req.id, data->thisServerID, req.getType());
	std::vector<std::string> errors;
	std::vector<Future<Void>> fs;
	Transaction tr(data->cx);
	AuditGetServerKeysRes serverKeyRes;
	Version serverKeyReadAtVersion{ 0 };
	KeyRange serverKeyCompleteRange;
	AuditGetKeyServersRes keyServerRes;
	Version keyServerReadAtVersion{ 0 };
	KeyRange keyServerCompleteRange;
	AuditGetShardInfoRes ownRangesLocalViewRes;
	Version localShardInfoReadAtVersion{ 0 };
	// We want to find out any mismatch between ownRangesSeenByServerKey and ownRangesLocalView and
	// ownRangesSeenByKeyServerMap
	std::unordered_map<UID, std::vector<KeyRange>> ownRangesSeenByKeyServerMap;
	std::vector<KeyRange> ownRangesSeenByServerKey;
	std::vector<KeyRange> ownRangesSeenByKeyServer;
	std::vector<KeyRange> ownRangesLocalView;
	std::string failureReason;
	// Note that since krmReadRange may not return the value of the entire range at a time
	// Given req.range, a part of the range is returned, thus, only a part of the range is
	// able to be compared --- claimRange
	// Given claimRange, rangeToRead is decided for reading the remaining range
	// At beginning, rangeToRead is req.range
	KeyRange claimRange;
	Key rangeToReadBegin = req.range.begin;
	KeyRangeRef rangeToRead;
	int retryCount = 0;
	int64_t cumulatedValidatedLocalShardsNum = 0;
	int64_t cumulatedValidatedServerKeysNum = 0;
	// Server-wide, not per-task: see StorageServer::auditStorageRateLimiter.
	Reference<IRateControl> rateLimiter = data->auditStorageRateLimiter;
	int64_t remoteReadBytes = 0;
	double startTime = now();
	double lastRateLimiterWaitTime = 0;
	double rateLimiterBeforeWaitTime = 0;
	double rateLimiterTotalWaitTime = 0;

	try {
		while (true) {
			{
				Optional<Error> err;
				try {
					if (data->version.get() == 0) {
						failureReason = "SS version is 0";
						throw audit_storage_failed();
					}

					// Read serverKeys and shardInfo
					errors.clear();
					// We do not reset retryCount for each partial read range
					ownRangesLocalView.clear();
					ownRangesSeenByServerKey.clear();
					ownRangesSeenByKeyServer.clear();
					ownRangesSeenByKeyServerMap.clear();
					rangeToRead = KeyRangeRef(rangeToReadBegin, req.range.end);

					ASSERT(!rangeToRead.empty());

					// At this point, shard assignment history guarantees to contain assignments
					// from localShardInfoReadAtVersion
					ownRangesLocalViewRes = getThisServerShardInfo(data, rangeToRead);
					localShardInfoReadAtVersion = ownRangesLocalViewRes.readAtVersion;
					if (localShardInfoReadAtVersion != data->version.get()) {
						TraceEvent(g_network->isSimulated() ? SevError : SevWarnAlways,
						           "SSAuditStorageSsShardGRVMismatchError",
						           data->thisServerID);
						throw audit_storage_cancelled();
					}

					// Request to record shard assignment history at least localShardInfoReadAtVersion
					data->startTrackShardAssignment(localShardInfoReadAtVersion);
					TraceEvent(SevVerbose, "SSShardAssignmentHistoryRecordStart", data->thisServerID)
					    .detail("AuditID", req.id);

					// Transactional read of serverKeys
					tr.setOption(FDBTransactionOptions::READ_SYSTEM_KEYS);
					tr.setOption(FDBTransactionOptions::LOCK_AWARE);
					fs.clear();
					fs.push_back(
					    store(serverKeyRes, getThisServerKeysFromServerKeys(data->thisServerID, &tr, rangeToRead)));
					fs.push_back(store(keyServerRes, getShardMapFromKeyServers(data->thisServerID, &tr, rangeToRead)));
					co_await waitForAll(fs);
					// Get serverKeys result
					serverKeyCompleteRange = serverKeyRes.completeRange;
					serverKeyReadAtVersion = serverKeyRes.readAtVersion;
					// Get keyServers result
					keyServerCompleteRange = keyServerRes.completeRange;
					keyServerReadAtVersion = keyServerRes.readAtVersion;
					// Get bytes read
					remoteReadBytes = keyServerRes.readBytes + serverKeyRes.readBytes;
					// We want to do transactional read at a version newer than data->version
					while (serverKeyReadAtVersion < localShardInfoReadAtVersion) {
						if (retryCount >= SERVER_KNOBS->AUDIT_RETRY_COUNT_MAX) {
							failureReason = "Read serverKeys retry count exceeds the max";
							throw audit_storage_failed();
						}
						co_await rateLimiter->getAllowance(remoteReadBytes); // RateKeeping
						retryCount++;
						co_await delay(0.5);
						tr.reset();
						tr.setOption(FDBTransactionOptions::READ_SYSTEM_KEYS);
						tr.setOption(FDBTransactionOptions::LOCK_AWARE);
						fs.clear();
						fs.push_back(
						    store(serverKeyRes, getThisServerKeysFromServerKeys(data->thisServerID, &tr, rangeToRead)));
						fs.push_back(
						    store(keyServerRes, getShardMapFromKeyServers(data->thisServerID, &tr, rangeToRead)));
						co_await waitForAll(fs);
						// Get serverKeys result
						serverKeyCompleteRange = serverKeyRes.completeRange;
						serverKeyReadAtVersion = serverKeyRes.readAtVersion;
						// Get keyServers result
						keyServerCompleteRange = keyServerRes.completeRange;
						keyServerReadAtVersion = keyServerRes.readAtVersion;
						// Get bytes read
						remoteReadBytes = keyServerRes.readBytes + serverKeyRes.readBytes;
					} // retry until serverKeyReadAtVersion is as larger as localShardInfoReadAtVersion
					// Check versions
					if (serverKeyReadAtVersion < localShardInfoReadAtVersion) {
						TraceEvent(g_network->isSimulated() ? SevError : SevWarnAlways,
						           "SSAuditStorageSsShardComparedVersionError",
						           data->thisServerID);
						throw audit_storage_cancelled();
					}
					if (keyServerReadAtVersion != serverKeyReadAtVersion) {
						TraceEvent(g_network->isSimulated() ? SevError : SevWarnAlways,
						           "SSAuditStorageSsShardKSVersionMismatchError",
						           data->thisServerID);
						throw audit_storage_cancelled();
					}
					try {
						co_await timeoutError(data->version.whenAtLeast(serverKeyReadAtVersion), 30);
					} catch (Error& e) {
						TraceEvent(SevWarn, "SSAuditStorageSsShardWaitSSVersionTooLong", data->thisServerID)
						    .detail("ServerKeyReadAtVersion", serverKeyReadAtVersion)
						    .detail("SSVersion", data->version.get());
						failureReason = "SS version takes long time to catch up with serverKeyReadAtVersion";
						throw audit_storage_failed();
					}
					// At this point, shard assignment history guarantees to contain assignments
					// upto serverKeyReadAtVersion

					// Stop requesting to record shard assignment history
					data->stopTrackShardAssignment();
					TraceEvent(SevVerbose, "ShardAssignmentHistoryRecordStop", data->thisServerID)
					    .detail("AuditID", req.id);

					// check any serverKey update between localShardInfoReadAtVersion and serverKeyReadAtVersion
					std::vector<std::pair<Version, KeyRangeRef>> shardAssignments =
					    data->getShardAssignmentHistory(localShardInfoReadAtVersion, serverKeyReadAtVersion);
					TraceEvent(SevInfo, "SSAuditStorageSsShardGetHistory", data->thisServerID)
					    .detail("AuditId", req.id)
					    .detail("AuditRange", req.range)
					    .detail("ServerKeyAtVersion", serverKeyReadAtVersion)
					    .detail("LocalShardInfoAtVersion", localShardInfoReadAtVersion)
					    .detail("ShardAssignmentsCount", shardAssignments.size());
					// Ideally, we revert ownRangesLocalView changes by shard assignment history
					// Currently, we give up if any update collected
					if (!shardAssignments.empty()) {
						failureReason = "Shard assignment history is not empty";
						throw audit_storage_failed();
					}
					// Get claim range
					KeyRange claimRange = rangeToRead;
					claimRange = claimRange & serverKeyCompleteRange;
					if (claimRange.empty()) {
						TraceEvent(g_network->isSimulated() ? SevError : SevWarnAlways,
						           "SSAuditStorageSsShardOverlapRangeEmpty",
						           data->thisServerID);
						throw audit_storage_cancelled();
					}
					claimRange = claimRange & keyServerCompleteRange;
					if (claimRange.empty()) {
						TraceEvent(g_network->isSimulated() ? SevError : SevWarnAlways,
						           "SSAuditStorageSsShardOverlapRangeEmpty",
						           data->thisServerID);
						throw audit_storage_cancelled();
					}
					// We only compare within claimRange
					// Get ownRangesLocalView within claimRange
					for (auto& range : ownRangesLocalViewRes.ownRanges) {
						KeyRange overlappingRange = range & claimRange;
						if (overlappingRange.empty()) {
							continue;
						}
						ownRangesLocalView.push_back(overlappingRange);
					}
					// Get ownRangesSeenByServerKey within claimRange
					for (auto& range : serverKeyRes.ownRanges) {
						KeyRange overlappingRange = range & claimRange;
						if (overlappingRange.empty()) {
							continue;
						}
						ownRangesSeenByServerKey.push_back(overlappingRange);
					}
					// Get ownRangesSeenByKeyServer within claimRange
					if (keyServerRes.rangeOwnershipMap.contains(data->thisServerID)) {
						std::vector mergedRanges =
						    coalesceRangeList(keyServerRes.rangeOwnershipMap[data->thisServerID]);
						for (auto& range : mergedRanges) {
							KeyRange overlappingRange = range & claimRange;
							if (overlappingRange.empty()) {
								continue;
							}
							ownRangesSeenByKeyServer.push_back(overlappingRange);
						}
					}
					TraceEvent(SevInfo, "SSAuditStorageSsShardReadDone", data->thisServerID)
					    .detail("AuditId", req.id)
					    .detail("AuditRange", req.range)
					    .detail("ClaimRange", claimRange)
					    .detail("ServerKeyAtVersion", serverKeyReadAtVersion)
					    .detail("ShardInfoAtVersion", data->version.get());
					// Log statistic
					cumulatedValidatedLocalShardsNum = cumulatedValidatedLocalShardsNum + ownRangesLocalView.size();
					cumulatedValidatedServerKeysNum = cumulatedValidatedServerKeysNum + ownRangesSeenByServerKey.size();
					TraceEvent(SevInfo, "SSAuditStorageStatisticShardInfo", data->thisServerID)
					    .suppressFor(30.0)
					    .detail("AuditType", req.getType())
					    .detail("AuditId", req.id)
					    .detail("AuditRange", req.range)
					    .detail("CurrentValidatedLocalShardsNum", ownRangesLocalView.size())
					    .detail("CurrentValidatedServerKeysNum", ownRangesSeenByServerKey.size())
					    .detail("CurrentValidatedInclusiveRange", claimRange)
					    .detail("CumulatedValidatedLocalShardsNum", cumulatedValidatedLocalShardsNum)
					    .detail("CumulatedValidatedServerKeysNum", cumulatedValidatedServerKeysNum)
					    .detail("CumulatedValidatedInclusiveRange", KeyRangeRef(req.range.begin, claimRange.end));

					// Compare
					// Compare keyServers and serverKeys
					if (ownRangesSeenByKeyServer.empty()) {
						if (!ownRangesSeenByServerKey.empty()) {
							std::string error =
							    format("ServerKeys shows %zu ranges that not appear on keyServers for Server(%s): ",
							           ownRangesSeenByServerKey.size(),
							           data->thisServerID.toString().c_str(),
							           describe(ownRangesSeenByServerKey).c_str());
							TraceEvent(SevError, "SSAuditStorageSsShardError", data->thisServerID)
							    .setMaxFieldLength(-1)
							    .setMaxEventLength(-1)
							    .detail("AuditId", req.id)
							    .detail("AuditRange", req.range)
							    .detail("ClaimRange", claimRange)
							    .detail("ErrorMessage", error)
							    .detail("MismatchedRangeByLocalView", describe(ownRangesSeenByServerKey))
							    .detail("AuditServer", data->thisServerID);
						}
					} else {
						Optional<std::pair<KeyRange, KeyRange>> anyMismatch =
						    rangesSame(ownRangesSeenByServerKey, ownRangesSeenByKeyServer);
						if (anyMismatch.present()) { // mismatch detected
							KeyRange mismatchedRangeByServerKey = anyMismatch.get().first;
							KeyRange mismatchedRangeByKeyServer = anyMismatch.get().second;
							std::string error =
							    format("KeyServers and serverKeys mismatch on Server(%s): ServerKey: %s; KeyServer: %s",
							           data->thisServerID.toString().c_str(),
							           mismatchedRangeByServerKey.toString().c_str(),
							           mismatchedRangeByKeyServer.toString().c_str());
							TraceEvent(SevError, "SSAuditStorageSsShardError", data->thisServerID)
							    .setMaxFieldLength(-1)
							    .setMaxEventLength(-1)
							    .detail("AuditId", req.id)
							    .detail("AuditRange", req.range)
							    .detail("ClaimRange", claimRange)
							    .detail("ErrorMessage", error)
							    .detail("MismatchedRangeByKeyServer", mismatchedRangeByKeyServer)
							    .detail("MismatchedRangeByServerKey", mismatchedRangeByServerKey)
							    .detail("AuditServer", data->thisServerID);
							errors.push_back(error);
						}
					}

					// Compare SS shard info and serverKeys
					Optional<std::pair<KeyRange, KeyRange>> anyMismatch =
					    rangesSame(ownRangesSeenByServerKey, ownRangesLocalView);
					if (anyMismatch.present()) { // mismatch detected
						KeyRange mismatchedRangeByServerKey = anyMismatch.get().first;
						KeyRange mismatchedRangeByLocalView = anyMismatch.get().second;
						std::string error = format(
						    "Storage server shard info mismatch on Server(%s): ServerKey: %s; ServerShardInfo: %s",
						    data->thisServerID.toString().c_str(),
						    mismatchedRangeByServerKey.toString().c_str(),
						    mismatchedRangeByLocalView.toString().c_str());
						TraceEvent(SevError, "SSAuditStorageSsShardError", data->thisServerID)
						    .setMaxFieldLength(-1)
						    .setMaxEventLength(-1)
						    .detail("AuditId", req.id)
						    .detail("AuditRange", req.range)
						    .detail("ClaimRange", claimRange)
						    .detail("ErrorMessage", error)
						    .detail("MismatchedRangeByLocalView", mismatchedRangeByLocalView)
						    .detail("MismatchedRangeByServerKey", mismatchedRangeByServerKey)
						    .detail("AuditServer", data->thisServerID);
						errors.push_back(error);
					}

					// Return result
					if (!errors.empty()) {
						TraceEvent(SevVerbose, "SSAuditStorageSsShardErrorEnd", data->thisServerID)
						    .detail("AuditId", req.id)
						    .detail("AuditRange", req.range)
						    .detail("AuditServer", data->thisServerID);
						res.range = claimRange;
						res.setPhase(AuditPhase::Error);
						if (!req.ddId.isValid()) {
							TraceEvent(g_network->isSimulated() ? SevError : SevWarnAlways,
							           "SSAuditStorageSsShardDDIdInvalid",
							           data->thisServerID);
							throw audit_storage_cancelled();
						}
						res.ddId = req.ddId; // used to compare req.ddId with existing persisted ddId
						co_await persistAuditStateByServer(data->cx, res);
						req.reply.sendError(audit_storage_error());
						break;
					} else {
						// Expand persisted complete range
						res.range = Standalone(KeyRangeRef(req.range.begin, claimRange.end));
						res.setPhase(AuditPhase::Complete);
						if (!req.ddId.isValid()) {
							TraceEvent(g_network->isSimulated() ? SevError : SevWarnAlways,
							           "SSAuditStorageSsShardDDIdInvalid",
							           data->thisServerID);
							throw audit_storage_cancelled();
						}
						res.ddId = req.ddId; // used to compare req.ddId with existing persisted ddId
						co_await persistAuditStateByServer(data->cx, res);
						if (res.range.end < req.range.end) {
							TraceEvent(SevInfo, "SSAuditStorageSsShardPartialDone", data->thisServerID)
							    .suppressFor(10.0)
							    .detail("AuditId", req.id)
							    .detail("AuditRange", req.range)
							    .detail("AuditServer", data->thisServerID)
							    .detail("CompleteRange", res.range)
							    .detail("ClaimRange", claimRange)
							    .detail("RangeToReadEnd", req.range.end)
							    .detail("LastRateLimiterWaitTime", lastRateLimiterWaitTime)
							    .detail("RateLimiterTotalWaitTime", rateLimiterTotalWaitTime);
							rangeToReadBegin = res.range.end;
						} else { // complete
							req.reply.send(res);
							TraceEvent(SevInfo, "SSAuditStorageSsShardComplete", data->thisServerID)
							    .detail("AuditId", req.id)
							    .detail("AuditRange", req.range)
							    .detail("AuditServer", data->thisServerID)
							    .detail("ClaimRange", claimRange)
							    .detail("CompleteRange", res.range)
							    .detail("NumValidatedLocalShards", cumulatedValidatedLocalShardsNum)
							    .detail("NumValidatedServerKeys", cumulatedValidatedServerKeysNum)
							    .detail("RateLimiterTotalWaitTime", rateLimiterTotalWaitTime)
							    .detail("TotalTime", now() - startTime);
							break;
						}
					}
				} catch (Error& e) {
					err = e;
				}
				if (err.present()) {
					if (err.get().code() == error_code_actor_cancelled) {
						// In this case, we need not stop tracking shard assignment
						// The shard history will not get unboundedly large for this case
						// When this actor gets cancelled, data will be eventually destroyed
						// Therefore, the shard history will be destroyed
						throw err.get();
					}
					data->stopTrackShardAssignment();
					co_await tr.onError(err.get());
				}
			}

			rateLimiterBeforeWaitTime = now();
			co_await rateLimiter->getAllowance(remoteReadBytes); // RateKeeping
			lastRateLimiterWaitTime = now() - rateLimiterBeforeWaitTime;
			rateLimiterTotalWaitTime = rateLimiterTotalWaitTime + lastRateLimiterWaitTime;
		}
	} catch (Error& e) {
		if (e.code() == error_code_actor_cancelled) {
			co_return; // silently exit
		}
		TraceEvent(SevInfo, "SSAuditStorageSsShardFailed", data->thisServerID)
		    .errorUnsuppressed(e)
		    .detail("AuditId", req.id)
		    .detail("AuditRange", req.range)
		    .detail("AuditServer", data->thisServerID)
		    .detail("Reason", failureReason)
		    .detail("RateLimiterTotalWaitTime", rateLimiterTotalWaitTime)
		    .detail("TotalTime", now() - startTime);
		// Make sure the history collection is not open due to this audit
		data->stopTrackShardAssignment();
		TraceEvent(SevVerbose, "SSShardAssignmentHistoryRecordStopWhenError", data->thisServerID)
		    .detail("AuditID", req.id);

		if (e.code() == error_code_audit_storage_cancelled) {
			req.reply.sendError(audit_storage_cancelled());
		} else if (e.code() == error_code_audit_storage_task_outdated) {
			req.reply.sendError(audit_storage_task_outdated());
		} else {
			req.reply.sendError(audit_storage_failed());
		}
	}

	// Make sure the history collection is not open due to this audit
	data->stopTrackShardAssignment();
	TraceEvent(SevVerbose, "SSShardAssignmentHistoryRecordStopWhenExit", data->thisServerID).detail("AuditID", req.id);
}

/*
 * RESTORE VALIDATION FEATURE - How to Use
 *
 * This feature validates that restored backup data matches the original source data
 * by comparing them within the same cluster.
 *
 * === WORKFLOW ===
 *
 * Step 1: Backup
 *   $ fdbbackup start -C <cluster> -d <backup_url> -z
 *   $ fdbbackup discontinue -C <cluster>
 *   $ fdbbackup wait -C <cluster>
 *
 * Step 2: Restore to Validation Prefix
 *   Production:
 *   $ fdbbackup restore -C <cluster> -r <backup_url> \
 *       --add-prefix "\xff\x02/rlog/" --wait-for-done
 *
 *   Simulation Tests (use in TOML configs):
 *     addPrefix = 'restored/'
 *
 * Step 3: Validate
 *   $ fdbcli -C <cluster>
 *   fdb> audit_storage validate_restore "" "\xff"
 *   # Returns Audit ID
 *   fdb> get_audit_status validate_restore id <AuditID>
 *
 * Step 4: Cleanup
 *   fdb> option on ACCESS_SYSTEM_KEYS
 *   fdb> writemode on
 *   fdb> clearrange "\xff\x02/rlog/" "\xff\x02/rlog0"
 *   # Or for simulation: clearrange "restored/" "restored0"
 *
 * Note: When restoring with a prefix (addPrefix parameter), the restore automatically
 * allows overwriting existing data, making it suitable for validation purposes.
 *
 */

// Helper: Read both source and restored data for a given range
//
// Per-batch validate_restore traces, which at scale run to millions of events per audit, so they are
// gated behind the existing ENABLE_AUDIT_VERBOSE_TRACE knob. The per-range events
// (SSAuditRestoreBegin/Complete, and any error) stay unconditional.
//
// TODO(Audit): move to fdbclient/Audit.h as auditVerboseEventSev(), beside the audit types, matching
// bulkLoadVerboseEventSev() in BulkLoading.h and s3VerboseEventSev() in S3Client.h. DataDistribution.cpp
// gates this same knob with six `if (SERVER_KNOBS->ENABLE_AUDIT_VERBOSE_TRACE)` blocks, so the subsystem
// has two idioms for one knob. Deferred because consolidating flips those six sites from emitting nothing
// to emitting SevDebug, which is a trace-volume change and wants measuring on its own.
static inline Severity auditRestoreVerboseEventSev() {
	return SERVER_KNOBS->ENABLE_AUDIT_VERBOSE_TRACE ? SevInfo : SevDebug;
}

// Errors a read of the data an audit compares can fail with because of the timing or load of the read (a lagging
// replica, an overloaded server or proxy, throttling), not because of the data. Reading again succeeds. Anything
// else is a finding about the audit and is reported as its result.
static bool auditReadCanRetry(const Error& e) {
	switch (e.code()) {
	case error_code_future_version:
	case error_code_transaction_too_old:
	case error_code_server_overloaded:
	case error_code_process_behind:
	case error_code_grv_proxy_memory_limit_exceeded:
	case error_code_tag_throttled:
	case error_code_batch_transaction_throttled:
	case error_code_transaction_throttled_hot_shard:
		return true;
	default:
		return false;
	}
}

// Adapt the byte budget of one validate_restore comparison batch (AIMD). See
// AUDIT_RESTORE_BATCH_BYTE_LIMIT for why a fixed size does not work.
//
// The increase is a quarter of the ceiling, coarse on purpose: a failure is cheap and self-correcting
// (one re-read), whereas sitting below the workable size costs throughput on every remaining batch.
//
// Never returns zero or below, because GetRangeLimits overloads the sign of `bytes`: -1 means
// BYTE_LIMIT_UNLIMITED and removes the bound, below -1 fails isValid(), and 0 costs a round trip per
// key. Not hang protection -- minRows=1 means even a zero budget still returns a key.
static int nextAuditBatchBytes(int currentBytes, bool succeeded, int floorBytes, int ceilingBytes) {
	// Tolerate a misconfigured floor above the ceiling rather than producing an empty window.
	floorBytes = std::max(1, floorBytes);
	ceilingBytes = std::max(floorBytes, ceilingBytes);
	currentBytes = std::clamp(currentBytes, floorBytes, ceilingBytes);
	if (succeeded) {
		const int increment = std::max(1, ceilingBytes / 4);
		// Guard the add: currentBytes + increment can overflow int for a large ceiling.
		if (currentBytes > ceilingBytes - increment) {
			return ceilingBytes;
		}
		return currentBytes + increment;
	}
	return std::max(floorBytes, currentBytes / 2);
}

// Restored data is stored at validateRestoreLogKeys (\xff\x02/rlog/) in system key space.
// NOTE: We read the ENTIRE restored keyspace (not just rangeToRead with prefix),
// because restored keys are stored with their original names under the prefix.
// E.g., source key "mykey" is restored as "\xff\x02/rlog/mykey"
static Future<std::pair<GetKeyValuesReply, GetKeyValuesReply>> fetchSourceAndRestoredData(StorageServer* data,
                                                                                          KeyRange rangeToRead,
                                                                                          Version version,
                                                                                          int limit,
                                                                                          int limitBytes) {
	// Construct the restored range by adding the restore prefix to the source range
	// E.g., if source range is "key1 - key2", restored range is "\xff\x02/rlog/key1 - \xff\x02/rlog/key2"
	Key restoredBegin = rangeToRead.begin.withPrefix(validateRestoreLogKeys.begin);
	Key restoredEnd = rangeToRead.end.withPrefix(validateRestoreLogKeys.begin);
	KeyRange restoredRange = KeyRangeRef(restoredBegin, restoredEnd);

	TraceEvent(auditRestoreVerboseEventSev(), "SSAuditRestoreFetch", data->thisServerID)
	    .detail("RangeToRead", rangeToRead)
	    .detail("RestoredRange", restoredRange)
	    .detail("Version", version)
	    .detail("Limit", limit)
	    .detail("LimitBytes", limitBytes);

	// Read BOTH source and restored data via database transactions to ensure consistent
	// key ranges regardless of shard boundaries. Using the local SS for source reads
	// can miss keys at shard boundaries after a bulkload restore.
	ErrorOr<GetKeyValuesReply> sourceResult;
	ErrorOr<GetKeyValuesReply> restoredResult;
	try {
		Transaction tr(data->cx);
		tr.setVersion(version);
		tr.setOption(FDBTransactionOptions::READ_LOCK_AWARE);
		// ACCESS_SYSTEM_KEYS is needed for the restored range (it lives under \xff\x02/rlog/) and is set up
		// front so both reads can be issued together.
		tr.setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
		// Issue both reads concurrently. They are independent ranges on the same transaction at the same
		// explicit read version, so there is no ordering dependency between them; awaiting them in sequence
		// paid two serial round trips per batch.
		GetRangeLimits sourceLimits(limit, limitBytes);
		GetRangeLimits restoredLimits(limit, limitBytes);
		Future<RangeResult> sourceFuture = tr.getRange(rangeToRead, sourceLimits, Snapshot::False, Reverse::False);
		Future<RangeResult> restoredFuture =
		    tr.getRange(restoredRange, restoredLimits, Snapshot::False, Reverse::False);
		RangeResult sourceData = co_await sourceFuture;

		// Convert source to GetKeyValuesReply format
		GetKeyValuesReply sourceReply;
		sourceReply.data.append_deep(sourceReply.arena, sourceData.begin(), sourceData.size());
		sourceReply.more = sourceData.more;
		sourceReply.version = version;
		sourceResult = sourceReply;

		RangeResult restoredData = co_await restoredFuture;

		// Convert restored to GetKeyValuesReply format
		GetKeyValuesReply restoredReply;
		restoredReply.data.append_deep(restoredReply.arena, restoredData.begin(), restoredData.size());
		restoredReply.more = restoredData.more;
		restoredReply.version = version;
		restoredResult = restoredReply;
	} catch (Error& e) {
		if (sourceResult.isError() || !sourceResult.present()) {
			sourceResult = e;
		} else {
			restoredResult = e;
		}
	}

	// Check for errors
	if (sourceResult.isError()) {
		throw sourceResult.getError();
	}
	if (sourceResult.get().error.present()) {
		throw sourceResult.get().error.get();
	}
	if (restoredResult.isError()) {
		throw restoredResult.getError();
	}
	if (restoredResult.get().error.present()) {
		throw restoredResult.get().error.get();
	}

	// Log what we fetched
	TraceEvent(auditRestoreVerboseEventSev(), "SSAuditRestoreFetchResult", data->thisServerID)
	    .detail("SourceKeys", sourceResult.get().data.size())
	    .detail("RestoredKeys", restoredResult.get().data.size())
	    .detail("SourceBytes", sourceResult.get().data.expectedSize())
	    .detail("RestoredBytes", restoredResult.get().data.expectedSize())
	    .detail("SourceMore", sourceResult.get().more)
	    .detail("RestoredMore", restoredResult.get().more);

	co_return std::make_pair(sourceResult.get(), restoredResult.get());
}

// Helper: Compare source and restored data, returning validation errors
std::vector<std::string> compareSourceAndRestoredData(UID thisServerID,
                                                      UID auditID,
                                                      KeyRange auditRange,
                                                      const GetKeyValuesReply& sourceReply,
                                                      const GetKeyValuesReply& restoredReply,
                                                      KeyRange rangeToRead,
                                                      Version version,
                                                      KeyRange claimRange,
                                                      Key& lastKey,
                                                      int64_t& numValidatedKeys) {
	std::vector<std::string> errors;
	int sourceIdx = 0;
	int restoredIdx = 0;

	TraceEvent(auditRestoreVerboseEventSev(), "SSAuditRestoreCompare", thisServerID)
	    .detail("AuditID", auditID)
	    .detail("SourceKeys", sourceReply.data.size())
	    .detail("RestoredKeys", restoredReply.data.size())
	    .detail("RangeToRead", rangeToRead)
	    .detail("Version", version);

	// Log first few keys from both sets for debugging
	if (!sourceReply.data.empty()) {
		TraceEvent(auditRestoreVerboseEventSev(), "SSAuditRestoreCompareSourceKeys", thisServerID)
		    .detail("FirstSourceKey", sourceReply.data[0].key)
		    .detail("LastSourceKey", sourceReply.data[sourceReply.data.size() - 1].key);
	}
	if (!restoredReply.data.empty()) {
		TraceEvent(auditRestoreVerboseEventSev(), "SSAuditRestoreCompareRestoredKeys", thisServerID)
		    .detail("FirstRestoredKey", restoredReply.data[0].key)
		    .detail("LastRestoredKey", restoredReply.data[restoredReply.data.size() - 1].key);
	}

	TraceEvent(auditRestoreVerboseEventSev(), "SSAuditRestoreCompareStart", thisServerID)
	    .detail("SourceSize", sourceReply.data.size())
	    .detail("RestoredSize", restoredReply.data.size())
	    .detail("SourceMore", sourceReply.more)
	    .detail("RestoredMore", restoredReply.more);

	while (sourceIdx < sourceReply.data.size() && restoredIdx < restoredReply.data.size()) {
		KeyValueRef sourceKV = sourceReply.data[sourceIdx];
		KeyValueRef restoredKV = restoredReply.data[restoredIdx];

		// Remove the restore prefix from restored key to compare
		Key restoredKeyWithoutPrefix = restoredKV.key.removePrefix(validateRestoreLogKeys.begin);

		if (sourceKV.key == restoredKeyWithoutPrefix) {
			// Keys match, compare values
			if (sourceKV.value != restoredKV.value) {
				std::string error = format("Value Mismatch for Key %s: source value: %s, restored value: %s",
				                           Traceable<StringRef>::toString(sourceKV.key).c_str(),
				                           Traceable<StringRef>::toString(sourceKV.value).c_str(),
				                           Traceable<StringRef>::toString(restoredKV.value).c_str());
				TraceEvent(SevError, "SSAuditRestoreError", thisServerID)
				    .setMaxFieldLength(-1)
				    .setMaxEventLength(-1)
				    .detail("AuditId", auditID)
				    .detail("AuditRange", auditRange)
				    .detail("ErrorMessage", error)
				    .detail("Version", version)
				    .detail("ClaimRange", claimRange);
				errors.push_back(error);
				break;
			}
			lastKey = sourceKV.key;
			++numValidatedKeys;
			++sourceIdx;
			++restoredIdx;
		} else if (sourceKV.key < restoredKeyWithoutPrefix) {
			// Source key missing from restored data
			std::string error =
			    format("Missing key in restored data: %s", Traceable<StringRef>::toString(sourceKV.key).c_str());
			TraceEvent(SevError, "SSAuditRestoreError", thisServerID)
			    .setMaxFieldLength(-1)
			    .setMaxEventLength(-1)
			    .detail("AuditId", auditID)
			    .detail("AuditRange", auditRange)
			    .detail("ErrorMessage", error)
			    .detail("Version", version)
			    .detail("ClaimRange", claimRange);
			errors.push_back(error);
			break;
		} else {
			// Extra key in restored data (treat as validation error)
			std::string error =
			    format("Extra key in restored data: %s", Traceable<StringRef>::toString(restoredKV.key).c_str());
			TraceEvent(SevError, "SSAuditRestoreError", thisServerID)
			    .setMaxFieldLength(-1)
			    .setMaxEventLength(-1)
			    .detail("AuditId", auditID)
			    .detail("AuditRange", auditRange)
			    .detail("ErrorMessage", error)
			    .detail("ExtraRestoredKey", restoredKV.key)
			    .detail("NextSourceKey", sourceKV.key)
			    .detail("Version", version)
			    .detail("ClaimRange", claimRange);
			errors.push_back(error);
			break;
		}
	}

	// Check for any remaining source keys that are missing from restored data
	// Only report as error if BOTH source and restored have no more data coming.
	// We require !sourceReply.more because if there's more source data to fetch,
	// we can't definitively say keys are missing until we've seen all source data.
	if (errors.empty() && sourceIdx < sourceReply.data.size() && !sourceReply.more && !restoredReply.more) {
		std::string error = format("Missing key(s) in restored data, next source key: %s",
		                           Traceable<StringRef>::toString(sourceReply.data[sourceIdx].key).c_str());
		TraceEvent(SevError, "SSAuditRestoreError", thisServerID)
		    .setMaxFieldLength(-1)
		    .setMaxEventLength(-1)
		    .detail("AuditId", auditID)
		    .detail("AuditRange", auditRange)
		    .detail("ErrorMessage", error)
		    .detail("Version", version)
		    .detail("ClaimRange", claimRange);
		errors.push_back(error);
	}

	// Check for any remaining restored keys that don't have matching source keys. As with missing source keys
	// above, this is only conclusive once the source has no more data either: a source read can come back short
	// with more=true (the storage reply limit ends it) while the restored read is already complete.
	if (errors.empty() && restoredIdx < restoredReply.data.size() && !sourceReply.more && !restoredReply.more) {
		// Extra keys found in restored data - treat as validation error
		std::string error = format("Extra key(s) in restored data, first extra key: %s",
		                           Traceable<StringRef>::toString(restoredReply.data[restoredIdx].key).c_str());
		TraceEvent(SevError, "SSAuditRestoreError", thisServerID)
		    .setMaxFieldLength(-1)
		    .setMaxEventLength(-1)
		    .detail("AuditId", auditID)
		    .detail("AuditRange", auditRange)
		    .detail("ErrorMessage", error)
		    .detail("ExtraKeyCount", restoredReply.data.size() - restoredIdx)
		    .detail("FirstExtraKey", restoredReply.data[restoredIdx].key)
		    .detail("Version", version)
		    .detail("ClaimRange", claimRange);
		errors.push_back(error);
	}

	TraceEvent(auditRestoreVerboseEventSev(), "SSAuditRestoreCompareEnd", thisServerID)
	    .detail("SourceIdx", sourceIdx)
	    .detail("RestoredIdx", restoredIdx)
	    .detail("SourceSize", sourceReply.data.size())
	    .detail("RestoredSize", restoredReply.data.size())
	    .detail("LastKey", printable(lastKey))
	    .detail("ErrorCount", errors.size());

	return errors;
}

Future<Void> auditRestoreQ(StorageServer* data, AuditStorageRequest req) {
	ASSERT(req.getType() == AuditType::ValidateRestore);
	co_await data->serveAuditStorageParallelismLock.take(TaskPriority::DefaultYield);
	FlowLock::Releaser holder(data->serveAuditStorageParallelismLock);

	TraceEvent(SevInfo, "SSAuditRestoreBegin", data->thisServerID)
	    .detail("AuditID", req.id)
	    .detail("AuditRange", req.range)
	    .detail("AuditType", req.type);

	// Validate that req.range is within normalKeys (user keys only)
	if (!normalKeys.contains(req.range)) {
		TraceEvent(SevError, "SSAuditRestoreInvalidRange", data->thisServerID)
		    .detail("AuditID", req.id)
		    .detail("AuditRange", req.range)
		    .detail("Error", "Range must be within normalKeys");
		req.reply.sendError(audit_storage_failed());
		co_return;
	}

	AuditStorageState res(req.id, req.getType());
	std::vector<std::string> errors;
	Version version{ 0 };
	KeyRange rangeToRead = req.range;
	Key rangeToReadBegin = req.range.begin;
	KeyRange claimRange;
	int limit = SERVER_KNOBS->AUDIT_RESTORE_BATCH_KEY_LIMIT; // Use knob instead of hardcoded 10K
	// Ceiling of an adaptive budget, not a fixed batch size. Deliberately not
	// CLIENT_KNOBS->REPLY_BYTE_LIMIT, which is what silently defeated the key limit above; see that knob
	// and nextAuditBatchBytes().
	const int limitBytesCeiling = SERVER_KNOBS->AUDIT_RESTORE_BATCH_BYTE_LIMIT;
	const int limitBytesFloor = std::min<int>(limitBytesCeiling, SERVER_KNOBS->AUDIT_RESTORE_BATCH_BYTE_LIMIT_MIN);
	// Seeded through nextAuditBatchBytes() so a nonsensical knob pair cannot put the FIRST batch outside
	// the window. Returns the ceiling unchanged for any sane configuration.
	int limitBytes = nextAuditBatchBytes(limitBytesCeiling, true, limitBytesFloor, limitBytesCeiling);
	int consecutiveRetries = 0;
	int64_t totalRetryableErrors = 0;
	// Jittered geometric backoff on the house knobs (DEFAULT_BACKOFF -> DEFAULT_MAX_BACKOFF at
	// BACKOFF_GROWTH_RATE), reset on success so an audit that hits an occasional retry does not ratchet
	// to the maximum and stay there.
	Backoff retryBackoff;
	int64_t readBytes = 0;
	Error nonRetryableError;
	int64_t numValidatedKeys = 0;
	int64_t validatedBytes = 0;
	int64_t lastPersistBytes = 0; // Track when we last persisted progress
	bool complete = false;
	double startTime = now();
	// Time spent blocked on the audit rate limiter, which is now shared per server rather than per task.
	double rateLimiterTotalWaitTime = 0;
	// Server-wide, not per-task: see StorageServer::auditStorageRateLimiter.
	Reference<IRateControl> rateLimiter = data->auditStorageRateLimiter;

	{
		Optional<Error> err;
		try {
			while (true) {
				// Snapshot every piece of per-attempt state: a retryable failure re-reads this same batch
				// from the same start key. `complete` matters most -- a stale true would end the audit
				// early and report Complete over a range never fully read; only the persist block's
				// !complete guard makes that unreachable today.
				const int64_t batchStartValidatedKeys = numValidatedKeys;
				const int64_t batchStartValidatedBytes = validatedBytes;
				const int64_t batchStartPersistBytes = lastPersistBytes;
				const bool batchStartComplete = complete;
				try {
					readBytes = 0;
					rangeToRead = KeyRangeRef(rangeToReadBegin, req.range.end);
					ASSERT(!rangeToRead.empty());

					TraceEvent(SevDebug, "SSAuditRestoreNewRoundBegin", data->thisServerID)
					    .suppressFor(10.0)
					    .detail("AuditID", req.id)
					    .detail("AuditRange", req.range)
					    .detail("ReadRangeBegin", rangeToReadBegin)
					    .detail("ReadRangeEnd", req.range.end);

					errors.clear();

					// Read at a fresh cluster version rather than this server's own. A server that lags can have a
					// version older than data committed before the audit started (e.g. the restore being
					// validated), which would then look missing.
					{
						Transaction versionTr(data->cx);
						versionTr.setOption(FDBTransactionOptions::READ_LOCK_AWARE);
						Version readVersion = co_await versionTr.getReadVersion();
						version = readVersion;
					}

					// Fetch both source and restored data
					std::pair<GetKeyValuesReply, GetKeyValuesReply> replyPair =
					    co_await fetchSourceAndRestoredData(data, rangeToRead, version, limit, limitBytes);
					GetKeyValuesReply sourceReply = replyPair.first;
					GetKeyValuesReply restoredReply = replyPair.second;

					readBytes = sourceReply.data.expectedSize() + restoredReply.data.expectedSize();
					validatedBytes += readBytes;

					// The restored copy is only kept stable while the audit runs; afterwards the caller may clear or
					// rewrite it, which a task that arrives late would report as corruption. Checking after the reads
					// means any difference found below was read while the audit was still running.
					co_await checkAuditRunning(data->cx, req.getType(), req.id);

					// FAST-PATH: Detect completely empty sides early and fail immediately.
					// This prevents iterating through millions of keys when one side is empty.

					// Case 1: Baseline (restored) is completely empty but source has data
					// This catches the case where mode=BOTH backup created empty range files.
					if (numValidatedKeys == 0 && restoredReply.data.empty() && !restoredReply.more &&
					    !sourceReply.data.empty()) {
						std::string error = format(
						    "Baseline restore data is completely empty but source has %d keys! "
						    "This likely means the backup's range file snapshot was empty (mode=BOTH bug). "
						    "First source key: %s",
						    sourceReply.data.size(),
						    !sourceReply.data.empty() ? Traceable<StringRef>::toString(sourceReply.data[0].key).c_str()
						                              : "N/A");
						TraceEvent(SevError, "SSAuditRestoreEmptyBaseline", data->thisServerID)
						    .detail("AuditID", req.id)
						    .detail("AuditRange", req.range)
						    .detail("SourceKeyCount", sourceReply.data.size())
						    .detail("RestoredKeyCount", restoredReply.data.size())
						    .detail("ErrorMessage", error);
						errors.push_back(error);
						break; // Exit loop immediately
					}

					// Case 2: Source (bulkload restore) is completely empty but baseline has data
					// This catches the case where bulkload restore failed but baseline worked.
					if (numValidatedKeys == 0 && sourceReply.data.empty() && !sourceReply.more &&
					    !restoredReply.data.empty()) {
						std::string error =
						    format("Bulkload restore data is completely empty but baseline has %d keys! "
						           "This likely means the bulkload restore failed. "
						           "First baseline key: %s",
						           restoredReply.data.size(),
						           !restoredReply.data.empty()
						               ? Traceable<StringRef>::toString(restoredReply.data[0].key).c_str()
						               : "N/A");
						TraceEvent(SevError, "SSAuditRestoreEmptySource", data->thisServerID)
						    .detail("AuditID", req.id)
						    .detail("AuditRange", req.range)
						    .detail("SourceKeyCount", sourceReply.data.size())
						    .detail("RestoredKeyCount", restoredReply.data.size())
						    .detail("ErrorMessage", error);
						errors.push_back(error);
						break; // Exit loop immediately
					}

					// Check if we've completed reading
					if (!sourceReply.more) {
						complete = true;
					}

					// Compare source data with restored data
					claimRange = rangeToRead;
					Key lastKey = rangeToRead.begin;
					errors = compareSourceAndRestoredData(data->thisServerID,
					                                      req.id,
					                                      req.range,
					                                      sourceReply,
					                                      restoredReply,
					                                      rangeToRead,
					                                      version,
					                                      claimRange,
					                                      lastKey,
					                                      numValidatedKeys);

					// Update progress in the database (only persist periodically to reduce transaction overhead)
					KeyRange completeRange = Standalone(KeyRangeRef(rangeToRead.begin, keyAfter(lastKey)));
					bool shouldPersist =
					    (validatedBytes - lastPersistBytes) >= SERVER_KNOBS->AUDIT_PROGRESS_PERSIST_BYTES_INTERVAL;
					if (!complete && shouldPersist && !completeRange.empty() &&
					    claimRange.begin == completeRange.begin) {
						claimRange = claimRange & completeRange;
						AuditStorageState progressState(req.id, claimRange, req.getType());
						progressState.setPhase(AuditPhase::Running);
						progressState.ddId = req.ddId;
						progressState.auditServerId = data->thisServerID;
						co_await persistAuditStateByRange(data->cx, progressState);
						lastPersistBytes = validatedBytes;
					}

					// Apply rate limiting. The limiter is shared by every concurrent audit task on this
					// server, so unlike the old per-task limiter it can actually bind; account for the
					// wait so a throttled audit is distinguishable from a slow one.
					const double rateLimiterBeforeWaitTime = now();
					co_await rateLimiter->getAllowance(readBytes);
					rateLimiterTotalWaitTime += now() - rateLimiterBeforeWaitTime;

					// If errors found or complete, break
					if (!errors.empty() || complete) {
						break;
					}

					// Move to next range
					rangeToReadBegin = keyAfter(lastKey);
					// The batch succeeded, so let the byte budget grow back toward its ceiling.
					consecutiveRetries = 0;
					retryBackoff = Backoff();
					limitBytes = nextAuditBatchBytes(limitBytes, true, limitBytesFloor, limitBytesCeiling);
					if (rangeToReadBegin >= req.range.end) {
						complete = true;
						break;
					}

				} catch (Error& e) {
					if (e.code() == error_code_actor_cancelled) {
						throw e;
					}
					nonRetryableError = e;
				}
				// Handle errors outside catch — co_await not allowed in handlers
				if (nonRetryableError.isValid() && nonRetryableError.code() != error_code_success) {
					if (auditReadCanRetry(nonRetryableError)) {
						// This batch is retried from the same start key, so undo its partial accounting.
						numValidatedKeys = batchStartValidatedKeys;
						validatedBytes = batchStartValidatedBytes;
						lastPersistBytes = batchStartPersistBytes;
						complete = batchStartComplete;
						const int retriedBytes = limitBytes;
						limitBytes = nextAuditBatchBytes(limitBytes, false, limitBytesFloor, limitBytesCeiling);
						// A flat 1s per retry was pure latency when the remedy is a smaller batch, and
						// these can number in the thousands per server.
						++consecutiveRetries;
						++totalRetryableErrors;
						// Suppressed, with the running total reported in SSAuditRestoreComplete. Retrying
						// is the normal path -- the budget halving above exists because these are expected.
						// Event name kept for greps.
						TraceEvent(SevWarn, "SSAuditRestoreRetryableError", data->thisServerID)
						    .suppressFor(10.0)
						    .detail("AuditID", req.id)
						    .detail("Error", nonRetryableError.what())
						    .detail("Version", version)
						    .detail("Range", rangeToRead)
						    .detail("BatchBytes", retriedBytes)
						    .detail("NextBatchBytes", limitBytes)
						    .detail("ConsecutiveRetries", consecutiveRetries)
						    .detail("TotalRetryableErrors", totalRetryableErrors);
						nonRetryableError = Error();
						co_await retryBackoff.onError();
						continue;
					}
					throw nonRetryableError;
				}
			}

			// Set final state
			if (!errors.empty()) {
				res.setPhase(AuditPhase::Error);
				res.error = errors[0]; // Report first error
				res.range = req.range;
				TraceEvent(SevWarn, "SSAuditRestoreComplete", data->thisServerID)
				    .detail("AuditID", req.id)
				    .detail("AuditRange", req.range)
				    .detail("Complete", complete)
				    .detail("ValidationErrors", errors.size())
				    .detail("NumValidatedKeys", numValidatedKeys)
				    .detail("ValidatedBytes", validatedBytes)
				    .detail("Duration", now() - startTime)
				    .detail("RateLimiterTotalWaitTime", rateLimiterTotalWaitTime)
				    .detail("FinalBatchBytes", limitBytes)
				    .detail("TotalRetryableErrors", totalRetryableErrors);
			} else {
				res.setPhase(AuditPhase::Complete);
				res.range = req.range;
				TraceEvent(SevInfo, "SSAuditRestoreComplete", data->thisServerID)
				    .detail("AuditID", req.id)
				    .detail("AuditRange", req.range)
				    .detail("Complete", complete)
				    .detail("NumValidatedKeys", numValidatedKeys)
				    .detail("ValidatedBytes", validatedBytes)
				    .detail("Duration", now() - startTime)
				    .detail("RateLimiterTotalWaitTime", rateLimiterTotalWaitTime)
				    .detail("FinalBatchBytes", limitBytes)
				    .detail("TotalRetryableErrors", totalRetryableErrors);
			}

			// Persist final audit state
			res.ddId = req.ddId;
			res.auditServerId = data->thisServerID;
			co_await persistAuditStateByRange(data->cx, res);

		} catch (Error& e) {
			err = e;
		}
		if (err.present()) {
			Error e = err.get();
			if (e.code() == error_code_actor_cancelled) {
				throw e;
			}
			// Cancellation / outdated: reply to DD and exit without crashing the storage server.
			if (e.code() == error_code_audit_storage_cancelled) {
				req.reply.sendError(audit_storage_cancelled());
				co_return;
			}
			if (e.code() == error_code_audit_storage_task_outdated) {
				req.reply.sendError(audit_storage_task_outdated());
				co_return;
			}
			// Send retryable errors back to DD so it can retry with correct SS
			if (e.code() == error_code_wrong_shard_server) {
				req.reply.sendError(e);
				co_return;
			}
			res.setPhase(AuditPhase::Error);
			res.error = e.what();
			res.range = req.range;
			TraceEvent(SevWarn, "SSAuditRestoreError", data->thisServerID)
			    .errorUnsuppressed(e)
			    .detail("AuditID", req.id)
			    .detail("AuditRange", req.range);
			res.ddId = req.ddId;
			res.auditServerId = data->thisServerID;
			// Guard the error-persist so a cancellation racing the persist can't escape and fail the SS.
			try {
				co_await persistAuditStateByRange(data->cx, res);
			} catch (Error& e2) {
				if (e2.code() == error_code_actor_cancelled) {
					throw e2;
				}
				req.reply.sendError(e2.code() == error_code_audit_storage_cancelled ? audit_storage_cancelled()
				                                                                    : audit_storage_failed());
				co_return;
			}
		}
	}

	req.reply.send(res);
}

// RangeDigest audit: fold every key-value the storage server locally owns in req.range into an
// additive content digest (see RangeDigest.h). No data leaves the server; only the 32-byte digest
// plus kv/byte counts are persisted per range. DD combines the per-range digests into a cluster
// root. Assumes a quiescent cluster (each batch reads the server's current version).
Future<Void> auditRangeDigestQ(StorageServer* data, AuditStorageRequest req) {
	ASSERT(req.getType() == AuditType::RangeDigest);
	co_await data->serveAuditStorageParallelismLock.take(TaskPriority::DefaultYield);
	FlowLock::Releaser holder(data->serveAuditStorageParallelismLock);

	TraceEvent(SevInfo, "SSAuditRangeDigestBegin", data->thisServerID)
	    .detail("AuditID", req.id)
	    .detail("AuditRange", req.range)
	    .detail("AuditType", req.type);

	// RangeDigest is only meaningful over user keys.
	if (!normalKeys.contains(req.range)) {
		TraceEvent(SevError, "SSAuditRangeDigestInvalidRange", data->thisServerID)
		    .detail("AuditID", req.id)
		    .detail("AuditRange", req.range)
		    .detail("Error", "Range must be within normalKeys");
		req.reply.sendError(audit_storage_failed());
		co_return;
	}

	AuditStorageState res(req.id, req.getType());
	RangeDigest digest; // additive accumulator over the whole of req.range
	int64_t kvCount = 0;
	int64_t byteCount = 0;
	Version version{ 0 };
	KeyRange rangeToRead = req.range;
	Key rangeToReadBegin = req.range.begin;
	int limit = SERVER_KNOBS->AUDIT_RESTORE_BATCH_KEY_LIMIT;
	// Ceiling of an adaptive budget, not a fixed batch size. Deliberately not
	// CLIENT_KNOBS->REPLY_BYTE_LIMIT, a per-RPC-reply cap reached long before the key limit above at any
	// realistic record size, which would make that key limit unreachable; see nextAuditBatchBytes().
	const int limitBytesCeiling = SERVER_KNOBS->AUDIT_RESTORE_BATCH_BYTE_LIMIT;
	const int limitBytesFloor = std::min<int>(limitBytesCeiling, SERVER_KNOBS->AUDIT_RESTORE_BATCH_BYTE_LIMIT_MIN);
	// Seeded through nextAuditBatchBytes() so a nonsensical knob pair cannot put the FIRST batch outside
	// the window. Returns the ceiling unchanged for any sane configuration.
	int limitBytes = nextAuditBatchBytes(limitBytesCeiling, true, limitBytesFloor, limitBytesCeiling);
	int64_t readBytes = 0;
	int consecutiveRetries = 0;
	int64_t totalRetryableErrors = 0;
	// Jittered geometric backoff on the house knobs, reset on success so an audit that hits an occasional
	// retry does not ratchet to the maximum and stay there.
	Backoff retryBackoff;
	bool complete = false;
	double startTime = now();
	// Time blocked on the audit rate limiter, reported so a throttled digest is distinguishable from a
	// slow one.
	double rateLimiterTotalWaitTime = 0;
	Error nonRetryableError;
	// Server-wide, not per-task: see StorageServer::auditStorageRateLimiter.
	Reference<IRateControl> rateLimiter = data->auditStorageRateLimiter;

	{
		Optional<Error> err;
		try {
			while (true) {
				// Snapshot the accumulator: a retryable failure re-reads this same batch from the same
				// start key, and the additive digest has no inverse, so the only way to undo a partial fold
				// is to restore the pre-batch state.
				const RangeDigest batchStartDigest = digest;
				const int64_t batchStartKvCount = kvCount;
				const int64_t batchStartByteCount = byteCount;
				try {
					readBytes = 0;
					rangeToRead = KeyRangeRef(rangeToReadBegin, req.range.end);
					ASSERT(!rangeToRead.empty());

					// Quiescent-cluster assumption: read this server's current version each batch.
					version = data->version.get();

					GetKeyValuesRequest localReq;
					localReq.begin = firstGreaterOrEqual(rangeToRead.begin);
					localReq.end = firstGreaterOrEqual(rangeToRead.end);
					localReq.limit = limit;
					localReq.limitBytes = limitBytes;
					localReq.version = version;
					localReq.tags = TagSet();
					data->actors.add(getKeyValuesQ(data, localReq));
					GetKeyValuesReply reply = co_await localReq.reply.getFuture();
					if (reply.error.present()) {
						throw reply.error.get();
					}

					for (int i = 0; i < reply.data.size(); ++i) {
						const KeyValueRef& kv = reply.data[i];
						digest.addKeyValue(kv.key, kv.value);
						++kvCount;
						byteCount += kv.key.size() + kv.value.size();
					}
					readBytes = reply.data.expectedSize();

					const double rateLimiterBeforeWaitTime = now();
					co_await rateLimiter->getAllowance(readBytes);
					rateLimiterTotalWaitTime += now() - rateLimiterBeforeWaitTime;

					if (!reply.more || reply.data.empty()) {
						complete = true;
						break;
					}
					rangeToReadBegin = keyAfter(reply.data.back().key);
					// The batch succeeded, so let the byte budget grow back toward its ceiling.
					consecutiveRetries = 0;
					retryBackoff = Backoff();
					limitBytes = nextAuditBatchBytes(limitBytes, true, limitBytesFloor, limitBytesCeiling);
					if (rangeToReadBegin >= req.range.end) {
						complete = true;
						break;
					}
				} catch (Error& e) {
					if (e.code() == error_code_actor_cancelled) {
						throw e;
					}
					nonRetryableError = e;
				}
				// co_await is not allowed inside a catch handler; handle retry here.
				if (nonRetryableError.isValid() && nonRetryableError.code() != error_code_success) {
					if (auditReadCanRetry(nonRetryableError)) {
						// This batch is retried from the same start key, so undo its partial fold.
						digest = batchStartDigest;
						kvCount = batchStartKvCount;
						byteCount = batchStartByteCount;
						const int retriedBytes = limitBytes;
						limitBytes = nextAuditBatchBytes(limitBytes, false, limitBytesFloor, limitBytesCeiling);
						++consecutiveRetries;
						++totalRetryableErrors;
						// Suppressed, with the running total reported in SSAuditRangeDigestComplete: retrying
						// is an expected path, and the budget halving above is the actual remedy.
						TraceEvent(SevWarn, "SSAuditRangeDigestRetryableError", data->thisServerID)
						    .suppressFor(10.0)
						    .detail("AuditID", req.id)
						    .detail("Error", nonRetryableError.what())
						    .detail("Version", version)
						    .detail("Range", rangeToRead)
						    .detail("BatchBytes", retriedBytes)
						    .detail("NextBatchBytes", limitBytes)
						    .detail("ConsecutiveRetries", consecutiveRetries)
						    .detail("TotalRetryableErrors", totalRetryableErrors);
						nonRetryableError = Error();
						co_await retryBackoff.onError();
						continue;
					}
					throw nonRetryableError;
				}
			}

			res.setPhase(AuditPhase::Complete);
			res.range = req.range;
			res.digest = digest.bytes();
			res.kvCount = kvCount;
			res.byteCount = byteCount;
			res.ddId = req.ddId;
			res.auditServerId = data->thisServerID;
			TraceEvent(SevInfo, "SSAuditRangeDigestComplete", data->thisServerID)
			    .detail("AuditID", req.id)
			    .detail("AuditRange", req.range)
			    .detail("Complete", complete)
			    .detail("KVCount", kvCount)
			    .detail("Bytes", byteCount)
			    .detail("Digest", digest.toHex())
			    .detail("Duration", now() - startTime)
			    .detail("RateLimiterTotalWaitTime", rateLimiterTotalWaitTime)
			    .detail("TotalRetryableErrors", totalRetryableErrors);
			co_await persistAuditStateByRange(data->cx, res);

		} catch (Error& e) {
			err = e;
		}
		if (err.present()) {
			Error e = err.get();
			if (e.code() == error_code_actor_cancelled) {
				throw e;
			}
			// Cancellation / outdated / ownership shift: reply to DD and exit WITHOUT crashing the
			// storage server. Every other SS audit actor handles these at the top level the same way
			// (see auditStorageServerShardQ / auditStorageShardReplicaQ); letting audit_storage_cancelled
			// escape here would surface as a SevError StorageServerFailed.
			if (e.code() == error_code_audit_storage_cancelled) {
				req.reply.sendError(audit_storage_cancelled());
				co_return;
			}
			if (e.code() == error_code_audit_storage_task_outdated) {
				req.reply.sendError(audit_storage_task_outdated());
				co_return;
			}
			// Let DD retry against the correct server if ownership shifted mid-audit.
			if (e.code() == error_code_wrong_shard_server) {
				req.reply.sendError(e);
				co_return;
			}
			res.setPhase(AuditPhase::Error);
			res.error = e.what();
			res.range = req.range;
			TraceEvent(SevWarn, "SSAuditRangeDigestError", data->thisServerID)
			    .errorUnsuppressed(e)
			    .detail("AuditID", req.id)
			    .detail("AuditRange", req.range);
			res.ddId = req.ddId;
			res.auditServerId = data->thisServerID;
			// Guard the error-persist: if the audit was cancelled while we were recording the error,
			// persistAuditStateByRange throws audit_storage_cancelled. Swallow it (reply + exit) so it
			// cannot escape the actor and fail the storage server.
			try {
				co_await persistAuditStateByRange(data->cx, res);
			} catch (Error& e2) {
				if (e2.code() == error_code_actor_cancelled) {
					throw e2;
				}
				req.reply.sendError(e2.code() == error_code_audit_storage_cancelled ? audit_storage_cancelled()
				                                                                    : audit_storage_failed());
				co_return;
			}
		}
	}

	req.reply.send(res);
}

Future<Void> auditStorageShardReplicaQ(StorageServer* data, AuditStorageRequest req) {
	ASSERT(req.getType() == AuditType::ValidateHA || req.getType() == AuditType::ValidateReplica);
	co_await data->serveAuditStorageParallelismLock.take(TaskPriority::DefaultYield);
	FlowLock::Releaser holder(data->serveAuditStorageParallelismLock);

	TraceEvent(SevInfo, "SSAuditStorageShardReplicaBegin", data->thisServerID)
	    .detail("AuditID", req.id)
	    .detail("AuditRange", req.range)
	    .detail("AuditType", req.type)
	    .detail("TargetServers", describe(req.targetServers));

	AuditStorageState res(req.id, req.getType()); // we will set range of audit later
	std::vector<Optional<Value>> serverListValues;
	std::vector<Future<ErrorOr<GetKeyValuesReply>>> fs;
	std::vector<std::string> errors;
	Version version{ 0 };
	Transaction tr(data->cx);
	KeyRange rangeToRead = req.range;
	Key rangeToReadBegin = req.range.begin;
	KeyRange claimRange;
	int limit = 1e4;
	int limitBytes = CLIENT_KNOBS->REPLY_BYTE_LIMIT;
	int64_t readBytes = 0;
	int64_t numValidatedKeys = 0;
	int64_t validatedBytes = 0;
	bool complete = false;
	int64_t checkTimes = 0;
	double startTime = now();
	double lastRateLimiterWaitTime = 0;
	double rateLimiterBeforeWaitTime = 0;
	double rateLimiterTotalWaitTime = 0;
	// Server-wide, not per-task: see StorageServer::auditStorageRateLimiter.
	Reference<IRateControl> rateLimiter = data->auditStorageRateLimiter;
	try {
		while (true) {
			{
				Optional<Error> err;
				try {
					readBytes = 0;
					rangeToRead = KeyRangeRef(rangeToReadBegin, req.range.end);
					ASSERT(!rangeToRead.empty());

					TraceEvent(SevDebug, "SSAuditStorageShardReplicaNewRoundBegin", data->thisServerID)
					    .suppressFor(10.0)
					    .detail("AuditID", req.id)
					    .detail("AuditRange", req.range)
					    .detail("AuditType", req.type)
					    .detail("ReadRangeBegin", rangeToReadBegin)
					    .detail("ReadRangeEnd", req.range.end);
					serverListValues.clear();
					errors.clear();
					fs.clear();
					tr.reset();
					tr.setOption(FDBTransactionOptions::PRIORITY_SYSTEM_IMMEDIATE);
					tr.setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
					tr.setOption(FDBTransactionOptions::LOCK_AWARE);

					// Get SS interfaces
					std::vector<Future<Optional<Value>>> serverListEntries;
					for (const UID& id : req.targetServers) {
						if (id != data->thisServerID) {
							serverListEntries.push_back(tr.get(serverListKeyFor(id)));
						}
					}
					serverListValues = co_await getAll(serverListEntries);

					// Decide version to compare
					version = co_await tr.getReadVersion();

					// Read remote servers
					for (const auto& v : serverListValues) {
						if (!v.present()) {
							TraceEvent(SevWarn, "SSAuditStorageShardReplicaRemoteServerNotFound", data->thisServerID)
							    .detail("AuditID", req.id)
							    .detail("AuditRange", req.range)
							    .detail("AuditType", req.type);
							throw audit_storage_failed();
						}
						StorageServerInterface remoteServer = decodeServerListValue(v.get());
						GetKeyValuesRequest req;
						req.begin = firstGreaterOrEqual(rangeToRead.begin);
						req.end = firstGreaterOrEqual(rangeToRead.end);
						req.limit = limit;
						req.limitBytes = limitBytes;
						req.version = version;
						req.tags = TagSet();
						fs.push_back(remoteServer.getKeyValues.getReplyUnlessFailedFor(req, 2, 0));
					}

					// Read local server
					GetKeyValuesRequest localReq;
					localReq.begin = firstGreaterOrEqual(rangeToRead.begin);
					localReq.end = firstGreaterOrEqual(rangeToRead.end);
					localReq.limit = limit;
					localReq.limitBytes = limitBytes;
					localReq.version = version;
					localReq.tags = TagSet();
					data->actors.add(getKeyValuesQ(data, localReq));
					fs.push_back(errorOr(localReq.reply.getFuture()));
					std::vector<ErrorOr<GetKeyValuesReply>> reps = co_await getAll(fs);
					// Note: getAll() must keep the order of fs

					// Check read result
					for (int i = 0; i < reps.size(); ++i) {
						if (reps[i].isError()) {
							TraceEvent(SevWarn, "SSAuditStorageShardReplicaGetKeyValuesError", data->thisServerID)
							    .errorUnsuppressed(reps[i].getError())
							    .detail("AuditID", req.id)
							    .detail("AuditRange", req.range)
							    .detail("AuditType", req.type)
							    .detail("ReplyIndex", i)
							    .detail("RangeRead", rangeToRead)
							    .detail("TargetServers", describe(req.targetServers));
							throw reps[i].getError();
						}
						if (reps[i].get().error.present()) {
							TraceEvent(SevWarn, "SSAuditStorageShardReplicaGetKeyValuesError", data->thisServerID)
							    .errorUnsuppressed(reps[i].get().error.get())
							    .detail("AuditID", req.id)
							    .detail("AuditRange", req.range)
							    .detail("AuditType", req.type)
							    .detail("ReplyIndex", i)
							    .detail("RangeRead", rangeToRead)
							    .detail("TargetServers", describe(req.targetServers));
							throw reps[i].get().error.get();
						}
						readBytes = readBytes + reps[i].get().data.expectedSize();
						validatedBytes = validatedBytes + reps[i].get().data.expectedSize();
						// If any of reps finishes read, we think we complete
						// Even some rep does not finish read, this unfinished rep has more key than
						// the complete rep, which will lead to missKey inconsistency in
						// this round of check
						if (!reps[i].get().more) {
							complete = true;
						}
					}

					// Validation
					claimRange = rangeToRead;
					const GetKeyValuesReply& local = reps.back().get();
					if (serverListValues.size() != reps.size() - 1) {
						TraceEvent(g_network->isSimulated() ? SevError : SevWarnAlways,
						           "SSAuditStorageShardReplicaRepsLengthWrong",
						           data->thisServerID)
						    .detail("ServerListValuesSize", serverListValues.size())
						    .detail("RepsSize", reps.size());
						throw audit_storage_cancelled();
					}
					if (reps.size() == 1) {
						// if no other server to compare
						TraceEvent(SevWarn, "SSAuditStorageShardReplicaNothingToCompare", data->thisServerID)
						    .detail("AuditID", req.id)
						    .detail("AuditRange", req.range)
						    .detail("AuditType", req.type)
						    .detail("TargetServers", describe(req.targetServers));
						complete = true;
					}
					// Compare local and each remote one by one
					// The last one of reps is local, so skip it
					for (int repIdx = 0; repIdx < reps.size() - 1; repIdx++) {
						const GetKeyValuesReply& remote = reps[repIdx].get();
						// serverListValues and reps should be same order
						if (!serverListValues[repIdx].present()) { // if not, already throw audit_storage_failed
							TraceEvent(g_network->isSimulated() ? SevError : SevWarnAlways,
							           "SSAuditStorageShardReplicaRepIdxNotPresent",
							           data->thisServerID)
							    .detail("RepIdx", repIdx);
							throw audit_storage_cancelled();
						}
						const StorageServerInterface& remoteServer =
						    decodeServerListValue(serverListValues[repIdx].get());
						Key lastKey = rangeToRead.begin;
						const int end = std::min(local.data.size(), remote.data.size());
						bool missingKey = local.data.size() != remote.data.size();
						// Compare each key one by one
						std::string error;
						int i = 0;
						for (; i < end; ++i) {
							KeyValueRef remoteKV = remote.data[i];
							KeyValueRef localKV = local.data[i];
							if (!req.range.contains(remoteKV.key) || !req.range.contains(localKV.key)) {
								TraceEvent(SevWarn, "SSAuditStorageShardReplicaKeyOutOfRange", data->thisServerID)
								    .detail("AuditRange", req.range)
								    .detail("RemoteServer", remoteServer.toString())
								    .detail("LocalKey", localKV.key)
								    .detail("RemoteKey", remoteKV.key);
								throw wrong_shard_server();
							}
							// Check if mismatch
							if (remoteKV.key != localKV.key) {
								error = format("Key Mismatch: local server (%016llx): %s, remote server(%016llx) %s",
								               data->thisServerID.first(),
								               Traceable<StringRef>::toString(localKV.key).c_str(),
								               remoteServer.uniqueID.first(),
								               Traceable<StringRef>::toString(remoteKV.key).c_str());
								TraceEvent(SevError, "SSAuditStorageShardReplicaError", data->thisServerID)
								    .setMaxFieldLength(-1)
								    .setMaxEventLength(-1)
								    .detail("AuditId", req.id)
								    .detail("AuditRange", req.range)
								    .detail("ErrorMessage", error)
								    .detail("Version", version)
								    .detail("ClaimRange", claimRange);
								errors.push_back(error);
								break;
							} else if (remoteKV.value != localKV.value) {
								error = format(
								    "Value Mismatch for Key %s: local server (%016llx): %s, remote server(%016llx) %s",
								    Traceable<StringRef>::toString(localKV.key).c_str(),
								    data->thisServerID.first(),
								    Traceable<StringRef>::toString(localKV.value).c_str(),
								    remoteServer.uniqueID.first(),
								    Traceable<StringRef>::toString(remoteKV.value).c_str());
								TraceEvent(SevError, "SSAuditStorageShardReplicaError", data->thisServerID)
								    .setMaxFieldLength(-1)
								    .setMaxEventLength(-1)
								    .detail("AuditId", req.id)
								    .detail("AuditRange", req.range)
								    .detail("ErrorMessage", error)
								    .detail("Version", version)
								    .detail("ClaimRange", claimRange);
								errors.push_back(error);
								break;
							} else {
								TraceEvent(SevVerbose, "SSAuditStorageShardReplicaValidatedKey", data->thisServerID)
								    .detail("Key", localKV.key);
							}
							++numValidatedKeys;
							lastKey = localKV.key;
						}
						KeyRange completeRange = Standalone(KeyRangeRef(rangeToRead.begin, keyAfter(lastKey)));
						if (completeRange.empty() || claimRange.begin != completeRange.begin) {
							TraceEvent(g_network->isSimulated() ? SevError : SevWarnAlways,
							           "SSAuditStorageShardReplicaCompleteRangeUnexpected",
							           data->thisServerID)
							    .detail("ClaimRange", claimRange)
							    .detail("CompleteRange", completeRange);
							throw audit_storage_cancelled();
						}
						claimRange = claimRange & completeRange;
						if (!error.empty()) { // if key or value mismatch detected
							continue; // check next remote server
						}
						if (!local.more && !remote.more && local.data.size() == remote.data.size()) {
							continue; // check next remote server
						} else if (i >= local.data.size() && !local.more && i < remote.data.size()) {
							if (!missingKey) {
								TraceEvent(g_network->isSimulated() ? SevError : SevWarnAlways,
								           "SSAuditStorageShardReplicaMissingKeyUnexpected",
								           data->thisServerID);
							}
							std::string error =
							    format("Missing key(s) form local server (%lld), next key: %s, remote server(%016llx) ",
							           data->thisServerID.first(),
							           Traceable<StringRef>::toString(remote.data[i].key).c_str(),
							           remoteServer.uniqueID.first());
							TraceEvent(SevError, "SSAuditStorageShardReplicaError", data->thisServerID)
							    .setMaxFieldLength(-1)
							    .setMaxEventLength(-1)
							    .detail("AuditId", req.id)
							    .detail("AuditRange", req.range)
							    .detail("ErrorMessage", error)
							    .detail("Version", version)
							    .detail("ClaimRange", claimRange);
							errors.push_back(error);
							continue; // check next remote server
						} else if (i >= remote.data.size() && !remote.more && i < local.data.size()) {
							if (!missingKey) {
								TraceEvent(g_network->isSimulated() ? SevError : SevWarnAlways,
								           "SSAuditStorageShardReplicaMissingKeyUnexpected",
								           data->thisServerID);
							}
							std::string error =
							    format("Missing key(s) form remote server (%lld), next local server(%016llx) key: %s",
							           remoteServer.uniqueID.first(),
							           data->thisServerID.first(),
							           Traceable<StringRef>::toString(local.data[i].key).c_str());
							TraceEvent(SevError, "SSAuditStorageShardReplicaError", data->thisServerID)
							    .setMaxFieldLength(-1)
							    .setMaxEventLength(-1)
							    .detail("AuditId", req.id)
							    .detail("AuditRange", req.range)
							    .detail("ErrorMessage", error)
							    .detail("Version", version)
							    .detail("ClaimRange", claimRange);
							errors.push_back(error);
							continue; // check next remote server
						}
					}

					if (claimRange.end >= req.range.end) {
						complete = true;
					}

					TraceEvent(SevInfo, "SSAuditStorageStatisticValidateReplica", data->thisServerID)
					    .suppressFor(30.0)
					    .detail("AuditID", req.id)
					    .detail("AuditRange", req.range)
					    .detail("AuditType", req.type)
					    .detail("AuditServer", data->thisServerID)
					    .detail("ReplicaServers", req.targetServers)
					    .detail("CheckTimes", checkTimes)
					    .detail("NumValidatedKeys", numValidatedKeys)
					    .detail("CurrentValidatedInclusiveRange", claimRange)
					    .detail("CumulatedValidatedInclusiveRange", KeyRangeRef(req.range.begin, claimRange.end));

					// Return result
					if (!errors.empty()) {
						TraceEvent(SevError, "SSAuditStorageShardReplicaError", data->thisServerID)
						    .setMaxFieldLength(-1)
						    .setMaxEventLength(-1)
						    .detail("AuditId", req.id)
						    .detail("AuditRange", req.range)
						    .detail("ErrorCount", errors.size())
						    .detail("Version", version)
						    .detail("ClaimRange", claimRange);
						res.range = claimRange;
						res.setPhase(AuditPhase::Error);
						if (!req.ddId.isValid()) {
							TraceEvent(g_network->isSimulated() ? SevError : SevWarnAlways,
							           "SSAuditStorageShardReplicaDDIdInvalid",
							           data->thisServerID);
							throw audit_storage_cancelled();
						}
						res.ddId = req.ddId; // used to compare req.ddId with existing persisted ddId
						co_await persistAuditStateByRange(data->cx, res);
						req.reply.sendError(audit_storage_error());
						break;
					} else {
						if (complete || checkTimes % 100 == 0) {
							if (complete) {
								res.range = req.range;
							} else {
								res.range = Standalone(KeyRangeRef(req.range.begin, claimRange.end));
							}
							res.setPhase(AuditPhase::Complete);
							if (!req.ddId.isValid()) {
								TraceEvent(g_network->isSimulated() ? SevError : SevWarnAlways,
								           "SSAuditStorageShardReplicaDDIdInvalid",
								           data->thisServerID);
								throw audit_storage_cancelled();
							}
							res.ddId = req.ddId; // used to compare req.ddId with existing persisted ddId
							TraceEvent(SevInfo, "SSAuditStorageShardReplicaProgressPersist", data->thisServerID)
							    .suppressFor(10.0)
							    .detail("AuditId", req.id)
							    .detail("AuditRange", req.range)
							    .detail("AuditServer", data->thisServerID)
							    .detail("Progress", res.toString());
							co_await persistAuditStateByRange(data->cx, res);
						}
						// Expand persisted complete range
						if (complete) {
							req.reply.send(res);
							TraceEvent(SevInfo, "SSAuditStorageShardReplicaComplete", data->thisServerID)
							    .detail("AuditId", req.id)
							    .detail("AuditRange", req.range)
							    .detail("AuditServer", data->thisServerID)
							    .detail("ReplicaServers", req.targetServers)
							    .detail("ClaimRange", claimRange)
							    .detail("CompleteRange", res.range)
							    .detail("CheckTimes", checkTimes)
							    .detail("NumValidatedKeys", numValidatedKeys)
							    .detail("ValidatedBytes", validatedBytes)
							    .detail("RateLimiterTotalWaitTime", rateLimiterTotalWaitTime)
							    .detail("TotalTime", now() - startTime);
							break;
						} else {
							TraceEvent(SevInfo, "SSAuditStorageShardReplicaPartialDone", data->thisServerID)
							    .suppressFor(10.0)
							    .detail("AuditId", req.id)
							    .detail("AuditRange", req.range)
							    .detail("AuditServer", data->thisServerID)
							    .detail("ReplicaServers", req.targetServers)
							    .detail("ClaimRange", claimRange)
							    .detail("CompleteRange", res.range)
							    .detail("LastRateLimiterWaitTime", lastRateLimiterWaitTime)
							    .detail("RateLimiterTotalWaitTime", rateLimiterTotalWaitTime);
							rangeToReadBegin = claimRange.end;
						}
					}
				} catch (Error& e) {
					err = e;
				}
				if (err.present()) {
					co_await tr.onError(err.get());
				}
			}

			rateLimiterBeforeWaitTime = now();
			co_await rateLimiter->getAllowance(readBytes); // RateKeeping
			lastRateLimiterWaitTime = now() - rateLimiterBeforeWaitTime;
			rateLimiterTotalWaitTime = rateLimiterTotalWaitTime + lastRateLimiterWaitTime;
			++checkTimes;
		}

	} catch (Error& e) {
		if (e.code() == error_code_actor_cancelled) {
			co_return; // silently exit
		}
		TraceEvent(SevInfo, "SSAuditStorageShardReplicaFailed", data->thisServerID)
		    .errorUnsuppressed(e)
		    .detail("AuditId", req.id)
		    .detail("AuditRange", req.range)
		    .detail("AuditServer", data->thisServerID)
		    .detail("RateLimiterTotalWaitTime", rateLimiterTotalWaitTime)
		    .detail("TotalTime", now() - startTime);
		if (e.code() == error_code_audit_storage_cancelled) {
			req.reply.sendError(audit_storage_cancelled());
		} else if (e.code() == error_code_audit_storage_task_outdated) {
			req.reply.sendError(audit_storage_task_outdated());
		} else {
			req.reply.sendError(audit_storage_failed());
		}
	}
}

Future<Void> getRangeDataToDump(StorageServer* data,
                                KeyRange range,
                                Version version,
                                std::shared_ptr<RangeDumpRawData> output) {
	std::map<Key, Value> kvsToDump;
	output->arena = Arena();
	output->kvs.clear();
	output->sampled.clear();
	std::map<Key, Value> sample;
	output->kvsBytes = 0;
	Key beginKey = range.begin;
	output->lastKey = KeyRef(output->arena, range.begin);
	bool immediateError = true;
	// Accumulate data read from local storage to output->kvs and make sampling until any error presents
	while (true) {
		// Read data and stop for any error
		ErrorOr<GetKeyValuesReply> rep;
		try {
			GetKeyValuesRequest localReq;
			localReq.begin = firstGreaterOrEqual(beginKey);
			localReq.end = firstGreaterOrEqual(range.end);
			localReq.version = version;
			localReq.limit = SERVER_KNOBS->MOVE_SHARD_KRM_ROW_LIMIT;
			localReq.limitBytes = SERVER_KNOBS->MOVE_SHARD_KRM_BYTE_LIMIT;
			localReq.tags = TagSet();
			data->actors.add(getKeyValuesQ(data, localReq));
			rep = co_await errorOr(localReq.reply.getFuture());
			if (rep.isError()) {
				throw rep.getError();
			}
			if (rep.get().error.present()) {
				throw rep.get().error.get();
			}
		} catch (Error& e) {
			if (e.code() == error_code_actor_cancelled) {
				throw e;
			}
			TraceEvent(SevWarn, "SSBulkDumpRangeReadFailed", data->thisServerID)
			    .errorUnsuppressed(e)
			    .detail("Range", range)
			    .detail("BeginKey", beginKey)
			    .detail("Version", version)
			    .detail("FirstRead", immediateError);
			if (immediateError) {
				// Rethrow rather than collapsing into retry(): the caller gives up immediately on
				// wrong_shard_server -- a stale range assignment, which no amount of retrying against
				// this server can fix -- and retries anything else.
				throw e;
			}
			break;
		}

		// immediateError is used in case the read is failed at the first range
		immediateError = false;

		// Given the data, create KVS and sample. Stop if the accumulated data size is too large.
		for (const auto& kv : rep.get().data) { // TODO(BulkDump): directly read from special key space.
			Key key = KeyRef(output->arena, kv.key);
			Value value = ValueRef(output->arena, kv.value);
			output->lastKey = key;
			auto res = output->kvs.insert({ key, value });
			ASSERT(res.second);
			ByteSampleInfo sampleInfo = isKeyValueInSample(KeyValueRef(kv.key, kv.value));
			if (sampleInfo.inSample) {
				Value sampleValue = BinaryWriter::toValue(sampleInfo.sampledSize, Unversioned());
				auto resSample = output->sampled.insert({ key, ValueRef(output->arena, sampleValue) });
				ASSERT(resSample.second);
			}
			output->kvsBytes = output->kvsBytes + kv.expectedSize();
			if (output->kvsBytes >= SERVER_KNOBS->SS_BULKDUMP_BATCH_BYTES) {
				break;
			}
		}

		// Stop if no more data or having too large bytes
		if (output->kvsBytes >= SERVER_KNOBS->SS_BULKDUMP_BATCH_BYTES) {
			break;
		} else if (!rep.get().more) {
			output->lastKey = KeyRef(output->arena, range.end); // Use the range end as the output->lastKey
			break;
		}

		// Go to the next round
		beginKey = keyAfter(output->lastKey);
	}

	// A first-read failure throws from the catch above, so reaching here means at least one read
	// succeeded. immediateError is cleared immediately after the try/catch, before any other break.
	ASSERT(!immediateError);
}

// The SS actor handling bulk dump task sent from DD.
// The SS partitions the task range into batches and make progress on each batch one by one.
// Each batch is a subrange of the task range sent from DD.
// When SS completes one batch, SS persists the metadata indicating this batch range completed.
// If the SS fails on dumping a batch data, the SS will send an error to DD and the leftover files
// is cleaned up when this actor returns.
// In the case of SS crashes, the leftover files will be cleared at the init step when the SS restores.
// If the SS uploads any file with succeed but the blob store is actually stored, this inconsistency will
// be captured by DD and DD will retry to dump the problematic range with a new task.
// DD will retry later if it receives any error from SS.
// Upload the data for the range with the following path organization:
//  <rootRemote>/<JobId>/<TaskId>/<batchNum>/<dumpVersion>-manifest.sst
//	<rootRemote>/<JobId>/<TaskId>/<batchNum>/<dumpVersion>-data.sst
//	<rootRemote>/<JobId>/<TaskId>/<batchNum>/<dumpVersion>-sample.sst
// where rootRemote = req.bulkDumpState.remoteRoot, jobId = req.bulkDumpState.jobId, taskId = req.bulkDumpState.taskId,
// batchNum and dumpVersion are dynamically generated.
// Each task must have one manifest file.
// If the task's range is empty, data file and sample file do not exist
// If the task's data size is too small, the sample file may omitted
Future<Void> bulkDumpQ(StorageServer* data, BulkDumpRequest req) {
	co_await data->serveBulkDumpParallelismLock.take(TaskPriority::DefaultYield);
	FlowLock::Releaser holder(data->serveBulkDumpParallelismLock); // A SS can handle one bulkDump task at a time
	Key rangeBegin = req.bulkDumpState.getRange().begin;
	Key rangeEnd = req.bulkDumpState.getRange().end;
	BulkLoadTransportMethod transportMethod = req.bulkDumpState.getTransportMethod();
	BulkLoadType dumpType = req.bulkDumpState.getType();
	int64_t readBytes = 0;
	int retryCount = 0;
	uint64_t batchNum = 0;
	Version versionToDump{ 0 };
	std::shared_ptr<RangeDumpRawData> rangeDumpRawData;
	UID jobId = req.bulkDumpState.getJobId();
	std::string rootFolderLocal = data->bulkDumpFolder;
	std::string rootFolderRemote = req.bulkDumpState.getJobRoot();
	// Use jobId and taskId as the folder to store the data of the task range
	ASSERT(req.bulkDumpState.getTaskId().present());
	std::string taskFolder = getBulkDumpJobTaskFolder(jobId, req.bulkDumpState.getTaskId().get());
	BulkLoadFileSet destinationFileSets;
	Transaction tr(data->cx);

	while (true) {
		try {
			// Reset data buffer
			rangeDumpRawData = std::make_shared<RangeDumpRawData>();

			// Clear local files
			clearFileFolder(abspath(joinPath(rootFolderLocal, taskFolder)));

			// Dump data of rangeToDump in a relativeFolder
			KeyRange rangeToDump = Standalone(KeyRangeRef(rangeBegin, rangeEnd));

			// relativeFolder = <JobId>/<TaskId>/<batchNum>
			// relativeFolder remains consistent between local path and remote path
			std::string relativeFolder = joinPath(taskFolder, std::to_string(batchNum));

			// Get version to dump
			tr.reset();
			versionToDump = co_await tr.getReadVersion();

			// Read data
			// TODO(BulkDump): Read data from other servers at the versionToDump as much as possible
			co_await getRangeDataToDump(data, rangeToDump, versionToDump, /*output=*/rangeDumpRawData);

			// Generate local file paths and remote file paths
			// The data in KVStore is dumped to the local folder at first and then
			// the local files are uploaded to the remote folder
			// Local files and remotes files have the same relative path but different root
			std::pair<BulkLoadFileSet, BulkLoadFileSet> resFileSets =
			    getLocalRemoteFileSetSetting(versionToDump,
			                                 relativeFolder,
			                                 /*rootLocal=*/rootFolderLocal,
			                                 /*rootRemote=*/rootFolderRemote);

			// The remote file path:
			BulkLoadFileSet localFileSetSetting = resFileSets.first;
			BulkLoadFileSet remoteFileSetSetting = resFileSets.second;

			// Generate byte sampling setting
			BulkLoadByteSampleSetting byteSampleSetting(0,
			                                            "hashlittle2", // use function name to represent the method
			                                            SERVER_KNOBS->BYTE_SAMPLING_FACTOR,
			                                            SERVER_KNOBS->BYTE_SAMPLING_OVERHEAD,
			                                            SERVER_KNOBS->MIN_BYTE_SAMPLING_PROBABILITY);

			// Write to SST file
			KeyRange dataRange = rangeToDump & KeyRangeRef(rangeBegin, keyAfter(rangeDumpRawData->lastKey));
			BulkLoadManifest manifest =
			    co_await dumpDataFileToLocalDirectory(data->thisServerID,
			                                          rangeDumpRawData,
			                                          localFileSetSetting,
			                                          remoteFileSetSetting,
			                                          byteSampleSetting,
			                                          versionToDump,
			                                          dataRange, // the actual range of the rangeDumpRawData.kvs
			                                          dumpType,
			                                          transportMethod);
			readBytes = readBytes + rangeDumpRawData->kvsBytes;
			TraceEvent(bulkLoadVerboseEventSev(), "SSBulkDumpDataFileGenerated", data->thisServerID)
			    .detail("TaskID", req.bulkDumpState.getTaskId())
			    .detail("TaskRange", req.bulkDumpState.getRange())
			    .detail("JobID", req.bulkDumpState.getJobId())
			    .detail("ChecksumServers", describe(req.checksumServers))
			    .detail("RangeToDump", rangeToDump)
			    .detail("DataRange", dataRange)
			    .detail("RootFolderLocal", rootFolderLocal)
			    .detail("RelativeFolder", relativeFolder)
			    .detail("DataKeyCount", rangeDumpRawData->kvs.size())
			    .detail("DataBytes", rangeDumpRawData->kvsBytes)
			    .detail("BatchNum", batchNum)
			    .detail("RemoteFileSet", manifest.getFileSet().toString());

			// Upload Files
			BulkLoadFileSet localFileSet = localFileSetSetting;
			if (!manifest.hasDataFile()) {
				localFileSet.removeDataFile();
			}
			if (!manifest.hasByteSampleFile()) {
				localFileSet.removeByteSampleFile();
			}
			co_await uploadBulkDumpFileSet(
			    req.bulkDumpState.getTransportMethod(), localFileSet, manifest.getFileSet(), data->thisServerID);

			// Progressively set metadata of the data range as complete phase
			// Persist remoteFilePaths to the corresponding range
			if (!dataRange.empty()) {
				// The persisting range (dataRange) must be exactly same as the range presented in the manifest file
				ASSERT(dataRange == manifest.getRange());
				co_await persistCompleteBulkDumpRange(data->cx,
				                                      req.bulkDumpState.generateBulkDumpMetadataToPersist(manifest));
			}

			// Move to the next range
			rangeBegin = keyAfter(rangeDumpRawData->lastKey);
			if (rangeBegin >= rangeEnd || batchNum >= SERVER_KNOBS->SS_BULKDUMP_BATCH_COUNT_MAX_PER_REQUEST) {
				req.reply.send(req.bulkDumpState);
				break;
			}
			batchNum++;
		} catch (Error& e) {
			if (e.code() == error_code_actor_cancelled) {
				throw e;
			}
			// Retrying is the normal path here: this loop allows up to 50 attempts a second apart while
			// shards move underneath the dump, and one task routinely burns dozens of them. Only the
			// terminal outcome is warning-worthy. Reporting every attempt at SevWarn reads as thousands of
			// failures rather than the handful of tasks that actually gave up.
			const bool giveUp = e.code() == error_code_bulkdump_task_outdated ||
			                    e.code() == error_code_wrong_shard_server || e.code() == error_code_platform_error ||
			                    e.code() == error_code_io_error || retryCount >= 50;
			TraceEvent(giveUp ? SevWarn : bulkLoadVerboseEventSev(),
			           giveUp ? "SSBulkDumpError" : "SSBulkDumpRetry",
			           data->thisServerID)
			    .errorUnsuppressed(e)
			    .detail("TaskID", req.bulkDumpState.getTaskId())
			    .detail("TaskRange", req.bulkDumpState.getRange())
			    .detail("JobID", req.bulkDumpState.getJobId())
			    .detail("RetryCount", retryCount)
			    .detail("BatchNum", batchNum);
			if (e.code() == error_code_bulkdump_task_outdated) {
				req.reply.sendError(bulkdump_task_outdated()); // give up
				break; // silently exit
			}
			if (giveUp) {
				req.reply.sendError(bulkdump_task_failed()); // give up
				break; // silently exit
			}
			retryCount++;
		}
		co_await delay(1.0);
	}

	// Do best effort cleanup
	clearFileFolder(abspath(joinPath(rootFolderLocal, taskFolder)), data->thisServerID, /*ignoreError=*/true);
}

TEST_CASE("/fdbserver/storageserver/constructMappedKey") {
	Key key = Tuple::makeTuple("key-0"_sr, "key-1"_sr, "key-2"_sr).getDataAsStandalone();
	Value value = Tuple::makeTuple("value-0"_sr, "value-1"_sr, "value-2"_sr).getDataAsStandalone();
	KeyValueRef kvr(key, value);
	{
		Tuple mappedKeyFormatTuple =
		    Tuple::makeTuple("normal"_sr, "{{escaped}}"_sr, "{K[2]}"_sr, "{V[0]}"_sr, "{...}"_sr);
		MappedKeyPlan mappedKeyPlan(mappedKeyFormatTuple.pack());
		Key mappedKey = mappedKeyPlan.constructMappedKey(kvr);

		Key expectedMappedKey =
		    Tuple::makeTuple("normal"_sr, "{escaped}"_sr, "key-2"_sr, "value-0"_sr).getDataAsStandalone();
		//		std::cout << printable(mappedKey) << " == " << printable(expectedMappedKey) << std::endl;
		ASSERT(mappedKey.compare(expectedMappedKey) == 0);
		ASSERT(mappedKeyPlan.isRangeQuery() == true);
	}

	{
		Tuple mappedKeyFormatTuple = Tuple::makeTuple("{{{{}}"_sr, "}}"_sr);
		MappedKeyPlan mappedKeyPlan(mappedKeyFormatTuple.pack());
		Key mappedKey = mappedKeyPlan.constructMappedKey(kvr);

		Key expectedMappedKey = Tuple::makeTuple("{{}"_sr, "}"_sr).getDataAsStandalone();
		//		std::cout << printable(mappedKey) << " == " << printable(expectedMappedKey) << std::endl;
		ASSERT(mappedKey.compare(expectedMappedKey) == 0);
		ASSERT(mappedKeyPlan.isRangeQuery() == false);
	}
	{
		Tuple mappedKeyFormatTuple = Tuple::makeTuple("{{{{}}"_sr, "}}"_sr);
		MappedKeyPlan mappedKeyPlan(mappedKeyFormatTuple.pack());
		Key mappedKey = mappedKeyPlan.constructMappedKey(kvr);

		Key expectedMappedKey = Tuple::makeTuple("{{}"_sr, "}"_sr).getDataAsStandalone();
		//		std::cout << printable(mappedKey) << " == " << printable(expectedMappedKey) << std::endl;
		ASSERT(mappedKey.compare(expectedMappedKey) == 0);
		ASSERT(mappedKeyPlan.isRangeQuery() == false);
	}
	{
		Tuple mappedKeyFormatTuple = Tuple::makeTuple("{K[100]}"_sr);
		bool throwException = false;
		try {
			MappedKeyPlan mappedKeyPlan(mappedKeyFormatTuple.pack());
			Key mappedKey = mappedKeyPlan.constructMappedKey(kvr);
		} catch (Error& e) {
			ASSERT(e.code() == error_code_mapper_bad_index);
			throwException = true;
		}
		ASSERT(throwException);
	}
	{
		Tuple mappedKeyFormatTuple = Tuple::makeTuple("{...}"_sr, "last-element"_sr);
		bool throwException2 = false;
		try {
			MappedKeyPlan mappedKeyPlan(mappedKeyFormatTuple.pack());
			Key mappedKey = mappedKeyPlan.constructMappedKey(kvr);
		} catch (Error& e) {
			ASSERT(e.code() == error_code_mapper_bad_range_decriptor);
			throwException2 = true;
		}
		ASSERT(throwException2);
	}
	{
		Tuple mappedKeyFormatTuple = Tuple::makeTuple("{K[not-a-number]}"_sr);
		bool throwException3 = false;
		try {
			MappedKeyPlan mappedKeyPlan(mappedKeyFormatTuple.pack());
			Key mappedKey = mappedKeyPlan.constructMappedKey(kvr);
		} catch (Error& e) {
			ASSERT(e.code() == error_code_mapper_bad_index);
			throwException3 = true;
		}
		ASSERT(throwException3);
	}
	{
		KeyValueRef invalidKeyAndValue("\xff"_sr, "\xff"_sr);
		MappedKeyPlan literalPlan(Tuple::makeTuple("literal"_sr).pack());
		ASSERT(literalPlan.constructMappedKey(invalidKeyAndValue) ==
		       Tuple::makeTuple("literal"_sr).getDataAsStandalone());

		KeyValueRef invalidValue(key, "\xff"_sr);
		MappedKeyPlan keyPlan(Tuple::makeTuple("{K[1]}"_sr).pack());
		ASSERT(keyPlan.constructMappedKey(invalidValue) == Tuple::makeTuple("key-1"_sr).getDataAsStandalone());

		KeyValueRef invalidKey("\xff"_sr, value);
		MappedKeyPlan valuePlan(Tuple::makeTuple("{V[1]}"_sr).pack());
		ASSERT(valuePlan.constructMappedKey(invalidKey) == Tuple::makeTuple("value-1"_sr).getDataAsStandalone());
	}
	return Void();
}

// Issues a secondary query (either range and point read) and fills results into "kvm".
Future<Void> mapSubquery(StorageServer* data,
                         Version version,
                         GetMappedKeyValuesRequest* pOriginalReq,
                         Arena* pArena,
                         bool isRangeQuery,
                         KeyValueRef* it,
                         MappedKeyValueRef* kvm,
                         Key mappedKey) {
	if (isRangeQuery) {
		// Use the mappedKey as the prefix of the range query.
		GetRangeReqAndResultRef getRange = co_await quickGetKeyValues(data, mappedKey, version, pArena, pOriginalReq);
		kvm->key = it->key;
		kvm->value = it->value;
		kvm->reqAndResult = getRange;
	} else {
		GetValueReqAndResultRef getValue = co_await quickGetValue(data, mappedKey, version, pArena, pOriginalReq);
		kvm->reqAndResult = getValue;
	}
}

int getMappedKeyValueSize(MappedKeyValueRef mappedKeyValue) {
	auto& reqAndResult = mappedKeyValue.reqAndResult;
	int bytes = 0;
	if (std::holds_alternative<GetValueReqAndResultRef>(reqAndResult)) {
		const auto& getValue = std::get<GetValueReqAndResultRef>(reqAndResult);
		bytes = getValue.expectedSize();
	} else if (std::holds_alternative<GetRangeReqAndResultRef>(reqAndResult)) {
		const auto& getRange = std::get<GetRangeReqAndResultRef>(reqAndResult);
		bytes = getRange.result.expectedSize();
	} else {
		throw internal_error();
	}
	return bytes;
}

Future<GetMappedKeyValuesReply> mapKeyValues(StorageServer* data,
                                             GetKeyValuesReply input,
                                             StringRef mapper,
                                             // To provide span context, tags, debug ID to underlying lookups.
                                             GetMappedKeyValuesRequest* pOriginalReq,
                                             int* remainingLimitBytes) {
	GetMappedKeyValuesReply result;
	result.version = input.version;
	result.cached = input.cached;
	result.arena.dependsOn(input.arena);

	result.data.reserve(result.arena, input.data.size());
	if (pOriginalReq->options.present() && pOriginalReq->options.get().debugID.present()) {
		g_traceBatch.addEvent("TransactionDebug",
		                      pOriginalReq->options.get().debugID.get().first(),
		                      "storageserver.mapKeyValues.Start",
		                      pOriginalReq->spanContext.traceID,
		                      pOriginalReq->spanContext.spanID);
	}
	MappedKeyPlan mappedKeyPlan(mapper);

	int sz = input.data.size();
	const int k = std::min(sz, SERVER_KNOBS->MAX_PARALLEL_QUICK_GET_VALUE);
	std::vector<MappedKeyValueRef> kvms(k);
	std::vector<Future<Void>> subqueries;
	int offset = 0;
	if (pOriginalReq->options.present() && pOriginalReq->options.get().debugID.present()) {
		g_traceBatch.addEvent("TransactionDebug",
		                      pOriginalReq->options.get().debugID.get().first(),
		                      "storageserver.mapKeyValues.BeforeLoop",
		                      pOriginalReq->spanContext.traceID,
		                      pOriginalReq->spanContext.spanID);
	}

	for (; (offset < sz) && (*remainingLimitBytes > 0); offset += SERVER_KNOBS->MAX_PARALLEL_QUICK_GET_VALUE) {
		// Divide into batches of MAX_PARALLEL_QUICK_GET_VALUE subqueries
		for (int i = 0; i + offset < sz && i < SERVER_KNOBS->MAX_PARALLEL_QUICK_GET_VALUE; i++) {
			KeyValueRef* it = &input.data[i + offset];
			MappedKeyValueRef* kvm = &kvms[i];
			// Clear key value to the default.
			kvm->key = ""_sr;
			kvm->value = ""_sr;
			Key mappedKey = mappedKeyPlan.constructMappedKey(*it);
			// Make sure the mappedKey is always available, so that it's good even we want to get key asynchronously.
			result.arena.dependsOn(mappedKey.arena());

			// std::cout << "key:" << printable(kvm->key) << ", value:" << printable(kvm->value)
			//          << ", mappedKey:" << printable(mappedKey) << std::endl;

			subqueries.push_back(mapSubquery(
			    data, input.version, pOriginalReq, &result.arena, mappedKeyPlan.isRangeQuery(), it, kvm, mappedKey));
		}
		co_await waitForAll(subqueries);
		if (pOriginalReq->options.present() && pOriginalReq->options.get().debugID.present()) {
			g_traceBatch.addEvent("TransactionDebug",
			                      pOriginalReq->options.get().debugID.get().first(),
			                      "storageserver.mapKeyValues.AfterBatch",
			                      pOriginalReq->spanContext.traceID,
			                      pOriginalReq->spanContext.spanID);
		}
		subqueries.clear();
		for (int i = 0; i + offset < sz && i < SERVER_KNOBS->MAX_PARALLEL_QUICK_GET_VALUE; i++) {
			// since we always read the index, so always consider the index size
			int indexSize = sizeof(KeyValueRef) + input.data[i + offset].expectedSize();
			int size = indexSize + getMappedKeyValueSize(kvms[i]);
			*remainingLimitBytes -= size;
			result.data.push_back(result.arena, kvms[i]);
			if (SERVER_KNOBS->STRICTLY_ENFORCE_BYTE_LIMIT && *remainingLimitBytes <= 0) {
				break;
			}
		}
	}

	int resultSize = result.data.size();
	if (resultSize > 0) {
		// keep index for boundary index entries, so that caller can use it as a continuation.
		result.data[0].key = input.data[0].key;
		result.data[0].value = input.data[0].value;

		result.data.back().key = input.data[resultSize - 1].key;
		result.data.back().value = input.data[resultSize - 1].value;
	}
	result.more = input.more || resultSize < sz;
	if (pOriginalReq->options.present() && pOriginalReq->options.get().debugID.present()) {
		g_traceBatch.addEvent("TransactionDebug",
		                      pOriginalReq->options.get().debugID.get().first(),
		                      "storageserver.mapKeyValues.AfterAll",
		                      pOriginalReq->spanContext.traceID,
		                      pOriginalReq->spanContext.spanID);
	}
	co_return result;
}

// Most of the actor is copied from getKeyValuesQ. I tried to use templates but things become nearly impossible after
// combining actor shenanigans with template shenanigans.
Future<Void> getMappedKeyValuesQ(StorageServer* data, GetMappedKeyValuesRequest req)
// Throws a wrong_shard_server if the keys in the request or result depend on data outside this server OR if a large
// selector offset prevents all data from being read in one range read
{
	Span span("SS:getMappedKeyValues"_loc, req.spanContext);
	int64_t resultSize = 0;

	getCurrentLineage()->modify(&TransactionLineage::txID) = req.spanContext.traceID;

	CountedSection csAll(data->counters.allQueries, data->counters.finishedQueries);
	CountedSection csRangeMapped(data->counters.getMappedRangeQueries, data->counters.finishedGetMappedRangeQueries);
	if (req.begin.getKey().startsWith(systemKeys.begin)) {
		++data->counters.systemKeyQueries;
	}
	data->maxQueryQueue = std::max<int>(
	    data->maxQueryQueue, data->counters.allQueries.getValue() - data->counters.finishedQueries.getValue());

	// Active load balancing runs at a very high priority (to obtain accurate queue lengths)
	// so we need to downgrade here
	co_await data->getQueryDelay();
	PriorityMultiLock::Lock readLock = co_await data->getReadLock(req.options);

	// Track time from requestTime through now as read queueing wait time
	double queueWaitEnd = g_network->timer();
	data->counters.readLatencySamples.sample(
	    queueWaitEnd - req.requestTime(), ReadLatencySamples::READ_QUEUE_WAIT, trackedReadType(req));

	try {
		if (req.options.present() && req.options.get().debugID.present()) {
			g_traceBatch.addEvent("TransactionDebug",
			                      req.options.get().debugID.get().first(),
			                      "storageserver.getMappedKeyValues.Before",
			                      req.spanContext.traceID,
			                      req.spanContext.spanID);
		}
		// VERSION_VECTOR change
		Version commitVersion = getLatestCommitVersion(req.ssLatestCommitVersions, data->tag);
		Version version = co_await waitForVersion(data, commitVersion, req.version, span.context);
		data->counters.readLatencySamples.sample(
		    g_network->timer() - queueWaitEnd, ReadLatencySamples::READ_VERSION_WAIT, trackedReadType(req));

		uint64_t changeCounter = data->shardChangeCounter;
		//		try {
		KeyRange shard = getShardKeyRange(data, req.begin);

		if (req.options.present() && req.options.get().debugID.present()) {
			g_traceBatch.addEvent("TransactionDebug",
			                      req.options.get().debugID.get().first(),
			                      "storageserver.getMappedKeyValues.AfterVersion",
			                      req.spanContext.traceID,
			                      req.spanContext.spanID);
		}
		//.detail("ShardBegin", shard.begin).detail("ShardEnd", shard.end);
		//} catch (Error& e) { TraceEvent("WrongShardServer", data->thisServerID).detail("Begin",
		// req.begin.toString()).detail("End", req.end.toString()).detail("Version", version).detail("Shard",
		//"None").detail("In", "getMappedKeyValues>getShardKeyRange"); throw e; }

		if (!selectorInRange(req.end, shard) && !(req.end.isFirstGreaterOrEqual() && req.end.getKey() == shard.end)) {
			//			TraceEvent("WrongShardServer1", data->thisServerID).detail("Begin",
			// req.begin.toString()).detail("End", req.end.toString()).detail("Version", version).detail("ShardBegin",
			// shard.begin).detail("ShardEnd", shard.end).detail("In", "getMappedKeyValues>checkShardExtents");
			throw wrong_shard_server();
		}

		int64_t offset1 = 0;
		int64_t offset2{ 0 };
		Future<Key> fBegin = req.begin.isFirstGreaterOrEqual()
		                         ? Future<Key>(req.begin.getKey())
		                         : findKey(data, req.begin, version, shard, &offset1, span.context, req.options);
		Future<Key> fEnd = req.end.isFirstGreaterOrEqual()
		                       ? Future<Key>(req.end.getKey())
		                       : findKey(data, req.end, version, shard, &offset2, span.context, req.options);
		Key begin = co_await fBegin;
		Key end = co_await fEnd;

		if (req.options.present() && req.options.get().debugID.present()) {
			g_traceBatch.addEvent("TransactionDebug",
			                      req.options.get().debugID.get().first(),
			                      "storageserver.getMappedKeyValues.AfterKeys",
			                      req.spanContext.traceID,
			                      req.spanContext.spanID);
		}
		//.detail("Off1",offset1).detail("Off2",offset2).detail("ReqBegin",req.begin.getKey()).detail("ReqEnd",req.end.getKey());

		// Offsets of zero indicate begin/end keys in this shard, which obviously means we can answer the query
		// An end offset of 1 is also OK because the end key is exclusive, so if the first key of the next shard is the
		// end the last actual key returned must be from this shard. A begin offset of 1 is also OK because then either
		// begin is past end or equal to end (so the result is definitely empty)
		if ((offset1 && offset1 != 1) || (offset2 && offset2 != 1)) {
			CODE_PROBE(true, "wrong_shard_server due to offset in getMappedKeyValuesQ", probe::decoration::rare);
			// We could detect when offset1 takes us off the beginning of the database or offset2 takes us off the end,
			// and return a clipped range rather than an error (since that is what the NativeAPI.getRange will do anyway
			// via its "slow path"), but we would have to add some flags to the response to encode whether we went off
			// the beginning and the end, since it needs that information.
			//TraceEvent("WrongShardServer2", data->thisServerID).detail("Begin", req.begin.toString()).detail("End", req.end.toString()).detail("Version", version).detail("ShardBegin", shard.begin).detail("ShardEnd", shard.end).detail("In", "getMappedKeyValues>checkOffsets").detail("BeginKey", begin).detail("EndKey", end).detail("BeginOffset", offset1).detail("EndOffset", offset2);
			throw wrong_shard_server();
		}

		if (begin >= end) {
			if (req.options.present() && req.options.get().debugID.present()) {
				g_traceBatch.addEvent("TransactionDebug",
				                      req.options.get().debugID.get().first(),
				                      "storageserver.getMappedKeyValues.Send",
				                      req.spanContext.traceID,
				                      req.spanContext.spanID);
			}
			//.detail("Begin",begin).detail("End",end);

			GetMappedKeyValuesReply none;
			none.version = version;
			none.more = false;
			none.penalty = data->getPenalty();

			data->checkChangeCounter(changeCounter,
			                         KeyRangeRef(std::min<KeyRef>(req.begin.getKey(), req.end.getKey()),
			                                     std::max<KeyRef>(req.begin.getKey(), req.end.getKey())));
			req.reply.send(none);
		} else {
			int remainingLimitBytes = req.limitBytes;
			// create a temporary byte limit for index fetching ONLY, this should be excessive
			// because readRange is cheap when reading additional bytes
			int bytesForIndex =
			    std::min(req.limitBytes, (int)(req.limitBytes * SERVER_KNOBS->FRACTION_INDEX_BYTELIMIT_PREFETCH));
			GetKeyValuesReply getKeyValuesReply = co_await readRange(
			    data, version, KeyRangeRef(begin, end), req.limit, &bytesForIndex, span.context, req.options);

			// Unlock read lock before the subqueries because each
			// subquery will route back to getValueQ or getKeyValuesQ with a new request having the same
			// read options which will each acquire the ssLock.
			readLock.release();

			GetMappedKeyValuesReply r;
			try {
				// Map the scanned range to another list of keys and look up.
				GetMappedKeyValuesReply _r =
				    co_await mapKeyValues(data, getKeyValuesReply, req.mapper, &req, &remainingLimitBytes);
				r = _r;
			} catch (Error& e) {
				// catch txn_too_old here if prefetch runs for too long, and returns it back to client
				TraceEvent("MapError").error(e);
				throw;
			}

			if (req.options.present() && req.options.get().debugID.present()) {
				g_traceBatch.addEvent("TransactionDebug",
				                      req.options.get().debugID.get().first(),
				                      "storageserver.getMappedKeyValues.AfterReadRange",
				                      req.spanContext.traceID,
				                      req.spanContext.spanID);
			}
			//.detail("Begin",begin).detail("End",end).detail("SizeOf",r.data.size());
			data->checkChangeCounter(
			    changeCounter,
			    KeyRangeRef(std::min<KeyRef>(begin, std::min<KeyRef>(req.begin.getKey(), req.end.getKey())),
			                std::max<KeyRef>(end, std::max<KeyRef>(req.begin.getKey(), req.end.getKey()))));
			if (EXPENSIVE_VALIDATION) {
				// TODO: GetMappedKeyValuesRequest doesn't respect limit yet.
				//                ASSERT(r.data.size() <= std::abs(req.limit));
			}

			r.penalty = data->getPenalty();
			req.reply.send(r);

			resultSize = req.limitBytes - remainingLimitBytes;
			data->counters.getMappedRangeBytesQueried += resultSize;
			data->counters.finishedGetMappedRangeSecondaryQueries += r.data.size();
			if (r.data.empty()) {
				++data->counters.emptyQueries;
			}
		}
	} catch (Error& e) {
		if (!canReplyWith(e))
			throw;
		data->sendErrorWithPenalty(req.reply, e, data->getPenalty());
	}

	data->transactionTagCounter.addRequest(req.tags, resultSize);

	double duration = g_network->timer() - req.requestTime();
	data->counters.readLatencySamples.samplePair(
	    duration, ReadLatencySamples::READ, ReadLatencySamples::MAPPED_RANGE, trackedReadType(req));
	if (data->latencyBandConfig.present()) {
		int maxReadBytes =
		    data->latencyBandConfig.get().readConfig.maxReadBytes.orDefault(std::numeric_limits<int>::max());
		int maxSelectorOffset =
		    data->latencyBandConfig.get().readConfig.maxKeySelectorOffset.orDefault(std::numeric_limits<int>::max());
		data->counters.readLatencyBands.addMeasurement(
		    duration,
		    1,
		    Filtered(resultSize > maxReadBytes || std::abs(int64_t(req.begin.offset)) > maxSelectorOffset ||
		             std::abs(int64_t(req.end.offset)) > maxSelectorOffset));
	}
}

Future<Void> getKeyValuesStreamQ(StorageServer* data, GetKeyValuesStreamRequest req)
// Throws a wrong_shard_server if the keys in the request or result depend on data outside this server OR if a large
// selector offset prevents all data from being read in one range read
{
	Span span("SS:getKeyValuesStream"_loc, req.spanContext);
	int64_t resultSize = 0;

	req.reply.setByteLimit(SERVER_KNOBS->RANGESTREAM_LIMIT_BYTES);
	CountedSection cs(data->counters.allQueries, data->counters.finishedQueries);
	++data->counters.getRangeStreamQueries;
	if (req.begin.getKey().startsWith(systemKeys.begin)) {
		++data->counters.systemKeyQueries;
	}
	data->maxQueryQueue = std::max<int>(
	    data->maxQueryQueue, data->counters.allQueries.getValue() - data->counters.finishedQueries.getValue());

	// Active load balancing runs at a very high priority (to obtain accurate queue lengths)
	// so we need to downgrade here
	co_await delay(0, TaskPriority::DefaultEndpoint);

	try {
		if (req.options.present() && req.options.get().debugID.present()) {
			g_traceBatch.addEvent("TransactionDebug",
			                      req.options.get().debugID.get().first(),
			                      "storageserver.getKeyValuesStream.Before",
			                      req.spanContext.traceID,
			                      req.spanContext.spanID);
		}

		Version commitVersion = getLatestCommitVersion(req.ssLatestCommitVersions, data->tag);
		Version version = co_await waitForVersion(data, commitVersion, req.version, span.context);

		uint64_t changeCounter = data->shardChangeCounter;
		//		try {
		KeyRange shard = getShardKeyRange(data, req.begin);

		if (req.options.present() && req.options.get().debugID.present()) {
			g_traceBatch.addEvent("TransactionDebug",
			                      req.options.get().debugID.get().first(),
			                      "storageserver.getKeyValuesStream.AfterVersion",
			                      req.spanContext.traceID,
			                      req.spanContext.spanID);
		}
		//.detail("ShardBegin", shard.begin).detail("ShardEnd", shard.end);
		//} catch (Error& e) { TraceEvent("WrongShardServer", data->thisServerID).detail("Begin",
		// req.begin.toString()).detail("End", req.end.toString()).detail("Version", version).detail("Shard",
		//"None").detail("In", "getKeyValues>getShardKeyRange"); throw e; }

		if (!selectorInRange(req.end, shard) && !(req.end.isFirstGreaterOrEqual() && req.end.getKey() == shard.end)) {
			//			TraceEvent("WrongShardServer1", data->thisServerID).detail("Begin",
			// req.begin.toString()).detail("End", req.end.toString()).detail("Version", version).detail("ShardBegin",
			// shard.begin).detail("ShardEnd", shard.end).detail("In", "getKeyValues>checkShardExtents");
			throw wrong_shard_server();
		}

		int64_t offset1 = 0;
		int64_t offset2{ 0 };
		Future<Key> fBegin = req.begin.isFirstGreaterOrEqual()
		                         ? Future<Key>(req.begin.getKey())
		                         : findKey(data, req.begin, version, shard, &offset1, span.context, req.options);
		Future<Key> fEnd = req.end.isFirstGreaterOrEqual()
		                       ? Future<Key>(req.end.getKey())
		                       : findKey(data, req.end, version, shard, &offset2, span.context, req.options);
		Key begin = co_await fBegin;
		Key end = co_await fEnd;
		if (req.options.present() && req.options.get().debugID.present()) {
			g_traceBatch.addEvent("TransactionDebug",
			                      req.options.get().debugID.get().first(),
			                      "storageserver.getKeyValuesStream.AfterKeys",
			                      req.spanContext.traceID,
			                      req.spanContext.spanID);
		}
		//.detail("Off1",offset1).detail("Off2",offset2).detail("ReqBegin",req.begin.getKey()).detail("ReqEnd",req.end.getKey());

		// Offsets of zero indicate begin/end keys in this shard, which obviously means we can answer the query
		// An end offset of 1 is also OK because the end key is exclusive, so if the first key of the next shard is the
		// end the last actual key returned must be from this shard. A begin offset of 1 is also OK because then either
		// begin is past end or equal to end (so the result is definitely empty)
		if ((offset1 && offset1 != 1) || (offset2 && offset2 != 1)) {
			CODE_PROBE(true, "wrong_shard_server due to offset in rangeStream", probe::decoration::rare);
			// We could detect when offset1 takes us off the beginning of the database or offset2 takes us off the end,
			// and return a clipped range rather than an error (since that is what the NativeAPI.getRange will do anyway
			// via its "slow path"), but we would have to add some flags to the response to encode whether we went off
			// the beginning and the end, since it needs that information.
			//TraceEvent("WrongShardServer2", data->thisServerID).detail("Begin", req.begin.toString()).detail("End", req.end.toString()).detail("Version", version).detail("ShardBegin", shard.begin).detail("ShardEnd", shard.end).detail("In", "getKeyValues>checkOffsets").detail("BeginKey", begin).detail("EndKey", end).detail("BeginOffset", offset1).detail("EndOffset", offset2);
			throw wrong_shard_server();
		}

		if (begin >= end) {
			if (req.options.present() && req.options.get().debugID.present()) {
				g_traceBatch.addEvent("TransactionDebug",
				                      req.options.get().debugID.get().first(),
				                      "storageserver.getKeyValuesStream.Send",
				                      req.spanContext.traceID,
				                      req.spanContext.spanID);
			}
			//.detail("Begin",begin).detail("End",end);

			GetKeyValuesStreamReply none;
			none.version = version;
			none.more = false;

			data->checkChangeCounter(changeCounter,
			                         KeyRangeRef(std::min<KeyRef>(req.begin.getKey(), req.end.getKey()),
			                                     std::max<KeyRef>(req.begin.getKey(), req.end.getKey())));
			req.reply.send(none);
			req.reply.sendError(end_of_stream());
		} else {
			while (true) {
				co_await req.reply.onReady();
				PriorityMultiLock::Lock readLock = co_await data->getReadLock(req.options);

				if (version < data->oldestVersion.get()) {
					throw transaction_too_old();
				}

				// Even if TSS mode is Disabled, this may be the second test in a restarting test where the first run
				// had it enabled.
				int byteLimit = (buggify() && g_network->isSimulated() &&
				                 fdbSimulationHasCapability(FDBSimulationCapability::LimitStorageServerReadBytes) &&
				                 !data->isTss() && !data->isSSWithTSSPair())
				                    ? 1
				                    : CLIENT_KNOBS->REPLY_BYTE_LIMIT;
				TraceEvent(SevDebug, "SSGetKeyValueStreamLimits")
				    .detail("ByteLimit", byteLimit)
				    .detail("ReqLimit", req.limit)
				    .detail("Begin", begin.printable())
				    .detail("End", end.printable());

				GetKeyValuesReply _r = co_await readRange(
				    data, version, KeyRangeRef(begin, end), req.limit, &byteLimit, span.context, req.options);
				readLock.release();
				GetKeyValuesStreamReply r(_r);

				if (req.options.present() && req.options.get().debugID.present()) {
					g_traceBatch.addEvent("TransactionDebug",
					                      req.options.get().debugID.get().first(),
					                      "storageserver.getKeyValuesStream.AfterReadRange",
					                      req.spanContext.traceID,
					                      req.spanContext.spanID);
				}
				//.detail("Begin",begin).detail("End",end).detail("SizeOf",r.data.size());
				data->checkChangeCounter(
				    changeCounter,
				    KeyRangeRef(std::min<KeyRef>(begin, std::min<KeyRef>(req.begin.getKey(), req.end.getKey())),
				                std::max<KeyRef>(end, std::max<KeyRef>(req.begin.getKey(), req.end.getKey()))));
				if (EXPENSIVE_VALIDATION) {
					for (int i = 0; i < r.data.size(); i++) {
						ASSERT(r.data[i].key >= begin && r.data[i].key < end);
					}
					ASSERT(r.data.size() <= std::abs(req.limit));
				}

				// For performance concerns, the cost of a range read is billed to the start key and end key of the
				// range.
				int64_t totalByteSize = 0;
				for (int i = 0; i < r.data.size(); i++) {
					totalByteSize += r.data[i].expectedSize();
				}

				KeyRef lastKey;
				if (!r.data.empty()) {
					lastKey = r.data.back().key;
				}
				if (totalByteSize > 0 && SERVER_KNOBS->READ_SAMPLING_ENABLED) {
					int64_t bytesReadPerKSecond = std::max(totalByteSize, SERVER_KNOBS->EMPTY_READ_PENALTY) / 2;
					KeyRef firstKey = r.data[0].key;
					data->metrics.notifyBytesReadPerKSecond(firstKey, bytesReadPerKSecond);
					data->metrics.notifyBytesReadPerKSecond(lastKey, bytesReadPerKSecond);
				}

				req.reply.send(r);

				data->counters.rowsQueried += r.data.size();
				if (r.data.empty()) {
					++data->counters.emptyQueries;
				}
				if (!r.more) {
					req.reply.sendError(end_of_stream());
					break;
				}
				ASSERT(!r.data.empty());

				if (req.limit >= 0) {
					begin = keyAfter(lastKey);
				} else {
					end = lastKey;
				}

				data->transactionTagCounter.addRequest(req.tags, resultSize);
				// lock.release();
			}
		}
	} catch (Error& e) {
		if (e.code() != error_code_operation_obsolete) {
			if (!canReplyWith(e))
				throw;
			req.reply.sendError(e);
		}
	}

	data->transactionTagCounter.addRequest(req.tags, resultSize);
}

// Encodes the (key, residual offset) pair findKey returns as the selector the caller continues from. The residual
// must be in [INT_MIN - 1, INT_MAX]: an empty backward shard leaves INT_MIN - 1 unresolved rows, which the
// firstGreaterOrEqual-relative encoding (offset + 1) brings back to INT_MIN.
static KeySelectorRef keySelectorAfterFindKey(KeyRef key, int64_t offset) {
	if (offset == 0) {
		return KeySelectorRef(key, true, 0);
	}
	int64_t selectorOffset = offset < 0 ? offset + 1 : offset;
	ASSERT(selectorOffset >= std::numeric_limits<int>::min() && selectorOffset <= std::numeric_limits<int>::max());
	return KeySelectorRef(key, false, static_cast<int>(selectorOffset));
}

TEST_CASE("/fdbserver/storageserver/findKeyOffsetBounds") {
	const UID id = deterministicRandom()->randomUniqueID();
	std::unique_ptr<IKeyValueStore, void (*)(IKeyValueStore*)> store(
	    keyValueStoreMemory(joinPath(params.getDataDir(), "key-selector-" + id.toString()), id, 10e6),
	    [](IKeyValueStore* store) { store->dispose(); });
	Future<Void> closed = store->onClosed();
	co_await store->init();
	{
		StorageServer data(store.get(), makeReference<AsyncVar<ServerDBInfo>>(), StorageServerInterface(id));
		data.mutableData().createNewVersion(1);
		data.mutableData().forgetVersionsBefore(1);
		data.oldestVersion.set(1);
		data.version.set(1);
		for (bool empty : { true, false }) {
			std::vector<KeyRef> keys;
			if (!empty) {
				keys = { "a"_sr, "m"_sr, "z"_sr };
				for (auto key : keys) {
					store->set(KeyValueRef(key, "v"_sr));
				}
				co_await store->commit();
			}
			for (auto anchor : { "b"_sr, "m"_sr, "y"_sr }) {
				for (bool orEqual : { false, true }) {
					for (int offset : { std::numeric_limits<int>::min(),
					                    std::numeric_limits<int>::min() + 1,
					                    std::numeric_limits<int>::min() + 2,
					                    -2,
					                    -1,
					                    0,
					                    1,
					                    2,
					                    std::numeric_limits<int>::max() - 1,
					                    std::numeric_limits<int>::max() }) {
						const auto base = orEqual ? std::upper_bound(keys.begin(), keys.end(), anchor)
						                          : std::lower_bound(keys.begin(), keys.end(), anchor);
						const int64_t expectedIndex = (base - keys.begin()) + int64_t(offset) - 1;
						int64_t remaining = 0;
						Key key = co_await findKey(&data,
						                           KeySelectorRef(anchor, orEqual, offset),
						                           1,
						                           allKeys,
						                           &remaining,
						                           SpanContext(),
						                           Optional<ReadOptions>());
						KeySelectorRef next = keySelectorAfterFindKey(key, remaining);
						if (expectedIndex < 0) {
							ASSERT_EQ(key, allKeys.begin);
							ASSERT(!next.orEqual);
							ASSERT_EQ(int64_t(next.offset), expectedIndex + 1);
						} else if (expectedIndex >= int64_t(keys.size())) {
							ASSERT_EQ(key, allKeys.end);
							ASSERT(!next.orEqual);
							ASSERT_EQ(int64_t(next.offset), expectedIndex - int64_t(keys.size()) + 1);
						} else {
							ASSERT_EQ(key, keys[expectedIndex]);
							ASSERT(next.orEqual);
							ASSERT_EQ(next.offset, 0);
						}
					}
				}
			}
		}
	}
	store.reset();
	co_await closed;
}

TEST_CASE("/fdbserver/storageserver/keySelectorAfterFindKeyBounds") {
	constexpr int64_t kMin = std::numeric_limits<int>::min();
	constexpr int64_t kMax = std::numeric_limits<int>::max();
	struct Case {
		int64_t residual;
		bool orEqual;
		int64_t offset;
	};
	// A backward residual r continues as firstGreaterOrEqual(key) + r, i.e. offset r + 1. The most negative residual
	// findKey can produce is -(INT_MAX + 2) == INT_MIN - 1, which still encodes as INT_MIN.
	for (Case c : { Case{ 0, true, 0 },
	                Case{ -1, false, 0 },
	                Case{ -2, false, -1 },
	                Case{ kMin, false, kMin + 1 },
	                Case{ kMin - 1, false, kMin },
	                Case{ 1, false, 1 },
	                Case{ 2, false, 2 },
	                Case{ kMax, false, kMax } }) {
		KeySelectorRef sel = keySelectorAfterFindKey("k"_sr, c.residual);
		ASSERT_EQ(sel.orEqual, c.orEqual);
		ASSERT_EQ(int64_t(sel.offset), c.offset);
		ASSERT_EQ(sel.getKey(), "k"_sr);
	}
	return Void();
}

// Whatever one findKey call returns, the selector built from its result must resolve to the same key as the original
// selector, because the caller continues from it, possibly on another shard. Covers both the cases where the range
// ends before the answer and the ones where a byte limit stops the read ("more"), for a full and a narrower range.
TEST_CASE("/fdbserver/storageserver/findKeyResidualResolvesSameKey") {
	const UID id = deterministicRandom()->randomUniqueID();
	std::unique_ptr<IKeyValueStore, void (*)(IKeyValueStore*)> store(
	    keyValueStoreMemory(joinPath(params.getDataDir(), "key-selector-residual-" + id.toString()), id, 10e6),
	    [](IKeyValueStore* store) { store->dispose(); });
	Future<Void> closed = store->onClosed();
	co_await store->init();
	{
		StorageServer data(store.get(), makeReference<AsyncVar<ServerDBInfo>>(), StorageServerInterface(id));
		data.mutableData().createNewVersion(1);
		data.mutableData().forgetVersionsBefore(1);
		data.oldestVersion.set(1);
		data.version.set(1);

		// Eight values of 90 kB exceed STORAGE_LIMIT_BYTES, so a read that spans them stops early.
		const std::string bigValue(90000, 'x');
		const std::vector<KeyRef> keys = { "a"_sr, "c"_sr, "e"_sr, "g"_sr, "i"_sr, "k"_sr, "m"_sr, "o"_sr };
		for (auto key : keys) {
			store->set(KeyValueRef(key, StringRef(bigValue)));
		}
		co_await store->commit();

		auto resolve = [&](KeySelectorRef const& sel) {
			const auto base = sel.orEqual ? std::upper_bound(keys.begin(), keys.end(), sel.getKey())
			                              : std::lower_bound(keys.begin(), keys.end(), sel.getKey());
			return int64_t(base - keys.begin()) + int64_t(sel.offset) - 1;
		};

		int checked = 0;
		int partial = 0;
		for (KeyRange const& range : { KeyRange(allKeys), KeyRange(KeyRangeRef("d"_sr, "l"_sr)) }) {
			for (auto anchor : { ""_sr, "a"_sr, "b"_sr, "e"_sr, "f"_sr, "k"_sr, "l"_sr, "z"_sr }) {
				for (bool orEqual : { false, true }) {
					for (int offset : { std::numeric_limits<int>::min(),
					                    std::numeric_limits<int>::min() + 1,
					                    -9,
					                    -3,
					                    -1,
					                    0,
					                    1,
					                    2,
					                    3,
					                    9,
					                    std::numeric_limits<int>::max() - 1,
					                    std::numeric_limits<int>::max() }) {
						KeySelectorRef sel(anchor, orEqual, offset);
						if (!selectorInRange(sel, range)) {
							continue;
						}
						int64_t remaining = 0;
						Key key =
						    co_await findKey(&data, sel, 1, range, &remaining, SpanContext(), Optional<ReadOptions>());
						ASSERT_EQ(resolve(keySelectorAfterFindKey(key, remaining)), resolve(sel));
						if (remaining == 0) {
							ASSERT(key >= range.begin && key < range.end);
						} else if (key != range.begin && key != range.end) {
							++partial;
						}
						++checked;
					}
				}
			}
		}
		ASSERT(checked > 0);
		ASSERT(partial > 0);
	}
	store.reset();
	co_await closed;
}

Future<Void> getKeyQ(StorageServer* data, GetKeyRequest req) {
	Span span("SS:getKey"_loc, req.spanContext);
	int64_t resultSize = 0;

	getCurrentLineage()->modify(&TransactionLineage::txID) = req.spanContext.traceID;

	CountedSection cs(data->counters.allQueries, data->counters.finishedQueries);
	++data->counters.getKeyQueries;
	data->maxQueryQueue = std::max<int>(
	    data->maxQueryQueue, data->counters.allQueries.getValue() - data->counters.finishedQueries.getValue());

	// Active load balancing runs at a very high priority (to obtain accurate queue lengths)
	// so we need to downgrade here
	co_await data->getQueryDelay();
	PriorityMultiLock::Lock readLock = co_await data->getReadLock(req.options);

	// Track time from requestTime through now as read queueing wait time
	double queueWaitEnd = g_network->timer();
	data->counters.readLatencySamples.sample(
	    queueWaitEnd - req.requestTime(), ReadLatencySamples::READ_QUEUE_WAIT, trackedReadType(req));

	try {
		Version commitVersion = getLatestCommitVersion(req.ssLatestCommitVersions, data->tag);
		Version version = co_await waitForVersion(data, commitVersion, req.version, req.spanContext);
		data->counters.readLatencySamples.sample(
		    g_network->timer() - queueWaitEnd, ReadLatencySamples::READ_VERSION_WAIT, trackedReadType(req));

		uint64_t changeCounter = data->shardChangeCounter;

		KeyRange shard = getShardKeyRange(data, req.sel);

		int64_t offset{ 0 };
		Key absoluteKey = co_await findKey(data, req.sel, version, shard, &offset, req.spanContext, req.options);

		data->checkChangeCounter(changeCounter,
		                         KeyRangeRef(std::min<KeyRef>(req.sel.getKey(), absoluteKey),
		                                     std::max<KeyRef>(req.sel.getKey(), absoluteKey)));

		KeyRef k = absoluteKey;
		KeySelector updated = keySelectorAfterFindKey(k, offset);

		resultSize = k.size();
		data->counters.bytesQueried += resultSize;
		++data->counters.rowsQueried;

		GetKeyReply reply(updated, /*cached=*/false);
		reply.penalty = data->getPenalty();

		req.reply.send(reply);
	} catch (Error& e) {
		// if (e.code() == error_code_wrong_shard_server) TraceEvent("WrongShardServer").detail("In","getKey");
		if (!canReplyWith(e))
			throw;
		data->sendErrorWithPenalty(req.reply, e, data->getPenalty());
	}

	// SOMEDAY: The size reported here is an undercount of the bytes read due to the fact that we have to scan for the
	// key It would be more accurate to count all the read bytes, but it's not critical because this function is only
	// used if read-your-writes is disabled
	data->transactionTagCounter.addRequest(req.tags, resultSize);

	double duration = g_network->timer() - req.requestTime();
	data->counters.readLatencySamples.samplePair(
	    duration, ReadLatencySamples::READ, ReadLatencySamples::READ_KEY, trackedReadType(req));

	if (data->latencyBandConfig.present()) {
		int maxReadBytes =
		    data->latencyBandConfig.get().readConfig.maxReadBytes.orDefault(std::numeric_limits<int>::max());
		int maxSelectorOffset =
		    data->latencyBandConfig.get().readConfig.maxKeySelectorOffset.orDefault(std::numeric_limits<int>::max());
		data->counters.readLatencyBands.addMeasurement(
		    duration, 1, Filtered(resultSize > maxReadBytes || std::abs(int64_t(req.sel.offset)) > maxSelectorOffset));
	}
}

void getQueuingMetrics(StorageServer* self, StorageQueuingMetricsRequest const& req) {
	StorageQueuingMetricsReply reply;
	reply.localTime = now();
	reply.instanceID = self->instanceID;
	reply.bytesInput = self->counters.bytesInput.getValue();
	reply.bytesDurable = self->counters.bytesDurable.getValue();

	reply.storageBytes = self->storage.getStorageBytes();
	reply.localRateLimit = self->currentRate();

	reply.version = self->version.get();
	reply.cpuUsage = self->cpuUsage;
	reply.diskUsage = self->diskUsage;
	reply.durableVersion = self->durableVersion.get();

	reply.busiestTags = self->transactionTagCounter.getBusiestTags();

	req.reply.send(reply);
}

#ifndef __INTEL_COMPILER
#pragma endregion
#endif

/////////////////////////// Updates ////////////////////////////////
#ifndef __INTEL_COMPILER
#pragma region Updates
#endif

Future<Void> doEagerReads(StorageServer* data, UpdateEagerReadInfo* eager) {
	eager->finishKeyBegin();
	ReadOptions options;
	options.type = ReadType::EAGER;
	if (eager->enableClearRangeEagerReads) {
		std::vector<Future<Key>> keyEnd(eager->keyBegin.size());
		for (int i = 0; i < keyEnd.size(); i++)
			keyEnd[i] = data->storage.readNextKeyInclusive(eager->keyBegin[i], options);
		data->counters.eagerReadsKeys += keyEnd.size();

		Future<std::vector<Key>> futureKeyEnds = getAll(keyEnd);
		std::vector<Key> keyEndVal = co_await futureKeyEnds;
		for (const auto& key : keyEndVal) {
			data->counters.kvScanBytes += key.expectedSize();
		}
		eager->keyEnd = keyEndVal;
	}

	std::vector<Future<Optional<Value>>> value(eager->keys.size());
	for (int i = 0; i < value.size(); i++)
		value[i] = data->storage.readValuePrefix(eager->keys[i].first, eager->keys[i].second, options);

	Future<std::vector<Optional<Value>>> futureValues = getAll(value);
	std::vector<Optional<Value>> optionalValues = co_await futureValues;
	for (const auto& value : optionalValues) {
		if (value.present()) {
			data->counters.kvGetBytes += value.expectedSize();
		}
	}
	data->counters.eagerReadsKeys += eager->keys.size();
	eager->value = optionalValues;
}

bool changeDurableVersion(StorageServer* data, Version desiredDurableVersion) {
	// Remove entries from the latest version of data->versionedData that haven't changed since they were inserted
	//   before or at desiredDurableVersion, to maintain the invariants for versionedData.
	// Such entries remain in older versions of versionedData until they are forgotten, because it is expensive to dig
	// them out. We also remove everything up to and including newDurableVersion from mutationLog, and everything
	//   up to but excluding desiredDurableVersion from freeable
	// May return false if only part of the work has been done, in which case the caller must call again with the same
	// parameters

	auto& verData = data->mutableData();
	ASSERT(verData.getLatestVersion() == data->version.get() || verData.getLatestVersion() == data->version.get() + 1);

	Version nextDurableVersion = desiredDurableVersion;

	auto mlv = data->getMutationLog().begin();
	if (mlv != data->getMutationLog().end() && mlv->second.version <= desiredDurableVersion) {
		auto& v = mlv->second;
		nextDurableVersion = v.version;
		data->freeable[data->version.get()].dependsOn(v.arena());

		if (verData.getLatestVersion() <= data->version.get())
			verData.createNewVersion(data->version.get() + 1);

		int64_t bytesDurable = VERSION_OVERHEAD;
		for (const auto& m : v.mutations) {
			bytesDurable += mvccStorageBytes(m);
			auto i = verData.latestFind(m.param1);
			if (i) {
				ASSERT(i.key() == m.param1);
				ASSERT(i.insertVersion() >= nextDurableVersion);
				if (i.insertVersion() == nextDurableVersion)
					verData.erase(i);
			}
			if (m.type == MutationRef::SetValue) {
				// A set can split a clear, so there might be another entry immediately after this one that should also
				// be cleaned up
				i = verData.latestUpperBound(m.param1);
				if (i) {
					ASSERT(i.insertVersion() >= nextDurableVersion);
					if (i.insertVersion() == nextDurableVersion)
						verData.erase(i);
				}
			}
		}
		data->counters.bytesDurable += bytesDurable;
	}

	if (EXPENSIVE_VALIDATION) {
		// Check that the above loop did its job
		auto view = data->data().atLatest();
		for (auto i = view.begin(); i != view.end(); ++i)
			ASSERT(i.insertVersion() > nextDurableVersion);
	}
	data->getMutableMutationLog().erase(data->getMutationLog().begin(),
	                                    data->getMutationLog().upper_bound(nextDurableVersion));
	data->freeable.erase(data->freeable.begin(), data->freeable.lower_bound(nextDurableVersion));

	Future<Void> checkFatalError = data->otherError.getFuture();
	data->storageMinRecoverVersion = data->durableVersion.get();
	data->durableVersion.set(nextDurableVersion);
	setDataDurableVersion(data->thisServerID, data->durableVersion.get());
	if (checkFatalError.isReady())
		checkFatalError.get();

	// TraceEvent("ForgotVersionsBefore", data->thisServerID).detail("Version", nextDurableVersion);
	validate(data);

	return nextDurableVersion == desiredDurableVersion;
}

bool convertAtomicOp(MutationRef& m, StorageServer::VersionedData const& data, UpdateEagerReadInfo* eager, Arena& ar) {
	// After this function call, m should be copied into an arena immediately (before modifying data, shards, or eager)
	if (m.type != MutationRef::ClearRange && m.type != MutationRef::SetValue) {
		Optional<StringRef> oldVal;
		auto it = data.latestLastLessOrEqual(m.param1);
		auto latestEnd = data.latestEnd();
		if (it != latestEnd && it->isValue() && it.key() == m.param1) {
			oldVal = it->getValue();
		} else if (it != latestEnd && it->isClearTo() && it->getEndKey() > m.param1) {
			CODE_PROBE(true, "Atomic op right after a clear.");
		} else {
			Optional<Value>& oldThing = eager->getValue(m.param1);
			if (oldThing.present())
				oldVal = oldThing.get();
		}

		switch (m.type) {
		case MutationRef::AddValue:
			m.param2 = doLittleEndianAdd(oldVal, m.param2, ar);
			break;
		case MutationRef::And:
			m.param2 = doAnd(oldVal, m.param2, ar);
			break;
		case MutationRef::Or:
			m.param2 = doOr(oldVal, m.param2, ar);
			break;
		case MutationRef::Xor:
			m.param2 = doXor(oldVal, m.param2, ar);
			break;
		case MutationRef::AppendIfFits:
			m.param2 = doAppendIfFits(oldVal, m.param2, ar);
			break;
		case MutationRef::Max:
			m.param2 = doMax(oldVal, m.param2, ar);
			break;
		case MutationRef::Min:
			m.param2 = doMin(oldVal, m.param2, ar);
			break;
		case MutationRef::ByteMin:
			m.param2 = doByteMin(oldVal, m.param2, ar);
			break;
		case MutationRef::ByteMax:
			m.param2 = doByteMax(oldVal, m.param2, ar);
			break;
		case MutationRef::MinV2:
			m.param2 = doMinV2(oldVal, m.param2, ar);
			break;
		case MutationRef::AndV2:
			m.param2 = doAndV2(oldVal, m.param2, ar);
			break;
		case MutationRef::CompareAndClear:
			if (oldVal.present() && m.param2 == oldVal.get()) {
				m.type = MutationRef::ClearRange;
				m.param2 = keyAfter(m.param1, ar);
				return true;
			}
			return false;
		}
		m.type = MutationRef::SetValue;
	}
	return true;
}

void expandClear(MutationRef& m,
                 StorageServer::VersionedData const& data,
                 UpdateEagerReadInfo* eager,
                 KeyRef eagerTrustedEnd) {
	// After this function call, m should be copied into an arena immediately (before modifying data, shards, or eager)
	ASSERT(m.type == MutationRef::ClearRange);
	// Expand the clear
	const auto& d = data.atLatest();

	// If another clear overlaps the beginning of this one, engulf it
	auto i = d.lastLess(m.param1);
	if (i && i->isClearTo() && i->getEndKey() >= m.param1)
		m.param1 = i.key();

	// If another clear overlaps the end of this one, engulf it; otherwise expand
	i = d.lastLessOrEqual(m.param2);
	if (i && i->isClearTo() && i->getEndKey() >= m.param2) {
		m.param2 = i->getEndKey();
	} else if (eager->enableClearRangeEagerReads) {
		// Expand to the next set or clear (from storage or latestVersion), and if it
		// is a clear, engulf it as well

		// We can get lower_bound from the result of lastLessOrEqual
		if (i) {
			if (i.key() != m.param2) {
				++i;
			}
		} else {
			// There's nothing less than or equal to m.param2 in view, so
			// begin() is the first thing greater than m.param2, or end().
			// Either way that's the correct result for lower_bound.
			i = d.begin();
		}
		if (EXPENSIVE_VALIDATION) {
			ASSERT(i == d.lower_bound(m.param2));
		}

		KeyRef endKeyAtStorageVersion =
		    m.param2 == eagerTrustedEnd ? eagerTrustedEnd : std::min(eager->getKeyEnd(m.param2), eagerTrustedEnd);
		if (!i || endKeyAtStorageVersion < i.key())
			m.param2 = endKeyAtStorageVersion;
		else if (i->isClearTo())
			m.param2 = i->getEndKey();
		else
			m.param2 = i.key();
	}
}

void applyMutation(StorageServer* self,
                   MutationRef const& m,
                   Arena& arena,
                   StorageServer::VersionedData& data,
                   Version version) {
	// m is expected to be in arena already
	// Clear split keys are added to arena
	StorageMetrics metrics;
	// FIXME: remove the / 2 and double the related knobs.
	metrics.bytesWrittenPerKSecond = mvccStorageBytes(m) / 2; // comparable to counter.bytesInput / 2
	metrics.iosPerKSecond = 1;
	self->metrics.notify(m.param1, metrics);

	if (m.type == MutationRef::SetValue) {
		// VersionedMap (data) is bookkeeping all empty ranges. If the key to be set is new, it is supposed to be in a
		// range what was empty. Break the empty range into halves.
		auto prev = data.latestLastLessOrEqual(m.param1);
		if (prev && prev->isClearTo() && prev->getEndKey() > m.param1) {
			ASSERT(prev.key() <= m.param1);
			KeyRef end = prev->getEndKey();
			// the insert version of the previous clear is preserved for the "left half", because in
			// changeDurableVersion() the previous clear is still responsible for removing it insert() invalidates prev,
			// so prev.key() is not safe to pass to it by reference
			data.insert(KeyRef(prev.key()),
			            ValueOrClearToRef::clearTo(m.param1),
			            prev.insertVersion()); // overwritten by below insert if empty
			KeyRef nextKey = keyAfter(m.param1, arena);
			if (end != nextKey) {
				ASSERT(end > nextKey);
				// the insert version of the "right half" is not preserved, because in changeDurableVersion() this set
				// is responsible for removing it
				// FIXME: This copy is technically an asymptotic problem, definitely a waste of memory (copy of keyAfter
				// is a waste, but not asymptotic)
				data.insert(nextKey, ValueOrClearToRef::clearTo(KeyRef(arena, end)));
			}
			++self->counters.pTreeClearSplits;
		}
		data.insert(m.param1, ValueOrClearToRef::value(m.param2));
		self->watches.trigger(m.param1);
		++self->counters.pTreeSets;
	} else if (m.type == MutationRef::ClearRange) {
		data.erase(m.param1, m.param2);
		ASSERT(m.param2 > m.param1);
		if (EXPENSIVE_VALIDATION) {
			ASSERT(!data.isClearContaining(data.atLatest(), m.param1));
		}
		data.insert(m.param1, ValueOrClearToRef::clearTo(m.param2));
		self->watches.triggerRange(m.param1, m.param2);
		++self->counters.pTreeClears;
	}
}

// Akanksha: Remove the specified key range from the storage server's data.
// update loop → applyPrivateData → changeServerKeys(not assigned) → removeDataRange
void removeDataRange(StorageServer* ss,
                     Standalone<VerUpdateRef>& mLV,
                     KeyRangeMap<Reference<ShardInfo>>& shards,
                     KeyRangeRef range) {
	// modify the latest version of data to remove all sets and trim all clears to exclude range.
	// Add a clear to mLV (mutationLog[data.getLatestVersion()]) that ensures all keys in range are removed from the
	// disk when this latest version becomes durable mLV is also modified if necessary to ensure that split clears can
	// be forgotten

	MutationRef clearRange(MutationRef::ClearRange, range.begin, range.end);
	// Akanksha: 1. Add range to the mutation log to ensure it is removed from RocksDB disk through Compaction.
	clearRange = ss->addMutationToMutationLog(mLV, clearRange);

	// Akanksha: 2.Get the SS memory changes as well.
	auto& data = ss->mutableData();

	// Akanksha: 3. Start from this shard end and move untill you find a shard that is owned by this storage server.
	// Expand the range to the right to include other shards not in versionedData
	for (auto r = shards.rangeContaining(range.end); r != shards.ranges().end() && !r->value()->isInVersionedData();
	     ++r) {
		range = KeyRangeRef(range.begin, r->end());
	}

	// Akanksha: 4. look into the SS's memory (sorted order) and
	// returns the last entry whose key is less than range.end (shard removal extended).
	// because entries in memory never overlap. So return last entry.
	// And if endClear->getEndKey() > range.end (past) then split from range.end to endClear->getEndKey().
	// Add it to memory + mutation log to ensure it is properly tracked and removed when necessary.
	auto endClear = data.latestLastLess(range.end);
	if (endClear && endClear->isClearTo() && endClear->getEndKey() > range.end) {
		// This clear has been bumped up to insertVersion==data.getLatestVersion and needs a corresponding mutation log
		// entry to forget
		MutationRef m(MutationRef::ClearRange, range.end, endClear->getEndKey());
		m = ss->addMutationToMutationLog(mLV, m);
		data.insert(m.param1, ValueOrClearToRef::clearTo(m.param2));
		++ss->counters.kvSystemClearRanges;
	}

	/// Akanksha: 5. Do the same thing before start key of the range.
	auto beginClear = data.latestLastLess(range.begin);
	if (beginClear && beginClear->isClearTo() && beginClear->getEndKey() > range.begin) {
		// We don't need any special mutationLog entry - because the begin key and insert version are unchanged the
		// original clear
		//   mutation works to forget this one - but we need range.begin in the right arena
		KeyRef rb(mLV.arena(), range.begin);
		// insert() invalidates beginClear, so beginClear.key() is not safe to pass to it by reference
		data.insert(KeyRef(beginClear.key()), ValueOrClearToRef::clearTo(rb), beginClear.insertVersion());
	}

	// Remove this shard mutations from memory.
	data.erase(range.begin, range.end);
}

void setAvailableStatus(StorageServer* self, KeyRangeRef keys, bool available);
void setAssignedStatus(StorageServer* self, KeyRangeRef keys, bool nowAssigned);
void updateStorageShard(StorageServer* self, StorageServerShard shard);
void setRangeBasedBulkLoadStatus(StorageServer* self, KeyRangeRef keys, const SSBulkLoadMetadata& ssBulkLoadMetadata);

void coalesceShards(StorageServer* data, KeyRangeRef keys) {
	auto shardRanges = data->shards.intersectingRanges(keys);
	auto fullRange = data->shards.ranges();

	auto iter = shardRanges.begin();
	if (iter != fullRange.begin())
		--iter;
	auto iterEnd = shardRanges.end();
	if (iterEnd != fullRange.end())
		++iterEnd;

	bool lastReadable = false;
	bool lastNotAssigned = false;
	KeyRangeMap<Reference<ShardInfo>>::iterator lastRange;

	for (; iter != iterEnd; ++iter) {
		if (lastReadable && iter->value()->isReadable()) {
			KeyRange range = KeyRangeRef(lastRange->begin(), iter->end());
			data->addShard(ShardInfo::newReadWrite(range, data));
			iter = data->shards.rangeContaining(range.begin);
		} else if (lastNotAssigned && iter->value()->notAssigned()) {
			KeyRange range = KeyRangeRef(lastRange->begin(), iter->end());
			data->addShard(ShardInfo::newNotAssigned(range));
			iter = data->shards.rangeContaining(range.begin);
		}

		lastReadable = iter->value()->isReadable();
		lastNotAssigned = iter->value()->notAssigned();
		lastRange = iter;
	}
}

template <class T>
void addMutation(T& target, Version version, bool fromFetch, MutationRef const& mutation) {
	target.addMutation(version, fromFetch, mutation);
}

template <class T>
void addMutation(Reference<T>& target, Version version, bool fromFetch, MutationRef const& mutation) {
	addMutation(*target, version, fromFetch, mutation);
}

template <class T>
void splitMutations(StorageServer* data, KeyRangeMap<T>& map, VerUpdateRef const& update) {
	for (int i = 0; i < update.mutations.size(); i++) {
		splitMutation(data, map, update.mutations[i], update.version, update.version);
	}
}

template <class T>
void splitMutation(StorageServer* data, KeyRangeMap<T>& map, MutationRef const& m, Version ver, bool fromFetch) {
	if (isSingleKeyMutation((MutationRef::Type)m.type)) {
		if (!SHORT_CIRCUT_ACTUAL_STORAGE || !normalKeys.contains(m.param1))
			addMutation(map.rangeContaining(m.param1)->value(), ver, fromFetch, m);
	} else if (m.type == MutationRef::ClearRange) {
		KeyRangeRef mKeys(m.param1, m.param2);
		if (!SHORT_CIRCUT_ACTUAL_STORAGE || !normalKeys.contains(mKeys)) {
			auto r = map.intersectingRanges(mKeys);
			for (auto i = r.begin(); i != r.end(); ++i) {
				KeyRangeRef k = mKeys & i->range();
				addMutation(i->value(), ver, fromFetch, MutationRef((MutationRef::Type)m.type, k.begin, k.end));
			}
		}
	} else {
		ASSERT(false); // Unknown mutation type in splitMutations
	}
}

Future<Void> logFetchKeysWarning(AddingShard* shard) {
	double startTime = now();
	while (true) {
		double waitSeconds = buggify() ? 5.0 : 600.0;
		co_await delay(waitSeconds);

		const auto traceEventLevel =
		    waitSeconds > SERVER_KNOBS->FETCH_KEYS_TOO_LONG_TIME_CRITERIA ? SevWarnAlways : SevInfo;
		TraceEvent(traceEventLevel, "FetchKeysTooLong")
		    .detail("Duration", now() - startTime)
		    .detail("Phase", shard->phase)
		    .detail("Begin", shard->keys.begin)
		    .detail("End", shard->keys.end);
	}
}

class FetchKeysMetricReporter {
	const UID uid;
	const double startTime;
	int fetchedBytes;
	StorageServer::FetchKeysHistograms& histograms;
	StorageServer::CurrentRunningFetchKeys& currentRunning;
	Counter& bytesFetchedCounter;
	Counter& kvFetchedCounter;

public:
	FetchKeysMetricReporter(const UID& uid_,
	                        const double startTime_,
	                        const KeyRange& keyRange,
	                        StorageServer::FetchKeysHistograms& histograms_,
	                        StorageServer::CurrentRunningFetchKeys& currentRunning_,
	                        Counter& bytesFetchedCounter,
	                        Counter& kvFetchedCounter)
	  : uid(uid_), startTime(startTime_), fetchedBytes(0), histograms(histograms_), currentRunning(currentRunning_),
	    bytesFetchedCounter(bytesFetchedCounter), kvFetchedCounter(kvFetchedCounter) {

		currentRunning.recordStart(uid, keyRange);
	}

	void addFetchedBytes(const int bytes, const int kvCount) {
		fetchedBytes += bytes;
		bytesFetchedCounter += bytes;
		kvFetchedCounter += kvCount;
	}

	~FetchKeysMetricReporter() {
		double latency = now() - startTime;

		// If fetchKeys is *NOT* run, i.e. returning immediately, still report a record.
		if (latency == 0)
			latency = 1e6;

		const uint32_t bandwidth = fetchedBytes / latency;

		histograms.latency->sampleSeconds(latency);
		histograms.bytes->sample(fetchedBytes);
		histograms.bandwidth->sample(bandwidth);

		currentRunning.recordFinish(uid);
	}
};

Future<Void> tryGetRange(PromiseStream<RangeResult> results, Transaction* tr, KeyRange keys) {
	if (SERVER_KNOBS->FETCH_USING_STREAMING) {
		co_await tr->getRangeStream(results, keys, GetRangeLimits(), Snapshot::True);
		co_return;
	}

	KeySelectorRef begin = firstGreaterOrEqual(keys.begin);
	KeySelectorRef end = firstGreaterOrEqual(keys.end);

	try {
		while (true) {
			GetRangeLimits limits(GetRangeLimits::ROW_LIMIT_UNLIMITED, SERVER_KNOBS->FETCH_BLOCK_BYTES);
			limits.minRows = 0;
			RangeResult rep = co_await tr->getRange(begin, end, limits, Snapshot::True);
			results.send(rep);

			if (!rep.more) {
				results.sendError(end_of_stream());
				co_return;
			}

			begin = rep.nextBeginKeySelector();
		}
	} catch (Error& e) {
		if (e.code() == error_code_actor_cancelled) {
			throw;
		}
		results.sendError(e);
		throw;
	}
}

bool fetchKeyCanRetry(const Error& e) {
	switch (e.code()) {
	case error_code_end_of_stream:
	case error_code_connection_failed:
	case error_code_transaction_too_old:
	case error_code_future_version:
	case error_code_process_behind:
	case error_code_server_overloaded:
	case error_code_grv_proxy_memory_limit_exceeded:
	case error_code_commit_proxy_memory_limit_exceeded:
	case error_code_storage_replica_comparison_error:
	case error_code_unreachable_storage_replica:
	case error_code_bulkload_task_failed: // for fetchKey based bulkload
		return true;
	default:
		return false;
	}
}

Future<Void> bulkLoadFetchKeyValueFileToLoad(StorageServer* data,
                                             std::string dir,
                                             BulkLoadTaskState bulkLoadTaskState,
                                             std::shared_ptr<BulkLoadFileSetKeyMap> localFileSets) {
	localFileSets->clear();
	ASSERT(bulkLoadTaskState.getLoadType() == BulkLoadType::SST);
	TraceEvent(bulkLoadVerboseEventSev(), "SSBulkLoadTaskFetchSSTFile", data->thisServerID)
	    .detail("JobID", bulkLoadTaskState.getJobId().toString())
	    .detail("TaskID", bulkLoadTaskState.getTaskId().toString())
	    .detail("Dir", abspath(dir));
	double fetchStartTime = now();
	// Download data file from fromRemoteFileSet to toLocalFileSet
	std::shared_ptr<BulkLoadFileSetKeyMap> fromRemoteFileSets = std::make_shared<BulkLoadFileSetKeyMap>();
	for (const auto& manifest : bulkLoadTaskState.getManifests()) {
		fromRemoteFileSets->push_back(std::make_pair(manifest.getRange(), manifest.getFileSet()));
		// Note that manifest.range may contain more than the task range. We will cut-off data outside the task
		// range when we read the kvs.
	}
	co_await bulkLoadDownloadTaskFileSets(
	    bulkLoadTaskState.getTransportMethod(), fromRemoteFileSets, localFileSets, dir, data->thisServerID);
	// Do not need byte sampling locally in fetchKeys
	const double duration = now() - fetchStartTime;
	const int64_t totalBytes = bulkLoadTaskState.getTotalBytes();

	std::string localFileSetString;
	int count = 0;
	for (auto iter = localFileSets->cbegin(); iter < localFileSets->cend(); iter++) {
		localFileSetString = localFileSetString + iter->first.toString() + ", " + iter->second.toString();
		count++;
		if (count < localFileSets->size()) {
			localFileSetString = localFileSetString + ", ";
		}
	}
	TraceEvent(bulkLoadVerboseEventSev(), "SSBulkLoadTaskFetchSSTFileFetched", data->thisServerID)
	    .detail("JobID", bulkLoadTaskState.getJobId().toString())
	    .detail("TaskID", bulkLoadTaskState.getTaskId().toString())
	    .detail("Dir", abspath(dir))
	    .detail("LocalFileSetMap", localFileSetString)
	    .detail("Duration", duration)
	    .detail("TotalBytes", totalBytes)
	    .detail("Rate", duration == 0 ? -1.0 : (double)totalBytes / duration);
}

Future<Void> tryGetRangeForBulkLoadFromSST(PromiseStream<RangeResult> results,
                                           KeyRange keys,
                                           std::string sstFilePath,
                                           bool lastOne) {
	Key beginKey = keys.begin;
	Key endKey = keys.end;
	try {
		std::unique_ptr<IRocksDBSstFileReader> reader = newRocksDBSstFileReader(
		    keys, SERVER_KNOBS->SS_BULKLOAD_GETRANGE_BATCH_SIZE, SERVER_KNOBS->FETCH_BLOCK_BYTES);
		if (reader == nullptr) {
			TraceEvent(SevWarnAlways, "SSBulkLoadNoSstReader")
			    .detail("Reason", "Binary was built without RocksDB and cannot read SST files")
			    .detail("File", sstFilePath);
			throw unsupported_operation();
		}
		// TODO(BulkLoad): this can be a slow task. We will make this as async call.
		reader->open(abspath(sstFilePath));
		while (true) {
			// TODO(BulkLoad): this is a blocking call. We will make this as async call.
			RangeResult rep = reader->getRange(KeyRangeRef(beginKey, endKey));
			if (!rep.more) {
				if (lastOne) {
					rep.more = false;
					results.send(rep);
					results.sendError(end_of_stream());
					co_return;
				} else {
					if (!rep.empty()) {
						rep.more = true;
						// Avoid breaking readThrough contract
						// The reply cannot be empty of the more is true
						results.send(rep);
					}
					co_return;
				}
			} else {
				results.send(rep);
			}
			beginKey = keyAfter(rep.back().key);
			co_await delay(0.1); // context switch to avoid busy loop
		}
	} catch (Error& e) {
		if (e.code() == error_code_actor_cancelled) {
			throw;
		}
		results.sendError(bulkload_task_failed());
		throw;
	}
}

Future<Void> tryGetRangeForBulkLoad(PromiseStream<RangeResult> results,
                                    KeyRange keys /* only read data within the keys */,
                                    std::shared_ptr<BulkLoadFileSetKeyMap> localFileSets) {
	try {
		// Build bulkLoadFileSetsToLoad
		std::vector<std::pair<KeyRange, BulkLoadFileSet>> bulkLoadFileSetsToLoad;
		KeyRangeMap<BulkLoadFileSet> localFileSetMap;
		for (auto it = localFileSets->begin(); it < localFileSets->end(); ++it) {
			localFileSetMap.insert(it->first, it->second);
		}
		for (auto range : localFileSetMap.intersectingRanges(keys)) {
			if (!range->value().isValid()) {
				continue;
			}
			// Skip empty ranges (no data file to load)
			if (!range->value().hasDataFile()) {
				TraceEvent("SSBulkLoadTaskSkipEmptyRange")
				    .detail("Range", range->range())
				    .detail("Reason", "No data file for empty range");
				continue;
			}
			bulkLoadFileSetsToLoad.push_back(std::make_pair(range->range(), range->value()));
		}

		// Handle the case where no files match the requested key range
		if (bulkLoadFileSetsToLoad.empty()) {
			// No files to load - send empty result and end the stream
			RangeResult emptyResult;
			emptyResult.more = false;
			results.send(emptyResult);
			results.sendError(end_of_stream());
			co_return;
		}

		for (int i = 0; i < bulkLoadFileSetsToLoad.size(); ++i) {
			std::string sstFilePath = bulkLoadFileSetsToLoad[i].second.getDataFileFullPath();
			KeyRange rangeToLoad = bulkLoadFileSetsToLoad[i].first & keys;
			ASSERT(!rangeToLoad.empty());
			co_await tryGetRangeForBulkLoadFromSST(
			    results, rangeToLoad, sstFilePath, i == bulkLoadFileSetsToLoad.size() - 1);
		}
	} catch (Error& e) {
		if (e.code() == error_code_actor_cancelled) {
			throw;
		}
		results.sendError(bulkload_task_failed());
		throw;
	}
}

// Stage one whole sample file so a failed read cannot publish partial samples or notify metrics twice.
static std::vector<KeyValue> readBulkLoadByteSamples(const std::string& path, KeyRangeRef range) {
	auto reader = newRocksDBSstFileReader();
	if (!reader) {
		throw unsupported_operation();
	}
	reader->open(abspath(path));
	std::vector<KeyValue> samples;
	while (reader->hasNext()) {
		KeyValue kv = reader->next();
		if (range.contains(kv.key)) {
			if (kv.value.size() != sizeof(int64_t)) {
				throw file_corrupt();
			}
			samples.push_back(std::move(kv));
		}
	}
	return samples;
}

static Future<Void> rebuildBulkLoadByteSamples(StorageServer* data, KeyRange range, ReadOptions options) {
	Key begin = range.begin;
	while (begin < range.end) {
		Optional<RangeResult> page;
		try {
			page = co_await data->storage.readRange(KeyRangeRef(begin, range.end),
			                                        SERVER_KNOBS->SS_BULKLOAD_GETRANGE_BATCH_SIZE,
			                                        SERVER_KNOBS->FETCH_BLOCK_BYTES,
			                                        options);
		} catch (Error& e) {
			if (e.code() != error_code_transaction_too_old && e.code() != error_code_server_overloaded) {
				throw;
			}
		}
		if (!page.present()) {
			co_await delayJittered(FLOW_KNOBS->PREVENT_FAST_SPIN_DELAY);
			continue;
		}
		for (const auto& kv : page.get()) {
			data->byteSampleApplySet(kv, invalidVersion);
		}
		if (!page.get().more) {
			break;
		}
		begin = page.get().getReadThrough();
	}
	co_return;
}

static Future<Void> processSampleFiles(StorageServer* data,
                                       KeyRange maxRange,
                                       std::shared_ptr<BulkLoadFileSetKeyMap> localFileSets,
                                       ReadOptions options) {
	for (const auto& [range, fileSet] : *localFileSets) {
		if (!fileSet.hasByteSampleFile()) {
			continue;
		}

		KeyRange sampleRange = range & maxRange;
		const std::string path = fileSet.getBytesSampleFileFullPath();
		Optional<std::vector<KeyValue>> samples;
		try {
			samples = readBulkLoadByteSamples(path, sampleRange);
		} catch (Error& e) {
			// Only recover errors reading the external input. Errors applying samples to local storage
			// must still reach the storage server's error handler.
			if (e.code() != error_code_file_corrupt && e.code() != error_code_io_error &&
			    e.code() != error_code_transaction_too_old && e.code() != error_code_operation_failed) {
				throw;
			}
			TraceEvent(SevWarnAlways, "BulkLoadRebuildByteSample", data->thisServerID)
			    .error(e)
			    .detail("File", path)
			    .detail("Range", sampleRange);
		}

		if (!samples.present()) {
			co_await rebuildBulkLoadByteSamples(data, sampleRange, options);
			continue;
		}
		for (const auto& kv : samples.get()) {
			int64_t size = BinaryReader::fromStringRef<int64_t>(kv.value, Unversioned());
			data->metrics.byteSample.sample.insert(kv.key, size);
			data->metrics.notifyBytes(kv.key, size);
			data->addMutationToMutationLogOrStorage(
			    invalidVersion,
			    MutationRef(MutationRef::SetValue, kv.key.withPrefix(persistByteSampleKeys.begin), kv.value));
		}
	}
}

// Filter the whole task's file set down to what this fetchKeys owns. The set spans the task, while `keys` is a
// single destination shard piece, so files outside `keys` are routine rather than a fault. A straddling file is
// still returned -- it holds keys this fetch owns and only the KV-replay path can clip it to `keys` -- but it
// clears *allOwnedContained, disqualifying the fetch from whole-file ingest.
static BulkLoadFileSetKeyMap selectOwnedBulkLoadFileSets(const BulkLoadFileSetKeyMap& taskFileSets,
                                                         KeyRangeRef keys,
                                                         bool* allOwnedContained,
                                                         KeyRange* firstUncontained) {
	ASSERT(allOwnedContained != nullptr);
	BulkLoadFileSetKeyMap owned;
	*allOwnedContained = true;
	for (const auto& fileSetPair : taskFileSets) {
		if (!keys.intersects(fileSetPair.first)) {
			continue;
		}
		if (!keys.contains(fileSetPair.first)) {
			if (*allOwnedContained && firstUncontained != nullptr) {
				*firstUncontained = fileSetPair.first;
			}
			*allOwnedContained = false;
		}
		owned.push_back(fileSetPair);
	}
	return owned;
}

TEST_CASE("/fdbserver/storageserver/nextAuditBatchBytes") {
	const int floorBytes = 256000;
	const int ceilingBytes = 4000000;

	// Failure halves, and keeps halving, but never below the floor. The floor is not hang protection
	// (GetRangeLimits sets minRows=1, so even a zero budget still returns a key): it exists because a
	// budget of -1 reads as BYTE_LIMIT_UNLIMITED, below -1 fails as range_limits_invalid, and 0 costs a
	// round trip per key. See nextAuditBatchBytes().
	ASSERT_EQ(nextAuditBatchBytes(ceilingBytes, false, floorBytes, ceilingBytes), 2000000);
	ASSERT_EQ(nextAuditBatchBytes(2000000, false, floorBytes, ceilingBytes), 1000000);
	int budget = ceilingBytes;
	for (int i = 0; i < 100; ++i) {
		budget = nextAuditBatchBytes(budget, false, floorBytes, ceilingBytes);
		ASSERT(budget >= floorBytes && budget <= ceilingBytes);
	}
	ASSERT_EQ(budget, floorBytes);

	// Success increases additively (a quarter of the ceiling) and saturates at the ceiling rather than
	// overshooting it.
	ASSERT_EQ(nextAuditBatchBytes(floorBytes, true, floorBytes, ceilingBytes), floorBytes + ceilingBytes / 4);
	ASSERT_EQ(nextAuditBatchBytes(ceilingBytes, true, floorBytes, ceilingBytes), ceilingBytes);
	budget = floorBytes;
	for (int i = 0; i < 100; ++i) {
		budget = nextAuditBatchBytes(budget, true, floorBytes, ceilingBytes);
		ASSERT(budget >= floorBytes && budget <= ceilingBytes);
	}
	ASSERT_EQ(budget, ceilingBytes);

	// A huge ceiling must not overflow int when the increment is added.
	ASSERT_EQ(
	    nextAuditBatchBytes(std::numeric_limits<int>::max() - 1, true, floorBytes, std::numeric_limits<int>::max()),
	    std::numeric_limits<int>::max());

	// Degenerate configurations: floor above ceiling, and a zero/negative current budget.
	ASSERT_EQ(nextAuditBatchBytes(1000, false, 5000, 1000), 5000); // floor wins, clamped up
	ASSERT(nextAuditBatchBytes(0, false, floorBytes, ceilingBytes) >= floorBytes);
	ASSERT(nextAuditBatchBytes(-1, true, floorBytes, ceilingBytes) >= floorBytes);
	ASSERT(nextAuditBatchBytes(0, false, 0, 0) >= 1); // never returns a budget of zero

	// Randomized: the budget stays inside the window no matter the sequence of outcomes.
	budget = deterministicRandom()->randomInt(floorBytes, ceilingBytes);
	for (int i = 0; i < 1000; ++i) {
		budget = nextAuditBatchBytes(budget, deterministicRandom()->coinflip(), floorBytes, ceilingBytes);
		ASSERT(budget >= floorBytes && budget <= ceilingBytes);
	}

	return Void();
}

TEST_CASE("/fdbserver/storageserver/selectOwnedBulkLoadFileSets") {
	auto entry = [](StringRef begin, StringRef end) {
		return std::make_pair(KeyRange(KeyRangeRef(begin, end)), BulkLoadFileSet());
	};
	bool allContained = false;
	KeyRange uncontained;

	// Fetch owns the whole task.
	{
		BulkLoadFileSetKeyMap task{ entry("a"_sr, "c"_sr), entry("c"_sr, "e"_sr) };
		auto owned = selectOwnedBulkLoadFileSets(task, KeyRangeRef("a"_sr, "e"_sr), &allContained, &uncontained);
		ASSERT_EQ(owned.size(), 2);
		ASSERT(allContained);
	}

	// Disjoint ("e"-"g") and adjacent ("c"-"e") files are dropped without disqualifying the fetch.
	{
		BulkLoadFileSetKeyMap task{ entry("a"_sr, "c"_sr), entry("c"_sr, "e"_sr), entry("e"_sr, "g"_sr) };
		auto owned = selectOwnedBulkLoadFileSets(task, KeyRangeRef("a"_sr, "c"_sr), &allContained, &uncontained);
		ASSERT_EQ(owned.size(), 1);
		ASSERT(owned[0].first == KeyRangeRef("a"_sr, "c"_sr));
		ASSERT(allContained);
	}

	// A straddling file is retained, but disqualifies the fetch.
	{
		BulkLoadFileSetKeyMap task{ entry("a"_sr, "d"_sr) };
		auto owned = selectOwnedBulkLoadFileSets(task, KeyRangeRef("a"_sr, "c"_sr), &allContained, &uncontained);
		ASSERT_EQ(owned.size(), 1);
		ASSERT(!allContained);
		ASSERT(uncontained == KeyRangeRef("a"_sr, "d"_sr));
	}

	// As does one spanning it.
	{
		BulkLoadFileSetKeyMap task{ entry("a"_sr, "z"_sr) };
		auto owned = selectOwnedBulkLoadFileSets(task, KeyRangeRef("c"_sr, "e"_sr), &allContained, &uncontained);
		ASSERT_EQ(owned.size(), 1);
		ASSERT(!allContained);
	}

	// Empty task file set is vacuously contained.
	{
		BulkLoadFileSetKeyMap task;
		auto owned = selectOwnedBulkLoadFileSets(task, KeyRangeRef("a"_sr, "z"_sr), &allContained, &uncontained);
		ASSERT_EQ(owned.size(), 0);
		ASSERT(allContained);
	}

	// Across pieces partitioning the task range, every file must be claimed exactly once: zero loses it, twice
	// ingests the same keys under two shards.
	{
		BulkLoadFileSetKeyMap task{
			entry("a"_sr, "c"_sr), entry("c"_sr, "e"_sr), entry("e"_sr, "g"_sr), entry("g"_sr, "i"_sr)
		};
		const std::vector<KeyRangeRef> pieces{ KeyRangeRef("a"_sr, "c"_sr),
			                                   KeyRangeRef("c"_sr, "g"_sr),
			                                   KeyRangeRef("g"_sr, "i"_sr) };
		std::map<std::string, int> owners;
		for (const auto& piece : pieces) {
			bool contained = false;
			for (const auto& ownedPair : selectOwnedBulkLoadFileSets(task, piece, &contained, nullptr)) {
				owners[ownedPair.first.begin.toString()]++;
			}
			ASSERT(contained); // the partition is manifest-aligned, so nothing straddles
		}
		ASSERT_EQ(owners.size(), task.size());
		for (const auto& ownerPair : owners) {
			ASSERT_EQ(ownerPair.second, 1);
		}
	}

	return Void();
}

// Ingests the pending SST files under `pathPrefix`. It first waits for the next commit, so that the clears of their
// range are in RocksDB before the files; a clear committed after the ingest would hide the ingested data.
Future<Void> ingestFetchedSstFiles(StorageServer* data, std::string pathPrefix) {
	co_await data->durableVersion.whenAtLeast(data->storageVersion() + 1);
	co_await data->storage.getKeyValueStore()->ingestPendingSSTFiles(pathPrefix);
}

Future<Void> fetchKeys(StorageServer* data, AddingShard* shard) {
	const UID fetchKeysID = deterministicRandom()->randomUniqueID();
	TraceInterval interval("FetchKeys");
	KeyRange keys = shard->keys;
	Future<Void> warningLogger = logFetchKeysWarning(shard);
	const double startTime = now();
	Version fetchVersion = invalidVersion;
	int64_t totalBytes = 0;
	int priority = dataMovementPriority(shard->reason);
	UID dataMoveId = shard->getSSBulkLoadMetadata().getDataMoveId();
	ConductBulkLoad conductBulkLoad = ConductBulkLoad(shard->getSSBulkLoadMetadata().getConductBulkLoad());
	std::string bulkLoadLocalDir =
	    joinPath(joinPath(data->bulkLoadFolder, dataMoveId.toString()), fetchKeysID.toString());
	std::shared_ptr<BulkLoadFileSetKeyMap> localBulkLoadFileSets;
	// Since the fetchKey can split, so multiple fetchkeys can have the same data move id. We want each fetchkey
	// downloads its file without conflict, so we add fetchKeysID to the bulkLoadLocalDir.
	PromiseStream<Key> destroyedFeeds;
	bool useSstIngestion = false;
	std::string pendingSSTPathPrefix; // Where this fetch's blocks are being written; empty when nothing is pending.
	int64_t pendingSSTBytes = 0;
	int pendingSSTGroups = 0;
	int64_t skippedEmptyClears = 0;
	FetchKeysMetricReporter metricReporter(fetchKeysID,
	                                       startTime,
	                                       keys,
	                                       data->fetchKeysHistograms,
	                                       data->currentRunningFetchKeys,
	                                       data->counters.bytesFetched,
	                                       data->counters.kvFetched);

	// Set read options to use non-caching reads and set Fetch type unless low priority data fetching is disabled by
	// a knob
	// TODO: FETCH_KEYS_LOWER_PRIORITY is not yet fully implemented.
	ReadOptions readOptions = ReadOptions(
	    {}, SERVER_KNOBS->FETCH_KEYS_LOWER_PRIORITY ? ReadType::FETCH : ReadType::NORMAL, CacheResult::False);

	if (conductBulkLoad) {
		TraceEvent(bulkLoadPerfEventSev(), "SSBulkLoadTaskFetchKey", data->thisServerID)
		    .detail("DataMoveId", dataMoveId.toString())
		    .detail("Range", keys)
		    .detail("Phase", "Begin")
		    .detail("ConcurrentTasks", data->bulkLoadMetrics->getOngoingTasks())
		    .detail("FKID", fetchKeysID);
		data->bulkLoadMetrics->addTask();
	}

	// delay(0) to force a return to the run loop before the work of fetchKeys is started.
	// This allows adding->start() to be called inline with CSK.
	try {
		if (conductBulkLoad) {
			TraceEvent(SevDebug, "SSBulkLoadFetchKeysBeforeCoreStarted", data->thisServerID)
			    .detail("FKID", fetchKeysID)
			    .detail("DataMoveId", dataMoveId)
			    .detail("Elapsed", now() - startTime);
		}
		co_await (data->coreStarted.getFuture() && delay(0));
		if (conductBulkLoad) {
			TraceEvent(SevDebug, "SSBulkLoadFetchKeysAfterCoreStarted", data->thisServerID)
			    .detail("FKID", fetchKeysID)
			    .detail("DataMoveId", dataMoveId)
			    .detail("Elapsed", now() - startTime);
		}

		// On SS Reboot, durableVersion == latestVersion, so any mutations we add to the mutation log would be
		// skipped if added before latest version advances. To ensure this doesn't happen, we wait for version to
		// increase by one if this fetchKeys was initiated by a changeServerKeys from restoreDurableState
		if (data->version.get() == data->durableVersion.get()) {
			if (conductBulkLoad) {
				TraceEvent(SevDebug, "SSBulkLoadFetchKeysBeforeVersionAdvance", data->thisServerID)
				    .detail("FKID", fetchKeysID)
				    .detail("DataMoveId", dataMoveId)
				    .detail("CurrentVersion", data->version.get())
				    .detail("Elapsed", now() - startTime);
			}
			co_await data->version.whenAtLeast(data->version.get() + 1);
			co_await delay(0);
			if (conductBulkLoad) {
				TraceEvent(SevDebug, "SSBulkLoadFetchKeysAfterVersionAdvance", data->thisServerID)
				    .detail("FKID", fetchKeysID)
				    .detail("DataMoveId", dataMoveId)
				    .detail("CurrentVersion", data->version.get())
				    .detail("Elapsed", now() - startTime);
			}
		}
	} catch (Error& e) {
		throw e;
	}

	try {
		DEBUG_KEY_RANGE("fetchKeysBegin", data->version.get(), shard->keys, data->thisServerID);

		TraceEvent(SevDebug, interval.begin(), data->thisServerID)
		    .detail("KeyBegin", shard->keys.begin)
		    .detail("KeyEnd", shard->keys.end)
		    .detail("Version", data->version.get())
		    .detail("FKID", fetchKeysID)
		    .detail("DataMoveId", dataMoveId)
		    .detail("ConductBulkLoad", conductBulkLoad);

		validate(data);

		// Wait (if necessary) for the latest version at which any key in keys was previously available (+1) to be
		// durable
		auto navr = data->newestAvailableVersion.intersectingRanges(keys);
		Version lastAvailable = invalidVersion;
		for (auto r = navr.begin(); r != navr.end(); ++r) {
			ASSERT(r->value() != latestVersion);
			lastAvailable = std::max(lastAvailable, r->value());
		}
		auto ndvr = data->newestDirtyVersion.intersectingRanges(keys);
		for (auto r = ndvr.begin(); r != ndvr.end(); ++r)
			lastAvailable = std::max(lastAvailable, r->value());

		if (lastAvailable != invalidVersion && lastAvailable >= data->durableVersion.get()) {
			CODE_PROBE(true, "FetchKeys waits for previous available version to be durable");
			if (conductBulkLoad) {
				TraceEvent(SevDebug, "SSBulkLoadFetchKeysBeforeDurableVersionWait", data->thisServerID)
				    .detail("FKID", fetchKeysID)
				    .detail("DataMoveId", dataMoveId)
				    .detail("LastAvailable", lastAvailable)
				    .detail("CurrentDurableVersion", data->durableVersion.get())
				    .detail("Elapsed", now() - startTime);
			}
			co_await data->durableVersion.whenAtLeast(lastAvailable + 1);
			if (conductBulkLoad) {
				TraceEvent(SevDebug, "SSBulkLoadFetchKeysAfterDurableVersionWait", data->thisServerID)
				    .detail("FKID", fetchKeysID)
				    .detail("DataMoveId", dataMoveId)
				    .detail("DurableVersion", data->durableVersion.get())
				    .detail("Elapsed", now() - startTime);
			}
		}

		TraceEvent(SevDebug, "FetchKeysVersionSatisfied", data->thisServerID)
		    .detail("FKID", interval.pairID)
		    .detail("DataMoveId", dataMoveId)
		    .detail("ConductBulkLoad", conductBulkLoad);

		if (conductBulkLoad) {
			TraceEvent(SevDebug, "SSBulkLoadFetchKeysBeforeParallelismLock", data->thisServerID)
			    .detail("FKID", fetchKeysID)
			    .detail("DataMoveId", dataMoveId)
			    .detail("Elapsed", now() - startTime);
		}
		/*
		    Akanksha: No of shards to fetch in parallel is controlled by fetchKeysParallelismLock.
		    In that shard/multiple shards,
		    Commit Side:
		        STORAGE_FETCH_BYTES = 2.5 MB controls commit speed to disk. Not the memory.
		    Reading Side:
		       FETCH_BLOCK_BYTES limits the size of each fetch block which is read from the storage server.

		    For one ~200 MB shard:
		        - ~100 requests of 2 MB, one after another, and
		        - the copy never asks for more than one block at once.
		        - While the writer waits on the 2.5 MB allowance, those blocks collect in results on the destination.
		*/
		co_await data->fetchKeysParallelismLock.take(TaskPriority::DefaultYield);
		FlowLock::Releaser holdingFKPL(data->fetchKeysParallelismLock);
		if (conductBulkLoad) {
			TraceEvent(SevDebug, "SSBulkLoadFetchKeysAfterParallelismLock", data->thisServerID)
			    .detail("FKID", fetchKeysID)
			    .detail("DataMoveId", dataMoveId)
			    .detail("Elapsed", now() - startTime);
		}

		double executeStart = now();
		++data->counters.fetchWaitingCount;
		data->counters.fetchWaitingMS += 1000 * (executeStart - startTime);

		// Fetch keys gets called while the update actor is processing mutations. data->version will not be updated
		// until all mutations for a version have been processed. We need to take the durableVersionLock to ensure
		// data->version is greater than the version of the mutation which caused the fetch to be initiated.

		if (conductBulkLoad) {
			TraceEvent(SevDebug, "SSBulkLoadFetchKeysBeforeDurableVersionLock", data->thisServerID)
			    .detail("FKID", fetchKeysID)
			    .detail("DataMoveId", dataMoveId)
			    .detail("Elapsed", now() - startTime);
		}
		co_await data->durableVersionLock.take();
		if (conductBulkLoad) {
			TraceEvent(SevDebug, "SSBulkLoadFetchKeysAfterDurableVersionLock", data->thisServerID)
			    .detail("FKID", fetchKeysID)
			    .detail("DataMoveId", dataMoveId)
			    .detail("Elapsed", now() - startTime);
		}

		shard->phase = AddingShard::Fetching;

		data->durableVersionLock.release();

		co_await delay(0);

		// Get the history
		int debug_getRangeRetries = 0;
		int debug_nextRetryToLog = 1;
		Error lastError;

		// FIXME: The client cache does not notice when servers are added to a team. To read from a local storage
		// server we must refresh the cache manually.
		data->cx->invalidateCache(keys);

		useSstIngestion = SERVER_KNOBS->FETCH_KEYS_USE_SST_INGESTION && !conductBulkLoad &&
		                  data->storage.getKeyValueStore()->supportsPendingSSTIngestion();

		while (true) {
			Transaction tr(data->cx);
			tr.setOption(FDBTransactionOptions::PRIORITY_SYSTEM_IMMEDIATE);
			tr.setOption(FDBTransactionOptions::LOCK_AWARE);
			if (SERVER_KNOBS->ENABLE_REPLICA_CONSISTENCY_CHECK_ON_DATA_MOVEMENT) {
				tr.setOption(FDBTransactionOptions::ENABLE_REPLICA_CONSISTENCY_CHECK);
				int64_t requiredReplicas = SERVER_KNOBS->DATAMOVE_CONSISTENCY_CHECK_REQUIRED_REPLICAS;
				tr.setOption(FDBTransactionOptions::CONSISTENCY_CHECK_REQUIRED_REPLICAS,
				             StringRef((uint8_t*)&requiredReplicas, sizeof(int64_t)));
			}
			tr.trState->readOptions = readOptions;
			tr.trState->taskID = TaskPriority::FetchKeys;

			// fetchVersion = data->version.get();
			// A quick fix:
			// By default, we use data->version as the fetchVersion.
			// In the case where dest SS falls far behind src SS, we use GRV as the fetchVersion instead of
			// data->version, and then the dest SS waits for catching up the fetchVersion outside the
			// fetchKeysParallelismLock.
			// For example, consider dest SS falls far behind src SS.
			// At iteration 0, dest SS selects its version as fetchVersion,
			// but cannot read src SS and result in error_code_transaction_too_old.
			// Due to error_code_transaction_too_old, dest SS starts iteration 1.
			// At iteration 1, dest SS selects GRV as fetchVersion and (suppose) can read the data from src SS.
			// Then dest SS waits its version catch up with this GRV version and write the data to disk.
			// Note that dest SS waits outside the fetchKeysParallelismLock.
			fetchVersion = std::max(shard->fetchVersion, data->version.get());
			if (g_network->isSimulated() && buggify(0.01)) {
				// Test using GRV version for fetchKey.
				lastError = transaction_too_old();
			}

			if (lastError.code() == error_code_transaction_too_old) {
				try {
					Version grvVersion = co_await tr.getRawReadVersion();
					if (g_network->isSimulated() && buggify(0.01)) {
						// Test failed GRV request.
						throw grv_proxy_memory_limit_exceeded();
					}
					fetchVersion = std::max(grvVersion, fetchVersion);
				} catch (Error& e) {
					if (e.code() == error_code_actor_cancelled) {
						throw e;
					}

					// Note that error in getting GRV doesn't affect any storage server state. Therefore, we catch
					// all errors here without failing the storage server. When error happens, fetchVersion fall
					// back to the above computed fetchVersion.
					TraceEvent(SevWarn, "FetchKeyGRVError", data->thisServerID).error(e).detail("FKID", fetchKeysID);
					lastError = e;
				}
			}
			ASSERT(fetchVersion >= shard->fetchVersion); // at this point, shard->fetchVersion is the last fetchVersion
			shard->fetchVersion = fetchVersion;
			TraceEvent(SevVerbose, "FetchKeysUnblocked", data->thisServerID)
			    .detail("FKID", interval.pairID)
			    .detail("Version", fetchVersion);

			while (!shard->updates.empty() && shard->updates[0].version <= fetchVersion)
				shard->updates.pop_front();
			tr.setVersion(fetchVersion);

			PromiseStream<RangeResult> results;
			Future<Void> hold;
			KeyRef rangeEnd;
			if (conductBulkLoad) {
				ASSERT(dataMoveIdIsValidForBulkLoad(dataMoveId)); // TODO(BulkLoad): remove dangerous assert
				// Get the bulkload task metadata from the data move metadata. Note that a SS can receive a data move
				// mutation before the bulkload task metadata is persisted. In this case, the SS will not be able to
				// read the bulkload task. SS will wait at this point until the bulkload task metadata is persisted.
				// Moreover, the bulkload task metadata is persist at a verison at least the version when this SS
				// receives the datamove mutation. Therefore, the SS should read the bulkload task metadata at a version
				// at least this SS version.
				// Note that it is possible that this SS can never get the bulkload metadata because the bulkload data
				// move is cancelled or replaced by another data move. In this case, while
				// getBulkLoadTaskStateFromDataMove get stuck, this fetchKeys is guaranteed to be cancelled.
				BulkLoadTaskState bulkLoadTaskState = co_await getBulkLoadTaskStateFromDataMove(
				    data->cx, dataMoveId, /*atLeastVersion=*/data->version.get(), data->thisServerID);
				TraceEvent(bulkLoadVerboseEventSev(), "SSBulkLoadTaskFetchKey", data->thisServerID)
				    .detail("DataMoveId", dataMoveId.toString())
				    .detail("Range", keys)
				    .detail("Phase", "Got task metadata")
				    .detail("FKID", fetchKeysID);
				// Check the correctness: bulkLoadTaskMetadata stored in dataMoveMetadata must have the same
				// dataMoveId.
				ASSERT(bulkLoadTaskState.getDataMoveId() == dataMoveId);
				// We download the data file to local disk and pass the data file path to read in the next step.
				localBulkLoadFileSets = std::make_shared<BulkLoadFileSetKeyMap>();
				// A bulkload task can do file ingestion if the task range is aligned with manifests' range.
				bool bulkloadCanIngestSSTFile = bulkLoadTaskState.canIngestFile();
				co_await bulkLoadFetchKeyValueFileToLoad(
				    data, bulkLoadLocalDir, bulkLoadTaskState, /*localFileSets=*/localBulkLoadFileSets);
				TraceEvent(bulkLoadVerboseEventSev(), "SSBulkLoadTaskFetchKey", data->thisServerID)
				    .detail("DataMoveId", dataMoveId.toString())
				    .detail("Range", keys)
				    .detail("Knobs", SERVER_KNOBS->BULK_LOAD_USE_SST_INGEST)
				    .detail("SupportsSstIngestion", data->storage.getKeyValueStore()->supportsSstIngestion())
				    .detail("Phase", "File download")
				    .detail("FKID", fetchKeysID);
				// Do SST ingestion if (1) the knob is enabled, (2) the storage engine supports SST ingestion, and
				// (3) the task range is aligned with manifests' range, and (4) every file this fetch owns fits
				// within the shard. Check (4) is needed because shard boundaries may differ between backup and
				// restore time.
				bool allFilesContained = true;
				KeyRange firstUncontainedFileRange;
				auto ownedBulkLoadFileSets = std::make_shared<BulkLoadFileSetKeyMap>(selectOwnedBulkLoadFileSets(
				    *localBulkLoadFileSets, keys, &allFilesContained, &firstUncontainedFileRange));
				// Coverage probes: the filtering above only matters when a task spans more than one
				// destination shard piece. Deliberately unannotated -- probe::assert::simOnly asserts a path
				// is reachable ONLY under simulation, and both of these are normal production behaviour.
				if (ownedBulkLoadFileSets->size() < localBulkLoadFileSets->size()) {
					CODE_PROBE(true, "bulkload fetchKeys skipped a sibling fetch's file");
				}
				if (!allFilesContained) {
					CODE_PROBE(true, "bulkload file straddles the fetched shard piece");
					TraceEvent(SevInfo, "SSBulkLoadFileRangeMismatch", data->thisServerID)
					    .detail("ShardRange", keys)
					    .detail("FileRange", firstUncontainedFileRange)
					    .detail("OwnedFileCount", ownedBulkLoadFileSets->size())
					    .detail("TaskFileCount", localBulkLoadFileSets->size())
					    .detail("DataMoveId", dataMoveId.toString())
					    .detail("FKID", fetchKeysID);
				}
				if (SERVER_KNOBS->BULK_LOAD_USE_SST_INGEST &&
				    data->storage.getKeyValueStore()->supportsSstIngestion() && bulkloadCanIngestSSTFile &&
				    allFilesContained) {
					TraceEvent(bulkLoadVerboseEventSev(), "SSBulkLoadTaskFetchKey", data->thisServerID)
					    .detail("DataMoveId", dataMoveId.toString())
					    .detail("Range", keys)
					    .detail("Phase", "SST ingestion")
					    .detail("FKID", fetchKeysID);
					// Clear the key range before ingestion. This mirrors the replaceRange done in the case were
					// we do not ingest SST files.
					const double phasesStartTime = g_network->timer();
					data->storage.getKeyValueStore()->clear(keys);

					// Now wait on the durableVersion to be updated so clear has been committed.
					co_await data->durableVersion.whenAtLeast(data->storageVersion() + 1);
					const double clearDurableTime = g_network->timer();

					// Compact the range before ingestion to optimize storage
					co_await data->storage.getKeyValueStore()->compactRange(keys);
					const double preCompactTime = g_network->timer();

					// Ingest the SST files.
					// Measure duration at this level so we capture the inter-thread handoff time.
					double ingestStartTime = g_network->timer(); // Record start time
					co_await data->storage.getKeyValueStore()->ingestSSTFiles(ownedBulkLoadFileSets);
					const double ingestDuration = g_network->timer() - ingestStartTime;
					data->counters.ingestDurationLatencySample->addMeasurement(ingestDuration);

					const double ingestEndTime = ingestStartTime + ingestDuration;
					// Compact the range after ingestion to avoid accumulating compaction overtime
					co_await data->storage.getKeyValueStore()->compactRange(keys);
					const double postCompactTime = g_network->timer();

					// Process sample files after SST ingestion
					co_await processSampleFiles(data, keys, ownedBulkLoadFileSets, readOptions);

					TraceEvent(bulkLoadPerfEventSev(), "SSBulkLoadTaskIngestPhases", data->thisServerID)
					    .detail("DataMoveId", dataMoveId.toString())
					    .detail("Range", keys)
					    .detail("FKID", fetchKeysID)
					    .detail("FileSets", ownedBulkLoadFileSets->size())
					    .detail("ClearDurable", clearDurableTime - phasesStartTime)
					    .detail("PreCompact", preCompactTime - clearDurableTime)
					    .detail("Ingest", ingestDuration)
					    .detail("PostCompact", postCompactTime - ingestEndTime)
					    .detail("SampleFiles", g_network->timer() - postCompactTime);

					// NOTICE: We break the 'fetchKeys' loop here if we successfully ingest the SST files.
					// EARLY EXIT FROM 'fetchKeys' LOOP!!!
					break;
				} else {
					if (SERVER_KNOBS->BULK_LOAD_USE_SST_INGEST &&
					    data->storage.getKeyValueStore()->supportsSstIngestion()) {
						// Falling back to KV-based writes because either:
						// - Task range is not aligned with manifests (bulkloadCanIngestSSTFile=false)
						// - File ranges don't fit within shard (allFilesContained=false)
						TraceEvent(bulkLoadVerboseEventSev(), "SSBulkLoadTaskFetchKey", data->thisServerID)
						    .detail("DataMoveId", dataMoveId.toString())
						    .detail("Range", keys)
						    .detail("Phase", "SST ingestion fallback to KV writes")
						    .detail("TaskRangeAligned", bulkloadCanIngestSSTFile)
						    .detail("AllFilesContained", allFilesContained)
						    .detail("FKID", fetchKeysID);
					}
					hold = tryGetRangeForBulkLoad(results, keys, ownedBulkLoadFileSets);
					rangeEnd = keys.end;
				}
			} else {
				// Akanksha: Actually Read the range for the transferred shard using tryGetRange.
				// one request contains 2MB of requested data.
				// While loop is inside tryGetRange to fetch for all the data in loop.
				hold = tryGetRange(results, &tr, keys);
				rangeEnd = keys.end;
			}

			Key blockBegin = keys.begin;

			// Akanksha: Writing/Commiting the fetched keys stored in results into the storage engine.
			{
				Error err;
				try {
					while (true) {
						CODE_PROBE(true, "Fetching keys for transferred shard");
						// Akanksha: Wait for the fetch keys budget to be available before processing the next block.
						// Which is 2.5MB for one storage server shared by all shard copies.
						while (data->fetchKeysBudgetUsed.get()) {
							std::vector<Future<Void>> delays;
							if (SERVER_KNOBS->STORAGE_FETCH_KEYS_DELAY > 0) {
								delays.push_back(delayJittered(SERVER_KNOBS->STORAGE_FETCH_KEYS_DELAY));
							}
							delays.push_back(data->fetchKeysBudgetUsed.onChange());
							co_await waitForAll(delays);
						}
						// Akanksha: Get the block of key values from the results.
						RangeResult this_block = co_await results.getFuture();

						int expectedBlockSize =
						    (int)this_block.expectedSize() + (8 - (int)sizeof(KeyValueRef)) * this_block.size();

						TraceEvent(SevDebug, "FetchKeysBlock", data->thisServerID)
						    .detail("FKID", interval.pairID)
						    .detail("BlockRows", this_block.size())
						    .detail("BlockBytes", expectedBlockSize)
						    .detail("KeyBegin", keys.begin)
						    .detail("KeyEnd", keys.end)
						    .detail("Last", !this_block.empty() ? this_block.end()[-1].key : std::string())
						    .detail("Version", fetchVersion)
						    .detail("More", this_block.more)
						    .detail("DataMoveId", dataMoveId.toString())
						    .detail("ConductBulkLoad", conductBulkLoad);

						DEBUG_KEY_RANGE("fetchRange", fetchVersion, keys, data->thisServerID);
						if (MUTATION_TRACKING_ENABLED) {
							for (auto k = this_block.begin(); k != this_block.end(); ++k) {
								DEBUG_MUTATION("fetch",
								               fetchVersion,
								               MutationRef(MutationRef::SetValue, k->key, k->value),
								               data->thisServerID);
							}
						}
						if (!conductBulkLoad) {
							metricReporter.addFetchedBytes(expectedBlockSize, this_block.size());
						}
						totalBytes += expectedBlockSize;

						if (shard->reason != DataMovementReason::INVALID &&
						    priority < SERVER_KNOBS->FETCH_KEYS_THROTTLE_PRIORITY_THRESHOLD &&
						    !data->fetchKeysLimiter.ready().isReady()) {
							TraceEvent(SevDebug, "FetchKeysThrottling", data->thisServerID).detail("FKID", fetchKeysID);
							double ts = now();
							co_await data->fetchKeysLimiter.ready();
							TraceEvent(SevDebug, "FetchKeysThrottled", data->thisServerID)
							    .detail("Priority", priority)
							    .detail("KeyRange", shard->keys)
							    .detail("Delay", now() - ts)
							    .detail("FKID", fetchKeysID);
						}

						// Write this_block to storage
						Standalone<VectorRef<KeyValueRef>> blockData(this_block, this_block.arena());
						Key blockEnd =
						    !this_block.empty() && this_block.more ? keyAfter(this_block.back().key) : keys.end;
						KeyRange blockRange(KeyRangeRef(blockBegin, blockEnd));
						// Akanksha: calls clear(rangeRef) to clear the keys so that deleted keys don't appear and then
						// add them.
						if (useSstIngestion) {
							// First clear the block's range in the store, as replaceRange() does, so no old keys are
							// left there. Skip the clear when the range has no keys: a clear writes a delete into
							// RocksDB's memtable, RocksDB flushes it to level 0 before ingesting, and the ingested
							// files would then go into level 0 above it, instead of the last level.
							// Then write the block's new keys into pending SST files, instead of the write batch.
							if (!data->storage.clearRangeIfNotEmpty(blockRange)) {
								++skippedEmptyClears;
							}
							if (!blockData.empty()) {
								if (pendingSSTPathPrefix.empty()) {
									platform::createDirectory(data->fetchKeysSstFolder);
									pendingSSTPathPrefix = joinPath(
									    data->fetchKeysSstFolder,
									    format("%s-%d.sst", fetchKeysID.toString().c_str(), pendingSSTGroups++));
								}
								co_await data->storage.getKeyValueStore()->addToPendingSSTFiles(pendingSSTPathPrefix,
								                                                                blockData);
								pendingSSTBytes += expectedBlockSize;
								if (pendingSSTBytes >= SERVER_KNOBS->FETCH_KEYS_SST_INGESTION_FILE_BYTES) {
									co_await ingestFetchedSstFiles(data, pendingSSTPathPrefix);
									pendingSSTPathPrefix.clear();
									pendingSSTBytes = 0;
								}
							}
						} else {
							co_await data->storage.replaceRange(blockRange, blockData);
						}

						if (conductBulkLoad) {
							TraceEvent(bulkLoadVerboseEventSev(), "SSBulkLoadTaskFetchKey", data->thisServerID)
							    .detail("FKID", interval.pairID)
							    .detail("DataMoveId", dataMoveId.toString())
							    .detail("Range", keys)
							    .detail("BlockRange", blockRange)
							    .detail("Phase", "Replaced range");
						}

						data->fetchKeysLimiter.addBytes(expectedBlockSize);

						// Akanksha: Update the byte sample for each key-value pair in this block.
						KeyValueRef* kvItr = this_block.begin();
						for (; kvItr != this_block.end(); ++kvItr) {
							data->byteSampleApplySet(*kvItr, invalidVersion);
						}

						if (this_block.more) {
							blockBegin = this_block.getReadThrough();
						} else {
							ASSERT(!this_block.readThrough.present());
							blockBegin = rangeEnd;
						}
						this_block = RangeResult();

						++data->counters.kvClearRangesInFetchKeys;
						data->fetchKeysTotalCommitBytes += expectedBlockSize;
						data->fetchKeysBytesBudget -= expectedBlockSize;
						data->fetchKeysBudgetUsed.set(data->fetchKeysBytesBudget <= 0);
					}
				} catch (Error& e) {
					err = e;
				}

				// Akanksha: Write has completed or the attempt has failed.

				if (!fetchKeyCanRetry(err)) {
					throw err;
				}
				if (!conductBulkLoad) {
					data->counters.fetchKeyErrors += 1;
				}
				lastError = err;
				if (lastError.code() == error_code_storage_replica_comparison_error) {
					// The inconsistency could be because of the inclusion of a rolled back
					// transaction(s)/version(s) in the returned results. Retry.

					co_await data->knownCommittedVersion.whenAtLeast(fetchVersion);
				}
				// Akanksha: If nothing is written, apply jitter and continue and try again.
				if (blockBegin == keys.begin) {
					// Nothing was fetched, so nothing is pending either.
					ASSERT(pendingSSTPathPrefix.empty());
					TraceEvent("FKBlockFail", data->thisServerID)
					    .errorUnsuppressed(lastError)
					    .suppressFor(1.0)
					    .detail("FKID", interval.pairID);

					debug_getRangeRetries++;
					if (debug_nextRetryToLog == debug_getRangeRetries) {
						debug_nextRetryToLog += std::min(debug_nextRetryToLog, 1024);
						TraceEvent(SevWarn, "FetchPast", data->thisServerID)
						    .detail("TotalAttempts", debug_getRangeRetries)
						    .detail("FKID", interval.pairID)
						    .detail("N", fetchVersion)
						    .detail("E", data->version.get());
					}
					co_await delayJittered(FLOW_KNOBS->PREVENT_FAST_SPIN_DELAY);
					continue;
				}

				// Akanksha: If some keys were written, then apply the split.
				if (blockBegin < keys.end) {
					// Akanksha: This one holds the mutations from the tlogs to apply.
					std::deque<Standalone<VerUpdateRef>> updatesToSplit = std::move(shard->updates);

					// This actor finishes committing the keys [keys.begin,nfk) that we already fetched.
					// The remaining unfetched keys [nfk,keys.end) will become a separate AddingShard with its own
					// fetchKeys.
					// Akanksha: It's for sharded rocksdb.
					if (data->shardAware) {
						StorageServerShard rightShard = data->shards[keys.begin]->toStorageServerShard();
						rightShard.range = KeyRangeRef(blockBegin, keys.end);
						auto* leftShard = ShardInfo::addingSplitLeft(KeyRangeRef(keys.begin, blockBegin), shard);
						leftShard->populateShard(rightShard);
						shard->server->addShard(leftShard);
						shard->server->addShard(ShardInfo::newShard(data, rightShard));
					} else {
						// Akanksha: Split into two shards.
						shard->server->addShard(ShardInfo::addingSplitLeft(KeyRangeRef(keys.begin, blockBegin), shard));
						shard->server->addShard(ShardInfo::newAdding(
						    data, KeyRangeRef(blockBegin, keys.end), shard->reason, shard->getSSBulkLoadMetadata()));
						if (conductBulkLoad) {
							TraceEvent(bulkLoadVerboseEventSev(), "SSBulkLoadTaskFetchKey", data->thisServerID)
							    .detail("FKID", interval.pairID)
							    .detail("DataMoveId", dataMoveId.toString())
							    .detail("Range", keys)
							    .detail("NewSplitBeginKey", blockBegin)
							    .detail("Phase", "Split range");
						}
					}
					shard = data->shards.rangeContaining(keys.begin).value()->getAddingShard();
					warningLogger = logFetchKeysWarning(shard);
					AddingShard* otherShard = data->shards.rangeContaining(blockBegin).value()->getAddingShard();
					// Akanksha: Now every update or changes will be on left side. Already written.
					// Remaining one will fetch again in while loop.
					keys = shard->keys;

					// Split our prior updates.  The ones that apply to our new, restricted key range will go back
					// into shard->updates, and the ones delivered to the new shard will be discarded because it is
					// in WaitPrevious phase (hasn't chosen a fetchVersion yet). What we are doing here is expensive
					// and could get more expensive if we started having many more blocks per shard. May need
					// optimization in the future.
					// Akanksha: It itertes over the mutations in updatesToSplit and add that mutation in addMutations
					// of the appropriate shard.
					for (auto u = updatesToSplit.begin(); u != updatesToSplit.end(); ++u) {
						splitMutations(data, data->shards, *u);
					}

					TraceEvent(SevDebug, "FetchKeysSplit")
					    .detail("ExpectedRange", keys)
					    .detail("NewBlockBegin", blockBegin)
					    .detail("DataMoveId", dataMoveId)
					    .detail("FKID", fetchKeysID);

					CODE_PROBE(true, "fetchkeys has more");
					CODE_PROBE(!shard->updates.empty(), "Shard has updates");
					ASSERT(otherShard->updates.empty());
				}
				break;
			}
		} // fetchKeys loop.

		// Ingest what is still pending. After a split, this is the part of the range this fetch keeps.
		if (!pendingSSTPathPrefix.empty()) {
			co_await ingestFetchedSstFiles(data, pendingSSTPathPrefix);
			pendingSSTPathPrefix.clear();
		}

		if (conductBulkLoad && !SERVER_KNOBS->BULK_LOAD_USE_SST_INGEST &&
		    data->storage.getKeyValueStore()->supportsSstIngestion()) {
			// This block is for the fetchKey without SST ingestion case.
			// For the SST ingestion case, we have already compacted the range right after ingestion.
			// Wait until the load data has been committed.
			co_await data->durableVersion.whenAtLeast(data->storageVersion() + 1);
			// Compact the range after ingestion to avoid accumulating compaction overtime.
			co_await data->storage.getKeyValueStore()->compactRange(keys);
		}

		// We have completed the fetch and write of the data, now we wait for MVCC window to pass.
		// As we have finished this work, we will allow more work to start...
		shard->fetchComplete.send(Void());
		if (SERVER_KNOBS->SHARDED_ROCKSDB_DELAY_COMPACTION_FOR_DATA_MOVE) {
			data->storage.markRangeAsActive(keys);
		}
		const double duration = now() - startTime;
		TraceEvent(SevInfo, "FetchKeysStats", data->thisServerID)
		    .detail("TotalBytes", totalBytes)
		    .detail("Duration", duration)
		    .detail("Rate", static_cast<double>(totalBytes) / duration)
		    .detail("FKID", fetchKeysID)
		    .detail("SstIngestion", useSstIngestion)
		    .detail("SstGroups", pendingSSTGroups)
		    .detail("SkippedEmptyClears", skippedEmptyClears);

		TraceEvent(SevDebug, "FKBeforeFinalCommit", data->thisServerID)
		    .detail("FKID", interval.pairID)
		    .detail("SV", data->storageVersion())
		    .detail("DV", data->durableVersion.get());
		// Directly commit()ing the IKVS would interfere with updateStorage, possibly resulting in an incomplete
		// version being recovered. Instead we wait for the updateStorage loop to commit something (and consequently
		// also what we have written)

		Future<Void> fetchDurable = data->durableVersion.whenAtLeast(data->storageVersion() + 1);
		Future<Void> dataArrive = data->version.whenAtLeast(fetchVersion);

		holdingFKPL.release();
		co_await (dataArrive && fetchDurable);

		TraceEvent(SevDebug, "FKAfterFinalCommit", data->thisServerID)
		    .detail("FKID", interval.pairID)
		    .detail("SV", data->storageVersion())
		    .detail("DV", data->durableVersion.get());

		// Wait to run during update(), after a new batch of versions is received from the tlog but before eager
		// reads take place.
		Promise<FetchInjectionInfo*> p;
		data->readyFetchKeys.push_back(p);

		// After we add to the promise readyFetchKeys, update() would provide a pointer to FetchInjectionInfo that
		// we can put mutation in.
		FetchInjectionInfo* batch = co_await p.getFuture();
		TraceEvent(SevDebug, "FKUpdateBatch", data->thisServerID).detail("FKID", interval.pairID);

		// TOOD(gglass): eliminate the need for the FetchingCF phase here.
		shard->phase = AddingShard::FetchingCF;
		ASSERT(data->version.get() >= fetchVersion);
		// Choose a transferredVersion.  This choice and timing ensure that
		//   * The transferredVersion can be mutated in versionedData
		//   * The transferredVersion isn't yet committed to storage (so we can write the availability status
		//   change)
		//   * The transferredVersion is <= the version of any of the updates in batch, and if there is an equal
		//   version
		//     its mutations haven't been processed yet
		shard->transferredVersion = data->version.get() + 1;
		// shard->transferredVersion = batch->changes[0].version;  //< FIXME: This obeys the documented properties,
		// and seems "safer" because it never introduces extra versions into the data structure, but violates some
		// ASSERTs currently
		data->mutableData().createNewVersion(shard->transferredVersion);
		ASSERT(shard->transferredVersion > data->storageVersion());
		ASSERT(shard->transferredVersion == data->data().getLatestVersion());

		validate(data);

		// the minimal version in updates must be larger than fetchVersion
		ASSERT(shard->updates.empty() || shard->updates[0].version > fetchVersion);

		// Put the updates that were collected during the FinalCommit phase into the batch at the
		// transferredVersion. Eager reads will be done for them by update(), and the mutations will come back
		// through AddingShard::addMutations and be applied to versionedMap and mutationLog as normal. The lie about
		// their version is acceptable because this shard will never be read at versions < transferredVersion

		for (auto i = shard->updates.begin(); i != shard->updates.end(); ++i) {
			i->version = shard->transferredVersion;
			batch->arena.dependsOn(i->arena());
		}

		int startSize = batch->changes.size();
		CODE_PROBE(startSize, "Adding fetch data to a batch which already has changes");
		batch->changes.resize(batch->changes.size() + shard->updates.size());

		// FIXME: pass the deque back rather than copy the data
		std::copy(shard->updates.begin(), shard->updates.end(), batch->changes.begin() + startSize);
		Version checkv = shard->transferredVersion;

		for (auto b = batch->changes.begin() + startSize; b != batch->changes.end(); ++b) {
			ASSERT(b->version >= checkv);
			checkv = b->version;
			if (MUTATION_TRACKING_ENABLED) {
				for (auto& m : b->mutations) {
					DEBUG_MUTATION("fetchKeysFinalCommitInject", batch->changes[0].version, m, data->thisServerID);
				}
			}
		}

		shard->updates.clear();

		shard->phase = AddingShard::Waiting;

		// Similar to transferred version, but wait for all feed data and
		Version feedTransferredVersion = data->version.get() + 1;

		TraceEvent(SevDebug, "FetchKeysHaveFeedData", data->thisServerID)
		    .detail("FKID", interval.pairID)
		    .detail("Version", feedTransferredVersion)
		    .detail("StorageVersion", data->storageVersion());

		StorageServerShard newShard;
		if (data->shardAware) {
			newShard = data->shards[keys.begin]->toStorageServerShard();
			ASSERT(newShard.range == keys);
			ASSERT(newShard.getShardState() == StorageServerShard::ReadWritePending);
			newShard.setShardState(StorageServerShard::ReadWrite);
			updateStorageShard(data, newShard);
		}
		setAvailableStatus(data,
		                   keys,
		                   true); // keys will be available when getLatestVersion()==transferredVersion is durable

		// Note that since it receives a pointer to FetchInjectionInfo, the thread does not leave this actor until
		// this point.

		// Wait for the transferred version (and therefore the shard data) to be committed and durable.
		co_await data->durableVersion.whenAtLeast(feedTransferredVersion);

		ASSERT(data->shards[shard->keys.begin]->assigned() &&
		       data->shards[shard->keys.begin]->range() ==
		           shard->keys); // We aren't changing whether the shard is assigned
		data->newestAvailableVersion.insert(shard->keys, latestVersion);
		shard->readWrite.send(Void());
		if (data->shardAware) {
			data->addShard(ShardInfo::newShard(data, newShard)); // invalidates shard!
		} else {
			data->addShard(ShardInfo::newReadWrite(shard->keys, data)); // invalidates shard!
			coalesceShards(data, keys);
		}

		validate(data);

		++data->counters.fetchExecutingCount;
		data->counters.fetchExecutingMS += 1000 * (now() - executeStart);

		TraceEvent(SevDebug, interval.end(), data->thisServerID).detail("FKID", fetchKeysID);
		if (conductBulkLoad) {
			data->bulkLoadMetrics->removeTask();
			// Do best effort cleanup
			clearFileFolder(bulkLoadLocalDir, data->thisServerID, /*ignoreError=*/true);
		}

	} catch (Error& e) {
		TraceEvent(SevDebug, interval.end(), data->thisServerID)
		    .detail("FKID", fetchKeysID)
		    .errorUnsuppressed(e)
		    .detail("Version", data->version.get());
		if (!pendingSSTPathPrefix.empty() && !data->shuttingDown) {
			// Send a request to delete the pending files; there's no need to wait for it. Any files it misses are
			// deleted the next time the storage server starts.
			data->storage.getKeyValueStore()->abortPendingSSTFiles(pendingSSTPathPrefix);
		}
		if (e.code() == error_code_actor_cancelled && !data->shuttingDown && shard->phase >= AddingShard::Fetching) {
			if (shard->phase < AddingShard::FetchingCF) {
				data->storage.clearRange(keys);
				++data->counters.kvSystemClearRanges;
				data->byteSampleApplyClear(keys, invalidVersion);
			} else {
				ASSERT(data->data().getLatestVersion() > data->version.get());
				removeDataRange(
				    data, data->addVersionToMutationLog(data->data().getLatestVersion()), data->shards, keys);
				setAvailableStatus(data, keys, false);
				// Prevent another, overlapping fetchKeys from entering the Fetching phase until
				// data->data().getLatestVersion() is durable
				data->newestDirtyVersion.insert(keys, data->data().getLatestVersion());
			}
		}

		TraceEvent(SevError, "FetchKeysError", data->thisServerID)
		    .error(e)
		    .detail("Elapsed", now() - startTime)
		    .detail("KeyBegin", keys.begin)
		    .detail("KeyEnd", keys.end)
		    .detail("FetchVersion", fetchVersion)
		    .detail("KnownCommittedVersion", data->knownCommittedVersion.get())
		    .detail("FKID", fetchKeysID);
		if (e.code() != error_code_actor_cancelled)
			data->otherError.sendError(e); // Kill the storage server.  Are there any recoverable errors?
		if (conductBulkLoad) {
			data->bulkLoadMetrics->removeTask();
			// Do best effort cleanup
			clearFileFolder(bulkLoadLocalDir, data->thisServerID, /*ignoreError=*/true);
		}
		throw; // goes nowhere
	}
}

AddingShard::AddingShard(StorageServer* server,
                         KeyRangeRef const& keys,
                         DataMovementReason reason,
                         const SSBulkLoadMetadata& ssBulkLoadMetadata)
  : keys(keys), server(server), transferredVersion(invalidVersion), fetchVersion(invalidVersion), phase(WaitPrevious),
    reason(reason), ssBulkLoadMetadata(ssBulkLoadMetadata) {
	// Akanksha: By creating addingshard object when it sees a server jey mutation, we are calling fetchKeys.
	fetchClient = fetchKeys(server, this);
}

void AddingShard::addMutation(Version version, bool fromFetch, MutationRef const& mutation) {
	if (version <= fetchVersion) {
		return;
	}

	server->counters.logicalBytesMoveInOverhead += mutation.expectedSize();
	if (mutation.type == mutation.ClearRange) {
		ASSERT(keys.begin <= mutation.param1 && mutation.param2 <= keys.end);
	} else if (isSingleKeyMutation((MutationRef::Type)mutation.type)) {
		ASSERT(keys.contains(mutation.param1));
	}

	if (phase == WaitPrevious) {
		// Updates can be discarded
	} else if (phase == Fetching) {
		// Save incoming mutations (See the comments of member variable `updates`).

		// Create a new VerUpdateRef in updates queue if it is a new version.
		if (updates.empty() || version > updates.end()[-1].version) {
			VerUpdateRef v;
			v.version = version;
			v.isPrivateData = false;
			updates.push_back(v);
		} else {
			ASSERT(version == updates.end()[-1].version);
		}
		// Add the mutation to the version.
		updates.back().mutations.push_back_deep(updates.back().arena(), mutation);
	} else if (phase == FetchingCF || phase == Waiting) {
		server->addMutation(version, fromFetch, mutation, keys, server->updateEagerReads);
	} else {
		ASSERT(false);
	}
}

void updateMoveInShardMetaData(StorageServer* data, MoveInShard* shard) {
	data->storage.writeKeyValue(KeyValueRef(persistMoveInShardKey(shard->id()), moveInShardValue(*shard->meta)));
	TraceEvent(shard->logSev, "UpdatedMoveInShardMetaData", data->thisServerID)
	    .detail("Shard", shard->toString())
	    .detail("ShardKey", persistMoveInShardKey(shard->id()))
	    .detail("DurableVersion", data->durableVersion.get());
}

void changeServerKeysWithPhysicalShards(StorageServer* data,
                                        const KeyRangeRef& keys,
                                        const UID& dataMoveId,
                                        bool nowAssigned,
                                        Version version,
                                        ChangeServerKeysContext context,
                                        EnablePhysicalShardMove enablePSM,
                                        ConductBulkLoad conductBulkLoad);

Future<Void> fallBackToAddingShard(StorageServer* data, MoveInShard* moveInShard) {
	if (moveInShard->getPhase() != MoveInPhase::Fetching && moveInShard->getPhase() != MoveInPhase::Ingesting) {
		TraceEvent(SevError, "FallBackToAddingShardError", data->thisServerID)
		    .detail("MoveInShard", moveInShard->meta->toString());
		throw internal_error();
	}
	if (moveInShard->failed()) {
		co_return;
	}
	auto& mLV = data->addVersionToMutationLog(data->data().getLatestVersion());
	TraceEvent(SevInfo, "FallBackToAddingShardBegin", data->thisServerID)
	    .detail("Version", mLV.version)
	    .detail("MoveInShard", moveInShard->meta->toString());
	moveInShard->cancel();
	for (const auto& range : moveInShard->meta->ranges) {
		const Reference<ShardInfo>& currentShard = data->shards[range.begin];
		if (currentShard->getMoveInShard() && currentShard->getMoveInShard()->id() == moveInShard->id()) {
			ASSERT(range == currentShard->range());
			changeServerKeysWithPhysicalShards(data,
			                                   range,
			                                   moveInShard->dataMoveId(),
			                                   true,
			                                   mLV.version - 1,
			                                   CSK_FALL_BACK,
			                                   EnablePhysicalShardMove::False,
			                                   ConductBulkLoad::False);
		} else {
			TraceEvent(SevWarn, "ShardAlreadyChanged", data->thisServerID)
			    .detail("ShardRange", currentShard->range())
			    .detail("ShardState", currentShard->debugDescribeState());
		}
	}

	co_await data->durableVersion.whenAtLeast(mLV.version + 1);
}

Future<Void> bulkLoadFetchShardFileToLoad(StorageServer* data,
                                          MoveInShard* moveInShard,
                                          std::string localRoot,
                                          BulkLoadTaskState bulkLoadTaskState) {
	ASSERT(bulkLoadTaskState.getLoadType() == BulkLoadType::SST);
	TraceEvent(bulkLoadVerboseEventSev(), "SSBulkLoadTaskFetchShardFile", data->thisServerID)
	    .detail("JobID", bulkLoadTaskState.getJobId().toString())
	    .detail("TaskID", bulkLoadTaskState.getTaskId().toString())
	    .detail("MoveInShard", moveInShard->toString())
	    .detail("LocalRoot", abspath(localRoot));

	double fetchStartTime = now();

	// Step 1: Download files to localRoot
	// TODO(BulkLoad): support bulkload task mutiple sst for sharded rocksdb.
	ASSERT(SERVER_KNOBS->MANIFEST_COUNT_MAX_PER_BULKLOAD_TASK == 1);
	ASSERT(bulkLoadTaskState.getManifests().size() == 1);
	BulkLoadFileSet fromRemoteFileSet = bulkLoadTaskState.getManifests()[0].getFileSet();
	BulkLoadByteSampleSetting currentClusterByteSampleSetting(
	    0,
	    "hashlittle2", // use function name to represent the method
	    SERVER_KNOBS->BYTE_SAMPLING_FACTOR,
	    SERVER_KNOBS->BYTE_SAMPLING_OVERHEAD,
	    SERVER_KNOBS->MIN_BYTE_SAMPLING_PROBABILITY);
	if (currentClusterByteSampleSetting != bulkLoadTaskState.getByteSampleSetting()) {
		// If the byte sampling setting mismatches between the data to load and the current cluster setting,
		// we need to redo the byte sampling.
		// Setting byteSampleFileName to empty string triggers redo byte sampling in the step 2.
		fromRemoteFileSet.removeByteSampleFile();
	}
	// Download data file and byte sample file from fromRemoteFileSet to toLocalFileSet
	BulkLoadFileSet toLocalFileSet = co_await bulkLoadDownloadTaskFileSet(
	    bulkLoadTaskState.getTransportMethod(), fromRemoteFileSet, localRoot, data->thisServerID);
	TraceEvent(bulkLoadVerboseEventSev(), "SSBulkLoadTaskFetchShardSSTFileFetched", data->thisServerID)
	    .detail("JobID", bulkLoadTaskState.getJobId().toString())
	    .detail("TaskID", bulkLoadTaskState.getTaskId().toString())
	    .detail("MoveInShard", moveInShard->toString())
	    .detail("RemoteFileSet", fromRemoteFileSet.toString())
	    .detail("LocalFileSet", toLocalFileSet.toString())
	    .detail("HasDataFile", toLocalFileSet.hasDataFile());

	// If the range is empty (no data file), skip byte sampling and ingestion
	if (!toLocalFileSet.hasDataFile()) {
		TraceEvent(SevDebug, "SSBulkLoadTaskSkipEmptyRange", data->thisServerID)
		    .detail("JobID", bulkLoadTaskState.getJobId().toString())
		    .detail("TaskID", bulkLoadTaskState.getTaskId().toString())
		    .detail("MoveInShard", moveInShard->toString())
		    .detail("Reason", "No data to ingest for empty range");
		// For empty ranges, directly move to Ingesting phase without adding any checkpoint
		moveInShard->setPhase(MoveInPhase::Ingesting);
		co_return;
	}

	// Step 2: Do byte sampling locally if the remote byte sampling file is not valid nor existing
	if (!toLocalFileSet.hasByteSampleFile()) {
		TraceEvent(
		    bulkLoadVerboseEventSev(), "SSBulkLoadTaskFetchShardSSTFileValidByteSampleNotFound", data->thisServerID)
		    .detail("JobID", bulkLoadTaskState.getJobId().toString())
		    .detail("TaskID", bulkLoadTaskState.getTaskId().toString())
		    .detail("LocalFileSet", toLocalFileSet.toString());
		std::string byteSampleFileName =
		    generateBulkLoadBytesSampleFileNameFromDataFileName(toLocalFileSet.getDataFileName());
		std::string byteSampleFilePathLocal = abspath(joinPath(toLocalFileSet.getFolder(), byteSampleFileName));
		bool bytesSampleFileGenerated = co_await doBytesSamplingOnDataFile(
		    toLocalFileSet.getDataFileFullPath(), byteSampleFilePathLocal, data->thisServerID);
		if (bytesSampleFileGenerated) {
			toLocalFileSet.setByteSampleFileName(byteSampleFileName);
		}
	}
	TraceEvent(bulkLoadVerboseEventSev(), "SSBulkLoadTaskFetchShardByteSampled", data->thisServerID)
	    .detail("JobID", bulkLoadTaskState.getJobId().toString())
	    .detail("TaskID", bulkLoadTaskState.getTaskId().toString())
	    .detail("MoveInShard", moveInShard->toString())
	    .detail("RemoteFileSet", fromRemoteFileSet.toString())
	    .detail("LocalFileSet", toLocalFileSet.toString());

	// Step 3: Build LocalRecord used by ShardedRocksDB KVStore when injecting data
	CheckpointMetaData localRecord;
	localRecord.checkpointID = UID();
	localRecord.dir = abspath(toLocalFileSet.getFolder());
	for (const auto& range : moveInShard->ranges()) {
		ASSERT(bulkLoadTaskState.getRange().contains(range));
	}
	RocksDBCheckpointKeyValues rcp({ bulkLoadTaskState.getRange() });
	std::vector<KeyRange> coalesceRanges = coalesceRangeList(moveInShard->ranges());
	if (coalesceRanges.size() != 1) {
		TraceEvent(SevError, "SSBulkLoadTaskFetchShardSSTFileError", data->thisServerID)
		    .detail("Reason", "MoveInShard ranges unexpected, resulting in partially injecting data")
		    .detail("JobID", bulkLoadTaskState.getJobId().toString())
		    .detail("TaskID", bulkLoadTaskState.getTaskId().toString())
		    .detail("MoveInShard", moveInShard->toString())
		    .detail("LocalFileSet", toLocalFileSet.toString());
	}
	localRecord.ranges = coalesceRanges;
	rcp.fetchedFiles.emplace_back(
	    abspath(toLocalFileSet.getDataFileFullPath()), coalesceRanges[0], bulkLoadTaskState.getTotalBytes());
	localRecord.setSerializedCheckpoint(ObjectWriter::toValue(rcp, IncludeVersion()));
	localRecord.version = moveInShard->meta->createVersion;
	if (toLocalFileSet.hasByteSampleFile()) {
		ASSERT(fileExists(abspath(toLocalFileSet.getBytesSampleFileFullPath())));
		localRecord.bytesSampleFile = abspath(toLocalFileSet.getBytesSampleFileFullPath());
	}
	localRecord.setFormat(CheckpointFormat::RocksDBKeyValues);
	localRecord.setState(CheckpointMetaData::Complete);
	moveInShard->meta->checkpoints.push_back(localRecord);

	const double duration = now() - fetchStartTime;
	const int64_t totalBytes = getTotalFetchedBytes(moveInShard->meta->checkpoints);
	TraceEvent(bulkLoadVerboseEventSev(), "SSBulkLoadTaskFetchShardSSTFileBuildMetadata", data->thisServerID)
	    .detail("JobID", bulkLoadTaskState.getJobId().toString())
	    .detail("TaskID", bulkLoadTaskState.getTaskId().toString())
	    .detail("MoveInShard", moveInShard->toString())
	    .detail("LocalRoot", abspath(localRoot))
	    .detail("LocalFileSet", toLocalFileSet.toString())
	    .detail("Duration", duration)
	    .detail("TotalBytes", totalBytes)
	    .detail("Rate", duration == 0 ? -1.0 : (double)totalBytes / duration);

	// Step 4: Update the moveInShard phase
	moveInShard->setPhase(MoveInPhase::Ingesting);
}

Future<Void> fetchShardCheckpoint(StorageServer* data, MoveInShard* moveInShard, std::string dir) {
	TraceEvent(SevInfo, "FetchShardCheckpointMetaDataBegin", data->thisServerID)
	    .detail("MoveInShard", moveInShard->toString());
	ASSERT(moveInShard->getPhase() == MoveInPhase::Fetching);

	std::vector<std::pair<KeyRange, CheckpointMetaData>> records;
	std::vector<CheckpointMetaData> localRecords;
	int attempt = 0; // TODO(heliu): use shard->meta->checkpoints to continue the fetch.
	double fetchStartTime = now();

	while (true) {
		co_await delay(0, TaskPriority::FetchKeys);
		if (moveInShard->failed()) {
			co_return;
		}
		++attempt;
		records.clear();
		for (const auto& range : moveInShard->ranges()) {
			data->cx->invalidateCache(range);
		}
		{
			Error err;
			try {
				records = co_await getCheckpointMetaData(data->cx,
				                                         moveInShard->ranges(),
				                                         moveInShard->meta->createVersion,
				                                         DataMoveRocksCF,
				                                         moveInShard->dataMoveId());
				if (moveInShard->failed()) {
					co_return;
				}

				if (g_network->isSimulated()) {
					for (const auto& [range, record] : records) {
						TraceEvent(moveInShard->logSev, "FetchShardCheckpointMetaData", data->thisServerID)
						    .detail("MoveInShardID", moveInShard->id())
						    .detail("Range", range)
						    .detail("CheckpointMetaData", record.toString());
					}
				}

				platform::eraseDirectoryRecursive(dir);
				ASSERT(platform::createDirectory(dir));

				TraceEvent(SevInfo, "FetchShardFetchCheckpointsBegin", data->thisServerID)
				    .detail("MoveInShardID", moveInShard->id());
				std::vector<Future<CheckpointMetaData>> fFetchCheckpoint;
				for (const auto& [range, record] : records) {
					const std::string checkpointDir = joinPath(dir, deterministicRandom()->randomAlphaNumeric(8));
					if (!platform::createDirectory(checkpointDir)) {
						throw retry();
					}
					fFetchCheckpoint.push_back(fetchCheckpointRanges(data->cx, record, checkpointDir, { range }));
				}
				localRecords = co_await getAll(fFetchCheckpoint);
				if (moveInShard->failed()) {
					co_return;
				}
				break;
			} catch (Error& e) {
				err = e;
			}
			TraceEvent(SevWarn, "FetchShardCheckpointsError", data->thisServerID)
			    .errorUnsuppressed(err)
			    .detail("Attempt", attempt)
			    .detail("MoveInShard", moveInShard->toString());
			if (err.code() == error_code_actor_cancelled || moveInShard->getPhase() != MoveInPhase::Fetching) {
				throw err;
			} else if (attempt > 10 || err.code() == error_code_checkpoint_not_found) {
				co_await fallBackToAddingShard(data, moveInShard);
				co_return;
			} else {
				co_await delay(CLIENT_KNOBS->WRONG_SHARD_SERVER_DELAY, TaskPriority::FetchKeys);
			}
		}
	}

	const double duration = now() - fetchStartTime;
	const int64_t totalBytes = getTotalFetchedBytes(localRecords);
	TraceEvent(SevInfo, "FetchCheckpointsStats", data->thisServerID)
	    .detail("MoveInShard", moveInShard->toString())
	    .detail("Checkpoint", describe(localRecords))
	    .detail("Duration", duration)
	    .detail("TotalBytes", totalBytes)
	    .detail("Rate", (double)totalBytes / duration);

	moveInShard->meta->checkpoints = std::move(localRecords);
	moveInShard->setPhase(MoveInPhase::Ingesting);

	updateMoveInShardMetaData(data, moveInShard);

	TraceEvent(SevInfo, "FetchShardCheckpointsEnd", data->thisServerID).detail("MoveInShard", moveInShard->toString());
}

Future<Void> fetchShardIngestCheckpoint(StorageServer* data, MoveInShard* moveInShard) {
	TraceEvent(SevInfo, "FetchShardIngestCheckpointBegin", data->thisServerID)
	    .detail("Checkpoints", describe(moveInShard->checkpoints()));
	ASSERT(moveInShard->getPhase() == MoveInPhase::Ingesting);
	double startTime = now();

	try {
		co_await data->storage.restore(
		    moveInShard->destShardIdString(), moveInShard->ranges(), moveInShard->checkpoints());
	} catch (Error& e) {
		Error err = e;
		TraceEvent(SevWarn, "FetchShardIngestedCheckpointError", data->thisServerID)
		    .errorUnsuppressed(e)
		    .detail("MoveInShard", moveInShard->toString())
		    .detail("Checkpoints", describe(moveInShard->checkpoints()));
		if (e.code() == error_code_failed_to_restore_checkpoint && !moveInShard->failed()) {
			moveInShard->setPhase(MoveInPhase::Fetching);
			updateMoveInShardMetaData(data, moveInShard);
			co_return;
		}
		throw err;
	}

	TraceEvent(SevInfo, "FetchShardIngestedCheckpoint", data->thisServerID)
	    .detail("MoveInShard", moveInShard->toString())
	    .detail("Checkpoints", describe(moveInShard->checkpoints()));

	if (moveInShard->failed()) {
		co_return;
	}

	for (const auto& range : moveInShard->ranges()) {
		data->storage.persistRangeMapping(range, true);
	}

	for (const auto& checkpoint : moveInShard->checkpoints()) {
		if (!checkpoint.bytesSampleFile.present()) {
			continue;
		}
		std::unique_ptr<ICheckpointByteSampleReader> reader = newCheckpointByteSampleReader(checkpoint);
		while (reader->hasNext()) {
			KeyValue kv = reader->next();
			int64_t size = BinaryReader::fromStringRef<int64_t>(kv.value, Unversioned());
			Key key = kv.key;
			if (key.startsWith(persistByteSampleKeys.begin)) {
				key = key.removePrefix(persistByteSampleKeys.begin);
			}
			if (!checkpoint.containsKey(key)) {
				TraceEvent(moveInShard->logSev, "StorageRestoreCheckpointKeySampleNotInRange", data->thisServerID)
				    .detail("Checkpoint", checkpoint.toString())
				    .detail("SampleKey", key)
				    .detail("Size", size);
				continue;
			}
			TraceEvent(moveInShard->logSev, "StorageRestoreCheckpointKeySample", data->thisServerID)
			    .detail("Checkpoint", checkpoint.checkpointID.toString())
			    .detail("SampleKey", key)
			    .detail("Size", size);
			data->metrics.byteSample.sample.insert(key, size);
			data->metrics.notifyBytes(key, size);
			data->addMutationToMutationLogOrStorage(
			    invalidVersion,
			    MutationRef(MutationRef::SetValue, key.withPrefix(persistByteSampleKeys.begin), kv.value));
		}
	}

	moveInShard->setPhase(MoveInPhase::ApplyingUpdates);
	updateMoveInShardMetaData(data, moveInShard);

	moveInShard->fetchComplete.send(Void());

	const int64_t totalBytes = getTotalFetchedBytes(moveInShard->checkpoints());
	const double duration = now() - startTime;
	TraceEvent(SevInfo, "FetchShardIngestCheckpointEnd", data->thisServerID)
	    .detail("Checkpoints", describe(moveInShard->checkpoints()))
	    .detail("Bytes", totalBytes)
	    .detail("Duration", duration)
	    .detail("Rate", static_cast<double>(totalBytes) / duration);
}

Future<Void> fetchShardApplyUpdates(StorageServer* data,
                                    MoveInShard* moveInShard,
                                    std::shared_ptr<MoveInUpdates> moveInUpdates) {
	TraceEvent(SevInfo, "FetchShardApplyUpdatesBegin", data->thisServerID)
	    .detail("MoveInShard", moveInShard->toString());
	ASSERT(moveInShard->getPhase() == MoveInPhase::ApplyingUpdates);
	double startTime = now();

	try {
		if (moveInShard->failed()) {
			co_return;
		}

		while (true) {
			Promise<FetchInjectionInfo*> p;
			data->readyFetchKeys.push_back(p);
			FetchInjectionInfo* batch = co_await p.getFuture();
			if (moveInShard->failed()) {
				co_return;
			}

			Version version = data->version.get() + 1;
			data->mutableData().createNewVersion(version);
			ASSERT(version == data->data().getLatestVersion());

			Version highWatermark = moveInShard->getHighWatermark();
			std::vector<Standalone<VerUpdateRef>> updates =
			    moveInUpdates->next(SERVER_KNOBS->FETCH_SHARD_UPDATES_BYTE_LIMIT);
			if (!updates.empty()) {
				TraceEvent(moveInShard->logSev, "FetchShardApplyingUpdates", data->thisServerID)
				    .detail("MoveInShard", moveInShard->toString())
				    .detail("MinVerion", updates.front().version)
				    .detail("MaxVerion", updates.back().version)
				    .detail("TargetVersion", version)
				    .detail("HighWatermark", highWatermark)
				    .detail("Size", updates.size());
			}
			for (auto i = updates.begin(); i != updates.end(); ++i) {
				ASSERT(i->version <= version);
				ASSERT(i->version > highWatermark);
				TraceEvent(SevDebug, "MoveInUpdatesInject", moveInShard->id())
				    .detail("Version", i->version)
				    .detail("Size", i->mutations.size());
				highWatermark = i->version;
				i->version = version;
				batch->arena.dependsOn(i->arena());
				if (MUTATION_TRACKING_ENABLED) {
					for (auto& m : i->mutations) {
						DEBUG_MUTATION("fetchShardMutationInject", i->version, m, data->thisServerID);
					}
				}
			}

			const int startSize = batch->changes.size();
			batch->changes.resize(startSize + updates.size());

			// FIXME: pass the deque back rather than copy the data
			std::copy(updates.begin(), updates.end(), batch->changes.begin() + startSize);

			moveInShard->setHighWatermark(highWatermark);
			auto& mLV = data->addVersionToMutationLog(data->data().getLatestVersion());

			if (!moveInUpdates->hasNext()) {
				moveInShard->setPhase(MoveInPhase::ReadWritePending);
				MoveInShardMetaData newMoveInShard(*moveInShard->meta);
				newMoveInShard.setPhase(MoveInPhase::Complete);
				data->addMutationToMutationLog(mLV,
				                               MutationRef(MutationRef::SetValue,
				                                           persistMoveInShardKey(moveInShard->id()),
				                                           moveInShardValue(newMoveInShard)));
				std::vector<KeyRange> ranges = moveInShard->ranges();
				std::sort(ranges.begin(), ranges.end(), KeyRangeRef::ArbitraryOrder());
				for (const auto& range : ranges) {
					TraceEvent(moveInShard->logSev, "PersistShardReadWriteStatus").detail("Range", range);
					ASSERT(data->shards[range.begin]->range() == range);
					StorageServerShard newShard = data->shards[range.begin]->toStorageServerShard();
					ASSERT(newShard.range == range);
					ASSERT(newShard.getShardState() == StorageServerShard::ReadWritePending);
					newShard.setShardState(StorageServerShard::ReadWrite);
					updateStorageShard(data, newShard);
					setAvailableStatus(data, range, true);
				}

				// Wait for the transferredVersion (and therefore the shard data) to be committed and durable.
				co_await data->durableVersion.whenAtLeast(mLV.version + 1);
				if (moveInShard->failed()) {
					co_return;
				}
				break;
			} else {
				data->addMutationToMutationLog(mLV,
				                               MutationRef(MutationRef::SetValue,
				                                           persistMoveInShardKey(moveInShard->id()),
				                                           moveInShardValue(*moveInShard->meta)));
				TraceEvent(moveInShard->logSev, "MultipleApplyUpdates").detail("MoveInShard", moveInShard->toString());
			}

			co_await data->version.whenAtLeast(version + 1);
		}

		moveInShard->setPhase(MoveInPhase::Complete);
		TraceEvent(moveInShard->logSev, "FetchShardApplyUpdatesSuccess", data->thisServerID)
		    .detail("MoveInShard", moveInShard->toString());

		double duration = now() - startTime;
		const int64_t totalBytes = getTotalFetchedBytes(moveInShard->checkpoints());
		TraceEvent(moveInShard->logSev, "FetchShardApplyUpdatesStats", data->thisServerID)
		    .detail("MoveInShard", moveInShard->toString())
		    .detail("Duration", duration)
		    .detail("TotalBytes", totalBytes)
		    .detail("Rate", (double)totalBytes / duration);
		duration = now() - moveInShard->meta->startTime;
		TraceEvent(SevInfo, "FetchShardStats", data->thisServerID)
		    .detail("MoveInShard", moveInShard->toString())
		    .detail("Duration", duration)
		    .detail("TotalBytes", totalBytes)
		    .detail("Rate", (double)totalBytes / duration);

		for (const auto& range : moveInShard->ranges()) {
			const Reference<ShardInfo>& currentShard = data->shards[range.begin];
			if (!currentShard->getMoveInShard() || currentShard->getMoveInShard()->id() != moveInShard->id()) {
				TraceEvent(SevWarn, "MoveInShardChanged", data->thisServerID)
				    .detail("CurrentShard", currentShard->debugDescribeState())
				    .detail("MoveInShard", moveInShard->toString());
				throw operation_cancelled();
			}
			StorageServerShard newShard = currentShard->toStorageServerShard();
			ASSERT(newShard.range == range);
			newShard.setShardState(StorageServerShard::ReadWrite);
			TraceEvent(SevInfo, "MoveInShardReadWrite", data->thisServerID)
			    .detail("Version", data->version.get())
			    .detail("MoveInShard", moveInShard->toString());
			data->addShard(ShardInfo::newShard(data, newShard));
			data->newestAvailableVersion.insert(range, latestVersion);
		}
		validate(data);
		moveInShard->readWrite.send(Void());
	} catch (Error& e) {
		// TODO(heliu): In case of unrecoverable errors, fail the data move.
		TraceEvent(SevWarn, "FetchShardApplyUpdatesError", data->thisServerID)
		    .errorUnsuppressed(e)
		    .detail("MoveInShard", moveInShard->toString());
		throw e;
	}
}

Future<Void> cleanUpMoveInShard(StorageServer* data, Version version, MoveInShard* moveInShard) {
	TraceEvent(moveInShard->logSev, "CleanUpMoveInShardBegin", data->thisServerID)
	    .detail("MoveInShard", moveInShard->meta->toString())
	    .detail("Version", version);
	co_await data->durableVersion.whenAtLeast(version);

	platform::eraseDirectoryRecursive(fetchedCheckpointDir(data->folder, moveInShard->id()));

	auto& mLV = data->addVersionToMutationLog(data->data().getLatestVersion());
	KeyRange persistUpdatesRange = persistUpdatesKeyRange(moveInShard->id());
	data->addMutationToMutationLog(
	    mLV, MutationRef(MutationRef::ClearRange, persistUpdatesRange.begin, persistUpdatesRange.end));

	bool clearRecord = true;
	if (moveInShard->failed()) {
		for (const auto& mir : moveInShard->ranges()) {
			auto existingShards = data->shards.intersectingRanges(mir);
			for (auto it = existingShards.begin(); it != existingShards.end(); ++it) {
				if (it->value()->getMoveInShard() && it->value()->getMoveInShard()->id() == moveInShard->id()) {
					clearRecord = false;
					break;
				}
			}
		}
	}
	if (clearRecord) {
		const Key persistKey = persistMoveInShardKey(moveInShard->id());
		data->addMutationToMutationLog(mLV, MutationRef(MutationRef::ClearRange, persistKey, keyAfter(persistKey)));
	}
	co_await data->durableVersion.whenAtLeast(mLV.version + 1);

	if (clearRecord) {
		data->moveInShards.erase(moveInShard->id());
	}
}

// It works in the following sequences:
// 1. Look up the corresponding checkpoints, based on key ranges and version.
// 2. Fetch the checkpoints from the source storage servers
// 3. Restore the checkpoints.
// 4. Apply any new updates accumulated since the checkpoint version.
// 5. Mark the new shard as read-write
// 6. Clean up all the checkpoint files etc.
Future<Void> fetchShard(StorageServer* data, MoveInShard* moveInShard) {
	TraceEvent(SevInfo, "FetchShardBegin", data->thisServerID).detail("MoveInShard", moveInShard->toString());
	std::shared_ptr<MoveInUpdates> moveInUpdates = moveInShard->updates;
	std::string dir = fetchedCheckpointDir(data->folder, moveInShard->id());
	MoveInPhase phase;

	ASSERT(moveInShard->getPhase() != MoveInPhase::Pending);

	co_await (data->coreStarted.getFuture() && data->durableVersion.whenAtLeast(moveInShard->meta->createVersion + 1));
	co_await data->fetchKeysParallelismLock.take(TaskPriority::DefaultYield);
	FlowLock::Releaser holdingFKPL(data->fetchKeysParallelismLock);

	BulkLoadTaskState bulkLoadTaskState;
	bool conductBulkLoad = moveInShard->meta->conductBulkLoad;
	if (conductBulkLoad) {
		// Get the bulkload task metadata from the data move metadata. For details, see the comments in the fetchKeys.
		bulkLoadTaskState = co_await getBulkLoadTaskStateFromDataMove(
		    data->cx, moveInShard->dataMoveId(), data->version.get(), data->thisServerID);
	}

	while (true) {
		phase = moveInShard->getPhase();
		TraceEvent(moveInShard->logSev, "FetchShardLoop", data->thisServerID)
		    .detail("MoveInShard", moveInShard->toString());
		try {
			// Pending = 0, Fetching = 1, Ingesting = 2, ApplyingUpdates = 3, Complete = 4, Deleting = 4, Fail = 6,
			if (phase == MoveInPhase::Fetching) {
				if (conductBulkLoad) {
					// Check the correctness: bulkLoadTaskMetadata stored in dataMoveMetadata must have the same
					// dataMoveId.
					ASSERT(bulkLoadTaskState.getDataMoveId() != moveInShard->dataMoveId());
					co_await bulkLoadFetchShardFileToLoad(data, moveInShard, dir, bulkLoadTaskState);
				} else {
					co_await fetchShardCheckpoint(data, moveInShard, dir);
					TraceEvent(SevWarn, "SSBulkLoadTaskFetchShardFailedForNoMetadata", data->thisServerID)
					    .detail("DataMoveId", moveInShard->dataMoveId());
				}
			} else if (phase == MoveInPhase::Ingesting) {
				co_await fetchShardIngestCheckpoint(data, moveInShard);
			} else if (phase == MoveInPhase::ApplyingUpdates) {
				co_await fetchShardApplyUpdates(data, moveInShard, moveInUpdates);
			} else if (phase == MoveInPhase::Complete || phase == MoveInPhase::Error || phase == MoveInPhase::Cancel) {
				data->actors.add(cleanUpMoveInShard(data, data->data().getLatestVersion(), moveInShard));
				break;
			}
		} catch (Error& e) {
			TraceEvent(SevWarn, "FetchShardError", data->thisServerID)
			    .errorUnsuppressed(e)
			    .detail("MoveInShardID", moveInShard->id())
			    .detail("MoveInShard", moveInShard->toString());
			throw e;
		}
		co_await delay(1, TaskPriority::FetchKeys);
	}

	validate(data);

	TraceEvent(SevInfo, "FetchShardEnd", data->thisServerID).detail("MoveInShard", moveInShard->toString());
}

MoveInUpdates::MoveInUpdates(UID id,
                             Version version,
                             struct StorageServer* data,
                             IKeyValueStore* store,
                             MoveInUpdatesSpilled spilled)
  : id(id), lastRepliedVersion(version), data(data), store(store), range(persistUpdatesKeyRange(id)), fail(false),
    spilled(spilled), size(0), logSev(static_cast<Severity>(SERVER_KNOBS->PHYSICAL_SHARD_MOVE_LOG_SEVERITY)) {
	if (spilled) {
		this->loadFuture = loadUpdates(this, lastRepliedVersion + 1, data->version.get() + 1);
	}
}

std::vector<Standalone<VerUpdateRef>> MoveInUpdates::next(const int byteLimit) {
	std::vector<Standalone<VerUpdateRef>> res;
	if (this->fail) {
		return res;
	}
	if (this->spilled) {
		std::swap(res, this->spillBuffer);
		if (!res.empty()) {
			this->lastRepliedVersion = res.back().version;
		}
		if (!this->loadFuture.isValid()) {
			const Version begin = this->lastRepliedVersion + 1;
			Version end = this->data->version.get() + 1;
			if (!this->updates.empty() && this->updates.front().version < end) {
				ASSERT(this->lastRepliedVersion < this->updates.front().version);
				end = this->updates.front().version;
			}
			this->loadFuture = loadUpdates(this, begin, end);
		} else if (this->loadFuture.isError()) {
			throw operation_cancelled();
		}
	} else {
		int size = 0;
		for (auto it = updates.begin(); it != updates.end();) {
			if (it->version > this->lastRepliedVersion) {
				res.push_back(*it);
				size += it->mutations.expectedSize();
			}
			if (it->version <= this->data->durableVersion.get()) {
				it = updates.erase(it);
			} else {
				++it;
			}
			if (size > byteLimit) {
				break;
			}
		}
	}

	if (!res.empty()) {
		this->lastRepliedVersion = res.back().version;
	}

	return res;
}

Key MoveInUpdates::getPersistKey(const Version version, const int idx) const {
	BinaryWriter wr(Unversioned());
	wr.serializeBytes(range.begin);
	wr << bigEndian64(static_cast<uint64_t>(version));
	wr.serializeBytes("/"_sr);
	wr << bigEndian64(static_cast<uint64_t>(idx));
	return wr.toValue();
}

void MoveInUpdates::addMutation(Version version, bool fromFetch, MutationRef const& mutation, bool allowSpill) {
	if (version <= lastRepliedVersion || this->fail) {
		return;
	}

	if (updates.empty() || version > updates.back().version) {
		Standalone<VerUpdateRef> v;
		v.version = version;
		v.isPrivateData = false;
		updates.push_back(v);
	}

	// Add the mutation to the version.
	updates.back().mutations.push_back_deep(updates.back().arena(), mutation);
	this->size += sizeof(MutationRef) + mutation.expectedSize();
	TraceEvent(SevDebug, "MoveInUpdatesAddMutation", id).detail("Version", version).detail("Mutation", mutation);

	if (allowSpill) {
		while (!updates.empty() && this->size > SERVER_KNOBS->FETCH_SHARD_BUFFER_BYTE_LIMIT &&
		       updates.front().version <= data->durableVersion.get()) {
			TraceEvent(SevInfo, "MoveInUpdatesSpill", id)
			    .detail("CurrentSize", this->size)
			    .detail("SpillSize", updates.front().expectedSize())
			    .detail("SpillVersion", updates.front().version)
			    .detail("MutationCount", updates.front().mutations.size());
			this->size -= updates.front().expectedSize();
			spilled = MoveInUpdatesSpilled::True;
			updates.pop_front();
		}
	}
}

MoveInShard::MoveInShard(StorageServer* server,
                         const UID& id,
                         const UID& dataMoveId,
                         const Version version,
                         const ConductBulkLoad conductBulkLoad,
                         MoveInPhase phase)
  : meta(std::make_shared<MoveInShardMetaData>(id,
                                               dataMoveId,
                                               std::vector<KeyRange>(),
                                               version,
                                               phase,
                                               conductBulkLoad)),
    server(server), updates(std::make_shared<MoveInUpdates>(id,
                                                            version,
                                                            server,
                                                            server->storage.getKeyValueStore(),
                                                            MoveInUpdatesSpilled::False)),
    isRestored(true) {
	if (phase != MoveInPhase::Pending) {
		fetchClient = fetchShard(server, this);
	} else {
		fetchClient = Void();
	}
}

MoveInShard::MoveInShard(StorageServer* server,
                         const UID& id,
                         const UID& dataMoveId,
                         const Version version,
                         const ConductBulkLoad conductBulkLoad)
  : MoveInShard(server, id, dataMoveId, version, conductBulkLoad, MoveInPhase::Fetching) {}

MoveInShard::MoveInShard(StorageServer* server, MoveInShardMetaData meta)
  : meta(std::make_shared<MoveInShardMetaData>(meta)), server(server),
    updates(std::make_shared<MoveInUpdates>(meta.id,
                                            meta.highWatermark,
                                            server,
                                            server->storage.getKeyValueStore(),
                                            MoveInUpdatesSpilled::True)),
    isRestored(true) {
	if (getPhase() != MoveInPhase::Pending) {
		fetchClient = fetchShard(server, this);
	} else {
		fetchClient = Void();
	}
}

MoveInShard::~MoveInShard() {
	// Note even if the MoveInShard is cancelled, the following are used as signals of changes, not
	// necessarily fetch complete.
	if (!fetchComplete.isSet()) {
		fetchComplete.send(Void());
	}
	if (!readWrite.isSet()) {
		readWrite.send(Void());
	}
}

void MoveInShard::addRange(const KeyRangeRef range) {
	for (const auto& kr : this->meta->ranges) {
		if (kr.intersects(range)) {
			ASSERT(kr == range);
			return;
		}
	}
	this->meta->ranges.push_back(range);
	std::sort(this->meta->ranges.begin(), this->meta->ranges.end(), KeyRangeRef::ArbitraryOrder());
}

void MoveInShard::removeRange(const KeyRangeRef range) {
	std::vector<KeyRange> newRanges;
	for (const auto& kr : this->meta->ranges) {
		const std::vector<KeyRangeRef> rs = kr - range;
		newRanges.insert(newRanges.end(), rs.begin(), rs.end());
	}
	this->meta->ranges.swap(newRanges);
	std::sort(this->meta->ranges.begin(), this->meta->ranges.end(), KeyRangeRef::ArbitraryOrder());
}

void MoveInShard::cancel(const MoveInFailed failed) {
	const Version version = this->server->data().getLatestVersion();
	TraceEvent(SevDebug, "MoveInCancelled", this->server->thisServerID)
	    .detail("MoveInShard", this->meta->toString())
	    .detail("Version", version);
	if (this->getPhase() == MoveInPhase::Error || this->getPhase() == MoveInPhase::Cancel) {
		return;
	}
	if (failed) {
		this->setPhase(MoveInPhase::Error);
		this->meta->error = "Error";
	} else {
		this->setPhase(MoveInPhase::Cancel);
		this->meta->error = "Cancelled";
	}
	this->updates->fail = true;
	auto& mLV = this->server->addVersionToMutationLog(version);
	this->server->addMutationToMutationLog(
	    mLV, MutationRef(MutationRef::SetValue, persistMoveInShardKey(this->id()), moveInShardValue(*this->meta)));
}

void MoveInShard::addMutation(Version version, bool fromFetch, MutationRef const& mutation) {
	DEBUG_MUTATION("MoveInShardAddMutation", version, mutation, this->id());
	server->counters.logicalBytesMoveInOverhead += mutation.expectedSize();
	const KeyRangeRef range = this->getAffectedRange(mutation);
	if (mutation.type == mutation.ClearRange) {
		ASSERT(range.begin <= mutation.param1 && mutation.param2 <= range.end);
	} else if (isSingleKeyMutation((MutationRef::Type)mutation.type)) {
		ASSERT(range.contains(mutation.param1));
	}

	const MoveInPhase phase = this->getPhase();
	if (phase < MoveInPhase::ReadWritePending && !fromFetch) {
		updates->addMutation(version, fromFetch, mutation, phase < MoveInPhase::ApplyingUpdates);
	} else if (phase == MoveInPhase::ReadWritePending || phase == MoveInPhase::Complete || fromFetch) {
		server->addMutation(version, fromFetch, mutation, range, server->updateEagerReads);
	}
}

KeyRangeRef MoveInShard::getAffectedRange(const MutationRef& mutation) const {
	ASSERT(meta != nullptr);
	KeyRangeRef res;
	if (mutation.type == mutation.ClearRange) {
		const KeyRangeRef mr(mutation.param1, mutation.param2);
		for (const auto& range : meta->ranges) {
			if (range.intersects(mr)) {
				ASSERT(range.contains(mr));
				res = range;
				break;
			}
		}
	} else if (isSingleKeyMutation((MutationRef::Type)mutation.type)) {
		for (const auto& range : meta->ranges) {
			if (range.contains(mutation.param1)) {
				res = range;
				break;
			}
		}
	}
	return res;
}

// static
ShardInfo* ShardInfo::newShard(StorageServer* data, const StorageServerShard& shard) {
	TraceEvent(SevDebug, "NewShard", data->thisServerID).detail("StorageServerShard", shard.toString());
	ShardInfo* res = nullptr;
	switch (shard.getShardState()) {
	case StorageServerShard::NotAssigned:
		res = newNotAssigned(shard.range);
		break;
	case StorageServerShard::Adding:
		// This handles two cases: (1) old data moves when encode_shard_location_metadata is off; (2) fallback data
		// moves. For case 1, the bulkload is available only if the encode_shard_location_metadata is on. Therefore, the
		// old data moves is never for bulkload. For case 2, fallback happens only if fetchCheckpoint fails which is not
		// a case for bulkload which does not do fetchCheckpoint.
		res = newAdding(data, shard.range, DataMovementReason::INVALID, SSBulkLoadMetadata());
		break;
	case StorageServerShard::ReadWritePending:
		TraceEvent(SevWarnAlways, "CancellingAlmostReadyMoveInShard").detail("StorageServerShard", shard.toString());
		ASSERT(!shard.moveInShardId.present());
		// TODO(BulkLoad): current bulkload with ShardedRocksDB and PhysicalSharMove cannot handle this fallback case.
		res = newAdding(data, shard.range, DataMovementReason::INVALID, SSBulkLoadMetadata());
		break;
	case StorageServerShard::MovingIn: {
		ASSERT(shard.moveInShardId.present());
		const auto it = data->moveInShards.find(shard.moveInShardId.get());
		ASSERT(it != data->moveInShards.end());
		res = new ShardInfo(shard.range, it->second);
		break;
	}
	case StorageServerShard::ReadWrite:
		res = newReadWrite(shard.range, data);
		break;
	default:
		TraceEvent(SevError, "UnknownShardState").detail("StorageServerShard", shard.toString());
	}
	res->populateShard(shard);
	return res;
}

static bool skipDeliveredToNotAssigned(Version version) {
	const int64_t skipVersion = SERVER_KNOBS->SS_SKIP_DELIVERED_TO_NOT_ASSIGNED_VERSION;
	return skipVersion != 0 && skipVersion == version;
}

void ShardInfo::addMutation(Version version, bool fromFetch, MutationRef const& mutation) {
	ASSERT(keys.contains(mutation.param1));
	if (adding) {
		adding->addMutation(version, fromFetch, mutation);
	} else if (moveInShard) {
		moveInShard->addMutation(version, fromFetch, mutation);
	} else if (readWrite) {
		readWrite->addMutation(version, fromFetch, mutation, this->keys, readWrite->updateEagerReads);
	} else if (mutation.type != MutationRef::ClearRange) {
		const bool skip = skipDeliveredToNotAssigned(version);
		// Unbounded fields: when skipping, the hex is the only record from which the mutation can be replayed by hand.
		TraceEvent(skip ? SevWarnAlways : SevError, "DeliveredToNotAssigned")
		    .setMaxFieldLength(-1)
		    .setMaxEventLength(-1)
		    .detail("Version", version)
		    .detail("MutationType", mutation.type)
		    .detail("KeyHex", mutation.param1.toHexString())
		    .detail("ValueHex", mutation.param2.toHexString())
		    .detail("Skipping", skip)
		    .detail("SkipVersion", SERVER_KNOBS->SS_SKIP_DELIVERED_TO_NOT_ASSIGNED_VERSION);
		ASSERT(skip);
	}
}

TEST_CASE("/fdbserver/storageserver/deliveredToNotAssigned") {
	auto setSkipVersion = [](int64_t version) {
		const_cast<ServerKnobs*>(SERVER_KNOBS)->SS_SKIP_DELIVERED_TO_NOT_ASSIGNED_VERSION = version;
	};
	Reference<ShardInfo> shard(ShardInfo::newNotAssigned(KeyRangeRef("a"_sr, "z"_sr)));
	MutationRef set(MutationRef::SetValue, "k"_sr, "v"_sr);
	MutationRef clear(MutationRef::ClearRange, "k"_sr, "l"_sr);

	// Default: nothing is dropped, and clears never assert.
	ASSERT_EQ(SERVER_KNOBS->SS_SKIP_DELIVERED_TO_NOT_ASSIGNED_VERSION, 0);
	ASSERT(!skipDeliveredToNotAssigned(1));
	ASSERT(!skipDeliveredToNotAssigned(100));
	shard->addMutation(100, false, clear);

	// Only mutations at exactly the knob's version are dropped, however many there are.
	setSkipVersion(100);
	ASSERT(!skipDeliveredToNotAssigned(99));
	ASSERT(!skipDeliveredToNotAssigned(101));
	ASSERT(skipDeliveredToNotAssigned(100));
	shard->addMutation(100, false, set);
	shard->addMutation(100, false, set);
	shard->addMutation(99, false, clear);

	setSkipVersion(0);
	ASSERT(!skipDeliveredToNotAssigned(100));
	return Void();
}

Future<Void> restoreShards(StorageServer* data,
                           Version version,
                           RangeResult storageShards,
                           RangeResult moveInShards,
                           RangeResult assignedShards,
                           RangeResult availableShards) {
	TraceEvent(SevInfo, "StorageServerRestoreShardsBegin", data->thisServerID)
	    .detail("StorageShard", storageShards.size())
	    .detail("Version", version);

	int moveInLoc{ 0 };
	for (moveInLoc = 0; moveInLoc < moveInShards.size(); ++moveInLoc) {
		MoveInShardMetaData meta = decodeMoveInShardValue(moveInShards[moveInLoc].value);
		TraceEvent(SevInfo, "RestoreMoveInShard", data->thisServerID).detail("MoveInShard", meta.toString());
		data->moveInShards.emplace(meta.id, std::make_shared<MoveInShard>(data, meta));
		co_await yield();
	}

	int shardLoc{ 0 };
	for (shardLoc = 0; shardLoc < storageShards.size(); ++shardLoc) {
		const KeyRangeRef shardRange(
		    storageShards[shardLoc].key.removePrefix(persistStorageServerShardKeys.begin),
		    shardLoc + 1 == storageShards.size()
		        ? allKeys.end
		        : storageShards[shardLoc + 1].key.removePrefix(persistStorageServerShardKeys.begin));
		auto shard = ObjectReader::fromStringRef<StorageServerShard>(storageShards[shardLoc].value, IncludeVersion());
		shard.range = shardRange;
		TraceEvent(SevVerbose, "RestoreShardsStorageShard", data->thisServerID)
		    .detail("Range", shardRange)
		    .detail("StorageShard", shard.toString());

		const StorageServerShard::ShardState shardState = shard.getShardState();
		auto existingShards = data->shards.intersectingRanges(shardRange);
		for (auto it = existingShards.begin(); it != existingShards.end(); ++it) {
			TraceEvent(SevVerbose, "RestoreShardsIntersectingRange", data->thisServerID)
			    .detail("StorageShard", shard.toString())
			    .detail("IntersectingShardRange", it->value()->range())
			    .detail("IntersectingShardState", it->value()->debugDescribeState())
			    .log();
			ASSERT(it->value()->notAssigned());
		}

		if (shardState == StorageServerShard::NotAssigned) {
			ASSERT(data->newestAvailableVersion.allEqual(shardRange, invalidVersion));
			continue;
		}

		auto ranges = data->shards.getAffectedRangesAfterInsertion(shard.range, Reference<ShardInfo>());
		for (int i = 0; i < ranges.size(); i++) {
			auto& range = static_cast<KeyRangeRef&>(ranges[i]);
			TraceEvent(SevVerbose, "RestoreShardsAddShard", data->thisServerID)
			    .detail("Shard", shard.toString())
			    .detail("Range", range);
			if (range == shard.range) {
				data->addShard(ShardInfo::newShard(data, shard));
			} else {
				StorageServerShard rightShard = ranges[i].value->toStorageServerShard();
				rightShard.range = range;
				data->addShard(ShardInfo::newShard(data, rightShard));
			}
		}

		const bool nowAvailable = shard.getShardState() == StorageServerShard::ReadWrite;
		if (nowAvailable) {
			auto r = data->newestAvailableVersion.intersectingRanges(shardRange);
			for (auto i = r.begin(); i != r.end(); ++i) {
				TraceEvent(SevDebug, "CheckAvailableRange", data->thisServerID).detail("Range", i.range());
				ASSERT(i.value() == latestVersion);
			}
		}

		if (shardState == StorageServerShard::Adding) {
			data->storage.clearRange(shardRange);
			++data->counters.kvSystemClearRanges;
			data->byteSampleApplyClear(shardRange, invalidVersion);
			data->newestDirtyVersion.insert(shardRange, version);
		}

		co_await yield();
	}

	int availableLoc{ 0 };
	for (availableLoc = 0; availableLoc < availableShards.size(); availableLoc++) {
		KeyRangeRef shardRange(
		    availableShards[availableLoc].key.removePrefix(persistShardAvailableKeys.begin),
		    availableLoc + 1 == availableShards.size()
		        ? allKeys.end
		        : availableShards[availableLoc + 1].key.removePrefix(persistShardAvailableKeys.begin));
		ASSERT(!shardRange.empty());

		const bool nowAvailable = availableShards[availableLoc].value != "0"_sr;
		auto existingShards = data->shards.intersectingRanges(shardRange);
		for (auto it = existingShards.begin(); it != existingShards.end(); ++it) {
			TraceEvent(SevVerbose, "RestoreShardsValidateAvailable", data->thisServerID)
			    .detail("Range", shardRange)
			    .detail("Available", nowAvailable)
			    .detail("IntersectingShardRange", it->value()->range())
			    .detail("IntersectingShardState", it->value()->debugDescribeState())
			    .log();
			if (nowAvailable) {
				ASSERT(it->value()->isReadable());
				ASSERT(data->newestAvailableVersion.allEqual(shardRange, latestVersion));
			}
		}

		co_await yield();
	}

	int assignedLoc{ 0 };
	for (assignedLoc = 0; assignedLoc < assignedShards.size(); ++assignedLoc) {
		KeyRangeRef shardRange(assignedShards[assignedLoc].key.removePrefix(persistShardAssignedKeys.begin),
		                       assignedLoc + 1 == assignedShards.size()
		                           ? allKeys.end
		                           : assignedShards[assignedLoc + 1].key.removePrefix(persistShardAssignedKeys.begin));
		ASSERT(!shardRange.empty());
		const bool nowAssigned = assignedShards[assignedLoc].value != "0"_sr;

		auto existingShards = data->shards.intersectingRanges(shardRange);
		for (auto it = existingShards.begin(); it != existingShards.end(); ++it) {
			TraceEvent(SevVerbose, "RestoreShardsValidateAssigned", data->thisServerID)
			    .detail("Range", shardRange)
			    .detail("Assigned", nowAssigned)
			    .detail("IntersectingShardRange", it->value()->range())
			    .detail("IntersectingShardState", it->value()->debugDescribeState())
			    .log();

			ASSERT_EQ(it->value()->assigned(), nowAssigned);
			if (!nowAssigned) {
				ASSERT(data->newestAvailableVersion.allEqual(shardRange, invalidVersion));
			}
		}

		co_await yield();
	}

	validate(data, /*force=*/true);
	TraceEvent(SevInfo, "StorageServerRestoreShardsEnd", data->thisServerID).detail("Version", version);
}

void changeServerKeys(StorageServer* data,
                      const KeyRangeRef& keys,
                      bool nowAssigned,
                      Version version,
                      ChangeServerKeysContext context,
                      DataMovementReason dataMoveReason,
                      const SSBulkLoadMetadata& bulkLoadInfoForAddingShard) {
	ASSERT(!keys.empty());
	// TraceEvent("ChangeServerKeys", data->thisServerID)
	//     .detail("KeyBegin", keys.begin)
	//     .detail("KeyEnd", keys.end)
	//     .detail("NowAssigned", nowAssigned)
	//     .detail("Version", version)
	//     .detail("Context", changeServerKeysContextName(context));
	validate(data);
	// TODO(alexmiller): Figure out how to selectively enable spammy data distribution events.
	DEBUG_KEY_RANGE(nowAssigned ? "KeysAssigned" : "KeysUnassigned", version, keys, data->thisServerID);

	bool isDifferent = false;
	auto existingShards = data->shards.intersectingRanges(keys);
	for (auto it = existingShards.begin(); it != existingShards.end(); ++it) {
		if (nowAssigned != it->value()->assigned()) {
			isDifferent = true;
			TraceEvent("CSKRangeDifferent", data->thisServerID)
			    .detail("KeyBegin", it->range().begin)
			    .detail("KeyEnd", it->range().end);
			break;
		}
	}
	if (!isDifferent) {
		TraceEvent(SevDebug, "CSKShortCircuit", data->thisServerID)
		    .detail("KeyBegin", keys.begin)
		    .detail("KeyEnd", keys.end);
		return;
	}

	if (nowAssigned) {
		++data->counters.changeServerKeysAssigned;
	} else {
		++data->counters.changeServerKeysUnassigned;
	}

	// Save a backup of the ShardInfo references before we start messing with shards, in order to defer fetchKeys
	// cancellation (and its potential call to removeDataRange()) until shards is again valid
	std::vector<Reference<ShardInfo>> oldShards;
	auto os = data->shards.intersectingRanges(keys);
	for (auto r = os.begin(); r != os.end(); ++r)
		oldShards.push_back(r->value());

	// As addShard (called below)'s documentation requires, reinitialize any overlapping range(s)
	auto ranges = data->shards.getAffectedRangesAfterInsertion(
	    keys, Reference<ShardInfo>()); // null reference indicates the range being changed
	for (int i = 0; i < ranges.size(); i++) {
		if (!ranges[i].value) {
			ASSERT((KeyRangeRef&)ranges[i] == keys); // there shouldn't be any nulls except for the range being inserted
		} else if (ranges[i].value->notAssigned()) {
			data->addShard(ShardInfo::newNotAssigned(ranges[i]));
		} else if (ranges[i].value->isReadable()) {
			data->addShard(ShardInfo::newReadWrite(ranges[i], data));
		} else {
			ASSERT(ranges[i].value->getAddingShard());
			data->addShard(ShardInfo::newAdding(data,
			                                    ranges[i],
			                                    ranges[i].value->getAddingShard()->reason,
			                                    ranges[i].value->getAddingShard()->getSSBulkLoadMetadata()));
			CODE_PROBE(true, "ChangeServerKeys reFetchKeys");
		}
	}

	// Shard state depends on nowAssigned and whether the data is available (actually assigned in memory or on the
	// disk) up to the given version.  The latter depends on data->newestAvailableVersion, so loop over the ranges
	// of that. SOMEDAY: Could this just use shards?  Then we could explicitly do the removeDataRange here when an
	// adding/transferred shard is cancelled
	auto vr = data->newestAvailableVersion.intersectingRanges(keys);
	std::vector<std::pair<KeyRange, Version>> changeNewestAvailable;
	std::vector<KeyRange> removeRanges;
	std::vector<KeyRange> newEmptyRanges;
	for (auto r = vr.begin(); r != vr.end(); ++r) {
		KeyRangeRef range = keys & r->range();
		bool dataAvailable = r->value() == latestVersion || r->value() >= version;
		// TraceEvent(SevDebug, "CSKRange", data->thisServerID)
		//     .detail("KeyBegin", range.begin)
		//     .detail("KeyEnd", range.end)
		//     .detail("Available", dataAvailable)
		//     .detail("NowAssigned", nowAssigned)
		//     .detail("NewestAvailable", r->value())
		//     .detail("ShardState0", data->shards[range.begin]->debugDescribeState())
		//     .detail("SSBulkLoadMetaData", bulkLoadInfoForAddingShard.toString())
		//     .detail("Context", context);
		if (context == CSK_ASSIGN_EMPTY && !dataAvailable) {
			ASSERT(nowAssigned);
			TraceEvent("ChangeServerKeysAddEmptyRange", data->thisServerID)
			    .detail("Begin", range.begin)
			    .detail("End", range.end);
			newEmptyRanges.push_back(range);
			data->addShard(ShardInfo::newReadWrite(range, data));
		} else if (!nowAssigned) {
			if (dataAvailable) {
				ASSERT(r->value() ==
				       latestVersion); // Not that we care, but this used to be checked instead of dataAvailable
				ASSERT(data->mutableData().getLatestVersion() > version || context == CSK_RESTORE);
				changeNewestAvailable.emplace_back(range, version);
				removeRanges.push_back(range);
			}
			data->addShard(ShardInfo::newNotAssigned(range));
			data->watches.triggerRange(range.begin, range.end);
		} else if (!dataAvailable) {
			// SOMEDAY: Avoid restarting adding/transferred shards
			// bypass fetchkeys; shard is known empty at initial cluster version
			if (version == data->initialClusterVersion - 1) {
				TraceEvent("ChangeServerKeysInitialRange", data->thisServerID)
				    .detail("Begin", range.begin)
				    .detail("End", range.end);
				changeNewestAvailable.emplace_back(range, latestVersion);
				data->addShard(ShardInfo::newReadWrite(range, data));
				setAvailableStatus(data, range, true);
			} else {
				auto& shard = data->shards[range.begin];
				if (!shard->assigned() || shard->range() != range)
					data->addShard(ShardInfo::newAdding(data, range, dataMoveReason, bulkLoadInfoForAddingShard));
			}
		} else {
			changeNewestAvailable.emplace_back(range, latestVersion);
			data->addShard(ShardInfo::newReadWrite(range, data));
		}
	}
	// Update newestAvailableVersion when a shard becomes (un)available (in a separate loop to avoid invalidating vr
	// above)
	for (auto r = changeNewestAvailable.begin(); r != changeNewestAvailable.end(); ++r)
		data->newestAvailableVersion.insert(r->first, r->second);

	if (!nowAssigned)
		data->metrics.notifyNotReadable(keys);

	coalesceShards(data, KeyRangeRef(ranges[0].begin, ranges[ranges.size() - 1].end));

	// Now it is OK to do removeDataRanges, directly and through fetchKeys cancellation (and we have to do so before
	// validate())
	oldShards.clear();
	ranges.clear();
	const Version removalVersion = data->data().getLatestVersion();
	for (auto r = removeRanges.begin(); r != removeRanges.end(); ++r) {
		removeDataRange(data, data->addVersionToMutationLog(removalVersion), data->shards, *r);
		setAvailableStatus(data, *r, false);
		if (SERVER_KNOBS->ROCKSDB_DELETE_FILES_ON_SHARD_REMOVAL) {
			// Free the removed range's disk space without waiting for compaction: delete the SST files that lie fully
			// inside it. The clear added by removeDataRange() above still removes every key; this only frees the space
			// sooner. It runs in the background, after the clear is on disk, and is skipped if the range was moved back
			// to this server in the meantime.
			KeyRange removed = *r;
			data->actors.add(deleteFilesInRemovedRange(
			    data->storage.getKeyValueStore(),
			    removed,
			    data->durableVersion.whenAtLeast(removalVersion),
			    [data, removed]() {
				    // Reassigned in the meantime: files in the range may hold newly fetched data.
				    auto shards = data->shards.intersectingRanges(removed);
				    for (auto it = shards.begin(); it != shards.end(); ++it) {
					    if (!it->value()->notAssigned()) {
						    return false;
					    }
				    }
				    return true;
			    },
			    data->thisServerID));
		}
	}

	// Clear the moving-in empty range, and set it available at the latestVersion.
	for (const auto& range : newEmptyRanges) {
		MutationRef clearRange(MutationRef::ClearRange, range.begin, range.end);
		data->addMutation(data->data().getLatestVersion(), true, clearRange, range, data->updateEagerReads);
		data->newestAvailableVersion.insert(range, latestVersion);
		setAvailableStatus(data, range, true);
		++data->counters.kvSystemClearRanges;
	}
	validate(data);

	if (data->trackShardAssignmentMinVersion != invalidVersion && version >= data->trackShardAssignmentMinVersion) {
		// data->trackShardAssignmentMinVersion==invalidVersion means trackAssignment stops
		data->shardAssignmentHistory.push_back(std::make_pair(version, keys));
		TraceEvent(SevVerbose, "ShardAssignmentHistoryAdd", data->thisServerID)
		    .detail("Version", version)
		    .detail("Keys", keys)
		    .detail("SSVersion", data->version.get());
	} else {
		data->shardAssignmentHistory.clear();
		TraceEvent(SevVerbose, "ShardAssignmentHistoryClear", data->thisServerID);
	}
}

void changeServerKeysWithPhysicalShards(StorageServer* data,
                                        const KeyRangeRef& keys,
                                        const UID& dataMoveId,
                                        bool nowAssigned,
                                        Version version,
                                        ChangeServerKeysContext context,
                                        EnablePhysicalShardMove enablePSM,
                                        ConductBulkLoad conductBulkLoad) {
	ASSERT(!keys.empty());
	const Severity sevDm = static_cast<Severity>(SERVER_KNOBS->PHYSICAL_SHARD_MOVE_LOG_SEVERITY);
	TraceEvent(SevInfo, "ChangeServerKeysWithPhysicalShards", data->thisServerID)
	    .detail("DataMoveID", dataMoveId)
	    .detail("Range", keys)
	    .detail("NowAssigned", nowAssigned)
	    .detail("Version", version)
	    .detail("PhysicalShardMove", static_cast<bool>(enablePSM))
	    .detail("BulkLoading", static_cast<bool>(conductBulkLoad))
	    .detail("IsTSS", data->isTss())
	    .detail("Context", changeServerKeysContextName(context));

	validate(data);

	DEBUG_KEY_RANGE(nowAssigned ? "KeysAssigned" : "KeysUnassigned", version, keys, data->thisServerID)
	    .detail("DataMoveID", dataMoveId);

	if (nowAssigned) {
		++data->counters.changeServerKeysAssigned;
	} else {
		++data->counters.changeServerKeysUnassigned;
	}

	const uint64_t desiredId = dataMoveId.first();
	const Version cVer = version + 1;
	ASSERT(data->data().getLatestVersion() == cVer);

	// Save a backup of the ShardInfo references before we start messing with shards, in order to defer fetchKeys
	// cancellation (and its potential call to removeDataRange()) until shards is again valid
	std::vector<Reference<ShardInfo>> oldShards;
	auto os = data->shards.intersectingRanges(keys);
	for (auto r = os.begin(); r != os.end(); ++r) {
		oldShards.push_back(r->value());
	}

	auto ranges = data->shards.getAffectedRangesAfterInsertion(
	    keys,
	    Reference<ShardInfo>()); // null reference indicates the range being changed
	std::unordered_map<UID, std::shared_ptr<MoveInShard>> updatedMoveInShards;

	// When TSS is lagging behind, it could see data move conflicts. The conflicting TSS will not recover from error and
	// needs to be removed.
	Severity sev = data->isTss() ? SevWarnAlways : SevError;

	// Re-align shard boundaries and validate CSK scenarios.
	for (int i = 0; i < ranges.size(); i++) {
		const Reference<ShardInfo> currentShard = ranges[i].value;
		const KeyRangeRef currentRange = static_cast<KeyRangeRef>(ranges[i]);
		if (!currentShard.isValid()) {
			if (currentRange != keys) {
				TraceEvent(sev, "PhysicalShardStateError")
				    .detail("SubError", "RangeDifferent")
				    .detail("CurrentRange", currentRange)
				    .detail("ModifiedRange", keys)
				    .detail("Assigned", nowAssigned)
				    .detail("DataMoveId", dataMoveId)
				    .detail("Version", version)
				    .detail("InitialVersion", currentShard->getVersion());
				throw dataMoveConflictError(data->isTss());
			}
			continue;
		}

		TraceEvent(sevDm, "OverlappingPhysicalShard", data->thisServerID)
		    .detail("PhysicalShard", currentShard->toStorageServerShard().toString());

		if (currentShard->notAssigned()) {
			if (!nowAssigned) {
				TraceEvent(sev, "PhysicalShardStateError")
				    .detail("SubError", "UnassignEmptyRange")
				    .detail("Assigned", nowAssigned)
				    .detail("ModifiedRange", keys)
				    .detail("DataMoveId", dataMoveId)
				    .detail("Version", version)
				    .detail("ConflictingShard", currentShard->getShardId())
				    .detail("DesiredShardId", currentShard->getDesiredShardId())
				    .detail("InitialVersion", currentShard->getVersion());
				throw dataMoveConflictError(data->isTss());
			}
			StorageServerShard newShard = currentShard->toStorageServerShard();
			newShard.range = currentRange;
			data->addShard(ShardInfo::newShard(data, newShard));
			TraceEvent(sevDm, "SSSplitShardNotAssigned", data->thisServerID)
			    .detail("Range", keys)
			    .detail("NowAssigned", nowAssigned)
			    .detail("Version", cVer)
			    .detail("ResultingShard", newShard.toString());
			continue;
		}

		if (currentShard->isReadable()) {
			StorageServerShard newShard = currentShard->toStorageServerShard();
			newShard.range = currentRange;
			data->addShard(ShardInfo::newShard(data, newShard));
			TraceEvent(sevDm, "SSSplitShardReadable", data->thisServerID)
			    .detail("Range", keys)
			    .detail("NowAssigned", nowAssigned)
			    .detail("Version", cVer)
			    .detail("ResultingShard", newShard.toString());
			continue;
		}

		// Shard is being moved.
		if (currentShard->getAddingShard()) {
			if (nowAssigned) {
				TraceEvent(sev, "PhysicalShardStateError")
				    .detail("SubError", "UpdateAddingShard")
				    .detail("Assigned", nowAssigned)
				    .detail("ModifiedRange", keys)
				    .detail("DataMoveId", dataMoveId)
				    .detail("Version", version)
				    .detail("ConflictingShard", currentShard->getShardId())
				    .detail("DesiredShardId", currentShard->getDesiredShardId())
				    .detail("InitialVersion", currentShard->getVersion());
				throw dataMoveConflictError(data->isTss());
			}

			// FetchKeys will be cancelled.
			StorageServerShard newShard = currentShard->toStorageServerShard();
			newShard.range = currentRange;
			data->addShard(ShardInfo::newShard(data, newShard));
			TraceEvent(sevDm, "SSSplitShardAdding", data->thisServerID)
			    .detail("Range", keys)
			    .detail("NowAssigned", nowAssigned)
			    .detail("Version", cVer)
			    .detail("ResultingShard", newShard.toString());
			continue;
		}

		if (currentShard->getMoveInShard()) {
			if (nowAssigned) {
				TraceEvent(sev, "PhysicalShardStateError")
				    .detail("SubError", "UpdateMoveInShard")
				    .detail("Assigned", nowAssigned)
				    .detail("ModifiedRange", keys)
				    .detail("DataMoveId", dataMoveId)
				    .detail("Version", version)
				    .detail("ConflictingShard", currentShard->getShardId())
				    .detail("DesiredShardId", currentShard->getDesiredShardId())
				    .detail("InitialVersion", currentShard->getVersion());
				throw dataMoveConflictError(data->isTss());
			}

			// FetchShard will be cancelled.
			currentShard->getMoveInShard()->cancel();
			updatedMoveInShards.emplace(currentShard->getMoveInShard()->id(), currentShard->getMoveInShard());
			StorageServerShard newShard = currentShard->toStorageServerShard();
			newShard.range = currentRange;
			data->addShard(ShardInfo::newShard(data, newShard));
			TraceEvent(SevVerbose, "SSCancelMoveInShard", data->thisServerID)
			    .detail("Range", keys)
			    .detail("NowAssigned", nowAssigned)
			    .detail("Version", cVer)
			    .detail("ResultingShard", newShard.toString());
			continue;
		}

		ASSERT(false); // unreachable.
	}

	// Update shards in shard map.
	auto vr = data->shards.intersectingRanges(keys);
	std::vector<std::pair<KeyRange, Version>> changeNewestAvailable;
	std::vector<KeyRange> removeRanges;
	std::vector<KeyRange> newEmptyRanges;
	std::vector<StorageServerShard> updatedShards;
	int totalAssignedAtVer = 0;
	for (auto r = vr.begin(); r != vr.end(); ++r) {
		KeyRangeRef range = keys & r->range();
		const bool dataAvailable = r->value()->isReadable();
		TraceEvent(sevDm, "CSKPhysicalShard", data->thisServerID)
		    .detail("Range", range)
		    .detail("ExistingShardRange", r->range())
		    .detail("Available", dataAvailable)
		    .detail("NowAssigned", nowAssigned)
		    .detail("ShardState", r->value()->debugDescribeState());
		ASSERT(keys.contains(r->range()));

		// Assign empty range on data loss.
		if (context == CSK_ASSIGN_EMPTY && !dataAvailable) {
			ASSERT(nowAssigned);
			TraceEvent(sevDm, "ChangeServerKeysAddEmptyRange", data->thisServerID)
			    .detail("Range", range)
			    .detail("Version", cVer)
			    .detail("DataMoveId", dataMoveId);
			newEmptyRanges.push_back(range);
			// auto shardInfo = ShardInfo(range, cVer, desiredId, desiredId, StorageServerShard::ReadWrite);
			updatedShards.emplace_back(range, cVer, desiredId, desiredId, StorageServerShard::ReadWrite);
			data->pendingAddRanges[cVer].emplace_back(desiredId, range);
			continue;
		}

		// Unassign shard and remove data range if exists.
		if (!nowAssigned) {
			if (dataAvailable) {
				ASSERT(data->newestAvailableVersion[range.begin] ==
				       latestVersion); // Not that we care, but this used to be checked instead of dataAvailable
				ASSERT(data->mutableData().getLatestVersion() > version || context == CSK_RESTORE);
				changeNewestAvailable.emplace_back(range, version);
				removeRanges.push_back(range);
			}
			if (r->value()->getMoveInShard()) {
				r->value()->getMoveInShard()->cancel();
				// This is an overkill, and is necessary only when psm has written data to `range`; Also we don't need
				// to clean up the PTree.
				removeRanges.push_back(range);
			}
			updatedShards.push_back(StorageServerShard::notAssigned(range, cVer));
			data->pendingRemoveRanges[cVer].push_back(range);
			data->watches.triggerRange(range.begin, range.end);
			TraceEvent(sevDm, "SSUnassignShard", data->thisServerID)
			    .detail("Range", range)
			    .detail("NowAssigned", nowAssigned)
			    .detail("Version", cVer)
			    .detail("NewShard", updatedShards.back().toString());
			continue;
		}

		// Shard already available in SS. Update desired shard id.
		if (dataAvailable) {
			updatedShards.push_back(StorageServerShard(
			    range, cVer, data->shards[range.begin]->getShardId(), desiredId, StorageServerShard::ReadWrite));
			changeNewestAvailable.emplace_back(range, latestVersion);
			TraceEvent(sevDm, "SSAssignShardAlreadyAvailable", data->thisServerID)
			    .detail("Range", range)
			    .detail("NowAssigned", nowAssigned)
			    .detail("Version", cVer)
			    .detail("NewShard", updatedShards.back().toString());
			continue;
		}

		ASSERT(!dataAvailable);

		// Assign a shard to storage server. Skip fetchKeys if the cluster is in initial state.
		if (version == data->initialClusterVersion - 1) {
			TraceEvent(sevDm, "CSKWithPhysicalShardsSeedRange", data->thisServerID)
			    .detail("ShardID", desiredId)
			    .detail("Range", range);
			changeNewestAvailable.emplace_back(range, latestVersion);
			updatedShards.push_back(
			    StorageServerShard(range, version, desiredId, desiredId, StorageServerShard::ReadWrite));
			setAvailableStatus(data, range, true);
			// Note: The initial range is available, however, the shard won't be created in the storage engine
			// until version is committed.
			data->pendingAddRanges[cVer].emplace_back(desiredId, range);
			TraceEvent(sevDm, "SSInitialShard", data->thisServerID)
			    .detail("Range", range)
			    .detail("NowAssigned", nowAssigned)
			    .detail("Version", cVer)
			    .detail("NewShard", updatedShards.back().toString());

			continue;
		}

		auto& shard = data->shards[range.begin];
		if (!shard->assigned()) {
			if (enablePSM) {
				std::shared_ptr<MoveInShard> moveInShard = data->getMoveInShard(dataMoveId, cVer, conductBulkLoad);
				moveInShard->addRange(range);
				updatedMoveInShards.emplace(moveInShard->id(), moveInShard);
				updatedShards.push_back(StorageServerShard(
				    range, cVer, desiredId, desiredId, StorageServerShard::MovingIn, moveInShard->id()));
			} else {
				updatedShards.push_back(
				    StorageServerShard(range, cVer, desiredId, desiredId, StorageServerShard::Adding));
				data->pendingAddRanges[cVer].emplace_back(desiredId, range);
			}
			data->newestDirtyVersion.insert(range, cVer);
			TraceEvent(sevDm, "SSAssignShard", data->thisServerID)
			    .detail("Range", range)
			    .detail("NowAssigned", nowAssigned)
			    .detail("Version", cVer)
			    .detail("TotalAssignedAtVer", ++totalAssignedAtVer)
			    .detail("ConductBulkLoad", conductBulkLoad)
			    .detail("NewShard", updatedShards.back().toString());
		} else {
			// Shard is being moved.
			ASSERT(shard->getAddingShard() != nullptr || shard->getMoveInShard() != nullptr);
			if (shard->getDesiredShardId() != desiredId) {
				TraceEvent(SevWarnAlways, "CSKConflictingMoveInShards", data->thisServerID)
				    .detail("DataMoveID", dataMoveId)
				    .detail("Range", range)
				    .detailf("TargetShard", "%016llx", desiredId)
				    .detailf("CurrentShard", "%016llx", shard->getDesiredShardId())
				    .detail("IsTSS", data->isTss())
				    .detail("Version", cVer);
				throw dataMoveConflictError(data->isTss());
			}
			TraceEvent(SevInfo, "CSKMoveInToSameShard", data->thisServerID)
			    .detail("DataMoveID", dataMoveId)
			    .detailf("TargetShard", "%016llx", desiredId)
			    .detail("MoveRange", keys)
			    .detail("Range", range)
			    .detail("ExistingShardRange", shard->range())
			    .detail("ShardDebugString", shard->debugDescribeState())
			    .detail("Version", cVer);
			if (context == CSK_FALL_BACK) {
				updatedShards.push_back(
				    StorageServerShard(range, cVer, desiredId, desiredId, StorageServerShard::Adding));
				// Physical shard move fall back happens if and only if the data move is failed to get the
				// checkpoint. However, this case never happens the bulkload. So, the bulkload does not
				// support fall back.
				ASSERT(!conductBulkLoad); // TODO(BulkLoad): remove this assert
				data->pendingAddRanges[cVer].emplace_back(desiredId, range);
				data->newestDirtyVersion.insert(range, cVer);
				// TODO: removeDataRange if the moveInShard has written to the kvs.
			}
		}
	}

	for (const auto& shard : updatedShards) {
		data->addShard(ShardInfo::newShard(data, shard));
		updateStorageShard(data, shard);
	}

	auto& mLV = data->addVersionToMutationLog(data->data().getLatestVersion());

	// Persist physcial shard move metadata.
	for (const auto& [id, shard] : updatedMoveInShards) {
		data->addMutationToMutationLog(
		    mLV, MutationRef(MutationRef::SetValue, persistMoveInShardKey(id), moveInShardValue(*shard->meta)));
	}

	// Update newestAvailableVersion when a shard becomes (un)available (in a separate loop to avoid invalidating vr
	// above)
	for (auto r = changeNewestAvailable.begin(); r != changeNewestAvailable.end(); ++r) {
		data->newestAvailableVersion.insert(r->first, r->second);
	}

	if (!nowAssigned) {
		data->metrics.notifyNotReadable(keys);
	}

	// Now it is OK to do removeDataRanges, directly and through fetchKeys cancellation (and we have to do so before
	// validate())
	oldShards.clear();
	ranges.clear();
	for (auto r = removeRanges.begin(); r != removeRanges.end(); ++r) {
		removeDataRange(data, mLV, data->shards, *r);
		setAvailableStatus(data, *r, false);
	}

	// Clear the moving-in empty range, and set it available at the latestVersion.
	for (const auto& range : newEmptyRanges) {
		MutationRef clearRange(MutationRef::ClearRange, range.begin, range.end);
		data->addMutation(data->data().getLatestVersion(), true, clearRange, range, data->updateEagerReads);
		data->newestAvailableVersion.insert(range, latestVersion);
		setAvailableStatus(data, range, true);
		++data->counters.kvSystemClearRanges;
	}
	validate(data);

	if (data->trackShardAssignmentMinVersion != invalidVersion && version >= data->trackShardAssignmentMinVersion) {
		// data->trackShardAssignmentMinVersion==invalidVersion means trackAssignment stops
		data->shardAssignmentHistory.push_back(std::make_pair(version, keys));
		TraceEvent(SevVerbose, "ShardAssignmentHistoryAdd", data->thisServerID)
		    .detail("Version", version)
		    .detail("Keys", keys)
		    .detail("SSVersion", data->version.get());
	} else {
		data->shardAssignmentHistory.clear();
		TraceEvent(SevVerbose, "ShardAssignmentHistoryClear", data->thisServerID);
	}
}

void rollback(StorageServer* data, Version rollbackVersion, Version nextVersion) {
	CODE_PROBE(true, "call to shard rollback");
	DEBUG_KEY_RANGE("Rollback", rollbackVersion, allKeys, data->thisServerID);

	// We used to do a complicated dance to roll back in MVCC history.  It's much simpler, and more testable,
	// to simply restart the storage server actor and restore from the persistent disk state, and then roll
	// forward from the TLog's history.  It's not quite as efficient, but we rarely have to do this in practice.

	// FIXME: This code is relying for liveness on an undocumented property of the log system implementation: that
	// after a rollback the rolled back versions will eventually be missing from the peeked log.  A more
	// sophisticated approach would be to make the rollback range durable and, after reboot, skip over those
	// versions if they appear in peek results.

	throw please_reboot();
}

void StorageServer::addMutation(Version version,
                                bool fromFetch,
                                MutationRef const& mutation,
                                KeyRangeRef const& shard,
                                UpdateEagerReadInfo* eagerReads) {
	MutationRef expanded = mutation;
	auto& mLog = addVersionToMutationLog(version);

	if (!convertAtomicOp(expanded, data(), eagerReads, mLog.arena())) {
		return;
	}
	if (expanded.type == MutationRef::ClearRange) {
		expandClear(expanded, data(), eagerReads, shard.end);
	}
	expanded = addMutationToMutationLog(mLog, expanded);
	DEBUG_MUTATION("applyMutation", version, expanded, thisServerID)
	    .detail("ShardBegin", shard.begin)
	    .detail("ShardEnd", shard.end);

	applyMutation(this, expanded, mLog.arena(), mutableData(), version);
}

struct OrderByVersion {
	bool operator()(const VerUpdateRef& a, const VerUpdateRef& b) {
		if (a.version != b.version)
			return a.version < b.version;
		if (a.isPrivateData != b.isPrivateData)
			return a.isPrivateData;
		return false;
	}
};

class StorageUpdater {
public:
	StorageUpdater()
	  : currentVersion(invalidVersion), fromVersion(invalidVersion), restoredVersion(invalidVersion),
	    processedStartKey(false), processedCacheStartKey(false) {}
	StorageUpdater(Version fromVersion, Version restoredVersion)
	  : currentVersion(fromVersion), fromVersion(fromVersion), restoredVersion(restoredVersion),
	    processedStartKey(false), processedCacheStartKey(false) {}

	void applyMutation(StorageServer* data, MutationRef const& m, Version ver, bool fromFetch) {
		//TraceEvent("SSNewVersion", data->thisServerID).detail("VerWas", data->mutableData().latestVersion).detail("ChVer", ver);

		if (currentVersion != ver) {
			fromVersion = currentVersion;
			currentVersion = ver;
			data->mutableData().createNewVersion(ver);
		}

		if (m.param1.startsWith(systemKeys.end)) {
			if ((m.type == MutationRef::SetValue) && m.param1.substr(1).startsWith(checkpointPrefix)) {
				handleCheckpointPrivateMutation(data, m, ver);
			} else {
				applyPrivateData(data, ver, m);
			}
		} else {
			if (MUTATION_TRACKING_ENABLED) {
				DEBUG_MUTATION("SSUpdateMutation", ver, m, data->thisServerID).detail("FromFetch", fromFetch);
			}
			splitMutation(data, data->shards, m, ver, fromFetch);
		}

		if (data->otherError.isSet())
			data->otherError.getFuture().get();
	}

	Version currentVersion;

private:
	Version fromVersion;
	Version restoredVersion;

	KeyRef startKey;
	bool nowAssigned;
	bool emptyRange;
	EnablePhysicalShardMove enablePSM = EnablePhysicalShardMove::False;
	DataMovementReason dataMoveReason = DataMovementReason::INVALID;
	UID dataMoveId;
	bool processedStartKey;
	ConductBulkLoad conductBulkLoad = ConductBulkLoad::False;

	KeyRef cacheStartKey;
	bool processedCacheStartKey;

	void applyPrivateData(StorageServer* data, Version ver, MutationRef const& m) {
		TraceEvent(SevDebug, "SSPrivateMutation", data->thisServerID).detail("Mutation", m).detail("Version", ver);

		if (processedStartKey) {
			// Because of the implementation of the krm* functions, we expect changes in pairs, [begin,end)
			// We can also ignore clearRanges, because they are always accompanied by such a pair of sets with the
			// same keys
			ASSERT(m.type == MutationRef::SetValue && m.param1.startsWith(data->sk));
			KeyRangeRef keys(startKey.removePrefix(data->sk), m.param1.removePrefix(data->sk));

			// ignore data movements for tss in quarantine
			if (!data->isTSSInQuarantine()) {
				const ChangeServerKeysContext context = emptyRange ? CSK_ASSIGN_EMPTY : CSK_UPDATE;
				TraceEvent(SevDebug, "SSSetAssignedStatus", data->thisServerID)
				    .detail("SSShardAware", data->shardAware)
				    .detail("Range", keys)
				    .detail("NowAssigned", nowAssigned)
				    .detail("Version", ver)
				    .detail("EnablePSM", enablePSM)
				    .detail("DataMoveId", dataMoveId.toString())
				    .detail("ConductBulkLoad", conductBulkLoad)
				    .detail("Context", changeServerKeysContextName(context));
				if (data->shardAware) {
					setAssignedStatus(data, keys, nowAssigned);
					changeServerKeysWithPhysicalShards(
					    data, keys, dataMoveId, nowAssigned, currentVersion - 1, context, enablePSM, conductBulkLoad);
				} else {
					// add changes in shard assignment to the mutation log
					setAssignedStatus(data, keys, nowAssigned);
					SSBulkLoadMetadata bulkLoadMetadata(dataMoveId, conductBulkLoad);
					setRangeBasedBulkLoadStatus(data, keys, bulkLoadMetadata);

					// The changes for version have already been received (and are being processed now).  We need to
					// fetch the data for change.version-1 (changes from versions < change.version) If emptyRange,
					// treat the shard as empty, see removeKeysFromFailedServer() for more details about this
					// scenario.
					changeServerKeys(
					    data, keys, nowAssigned, currentVersion - 1, context, dataMoveReason, bulkLoadMetadata);
				}
			}

			processedStartKey = false;
		} else if (m.type == MutationRef::SetValue && m.param1.startsWith(data->sk)) {
			// Because of the implementation of the krm* functions, we expect changes in pairs, [begin,end)
			// We can also ignore clearRanges, because they are always accompanied by such a pair of sets with the same
			// keys
			startKey = m.param1;
			DataMoveType dataMoveType = DataMoveType::LOGICAL;
			dataMoveReason = DataMovementReason::INVALID;
			decodeServerKeysValue(m.param2, nowAssigned, emptyRange, dataMoveType, dataMoveId, dataMoveReason);
			if (dataMoveType != DataMoveType::LOGICAL && dataMoveType != DataMoveType::LOGICAL_BULKLOAD &&
			    !data->shardAware) {
				TraceEvent(SevWarnAlways, "SSNotSupportDataMoveType", data->thisServerID)
				    .detail("DataMoveType", dataMoveType)
				    .detail("KVStoreType", data->storage.getKeyValueStoreType())
				    .detail("DataMoveId", dataMoveId.toString());
				if (dataMoveType == DataMoveType::PHYSICAL || dataMoveType == DataMoveType::PHYSICAL_EXP) {
					dataMoveType = DataMoveType::LOGICAL;
				} else {
					ASSERT(dataMoveType == DataMoveType::PHYSICAL_BULKLOAD);
					dataMoveType = DataMoveType::LOGICAL_BULKLOAD;
				}
			}
			enablePSM = EnablePhysicalShardMove(dataMoveType == DataMoveType::PHYSICAL ||
			                                    (dataMoveType == DataMoveType::PHYSICAL_EXP && data->isTss()) ||
			                                    dataMoveType == DataMoveType::PHYSICAL_BULKLOAD);
			conductBulkLoad = ConductBulkLoad(dataMoveType == DataMoveType::LOGICAL_BULKLOAD ||
			                                  dataMoveType == DataMoveType::PHYSICAL_BULKLOAD);
			// conductBulkLoad represents the intention of the data move, which is ONLY used to suggest whether needs to
			// read data move metadata to get the bulk load task from system metadata. We rely on the existence of data
			// move metadata to decide if the SS should do bulk load task, rather than relying on the data move ID.
			if (conductBulkLoad && (dataMoveId == anonymousShardId || !dataMoveId.isValid())) {
				// If conductBulkLoad == true but dataMoveId is not usable, SS should ignore the request by setting the
				// conductBulkLoad to false. Then, a normal data move is triggered.
				TraceEvent(SevError, "SSBulkLoadTaskDataMoveIdInvalid", data->thisServerID)
				    .detail("Message",
				            "A bulkload request is converted to a normal data move because the data move id is either "
				            "anonymousShardId or invalid. Please check DD setting to see if the bulkload dependency is "
				            "correctly set.")
				    .detail("DataMoveType", dataMoveType)
				    .detail("KVStoreType", data->storage.getKeyValueStoreType())
				    .detail("DataMoveId", dataMoveId.toString());
				conductBulkLoad = ConductBulkLoad::False;
			}
			processedStartKey = true;
		} else if (m.type == MutationRef::SetValue && m.param1 == lastEpochEndPrivateKey) {
			// lastEpochEnd transactions are guaranteed by the master to be alone in their own batch (version)
			// That means we don't have to worry about the impact on changeServerKeys
			// ASSERT( /*isFirstVersionUpdateFromTLog && */!std::next(it) );

			Version rollbackVersion;
			BinaryReader br(m.param2, Unversioned());
			br >> rollbackVersion;

			if (rollbackVersion < fromVersion && rollbackVersion > restoredVersion) {
				CODE_PROBE(true, "ShardApplyPrivateData shard rollback");
				TraceEvent(SevWarn, "Rollback", data->thisServerID)
				    .detail("FromVersion", fromVersion)
				    .detail("ToVersion", rollbackVersion)
				    .detail("AtVersion", currentVersion)
				    .detail("RestoredVersion", restoredVersion)
				    .detail("StorageVersion", data->storageVersion());
				ASSERT(rollbackVersion >= data->storageVersion());
				rollback(data, rollbackVersion, currentVersion);
			} else {
				TraceEvent(SevDebug, "RollbackSkip", data->thisServerID)
				    .detail("FromVersion", fromVersion)
				    .detail("ToVersion", rollbackVersion)
				    .detail("AtVersion", currentVersion)
				    .detail("RestoredVersion", restoredVersion)
				    .detail("StorageVersion", data->storageVersion());
			}

			data->recoveryVersionSkips.emplace_back(rollbackVersion, currentVersion - rollbackVersion);
		} else if (m.type == MutationRef::SetValue && m.param1 == killStoragePrivateKey) {
			TraceEvent("StorageServerWorkerRemoved", data->thisServerID).detail("Reason", "KillStorage");
			throw worker_removed();
		} else if ((m.type == MutationRef::SetValue || m.type == MutationRef::ClearRange) &&
		           m.param1.substr(1).startsWith(serverTagPrefix)) {
			UID serverTagKey = decodeServerTagKey(m.param1.substr(1));
			bool matchesThisServer = serverTagKey == data->thisServerID;
			bool matchesTssPair = data->isTss() ? serverTagKey == data->tssPairID.get() : false;
			// Remove SS if another SS is now assigned our tag, or this server was removed by deleting our tag entry
			// Since TSS don't have tags, they check for their pair's tag. If a TSS is in quarantine, it will stick
			// around until its pair is removed or it is finished quarantine.
			if ((m.type == MutationRef::SetValue &&
			     ((!data->isTss() && !matchesThisServer) || (data->isTss() && !matchesTssPair))) ||
			    (m.type == MutationRef::ClearRange &&
			     ((!data->isTSSInQuarantine() && matchesThisServer) || (data->isTss() && matchesTssPair)))) {
				TraceEvent("StorageServerWorkerRemoved", data->thisServerID)
				    .detail("Reason", "ServerTag")
				    .detail("MutationType", getTypeString(m.type))
				    .detail("TagMatches", matchesThisServer)
				    .detail("IsTSS", data->isTss());
				throw worker_removed();
			}
			if (!data->isTss() && m.type == MutationRef::ClearRange && data->ssPairID.present() &&
			    serverTagKey == data->ssPairID.get()) {
				data->clearSSWithTssPair();
				// Add ss pair id change to mutation log to make durable
				auto& mLV = data->addVersionToMutationLog(data->data().getLatestVersion());
				data->addMutationToMutationLog(
				    mLV, MutationRef(MutationRef::ClearRange, persistSSPairID, keyAfter(persistSSPairID)));
			}
		} else if (m.type == MutationRef::SetValue && m.param1 == rebootWhenDurablePrivateKey) {
			data->rebootAfterDurableVersion = currentVersion;
			TraceEvent("RebootWhenDurableSet", data->thisServerID)
			    .detail("DurableVersion", data->durableVersion.get())
			    .detail("RebootAfterDurableVersion", data->rebootAfterDurableVersion);
		} else if (m.type == MutationRef::SetValue && m.param1 == primaryLocalityPrivateKey) {
			data->primaryLocality = BinaryReader::fromStringRef<int8_t>(m.param2, Unversioned());
			auto& mLV = data->addVersionToMutationLog(data->data().getLatestVersion());
			data->addMutationToMutationLog(mLV, MutationRef(MutationRef::SetValue, persistPrimaryLocality, m.param2));
		} else if (m.param1.substr(1).startsWith(tssMappingKeys.begin) &&
		           (m.type == MutationRef::SetValue || m.type == MutationRef::ClearRange)) {
			if (!data->isTss()) {
				UID ssId = TupleCodec<UID>::unpack(m.param1.substr(1).removePrefix(tssMappingKeys.begin));
				ASSERT(ssId == data->thisServerID);
				// Add ss pair id change to mutation log to make durable
				auto& mLV = data->addVersionToMutationLog(data->data().getLatestVersion());
				if (m.type == MutationRef::SetValue) {
					UID tssId = TupleCodec<UID>::unpack(m.param2);
					data->setSSWithTssPair(tssId);
					data->addMutationToMutationLog(mLV,
					                               MutationRef(MutationRef::SetValue,
					                                           persistSSPairID,
					                                           BinaryWriter::toValue(tssId, Unversioned())));
				} else {
					data->clearSSWithTssPair();
					data->addMutationToMutationLog(
					    mLV, MutationRef(MutationRef::ClearRange, persistSSPairID, keyAfter(persistSSPairID)));
				}
			}
		} else if (m.param1.substr(1).startsWith(tssQuarantineKeys.begin) &&
		           (m.type == MutationRef::SetValue || m.type == MutationRef::ClearRange)) {
			if (data->isTss()) {
				UID ssId = decodeTssQuarantineKey(m.param1.substr(1));
				ASSERT(ssId == data->thisServerID);
				if (m.type == MutationRef::SetValue) {
					CODE_PROBE(true, "Putting TSS in quarantine");
					TraceEvent(SevWarn, "TSSQuarantineStart", data->thisServerID).log();
					data->startTssQuarantine();
				} else {
					TraceEvent(SevWarn, "TSSQuarantineStop", data->thisServerID).log();
					TraceEvent("StorageServerWorkerRemoved", data->thisServerID).detail("Reason", "TSSQuarantineStop");
					// dispose of this TSS
					throw worker_removed();
				}
			}
		} else if (isAccumulativeChecksumMutation(m)) {
			if (data->acsValidator != nullptr) {
				ASSERT(m.checksum.present() && m.accumulativeChecksumIndex.present());
				AccumulativeChecksumState acsMutationState = decodeAccumulativeChecksum(m.param2);
				Optional<AccumulativeChecksumState> stateToPersist = data->acsValidator->processAccumulativeChecksum(
				    acsMutationState, data->thisServerID, data->tag, data->version.get());
				if (stateToPersist.present()) {
					auto& mLV = data->addVersionToMutationLog(data->data().getLatestVersion());
					data->addMutationToMutationLog(
					    mLV,
					    MutationRef(MutationRef::SetValue,
					                encodePersistAccumulativeChecksumKey(stateToPersist.get().acsIndex),
					                accumulativeChecksumValue(stateToPersist.get())));
				}
			}
		} else {
			ASSERT(false); // Unknown private mutation
		}
	}

	// Handles checkpoint private mutations:
	// 1. Registers a pending checkpoint request, it will be fulfilled when the desired version is durable.
	// 2. Schedule deleting a checkpoint.
	void handleCheckpointPrivateMutation(StorageServer* data, const MutationRef& m, Version ver) {
		CheckpointMetaData checkpoint = decodeCheckpointValue(m.param2);
		const CheckpointMetaData::CheckpointState cState = checkpoint.getState();
		const UID checkpointID = decodeCheckpointKey(m.param1.substr(1));
		TraceEvent(SevDebug, "HandleCheckpointPrivateMutation", data->thisServerID)
		    .detail("Checkpoint", checkpoint.toString());
		if (!data->shardAware || data->isTss()) {
			return;
		}
		auto& mLV = data->addVersionToMutationLog(ver);
		if (cState == CheckpointMetaData::Pending) {
			checkpoint.version = ver;
			data->pendingCheckpoints[ver].push_back(checkpoint);
			const Key pendingCheckpointKey(persistPendingCheckpointKeys.begin.toString() + checkpointID.toString());
			data->addMutationToMutationLog(
			    mLV, MutationRef(MutationRef::SetValue, pendingCheckpointKey, checkpointValue(checkpoint)));

			TraceEvent(SevInfo, "RegisterPendingCheckpoint", data->thisServerID)
			    .detail("Key", pendingCheckpointKey)
			    .detail("Checkpoint", checkpoint.toString());
		} else if (cState == CheckpointMetaData::Deleting) {
			ASSERT(std::find(checkpoint.src.begin(), checkpoint.src.end(), data->thisServerID) != checkpoint.src.end());
			checkpoint.src.clear();
			checkpoint.src.push_back(data->thisServerID);
			checkpoint.dir = serverCheckpointDir(data->checkpointFolder, checkpoint.checkpointID);
			const Key persistCheckpointKey(persistCheckpointKeys.begin.toString() + checkpoint.checkpointID.toString());
			data->addMutationToMutationLog(
			    mLV, MutationRef(MutationRef::SetValue, persistCheckpointKey, checkpointValue(checkpoint)));
			data->actors.add(deleteCheckpointQ(data, ver, checkpoint));
			TraceEvent(SevInfo, "DeleteCheckpointScheduled", data->thisServerID)
			    .detail("Source", "PrivateMutation")
			    .detail("Checkpoint", checkpoint.toString());
		}
	}
};

Future<Void> tssDelayForever() {
	while (true) {
		co_await delay(5.0);
		if (g_simulator->speedUpSimulation) {
			co_return;
		}
	}
}

SpanContext readV6SpanContext(ArenaReader& reader) {
	SpanContextMessage message;
	reader >> message;
	// Pre-OTEL writers used the second word as a sampling token. OTEL writers put the entire
	// trace ID in the V6 record and reserve the all-zero ID for unsampled transactions.
	const UID id = message.spanContext;
	const bool sampled = reader.protocolVersion().hasOTELSpanContext() ? id.isValid() : id.second() != 0;
	return SpanContext(id, 0, sampled ? TraceFlags::sampled : TraceFlags::unsampled);
}

TEST_CASE("/fdbserver/storageserver/readV6SpanContext") {
	auto check = [](ProtocolVersion version, UID id, bool sampled) {
		auto record = BinaryWriter::toValue(SpanContextMessage(id), AssumeVersion(version));
		ArenaReader reader(record.arena(), record, AssumeVersion(version));
		const SpanContext context = readV6SpanContext(reader);
		ASSERT(context.traceID == id);
		ASSERT(context.spanID == 0);
		ASSERT(context.isSampled() == sampled);
	};
	const auto otel = ProtocolVersion::withOTELSpanContext();
	check(otel, UID(0, 12345), true);
	check(otel, UID(12345, 0), true);
	check(otel, UID(), false);
	const auto legacy = ProtocolVersion::withSpanContext();
	check(legacy, UID(12345, 0), false);
	check(legacy, UID(12345, 1), true);
	return Void();
}

Future<Void> update(StorageServer* data, bool* pReceivedUpdate) {
	double updateStart = g_network->timer();
	double start{ 0 };
	bool enableClearRangeEagerReads = (data->storage.getKeyValueStoreType() == KeyValueStoreType::SSD_ROCKSDB_V1 ||
	                                   data->storage.getKeyValueStoreType() == KeyValueStoreType::SSD_SHARDED_ROCKSDB)
	                                      ? SERVER_KNOBS->ROCKSDB_ENABLE_CLEAR_RANGE_EAGER_READS
	                                      : SERVER_KNOBS->ENABLE_CLEAR_RANGE_EAGER_READS;
	UpdateEagerReadInfo eager(enableClearRangeEagerReads);
	{
		Error err;
		try {
			// If we are disk bound and durableVersion is very old, we need to block updates or we could run out of
			// memory. This is often referred to as the storage server e-brake (emergency brake)

			// We allow the storage server to make some progress between e-brake periods, referred to as "overage", in
			// order to ensure that it advances desiredOldestVersion enough for updateStorage to make enough progress on
			// freeing up queue size. We also increase these limits if speed up simulation was set IF they were
			// buggified to a very small value.
			int64_t hardLimit = SERVER_KNOBS->STORAGE_HARD_LIMIT_BYTES;
			int64_t hardLimitOverage = SERVER_KNOBS->STORAGE_HARD_LIMIT_BYTES_OVERAGE;
			if (g_network->isSimulated() && g_simulator->speedUpSimulation) {
				hardLimit = SERVER_KNOBS->STORAGE_HARD_LIMIT_BYTES_SPEED_UP_SIM;
				hardLimitOverage = SERVER_KNOBS->STORAGE_HARD_LIMIT_BYTES_OVERAGE_SPEED_UP_SIM;
			}
			double waitStartT = 0;
			if (data->queueSize() >= hardLimit && data->durableVersion.get() < data->desiredOldestVersion.get() &&
			    ((data->desiredOldestVersion.get() - SERVER_KNOBS->STORAGE_HARD_LIMIT_VERSION_OVERAGE >
			      data->lastDurableVersionEBrake) ||
			     (data->counters.bytesInput.getValue() - hardLimitOverage > data->lastBytesInputEBrake))) {

				while (data->queueSize() >= hardLimit &&
				       data->durableVersion.get() < data->desiredOldestVersion.get()) {
					if (now() - waitStartT >= 1) {
						TraceEvent(SevWarn, "StorageServerUpdateLag", data->thisServerID)
						    .detail("Version", data->version.get())
						    .detail("DurableVersion", data->durableVersion.get())
						    .detail("DesiredOldestVersion", data->desiredOldestVersion.get())
						    .detail("QueueSize", data->queueSize())
						    .detail("LastBytesInputEBrake", data->lastBytesInputEBrake)
						    .detail("LastDurableVersionEBrake", data->lastDurableVersionEBrake);
						waitStartT = now();
					}

					data->behind = true;
					co_await delayJittered(.005, TaskPriority::TLogPeekReply);
				}
				data->lastBytesInputEBrake = data->counters.bytesInput.getValue();
				data->lastDurableVersionEBrake = data->durableVersion.get();
			}

			if (g_network->isSimulated() && data->isTss() &&
			    fdbSimulationHasCapability(FDBSimulationCapability::StorageReplicaDelay) &&
			    !g_simulator->speedUpSimulation && data->tssFaultInjectTime.present() &&
			    data->tssFaultInjectTime.get() < now()) {
				if (deterministicRandom()->random01() < 0.01) {
					TraceEvent(SevWarnAlways, "TSSInjectDelayForever", data->thisServerID).log();
					// small random chance to just completely get stuck here, each tss should eventually hit this in
					// this mode
					co_await tssDelayForever();
				} else {
					// otherwise pause for part of a second
					double delayTime = deterministicRandom()->random01();
					TraceEvent(SevWarnAlways, "TSSInjectDelay", data->thisServerID).detail("Delay", delayTime);
					co_await delay(delayTime);
				}
			}

			if (data->maybeInjectDelay()) {
				co_await delay(deterministicRandom()->random01() * 10.0);
			}

			while (data->byteSampleClearsTooLarge.get()) {
				co_await data->byteSampleClearsTooLarge.onChange();
			}

			Reference<IReplayPeekCursor> cursor = data->logCursor;

			double beforeTLogCursorReads = now();
			while (true) {
				co_await cursor->getMore();
				if (!cursor->isExhausted()) {
					break;
				}
			}
			data->tlogCursorReadsLatencyHistogram->sampleSeconds(now() - beforeTLogCursorReads);
			if (cursor->popped() > 0) {
				TraceEvent("StorageServerWorkerRemoved", data->thisServerID)
				    .detail("Reason", "PeekPoppedTLogData")
				    .detail("Version", cursor->popped());
				throw worker_removed();
			}

			++data->counters.updateBatches;
			data->lastTLogVersion = cursor->getMaxKnownVersion();
			if (cursor->getMinKnownCommittedVersion() > data->knownCommittedVersion.get()) {
				data->knownCommittedVersion.set(cursor->getMinKnownCommittedVersion());
			}
			data->versionLag = std::max<int64_t>(0, data->lastTLogVersion - data->version.get());

			ASSERT(*pReceivedUpdate == false);
			*pReceivedUpdate = true;

			start = now();
			co_await data->durableVersionLock.take(TaskPriority::TLogPeekReply, 1);
			FlowLock::Releaser holdingDVL(data->durableVersionLock);
			if (now() - start > 0.1) {
				TraceEvent("SSSlowTakeLock1", data->thisServerID)
				    .detailf("From", "%016llx", debug_lastLoadBalanceResultEndpointToken)
				    .detail("Duration", now() - start)
				    .detail("Version", data->version.get());
			}
			data->ssVersionLockLatencyHistogram->sampleSeconds(now() - start);

			start = now();
			FetchInjectionInfo fii;
			Reference<IReplayPeekCursor> cloneCursor2 = cursor->cloneNoMore();

			// Collect eager read keys.
			while (true) {
				uint64_t changeCounter = data->shardChangeCounter;
				bool epochEnd = false;
				bool hasPrivateData = false;
				bool firstMutation = true;
				bool dbgLastMessageWasProtocol = false;

				Reference<IReplayPeekCursor> cloneCursor1 = cloneCursor2->cloneNoMore();

				cloneCursor1->setProtocolVersion(data->logProtocol);

				for (; cloneCursor1->hasMessage(); cloneCursor1->nextMessage()) {
					ArenaReader& cloneReader = *cloneCursor1->reader();

					if (LogProtocolMessage::isNextIn(cloneReader)) {
						LogProtocolMessage lpm;
						cloneReader >> lpm;
						//TraceEvent(SevDebug, "SSReadingLPM", data->thisServerID).detail("Mutation", lpm);
						dbgLastMessageWasProtocol = true;
						cloneCursor1->setProtocolVersion(cloneReader.protocolVersion());
					} else if (cloneReader.protocolVersion().hasSpanContext() &&
					           SpanContextMessage::isNextIn(cloneReader)) {
						SpanContextMessage scm;
						cloneReader >> scm;
					} else if (cloneReader.protocolVersion().hasOTELSpanContext() &&
					           OTELSpanContextMessage::isNextIn(cloneReader)) {
						OTELSpanContextMessage scm;
						cloneReader >> scm;
					} else {
						MutationRef msg;
						cloneReader >> msg;
						if (!msg.validateChecksum()) {
							TraceEvent(SevError, "ValidateChecksumError", data->thisServerID)
							    .setMaxFieldLength(-1)
							    .setMaxEventLength(-1)
							    .detail("Mutation", msg);
							ASSERT(false);
						}
						// TraceEvent(SevDebug, "SSReadingLog", data->thisServerID).detail("Mutation", msg);
						if (data->acsValidator != nullptr) {
							data->acsValidator->incrementTotalMutations();
							if (isAccumulativeChecksumMutation(msg)) {
								data->acsValidator->incrementTotalAcsMutations();
							}
						}
						if (firstMutation && msg.param1.startsWith(systemKeys.end)) {
							hasPrivateData = true;
						}
						firstMutation = false;
						if (msg.param1 == lastEpochEndPrivateKey) {
							epochEnd = true;
							ASSERT(dbgLastMessageWasProtocol);
						}
						eager.addMutation(msg);
						dbgLastMessageWasProtocol = false;
					}
				}

				// Any fetchKeys which are ready to transition their shards to the adding,transferred state do so
				// now. If there is an epoch end we skip this step, to increase testability and to prevent inserting
				// a version in the middle of a rolled back version range.
				while (!hasPrivateData && !epochEnd && !data->readyFetchKeys.empty()) {
					auto fk = data->readyFetchKeys.back();
					data->readyFetchKeys.pop_back();
					fk.send(&fii);
					// fetchKeys() would put the data it fetched into the fii. The thread will not return back to
					// this actor until it was completed.
				}

				for (auto& c : fii.changes) {
					eager.addMutations(c.mutations);
				}

				co_await doEagerReads(data, &eager);
				if (data->shardChangeCounter == changeCounter) {
					break;
				}

				CODE_PROBE(
				    true,
				    "A fetchKeys completed while we were doing this, so eager might be outdated.  Read it again.");
				// SOMEDAY: Theoretically we could check the change counters of individual shards and retry the
				// reads only selectively
				eager = UpdateEagerReadInfo(enableClearRangeEagerReads);
				cloneCursor2 = cursor->cloneNoMore();
			}
			data->eagerReadsLatencyHistogram->sampleSeconds(now() - start);

			if (now() - start > 0.1) {
				TraceEvent("SSSlowTakeLock2", data->thisServerID)
				    .detailf("From", "%016llx", debug_lastLoadBalanceResultEndpointToken)
				    .detail("Duration", now() - start)
				    .detail("Version", data->version.get());
			}
			data->updateEagerReads = &eager;
			data->debug_inApplyUpdate = true;

			StorageUpdater updater(data->lastVersionWithData, data->restoredVersion);

			if (EXPENSIVE_VALIDATION)
				data->data().atLatest().validate();
			validate(data);

			bool injectedChanges = false;
			int changeNum = 0;
			int mutationBytes = 0;
			double beforeFetchKeysUpdates = now();
			for (; changeNum < fii.changes.size(); changeNum++) {
				int mutationNum = 0;
				VerUpdateRef* pUpdate = &fii.changes[changeNum];
				for (; mutationNum < pUpdate->mutations.size(); mutationNum++) {
					updater.applyMutation(data, pUpdate->mutations[mutationNum], pUpdate->version, true);
					mutationBytes += pUpdate->mutations[mutationNum].totalSize();
					// data->counters.mutationBytes or data->counters.mutations should not be updated because they
					// should have counted when the mutations arrive from cursor initially.
					injectedChanges = true;
					if (mutationBytes > SERVER_KNOBS->DESIRED_UPDATE_BYTES) {
						mutationBytes = 0;
						co_await delay(SERVER_KNOBS->UPDATE_DELAY);
					}
				}
			}
			data->fetchKeysPTreeUpdatesLatencyHistogram->sampleSeconds(now() - beforeFetchKeysUpdates);

			Version ver = invalidVersion;
			cloneCursor2->setProtocolVersion(data->logProtocol);
			SpanContext spanContext = SpanContext();
			double beforeTLogMsgsUpdates = now();
			for (; cloneCursor2->hasMessage(); cloneCursor2->nextMessage()) {
				if (mutationBytes > SERVER_KNOBS->DESIRED_UPDATE_BYTES) {
					mutationBytes = 0;
					// Instead of just yielding, leave time for the storage server to respond to reads
					co_await delay(SERVER_KNOBS->UPDATE_DELAY);
				}

				if (cloneCursor2->version().version > ver) {
					ASSERT(cloneCursor2->version().version > data->version.get());
				}

				auto& rd = *cloneCursor2->reader();

				if (cloneCursor2->version().version > ver && cloneCursor2->version().version > data->version.get()) {
					++data->counters.updateVersions;
					ver = cloneCursor2->version().version;
				}

				if (LogProtocolMessage::isNextIn(rd)) {
					LogProtocolMessage lpm;
					rd >> lpm;

					data->logProtocol = rd.protocolVersion();
					data->storage.changeLogProtocol(ver, data->logProtocol);
					cloneCursor2->setProtocolVersion(rd.protocolVersion());
					spanContext.traceID = UID();
				} else if (rd.protocolVersion().hasSpanContext() && SpanContextMessage::isNextIn(rd)) {
					CODE_PROBE(true, "storageserveractor converting SpanContextMessage into OTEL SpanContext");
					spanContext = readV6SpanContext(rd);
				} else if (rd.protocolVersion().hasOTELSpanContext() && OTELSpanContextMessage::isNextIn(rd)) {
					CODE_PROBE(true, "storageserveractor reading OTELSpanContextMessage");
					OTELSpanContextMessage scm;
					rd >> scm;
					spanContext = scm.spanContext;
				} else {
					MutationRef msg;
					rd >> msg;
					if (data->acsValidator != nullptr && msg.checksum.present() &&
					    msg.accumulativeChecksumIndex.present() && !isAccumulativeChecksumMutation(msg)) {
						// We have to check accumulative checksum when iterating through cloneCursor2,
						// where ss removal by tag assignment takes effect immediately
						data->acsValidator->addMutation(
						    msg, data->thisServerID, data->tag, data->version.get(), cloneCursor2->version().version);
					}

					Span span("SS:update"_loc, spanContext);

					// Drop non-private mutations if TSS fault injection is enabled in simulation, or if this is a TSS
					// in quarantine.
					if (g_network->isSimulated() && data->isTss() && !g_simulator->speedUpSimulation &&
					    fdbSimulationHasCapability(FDBSimulationCapability::StorageReplicaMutationDrop) &&
					    data->tssFaultInjectTime.present() && data->tssFaultInjectTime.get() < now() &&
					    (msg.type == MutationRef::SetValue || msg.type == MutationRef::ClearRange) &&
					    (msg.param1.size() < 2 || msg.param1[0] != 0xff || msg.param1[1] != 0xff) &&
					    deterministicRandom()->random01() < 0.05) {
						TraceEvent(SevWarnAlways, "TSSInjectDropMutation", data->thisServerID)
						    .detail("Mutation", msg)
						    .detail("Version", cloneCursor2->version().toString());
					} else if (data->isTSSInQuarantine() &&
					           (msg.param1.size() < 2 || msg.param1[0] != 0xff || msg.param1[1] != 0xff)) {
						TraceEvent("TSSQuarantineDropMutation", data->thisServerID)
						    .suppressFor(10.0)
						    .detail("Version", cloneCursor2->version().toString());
					} else if (ver != invalidVersion) { // This change belongs to a version < minVersion
						DEBUG_MUTATION("SSPeek", ver, msg, data->thisServerID);
						if (ver == data->initialClusterVersion) {
							//TraceEvent("SSPeekMutation", data->thisServerID).log();
							// The following trace event may produce a value with special characters
							TraceEvent("SSPeekMutation", data->thisServerID)
							    .detail("Mutation", msg)
							    .detail("Version", cloneCursor2->version().toString());
						}

						updater.applyMutation(data, msg, ver, false);
						mutationBytes += msg.totalSize();
						data->counters.mutationBytes += msg.totalSize();
						data->counters.logicalBytesInput += msg.expectedSize();
						++data->counters.mutations;
						switch (msg.type) {
						case MutationRef::SetValue:
							++data->counters.setMutations;
							break;
						case MutationRef::ClearRange:
							++data->counters.clearRangeMutations;
							break;
						case MutationRef::AddValue:
						case MutationRef::And:
						case MutationRef::AndV2:
						case MutationRef::AppendIfFits:
						case MutationRef::ByteMax:
						case MutationRef::ByteMin:
						case MutationRef::Max:
						case MutationRef::Min:
						case MutationRef::MinV2:
						case MutationRef::Or:
						case MutationRef::Xor:
						case MutationRef::CompareAndClear:
							++data->counters.atomicMutations;
							break;
						}
					} else {
						TraceEvent(SevError, "DiscardingPeekedData", data->thisServerID)
						    .detail("Mutation", msg)
						    .detail("Version", cloneCursor2->version().toString());
					}
				}
			}

			if (data->acsValidator != nullptr) {
				data->acsValidator->clearCache(data->thisServerID, data->tag, data->version.get());
			}

			data->tLogMsgsPTreeUpdatesLatencyHistogram->sampleSeconds(now() - beforeTLogMsgsUpdates);

			if (ver != invalidVersion) {
				data->lastVersionWithData = ver;
			}
			ver = cloneCursor2->version().version - 1;

			if (injectedChanges)
				data->lastVersionWithData = ver;

			data->updateEagerReads = nullptr;
			data->debug_inApplyUpdate = false;

			if (ver == invalidVersion && !fii.changes.empty()) {
				ver = updater.currentVersion;
			}

			if (ver != invalidVersion && ver > data->version.get()) {
				// TODO(alexmiller): Update to version tracking.
				// DEBUG_KEY_RANGE("SSUpdate", ver, KeyRangeRef());

				data->mutableData().createNewVersion(ver);
				if (data->otherError.isSet())
					data->otherError.getFuture().get();

				data->counters.fetchedVersions += (ver - data->version.get());
				++data->counters.fetchesFromLogs;
				Optional<UID> curSourceTLogID = cursor->getCurrentPeekLocation();

				if (curSourceTLogID != data->sourceTLogID) {
					data->sourceTLogID = curSourceTLogID;

					TraceEvent("StorageServerSourceTLogID", data->thisServerID)
					    .detail("SourceTLogID",
					            data->sourceTLogID.present() ? data->sourceTLogID.get().toString() : "unknown")
					    .trackLatest(data->storageServerSourceTLogIDEventHolder->trackingKey);
				}

				data->noRecentUpdates.set(false);
				data->lastUpdate = now();

				data->prevVersion = data->version.get();
				data->version.set(ver); // Triggers replies to waiting gets for new version(s)

				setDataVersion(data->thisServerID, data->version.get());
				if (data->otherError.isSet())
					data->otherError.getFuture().get();

				Version maxVersionsInMemory = (g_network->isSimulated() && g_simulator->speedUpSimulation)
				                                  ? std::max(5 * SERVER_KNOBS->VERSIONS_PER_SECOND,
				                                             SERVER_KNOBS->MAX_READ_TRANSACTION_LIFE_VERSIONS)
				                                  : SERVER_KNOBS->MAX_READ_TRANSACTION_LIFE_VERSIONS;
				for (int i = 0; i < data->recoveryVersionSkips.size(); i++) {
					maxVersionsInMemory += data->recoveryVersionSkips[i].second;
				}

				// Trigger updateStorage if necessary
				Version proposedOldestVersion =
				    std::max(data->version.get(), cursor->getMinKnownCommittedVersion()) - maxVersionsInMemory;
				if (data->primaryLocality == tagLocalitySpecial || data->tag.locality == data->primaryLocality) {
					proposedOldestVersion =
					    std::max(proposedOldestVersion, data->lastTLogVersion - maxVersionsInMemory);
				}
				proposedOldestVersion = std::min(proposedOldestVersion, data->version.get() - 1);
				proposedOldestVersion = std::max(proposedOldestVersion, data->oldestVersion.get());
				proposedOldestVersion = std::max(proposedOldestVersion, data->desiredOldestVersion.get());
				proposedOldestVersion = std::max(proposedOldestVersion, data->initialClusterVersion);

				DisabledTraceEvent("StorageServerUpdated", data->thisServerID)
				    .detail("Ver", ver)
				    .detail("DataVersion", data->version.get())
				    .detail("LastTLogVersion", data->lastTLogVersion)
				    .detail("NewOldest", data->oldestVersion.get())
				    .detail("DesiredOldest", data->desiredOldestVersion.get())
				    .detail("MinKCV", cursor->getMinKnownCommittedVersion())
				    .detail("MaxVersionInMemory", maxVersionsInMemory)
				    .detail("Proposed", proposedOldestVersion)
				    .detail("PrimaryLocality", data->primaryLocality)
				    .detail("Tag", data->tag.toString());

				while (!data->recoveryVersionSkips.empty() &&
				       proposedOldestVersion > data->recoveryVersionSkips.front().first) {
					data->recoveryVersionSkips.pop_front();
				}
				data->desiredOldestVersion.set(proposedOldestVersion);
			}

			validate(data);

			if ((data->lastTLogVersion - data->version.get()) < SERVER_KNOBS->STORAGE_RECOVERY_VERSION_LAG_LIMIT) {
				if (data->registerInterfaceAcceptingRequests.canBeSet()) {
					data->registerInterfaceAcceptingRequests.send(Void());
					ErrorOr<Void> e = co_await errorOr(data->interfaceRegistered);
					if (e.isError()) {
						TraceEvent(SevWarn, "StorageInterfaceRegistrationFailed", data->thisServerID)
						    .error(e.getError());
						throw e.getError();
					}
				}
			}

			data->logCursor->advanceTo(cloneCursor2->version());
			if (cursor->version().version >= data->lastTLogVersion) {
				if (data->behind) {
					TraceEvent("StorageServerNoLongerBehind", data->thisServerID)
					    .detail("CursorVersion", cursor->version().version)
					    .detail("TLogVersion", data->lastTLogVersion);
				}
				data->behind = false;
			}
			const double duration = g_network->timer() - updateStart;
			data->counters.updateLatencySample->addMeasurement(duration);

			co_return; // update will get called again ASAP
		} catch (Error& e) {
			err = e;
		}
		if (err.code() != error_code_worker_removed && err.code() != error_code_please_reboot) {
			TraceEvent(SevError, "SSUpdateError", data->thisServerID).error(err).backtrace();
		} else if (err.code() == error_code_please_reboot) {
			co_await data->durableInProgress;
		}
		throw err;
	}
}

Future<bool> createSstFileForCheckpointShardBytesSample(StorageServer* data,
                                                        CheckpointMetaData metaData,
                                                        std::string bytesSampleFile) {
	int failureCount = 0;
	std::unique_ptr<IRocksDBSstFileWriter> sstWriter;
	int64_t numGetRangeQueries{ 0 };
	int64_t numSampledKeys{ 0 };
	std::vector<KeyRange>::iterator metaDataRangesIter;
	Key readBegin;
	Key readEnd;
	bool anyFileCreated{ false };
	TraceEvent(SevDebug, "CheckpointbytesSampleBegin", data->thisServerID).detail("Checkpoint", metaData.toString());

	while (true) {
		{
			Error err;
			try {
				// Any failure leads to retry until retryCount reaches maximum
				// For each retry, cleanup the bytesSampleFile created in last time
				ASSERT(directoryExists(parentDirectory(bytesSampleFile)));
				if (fileExists(abspath(bytesSampleFile))) {
					deleteFile(abspath(bytesSampleFile));
				}
				anyFileCreated = false;
				sstWriter = newRocksDBSstFileWriter();
				// Null when built without RocksDB.
				if (sstWriter == nullptr) {
					break;
				}
				sstWriter->open(bytesSampleFile);
				ASSERT(!metaData.ranges.empty());
				std::sort(metaData.ranges.begin(), metaData.ranges.end(), [](KeyRange a, KeyRange b) {
					// Debug usage: make sure no overlapping between compared two ranges
					/* if (a.begin < b.begin) {
					    ASSERT(a.end <= b.begin);
					} else if (a.begin > b.begin) {
					    ASSERT(a.end >= b.begin);
					} else {
					    ASSERT(false);
					} */
					// metaData.ranges must be in ascending order
					// sstWriter requires written keys to be in ascending order
					return a.begin < b.begin;
				});

				numGetRangeQueries = 0;
				numSampledKeys = 0;
				metaDataRangesIter = metaData.ranges.begin();
				while (metaDataRangesIter != metaData.ranges.end()) {
					KeyRange range = *metaDataRangesIter;
					readBegin = range.begin.withPrefix(persistByteSampleKeys.begin);
					readEnd = range.end.withPrefix(persistByteSampleKeys.begin);
					while (true) {
						try {
							RangeResult readResult =
							    co_await data->storage.readRange(KeyRangeRef(readBegin, readEnd),
							                                     SERVER_KNOBS->STORAGE_LIMIT_BYTES,
							                                     SERVER_KNOBS->STORAGE_LIMIT_BYTES);
							numGetRangeQueries++;
							for (int i = 0; i < readResult.size(); i++) {
								ASSERT(!readResult[i].key.empty() && !readResult[i].value.empty());
								int64_t size = BinaryReader::fromStringRef<int64_t>(readResult[i].value, Unversioned());
								KeyRef key = readResult[i].key.removePrefix(persistByteSampleKeys.begin);
								TraceEvent(SevDebug, "CheckpointbytesSampleKey", data->thisServerID)
								    // .setMaxFieldLength(10000)
								    .detail("Checkpoint", metaData.toString())
								    .detail("SampleKey", key)
								    .detail("Size", size);
								sstWriter->write(readResult[i].key, readResult[i].value);
								numSampledKeys++;
							}
							if (readResult.more) {
								readBegin = readResult.getReadThrough();
								ASSERT(readBegin <= readEnd);
							} else {
								break; // finish for current metaDataRangesIter
							}
						} catch (Error& e) {
							if (failureCount < SERVER_KNOBS->ROCKSDB_CREATE_BYTES_SAMPLE_FILE_RETRY_MAX) {
								throw retry(); // retry from sketch
							} else {
								throw e;
							}
						}
					}
					metaDataRangesIter++;
				}
				anyFileCreated = sstWriter->finish();
				ASSERT((numSampledKeys > 0 && anyFileCreated) || (numSampledKeys == 0 && !anyFileCreated));
				TraceEvent(SevDebug, "DumpCheckPointMetaData", data->thisServerID)
				    .detail("NumSampledKeys", numSampledKeys)
				    .detail("NumGetRangeQueries", numGetRangeQueries)
				    .detail("CheckpointID", metaData.checkpointID.toString())
				    .detail("BytesSampleTempFile", anyFileCreated ? bytesSampleFile : "noFileCreated");
				break;

			} catch (Error& e) {
				err = e;
			}
			if (err.code() == error_code_retry) {
				co_await delay(0.5);
				failureCount++;
				continue;
			} else {
				TraceEvent(SevDebug, "StorageCreateCheckpointMetaDataSstFileDumpedFailure", data->thisServerID)
				    .detail("PendingCheckpoint", metaData.toString())
				    .detail("Error", err.name());
				throw err;
			}
		}
	}

	co_return anyFileCreated;
}

Future<Void> createCheckpoint(StorageServer* data, CheckpointMetaData metaData) {
	TraceEvent(SevDebug, "SSCreateCheckpoint", data->thisServerID).detail("CheckpointMeta", metaData.toString());
	ASSERT(std::find(metaData.src.begin(), metaData.src.end(), data->thisServerID) != metaData.src.end() &&
	       !metaData.ranges.empty());
	std::string checkpointDir = serverCheckpointDir(data->checkpointFolder, metaData.checkpointID);
	std::string bytesSampleFile = abspath(joinPath(checkpointDir, checkpointBytesSampleFileName));
	std::string bytesSampleTempDir = data->folder + checkpointBytesSampleTempFolder;
	std::string bytesSampleTempFile =
	    bytesSampleTempDir + "/" + metaData.checkpointID.toString() + "_" + checkpointBytesSampleFileName;
	const CheckpointRequest req(metaData.version,
	                            metaData.ranges,
	                            static_cast<CheckpointFormat>(metaData.format),
	                            metaData.checkpointID,
	                            checkpointDir);
	CheckpointMetaData checkpointResult;
	bool sampleByteSstFileCreated{ false };
	std::vector<Future<Void>> createCheckpointActors;

	try {
		// Create checkpoint
		createCheckpointActors.push_back(store(checkpointResult, data->storage.checkpoint(req)));
		// Dump the checkpoint meta data to the sst file of metadata.
		if (!directoryExists(abspath(bytesSampleTempDir))) {
			platform::createDirectory(abspath(bytesSampleTempDir));
		}
		createCheckpointActors.push_back(store(
		    sampleByteSstFileCreated, createSstFileForCheckpointShardBytesSample(data, metaData, bytesSampleTempFile)));
		co_await waitForAll(createCheckpointActors);
		// Move sst file to the checkpoint folder
		if (sampleByteSstFileCreated) {
			ASSERT(directoryExists(abspath(checkpointDir)));
			ASSERT(!fileExists(abspath(bytesSampleFile)));
			ASSERT(fileExists(abspath(bytesSampleTempFile)));
			renameFile(abspath(bytesSampleTempFile), abspath(bytesSampleFile));
		}
		checkpointResult.bytesSampleFile = sampleByteSstFileCreated ? bytesSampleFile : Optional<std::string>();
		ASSERT(checkpointResult.src.empty() && checkpointResult.getState() == CheckpointMetaData::Complete);
		checkpointResult.src.push_back(data->thisServerID);
		checkpointResult.actionId = metaData.actionId;
		checkpointResult.dir = checkpointDir;
		data->checkpoints[checkpointResult.checkpointID] = checkpointResult;

		TraceEvent("StorageCreatedCheckpoint", data->thisServerID)
		    .detail("Checkpoint", checkpointResult.toString())
		    .detail("BytesSampleFile", sampleByteSstFileCreated ? bytesSampleFile : "noFileCreated");
	} catch (Error& e) {
		if (e.code() == error_code_actor_cancelled) {
			throw;
		}
		// If checkpoint creation fails, the failure is persisted.
		checkpointResult = metaData;
		checkpointResult.setState(CheckpointMetaData::Fail);
		TraceEvent("StorageCreateCheckpointFailure", data->thisServerID)
		    .detail("PendingCheckpoint", checkpointResult.toString());
	}

	// Persist the checkpoint meta data.
	try {
		Key pendingCheckpointKey(persistPendingCheckpointKeys.begin.toString() +
		                         checkpointResult.checkpointID.toString());
		Key persistCheckpointKey(persistCheckpointKeys.begin.toString() + checkpointResult.checkpointID.toString());
		data->storage.clearRange(singleKeyRange(pendingCheckpointKey));
		data->storage.writeKeyValue(KeyValueRef(persistCheckpointKey, checkpointValue(checkpointResult)));
		co_await data->storage.commit();
		TraceEvent("StorageCreateCheckpointPersisted", data->thisServerID)
		    .detail("Checkpoint", checkpointResult.toString());
	} catch (Error& e) {
		if (e.code() == error_code_actor_cancelled) {
			throw;
		}
		// If the checkpoint meta data is not persisted successfully, remove the checkpoint.
		TraceEvent(SevWarn, "StorageCreateCheckpointPersistFailure", data->thisServerID)
		    .errorUnsuppressed(e)
		    .detail("Checkpoint", checkpointResult.toString());
		data->checkpoints[checkpointResult.checkpointID].setState(CheckpointMetaData::Deleting);
		data->actors.add(deleteCheckpointQ(data, metaData.version, checkpointResult));
	}
}

struct UpdateStorageCommitStats {
	double beforeStorageUpdates;
	double beforeStorageCommit;
	double whenCommit;
	double duration;
	double commitDuration;
	double incompleteCommitDuration;
	uint64_t mutationBytes;
	uint64_t fetchKeyBytes;
	int64_t seqId;
	int64_t clearRangesLeft;

	UpdateStorageCommitStats()
	  : seqId(0), whenCommit(0), beforeStorageUpdates(0), beforeStorageCommit(0), duration(0), commitDuration(0),
	    incompleteCommitDuration(0), mutationBytes(0), fetchKeyBytes(0), clearRangesLeft(0) {}

	void log(UID ssid, std::string reason) const {
		TraceEvent(SevInfo, "UpdateStorageCommitStats", ssid)
		    .detail("LogReason", reason)
		    .detail("SequenceID", seqId)
		    .detail("IncompleteCommitDuration", incompleteCommitDuration)
		    .detail("CommitDuration", commitDuration)
		    .detail("Duration", duration)
		    .detail("BeforeStorageUpdates", beforeStorageUpdates)
		    .detail("BeforeStorageCommit", beforeStorageCommit)
		    .detail("WhenCommit", whenCommit)
		    .detail("MutationBytes", mutationBytes)
		    .detail("FetchKeyBytes", fetchKeyBytes)
		    .detail("ClearRangesLeft", clearRangesLeft);
	}
};

Future<Void> updateStorage(StorageServer* data) {
	UnlimitedCommitBytes unlimitedCommitBytes = UnlimitedCommitBytes::False;
	Future<Void> durableDelay = Void();
	std::deque<UpdateStorageCommitStats> recentCommitStats;

	while (true) {
		while (recentCommitStats.size() > SERVER_KNOBS->LOGGING_RECENT_STORAGE_COMMIT_SIZE) {
			recentCommitStats.pop_front();
		}
		recentCommitStats.push_back(UpdateStorageCommitStats());
		unlimitedCommitBytes = UnlimitedCommitBytes::False;
		ASSERT(data->durableVersion.get() == data->storageVersion());
		if (g_network->isSimulated()) {
			double endTime =
			    g_simulator->checkDisabled(format("%s/updateStorage", data->thisServerID.toString().c_str()));
			if (endTime > now()) {
				co_await delay(endTime - now(), TaskPriority::UpdateStorage);
			}
		}

		// If the fetch keys budget is not used up then we have already waited for the storage commit delay so
		// wait for either a new mutation version or the budget to be used up.
		// Otherwise, don't wait at all.
		if (!data->fetchKeysBudgetUsed.get()) {
			co_await (data->desiredOldestVersion.whenAtLeast(data->storageVersion() + 1) ||
			          data->fetchKeysBudgetUsed.onChange());
		}

		// Yield to TaskPriority::UpdateStorage in case more mutations have arrived but were not processed yet.
		// If the fetch keys budget has already been used up, then we likely arrived here without waiting the
		// full post storage commit delay, so this will allow the update actor to process some mutations
		// before we proceed.
		co_await delay(0, TaskPriority::UpdateStorage);

		Promise<Void> durableInProgress;
		data->durableInProgress = durableInProgress.getFuture();

		Version startOldestVersion = data->storageVersion();
		Version newOldestVersion = data->storageVersion();
		Version desiredVersion = data->desiredOldestVersion.get();
		int64_t bytesLeft = SERVER_KNOBS->STORAGE_COMMIT_BYTES;
		int64_t clearRangesLeft = (data->storage.getKeyValueStoreType() == KeyValueStoreType::SSD_ROCKSDB_V1 ||
		                           data->storage.getKeyValueStoreType() == KeyValueStoreType::SSD_SHARDED_ROCKSDB)
		                              ? (SERVER_KNOBS->ROCKSDB_CLEARRANGES_LIMIT_PER_COMMIT > 0
		                                     ? SERVER_KNOBS->ROCKSDB_CLEARRANGES_LIMIT_PER_COMMIT
		                                     : INT_MAX)
		                              : INT_MAX;

		// Clean up stale checkpoint requests, this is not supposed to happen, since checkpoints are cleaned up on
		// failures. This is kept as a safeguard.
		while (!data->pendingCheckpoints.empty() && data->pendingCheckpoints.begin()->first <= startOldestVersion) {
			for (int idx = 0; idx < data->pendingCheckpoints.begin()->second.size(); ++idx) {
				auto& metaData = data->pendingCheckpoints.begin()->second[idx];
				data->actors.add(deleteCheckpointQ(data, startOldestVersion, metaData));
				TraceEvent(SevWarnAlways, "StorageStaleCheckpointRequest", data->thisServerID)
				    .detail("PendingCheckpoint", metaData.toString())
				    .detail("DurableVersion", startOldestVersion);
			}
			data->pendingCheckpoints.erase(data->pendingCheckpoints.begin());
		}

		// Create checkpoint if the pending request version is within (startOldestVersion, desiredVersion].
		// Versions newer than the checkpoint version won't be committed before the checkpoint is created.
		bool requireCheckpoint = false;
		if (!data->pendingCheckpoints.empty()) {
			const Version cVer = data->pendingCheckpoints.begin()->first;
			if (cVer <= desiredVersion) {
				TraceEvent(SevDebug, "CheckpointVersionSatisfied", data->thisServerID)
				    .detail("DesiredVersion", desiredVersion)
				    .detail("DurableVersion", data->durableVersion.get())
				    .detail("CheckPointVersion", cVer);
				desiredVersion = cVer;
				requireCheckpoint = true;
			}
		}

		bool removeKVSRanges = false;
		if (!data->pendingRemoveRanges.empty()) {
			const Version aVer = data->pendingRemoveRanges.begin()->first;
			if (aVer <= desiredVersion) {
				TraceEvent(SevDebug, "RemoveRangeVersionSatisfied", data->thisServerID)
				    .detail("DesiredVersion", desiredVersion)
				    .detail("DurableVersion", data->durableVersion.get())
				    .detail("RemoveRangeVersion", aVer);
				desiredVersion = aVer;
				removeKVSRanges = true;
			}
		}

		bool addedRanges = false;
		if (!data->pendingAddRanges.empty()) {
			const Version aVer = data->pendingAddRanges.begin()->first;
			if (aVer <= desiredVersion) {
				TraceEvent(SevDebug, "AddRangeVersionSatisfied", data->thisServerID)
				    .detail("DesiredVersion", desiredVersion)
				    .detail("DurableVersion", data->durableVersion.get())
				    .detail("AddRangeVersion", aVer);
				desiredVersion = aVer;
				ASSERT(!data->pendingAddRanges.begin()->second.empty());
				TraceEvent(SevVerbose, "SSAddKVSRangeBegin", data->thisServerID)
				    .detail("Version", data->pendingAddRanges.begin()->first)
				    .detail("DurableVersion", data->durableVersion.get())
				    .detail("NewRanges", describe(data->pendingAddRanges.begin()->second));
				std::vector<Future<Void>> fAddRanges;
				for (const auto& shard : data->pendingAddRanges.begin()->second) {
					TraceEvent(SevInfo, "SSAddKVSRange", data->thisServerID)
					    .detail("Range", shard.range)
					    .detail("PhysicalShardID", shard.shardId);
					fAddRanges.push_back(data->storage.addRange(shard.range, shard.shardId));
				}
				co_await waitForAll(fAddRanges);
				TraceEvent(SevVerbose, "SSAddKVSRangeEnd", data->thisServerID)
				    .detail("Version", data->pendingAddRanges.begin()->first)
				    .detail("DurableVersion", data->durableVersion.get());
				addedRanges = true;
				// Remove commit byte limit to make sure the private mutaiton(s) associated with the
				// `addRange` are committed.
				unlimitedCommitBytes = UnlimitedCommitBytes::True;
			}
		}

		// When unlimitedCommitBytes is set to true, clearRangesLeft will be ignored.
		// Make sure unlimitedCommitBytes is set to True only when storage engine is sharded rocksdb.
		ASSERT(data->shardAware || unlimitedCommitBytes == UnlimitedCommitBytes::False);

		// Write mutations to storage until we reach the desiredVersion or have written too much (bytesleft)
		// or until we reach clearRanges limit, in case of rocksdb.
		double beforeStorageUpdates = now();
		while (true) {
			bool done = data->storage.makeVersionMutationsDurable(newOldestVersion,
			                                                      desiredVersion,
			                                                      bytesLeft,
			                                                      unlimitedCommitBytes,
			                                                      clearRangesLeft,
			                                                      data->thisServerID,
			                                                      data->storage.getKeyValueStoreType() ==
			                                                          KeyValueStoreType::SSD_ROCKSDB_V1);
			// We want to forget things from these data structures atomically with changing oldestVersion (and
			// "before", since oldestVersion.set() may trigger waiting actors) forgetVersionsBeforeAsync visibly
			// forgets immediately (without waiting) but asynchronously frees memory.
			Future<Void> finishedForgetting =
			    data->mutableData().forgetVersionsBeforeAsync(newOldestVersion, TaskPriority::UpdateStorage);
			data->oldestVersion.set(newOldestVersion);
			co_await finishedForgetting;
			co_await yield(TaskPriority::UpdateStorage);
			if (done)
				break;
		}

		recentCommitStats.back().mutationBytes = SERVER_KNOBS->STORAGE_COMMIT_BYTES - bytesLeft;
		recentCommitStats.back().clearRangesLeft = clearRangesLeft;
		recentCommitStats.back().beforeStorageUpdates = beforeStorageUpdates;

		// Allow data fetch to use an additional bytesLeft but don't penalize fetch budget if bytesLeft is negative
		if (SERVER_KNOBS->STORAGE_FETCH_KEYS_USE_COMMIT_BUDGET && bytesLeft > 0 && clearRangesLeft > 0) {
			data->fetchKeysBytesBudget += bytesLeft;
			data->fetchKeysBudgetUsed.set(data->fetchKeysBytesBudget <= 0);

			// Dependng on how negative the fetchKeys budget was it could still be used up
			if (!data->fetchKeysBudgetUsed.get()) {
				co_await (durableDelay || data->fetchKeysBudgetUsed.onChange());
			}
		}

		if (removeKVSRanges) {
			TraceEvent(SevDebug, "RemoveKVSRangesVersionDurable", data->thisServerID)
			    .detail("NewDurableVersion", newOldestVersion)
			    .detail("DesiredVersion", desiredVersion)
			    .detail("OldestRemoveKVSRangesVersion", data->pendingRemoveRanges.begin()->first);
			ASSERT(newOldestVersion <= data->pendingRemoveRanges.begin()->first);
			if (newOldestVersion == data->pendingRemoveRanges.begin()->first) {
				for (const auto& range : data->pendingRemoveRanges.begin()->second) {
					data->storage.persistRangeMapping(range, false);
				}
			}
		}

		if (addedRanges) {
			TraceEvent(SevVerbose, "SSAddKVSRangeMetaData", data->thisServerID)
			    .detail("NewDurableVersion", newOldestVersion)
			    .detail("DesiredVersion", desiredVersion)
			    .detail("OldestRemoveKVSRangesVersion", data->pendingAddRanges.begin()->first);
			ASSERT(newOldestVersion == data->pendingAddRanges.begin()->first);
			ASSERT(newOldestVersion == desiredVersion);
			for (const auto& shard : data->pendingAddRanges.begin()->second) {
				data->storage.persistRangeMapping(shard.range, true);
			}
			data->pendingAddRanges.erase(data->pendingAddRanges.begin());
		}

		// Handle MoveInShard::MoveInUpdates.
		TraceEvent(SevVerbose, "MoveInUpdatesPrePersist", data->thisServerID)
		    .detail("NewOldestVersion", newOldestVersion)
		    .detail("StartOldestVersion", startOldestVersion);
		for (const auto& [_, moveInShard] : data->moveInShards) {
			const auto& queue = moveInShard->updates->getUpdatesQueue();
			for (auto it = queue.begin(); it != queue.end(); ++it) {
				if (it->version > newOldestVersion) {
					break;
				}
				if (it->version > startOldestVersion) {
					TraceEvent(SevDebug, "MoveInUpdatesPersist", moveInShard->id())
					    .detail("MoveInShard", moveInShard->toString())
					    .detail("Version", it->version)
					    .detail("Mutations", it->mutations.size());
					data->storage.writeKeyValue(
					    KeyValueRef(persistUpdatesKey(moveInShard->id(), it->version),
					                BinaryWriter::toValue<VerUpdateRef>(*it, IncludeVersion())));
				}
			}
		}

		// Set the new durable version as part of the outstanding change set, before commit
		if (startOldestVersion != newOldestVersion)
			data->storage.makeVersionDurable(newOldestVersion);
		data->storageUpdatesDurableLatencyHistogram->sampleSeconds(now() - beforeStorageUpdates);
		data->fetchKeysHistograms.bytesPerCommit->sample(data->fetchKeysTotalCommitBytes);
		recentCommitStats.back().fetchKeyBytes = data->fetchKeysTotalCommitBytes;
		data->fetchKeysTotalCommitBytes = 0;

		debug_advanceMaxCommittedVersion(data->thisServerID, newOldestVersion);
		double beforeStorageCommit = now();
		recentCommitStats.back().beforeStorageCommit = beforeStorageCommit;
		co_await data->storage.canCommit();
		Future<Void> durable = data->storage.commit();
		++data->counters.kvCommits;
		recentCommitStats.back().seqId = data->counters.kvCommits.getValue();

		// Batch only while both budgets have capacity; otherwise keep draining pending mutations.
		durableDelay = (bytesLeft > 0 && clearRangesLeft > 0)
		                   ? delay(SERVER_KNOBS->STORAGE_COMMIT_INTERVAL, TaskPriority::UpdateStorage)
		                   : Void();

		recentCommitStats.back().whenCommit = now();
		try {
			while (true) {
				if ((co_await timeout(ioTimeoutError(durable, SERVER_KNOBS->MAX_STORAGE_COMMIT_TIME, "StorageCommit"),
				                      60.0))
				        .present()) {
					break;
				}

				TraceEvent(SevWarn, "CommitTooLong", data->thisServerID)
				    .detail("FetchBytes", data->fetchKeysTotalCommitBytes)
				    .detail("CommitBytes", SERVER_KNOBS->STORAGE_COMMIT_BYTES - bytesLeft)
				    .detail("ClearRangesLeft", clearRangesLeft);

				if (data->storage.getKeyValueStoreType() == KeyValueStoreType::SSD_SHARDED_ROCKSDB &&
				    SERVER_KNOBS->LOGGING_ROCKSDB_BG_WORK_WHEN_IO_TIMEOUT) {
					data->storage.logRecentRocksDBBackgroundWorkStats(data->thisServerID, "CommitTooLong");
				}
			}
		} catch (Error& e) {
			if (e.code() == error_code_io_timeout) {
				if (SERVER_KNOBS->LOGGING_STORAGE_COMMIT_WHEN_IO_TIMEOUT) {
					recentCommitStats.back().incompleteCommitDuration = now() - recentCommitStats.back().whenCommit;
					for (const auto& commitStats : recentCommitStats) {
						commitStats.log(data->thisServerID, "I/O timeout error");
					}
				}
				if (data->storage.getKeyValueStoreType() == KeyValueStoreType::SSD_SHARDED_ROCKSDB &&
				    SERVER_KNOBS->LOGGING_ROCKSDB_BG_WORK_WHEN_IO_TIMEOUT) {
					data->storage.logRecentRocksDBBackgroundWorkStats(data->thisServerID, "I/O timeout error");
				}
			}
			throw e;
		}
		recentCommitStats.back().commitDuration = now() - recentCommitStats.back().whenCommit;
		recentCommitStats.back().duration = now() - beforeStorageCommit;

		if (SERVER_KNOBS->LOGGING_COMPLETE_STORAGE_COMMIT_PROBABILITY > 0 &&
		    deterministicRandom()->random01() < SERVER_KNOBS->LOGGING_COMPLETE_STORAGE_COMMIT_PROBABILITY) {
			recentCommitStats.back().log(data->thisServerID, "normal");
		}
		if (data->storage.getKeyValueStoreType() == KeyValueStoreType::SSD_SHARDED_ROCKSDB &&
		    SERVER_KNOBS->LOGGING_ROCKSDB_BG_WORK_PROBABILITY > 0 &&
		    deterministicRandom()->random01() < SERVER_KNOBS->LOGGING_ROCKSDB_BG_WORK_PROBABILITY) {
			data->storage.logRecentRocksDBBackgroundWorkStats(data->thisServerID, "normal");
		}

		data->storageCommitLatencyHistogram->sampleSeconds(now() - beforeStorageCommit);

		debug_advanceMinCommittedVersion(data->thisServerID, data->storageMinRecoverVersion);

		if (removeKVSRanges) {
			TraceEvent(SevDebug, "RemoveKVSRangesComitted", data->thisServerID)
			    .detail("NewDurableVersion", newOldestVersion)
			    .detail("DesiredVersion", desiredVersion)
			    .detail("OldestRemoveKVSRangesVersion", data->pendingRemoveRanges.begin()->first);
			ASSERT(newOldestVersion <= data->pendingRemoveRanges.begin()->first);
			if (newOldestVersion == data->pendingRemoveRanges.begin()->first) {
				for (const auto& range : data->pendingRemoveRanges.begin()->second) {
					data->storage.removeRange(range);
				}
				data->pendingRemoveRanges.erase(data->pendingRemoveRanges.begin());
			}
			removeKVSRanges = false;
		}

		if (requireCheckpoint) {
			// `pendingCheckpoints` is a queue of checkpoint requests ordered by their versions, and
			// `newOldestVersion` is chosen such that it is no larger than the smallest pending checkpoint
			// version. When the exact desired checkpoint version is committed, updateStorage() is blocked
			// and a checkpoint will be created at that version from the underlying storage engine.
			// Note a pending checkpoint is only dequeued after the corresponding checkpoint is created
			// successfully.
			TraceEvent(SevDebug, "CheckpointVersionDurable", data->thisServerID)
			    .detail("NewDurableVersion", newOldestVersion)
			    .detail("DesiredVersion", desiredVersion)
			    .detail("SmallestCheckPointVersion", data->pendingCheckpoints.begin()->first);
			// newOldestVersion could be smaller than the desired version due to byte limit.
			ASSERT(newOldestVersion <= data->pendingCheckpoints.begin()->first);
			if (newOldestVersion == data->pendingCheckpoints.begin()->first) {
				std::vector<Future<Void>> createCheckpoints;
				// TODO: Combine these checkpoints if necessary.
				for (int idx = 0; idx < data->pendingCheckpoints.begin()->second.size(); ++idx) {
					createCheckpoints.push_back(createCheckpoint(data, data->pendingCheckpoints.begin()->second[idx]));
				}
				co_await waitForAll(createCheckpoints);
				// Erase the pending checkpoint after the checkpoint has been created successfully.
				ASSERT(newOldestVersion == data->pendingCheckpoints.begin()->first);
				data->pendingCheckpoints.erase(data->pendingCheckpoints.begin());
			}
			requireCheckpoint = false;
		}

		if (newOldestVersion > data->rebootAfterDurableVersion) {
			TraceEvent("RebootWhenDurableTriggered", data->thisServerID)
			    .detail("NewOldestVersion", newOldestVersion)
			    .detail("RebootAfterDurableVersion", data->rebootAfterDurableVersion);
			CODE_PROBE(true, "SS rebooting after durable");
			// To avoid brokenPromise error, which is caused by the sender of the durableInProgress (i.e., this
			// process) never sets durableInProgress, we should set durableInProgress before send the
			// please_reboot() error. Otherwise, in the race situation when storage server receives both reboot and
			// brokenPromise of durableInProgress, the worker of the storage server will die.
			// We will eventually end up with no worker for storage server role.
			// The data distributor's buildTeam() will get stuck in building a team
			durableInProgress.sendError(please_reboot());
			throw please_reboot();
		}

		durableInProgress.send(Void());
		co_await delay(0, TaskPriority::UpdateStorage); // Setting durableInProgess could cause the storage server to
		                                                // shut down, so delay to check for cancellation

		// Taking and releasing the durableVersionLock ensures that no eager reads both begin before the commit was
		// effective and are applied after we change the durable version. Also ensure that we have to lock while
		// calling changeDurableVersion, because otherwise the latest version of mutableData might be partially
		// loaded.
		double beforeSSDurableVersionUpdate = now();
		co_await data->durableVersionLock.take();
		data->popVersion(data->storageMinRecoverVersion + 1);

		while (!changeDurableVersion(data, newOldestVersion)) {
			if (g_network->check_yield(TaskPriority::UpdateStorage)) {
				data->durableVersionLock.release();
				co_await delay(0, TaskPriority::UpdateStorage);
				co_await data->durableVersionLock.take();
			}
		}

		data->durableVersionLock.release();
		data->ssDurableVersionUpdateLatencyHistogram->sampleSeconds(now() - beforeSSDurableVersionUpdate);

		//TraceEvent("StorageServerDurable", data->thisServerID).detail("Version", newOldestVersion);
		if (data->shardAware) {
			data->fetchKeysBytesBudget = SERVER_KNOBS->STORAGE_ROCKSDB_FETCH_BYTES;
		} else {
			data->fetchKeysBytesBudget = SERVER_KNOBS->STORAGE_FETCH_BYTES;
		}

		data->fetchKeysBudgetUsed.set(false);
		if (!data->fetchKeysBudgetUsed.get()) {
			co_await (durableDelay || data->fetchKeysBudgetUsed.onChange());
		}

		data->fetchKeysLimiter.settle();
	}
}

#ifndef __INTEL_COMPILER
#pragma endregion
#endif

////////////////////////////////// StorageServerDisk ///////////////////////////////////////
#ifndef __INTEL_COMPILER
#pragma region StorageServerDisk
#endif

void StorageServerDisk::makeNewStorageServerDurable(const bool shardAware) {
	if (shardAware) {
		storage->set(persistShardAwareFormat);
	} else {
		storage->set(persistFormat);
	}
	storage->set(KeyValueRef(persistID, BinaryWriter::toValue(data->thisServerID, Unversioned())));
	if (data->tssPairID.present()) {
		storage->set(KeyValueRef(persistTssPairID, BinaryWriter::toValue(data->tssPairID.get(), Unversioned())));
	}
	storage->set(KeyValueRef(persistVersion, BinaryWriter::toValue(data->version.get(), Unversioned())));

	if (shardAware) {
		storage->set(KeyValueRef(persistStorageServerShardKeys.begin.toString(),
		                         ObjectWriter::toValue(StorageServerShard::notAssigned(allKeys, 0), IncludeVersion())));
	} else {
		storage->set(KeyValueRef(persistShardAssignedKeys.begin.toString(), "0"_sr));
		storage->set(KeyValueRef(persistShardAvailableKeys.begin.toString(), "0"_sr));
		storage->set(
		    KeyValueRef(persistBulkLoadTaskKeys.begin.toString(), ssBulkLoadMetadataValue(SSBulkLoadMetadata())));
	}
}

void setAvailableStatus(StorageServer* self, KeyRangeRef keys, bool available) {
	// ASSERT( self->debug_inApplyUpdate );
	ASSERT(!keys.empty());

	Version logV = self->data().getLatestVersion();
	auto& mLV = self->addVersionToMutationLog(logV);

	KeyRange availableKeys = KeyRangeRef(persistShardAvailableKeys.begin.toString() + keys.begin.toString(),
	                                     persistShardAvailableKeys.begin.toString() + keys.end.toString());
	//TraceEvent("SetAvailableStatus", self->thisServerID).detail("Version", mLV.version).detail("RangeBegin", availableKeys.begin).detail("RangeEnd", availableKeys.end);

	self->addMutationToMutationLog(mLV, MutationRef(MutationRef::ClearRange, availableKeys.begin, availableKeys.end));
	++self->counters.kvSystemClearRanges;
	self->addMutationToMutationLog(
	    mLV, MutationRef(MutationRef::SetValue, availableKeys.begin, available ? "1"_sr : "0"_sr));
	if (keys.end != allKeys.end) {
		bool endAvailable = self->shards.rangeContaining(keys.end)->value()->isReadWritePending();
		self->addMutationToMutationLog(
		    mLV, MutationRef(MutationRef::SetValue, availableKeys.end, endAvailable ? "1"_sr : "0"_sr));
	}

	if (buggify()) {
		self->maybeInjectTargetedRestart(logV);
	}
}

void updateStorageShard(StorageServer* data, StorageServerShard shard) {
	StorageServerShard::ShardState shardState = shard.getShardState();
	// Added to evaluate the invariant: Only the following four state can be seen in the storage shard metadata.
	ASSERT_WE_THINK(shardState == StorageServerShard::NotAssigned || shardState == StorageServerShard::Adding ||
	                shardState == StorageServerShard::MovingIn || shardState == StorageServerShard::ReadWrite);
	auto& mLV = data->addVersionToMutationLog(data->data().getLatestVersion());

	KeyRange shardKeys = KeyRangeRef(persistStorageServerShardKeys.begin.toString() + shard.range.begin.toString(),
	                                 persistStorageServerShardKeys.begin.toString() + shard.range.end.toString());
	TraceEvent(SevVerbose, "UpdateStorageServerShard", data->thisServerID)
	    .detail("Version", mLV.version)
	    .detail("Shard", shard.toString())
	    .detail("ShardKey", shardKeys.begin);

	data->addMutationToMutationLog(mLV, MutationRef(MutationRef::ClearRange, shardKeys.begin, shardKeys.end));
	++data->counters.kvSystemClearRanges;
	data->addMutationToMutationLog(
	    mLV, MutationRef(MutationRef::SetValue, shardKeys.begin, ObjectWriter::toValue(shard, IncludeVersion())));
	if (shard.range.end != allKeys.end) {
		StorageServerShard endShard = data->shards.rangeContaining(shard.range.end)->value()->toStorageServerShard();
		if (endShard.getShardState() == StorageServerShard::ReadWritePending) {
			endShard.setShardState(StorageServerShard::ReadWrite);
		}
		TraceEvent(SevVerbose, "UpdateStorageServerShardEndShard", data->thisServerID)
		    .detail("Version", mLV.version)
		    .detail("Shard", endShard.toString())
		    .detail("ShardKey", shardKeys.end);
		data->addMutationToMutationLog(
		    mLV, MutationRef(MutationRef::SetValue, shardKeys.end, ObjectWriter::toValue(endShard, IncludeVersion())));
	}
}

void setAssignedStatus(StorageServer* self, KeyRangeRef keys, bool nowAssigned) {
	ASSERT(!keys.empty());
	Version logV = self->data().getLatestVersion();
	auto& mLV = self->addVersionToMutationLog(logV);
	KeyRange assignedKeys = KeyRangeRef(persistShardAssignedKeys.begin.toString() + keys.begin.toString(),
	                                    persistShardAssignedKeys.begin.toString() + keys.end.toString());
	//TraceEvent("SetAssignedStatus", self->thisServerID).detail("Version", mLV.version).detail("RangeBegin", assignedKeys.begin).detail("RangeEnd", assignedKeys.end);
	self->addMutationToMutationLog(mLV, MutationRef(MutationRef::ClearRange, assignedKeys.begin, assignedKeys.end));
	++self->counters.kvSystemClearRanges;
	self->addMutationToMutationLog(
	    mLV, MutationRef(MutationRef::SetValue, assignedKeys.begin, nowAssigned ? "1"_sr : "0"_sr));
	if (keys.end != allKeys.end) {
		bool endAssigned = self->shards.rangeContaining(keys.end)->value()->assigned();
		self->addMutationToMutationLog(
		    mLV, MutationRef(MutationRef::SetValue, assignedKeys.end, endAssigned ? "1"_sr : "0"_sr));
	}

	if (buggify()) {
		self->maybeInjectTargetedRestart(logV);
	}
}

void setRangeBasedBulkLoadStatus(StorageServer* self, KeyRangeRef keys, const SSBulkLoadMetadata& ssBulkLoadMetadata) {
	ASSERT(!keys.empty());
	Version logV = self->data().getLatestVersion();
	auto& mLV = self->addVersionToMutationLog(logV);
	KeyRange dataMoveKeys = keys.withPrefix(persistBulkLoadTaskKeys.begin);
	self->addMutationToMutationLog(mLV, MutationRef(MutationRef::ClearRange, dataMoveKeys.begin, dataMoveKeys.end));
	++self->counters.kvSystemClearRanges;
	self->addMutationToMutationLog(
	    mLV, MutationRef(MutationRef::SetValue, dataMoveKeys.begin, ssBulkLoadMetadataValue(ssBulkLoadMetadata)));
	if (keys.end != allKeys.end) {
		SSBulkLoadMetadata endBulkLoadMetadata = self->ssBulkLoadMetadataMap.rangeContaining(keys.end)->value();
		self->addMutationToMutationLog(
		    mLV, MutationRef(MutationRef::SetValue, dataMoveKeys.end, ssBulkLoadMetadataValue(endBulkLoadMetadata)));
	}
	self->ssBulkLoadMetadataMap.insert(keys, ssBulkLoadMetadata);
	if (buggify()) {
		self->maybeInjectTargetedRestart(logV);
	}
}

void StorageServerDisk::clearRange(KeyRangeRef keys) {
	storage->clear(keys);
	++(*kvClearRanges);
	if (keys.singleKeyRange()) {
		++(*kvClearSingleKey);
	}
}

bool StorageServerDisk::clearRangeIfNotEmpty(KeyRangeRef keys) {
	if (!storage->clearIfNotEmpty(keys)) {
		return false;
	}
	++(*kvClearRanges);
	if (keys.singleKeyRange()) {
		++(*kvClearSingleKey);
	}
	return true;
}

void StorageServerDisk::writeKeyValue(KeyValueRef kv) {
	storage->set(kv);
	*kvCommitLogicalBytes += kv.expectedSize();
}

void StorageServerDisk::writeMutation(MutationRef mutation) {
	if (mutation.type == MutationRef::SetValue) {
		storage->set(KeyValueRef(mutation.param1, mutation.param2));
		*kvCommitLogicalBytes += mutation.expectedSize();
	} else if (mutation.type == MutationRef::ClearRange) {
		storage->clear(KeyRangeRef(mutation.param1, mutation.param2));
		++(*kvClearRanges);
		if (KeyRangeRef(mutation.param1, mutation.param2).singleKeyRange()) {
			++(*kvClearSingleKey);
		}
	} else {
		ASSERT(false);
	}
}

void StorageServerDisk::writeMutationsBuggy(const VectorRef<MutationRef>& mutations,
                                            Version debugVersion,
                                            const char* debugContext) {
	auto bug = SimBugInjector().get<StorageCorruptionBug>(StorageCorruptionBugID());
	if (!bug) {
		writeMutations(mutations, debugVersion, debugContext);
	}
	int begin = 0;
	while (begin < mutations.size()) {
		int i;
		for (i = begin; i < mutations.size(); ++i) {
			if (deterministicRandom()->random01() < bug->corruptionProbability) {
				bug->hit();
				break;
			}
		}
		writeMutations(mutations.slice(begin, i), debugVersion, debugContext);
		// we want to drop the mutation at i (unless i == mutations.size(), in which case this will just finish the
		// loop)
		begin = i + 1;
	}
}

void StorageServerDisk::writeMutations(const VectorRef<MutationRef>& mutations,
                                       Version debugVersion,
                                       const char* debugContext) {
	for (const auto& m : mutations) {
		DEBUG_MUTATION(debugContext, debugVersion, m, data->thisServerID);
		ASSERT(m.validateChecksum());
		if (m.type == MutationRef::SetValue) {
			storage->set(KeyValueRef(m.param1, m.param2));
			*kvCommitLogicalBytes += m.expectedSize();
		} else if (m.type == MutationRef::ClearRange) {
			storage->clear(KeyRangeRef(m.param1, m.param2));
			++(*kvClearRanges);
			if (KeyRangeRef(m.param1, m.param2).singleKeyRange()) {
				++(*kvClearSingleKey);
			}
		}
	}
}

bool StorageServerDisk::makeVersionMutationsDurable(Version& prevStorageVersion,
                                                    Version newStorageVersion,
                                                    int64_t& bytesLeft,
                                                    UnlimitedCommitBytes unlimitedCommitBytes,
                                                    int64_t& clearRangesLeft,
                                                    const UID& ssId,
                                                    bool verbose) {
	if (!unlimitedCommitBytes && (bytesLeft <= 0 || clearRangesLeft <= 0))
		return true;

	if (clearRangesLeft <= 0 && verbose) {
		TraceEvent(SevInfo, "MakeVersionMutationsDurableClearRangesLeftZero", ssId)
		    .suppressFor(5.0)
		    .detail("PrevStorageVersion", prevStorageVersion)
		    .detail("NewStorageVersion", newStorageVersion)
		    .detail("BytesLeft", bytesLeft)
		    .detail("ClearRangesLeft", clearRangesLeft)
		    .detail("UnlimitedCommitBytes", unlimitedCommitBytes);
	}
	// Apply mutations from the mutationLog
	auto u = data->getMutationLog().upper_bound(prevStorageVersion);
	if (u != data->getMutationLog().end() && u->first <= newStorageVersion) {
		VerUpdateRef const& v = u->second;
		ASSERT(v.version > prevStorageVersion && v.version <= newStorageVersion);
		// TODO(alexmiller): Update to version tracking.
		// DEBUG_KEY_RANGE("makeVersionMutationsDurable", v.version, KeyRangeRef());
		if (!SimBugInjector().isEnabled()) {
			writeMutations(v.mutations, v.version, "makeVersionDurable");
		} else {
			writeMutationsBuggy(v.mutations, v.version, "makeVersionDurable");
		}
		for (const auto& m : v.mutations) {
			bytesLeft -= mvccStorageBytes(m);
			if (m.type == MutationRef::ClearRange)
				--clearRangesLeft;
		}
		prevStorageVersion = v.version;
		return false;
	} else {
		prevStorageVersion = newStorageVersion;
		return true;
	}
}

// Update data->storage to persist the changes from (data->storageVersion(),version]
void StorageServerDisk::makeVersionDurable(Version version) {
	storage->set(KeyValueRef(persistVersion, BinaryWriter::toValue(version, Unversioned())));
	*kvCommitLogicalBytes += persistVersion.expectedSize() + sizeof(Version);

	// TraceEvent("MakeDurable", data->thisServerID)
	//     .detail("FromVersion", prevStorageVersion)
	//     .detail("ToVersion", version);
}

// Update data->storage to persist tss quarantine state
void StorageServerDisk::makeTssQuarantineDurable() {
	storage->set(KeyValueRef(persistTssQuarantine, "1"_sr));
}

void StorageServerDisk::changeLogProtocol(Version version, ProtocolVersion protocol) {
	data->addMutationToMutationLogOrStorage(
	    version,
	    MutationRef(MutationRef::SetValue, persistLogProtocol, BinaryWriter::toValue(protocol, Unversioned())));
}

Future<Void> applyByteSampleResult(StorageServer* data,
                                   IKeyValueStore* storage,
                                   Key begin,
                                   Key end,
                                   std::vector<Standalone<VectorRef<KeyValueRef>>>* results = nullptr) {
	int totalFetches = 0;
	int totalKeys = 0;
	int totalBytes = 0;
	ReadOptions readOptions(ReadType::NORMAL, CacheResult::False);

	while (true) {
		RangeResult bs = co_await storage->readRange(
		    KeyRangeRef(begin, end), SERVER_KNOBS->STORAGE_LIMIT_BYTES, SERVER_KNOBS->STORAGE_LIMIT_BYTES, readOptions);
		if (results) {
			results->push_back(bs.castTo<VectorRef<KeyValueRef>>());
			data->bytesRestored += bs.logicalSize();
			data->counters.kvScanBytes += bs.logicalSize();
		}
		int rangeSize = bs.expectedSize();
		totalFetches++;
		totalKeys += bs.size();
		totalBytes += rangeSize;
		for (int j = 0; j < bs.size(); j++) {
			KeyRef key = bs[j].key.removePrefix(persistByteSampleKeys.begin);
			if (!data->byteSampleClears.rangeContaining(key).value()) {
				data->metrics.byteSample.sample.insert(
				    key, BinaryReader::fromStringRef<int32_t>(bs[j].value, Unversioned()), false);
			}
		}
		if (rangeSize >= SERVER_KNOBS->STORAGE_LIMIT_BYTES) {
			Key nextBegin = keyAfter(bs.back().key);
			data->byteSampleClears.insert(KeyRangeRef(begin, nextBegin).removePrefix(persistByteSampleKeys.begin),
			                              true);
			data->byteSampleClearsTooLarge.set(data->byteSampleClears.size() >
			                                   SERVER_KNOBS->MAX_BYTE_SAMPLE_CLEAR_MAP_SIZE);
			begin = nextBegin;
			if (begin == end) {
				break;
			}
		} else {
			data->byteSampleClears.insert(KeyRangeRef(begin.removePrefix(persistByteSampleKeys.begin),
			                                          end == persistByteSampleKeys.end
			                                              ? "\xff\xff\xff"_sr
			                                              : end.removePrefix(persistByteSampleKeys.begin)),
			                              true);
			data->byteSampleClearsTooLarge.set(data->byteSampleClears.size() >
			                                   SERVER_KNOBS->MAX_BYTE_SAMPLE_CLEAR_MAP_SIZE);
			break;
		}

		if (!results) {
			co_await delay(SERVER_KNOBS->BYTE_SAMPLE_LOAD_DELAY);
		}
	}
	TraceEvent("RecoveredByteSampleRange", data->thisServerID)
	    .detail("Begin", begin)
	    .detail("End", end)
	    .detail("Fetches", totalFetches)
	    .detail("Keys", totalKeys)
	    .detail("ReadBytes", totalBytes);
}

Future<Void> restoreByteSample(StorageServer* data,
                               IKeyValueStore* storage,
                               Promise<Void> byteSampleSampleRecovered,
                               Future<Void> startRestore) {
	std::vector<Standalone<VectorRef<KeyValueRef>>> byteSampleSample;
	co_await applyByteSampleResult(
	    data, storage, persistByteSampleSampleKeys.begin, persistByteSampleSampleKeys.end, &byteSampleSample);
	byteSampleSampleRecovered.send(Void());
	co_await startRestore;
	co_await delay(SERVER_KNOBS->BYTE_SAMPLE_START_DELAY);

	size_t bytes_per_fetch = 0;
	// Since the expected size also includes (as of now) the space overhead of the container, we calculate our own
	// number here
	for (auto& it : byteSampleSample) {
		for (auto& kv : it) {
			bytes_per_fetch += BinaryReader::fromStringRef<int32_t>(kv.value, Unversioned());
		}
	}
	bytes_per_fetch = (bytes_per_fetch / SERVER_KNOBS->BYTE_SAMPLE_LOAD_PARALLELISM) + 1;

	std::vector<Future<Void>> sampleRanges;
	int accumulatedSize = 0;
	Key lastStart =
	    persistByteSampleKeys.begin; // make sure the first range starts at the absolute beginning of the byte sample
	for (auto& it : byteSampleSample) {
		for (auto& kv : it) {
			if (accumulatedSize >= bytes_per_fetch) {
				accumulatedSize = 0;
				Key realKey = kv.key.removePrefix(persistByteSampleKeys.begin);
				sampleRanges.push_back(applyByteSampleResult(data, storage, lastStart, realKey));
				lastStart = realKey;
			}
			accumulatedSize += BinaryReader::fromStringRef<int32_t>(kv.value, Unversioned());
		}
	}
	// make sure that the last range goes all the way to the end of the byte sample
	sampleRanges.push_back(applyByteSampleResult(data, storage, lastStart, persistByteSampleKeys.end));

	co_await waitForAll(sampleRanges);
	TraceEvent("RecoveredByteSampleChunkedRead", data->thisServerID).detail("Ranges", sampleRanges.size());

	if (buggify())
		co_await delay(deterministicRandom()->random01() * 10.0);
}

Future<bool> restoreDurableState(StorageServer* data, IKeyValueStore* storage) {
	Future<Optional<Value>> fFormat = storage->readValue(persistFormat.key);
	Future<Optional<Value>> fID = storage->readValue(persistID);
	Future<Optional<Value>> ftssPairID = storage->readValue(persistTssPairID);
	Future<Optional<Value>> fssPairID = storage->readValue(persistSSPairID);
	Future<Optional<Value>> fTssQuarantine = storage->readValue(persistTssQuarantine);
	Future<Optional<Value>> fVersion = storage->readValue(persistVersion);
	Future<Optional<Value>> fLogProtocol = storage->readValue(persistLogProtocol);
	Future<Optional<Value>> fPrimaryLocality = storage->readValue(persistPrimaryLocality);
	Future<RangeResult> fShardAssigned = storage->readRange(persistShardAssignedKeys);
	Future<RangeResult> fShardAvailable = storage->readRange(persistShardAvailableKeys);
	Future<RangeResult> fPendingCheckpoints = storage->readRange(persistPendingCheckpointKeys);
	Future<RangeResult> fCheckpoints = storage->readRange(persistCheckpointKeys);
	Future<RangeResult> fMoveInShards = storage->readRange(persistMoveInShardsKeyRange());
	Future<RangeResult> fStorageShards = storage->readRange(persistStorageServerShardKeys);
	Future<RangeResult> fAccumulativeChecksum = storage->readRange(persistAccumulativeChecksumKeys);
	Future<RangeResult> fBulkLoadTask = storage->readRange(persistBulkLoadTaskKeys);

	Promise<Void> byteSampleSampleRecovered;
	Promise<Void> startByteSampleRestore;
	data->byteSampleRecovery =
	    restoreByteSample(data, storage, byteSampleSampleRecovered, startByteSampleRestore.getFuture());

	TraceEvent("ReadingDurableState", data->thisServerID).log();
	std::vector<Future<Optional<Value>>> pointFutures = { fFormat,        fID,      ftssPairID,   fssPairID,
		                                                  fTssQuarantine, fVersion, fLogProtocol, fPrimaryLocality };
	co_await waitForAll(pointFutures);
	std::vector<Future<RangeResult>> rangeFutures = { fShardAssigned,        fShardAvailable, fPendingCheckpoints,
		                                              fCheckpoints,          fMoveInShards,   fStorageShards,
		                                              fAccumulativeChecksum, fBulkLoadTask };
	co_await waitForAll(rangeFutures);
	co_await byteSampleSampleRecovered.getFuture();
	TraceEvent("RestoringDurableState", data->thisServerID).log();

	if (!fFormat.get().present()) {
		// The DB was never initialized
		TraceEvent("DBNeverInitialized", data->thisServerID).log();
		TraceEvent("KVSRemoved", data->thisServerID).detail("Reason", "DBNeverInitialized");
		storage->dispose();
		data->thisServerID = UID();
		data->sk = Key();
		co_return false;
	} else {
		TraceEvent(SevVerbose, "RestoringStorageServerWithPhysicalShards", data->thisServerID).log();
		data->shardAware = fFormat.get().get() == persistShardAwareFormat.value;
	}
	data->bytesRestored += fFormat.get().expectedSize();
	if (!persistFormatReadableRange.contains(fFormat.get().get())) {
		TraceEvent(SevError, "UnsupportedDBFormat")
		    .detail("Format", fFormat.get().get().toString())
		    .detail("Expected", persistFormat.value.toString());
		throw worker_recovery_failed();
	}
	data->thisServerID = BinaryReader::fromStringRef<UID>(fID.get().get(), Unversioned());
	data->bytesRestored += fID.get().expectedSize();
	if (ftssPairID.get().present()) {
		data->setTssPair(BinaryReader::fromStringRef<UID>(ftssPairID.get().get(), Unversioned()));
		data->bytesRestored += ftssPairID.get().expectedSize();
	}

	if (fssPairID.get().present()) {
		data->setSSWithTssPair(BinaryReader::fromStringRef<UID>(fssPairID.get().get(), Unversioned()));
		data->bytesRestored += fssPairID.get().expectedSize();
	}

	// It's a bit sketchy to rely on an untrusted storage engine to persist its quarantine state when the quarantine
	// state means the storage engine already had a durability or correctness error, but it should get
	// re-quarantined very quickly because of a mismatch if it starts trying to do things again
	if (fTssQuarantine.get().present()) {
		CODE_PROBE(true, "TSS restarted while quarantined", probe::decoration::rare);
		data->tssInQuarantine = true;
		data->bytesRestored += fTssQuarantine.get().expectedSize();
	}

	data->sk = serverKeysPrefixFor((data->tssPairID.present()) ? data->tssPairID.get() : data->thisServerID)
	               .withPrefix(systemKeys.begin); // FFFF/serverKeys/[this server]/

	if (fLogProtocol.get().present()) {
		data->logProtocol = BinaryReader::fromStringRef<ProtocolVersion>(fLogProtocol.get().get(), Unversioned());
		data->bytesRestored += fLogProtocol.get().expectedSize();
	}

	if (fPrimaryLocality.get().present()) {
		data->primaryLocality = BinaryReader::fromStringRef<int8_t>(fPrimaryLocality.get().get(), Unversioned());
		data->bytesRestored += fPrimaryLocality.get().expectedSize();
	}

	Version version = BinaryReader::fromStringRef<Version>(fVersion.get().get(), Unversioned());
	debug_checkRestoredVersion(data->thisServerID, version, "StorageServer");
	data->setInitialVersion(version);
	data->bytesRestored += fVersion.get().expectedSize();

	TraceEvent(SevInfo, "StorageServerRestoreVersion", data->thisServerID).detail("Version", version);

	RangeResult pendingCheckpoints = fPendingCheckpoints.get();
	int pCLoc{ 0 };
	for (pCLoc = 0; pCLoc < pendingCheckpoints.size(); ++pCLoc) {
		CheckpointMetaData metaData = decodeCheckpointValue(pendingCheckpoints[pCLoc].value);
		data->pendingCheckpoints[metaData.version].push_back(metaData);
		co_await yield();
	}

	RangeResult checkpoints = fCheckpoints.get();
	int cLoc{ 0 };
	for (cLoc = 0; cLoc < checkpoints.size(); ++cLoc) {
		CheckpointMetaData metaData = decodeCheckpointValue(checkpoints[cLoc].value);
		data->checkpoints[metaData.checkpointID] = metaData;
		if (metaData.getState() == CheckpointMetaData::Deleting) {
			data->actors.add(deleteCheckpointQ(data, version, metaData));
		}
		co_await yield();
	}

	RangeResult available = fShardAvailable.get();
	data->bytesRestored += available.logicalSize();
	int availableLoc{ 0 };
	for (availableLoc = 0; availableLoc < available.size(); availableLoc++) {
		KeyRangeRef keys(available[availableLoc].key.removePrefix(persistShardAvailableKeys.begin),
		                 availableLoc + 1 == available.size()
		                     ? allKeys.end
		                     : available[availableLoc + 1].key.removePrefix(persistShardAvailableKeys.begin));
		ASSERT(!keys.empty());

		bool nowAvailable = available[availableLoc].value != "0"_sr;
		/*if(nowAvailable)
		TraceEvent("AvailableShard", data->thisServerID).detail("RangeBegin", keys.begin).detail("RangeEnd", keys.end);*/
		data->newestAvailableVersion.insert(keys, nowAvailable ? latestVersion : invalidVersion);
		co_await yield();
	}

	// Restore acs validator from persisted disk
	if (data->acsValidator != nullptr) {
		RangeResult accumulativeChecksums = fAccumulativeChecksum.get();
		data->bytesRestored += accumulativeChecksums.logicalSize();
		for (int acsLoc = 0; acsLoc < accumulativeChecksums.size(); acsLoc++) {
			uint16_t acsIndex = decodePersistAccumulativeChecksumKey(accumulativeChecksums[acsLoc].key);
			AccumulativeChecksumState acsState = decodeAccumulativeChecksum(accumulativeChecksums[acsLoc].value);
			ASSERT(acsIndex == acsState.acsIndex);
			data->acsValidator->restore(acsState, data->thisServerID, data->tag, data->version.get());
		}
	}

	KeyRangeMap<Optional<UID>> bulkLoadTaskRangeMap; // store dataMoveId on ranges with active bulkload tasks
	bulkLoadTaskRangeMap.insert(allKeys, Optional<UID>());
	RangeResult bulkLoadTasks = fBulkLoadTask.get();
	TraceEvent(SevDebug, "SSRecoveryBulkLoadTasksRead", data->thisServerID)
	    .detail("TaskCount", bulkLoadTasks.size())
	    .detail("TasksSize", bulkLoadTasks.expectedSize());
	for (int i = 0; i < bulkLoadTasks.size() - 1; i++) {
		ASSERT(!bulkLoadTasks[i].value.empty()); // Important invariant
		SSBulkLoadMetadata metadata = decodeSSBulkLoadMetadata(bulkLoadTasks[i].value);
		KeyRange bulkLoadRange =
		    KeyRangeRef(bulkLoadTasks[i].key, bulkLoadTasks[i + 1].key).removePrefix(persistBulkLoadTaskKeys.begin);
		TraceEvent(SevDebug, "SSRecoveryBulkLoadTaskEntry", data->thisServerID)
		    .detail("Index", i)
		    .detail("Range", bulkLoadRange)
		    .detail("DataMoveId", metadata.getDataMoveId())
		    .detail("ConductBulkLoad", metadata.getConductBulkLoad());
		if (!metadata.getConductBulkLoad()) {
			TraceEvent(SevWarn, "SSRecoveryBulkLoadTaskSkipped", data->thisServerID)
			    .detail("Range", bulkLoadRange)
			    .detail("DataMoveId", metadata.getDataMoveId())
			    .detail("Reason", "ConductBulkLoad is false");
			continue;
		}
		TraceEvent(SevInfo, "SSBulkLoadTaskMetaDataRestore", data->thisServerID)
		    .detail("DataMoveId", metadata.getDataMoveId())
		    .detail("Range", bulkLoadRange);
		// Assert checks the invariant: any bulkload task range cannot exceed the boundary of user key space.
		ASSERT(normalKeys.contains(bulkLoadRange));
		bulkLoadTaskRangeMap.insert(bulkLoadRange, metadata.getDataMoveId());
	}
	// BulkLoadTaskRangeMap range boundary is aligned to the shard assignment boundary, because we persist the bulkload
	// task metadata and the shard assignment metadata at the same version with the same shard boundary.

	RangeResult assigned = fShardAssigned.get();
	data->bytesRestored += assigned.logicalSize();
	data->bytesRestored += fStorageShards.get().logicalSize();
	data->bytesRestored += fMoveInShards.get().logicalSize();
	int assignedLoc{ 0 };
	if (data->shardAware) {
		// TODO(psm): Avoid copying RangeResult around.
		co_await restoreShards(data, version, fStorageShards.get(), fMoveInShards.get(), assigned, available);
	} else {
		for (assignedLoc = 0; assignedLoc < assigned.size(); assignedLoc++) {
			KeyRangeRef keys(assigned[assignedLoc].key.removePrefix(persistShardAssignedKeys.begin),
			                 assignedLoc + 1 == assigned.size()
			                     ? allKeys.end
			                     : assigned[assignedLoc + 1].key.removePrefix(persistShardAssignedKeys.begin));
			ASSERT(!keys.empty());
			bool nowAssigned = assigned[assignedLoc].value != "0"_sr;
			/*if(nowAssigned)
			TraceEvent("AssignedShard", data->thisServerID).detail("RangeBegin", keys.begin).detail("RangeEnd", keys.end);*/
			// Decide dataMoveId and conductBulkLoad for calling changeServerKeys.
			// dataMoveId is used only when conductBulkLoad is true.
			UID dataMoveId = UID();
			ConductBulkLoad conductBulkLoad = ConductBulkLoad::False;
			TraceEvent(SevDebug, "SSRecoveryCheckBulkLoadMetadata", data->thisServerID)
			    .detail("Range", keys)
			    .detail("NowAssigned", nowAssigned)
			    .detail("BulkLoadMapSize", bulkLoadTaskRangeMap.size());
			// First pass: look for an exact range match
			for (auto bulkLoadIt : bulkLoadTaskRangeMap.intersectingRanges(keys)) {
				TraceEvent(SevDebug, "SSRecoveryBulkLoadMapEntry", data->thisServerID)
				    .detail("Range", keys)
				    .detail("EntryRange", bulkLoadIt->range())
				    .detail("HasValue", bulkLoadIt->value().present());
				if (!bulkLoadIt->value().present()) {
					continue;
				}
				// Check for exact match (this is the expected case)
				if (bulkLoadIt->range() == keys && nowAssigned) {
					dataMoveId = bulkLoadIt->value().get();
					conductBulkLoad = ConductBulkLoad::True;
					TraceEvent(SevDebug, "SSRecoveryBulkLoadMetadataFound", data->thisServerID)
					    .detail("Range", keys)
					    .detail("DataMoveId", dataMoveId.toString())
					    .detail("MatchType", "Exact");
					break;
				}
			}
			// Second pass: if no exact match found and we're assigned, look for any intersecting range with metadata
			// This handles the case where shard boundaries changed between metadata persistence and recovery
			if (!conductBulkLoad && nowAssigned) {
				for (auto bulkLoadIt : bulkLoadTaskRangeMap.intersectingRanges(keys)) {
					if (!bulkLoadIt->value().present()) {
						continue;
					}
					// Found an intersecting range with bulk load metadata
					// This can happen if shard boundaries changed during recovery (e.g., due to coalescing)
					// We accept the intersecting metadata if the shard assignment is fully contained within the bulk
					// load range
					if (bulkLoadIt->range().contains(keys)) {
						dataMoveId = bulkLoadIt->value().get();
						conductBulkLoad = ConductBulkLoad::True;
						TraceEvent(SevWarn, "SSRecoveryBulkLoadMetadataIntersecting", data->thisServerID)
						    .detail("Range", keys)
						    .detail("MetadataRange", bulkLoadIt->range())
						    .detail("DataMoveId", dataMoveId.toString())
						    .detail("MatchType", "Contained");
						break;
					} else {
						// The ranges overlap but don't have a containment relationship
						// This is unexpected and we log it as an error
						TraceEvent(SevWarnAlways, "SSRecoveryBulkLoadMetadataMismatch", data->thisServerID)
						    .detail("Range", keys)
						    .detail("MetadataRange", bulkLoadIt->range())
						    .detail("DataMoveId", bulkLoadIt->value().get().toString())
						    .detail("Reason", "PartialOverlap");
					}
				}
			}
			if (!conductBulkLoad && nowAssigned &&
			    bulkLoadTaskRangeMap.intersectingRanges(keys).begin() !=
			        bulkLoadTaskRangeMap.intersectingRanges(keys).end()) {
				TraceEvent(SevWarn, "SSRecoveryBulkLoadMetadataNotFound", data->thisServerID)
				    .detail("Range", keys)
				    .detail("BulkLoadMapSize", bulkLoadTaskRangeMap.size())
				    .detail("Reason", "NoValidMatch");
			}
			if (conductBulkLoad) {
				TraceEvent(SevInfo, "SSBulkLoadTaskSSStateRestore", data->thisServerID)
				    .detail("Range", keys)
				    .detail("DataMoveId", dataMoveId.toString());
			} else if (nowAssigned) {
				// Check if we expected bulk load but didn't find it
				TraceEvent(SevDebug, "SSRecoveryNoBulkLoadMetadata", data->thisServerID)
				    .detail("Range", keys)
				    .detail("BulkLoadMapSize", bulkLoadTaskRangeMap.size());
			}
			changeServerKeys(data,
			                 keys,
			                 nowAssigned,
			                 version,
			                 CSK_RESTORE,
			                 DataMovementReason::INVALID,
			                 SSBulkLoadMetadata(dataMoveId, conductBulkLoad));

			if (!nowAssigned)
				ASSERT(data->newestAvailableVersion.allEqual(keys, invalidVersion));
			co_await yield();
		}
	}

	// TODO: why is this seemingly random delay here?
	// FIXME: yeah right, wtf?  The problem with stuff like this is
	// that it is NOT CONFIDENCE INSPIRING.  So don't write stuff like
	// this.  If you need to put in stuff like this, EXPLAIN WHY.
	// Lack of an explanation is typically interpreted as "doesn't
	// know" or "isn't really sure there is a good answer" or "author
	// doesn't know what they are doing".  It looks bad any way you
	// look at it.
	co_await delay(0.0001);

	if (!data->shardAware) {
		// Erase data which isn't available (it is from some fetch at a later version)
		// SOMEDAY: Keep track of keys that might be fetching, make sure we don't have any data elsewhere?
		for (auto it = data->newestAvailableVersion.ranges().begin(); it != data->newestAvailableVersion.ranges().end();
		     ++it) {
			if (it->value() == invalidVersion) {
				KeyRangeRef clearRange(it->begin(), it->end());
				++data->counters.kvSystemClearRanges;
				// TODO(alexmiller): Figure out how to selectively enable spammy data distribution events.
				// DEBUG_KEY_RANGE("clearInvalidVersion", invalidVersion, clearRange);
				storage->clear(clearRange);
				++data->counters.kvSystemClearRanges;
				data->byteSampleApplyClear(clearRange, invalidVersion);
			}
		}
	}

	validate(data, true);
	startByteSampleRestore.send(Void());

	co_return true;
}

Future<bool> StorageServerDisk::restoreDurableState() {
	return ::restoreDurableState(data, storage);
}

// Determines whether a particular key-value pair should be included in a byte sample.
//
// This is part of the process to randomly and uniformly sample the key space.
//
// The sample will consist of (key, sampled_size) pairs, where sampled_size is
// an estimate of the size of the values associated with that key. These sizes
// are used to estimate the size of key ranges and determine split points.
//
// It's assumed that there's some overhead involved in the sample,
// BYTE_SAMPLING_OVERHEAD, which defaults to 100 bytes per entry.
//
// The rough goal is for the sample size to be a fixed fraction of the total
// size of all keys and values, 1/BYTE_SAMPLING_FACTOR, which defaults to 1/250.
// This includes the overhead, mentioned above.
//
// NOTE: This BYTE_SAMPLING_FACTOR and BYTE_SAMPLING_OVERHEAD knobs can't be
// changed after a database has been created. Data which has been already
// sampled can't be resampled, and the estimates of the size of key ranges
// implicitly includes these constants.
//
// This functions returns a struct containing
//   * inSample: true if we've selected this key-value pair for sampling.
//   * size: |key + value|
//   * probability: probability we select a key-value pair of this size, at random.
//   * sampledSize: always |key + value| / probability
//                  represents the amount of key-value space covered by that key.
void StorageServer::addMutationToMutationLogOrStorage(Version ver, MutationRef m) {
	if (ver != invalidVersion) {
		addMutationToMutationLog(addVersionToMutationLog(ver), m);
	} else {
		storage.writeMutation(m);
		byteSampleApplyMutation(m, ver);
	}
}

void StorageServer::byteSampleApplySet(KeyValueRef kv, Version ver) {
	// Update byteSample in memory and (eventually) on disk and notify waiting metrics

	ByteSampleInfo sampleInfo = isKeyValueInSample(kv);
	auto& byteSample = metrics.byteSample.sample;

	int64_t delta = 0;
	const KeyRef key = kv.key;

	auto old = byteSample.find(key);
	if (old != byteSample.end())
		delta = -byteSample.getMetric(old);
	if (sampleInfo.inSample) {
		delta += sampleInfo.sampledSize;
		byteSample.insert(key, sampleInfo.sampledSize);
		addMutationToMutationLogOrStorage(ver,
		                                  MutationRef(MutationRef::SetValue,
		                                              key.withPrefix(persistByteSampleKeys.begin),
		                                              BinaryWriter::toValue(sampleInfo.sampledSize, Unversioned())));
	} else {
		bool any = old != byteSample.end();
		if (!byteSampleRecovery.isReady()) {
			if (!byteSampleClears.rangeContaining(key).value()) {
				byteSampleClears.insert(key, true);
				byteSampleClearsTooLarge.set(byteSampleClears.size() > SERVER_KNOBS->MAX_BYTE_SAMPLE_CLEAR_MAP_SIZE);
				any = true;
			}
		}
		if (any) {
			byteSample.erase(old);
			auto diskRange = singleKeyRange(key.withPrefix(persistByteSampleKeys.begin));
			addMutationToMutationLogOrStorage(ver,
			                                  MutationRef(MutationRef::ClearRange, diskRange.begin, diskRange.end));
			++counters.kvSystemClearRanges;
		}
	}

	if (delta) {
		metrics.notifyBytes(key, delta);
	}
}

void StorageServer::byteSampleApplyClear(KeyRangeRef range, Version ver) {
	// Update byteSample in memory and (eventually) on disk via the mutationLog and notify waiting metrics

	auto& byteSample = metrics.byteSample.sample;
	bool any = false;

	if (range.begin < allKeys.end) {
		// NotifyBytes should not be called for keys past allKeys.end
		KeyRangeRef searchRange = KeyRangeRef(range.begin, std::min(range.end, allKeys.end));
		counters.sampledBytesCleared += byteSample.sumRange(searchRange.begin, searchRange.end);

		auto r = metrics.waitMetricsMap.intersectingRanges(searchRange);
		for (auto shard = r.begin(); shard != r.end(); ++shard) {
			KeyRangeRef intersectingRange = shard.range() & range;
			int64_t bytes = byteSample.sumRange(intersectingRange.begin, intersectingRange.end);
			metrics.notifyBytes(shard, -bytes);
			any = any || bytes > 0;
		}
	}

	if (range.end > allKeys.end && byteSample.sumRange(std::max(allKeys.end, range.begin), range.end) > 0)
		any = true;

	if (!byteSampleRecovery.isReady()) {
		auto clearRanges = byteSampleClears.intersectingRanges(range);
		for (auto it : clearRanges) {
			if (!it.value()) {
				byteSampleClears.insert(range, true);
				byteSampleClearsTooLarge.set(byteSampleClears.size() > SERVER_KNOBS->MAX_BYTE_SAMPLE_CLEAR_MAP_SIZE);
				any = true;
				break;
			}
		}
	}

	if (any) {
		byteSample.eraseAsync(range.begin, range.end);
		auto diskRange = range.withPrefix(persistByteSampleKeys.begin);
		addMutationToMutationLogOrStorage(ver, MutationRef(MutationRef::ClearRange, diskRange.begin, diskRange.end));
		++counters.kvSystemClearRanges;
	}
}

#ifndef __INTEL_COMPILER
#pragma endregion
#endif

/////////////////////////////// Core //////////////////////////////////////
#ifndef __INTEL_COMPILER
#pragma region Core
#endif

Future<Void> waitMetricsForReal_internal(StorageServer* self, WaitMetricsRequest req) {
	if (!self->isReadable(req.keys)) {
		self->sendErrorWithPenalty(req.reply, wrong_shard_server(), self->getPenalty());
	} else {
		co_await self->metrics.waitMetrics(req, delayJittered(SERVER_KNOBS->STORAGE_METRIC_TIMEOUT));
	}
}

Future<Void> StorageServer::waitMetricsForReal(const WaitMetricsRequest& req) {
	return waitMetricsForReal_internal(this, req);
}

Future<Void> metricsCore(StorageServer* self, StorageServerInterface ssi) {
	co_await self->byteSampleRecovery;
	TraceEvent("StorageServerRestoreDurableState", self->thisServerID).detail("RestoredBytes", self->bytesRestored);

	// Logs all counters in `counters.cc` and reset the interval.
	self->actors.add(self->counters.cc.traceCounters(
	    "StorageMetrics",
	    self->thisServerID,
	    SERVER_KNOBS->STORAGE_LOGGING_DELAY,
	    self->thisServerID.toString() + "/StorageMetrics",
	    [self = self](TraceEvent& te) {
		    te.detail("StorageEngine", self->storage.getKeyValueStoreType().toString());
		    // if not WITH_ROCKSDB: "0.0.0"
		    te.detail("RocksDBVersion", format("%d.%d.%d", FDB_ROCKSDB_MAJOR, FDB_ROCKSDB_MINOR, FDB_ROCKSDB_PATCH));
		    te.detail("Tag", self->tag.toString());
		    std::vector<int> rpr = self->readPriorityRanks;
		    te.detail("ReadsTotalActive", self->ssLock->getRunnersCount());
		    te.detail("ReadsTotalWaiting", self->ssLock->getWaitersCount());
		    int type = (int)ReadType::FETCH;
		    te.detail("ReadFetchActive", self->ssLock->getRunnersCount(rpr[type]));
		    te.detail("ReadFetchWaiting", self->ssLock->getWaitersCount(rpr[type]));
		    type = (int)ReadType::LOW;
		    te.detail("ReadLowActive", self->ssLock->getRunnersCount(rpr[type]));
		    te.detail("ReadLowWaiting", self->ssLock->getWaitersCount(rpr[type]));
		    type = (int)ReadType::NORMAL;
		    te.detail("ReadNormalActive", self->ssLock->getRunnersCount(rpr[type]));
		    te.detail("ReadNormalWaiting", self->ssLock->getWaitersCount(rpr[type]));
		    type = (int)ReadType::HIGH;
		    te.detail("ReadHighActive", self->ssLock->getRunnersCount(rpr[type]));
		    te.detail("ReadHighWaiting", self->ssLock->getWaitersCount(rpr[type]));
		    StorageBytes sb = self->storage.getStorageBytes();
		    te.detail("KvstoreBytesUsed", sb.used);
		    te.detail("KvstoreBytesFree", sb.free);
		    te.detail("KvstoreBytesAvailable", sb.available);
		    te.detail("KvstoreBytesTotal", sb.total);
		    te.detail("KvstoreBytesTemp", sb.temp);
		    if (self->isTss()) {
			    te.detail("TSSPairID", self->tssPairID);
			    te.detail("TSSJointID",
			              UID(self->thisServerID.first() ^ self->tssPairID.get().first(),
			                  self->thisServerID.second() ^ self->tssPairID.get().second()));
		    } else if (self->isSSWithTSSPair()) {
			    te.detail("SSPairID", self->ssPairID);
			    te.detail("TSSJointID",
			              UID(self->thisServerID.first() ^ self->ssPairID.get().first(),
			                  self->thisServerID.second() ^ self->ssPairID.get().second()));
		    }
		    if (self->acsValidator != nullptr) {
			    te.detail("ACSCheckedMutationsSinceLastPrint", self->acsValidator->getAndClearCheckedMutations());
			    te.detail("ACSCheckedVersionsSinceLastPrint", self->acsValidator->getAndClearCheckedVersions());
			    te.detail("TotalMutations", self->acsValidator->getAndClearTotalMutations());
			    te.detail("TotalAcsMutations", self->acsValidator->getAndClearTotalAcsMutations());
			    te.detail("TotalAddedMutations", self->acsValidator->getAndClearTotalAddedMutations());
		    }
	    }));

	co_await serveStorageMetricsRequests(self, ssi);
}

Future<Void> logLongByteSampleRecovery(Future<Void> recovery) {
	auto res = co_await timeout(recovery, SERVER_KNOBS->LONG_BYTE_SAMPLE_RECOVERY_DELAY);
	if (!res.present()) {
		TraceEvent(g_network->isSimulated() ? SevWarn : SevWarnAlways, "LongByteSampleRecovery");
	}
}

Future<Void> checkBehind(StorageServer* self) {
	int behindCount = 0;
	while (true) {
		co_await delay(SERVER_KNOBS->BEHIND_CHECK_DELAY);
		Transaction tr(self->cx);
		while (true) {
			Error err;
			try {
				tr.setOption(FDBTransactionOptions::PRIORITY_SYSTEM_IMMEDIATE);
				tr.setOption(FDBTransactionOptions::LOCK_AWARE);
				Version readVersion = co_await tr.getRawReadVersion();
				if (readVersion > self->version.get() + SERVER_KNOBS->BEHIND_CHECK_VERSIONS) {
					behindCount++;
				} else {
					behindCount = 0;
				}
				self->versionBehind = behindCount >= SERVER_KNOBS->BEHIND_CHECK_COUNT;
				break;
			} catch (Error& e) {
				err = e;
			}
			co_await tr.onError(err);
		}
	}
}

Future<Void> dispatchGetValueRequests(StorageServer* self, TaskPriority priority) {
	ASSERT(priority == TaskPriority::DefaultEndpoint || priority == TaskPriority::LowPriorityRead);
	auto& pending =
	    priority == TaskPriority::LowPriorityRead ? self->pendingLowPriorityGetValues : self->pendingDefaultGetValues;
	auto& scheduled = priority == TaskPriority::LowPriorityRead ? self->lowPriorityGetValueDispatchScheduled
	                                                            : self->defaultGetValueDispatchScheduled;
	ASSERT(scheduled);
	Future<Void> readyCheckpoint = Void();

	while (true) {
		// Preserve the asynchronous ReadSocket-to-read-priority boundary while amortizing its scheduler task.
		co_await delay(0, priority);
		const size_t batchSize = std::min<size_t>(32, pending.size());
		for (size_t i = 0; i < batchSize; ++i) {
			StorageServer::GetValueQuery query = std::move(pending.front());
			pending.pop_front();
			Optional<Future<Void>> handler = getValueQDispatched(self, std::move(query));
			if (handler.present()) {
				self->actors.add(std::move(handler.get()));
			}
			// Preserve preemption and the cancellation checkpoint without allocating a ready Future for every GET.
			if (check_yield(priority)) {
				co_await yield(priority);
			} else {
				g_network->setCurrentTask(priority);
				co_await readyCheckpoint;
			}
		}
		if (pending.empty()) {
			scheduled = false;
			co_return;
		}
	}
}

Future<Void> serveGetValueRequests(StorageServer* self, FutureStream<GetValueRequest> getValue) {
	getCurrentLineage()->modify(&TransactionLineage::operation) = TransactionLineage::Operation::GetValue;
	auto enqueue = [self](GetValueRequest req) {
		// Warning: This code is executed at extremely high priority (TaskPriority::LoadBalancedEndpoint), so
		// downgrade before doing real work
		if (req.options.present() && req.options.get().debugID.present()) {
			g_traceBatch.addEvent("GetValueDebug",
			                      req.options.get().debugID.get().first(),
			                      "storageServer.received",
			                      req.spanContext.traceID,
			                      req.spanContext.spanID); //.detail("TaskID", g_network->getCurrentTask());
		}

		if (SHORT_CIRCUT_ACTUAL_STORAGE && normalKeys.contains(req.key)) {
			req.reply.send(GetValueReply());
		} else if (self->shouldRead(req)) {
			// Start spans before the priority delay and preserve debug event ordering.
			if (req.spanContext.isSampled() || (req.options.present() && req.options.get().debugID.present())) {
				self->actors.add(getValueQ(self, std::move(req)));
				return;
			}

			StorageServer::GetValueQuery query(std::move(req), self->counters);
			beginGetValueQ(self, query.getRequest());
			bool lowPriority = self->useLowPriorityRead();
			if (lowPriority) {
				++self->counters.lowPriorityQueries;
			}
			auto& pending = lowPriority ? self->pendingLowPriorityGetValues : self->pendingDefaultGetValues;
			auto& scheduled =
			    lowPriority ? self->lowPriorityGetValueDispatchScheduled : self->defaultGetValueDispatchScheduled;
			pending.emplace_back(std::move(query));
			if (!scheduled) {
				scheduled = true;
				self->actors.add(dispatchGetValueRequests(
				    self, lowPriority ? TaskPriority::LowPriorityRead : TaskPriority::DefaultEndpoint));
			}
		}
	};

	while (true) {
		GetValueRequest req = co_await getValue;
		enqueue(std::move(req));
	}
}

template <class Request, class Handler>
Future<Void> serveGuardedReadRequests(StorageServer* self,
                                      FutureStream<Request> requests,
                                      TransactionLineage::Operation operation,
                                      Handler handler) {
	getCurrentLineage()->modify(&TransactionLineage::operation) = operation;
	while (true) {
		Request req = co_await requests;
		// Warning: This code is executed at extremely high priority (TaskPriority::LoadBalancedEndpoint), so
		// downgrade before doing real work
		self->actors.add(self->readGuard(req, handler));
	}
}

Future<Void> serveGetKeyValuesRequests(StorageServer* self, FutureStream<GetKeyValuesRequest> getKeyValues) {
	return serveGuardedReadRequests(
	    self, std::move(getKeyValues), TransactionLineage::Operation::GetKeyValues, getKeyValuesQ);
}

Future<Void> serveGetMappedKeyValuesRequests(StorageServer* self,
                                             FutureStream<GetMappedKeyValuesRequest> getMappedKeyValues) {
	// TODO: Is it fine to keep TransactionLineage::Operation::GetKeyValues here?
	return serveGuardedReadRequests(
	    self, std::move(getMappedKeyValues), TransactionLineage::Operation::GetKeyValues, getMappedKeyValuesQ);
}

Future<Void> serveGetKeyValuesStreamRequests(StorageServer* self,
                                             FutureStream<GetKeyValuesStreamRequest> getKeyValuesStream) {
	while (true) {
		GetKeyValuesStreamRequest req = co_await getKeyValuesStream;
		// Warning: This code is executed at extremely high priority (TaskPriority::LoadBalancedEndpoint), so
		// downgrade before doing real work
		// FIXME: add readGuard again
		self->actors.add(getKeyValuesStreamQ(self, req));
	}
}

Future<Void> serveGetKeyRequests(StorageServer* self, FutureStream<GetKeyRequest> getKey) {
	return serveGuardedReadRequests(self, std::move(getKey), TransactionLineage::Operation::GetKey, getKeyQ);
}

Future<Void> watchValueWaitForVersion(StorageServer* self,
                                      WatchValueRequest req,
                                      PromiseStream<WatchValueRequest> stream) {
	Span span("SS:watchValueWaitForVersion"_loc, req.spanContext);

	getCurrentLineage()->modify(&TransactionLineage::txID) = req.spanContext.traceID;
	try {
		co_await waitForVersionNoTooOld(self, req.version);
		stream.send(req);
	} catch (Error& e) {
		if (!canReplyWith(e))
			throw e;
		self->sendErrorWithPenalty(req.reply, e, self->getPenalty());
	}
}

Future<Void> serveWatchValueRequestsImpl(StorageServer* self, FutureStream<WatchValueRequest> stream) {
	while (true) {
		getCurrentLineage()->modify(&TransactionLineage::txID) = UID();
		WatchValueRequest req = co_await stream;
		Reference<ServerWatchMetadata> metadata = self->getWatchMetadata(req.key.contents());
		Span span("SS:serveWatchValueRequestsImpl"_loc, req.spanContext);
		getCurrentLineage()->modify(&TransactionLineage::txID) = req.spanContext.traceID;
		ReadOptions options;

		// case 1: no watch set for the current key
		if (!metadata.isValid()) {
			metadata = makeReference<ServerWatchMetadata>(
			    req.key, req.value, req.version, req.tags, req.debugID, req.spanContext);
			KeyRef key = self->setWatchMetadata(metadata);
			metadata->watch_impl = forward(watchWaitForValueChange(self, span.context, key), metadata->versionPromise);
			addWatchValueReply(self, req, metadata, span.context);
		}
		// case 2: there is a watch in the map and it has the same value so just update version
		else if (metadata->value == req.value) {
			if (req.debugID.present()) {
				if (metadata->debugID.present()) {
					g_traceBatch.addAttach("WatchRequestCase2",
					                       req.debugID.get().first(),
					                       metadata->debugID.get().first(),
					                       req.spanContext.traceID,
					                       req.spanContext.spanID);
				} else {
					g_traceBatch.addEvent("WatchValueDebug",
					                      req.debugID.get().first(),
					                      "watchValueSendReply.Case2",
					                      req.spanContext.traceID,
					                      req.spanContext.spanID);
				}
			}

			if (req.version > metadata->version) {
				metadata->version = req.version;
				metadata->tags = req.tags;
				if (req.debugID.present()) {
					metadata->debugID = req.debugID;
				}
				metadata->spanContext = req.spanContext;
			}

			addWatchValueReply(self, req, metadata, span.context);
		}
		// case 3: version in map has a lower version so trigger watch and create a new entry in map
		else if (req.version > metadata->version) {
			self->deleteWatchMetadata(req.key.contents());
			metadata->versionPromise.send(req.version);
			metadata->watch_impl.cancel();

			metadata = makeReference<ServerWatchMetadata>(
			    req.key, req.value, req.version, req.tags, req.debugID, req.spanContext);
			KeyRef key = self->setWatchMetadata(metadata);
			metadata->watch_impl = forward(watchWaitForValueChange(self, span.context, key), metadata->versionPromise);

			addWatchValueReply(self, req, metadata, span.context);
		}
		// case 4: version in the map is higher so immediately trigger watch
		else if (req.version < metadata->version) {
			CODE_PROBE(true, "watch version in map is higher so trigger watch (case 4)");
			req.reply.send(WatchValueReply{ metadata->version });
		}
		// case 5: watch value differs but their versions are the same (rare case) so check with the SS
		else {
			CODE_PROBE(true, "watch version in the map is the same but value is different (case 5)");
			while (true) {
				try {
					Version latest = self->version.get();
					options.debugID = metadata->debugID;

					GetValueRequest getReq(
					    span.context, metadata->key, latest, metadata->tags, options, VersionVector());
					Future<Void> getValue = getValueQ(self, getReq);
					GetValueReply reply = co_await getReq.reply.getFuture();
					metadata = self->getWatchMetadata(req.key.contents());

					if (metadata.isValid() && reply.value != metadata->value) { // valSS != valMap
						self->deleteWatchMetadata(req.key.contents());
						metadata->versionPromise.send(req.version);
						metadata->watch_impl.cancel();
					}

					if (reply.value == req.value) { // valSS == valreq
						metadata = makeReference<ServerWatchMetadata>(
						    req.key, req.value, req.version, req.tags, req.debugID, req.spanContext);
						KeyRef key = self->setWatchMetadata(metadata);
						metadata->watch_impl =
						    forward(watchWaitForValueChange(self, span.context, key), metadata->versionPromise);
						addWatchValueReply(self, req, metadata, span.context);
					} else {
						req.reply.send(WatchValueReply{ latest });
					}
					break;
				} catch (Error& e) {
					if (e.code() != error_code_transaction_too_old) {
						if (!canReplyWith(e))
							throw e;
						self->sendErrorWithPenalty(req.reply, e, self->getPenalty());
						break;
					}
					CODE_PROBE(
					    true, "Reading a watched key failed with transaction_too_old case 5", probe::decoration::rare);
				}
			}
		}
	}
}

Future<Void> serveWatchValueRequests(StorageServer* self, FutureStream<WatchValueRequest> watchValue) {
	PromiseStream<WatchValueRequest> stream;
	getCurrentLineage()->modify(&TransactionLineage::operation) = TransactionLineage::Operation::WatchValue;
	self->actors.add(serveWatchValueRequestsImpl(self, stream.getFuture()));

	while (true) {
		WatchValueRequest req = co_await watchValue;
		// TODO: fast load balancing?
		if (self->shouldRead(req)) {
			self->actors.add(watchValueWaitForVersion(self, req, stream));
		}
	}
}

// Change feed related message handlers that exist but do nothing.
// The reason for these existing is that we do not want to change the StorageServerInterface
// to remove change feed related interfaces.  Figure out how to do that later.
Future<Void> serveChangeFeedStreamRequests(StorageServer* self,
                                           FutureStream<ChangeFeedStreamRequest> changeFeedStream) {
	while (true) {
		ChangeFeedStreamRequest req = co_await changeFeedStream;
		TraceEvent(SevWarn, "serveChangeFeedStreamRequests").detail("Unexpected", "Invocation");
	}
}

Future<Void> serveOverlappingChangeFeedsRequests(StorageServer* self,
                                                 FutureStream<OverlappingChangeFeedsRequest> overlappingChangeFeeds) {
	while (true) {
		OverlappingChangeFeedsRequest req = co_await overlappingChangeFeeds;
		TraceEvent(SevWarn, "serveOverlappingChangeFeedsRequests").detail("Unexpected", "Invocation");
	}
}

Future<Void> serveChangeFeedPopRequests(StorageServer* self, FutureStream<ChangeFeedPopRequest> changeFeedPops) {
	while (true) {
		ChangeFeedPopRequest req = co_await changeFeedPops;
		TraceEvent(SevWarn, "serveChangeFeedPopRequests").detail("Unexpected", "Invocation");
	}
}

Future<Void> serveChangeFeedVersionUpdateRequests(
    StorageServer* self,
    FutureStream<ChangeFeedVersionUpdateRequest> changeFeedVersionUpdate) {
	while (true) {
		ChangeFeedVersionUpdateRequest req = co_await changeFeedVersionUpdate;
		TraceEvent(SevWarn, "serveChangeFeedVersionUpdateRequests").detail("Unexpected", "Invocation");
	}
}

Future<Void> storageEngineConsistencyCheck(StorageServer* self) {
	if (SERVER_KNOBS->STORAGE_SHARD_CONSISTENCY_CHECK_INTERVAL <= 0.0) {
		co_return;
	}

	if (self->storage.getKeyValueStoreType() != KeyValueStoreType::SSD_SHARDED_ROCKSDB) {
		co_return;
	}

	while (true) {
		co_await delay(SERVER_KNOBS->STORAGE_SHARD_CONSISTENCY_CHECK_INTERVAL);
		// Only validate when storage server and storage engine are expected to have the same shard mapping.
		while (!self->pendingAddRanges.empty() || !self->pendingRemoveRanges.empty()) {
			co_await delay(5.0);
		}

		CoalescedKeyRangeMap<std::string> currentShards;
		std::unordered_map<std::string, int> teamShardCount;
		currentShards.insert(allKeys, "");
		auto fullRange = self->shards.ranges();
		for (auto it = fullRange.begin(); it != fullRange.end(); ++it) {
			if (!it.value()) {
				continue;
			}
			if (it.value()->assigned()) {
				currentShards.insert(it.range(), format("%016llx", it.value()->getShardId()));
				teamShardCount[it.value()->getTeamId()]++;
			}
		}

		for (const auto& kv : teamShardCount) {
			TraceEvent("StorageServerTeamShardCount").detail("TeamId", kv.first).detail("ShardCount", kv.second);
		}

		auto kvShards = self->storage.getExistingRanges();

		TraceEvent(SevInfo, "StorageEngineConsistencyCheckStarted").log();

		auto kvRanges = kvShards.ranges();
		for (auto it = kvRanges.begin(); it != kvRanges.end(); ++it) {
			if (it.value().empty()) {
				continue;
			}

			for (auto v : currentShards.intersectingRanges(it.range())) {
				if (v.value().empty()) {
					TraceEvent(SevWarn, "MissingShardSS").detail("Range", v.range()).detail("ShardIdKv", it.value());
				} else if (v.value() != it.value()) {
					TraceEvent(SevWarn, "ShardMismatch")
					    .detail("Range", v.range())
					    .detail("ShardIdKv", it.value())
					    .detail("ShardIdSs", v.value());
				}
			}
		}

		for (auto it : currentShards.ranges()) {
			if (it.value().empty()) {
				continue;
			}

			for (auto v : kvShards.intersectingRanges(it.range())) {
				if (v.value().empty()) {
					TraceEvent(SevWarn, "MissingShardKv").detail("Range", v.range()).detail("ShardIdSS", it.value());
				}
			}
		}

		TraceEvent(SevInfo, "StorageEngineConsistencyCheckComplete");
	}
}

Future<Void> reportStorageServerState(StorageServer* self) {
	if (!SERVER_KNOBS->REPORT_DD_METRICS) {
		co_return;
	}

	while (true) {
		co_await delay(SERVER_KNOBS->DD_METRICS_REPORT_INTERVAL);

		const auto numRunningFetchKeys = self->currentRunningFetchKeys.numRunning();
		if (numRunningFetchKeys == 0) {
			continue;
		}

		const auto longestRunningFetchKeys = self->currentRunningFetchKeys.longestTime();

		auto level = SevInfo;
		if (longestRunningFetchKeys.first >= SERVER_KNOBS->FETCH_KEYS_TOO_LONG_TIME_CRITERIA) {
			level = SevWarnAlways;
		}

		TraceEvent(level, "FetchKeysCurrentStatus", self->thisServerID)
		    .detail("Timestamp", now())
		    .detail("LongestRunningTime", longestRunningFetchKeys.first)
		    .detail("StartKey", longestRunningFetchKeys.second.begin)
		    .detail("EndKey", longestRunningFetchKeys.second.end)
		    .detail("NumRunning", numRunningFetchKeys);
	}
}

Future<Void> serveGetShardStateRequests(StorageServer* self, FutureStream<GetShardStateRequest> getShardState) {
	while (true) {
		GetShardStateRequest req = co_await getShardState;
		if (req.mode == GetShardStateRequest::NO_WAIT) {
			if (self->isReadable(req.keys))
				req.reply.send(GetShardStateReply{ self->version.get(), self->durableVersion.get() });
			else
				req.reply.sendError(wrong_shard_server());
		} else {
			self->actors.add(getShardStateQ(self, req));
		}
	}
}

Future<Void> serveGetQueuingMetricsRequests(StorageServer* self,
                                            FutureStream<StorageQueuingMetricsRequest> getQueuingMetricsRequests) {
	while (true) {
		StorageQueuingMetricsRequest req = co_await getQueuingMetricsRequests;
		getQueuingMetrics(self, req);
	}
}

Future<Void> serveGetKeyValueStoreTypeRequests(StorageServer* self,
                                               FutureStream<ReplyPromise<KeyValueStoreType>> getKeyValueStoreType) {
	while (true) {
		ReplyPromise<KeyValueStoreType> reply = co_await getKeyValueStoreType;
		reply.send(self->storage.getKeyValueStoreType());
	}
}

Future<Void> serveGetCheckpointRequests(StorageServer* self, FutureStream<GetCheckpointRequest> getCheckpoint) {
	while (true) {
		GetCheckpointRequest req = co_await getCheckpoint;
		self->actors.add(getCheckpointQ(self, req));
	}
}

Future<Void> serveFetchCheckpointRequests(StorageServer* self, FutureStream<FetchCheckpointRequest> fetchCheckpoint) {
	while (true) {
		FetchCheckpointRequest req = co_await fetchCheckpoint;
		self->actors.add(fetchCheckpointQ(self, req));
	}
}

Future<Void> serveUpdateCommitCostRequests(StorageServer* self,
                                           FutureStream<UpdateCommitCostRequest> updateCommitCostRequest) {
	while (true) {
		UpdateCommitCostRequest req = co_await updateCommitCostRequest;
		// Ratekeeper might change with a new ID. In this case, always accept the data.
		if (req.ratekeeperID != self->busiestWriteTagContext.ratekeeperID) {
			TraceEvent("RatekeeperIDChange")
			    .detail("OldID", self->busiestWriteTagContext.ratekeeperID)
			    .detail("OldLastUpdateTime", self->busiestWriteTagContext.lastUpdateTime)
			    .detail("NewID", req.ratekeeperID)
			    .detail("LastUpdateTime", req.postTime);
			self->busiestWriteTagContext.ratekeeperID = req.ratekeeperID;
			self->busiestWriteTagContext.lastUpdateTime = -1;
			self->busiestWriteTagContext.wasIdleLastUpdate = false;
		}
		// In case we received an old request/duplicate request, due to, e.g. network problem
		ASSERT(req.postTime > 0);
		if (req.postTime < self->busiestWriteTagContext.lastUpdateTime) {
			continue;
		}

		self->busiestWriteTagContext.lastUpdateTime = req.postTime;
		if (req.reported || !self->busiestWriteTagContext.wasIdleLastUpdate) {
			TraceEvent("BusiestWriteTag", self->thisServerID)
			    .trackLatest(self->busiestWriteTagContext.busiestWriteTagTrackingKey)
			    .detail("Elapsed", req.elapsed)
			    .detail("Tag", req.busiestTag)
			    .detail("TagOps", req.opsSum)
			    .detail("TagCost", req.costSum)
			    .detail("TotalCost", req.totalWriteCosts)
			    .detail("Reported", req.reported);
		}
		self->busiestWriteTagContext.wasIdleLastUpdate = !req.reported;

		req.reply.send(Void());
	}
}

Future<Void> serveFetchCheckpointKeyValuesRequests(
    StorageServer* self,
    FutureStream<FetchCheckpointKeyValuesRequest> fetchCheckpointKeyValues) {
	while (true) {
		FetchCheckpointKeyValuesRequest req = co_await fetchCheckpointKeyValues;
		self->actors.add(fetchCheckpointKeyValuesQ(self, req));
	}
}

Future<Void> serveAuditStorageRequests(StorageServer* self, FutureStream<AuditStorageRequest> auditStorage) {
	while (true) {
		AuditStorageRequest req = co_await auditStorage;
		// Check req
		if (!req.id.isValid() || !req.ddId.isValid() || req.range.empty() ||
		    req.getType() == AuditType::ValidateLocationMetadata) {
			// ddId is used when persist progress
			TraceEvent(g_network->isSimulated() ? SevError : SevWarnAlways,
			           "AuditRequestInvalid") // unexpected
			    .detail("AuditRange", req.range)
			    .detail("DDId", req.ddId)
			    .detail("AuditId", req.id)
			    .detail("AuditType", req.getType());
			req.reply.sendError(audit_storage_cancelled());
			continue;
		}
		// Start the new audit task
		if (req.getType() == AuditType::ValidateHA || req.getType() == AuditType::ValidateReplica) {
			self->actors.add(auditStorageShardReplicaQ(self, req));
		} else if (req.getType() == AuditType::ValidateStorageServerShard) {
			self->actors.add(auditStorageServerShardQ(self, req));
		} else if (req.getType() == AuditType::ValidateRestore) {
			self->actors.add(auditRestoreQ(self, req));
		} else if (req.getType() == AuditType::RangeDigest) {
			self->actors.add(auditRangeDigestQ(self, req));
		} else {
			req.reply.sendError(not_implemented());
		}
	}
}

Future<Void> serveBulkDumpRequests(StorageServer* self, FutureStream<BulkDumpRequest> bulkDump) {
	while (true) {
		BulkDumpRequest req = co_await bulkDump;
		TraceEvent(bulkLoadVerboseEventSev(), "SSBulkDumpRequestReceived", self->thisServerID)
		    .detail("BulkDumpRequest", req.toString());
		self->actors.add(bulkDumpQ(self, req));
	}
}

Future<Void> serveGetHotShardsRequests(StorageServer* self, FutureStream<GetHotShardsRequest> getHotShards) {
	while (true) {
		GetHotShardsRequest req = co_await getHotShards;
		struct ComparePair {
			bool operator()(const std::pair<KeyRange, int64_t>& lhs, const std::pair<KeyRange, int64_t>& rhs) {
				return lhs.second > rhs.second;
			}
		};
		std::priority_queue<std::pair<KeyRange, int64_t>, std::vector<std::pair<KeyRange, int64_t>>, ComparePair>
		    topRanges;

		for (auto& s : self->shards.ranges()) {
			KeyRange keyRange = KeyRange(s.range());
			int64_t bytesWrittenPerKSecond = self->metrics.getHotShards(keyRange);
			if (systemKeys.intersects(keyRange) || (bytesWrittenPerKSecond <= SERVER_KNOBS->SHARD_MAX_BYTES_PER_KSEC)) {
				continue;
			}
			if (topRanges.size() < SERVER_KNOBS->HOT_SHARD_THROTTLING_TRACKED) {
				topRanges.push(std::make_pair(keyRange, bytesWrittenPerKSecond));
			} else if (bytesWrittenPerKSecond > topRanges.top().second) {
				topRanges.pop();
				topRanges.push(std::make_pair(keyRange, bytesWrittenPerKSecond));
			}
		}

		// TraceEvent(SevDebug, "ReceivedGetHotShards").detail("TopRanges", topRanges.size());
		GetHotShardsReply reply;

		while (!topRanges.empty()) {
			reply.hotShards.push_back(topRanges.top().first);
			topRanges.pop();
		}

		req.reply.send(reply);
	}
}

Future<Void> serveGetStorageCheckSumRequests(StorageServer* self, FutureStream<GetStorageCheckSumRequest> getCheckSum) {
	while (true) {
		GetStorageCheckSumRequest req = co_await getCheckSum;
		TraceEvent(SevError, "GetStorageCheckSumHasNotImplemented", self->thisServerID);
		req.reply.sendError(not_implemented());
	}
}

Future<Void> storageServerCore(StorageServer* self, StorageServerInterface ssi) {
	Future<Void> doUpdate = Void();
	bool updateReceived = false; // true iff the current update() actor assigned to doUpdate has already
	                             // received an update from the tlog
	// Request dispatch now runs in dedicated serving coroutines. Unlike the old multiplexing choose, those
	// request arrivals do not reset this timestamp, so SlowSSLoopx100 measures only storageServerCore's control
	// loop wakeups.
	double lastLoopResumeTime = now();
	Future<Void> dbInfoChange = Void();
	Future<Void> checkLastUpdate = Void();
	Future<Void> updateProcessStatsTimer = delay(SERVER_KNOBS->STORAGE_UPDATE_PROCESS_STATS_INTERVAL);

	self->actors.add(updateStorage(self));
	self->actors.add(waitFailureServer(ssi.waitFailure.getFuture()));
	self->actors.add(self->otherError.getFuture());
	self->actors.add(metricsCore(self, ssi));
	self->actors.add(logLongByteSampleRecovery(self->byteSampleRecovery));
	self->actors.add(checkBehind(self));
	self->actors.add(serveGetValueRequests(self, ssi.getValue.getFuture()));
	self->actors.add(serveGetKeyValuesRequests(self, ssi.getKeyValues.getFuture()));
	self->actors.add(serveGetMappedKeyValuesRequests(self, ssi.getMappedKeyValues.getFuture()));
	self->actors.add(serveGetKeyValuesStreamRequests(self, ssi.getKeyValuesStream.getFuture()));
	self->actors.add(serveGetKeyRequests(self, ssi.getKey.getFuture()));
	self->actors.add(serveWatchValueRequests(self, ssi.watchValue.getFuture()));
	self->actors.add(serveChangeFeedStreamRequests(self, ssi.changeFeedStream.getFuture()));
	self->actors.add(serveOverlappingChangeFeedsRequests(self, ssi.overlappingChangeFeeds.getFuture()));
	self->actors.add(serveChangeFeedPopRequests(self, ssi.changeFeedPop.getFuture()));
	self->actors.add(serveChangeFeedVersionUpdateRequests(self, ssi.changeFeedVersionUpdate.getFuture()));
	self->actors.add(serveGetShardStateRequests(self, ssi.getShardState.getFuture()));
	self->actors.add(serveGetQueuingMetricsRequests(self, ssi.getQueuingMetrics.getFuture()));
	self->actors.add(serveGetKeyValueStoreTypeRequests(self, ssi.getKeyValueStoreType.getFuture()));
	self->actors.add(serveGetCheckpointRequests(self, ssi.checkpoint.getFuture()));
	self->actors.add(serveFetchCheckpointRequests(self, ssi.fetchCheckpoint.getFuture()));
	self->actors.add(serveUpdateCommitCostRequests(self, ssi.updateCommitCostRequest.getFuture()));
	self->actors.add(serveFetchCheckpointKeyValuesRequests(self, ssi.fetchCheckpointKeyValues.getFuture()));
	self->actors.add(serveAuditStorageRequests(self, ssi.auditStorage.getFuture()));
	self->actors.add(serveBulkDumpRequests(self, ssi.bulkdump.getFuture()));
	self->actors.add(serveGetHotShardsRequests(self, ssi.getHotShards.getFuture()));
	self->actors.add(serveGetStorageCheckSumRequests(self, ssi.getCheckSum.getFuture()));
	self->actors.add(traceRole(Role::STORAGE_SERVER, ssi.id()));
	self->actors.add(reportStorageServerState(self));
	self->actors.add(storageEngineConsistencyCheck(self));

	self->transactionTagCounter.startNewInterval();
	self->actors.add(recurring(std::bind_front(&TransactionTagCounter::startNewInterval, &self->transactionTagCounter),
	                           SERVER_KNOBS->TAG_MEASUREMENT_INTERVAL));

	self->coreStarted.send(Void());

	while (true) {
		++self->counters.loops;

		double loopTopTime = now();
		double elapsedTime = loopTopTime - lastLoopResumeTime;
		if (elapsedTime > 0.050) {
			if (deterministicRandom()->random01() < 0.01)
				TraceEvent(SevWarn, "SlowSSLoopx100", self->thisServerID).detail("Elapsed", elapsedTime);
		}

		auto res =
		    co_await race(checkLastUpdate, dbInfoChange, doUpdate, updateProcessStatsTimer, self->actors.getResult());
		if (res.index() == 0) {

			lastLoopResumeTime = now();
			if (now() - self->lastUpdate >= CLIENT_KNOBS->NO_RECENT_UPDATES_DURATION) {
				self->noRecentUpdates.set(true);
				checkLastUpdate = delay(CLIENT_KNOBS->NO_RECENT_UPDATES_DURATION);
			} else {
				checkLastUpdate =
				    delay(std::max(CLIENT_KNOBS->NO_RECENT_UPDATES_DURATION - (now() - self->lastUpdate), 0.1));
			}
		} else if (res.index() == 1) {

			lastLoopResumeTime = now();
			CODE_PROBE(self->logSystem, "shardServer dbInfo changed");
			dbInfoChange = self->db->onChange();
			if (self->db->get().recoveryState >= RecoveryState::ACCEPTING_COMMITS) {
				self->logSystem = makeLogSystemConsumerFromServerDBInfo(self->thisServerID, self->db->get());
				if (self->logSystem) {
					if (self->db->get().logSystemConfig.recoveredAt.present()) {
						self->poppedAllAfter = self->db->get().logSystemConfig.recoveredAt.get();
					}
					self->logCursor = self->logSystem->peekSingle(
					    self->thisServerID, self->version.get() + 1, self->tag, self->history);
					self->popVersion(self->storageMinRecoverVersion + 1, true);
				}
				// If update() is waiting for results from the tlog, it might never get them, so needs to be
				// cancelled.  But if it is waiting later, cancelling it could cause problems (e.g. fetchKeys
				// that already committed to transitioning to waiting state)
				if (!updateReceived) {
					doUpdate = Void();
				}
			}

			Optional<LatencyBandConfig> newLatencyBandConfig = self->db->get().latencyBandConfig;
			if (newLatencyBandConfig.present() != self->latencyBandConfig.present() ||
			    (newLatencyBandConfig.present() &&
			     newLatencyBandConfig.get().readConfig != self->latencyBandConfig.get().readConfig)) {
				self->latencyBandConfig = newLatencyBandConfig;
				self->counters.readLatencyBands.clearBands();
				TraceEvent("LatencyBandReadUpdatingConfig").detail("Present", newLatencyBandConfig.present());
				if (self->latencyBandConfig.present()) {
					for (auto band : self->latencyBandConfig.get().readConfig.bands) {
						self->counters.readLatencyBands.addThreshold(band);
					}
				}
			}
		} else if (res.index() == 2) {

			lastLoopResumeTime = now();
			updateReceived = false;
			if (!self->logSystem)
				doUpdate = Never();
			else
				doUpdate = update(self, &updateReceived);
		} else if (res.index() == 3) {

			lastLoopResumeTime = now();
			updateProcessStats(self);
			updateProcessStatsTimer = delay(SERVER_KNOBS->STORAGE_UPDATE_PROCESS_STATS_INTERVAL);
		} else if (res.index() == 4) {

			ASSERT(false);
		} else {
			UNREACHABLE();
		}
	}
}

bool storageServerTerminated(StorageServer& self, IKeyValueStore* persistentData, Error const& e) {
	self.shuttingDown = true;

	// Clearing shards shuts down any fetchKeys actors; these may do things on cancellation that are best done with
	// self still valid
	self.addShard(ShardInfo::newNotAssigned(allKeys));

	// Dispose the IKVS (destroying its data permanently) only if this shutdown is definitely permanent.  Otherwise
	// just close it.
	if (e.code() == error_code_please_reboot) {
		// do nothing.
	} else if (e.code() == error_code_worker_removed || e.code() == error_code_recruitment_failed) {
		// SOMEDAY: could close instead of dispose if tss in quarantine gets removed so it could still be
		// investigated?
		TraceEvent("KVSRemoved", self.thisServerID).detail("Reason", e.name());
		persistentData->dispose();
	} else {
		persistentData->close();
	}

	if (e.code() == error_code_worker_removed || e.code() == error_code_recruitment_failed ||
	    e.code() == error_code_file_not_found || e.code() == error_code_actor_cancelled) {
		TraceEvent("StorageServerTerminated", self.thisServerID).errorUnsuppressed(e);
		return true;
	} else {
		return false;
	}
}

Future<Void> memoryStoreRecover(IKeyValueStore* store, Reference<IClusterConnectionRecord> connRecord, UID id) {
	if (store->getType() != KeyValueStoreType::MEMORY || connRecord.getPtr() == nullptr) {
		co_await Future<Void>(Never());
		co_return;
	}

	// create a temp client connect to DB
	Database cx = Database::createDatabase(connRecord, ApiVersion::LATEST_VERSION);

	auto tr = makeReference<ReadYourWritesTransaction>(cx);
	int noCanRemoveCount = 0;
	while (true) {
		{
			Optional<Error> err;
			try {
				tr->setOption(FDBTransactionOptions::PRIORITY_SYSTEM_IMMEDIATE);
				tr->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);

				bool canRemove = co_await canRemoveStorageServer(tr, id);
				if (!canRemove) {
					CODE_PROBE(true,
					           "it's possible that the caller had a transaction in flight that assigned keys to the "
					           "server. Wait for it to reverse its mistake.");
					co_await delayJittered(SERVER_KNOBS->REMOVE_RETRY_DELAY, TaskPriority::UpdateStorage);
					tr->reset();
					TraceEvent("RemoveStorageServerRetrying")
					    .detail("Count", noCanRemoveCount++)
					    .detail("ServerID", id)
					    .detail("CanRemove", canRemove);
				} else {
					co_return;
				}
			} catch (Error& e) {
				err = e;
			}
			if (err.present()) {
				co_await tr->onError(err.get());
				TraceEvent("RemoveStorageServerRetrying").error(err.get());
			}
		}
	}
}

Future<Void> replaceInterface(StorageServer* self, StorageServerInterface ssi) {
	ASSERT(!ssi.isTss());
	Transaction tr(self->cx);

	while (true) {
		Future<Void> infoChanged = self->db->onChange();
		Reference<CommitProxyInfo> commitProxies(new CommitProxyInfo(self->db->get().client.commitProxies));
		auto res = co_await race(
		    commitProxies->size() ? basicLoadBalance(commitProxies,
		                                             &CommitProxyInterface::getStorageServerRejoinInfo,
		                                             GetStorageServerRejoinInfoRequest(ssi.id(), ssi.locality.dcId()))
		                          : Never(),
		    infoChanged);
		if (res.index() == 1) {
			continue;
		}
		if (res.index() != 0) {
			UNREACHABLE();
		}

		GetStorageServerRejoinInfoReply rep = std::get<0>(std::move(res));
		Error err;
		try {
			tr.reset();
			tr.setOption(FDBTransactionOptions::PRIORITY_SYSTEM_IMMEDIATE);
			tr.setOption(FDBTransactionOptions::LOCK_AWARE);
			tr.setVersion(rep.version);

			tr.addReadConflictRange(singleKeyRange(serverListKeyFor(ssi.id())));
			tr.addReadConflictRange(singleKeyRange(serverTagKeyFor(ssi.id())));
			tr.addReadConflictRange(serverTagHistoryRangeFor(ssi.id()));
			tr.addReadConflictRange(singleKeyRange(tagLocalityListKeyFor(ssi.locality.dcId())));

			tr.set(serverListKeyFor(ssi.id()), serverListValue(ssi));

			if (rep.newLocality) {
				tr.addReadConflictRange(tagLocalityListKeys);
				tr.set(tagLocalityListKeyFor(ssi.locality.dcId()), tagLocalityListValue(rep.newTag.get().locality));
			}

			// this only should happen if SS moved datacenters
			if (rep.newTag.present()) {
				KeyRange conflictRange = singleKeyRange(serverTagConflictKeyFor(rep.newTag.get()));
				tr.addReadConflictRange(conflictRange);
				tr.addWriteConflictRange(conflictRange);
				tr.setOption(FDBTransactionOptions::FIRST_IN_BATCH);
				tr.set(serverTagKeyFor(ssi.id()), serverTagValue(rep.newTag.get()));
				tr.atomicOp(
				    serverTagHistoryKeyFor(ssi.id()), serverTagValue(rep.tag), MutationRef::SetVersionstampedKey);
			}

			if (!rep.history.empty() && rep.history.back().first < self->version.get()) {
				tr.clear(serverTagHistoryRangeBefore(ssi.id(), self->version.get()));
			}

			auto commitRes = co_await race(tr.commit(), infoChanged);
			if (commitRes.index() == 1) {
				continue;
			}
			if (commitRes.index() != 0) {
				UNREACHABLE();
			}

			self->history = rep.history;
			if (rep.newTag.present()) {
				self->tag = rep.newTag.get();
				self->history.insert(self->history.begin(), std::make_pair(tr.getCommittedVersion(), rep.tag));
			} else {
				self->tag = rep.tag;
			}
			self->allHistory = self->history;

			TraceEvent("SSTag", self->thisServerID).detail("MyTag", self->tag.toString());
			for (auto it : self->history) {
				TraceEvent("SSHistory", self->thisServerID).detail("Ver", it.first).detail("Tag", it.second.toString());
			}

			if (!self->history.empty() && buggify()) {
				TraceEvent("SSHistoryReboot", self->thisServerID).log();
				throw please_reboot();
			}

			break;
		} catch (Error& e) {
			err = e;
		}
		co_await tr.onError(err);
	}
}

Future<Void> replaceTSSInterface(StorageServer* self, StorageServerInterface ssi) {
	// RYW for KeyBackedMap
	auto tr = makeReference<ReadYourWritesTransaction>(self->cx);
	KeyBackedMap<UID, UID> tssMapDB = KeyBackedMap<UID, UID>(tssMappingKeys.begin);

	ASSERT(ssi.isTss());

	while (true) {
		Error err;
		try {
			Tag myTag;

			tr->reset();
			tr->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
			tr->setOption(FDBTransactionOptions::PRIORITY_SYSTEM_IMMEDIATE);
			tr->setOption(FDBTransactionOptions::LOCK_AWARE);

			Optional<Value> pairTagValue = co_await tr->get(serverTagKeyFor(self->tssPairID.get()));

			if (!pairTagValue.present()) {
				CODE_PROBE(true, "Race where tss was down, pair was removed, tss starts back up");
				TraceEvent("StorageServerWorkerRemoved", self->thisServerID).detail("Reason", "TssPairMissing");
				throw worker_removed();
			}

			myTag = decodeServerTagValue(pairTagValue.get());

			tr->addReadConflictRange(singleKeyRange(serverListKeyFor(ssi.id())));
			tr->set(serverListKeyFor(ssi.id()), serverListValue(ssi));

			// add itself back to tss mapping
			if (!self->isTSSInQuarantine()) {
				tssMapDB.set(tr, self->tssPairID.get(), ssi.id());
			}

			co_await tr->commit();
			self->tag = myTag;
			break;
		} catch (Error& e) {
			err = e;
		}
		co_await tr->onError(err);
	}
}

Future<Void> storageInterfaceRegistration(StorageServer* self,
                                          StorageServerInterface ssi,
                                          Optional<Future<Void>> readyToAcceptRequests) {
	if (readyToAcceptRequests.present()) {
		co_await readyToAcceptRequests.get();
		ssi.startAcceptingRequests();
	} else {
		ssi.stopAcceptingRequests();
	}

	if (self->isTss()) {
		co_await replaceTSSInterface(self, ssi);
	} else {
		co_await replaceInterface(self, ssi);
	}
}

Future<Void> rocksdbLogCleaner(std::string folder) {
	std::replace(folder.begin(), folder.end(), '/', '_');
	if (!folder.empty() && folder[0] == '_') {
		folder.erase(0, 1);
	}
	try {
		while (true) {
			co_await delayJittered(SERVER_KNOBS->STORAGE_ROCKSDB_LOG_CLEAN_UP_DELAY);
			TraceEvent("CleanUpRocksDBLogs").detail("LogPrefix", folder);
			auto logFiles = platform::listFiles(SERVER_KNOBS->LOG_DIRECTORY);
			for (const auto& f : logFiles) {
				if (f.find(folder) != std::string::npos) {
					auto filePath = joinPath(SERVER_KNOBS->LOG_DIRECTORY, f);
					auto t = fileModifiedTime(filePath);
					if (now() - t > SERVER_KNOBS->STORAGE_ROCKSDB_LOG_TTL) {
						deleteFile(filePath);
						TraceEvent("DeleteRocksDBLog").detail("FileName", f);
					}
				}
			}
		}
	} catch (Error& e) {
		if (e.code() != error_code_actor_cancelled) {
			TraceEvent(SevError, "RocksDBLogCleanerError").errorUnsuppressed(e);
		}
	}
}

// for creating a new storage server
Future<Void> storageServer(IKeyValueStore* persistentData,
                           StorageServerInterface ssi,
                           Tag seedTag,
                           Version startVersion,
                           Version tssSeedVersion,
                           ReplyPromise<InitializeStorageReply> recruitReply,
                           Reference<AsyncVar<ServerDBInfo> const> db,
                           std::string folder) {
	StorageServer self(persistentData, db, ssi);
	self.shardAware = persistentData->shardAware();
	Future<Void> ssCore;
	self.initialClusterVersion = startVersion;
	if (ssi.isTss()) {
		self.setTssPair(ssi.tssPairID.get());
		ASSERT(self.isTss());
	}
	static_assert(sizeof(self) < 16384, "FastAlloc doesn't allow allocations larger than 16KB");
	TraceEvent("StorageServerInitProgress", ssi.id())
	    .detail("EngineType", self.storage.getKeyValueStoreType().toString())
	    .detail("Size", sizeof(self))
	    .detail("Step", "4.StartInit");

	self.sk = serverKeysPrefixFor(self.tssPairID.present() ? self.tssPairID.get() : self.thisServerID)
	              .withPrefix(systemKeys.begin); // FFFF/serverKeys/[this server]/
	self.folder = folder;
	self.checkpointFolder = joinPath(self.folder, serverCheckpointFolder);
	self.fetchedCheckpointFolder = joinPath(self.folder, fetchedCheckpointFolder);
	self.bulkDumpFolder = joinPath(self.folder, serverBulkDumpFolder);
	self.bulkLoadFolder = joinPath(self.folder, serverBulkLoadFolder);
	self.fetchKeysSstFolder = joinPath(self.folder, serverFetchKeysSstFolder);
	self.actors.add(rocksdbLogCleaner(folder));

	{
		Error err;
		try {
			co_await self.storage.init();
			TraceEvent("StorageServerInitProgress", ssi.id())
			    .detail("EngineType", self.storage.getKeyValueStoreType().toString())
			    .detail("Step", "5.StorageInited");
			co_await self.storage.commit();
			TraceEvent("StorageServerInitProgress", ssi.id())
			    .detail("EngineType", self.storage.getKeyValueStoreType().toString())
			    .detail("Step", "6.StorageCommitted");
			++self.counters.kvCommits;

			platform::createDirectory(self.checkpointFolder);
			platform::createDirectory(self.fetchedCheckpointFolder);

			clearFileFolder(self.bulkDumpFolder, self.thisServerID, /*ignoreError=*/false);
			clearFileFolder(self.bulkLoadFolder, self.thisServerID, /*ignoreError=*/false);
			clearFileFolder(self.fetchKeysSstFolder, self.thisServerID, /*ignoreError=*/false);

			if (seedTag == invalidTag) {
				ssi.startAcceptingRequests();
				self.registerInterfaceAcceptingRequests.send(Void());

				// Might throw recruitment_failed in case of simultaneous master failure
				std::pair<Version, Tag> verAndTag = co_await addStorageServer(self.cx, ssi);
				TraceEvent("StorageServerInitProgress", ssi.id())
				    .detail("EngineType", self.storage.getKeyValueStoreType().toString())
				    .detail("Step", "8.StorageServerAdded");

				self.tag = verAndTag.second;
				if (ssi.isTss()) {
					self.setInitialVersion(tssSeedVersion);
				} else {
					self.setInitialVersion(verAndTag.first - 1);
				}

				TraceEvent("StorageServerInitProgress", ssi.id())
				    .detail("EngineType", self.storage.getKeyValueStoreType().toString())
				    // This is an intentionally useless detail to avoid renumbering things.
				    .detail("Step", "9.SomeLinesOfCodeExecuted");
			} else {
				self.tag = seedTag;
			}

			self.storage.makeNewStorageServerDurable(self.shardAware);
			co_await self.storage.commit();
			TraceEvent("StorageServerInitProgress", ssi.id())
			    .detail("EngineType", self.storage.getKeyValueStoreType().toString())
			    .detail("Step", "10.NewStorageServerDurable");
			++self.counters.kvCommits;

			self.interfaceRegistered =
			    storageInterfaceRegistration(&self, ssi, self.registerInterfaceAcceptingRequests.getFuture());
			co_await delay(0);

			TraceEvent("StorageServerInit", ssi.id())
			    .detail("EngineType", self.storage.getKeyValueStoreType().toString())
			    .detail("Version", self.version.get())
			    .detail("SeedTag", seedTag.toString())
			    .detail("TssPair", ssi.isTss() ? ssi.tssPairID.get().toString() : "");
			InitializeStorageReply rep;
			rep.interf = ssi;
			rep.addedVersion = self.version.get();
			recruitReply.send(rep);
			self.byteSampleRecovery = Void();
			TraceEvent("StorageServerInitProgress", ssi.id())
			    .detail("EngineType", self.storage.getKeyValueStoreType().toString())
			    .detail("Step", "11.RecruitReplied");

			ssCore = storageServerCore(&self, ssi);
			co_await ssCore;

			throw internal_error();
		} catch (Error& e) {
			err = e;
		}
		// If we die with an error before replying to the recruitment request, send the error to the recruiter
		// (ClusterController, and from there to the DataDistributionTeamCollection)
		if (!recruitReply.isSet())
			recruitReply.sendError(recruitment_failed());

		// If the storage server dies while something that uses self is still on the stack,
		// we want that actor to complete before we terminate and that memory goes out of scope

		self.ssLock->halt();

		self.moveInShards.clear();

		if (storageServerTerminated(self, persistentData, err)) {
			ssCore.cancel();
			self.actors = ActorCollection(false);
			co_await delay(0);
			co_return;
		}
		ssCore.cancel();
		self.actors = ActorCollection(false);
		try {
			co_await delay(0);
		} catch (Error& cleanupError) {
			// A rollback keeps the KVS open for its rebooter, which cannot reclaim it after cancellation.
			if (cleanupError.code() == error_code_actor_cancelled && err.code() == error_code_please_reboot) {
				persistentData->close();
			}
			throw;
		}
		throw err;
	}
}

// for recovering an existing storage server
Future<Void> storageServer(IKeyValueStore* persistentData,
                           StorageServerInterface ssi,
                           Reference<AsyncVar<ServerDBInfo> const> db,
                           std::string folder,
                           Promise<Void> recovered,
                           Reference<IClusterConnectionRecord> connRecord) {
	StorageServer self(persistentData, db, ssi);
	Future<Void> ssCore;
	self.folder = folder;
	self.checkpointFolder = joinPath(self.folder, serverCheckpointFolder);
	self.fetchedCheckpointFolder = joinPath(self.folder, fetchedCheckpointFolder);
	self.bulkDumpFolder = joinPath(self.folder, serverBulkDumpFolder);
	self.bulkLoadFolder = joinPath(self.folder, serverBulkLoadFolder);
	self.fetchKeysSstFolder = joinPath(self.folder, serverFetchKeysSstFolder);

	if (!directoryExists(self.checkpointFolder)) {
		TraceEvent(SevWarnAlways, "SSRebootCheckpointDirNotExists", self.thisServerID);
		platform::createDirectory(self.checkpointFolder);
	}
	if (!directoryExists(self.fetchedCheckpointFolder)) {
		TraceEvent(SevWarnAlways, "SSRebootFetchedCheckpointDirNotExists", self.thisServerID);
		platform::createDirectory(self.fetchedCheckpointFolder);
	}

	clearFileFolder(self.bulkDumpFolder, self.thisServerID, /*ignoreError=*/false);
	clearFileFolder(self.bulkLoadFolder, self.thisServerID, /*ignoreError=*/false);
	clearFileFolder(self.fetchKeysSstFolder, self.thisServerID, /*ignoreError=*/false);

	self.actors.add(rocksdbLogCleaner(folder));
	Error err;
	try {
		double start = now();
		TraceEvent("StorageServerRebootStart", self.thisServerID).log();

		co_await self.storage.init();
		// after a rollback there might be uncommitted changes.
		// for memory storage engine type, wait until recovery is done before commit
		auto res =
		    co_await race(self.storage.commit(), memoryStoreRecover(persistentData, connRecord, self.thisServerID));
		if (res.index() == 1) {
			TraceEvent("DisposeStorageServer", self.thisServerID).log();
			throw worker_removed();
		} else if (res.index() != 0) {
			UNREACHABLE();
		}

		++self.counters.kvCommits;

		bool ok = co_await self.storage.restoreDurableState();
		if (!ok) {
			if (recovered.canBeSet())
				recovered.send(Void());
			co_return;
		}
		TraceEvent("SSTimeRestoreDurableState", self.thisServerID).detail("TimeTaken", now() - start);

		// if this is a tss storage file, use that as source of truth for this server being a tss instead of the
		// presence of the tss pair key in the storage engine
		if (ssi.isTss()) {
			ASSERT(self.isTss());
			ssi.tssPairID = self.tssPairID.get();
		} else {
			ASSERT(!self.isTss());
		}

		ASSERT(self.thisServerID == ssi.id());

		self.sk = serverKeysPrefixFor(self.tssPairID.present() ? self.tssPairID.get() : self.thisServerID)
		              .withPrefix(systemKeys.begin); // FFFF/serverKeys/[this server]/

		TraceEvent("StorageServerReboot", self.thisServerID).detail("Version", self.version.get());

		if (recovered.canBeSet())
			recovered.send(Void());

		Future<Void> f = storageInterfaceRegistration(&self, ssi, {});
		co_await delay(0);
		ErrorOr<Void> e = co_await errorOr(f);
		if (e.isError()) {
			throw f.getError();
		}

		self.interfaceRegistered =
		    storageInterfaceRegistration(&self, ssi, self.registerInterfaceAcceptingRequests.getFuture());
		co_await delay(0);

		TraceEvent("StorageServerStartingCore", self.thisServerID).detail("TimeTaken", now() - start);

		ssCore = storageServerCore(&self, ssi);
		co_await ssCore;

		throw internal_error();
	} catch (Error& e) {
		err = e;
	}

	self.ssLock->halt();

	if (self.byteSampleRecovery.isValid()) {
		self.byteSampleRecovery.cancel();
	}

	if (recovered.canBeSet())
		recovered.send(Void());

	// If the storage server dies while something that uses self is still on the stack,
	// we want that actor to complete before we terminate and that memory goes out of scope
	if (storageServerTerminated(self, persistentData, err)) {
		ssCore.cancel();
		self.actors = ActorCollection(false);
		co_await delay(0);
		co_return;
	}
	ssCore.cancel();
	self.actors = ActorCollection(false);
	try {
		co_await delay(0);
	} catch (Error& cleanupError) {
		// A rollback keeps the KVS open for its rebooter, which cannot reclaim it after cancellation.
		if (cleanupError.code() == error_code_actor_cancelled && err.code() == error_code_please_reboot) {
			persistentData->close();
		}
		throw;
	}
	throw err;
}

#ifndef __INTEL_COMPILER
#pragma endregion
#endif

/*
4 Reference count
4 priority
24 pointers
8 lastUpdateVersion
2 updated, replacedPointer
--
42 PTree overhead

8 Version insertVersion
--
50 VersionedMap overhead

12 KeyRef
12 ValueRef
1  isClear
--
25 payload


50 overhead
25 payload
21 structure padding
32 allocator rounds up
---
128 allocated

To reach 64, need to save: 11 bytes + all padding

Possibilities:
-8 Combine lastUpdateVersion, insertVersion?
-2 Fold together updated, replacedPointer, isClear bits
-3 Fold away updated, replacedPointer, isClear
-8 Move value lengths into arena
-4 Replace priority with H(pointer)
-12 Compress pointers (using special allocator)
-4 Modular lastUpdateVersion (make sure no node survives 4 billion updates)
*/

void versionedMapTest() {
	VersionedMap<int, int> vm;

	printf("SS Ptree node is %zu bytes\n", sizeof(StorageServer::VersionedData::PTreeT));

	const int NSIZE = sizeof(VersionedMap<int, int>::PTreeT);
	const int ASIZE = NSIZE <= 64 ? 64 : nextFastAllocatedSize(NSIZE);

	auto before = FastAllocator<ASIZE>::getTotalMemory();

	for (int v = 1; v <= 1000; ++v) {
		vm.createNewVersion(v);
		for (int i = 0; i < 1000; i++) {
			int k = deterministicRandom()->randomInt(0, 2000000);
			/*for(int k2=k-5; k2<k+5; k2++)
			    if (vm.atLatest().find(k2) != vm.atLatest().end())
			        vm.erase(k2);*/
			vm.erase(k - 5, k + 5);
			vm.insert(k, v);
		}
	}

	auto after = FastAllocator<ASIZE>::getTotalMemory();

	int count = 0;
	for (auto i = vm.latestBegin(); i != vm.latestEnd(); ++i)
		++count;

	printf("PTree node is %d bytes, allocated as %d bytes\n", NSIZE, ASIZE);
	printf("%d distinct after %d insertions\n", count, 1000 * 1000);
	printf("Memory used: %f MB\n", (after - before) / 1e6);
}
