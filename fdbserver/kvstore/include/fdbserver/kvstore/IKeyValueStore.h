/*
 * IKeyValueStore.h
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

#ifndef FDBSERVER_KVSTORE_IKEYVALUESTORE_H
#define FDBSERVER_KVSTORE_IKEYVALUESTORE_H
#pragma once

#include "flow/Trace.h"
#include "fdbclient/FDBTypes.h"
#include "fdbclient/StorageCheckpoint.h"
#include "fdbclient/IClosable.h"
#include "fdbclient/KeyRangeMap.h"
#include "flow/flow.h"

struct CheckpointRequest {
	const Version version; // The FDB version at which the checkpoint is created.
	const std::vector<KeyRange> ranges; // Keyranges this checkpoint must contain.
	const CheckpointFormat format;
	const UID checkpointID;
	const std::string checkpointDir; // The local directory where the checkpoint file will be created.

	CheckpointRequest(const Version version,
	                  const std::vector<KeyRange>& ranges,
	                  const CheckpointFormat format,
	                  const UID& id,
	                  const std::string& checkpointDir)
	  : version(version), ranges(ranges), format(format), checkpointID(id), checkpointDir(checkpointDir) {}
};

class IKeyValueStore : public IClosable {
public:
	virtual KeyValueStoreType getType() const = 0;
	virtual bool getReplaceContent() const { return false; };
	// Returns true if the KV store supports shards, i.e., implements addRange(), removeRange(), and
	// persistRangeMapping().
	virtual bool shardAware() const { return false; }
	// Returns true if the store supports external SST file ingestion.
	virtual bool supportsSstIngestion() const { return false; }
	virtual void set(KeyValueRef keyValue, const Arena* arena = nullptr) = 0;
	virtual void clear(KeyRangeRef range, const Arena* arena = nullptr) = 0;
	virtual Future<Void> canCommit() { return Void(); }
	virtual Future<Void> commit(
	    bool sequential = false) = 0; // returns when prior sets and clears are (atomically) durable

	virtual Future<Optional<Value>> readValue(KeyRef key, Optional<ReadOptions> options = Optional<ReadOptions>()) = 0;

	// Like readValue(), but returns only the first maxLength bytes of the value if it is longer
	virtual Future<Optional<Value>> readValuePrefix(KeyRef key,
	                                                int maxLength,
	                                                Optional<ReadOptions> options = Optional<ReadOptions>()) = 0;

	// If rowLimit>=0, reads first rows sorted ascending, otherwise reads last rows sorted descending
	// The total size of the returned value (less the last entry) will be less than byteLimit
	virtual Future<RangeResult> readRange(KeyRangeRef keys,
	                                      int rowLimit = 1 << 30,
	                                      int byteLimit = 1 << 30,
	                                      Optional<ReadOptions> options = Optional<ReadOptions>()) = 0;

	// Shard management APIs.
	// Adds key range to a physical shard.
	virtual Future<Void> addRange(KeyRangeRef range, std::string id, bool active = true) { return Void(); }

	// Removes a key range from KVS and returns a list of empty physical shards after the removal.
	virtual std::vector<std::string> removeRange(KeyRangeRef range) { return std::vector<std::string>(); }

	// Replace the specified range, the default implementation ignores `blockRange` and writes the key one by one.
	virtual Future<Void> replaceRange(KeyRange range, Standalone<VectorRef<KeyValueRef>> data) {
		int sinceYield = 0;
		KeyRangeRef rangeRef = range;
		if (rangeRef.empty()) {
			co_return;
		}
		clear(rangeRef);
		for (KeyValueRef const* kvItr = data.begin(); kvItr != data.end(); kvItr++) {
			set(*kvItr);
			if (++sinceYield > 1000) {
				co_await yield();
				sinceYield = 0;
			}
		}
	}

	// Marks a key range as active and prepares it for future read.
	virtual void markRangeAsActive(KeyRangeRef range) {}

	// Persists key range and physical shard mapping.
	virtual void persistRangeMapping(KeyRangeRef range, bool isAdd) {}

	// Returns key range to physical shard mapping.
	virtual CoalescedKeyRangeMap<std::string> getExistingRanges() { throw not_implemented(); }

	// To debug MEMORY_RADIXTREE type ONLY
	// Returns (1) how many key & value pairs have been inserted (2) how many nodes have been created (3) how many
	// key size is less than 12 bytes
	virtual std::tuple<size_t, size_t, size_t> getSize() const { return std::make_tuple(0, 0, 0); }

	// Returns the amount of free and total space for this store, in bytes
	virtual StorageBytes getStorageBytes() const = 0;

	virtual void logRecentRocksDBBackgroundWorkStats(UID ssId, std::string logReason) { throw not_implemented(); }

	virtual void resyncLog() {}

	virtual void enableSnapshot() {}

	// Create a checkpoint.
	virtual Future<CheckpointMetaData> checkpoint(const CheckpointRequest& request) { throw not_implemented(); }

	// Restore from a checkpoint.
	virtual Future<Void> restore(const std::vector<CheckpointMetaData>& checkpoints) { throw not_implemented(); }

	// Same as above, with a target shardId, and a list of target ranges, ranges must be a subset of the checkpoint
	// ranges.
	virtual Future<Void> restore(const std::string& shardId,
	                             const std::vector<KeyRange>& ranges,
	                             const std::vector<CheckpointMetaData>& checkpoints) {
		throw not_implemented();
	}

	// Delete a checkpoint.
	virtual Future<Void> deleteCheckpoint(const CheckpointMetaData& checkpoint) { throw not_implemented(); }

	// Compact a range of keys in the store
	virtual Future<Void> compactRange(KeyRangeRef range) { throw not_implemented(); }

	// Best effort: drops whole SST files lying entirely inside [range.begin, range.end), without rewriting data. May
	// drop nothing (engines without SST files, level-0 files, files partly outside the range), so callers that need the
	// range empty must also clear it. A range with no keys still has none afterwards. The caller must ensure no reader
	// still needs data in the range and no data to keep is being written into it. Runs after previously committed
	// writes.
	virtual Future<Void> deleteFilesInRange(KeyRangeRef range) { return Void(); }

	// Pending SST file APIs: SST files are written outside the store, then added to the store in one step.
	// `pathPrefix` names one set of pending files: the store writes them at "<pathPrefix>.0", "<pathPrefix>.1", and so
	// on. Returns true if the store implements the pending SST file calls below.
	virtual bool supportsPendingSSTIngestion() const { return false; }

	// Writes key-values into the pending SST files under `pathPrefix`, creating them as needed. Keys must be strictly
	// increasing, within one call and across calls for the same `pathPrefix`. Reads from the store don't return these
	// key-values until ingestPendingSSTFiles() adds them.
	virtual Future<Void> addToPendingSSTFiles(std::string pathPrefix, Standalone<VectorRef<KeyValueRef>> kvs) {
		throw not_implemented();
	}

	// Adds all the data in the pending SST files under `pathPrefix` to the store in one step, and removes those files.
	// Commit any earlier writes to the same keys first, such as a clear: writes that aren't committed yet are applied
	// after this, so they would hide the ingested data.
	virtual Future<Void> ingestPendingSSTFiles(std::string pathPrefix) { throw not_implemented(); }

	// Deletes the pending SST files under `pathPrefix`, if any. If an addToPendingSSTFiles() call for `pathPrefix` is
	// still running, the data it writes is deleted too.
	virtual Future<Void> abortPendingSSTFiles(std::string pathPrefix) { throw not_implemented(); }

	// Deletes the pending SST files of every pathPrefix. Runs after the store's earlier calls, so an add or ingest that
	// is already queued finishes first.
	virtual Future<Void> abortAllPendingSSTFiles() { throw not_implemented(); }

	// Clears `range` like clear(). Returns whether it wrote a clear.
	virtual bool clearIfNotEmpty(KeyRangeRef range) {
		clear(range);
		return true;
	}

	// Like clear(), but always deletes the whole range, including keys that an ingest adds before the next commit.
	// clear() may delete only the keys that are in the store at the time of the call.
	virtual void forceClearRange(KeyRangeRef range) { clear(range); }

	/*
	Concurrency contract
	    Causal consistency:
	        A read which begins after a commit ends sees the effects of the commit.
	        A read which ends before a commit begins does not see the effects of the commit.

	    Thus, a read returns a version as of a call to commit which began before the read ends such that no subsequent
	commit ended before the read begins:

	        commit()		// can't be this version (subsequent commit ends before read begins)
	            endcommit()
	        commit()		// could be this or any later version (no subsequent commit ends before read begins)
	            endcommit()
	        commit()
	        read()
	*/
	// `init()` MUST be idempotent as it will be called more than once on a KeyValueStore in case
	// of a rollback.
	virtual Future<Void> init() { return Void(); }

	// the files in localFileSets.
	// Throws an error if the store does not support SST ingestion or if ingestion fails.
	// It is the responsibility of the caller to ensure the directory exists and the fileSetMap is valid.
	virtual Future<Void> ingestSSTFiles(std::shared_ptr<BulkLoadFileSetKeyMap> localFileSets) {
		throw not_implemented();
	}

protected:
	virtual ~IKeyValueStore() = default;
};

FDB_BOOLEAN_PARAM(CheckChecksums);
FDB_BOOLEAN_PARAM(CheckIntegrity);
FDB_BOOLEAN_PARAM(DisableSnapshot);
FDB_BOOLEAN_PARAM(ReplaceContent);
FDB_BOOLEAN_PARAM(ExactRecovery);

extern IKeyValueStore* keyValueStoreSQLite(std::string const& filename,
                                           UID logID,
                                           KeyValueStoreType storeType,
                                           CheckChecksums = CheckChecksums::False,
                                           CheckIntegrity = CheckIntegrity::False);
extern IKeyValueStore* keyValueStoreRedwoodV1(std::string const& filename,
                                              UID logID,
                                              Reference<AsyncVar<struct ServerDBInfo> const> db = {},
                                              int64_t pageCacheBytes = 0);
extern IKeyValueStore* keyValueStoreRocksDB(std::string const& path,
                                            UID logID,
                                            KeyValueStoreType storeType,
                                            CheckChecksums = CheckChecksums::False,
                                            CheckIntegrity = CheckIntegrity::False);
extern IKeyValueStore* keyValueStoreShardedRocksDB(std::string const& path,
                                                   UID logID,
                                                   KeyValueStoreType storeType,
                                                   CheckChecksums = CheckChecksums::False,
                                                   CheckIntegrity = CheckIntegrity::False);
extern IKeyValueStore* keyValueStoreMemory(std::string const& basename,
                                           UID logID,
                                           int64_t memoryLimit,
                                           std::string ext = "fdq",
                                           KeyValueStoreType storeType = KeyValueStoreType::MEMORY);
extern IKeyValueStore* keyValueStoreLogSystem(class IDiskQueue* queue,
                                              Reference<AsyncVar<struct ServerDBInfo> const> db,
                                              UID logID,
                                              int64_t memoryLimit,
                                              DisableSnapshot,
                                              ReplaceContent,
                                              ExactRecovery);

IKeyValueStore* openKVStore(KeyValueStoreType storeType,
                            std::string const& filename,
                            UID logID,
                            int64_t memoryLimit,
                            bool checkChecksums = false,
                            bool checkIntegrity = false,
                            Reference<AsyncVar<struct ServerDBInfo> const> db = {},
                            int64_t pageCacheBytes = 0);
#endif
