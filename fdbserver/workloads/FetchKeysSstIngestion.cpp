/*
 * FetchKeysSstIngestion.cpp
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

// Tests how storage servers take in and give up key ranges: fetchKeys writing fetched data into pending SST files and
// ingesting them, and a server deleting the SST files of a range it no longer owns. Writers keep changing keys while
// ranges move. The workload knows what every key must hold, and compares that with what the client reads and with
// what each replica returns when read directly.

#include <algorithm>
#include <iterator>
#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "fdbclient/FDBOptions.g.h"
#include "fdbclient/KeyRangeMap.h"
#include "fdbclient/ManagementAPI.actor.h"
#include "fdbclient/NativeAPI.actor.h"
#include "fdbclient/StorageServerInterface.h"
#include "fdbclient/SystemData.h"
#include "fdbrpc/SimulatorProcessInfo.h"
#include "fdbrpc/simulator.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/MoveKeys.actor.h"
#include "fdbserver/QuietDatabase.h"
#include "fdbserver/StorageServerUtils.h"
#include "fdbserver/workloads/workloads.actor.h"
#include "flow/IRandom.h"
#include "flow/Platform.h"
#include "flow/flow.h"
#include "flow/Coroutines.h"

namespace {

// One change a writer transaction makes: a set of `key`, or a clear of `range`.
struct WriteOp {
	bool isSet = false;
	Key key;
	Value value;
	KeyRange range;

	static WriteOp set(Key key, Value value) {
		WriteOp op;
		op.isSet = true;
		op.key = std::move(key);
		op.value = std::move(value);
		return op;
	}

	static WriteOp clear(KeyRange range) {
		WriteOp op;
		op.range = std::move(range);
		return op;
	}
};

// A shard and the storage servers that serve it.
struct ShardReplicas {
	KeyRange range;
	std::vector<StorageServerInterface> servers;
};

std::string describeValue(Optional<ValueRef> value) {
	if (!value.present()) {
		return "missing";
	}
	// Values start with "<index>.<generation>.", so the start says which write the value came from.
	return format(
	    "%d bytes: %s", value.get().size(), printable(value.get().substr(0, std::min(value.get().size(), 40))).c_str());
}

} // namespace

struct FetchKeysSstIngestionWorkload : TestWorkload {
	static constexpr auto NAME = "FetchKeysSstIngestion";

	// What the mover does in one round. Each one reaches different parts of fetchKeys and of shard removal.
	enum Scenario {
		// One move. Depending on the range: many pending SST groups, fetch splits, or blocks without keys.
		MoveToNewTeam,
		// A range with no keys at all, so every block clear is skipped and nothing is ingested.
		MoveEmptyRange,
		// A -> B -> A. Back on A, the stale data still in A's files must stay hidden. Moving back quickly makes A skip
		// deleting the files of the removed range; moving back later lets the delete run first.
		MoveAwayAndBack,
		// Moves a narrow range out of a larger one. Deleting the narrow range's files must not drop its neighbors.
		MoveNarrowRangeOut,
		// Starts a move, then moves the same keys elsewhere, which cancels the first fetch and its pending files.
		CancelFetch,
		// Reboots a destination server during the fetch. Its pending files stay on disk until it starts again.
		RebootDestination,
		// Moves several ranges at once, so fetches and ingests run side by side on the same servers.
		ConcurrentMoves,
		ScenarioCount
	};
	static constexpr const char* scenarioNames[ScenarioCount] = { "MoveToNewTeam",   "MoveEmptyRange",
		                                                          "MoveAwayAndBack", "MoveNarrowRangeOut",
		                                                          "CancelFetch",     "RebootDestination",
		                                                          "ConcurrentMoves" };

	// Trace at most this many mismatches; the first one already fails the test.
	static constexpr int kMaxMismatchEvents = 20;
	// Reads of a shard's replicas that fail, for example while a replica reboots, before that shard is skipped.
	static constexpr int kMaxShardReadAttempts = 10;

	const bool enabled;
	double testDuration;
	int nodeCount;
	int writerCount;
	int minValueBytes;
	int maxValueBytes;
	double bigValueProbability;
	int emptyChunkKeys;
	double emptyChunkProbability;
	double writeMeanDelay;
	bool manualMoves;
	double verifyInterval;
	double verifyAfterMoveProbability;
	bool checkPendingSstFiles;
	double pendingSstFileTimeout;
	Key keyPrefix;
	KeyRange dataKeys;
	KeyRange markerKeys;

	// What the data keys hold once no writer transaction is running. Changed only after a commit is known to have
	// succeeded.
	std::map<Key, Value> expectedKeyValues;
	uint64_t nextGeneration = 0;

	// verify() pauses the writers, so that expectedKeyValues matches the database at every later read version.
	AsyncVar<bool> writesPaused;
	AsyncVar<int> writesInFlight;
	FlowLock verifyLock;
	bool stopWriting = false;

	DatabaseConfiguration configuration;
	MoveKeysLock moveKeysLock;
	FlowLock moveKeysLockRefresh;

	bool pass = true;
	int mismatchesReported = 0;
	int64_t transactionsCommitted = 0;
	int64_t verifications = 0;
	int64_t replicaShardChecks = 0;
	int64_t replicaShardsSkipped = 0;
	int64_t reboots = 0;
	std::vector<int64_t> scenarioRuns;

	explicit FetchKeysSstIngestionWorkload(WorkloadContext const& wcx)
	  : TestWorkload(wcx), enabled(!clientId && g_network->isSimulated()), verifyLock(1), moveKeysLockRefresh(1),
	    scenarioRuns(ScenarioCount, 0) {
		testDuration = getOption(options, "testDuration"_sr, 120.0);
		nodeCount = std::max(1, getOption(options, "nodeCount"_sr, 20000));
		writerCount = std::clamp(getOption(options, "writerCount"_sr, 4), 1, nodeCount);
		minValueBytes = getOption(options, "minValueBytes"_sr, 16);
		maxValueBytes = std::max(minValueBytes, getOption(options, "maxValueBytes"_sr, 1000));
		bigValueProbability = getOption(options, "bigValueProbability"_sr, 0.01);
		emptyChunkKeys = std::max(1, getOption(options, "emptyChunkKeys"_sr, 500));
		emptyChunkProbability = getOption(options, "emptyChunkProbability"_sr, 0.2);
		writeMeanDelay = getOption(options, "writeMeanDelay"_sr, 0.02);
		manualMoves = getOption(options, "manualMoves"_sr, true);
		verifyInterval = getOption(options, "verifyInterval"_sr, 20.0);
		verifyAfterMoveProbability = getOption(options, "verifyAfterMoveProbability"_sr, 0.3);
		checkPendingSstFiles = getOption(options, "checkPendingSstFiles"_sr, true);
		pendingSstFileTimeout = getOption(options, "pendingSstFileTimeout"_sr, 300.0);
		keyPrefix = getOption(options, "keyPrefix"_sr, "fetchKeysSstIngestion/"_sr);
		dataKeys = prefixRange(keyPrefix.withSuffix("data/"_sr));
		markerKeys = prefixRange(keyPrefix.withSuffix("marker/"_sr));
	}

	void disableFailureInjectionWorkloads(std::set<std::string>& out) const override {
		// RandomMoveKeys would take the moveKeys lock from the mover. Attrition could kill servers for good while data
		// distribution is off, and the mover reboots servers itself.
		if (manualMoves) {
			out.insert({ "RandomMoveKeys", "Attrition" });
		}
	}

	Future<Void> setup(Database const& cx) override {
		if (!enabled) {
			return Void();
		}
		return loadData(cx);
	}

	Future<Void> start(Database const& cx) override {
		if (!enabled) {
			return Void();
		}
		return run(cx);
	}

	Future<bool> check(Database const& cx) override {
		if (!enabled) {
			return true;
		}
		return checkAll(cx);
	}

	double getCheckTimeout() const override { return pendingSstFileTimeout + 3000; }

	void getMetrics(std::vector<PerfMetric>& m) override {
		m.emplace_back("Transactions committed", transactionsCommitted, Averaged::False);
		m.emplace_back("Verifications", verifications, Averaged::False);
		m.emplace_back("Replica shard checks", replicaShardChecks, Averaged::False);
		m.emplace_back("Replica shards skipped", replicaShardsSkipped, Averaged::False);
		m.emplace_back("Reboots", reboots, Averaged::False);
		for (int s = 0; s < ScenarioCount; ++s) {
			m.emplace_back(scenarioNames[s], scenarioRuns[s], Averaged::False);
		}
	}

	// Keys and values.

	Key dataKey(int index) const { return dataKeys.begin.withSuffix(StringRef(format("%08d", index))); }

	// The data keys with indexes in [begin, end). The first and last ranges extend to the ends of dataKeys.
	KeyRange dataRange(int begin, int end) const {
		const Key beginKey = begin <= 0 ? Key(dataKeys.begin) : dataKey(begin);
		const Key endKey = end >= nodeCount ? Key(dataKeys.end) : dataKey(end);
		return KeyRangeRef(beginKey, endKey);
	}

	Value newValue(int index) {
		std::string value = format("%d.%llu.", index, static_cast<unsigned long long>(nextGeneration++));
		const int size = deterministicRandom()->random01() < bigValueProbability
		                     ? deterministicRandom()->randomInt(10000, 50001)
		                     : deterministicRandom()->randomInt(minValueBytes, maxValueBytes + 1);
		if (size > static_cast<int>(value.size())) {
			value += deterministicRandom()->randomAlphaNumeric(size - static_cast<int>(value.size()));
		}
		return Value(StringRef(value));
	}

	void applyToExpected(const WriteOp& op) {
		if (op.isSet) {
			expectedKeyValues[op.key] = op.value;
		} else {
			expectedKeyValues.erase(expectedKeyValues.lower_bound(op.range.begin),
			                        expectedKeyValues.lower_bound(op.range.end));
		}
	}

	// Loads the data keys, leaving some chunks of emptyChunkKeys keys empty. Clears what an earlier run left first.
	Future<Void> loadData(Database cx) {
		int index = 0;
		bool chunkEmpty = false;
		bool first = true;
		while (index < nodeCount) {
			std::vector<WriteOp> ops;
			int64_t bytes = 0;
			while (index < nodeCount && bytes < 500000 && ops.size() < 1000) {
				if (index % emptyChunkKeys == 0) {
					chunkEmpty = deterministicRandom()->random01() < emptyChunkProbability;
				}
				if (!chunkEmpty) {
					ops.push_back(WriteOp::set(dataKey(index), newValue(index)));
					bytes += ops.back().key.size() + ops.back().value.size();
				}
				++index;
			}
			Transaction tr(cx);
			while (true) {
				Error err;
				try {
					// Every write here is the same on a retry, so a retry after commit_unknown_result is harmless.
					if (first) {
						tr.clear(dataKeys);
						tr.clear(markerKeys);
					}
					for (const auto& op : ops) {
						tr.set(op.key, op.value);
					}
					co_await tr.commit();
					break;
				} catch (Error& e) {
					err = e;
				}
				co_await tr.onError(err);
			}
			first = false;
			for (const auto& op : ops) {
				applyToExpected(op);
			}
		}
		TraceEvent("FetchKeysSstIngestionLoaded").detail("Keys", expectedKeyValues.size()).detail("Range", dataKeys);
	}

	// Writers.

	// Counts a writer transaction from before it starts until expectedKeyValues has its changes.
	struct InFlightWrite {
		AsyncVar<int>& count;
		explicit InFlightWrite(AsyncVar<int>& count) : count(count) { count.set(count.get() + 1); }
		~InFlightWrite() { count.set(count.get() - 1); }
	};

	// Random changes to the keys with indexes in [lo, hi).
	std::vector<WriteOp> randomWriteOps(int lo, int hi) {
		std::vector<WriteOp> ops;
		const int count = deterministicRandom()->randomInt(1, 8);
		for (int i = 0; i < count; ++i) {
			const double r = deterministicRandom()->random01();
			const int k = deterministicRandom()->randomInt(lo, hi);
			if (r < 0.45) {
				ops.push_back(WriteOp::set(dataKey(k), newValue(k)));
			} else if (r < 0.6) {
				// The key may already be gone.
				ops.push_back(WriteOp::clear(singleKeyRange(dataKey(k))));
			} else if (r < 0.75) {
				ops.push_back(WriteOp::clear(dataRange(k, std::min(hi, k + deterministicRandom()->randomInt(1, 100)))));
			} else if (r < 0.95) {
				// Fill a run of keys, so that cleared parts get keys again.
				const int end = std::min(hi, k + deterministicRandom()->randomInt(1, 50));
				for (int j = k; j < end; ++j) {
					ops.push_back(WriteOp::set(dataKey(j), newValue(j)));
				}
			} else {
				// Empty a large part, so that fetches meet long runs without keys.
				ops.push_back(
				    WriteOp::clear(dataRange(k, std::min(hi, k + deterministicRandom()->randomInt(100, 1000)))));
			}
		}
		return ops;
	}

	// Commits `ops` exactly once. Each try first reads `marker`: if it already holds `sequence`, an earlier try that
	// ended in commit_unknown_result was committed. The read also makes a try conflict with an earlier try that
	// commits after this try's read version.
	Future<Void> commitOnce(Database cx, Key marker, Value sequence, std::vector<WriteOp> ops) {
		Transaction tr(cx);
		while (true) {
			Error err;
			try {
				Optional<Value> committed = co_await tr.get(marker);
				if (committed.present() && committed.get() == sequence) {
					co_return;
				}
				for (const auto& op : ops) {
					if (op.isSet) {
						tr.set(op.key, op.value);
					} else {
						tr.clear(op.range);
					}
				}
				tr.set(marker, sequence);
				co_await tr.commit();
				co_return;
			} catch (Error& e) {
				err = e;
			}
			co_await tr.onError(err);
		}
	}

	// Writer `writerIndex` is the only one that changes its share of the keys, so its changes apply in commit order.
	Future<Void> writer(Database cx, int writerIndex) {
		const int lo = static_cast<int64_t>(nodeCount) * writerIndex / writerCount;
		const int hi = static_cast<int64_t>(nodeCount) * (writerIndex + 1) / writerCount;
		const Key marker = markerKeys.begin.withSuffix(StringRef(format("%d", writerIndex)));
		int64_t sequence = 0;
		double lastTime = now();
		while (!stopWriting) {
			if (writesPaused.get()) {
				co_await writesPaused.onChange();
				continue;
			}
			{
				InFlightWrite inFlight(writesInFlight);
				std::vector<WriteOp> ops = randomWriteOps(lo, hi);
				co_await commitOnce(cx, marker, BinaryWriter::toValue(++sequence, Unversioned()), ops);
				for (const auto& op : ops) {
					applyToExpected(op);
				}
				++transactionsCommitted;
			}
			co_await poisson(&lastTime, writeMeanDelay);
		}
	}

	// Verification.

	// Pauses the writers while it exists.
	struct PausedWrites {
		AsyncVar<bool>& paused;
		explicit PausedWrites(AsyncVar<bool>& paused) : paused(paused) { paused.set(true); }
		~PausedWrites() { paused.set(false); }
	};

	void reportMismatch(const char* source,
	                    UID server,
	                    KeyRef key,
	                    Optional<ValueRef> expected,
	                    Optional<ValueRef> actual) {
		pass = false;
		if (++mismatchesReported > kMaxMismatchEvents) {
			return;
		}
		TraceEvent(SevError, "FetchKeysSstIngestionMismatch")
		    .detail("Source", source)
		    .detail("Server", server)
		    .detail("Key", key)
		    .detail("Expected", describeValue(expected))
		    .detail("Actual", describeValue(actual));
	}

	// Reports each key in `range` where `actual`, the key-values read from `range`, differs from expectedKeyValues.
	void compareWithExpected(VectorRef<KeyValueRef> actual, KeyRange range, const char* source, UID server) {
		auto expected = expectedKeyValues.lower_bound(range.begin);
		const auto expectedEnd = expectedKeyValues.lower_bound(range.end);
		int i = 0;
		while (expected != expectedEnd || i < actual.size()) {
			if (expected == expectedEnd || (i < actual.size() && actual[i].key < expected->first)) {
				reportMismatch(source, server, actual[i].key, Optional<ValueRef>(), actual[i].value);
				++i;
			} else if (i == actual.size() || expected->first < actual[i].key) {
				reportMismatch(source, server, expected->first, expected->second, Optional<ValueRef>());
				++expected;
			} else {
				if (actual[i].value != expected->second) {
					reportMismatch(source, server, expected->first, expected->second, actual[i].value);
				}
				++i;
				++expected;
			}
		}
	}

	// Compares expectedKeyValues with a client read of all data keys, then with each replica of `replicaRanges`.
	Future<Void> verify(Database cx, std::vector<KeyRange> replicaRanges) {
		co_await verifyLock.take();
		FlowLock::Releaser releaser(verifyLock);
		PausedWrites paused(writesPaused);
		while (writesInFlight.get() > 0) {
			co_await writesInFlight.onChange();
		}
		++verifications;
		co_await verifyThroughClient(cx);
		for (const auto& range : replicaRanges) {
			co_await verifyReplicas(cx, range);
		}
	}

	// The caller must pause the writers.
	Future<Void> verifyThroughClient(Database cx) {
		Transaction tr(cx);
		Standalone<VectorRef<KeyValueRef>> actual;
		Key begin = dataKeys.begin;
		while (true) {
			Error err;
			try {
				RangeResult rows = co_await tr.getRange(KeyRangeRef(begin, dataKeys.end), GetRangeLimits(1000));
				actual.append_deep(actual.arena(), rows.begin(), rows.size());
				if (!rows.more) {
					break;
				}
				begin = rows.getReadThrough();
				continue;
			} catch (Error& e) {
				err = e;
			}
			// With the writers paused, a new read version sees the same data, so the rows read so far stay valid.
			co_await tr.onError(err);
		}
		compareWithExpected(actual, dataKeys, "Client", UID());
	}

	// The shards in `range` and the live servers that serve them, from keyServers.
	Future<std::vector<ShardReplicas>> getShardReplicas(Database cx, KeyRange range) {
		Transaction tr(cx);
		while (true) {
			Error err;
			try {
				tr.setOption(FDBTransactionOptions::PRIORITY_SYSTEM_IMMEDIATE);
				tr.setOption(FDBTransactionOptions::READ_SYSTEM_KEYS);
				tr.setOption(FDBTransactionOptions::LOCK_AWARE);
				RangeResult shards =
				    co_await krmGetRanges(&tr, keyServersPrefix, range, CLIENT_KNOBS->TOO_MANY, CLIENT_KNOBS->TOO_MANY);
				RangeResult uidToTag = co_await tr.getRange(serverTagKeys, CLIENT_KNOBS->TOO_MANY);
				std::vector<std::pair<KeyRange, std::vector<UID>>> sources;
				std::set<UID> serverIds;
				for (int i = 0; i + 1 < shards.size(); ++i) {
					std::vector<UID> src, dest;
					UID srcId, destId;
					decodeKeyServersValue(uidToTag, shards[i].value, src, dest, srcId, destId);
					serverIds.insert(src.begin(), src.end());
					sources.emplace_back(KeyRangeRef(shards[i].key, shards[i + 1].key), std::move(src));
				}
				std::vector<UID> ids(serverIds.begin(), serverIds.end());
				std::vector<Future<Optional<Value>>> entries;
				entries.reserve(ids.size());
				for (const UID& id : ids) {
					entries.push_back(tr.get(serverListKeyFor(id)));
				}
				co_await waitForAll(entries);
				std::map<UID, StorageServerInterface> interfaces;
				for (int i = 0; i < ids.size(); ++i) {
					if (entries[i].get().present()) {
						interfaces[ids[i]] = decodeServerListValue(entries[i].get().get());
					}
				}
				std::vector<ShardReplicas> result;
				for (auto& [shard, src] : sources) {
					ShardReplicas replicas;
					replicas.range = shard;
					for (const UID& id : src) {
						auto it = interfaces.find(id);
						if (it == interfaces.end()) {
							continue;
						}
						// A dead server can't answer. A rebooting one comes back; the next verification reads it.
						ISimulator::ProcessInfo* process = g_simulator->getProcessByAddress(it->second.address());
						if (process->failed || process->rebooting) {
							continue;
						}
						replicas.servers.push_back(it->second);
					}
					result.push_back(std::move(replicas));
				}
				co_return result;
			} catch (Error& e) {
				err = e;
			}
			co_await tr.onError(err);
		}
	}

	// Reads `range` at `version` straight from `server`.
	Future<ErrorOr<Standalone<VectorRef<KeyValueRef>>>> readFromServer(StorageServerInterface server,
	                                                                   KeyRange range,
	                                                                   Version version) {
		Standalone<VectorRef<KeyValueRef>> result;
		Key begin = range.begin;
		while (true) {
			GetKeyValuesRequest req;
			req.begin = firstGreaterOrEqual(begin);
			req.end = firstGreaterOrEqual(range.end);
			req.limit = 1000;
			req.limitBytes = CLIENT_KNOBS->REPLY_BYTE_LIMIT;
			req.version = version;
			req.tags = TagSet();
			ErrorOr<GetKeyValuesReply> reply = co_await server.getKeyValues.getReplyUnlessFailedFor(req, 2, 0);
			if (reply.isError()) {
				co_return reply.getError();
			}
			if (reply.get().error.present()) {
				co_return reply.get().error.get();
			}
			const VectorRef<KeyValueRef, VecSerStrategy::String>& data = reply.get().data;
			result.append_deep(result.arena(), data.begin(), data.size());
			if (!reply.get().more || data.empty()) {
				co_return result;
			}
			begin = keyAfter(data.back().key);
		}
	}

	// Reads the shard from each of its servers at one version and compares each with expectedKeyValues. Returns the
	// error if a server couldn't be read; a mismatch is reported, not returned. The caller must pause the writers.
	Future<Optional<Error>> verifyShard(Database cx, ShardReplicas shard) {
		Transaction tr(cx);
		Version version = invalidVersion;
		while (true) {
			Error err;
			try {
				tr.setOption(FDBTransactionOptions::PRIORITY_SYSTEM_IMMEDIATE);
				tr.setOption(FDBTransactionOptions::LOCK_AWARE);
				version = co_await tr.getReadVersion();
				break;
			} catch (Error& e) {
				err = e;
			}
			co_await tr.onError(err);
		}
		std::vector<Future<ErrorOr<Standalone<VectorRef<KeyValueRef>>>>> reads;
		reads.reserve(shard.servers.size());
		for (const auto& server : shard.servers) {
			reads.push_back(readFromServer(server, shard.range, version));
		}
		co_await waitForAll(reads);
		for (const auto& read : reads) {
			if (read.get().isError()) {
				co_return read.get().getError();
			}
		}
		for (int i = 0; i < reads.size(); ++i) {
			compareWithExpected(reads[i].get().get(), shard.range, "Replica", shard.servers[i].id());
		}
		++replicaShardChecks;
		co_return Optional<Error>();
	}

	// Compares every replica of `range` with expectedKeyValues. The caller must pause the writers.
	Future<Void> verifyReplicas(Database cx, KeyRange range) {
		if (SERVER_KNOBS->ENABLE_VERSION_VECTOR) {
			// A direct read would need the client's version vector. The client read and the consistency check at the
			// end of the test still compare the data.
			co_return;
		}
		Key begin = range.begin;
		int failures = 0;
		while (begin < range.end) {
			std::vector<ShardReplicas> shards = co_await getShardReplicas(cx, KeyRangeRef(begin, range.end));
			ASSERT(!shards.empty());
			for (const auto& shard : shards) {
				Optional<Error> error = co_await verifyShard(cx, shard);
				if (error.present() && ++failures < kMaxShardReadAttempts) {
					// The shard may have moved, or a server is slow or rebooting. Look up its servers again.
					co_await delay(1.0);
					break;
				}
				if (error.present()) {
					TraceEvent(SevWarnAlways, "FetchKeysSstIngestionReplicaCheckSkipped")
					    .error(error.get())
					    .detail("Shard", shard.range);
					++replicaShardsSkipped;
				}
				failures = 0;
				begin = shard.range.end;
			}
		}
	}

	Future<Void> periodicVerifier(Database cx) {
		const std::vector<KeyRange> allData{ dataKeys };
		while (true) {
			co_await delay(verifyInterval * (0.5 + deterministicRandom()->random01()));
			co_await verify(cx, allData);
		}
	}

	// Data movement.

	// Indexes [begin, end) of a random run of at least `minKeys` keys: mostly small or medium, sometimes all keys.
	std::pair<int, int> randomIndexRange(int minKeys = 1) {
		minKeys = std::min(minKeys, nodeCount);
		const double r = deterministicRandom()->random01();
		if (r < 0.05) {
			return { 0, nodeCount };
		}
		const int maxKeys = r < 0.35 ? nodeCount / 100 : r < 0.85 ? nodeCount / 10 : nodeCount / 2;
		const int keys = deterministicRandom()->randomInt(minKeys, std::max(minKeys, maxKeys) + 1);
		const int begin = deterministicRandom()->randomInt(0, nodeCount - keys + 1);
		return { begin, begin + keys };
	}

	KeyRange randomRange() {
		auto [begin, end] = randomIndexRange();
		return dataRange(begin, end);
	}

	// Storage servers the mover can use: not TSS, alone on their address, and with a live process. Like
	// RandomMoveKeys, it skips servers sharing an address, since data distribution doesn't expect both to hold keys.
	Future<std::vector<StorageServerInterface>> usableStorageServers(Database cx) {
		std::vector<StorageServerInterface> servers = co_await getStorageServers(cx);
		std::map<NetworkAddress, int> serversPerAddress;
		for (const auto& server : servers) {
			++serversPerAddress[server.address()];
		}
		std::vector<StorageServerInterface> usable;
		for (const auto& server : servers) {
			if (server.isTss() || serversPerAddress[server.address()] > 1) {
				continue;
			}
			ISimulator::ProcessInfo* process = g_simulator->getProcessByAddress(server.address());
			if (process->failed || process->rebooting) {
				continue;
			}
			usable.push_back(server);
		}
		co_return usable;
	}

	// configuration.storageTeamSize servers in different zones and data halls, using servers in `avoid` only when
	// there aren't enough others. Empty if there aren't enough zones.
	std::vector<UID> randomTeam(std::vector<StorageServerInterface> servers, const std::vector<UID>& avoid) const {
		deterministicRandom()->randomShuffle(servers);
		std::stable_partition(servers.begin(), servers.end(), [&](const StorageServerInterface& s) {
			return std::find(avoid.begin(), avoid.end(), s.id()) == avoid.end();
		});
		std::vector<UID> team;
		std::set<Optional<Standalone<StringRef>>> zones;
		std::set<Optional<Standalone<StringRef>>> dataHalls;
		for (const auto& server : servers) {
			if (team.size() == configuration.storageTeamSize) {
				break;
			}
			if (zones.contains(server.locality.zoneId()) ||
			    (server.locality.dataHallId().present() && dataHalls.contains(server.locality.dataHallId()))) {
				continue;
			}
			zones.insert(server.locality.zoneId());
			dataHalls.insert(server.locality.dataHallId());
			team.push_back(server.id());
		}
		if (team.size() < configuration.storageTeamSize) {
			team.clear();
		}
		return team;
	}

	MoveKeysParams moveKeysParams(KeyRange keys,
	                              const std::vector<UID>& team,
	                              const MoveKeysLock& lock,
	                              const DDEnabledState* ddEnabledState,
	                              FlowLock* startMoveKeysParallelismLock,
	                              FlowLock* finishMoveKeysParallelismLock) {
		const UID dataMoveId = newDataMoveId(deterministicRandom()->randomUInt64(),
		                                     AssignEmptyRange(false),
		                                     DataMoveType::LOGICAL,
		                                     DataMovementReason::TEAM_HEALTHY,
		                                     UnassignShard(false));
		if (SERVER_KNOBS->SHARD_ENCODE_LOCATION_METADATA) {
			return MoveKeysParams(dataMoveId,
			                      std::vector<KeyRange>{ keys },
			                      team,
			                      team,
			                      lock,
			                      Promise<Void>(),
			                      startMoveKeysParallelismLock,
			                      finishMoveKeysParallelismLock,
			                      false,
			                      UID(),
			                      ddEnabledState,
			                      CancelConflictingDataMoves::True,
			                      Optional<BulkLoadTaskState>());
		}
		return MoveKeysParams(dataMoveId,
		                      keys,
		                      team,
		                      team,
		                      lock,
		                      Promise<Void>(),
		                      startMoveKeysParallelismLock,
		                      finishMoveKeysParallelismLock,
		                      false,
		                      UID(),
		                      ddEnabledState,
		                      CancelConflictingDataMoves::True,
		                      Optional<BulkLoadTaskState>());
	}

	// Takes the moveKeys lock again, unless another move already did after `used` stopped working.
	Future<Void> refreshMoveKeysLock(Database cx, MoveKeysLock used) {
		co_await moveKeysLockRefresh.take();
		FlowLock::Releaser releaser(moveKeysLockRefresh);
		if (moveKeysLock.myOwner != used.myOwner) {
			co_return;
		}
		// Data distribution may keep taking the lock for a while after it was turned off.
		co_await delay(1.0);
		moveKeysLock = co_await takeMoveKeysLock(cx, UID());
	}

	// Moves `keys` to `team` and returns once the move is done. Does nothing if `team` is empty, which randomTeam()
	// returns when it can't find enough zones. The caller may cancel it only right before starting a move that covers
	// all of `keys`.
	Future<Void> moveRange(Database cx, KeyRange keys, std::vector<UID> team) {
		if (team.empty()) {
			TraceEvent(SevWarn, "FetchKeysSstIngestionNoTeam").detail("Range", keys);
			co_return;
		}
		int reissues = 0;
		while (true) {
			const MoveKeysLock lock = moveKeysLock;
			Error err;
			try {
				DDEnabledState ddEnabledState;
				// Each move has its own locks: cleaning up a conflicting move takes a second permit while
				// startMoveShards holds the first, so moves sharing one lock can all wait on each other.
				FlowLock startMoveKeysParallelismLock(2);
				FlowLock finishMoveKeysParallelismLock(1);
				co_await moveKeys(cx,
				                  moveKeysParams(keys,
				                                 team,
				                                 lock,
				                                 &ddEnabledState,
				                                 &startMoveKeysParallelismLock,
				                                 &finishMoveKeysParallelismLock));
				TraceEvent("FetchKeysSstIngestionMoved").detail("Range", keys).detail("Team", describe(team));
				co_return;
			} catch (Error& e) {
				err = e;
			}
			if (err.code() == error_code_movekeys_conflict) {
				co_await refreshMoveKeysLock(cx, lock);
			} else if (retryableDataMoveError(err) && reissues < MOVE_MAX_REISSUES) {
				// The move didn't happen.
				++reissues;
				TraceEvent(SevWarn, "FetchKeysSstIngestionMoveReissued").error(err).detail("Range", keys);
			} else {
				throw err;
			}
		}
	}

	Future<std::vector<KeyRange>> moveToNewTeam(Database cx, std::vector<StorageServerInterface> servers) {
		const KeyRange keys = randomRange();
		const std::vector<UID> team = randomTeam(servers, {});
		co_await moveRange(cx, keys, team);
		co_return std::vector<KeyRange>{ keys };
	}

	Future<std::vector<KeyRange>> moveEmptyRange(Database cx, std::vector<StorageServerInterface> servers) {
		// The gap between two neighboring keys around a random index. Writers may add keys to it during the move.
		auto next = expectedKeyValues.lower_bound(dataKey(deterministicRandom()->randomInt(0, nodeCount)));
		const Key begin = next == expectedKeyValues.begin() ? Key(dataKeys.begin) : keyAfter(std::prev(next)->first);
		const Key end = next == expectedKeyValues.end() ? Key(dataKeys.end) : next->first;
		if (begin >= end) {
			co_return std::vector<KeyRange>();
		}
		const KeyRange keys = KeyRangeRef(begin, end);
		const std::vector<UID> team = randomTeam(servers, {});
		co_await moveRange(cx, keys, team);
		co_return std::vector<KeyRange>{ keys };
	}

	Future<std::vector<KeyRange>> moveAwayAndBack(Database cx, std::vector<StorageServerInterface> servers) {
		const KeyRange keys = randomRange();
		const std::vector<UID> first = randomTeam(servers, {});
		const std::vector<UID> second = randomTeam(servers, first);
		co_await moveRange(cx, keys, first);
		co_await moveRange(cx, keys, second);
		// A server deletes a removed range's files only after the removal is durable, which takes seconds.
		if (deterministicRandom()->coinflip()) {
			co_await delay(deterministicRandom()->random01() * 10.0);
		}
		co_await moveRange(cx, keys, first);
		co_return std::vector<KeyRange>{ keys };
	}

	Future<std::vector<KeyRange>> moveNarrowRangeOut(Database cx, std::vector<StorageServerInterface> servers) {
		if (nodeCount < 4) {
			co_return std::vector<KeyRange>();
		}
		auto [begin, end] = randomIndexRange(/*minKeys=*/4);
		// [innerBegin, innerEnd) leaves at least one key on each side.
		const int innerBegin = deterministicRandom()->randomInt(begin + 1, end - 1);
		const int innerEnd = deterministicRandom()->randomInt(innerBegin + 1, end);
		const KeyRange outer = dataRange(begin, end);
		const KeyRange inner = dataRange(innerBegin, innerEnd);
		const std::vector<UID> outerTeam = randomTeam(servers, {});
		co_await moveRange(cx, outer, outerTeam);
		co_await moveRange(cx, inner, randomTeam(servers, outerTeam));
		// Give the outer team time to delete the inner range's files before the neighbors are checked.
		co_await delay(deterministicRandom()->random01() * 10.0);
		const std::vector<KeyRange> outerRange{ outer };
		co_await verify(cx, outerRange);
		if (deterministicRandom()->coinflip()) {
			co_await moveRange(cx, inner, outerTeam);
		}
		co_return std::vector<KeyRange>{ outer };
	}

	Future<std::vector<KeyRange>> cancelFetch(Database cx, std::vector<StorageServerInterface> servers) {
		auto [begin, end] = randomIndexRange();
		const std::vector<UID> first = randomTeam(servers, {});
		Future<Void> firstMove = moveRange(cx, dataRange(begin, end), first);
		co_await delay(deterministicRandom()->random01());
		if (firstMove.isReady() && firstMove.isError()) {
			throw firstMove.getError();
		}
		// The second move covers all of the first one's keys, so dropping the first move here is allowed.
		firstMove = Future<Void>();
		if (deterministicRandom()->coinflip()) {
			begin = deterministicRandom()->randomInt(0, begin + 1);
			end = deterministicRandom()->randomInt(end, nodeCount + 1);
		}
		const KeyRange keys = dataRange(begin, end);
		co_await moveRange(cx, keys, randomTeam(servers, first));
		co_return std::vector<KeyRange>{ keys };
	}

	Future<std::vector<KeyRange>> rebootDestination(Database cx, std::vector<StorageServerInterface> servers) {
		const KeyRange keys = randomRange();
		const std::vector<UID> team = randomTeam(servers, {});
		Future<Void> move = moveRange(cx, keys, team);
		co_await delay(deterministicRandom()->random01() * 2.0);
		if (!move.isReady() && !team.empty()) {
			const UID victim = deterministicRandom()->randomChoice(team);
			auto server = std::find_if(
			    servers.begin(), servers.end(), [&](const StorageServerInterface& s) { return s.id() == victim; });
			ASSERT(server != servers.end());
			ISimulator::ProcessInfo* process = g_simulator->getProcessByAddress(server->address());
			if (!process->failed && !process->rebooting && process->isReliable() &&
			    !g_simulator->protectedAddresses.contains(server->address())) {
				TraceEvent("FetchKeysSstIngestionRebootDestination")
				    .detail("Server", victim)
				    .detail("Address", server->address())
				    .detail("Range", keys);
				++reboots;
				g_simulator->rebootProcess(process, ISimulator::KillType::RebootProcess);
			}
		}
		co_await move;
		co_return std::vector<KeyRange>{ keys };
	}

	Future<std::vector<KeyRange>> concurrentMoves(Database cx, std::vector<StorageServerInterface> servers) {
		// Disjoint ranges between sorted random cut points.
		std::vector<int> cuts;
		const int moves = deterministicRandom()->randomInt(2, 6);
		const int cutCount = 2 * moves;
		cuts.reserve(cutCount);
		for (int i = 0; i < cutCount; ++i) {
			cuts.push_back(deterministicRandom()->randomInt(0, nodeCount + 1));
		}
		std::sort(cuts.begin(), cuts.end());
		std::vector<KeyRange> ranges;
		std::vector<Future<Void>> pending;
		for (int i = 0; i + 1 < cuts.size(); i += 2) {
			if (cuts[i] < cuts[i + 1]) {
				ranges.push_back(dataRange(cuts[i], cuts[i + 1]));
				pending.push_back(moveRange(cx, ranges.back(), randomTeam(servers, {})));
			}
		}
		co_await waitForAll(pending);
		co_return ranges;
	}

	Future<std::vector<KeyRange>> runScenario(Database cx,
	                                          Scenario scenario,
	                                          std::vector<StorageServerInterface> servers) {
		switch (scenario) {
		case MoveToNewTeam:
			return moveToNewTeam(cx, std::move(servers));
		case MoveEmptyRange:
			return moveEmptyRange(cx, std::move(servers));
		case MoveAwayAndBack:
			return moveAwayAndBack(cx, std::move(servers));
		case MoveNarrowRangeOut:
			return moveNarrowRangeOut(cx, std::move(servers));
		case CancelFetch:
			return cancelFetch(cx, std::move(servers));
		case RebootDestination:
			return rebootDestination(cx, std::move(servers));
		case ConcurrentMoves:
			return concurrentMoves(cx, std::move(servers));
		case ScenarioCount:
			break;
		}
		UNREACHABLE();
	}

	// Runs one scenario after another until cancelled. The caller must have turned data distribution off.
	Future<Void> mover(Database cx) {
		moveKeysLock = co_await takeMoveKeysLock(cx, UID());
		while (true) {
			std::vector<StorageServerInterface> servers = co_await usableStorageServers(cx);
			if (randomTeam(servers, {}).empty()) {
				// Not enough live servers in different zones, for example while some reboot.
				co_await delay(1.0);
				continue;
			}
			const Scenario scenario = static_cast<Scenario>(deterministicRandom()->randomInt(0, ScenarioCount));
			TraceEvent("FetchKeysSstIngestionScenario").detail("Scenario", scenarioNames[scenario]);
			std::vector<KeyRange> moved = co_await runScenario(cx, scenario, std::move(servers));
			++scenarioRuns[scenario];
			if (!moved.empty() && deterministicRandom()->random01() < verifyAfterMoveProbability) {
				co_await verify(cx, moved);
			}
		}
	}

	// Test phases.

	Future<Void> run(Database cx) {
		configuration = co_await getDatabaseConfiguration(cx);
		// Like RandomMoveKeys, the mover only builds teams inside one region.
		const bool moving = manualMoves && configuration.usableRegions == 1;
		int oldDDMode = 1;
		if (moving) {
			oldDDMode = co_await setDDMode(cx, 0);
		}
		std::vector<Future<Void>> writers;
		writers.reserve(writerCount);
		for (int w = 0; w < writerCount; ++w) {
			writers.push_back(writer(cx, w));
		}
		std::vector<Future<Void>> others;
		others.push_back(periodicVerifier(cx));
		if (moving) {
			others.push_back(mover(cx));
		}
		Error err;
		try {
			std::vector<Future<Void>> all = writers;
			all.insert(all.end(), others.begin(), others.end());
			// None of them returns before it is stopped, so this returns early only on an error.
			co_await (delay(testDuration) || waitForAny(all));
		} catch (Error& e) {
			if (e.code() == error_code_actor_cancelled) {
				throw;
			}
			err = e;
		}
		// Writers finish their current transaction, so that expectedKeyValues has every committed change. The mover
		// and the verifier are cancelled; like RandomMoveKeys, a move cut short is finished by data distribution.
		stopWriting = true;
		others.clear();
		if (!err.isValid()) {
			try {
				co_await waitForAll(writers);
			} catch (Error& e) {
				if (e.code() == error_code_actor_cancelled) {
					throw;
				}
				err = e;
			}
		}
		writers.clear();
		if (moving) {
			co_await setDDMode(cx, oldDDMode);
		}
		if (err.isValid()) {
			throw err;
		}
	}

	// All pending SST files on the disks of live processes. Each storage server writes them under
	// <data folder>/serverFetchKeysSstFolder/<storage server ID>.
	std::set<std::string> pendingSstFiles() const {
		std::set<std::string> files;
		for (ISimulator::ProcessInfo* process : g_simulator->getAllProcesses()) {
			if (process->failed || process->rebooting) {
				continue;
			}
			const std::string root = joinPath(process->dataFolder, serverFetchKeysSstFolder);
			if (!directoryExists(root)) {
				continue;
			}
			for (const auto& serverFolder : platform::listDirectories(root)) {
				if (serverFolder == "." || serverFolder == "..") {
					continue;
				}
				const std::string folder = joinPath(root, serverFolder);
				for (const auto& file : platform::listFiles(folder)) {
					files.insert(joinPath(folder, file));
				}
			}
		}
		return files;
	}

	// Fails the test if a pending SST file that exists when the check starts is still on disk after
	// pendingSstFileTimeout seconds. A running fetch holds files for a short time; a file that doesn't go away was
	// neither ingested nor deleted. Files that later fetches write aren't watched: data can keep moving, for example
	// during a perpetual wiggle, so there may never be a moment with no pending files.
	Future<Void> checkPendingSstFilesRemoved() {
		std::set<std::string> lingering = pendingSstFiles();
		const double since = now();
		while (!lingering.empty()) {
			if (now() - since >= pendingSstFileTimeout) {
				for (const auto& file : lingering) {
					TraceEvent(SevError, "FetchKeysSstIngestionPendingFileLeft").detail("File", file);
				}
				pass = false;
				co_return;
			}
			co_await delay(5.0);
			const std::set<std::string> current = pendingSstFiles();
			std::set<std::string> stillThere;
			std::set_intersection(lingering.begin(),
			                      lingering.end(),
			                      current.begin(),
			                      current.end(),
			                      std::inserter(stillThere, stillThere.begin()));
			lingering = std::move(stillThere);
		}
	}

	Future<bool> checkAll(Database cx) {
		const std::vector<KeyRange> allData{ dataKeys };
		co_await verify(cx, allData);
		if (checkPendingSstFiles) {
			co_await checkPendingSstFilesRemoved();
		}
		TraceEvent("FetchKeysSstIngestionChecked")
		    .detail("Pass", pass)
		    .detail("Transactions", transactionsCommitted)
		    .detail("Verifications", verifications)
		    .detail("ReplicaShardChecks", replicaShardChecks)
		    .detail("ReplicaShardsSkipped", replicaShardsSkipped)
		    .detail("Reboots", reboots);
		co_return pass;
	}
};

WorkloadFactory<FetchKeysSstIngestionWorkload> FetchKeysSstIngestionWorkloadFactory;
