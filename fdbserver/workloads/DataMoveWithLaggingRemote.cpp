/*
 * DataMoveWithLaggingRemote.cpp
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

#include "fdbclient/ManagementAPI.h"
#include "fdbclient/NativeAPI.h"
#include "fdbrpc/simulator.h"
#include "fdbserver/core/FDBSimulationPolicy.h"
#include "fdbserver/core/Knobs.h"
#include "fdbserver/core/MoveKeys.h"
#include "fdbserver/core/QuietDatabase.h"
#include "fdbserver/core/RecoveryState.h"
#include "fdbserver/core/ServerDBInfo.h"
#include "fdbserver/tester/workloads.h"
#include "flow/CoroUtils.h"

// Moves a shard whose only other source replica is a remote storage server that stopped receiving mutations, and checks
// that the move completes while the destination checks fetched data against that replica
struct DataMoveWithLaggingRemoteWorkload : TestWorkload {
	static constexpr auto NAME = "DataMoveWithLaggingRemote";

	const bool enabled;
	const double moveTimeout;
	bool pass = true;
	FlowLock startMoveKeysParallelismLock;
	FlowLock finishMoveKeysParallelismLock;
	std::vector<std::pair<IPAddress, IPAddress>> cloggedPairs;

	explicit DataMoveWithLaggingRemoteWorkload(WorkloadContext const& wcx)
	  : TestWorkload(wcx), enabled(!clientId && g_network->isSimulated()),
	    moveTimeout(getOption(options, "moveTimeout"_sr, 300.0)), startMoveKeysParallelismLock(5),
	    finishMoveKeysParallelismLock(5) {}

	void disableFailureInjectionWorkloads(std::set<std::string>& out) const override { out.insert("all"); }

	Future<Void> setup(Database const& cx) override { return Void(); }

	Future<Void> start(Database const& cx) override { return enabled ? _start(this, cx) : Future<Void>(Void()); }

	Future<bool> check(Database const& cx) override { return pass; }

	void getMetrics(std::vector<PerfMetric>& m) override {}

	Future<Void> _start(DataMoveWithLaggingRemoteWorkload* self, Database cx) {
		while (self->dbInfo->get().recoveryState < RecoveryState::FULLY_RECOVERED) {
			co_await self->dbInfo->onChange();
		}
		// Keep data distribution from moving the shard while the workload controls its team
		co_await setDDMode(cx, 0);

		std::set<IPAddress> remoteTLogs;
		for (const auto& tlogSet : self->dbInfo->get().logSystemConfig.tLogs) {
			if (!tlogSet.isLocal) {
				for (const auto& tlog : tlogSet.tLogs) {
					remoteTLogs.insert(tlog.interf().address().ip);
				}
			}
		}

		std::vector<StorageServerInterface> primaryServers;
		std::vector<StorageServerInterface> remoteServers;
		std::vector<StorageServerInterface> servers = co_await getStorageServers(cx);
		for (const auto& server : servers) {
			if (server.isTss()) {
				continue;
			}
			if (server.locality.dcId() == fdbSimulationPolicyState().primaryDcId) {
				primaryServers.push_back(server);
			} else if (server.locality.dcId() == fdbSimulationPolicyState().remoteDcId &&
			           !remoteTLogs.contains(server.address().ip)) {
				// A storage server that shares a process with a remote TLog cannot be cut off from it
				remoteServers.push_back(server);
			}
		}
		ASSERT(!remoteTLogs.empty());
		ASSERT_GE(primaryServers.size(), 2);
		ASSERT(!remoteServers.empty());
		deterministicRandom()->randomShuffle(primaryServers);
		const StorageServerInterface& source = primaryServers[0];
		const StorageServerInterface& destination = primaryServers[1];
		const StorageServerInterface& remote = remoteServers[deterministicRandom()->randomInt(0, remoteServers.size())];

		const KeyRange keys = KeyRangeRef("DataMoveWithLaggingRemote/"_sr, "DataMoveWithLaggingRemote0"_sr);
		co_await writeKey(cx, keys.begin);
		co_await self->moveShard(self, cx, keys, { source.id(), remote.id() });
		TraceEvent("DataMoveWithLaggingRemote")
		    .detail("Phase", "SourceTeamReady")
		    .detail("Source", source.id())
		    .detail("Remote", remote.id())
		    .detail("Destination", destination.id());

		for (const auto& tlog : remoteTLogs) {
			g_simulator->clogPair(tlog, remote.address().ip, 1e6);
			g_simulator->clogPair(remote.address().ip, tlog, 1e6);
			self->cloggedPairs.emplace_back(tlog, remote.address().ip);
			self->cloggedPairs.emplace_back(remote.address().ip, tlog);
		}
		co_await self->waitUntilBehind(self, cx, remote, keys.begin);
		TraceEvent("DataMoveWithLaggingRemote").detail("Phase", "RemoteBehind");

		auto moved =
		    co_await race(self->moveShard(self, cx, keys, { destination.id(), remote.id() }), delay(self->moveTimeout));
		if (moved.index() == 0) {
			TraceEvent("DataMoveWithLaggingRemote").detail("Phase", "Moved");
		} else {
			TraceEvent(SevError, "DataMoveWithLaggingRemoteMoveTimedOut").detail("Timeout", self->moveTimeout);
			self->pass = false;
		}

		for (const auto& [from, to] : self->cloggedPairs) {
			g_simulator->unclogPair(from, to);
		}
		co_await setDDMode(cx, 1);
	}

	static Future<Void> writeKey(Database cx, Key key) {
		Transaction tr(cx);
		while (true) {
			Error err;
			try {
				tr.set(key, "value"_sr);
				co_await tr.commit();
				co_return;
			} catch (Error& e) {
				err = e;
			}
			co_await tr.onError(err);
		}
	}

	// Waits until the server answers a read at a current version with process_behind or future_version
	Future<Void> waitUntilBehind(DataMoveWithLaggingRemoteWorkload* self,
	                             Database cx,
	                             StorageServerInterface server,
	                             Key key) {
		const double deadline = now() + 120.0;
		while (now() < deadline) {
			Transaction tr(cx);
			Version readVersion = invalidVersion;
			while (true) {
				Error err;
				try {
					readVersion = co_await tr.getReadVersion();
					break;
				} catch (Error& e) {
					err = e;
				}
				co_await tr.onError(err);
			}
			ErrorOr<GetValueReply> reply = co_await server.getValue.tryGetReply(
			    GetValueRequest(SpanContext(), key, readVersion, Optional<TagSet>(), Optional<ReadOptions>(), {}));
			if (reply.present() && reply.get().error.present() &&
			    isReplicaBehindError(reply.get().error.get().code())) {
				co_return;
			}
			co_await delay(1.0);
		}
		TraceEvent(SevError, "DataMoveWithLaggingRemoteNotBehind").detail("Server", server.id());
		self->pass = false;
	}

	Future<Void> moveShard(DataMoveWithLaggingRemoteWorkload* self, Database cx, KeyRange keys, std::vector<UID> dest) {
		UID owner = deterministicRandom()->randomUniqueID();
		DDEnabledState ddEnabledState;
		Transaction tr(cx);
		int moveReissues = 0;
		while (true) {
			Error err;
			try {
				tr.setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
				BinaryWriter wrMyOwner(Unversioned());
				wrMyOwner << owner;
				tr.set(moveKeysLockOwnerKey, wrMyOwner.toValue());
				co_await tr.commit();

				MoveKeysLock moveKeysLock;
				moveKeysLock.myOwner = owner;
				// A logical move makes the destination fetch the range with reads, which run the replica comparison
				UID dataMoveId = newDataMoveId(deterministicRandom()->randomUInt64(),
				                               AssignEmptyRange(false),
				                               DataMoveType::LOGICAL,
				                               DataMovementReason::TEAM_HEALTHY,
				                               UnassignShard(false));
				std::unique_ptr<MoveKeysParams> params;
				if (SERVER_KNOBS->SHARD_ENCODE_LOCATION_METADATA) {
					params = std::make_unique<MoveKeysParams>(dataMoveId,
					                                          std::vector<KeyRange>{ keys },
					                                          dest,
					                                          dest,
					                                          moveKeysLock,
					                                          Promise<Void>(),
					                                          &self->startMoveKeysParallelismLock,
					                                          &self->finishMoveKeysParallelismLock,
					                                          true, // hasRemote
					                                          UID(),
					                                          &ddEnabledState,
					                                          CancelConflictingDataMoves::True,
					                                          Optional<BulkLoadTaskState>());
				} else {
					params = std::make_unique<MoveKeysParams>(dataMoveId,
					                                          keys,
					                                          dest,
					                                          dest,
					                                          moveKeysLock,
					                                          Promise<Void>(),
					                                          &self->startMoveKeysParallelismLock,
					                                          &self->finishMoveKeysParallelismLock,
					                                          true, // hasRemote
					                                          UID(),
					                                          &ddEnabledState,
					                                          CancelConflictingDataMoves::True,
					                                          Optional<BulkLoadTaskState>());
				}
				co_await moveKeys(cx, *params);
				co_return;
			} catch (Error& e) {
				err = e;
			}
			TraceEvent("DataMoveWithLaggingRemote").error(err).detail("Phase", "MoveError");
			if (err.code() == error_code_movekeys_conflict) {
				// Data distribution may hold the lock until it notices that it has been disabled
				tr.reset();
			} else if (retryableDataMoveError(err) && moveReissues < MOVE_MAX_REISSUES) {
				++moveReissues;
				tr.reset();
			} else {
				co_await tr.onError(err);
			}
		}
	}
};

WorkloadFactory<DataMoveWithLaggingRemoteWorkload> DataMoveWithLaggingRemoteWorkloadFactory;
