/*
 * SnapTest.cpp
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

#include <algorithm>
#include <boost/lexical_cast.hpp>
#include "fdbclient/ManagementAPI.h"
#include "fdbclient/NativeAPI.h"
#include "fdbclient/ReadYourWrites.h"
#include "fdbclient/SystemData.h"
#include "fdbclient/SimpleIni.h"
#include "fdbserver/core/Knobs.h"
#include "fdbserver/core/ServerDBInfo.h"
#include "fdbserver/core/TLogInterface.h"
#include "fdbserver/core/TesterInterface.h"
#include "fdbserver/core/WorkerInterface.h"
#include "fdbserver/core/FDBSimulationPolicy.h"
#include "BulkSetup.h"
#include "fdbserver/tester/workloads.h"

struct SnapTestWorkload : TestWorkload {
	static constexpr auto NAME = "SnapTest";

public: // variables
	int numSnaps; // num of snapshots to be taken
	              // FIXME: currently validation works on numSnap = 1
	double maxSnapDelay; // max delay before which a snapshot will be taken
	int testID; // test id
	UID snapUID; // UID used for snap name
	std::string restartInfoLocation; // file location to store the snap restore info
	int maxRetryCntToRetrieveMessage; // number of retires to do trackLatest
	bool skipCheck = false; // disable check if the exec fails
	int retryLimit; // -1 if no limit
	bool snapSucceeded = false; // When taking snapshot, tracks snapshot success
	bool attemptDuplicateSnapshot = false;

public: // ctor & dtor
	explicit SnapTestWorkload(WorkloadContext const& wcx)
	  : TestWorkload(wcx), numSnaps(0), maxSnapDelay(0.0), testID(0), snapUID() {
		TraceEvent("SnapTestWorkloadConstructor").log();
		maxRetryCntToRetrieveMessage = 10;

		numSnaps = getOption(options, "numSnaps"_sr, 0);
		maxSnapDelay = getOption(options, "maxSnapDelay"_sr, 25.0);
		testID = getOption(options, "testID"_sr, 0);
		restartInfoLocation = getOption(options, "restartInfoLocation"_sr, "simfdb/restartInfo.ini"_sr).toString();
		// default behavior is to retry until success
		retryLimit = getOption(options, "retryLimit"_sr, -1);
		fdbSimulationPolicyState().allowLogSetKills = false;
		{
			double duplicateSnapshotProbability = getOption(options, "duplicateSnapshotProbability"_sr, 0.1);
			if (deterministicRandom()->random01() < duplicateSnapshotProbability) {
				attemptDuplicateSnapshot = true;
			}
		}
	}

public: // workload functions
	Future<Void> setup(Database const& cx) override {
		TraceEvent("SnapTestWorkloadSetup").log();
		return Void();
	}
	Future<Void> start(Database const& cx) override {
		TraceEvent("SnapTestWorkloadStart").log();
		if (clientId == 0) {
			return _start(cx);
		}
		return Void();
	}

	Future<bool> check(Database const& cx) override {
		TraceEvent("SnapTestWorkloadCheck").detail("ClientID", clientId).detail("TestID", testID);
		if (clientId != 0) {
			return true;
		}
		if (testID == 1 || testID == 5) {
			return snapSucceeded;
		}
		return true;
	}

	void getMetrics(std::vector<PerfMetric>& m) override { TraceEvent("SnapTestWorkloadGetMetrics"); }

	void disableFailureInjectionWorkloads(std::set<std::string>& out) const override {
		// Data movement is not allowed while taking snapshot
		// FIXME: the data movement should be delayed while taking snapshots, the workload at present doesn't know the
		// DD is disabled by the snapshot
		out.insert("RandomMoveKeys");

		// A combination of this workload only doing snapshot once and attrition fault injection means that it's
		// possible that not all ss/tlog/coordinator data gets snapshotted. This workload does retry on snapshot errors
		// but note that the absence of machines is not considered an error from snapshot request point of view.
		// Since snapshot restart tests rely on snapshot data, attrition fault injection is disabled for this workload.
		out.insert("Attrition");
	}

	enum class CleanupCase { DisableFailure, Timeout, ReplacedMarker };

	enum class MarkerAction { Read, Replace, ClearIfOwned };

	Future<Optional<Value>> recoveryMarker(Database cx, MarkerAction action, Optional<Value> replacement = {}) {
		ReadYourWritesTransaction tr(cx);
		while (true) {
			Error err;
			try {
				tr.setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
				tr.setOption(FDBTransactionOptions::LOCK_AWARE);
				auto owner = co_await tr.get(writeRecoveryKey);
				if (action == MarkerAction::Replace && owner.present()) {
					tr.set(writeRecoveryKey, replacement.get());
					co_await tr.commit();
				} else if (action == MarkerAction::ClearIfOwned && owner == replacement) {
					tr.clear(writeRecoveryKey);
					co_await tr.commit();
				}
				co_return owner;
			} catch (Error& e) {
				err = e;
			}
			co_await tr.onError(err);
		}
	}

	Future<bool> checkSnapshotCleanup(Database cx, CleanupCase scenario) {
		while (dbInfo->get().recoveryState < RecoveryState::FULLY_RECOVERED || !dbInfo->get().distributor.present()) {
			co_await dbInfo->onChange();
		}
		ServerDBInfo info = dbInfo->get();
		auto tlogs = info.logSystemConfig.allLocalLogs(false);
		ASSERT(tlogs.size() >= 2);
		UID uid = deterministicRandom()->randomUniqueID();
		Optional<Value> replacement;
		bool observedFailure;
		if (scenario == CleanupCase::DisableFailure) {
			// Another attempt with the same client UID already holds the first TLog.
			auto blocked = co_await tlogs.front().disablePopRequest.tryGetReply(TLogDisablePopRequest(uid));
			if (blocked.isError()) {
				co_return false;
			}
			auto result = co_await errorOr(snapCreate(cx, "/bin/snap_create.sh"_sr, uid));
			auto released = co_await tlogs.front().enablePopRequest.tryGetReply(TLogEnablePopRequest(uid));
			if (!result.isError() || result.getError().code() != error_code_snap_disable_tlog_pop_failed) {
				co_return false;
			}
			if (released.isError()) {
				ASSERT_NE(released.getError().code(), error_code_operation_failed);
				co_return false;
			}
			tlogs.erase(tlogs.begin());
			observedFailure = true;
		} else {
			// Block a required storage snapshot without disrupting DD's access to TLogs or the recovery marker.
			auto dd = info.distributor.get().address().ip;
			std::set<IPAddress> avoid{ dd, info.clusterInterface.address().ip, info.master.address().ip };
			auto connection = cx->getConnectionRecord()->getConnectionString();
			auto coordinators = co_await connection.tryResolveHostnames();
			for (const auto& coord : coordinators) {
				avoid.insert(coord.ip);
			}
			for (const auto& resolver : info.resolvers) {
				avoid.insert(resolver.address().ip);
			}
			for (const auto& log : tlogs) {
				avoid.insert(log.address().ip);
			}
			for (const auto& proxy : info.client.commitProxies) {
				avoid.insert(proxy.address().ip);
			}
			for (const auto& proxy : info.client.grvProxies) {
				avoid.insert(proxy.address().ip);
			}
			auto servers = co_await getStorageServers(cx);
			auto target = std::find_if(
			    servers.begin(), servers.end(), [&](const auto& ss) { return !avoid.contains(ss.address().ip); });
			if (target == servers.end()) {
				co_return false;
			}
			auto storage = target->address().ip;
			g_simulator->clogPair(dd, storage, SERVER_KNOBS->SNAP_CREATE_MAX_TIMEOUT + 10.0);
			auto result = errorOr(snapCreate(cx, "/bin/snap_create.sh"_sr, uid));
			if (scenario == CleanupCase::ReplacedMarker) {
				replacement = Value(deterministicRandom()->randomUniqueID().toString());
			}
			auto action = replacement.present() ? MarkerAction::Replace : MarkerAction::Read;
			bool sawMarker = false;
			while (!result.isReady() && !sawMarker) {
				sawMarker = (co_await recoveryMarker(cx, action, replacement)).present();
				if (!sawMarker) {
					co_await race(success(result), delay(0.1));
				}
			}
			auto reply = co_await result;
			g_simulator->unclogPair(dd, storage);
			observedFailure = sawMarker && reply.isError() && reply.getError().code() == error_code_timed_out;
		}

		auto remaining = co_await recoveryMarker(cx, MarkerAction::Read);
		// Remove only our synthetic marker, even if a recovery interrupted the attempt.
		if (replacement.present() && remaining == replacement) {
			co_await recoveryMarker(cx, MarkerAction::ClearIfOwned, replacement);
		}
		// Recovery itself consumes the marker, so only count attempts within a single epoch.
		if (!observedFailure || dbInfo->get().recoveryCount != info.recoveryCount) {
			co_return false;
		}
		ASSERT(remaining == replacement);
		// A second disable fails if cleanup leaked a suspension. Probe before TLogs automatically resume pops.
		UID probe = deterministicRandom()->randomUniqueID();
		for (const auto& log : tlogs) {
			auto disabled = co_await log.disablePopRequest.tryGetReply(TLogDisablePopRequest(probe));
			if (disabled.isError()) {
				ASSERT_NE(disabled.getError().code(), error_code_operation_failed);
				co_return false;
			}
			auto enabled = co_await log.enablePopRequest.tryGetReply(TLogEnablePopRequest(probe));
			if (enabled.isError()) {
				co_return false;
			}
		}
		co_return true;
	}

	Future<Void> _create_keys(Database cx, std::string prefix, bool even = true) {
		Transaction tr(cx);
		std::vector<int64_t> keys;

		keys.reserve(1000);
		for (int i = 0; i < 1000; i++) {
			keys.push_back(deterministicRandom()->randomInt64(0, INT64_MAX - 2));
		}

		tr.reset();
		while (true) {
			Error err;
			try {
				for (auto id : keys) {
					if (even) {
						if (id % 2 != 0) {
							id++;
						}
					} else {
						if (id % 2 == 0) {
							id++;
						}
					}
					std::string Key1 = prefix + std::to_string(id);
					Key key1Ref(Key1);
					std::string Val1 = std::to_string(id);
					Value val1Ref(Val1);
					tr.set(key1Ref, val1Ref, AddConflictRange::False);
				}
				co_await tr.commit();
				break;
			} catch (Error& e) {
				err = e;
			}
			co_await tr.onError(err);
		}
	}

	Future<Void> _start(Database cx) {
		Transaction tr(cx);
		bool snapFailed = false;
		Future<Void> duplicateSnapStatus;

		if (testID == 0) {
			// create even keys before the snapshot
			co_await _create_keys(cx, "snapKey");
		} else if (testID == 1) {
			// create a snapshot
			double toDelay = fmod(deterministicRandom()->randomUInt32(), maxSnapDelay);
			TraceEvent("ToDelay").detail("Value", toDelay);
			ASSERT(toDelay < maxSnapDelay);
			co_await delay(toDelay);

			int retry = 0;
			while (true) {
				snapUID = deterministicRandom()->randomUniqueID();
				Error err;
				try {
					StringRef snapCmdRef = "/bin/snap_create.sh"_sr;

					Future<Void> status = snapCreate(cx, snapCmdRef, snapUID);
					if (attemptDuplicateSnapshot) {
						co_await delay(deterministicRandom()->random01());
						duplicateSnapStatus = snapCreate(cx, snapCmdRef, snapUID);
					}
					ErrorOr<Void> statusErr = co_await errorOr(status);
					if (statusErr.isError() && statusErr.getError().code() != error_code_duplicate_snapshot_request) {
						// First request is expected to fail with duplicate_snapshot_request error
						// Any other errors should be thrown
						throw statusErr.getError();
					}
					if (attemptDuplicateSnapshot) {
						// If duplicate, the first request is discarded, wait for the latest one
						co_await duplicateSnapStatus;
					}
					break;
				} catch (Error& e) {
					err = e;
				}
				TraceEvent("SnapTestCreateError")
				    .error(err)
				    .detail("SnapUID", snapUID)
				    .detail("Duplicate", attemptDuplicateSnapshot);
				++retry;
				// snap v2 can fail for many reasons, so retry until specified times and then fail it
				if (retryLimit != -1 && retry > retryLimit) {
					snapFailed = true;
					break;
				}
				// increase the retry wait time to avoid endless retry where DD is always disabled by snapshot
				co_await delay(retry * SERVER_KNOBS->SNAP_MINIMUM_TIME_GAP);
			}
			CSimpleIni ini;
			ini.SetUnicode();
			ini.LoadFile(restartInfoLocation.c_str());
			std::string uidStr = snapUID.toString();
			ini.SetValue("RESTORE", "RestoreSnapUID", uidStr.c_str());
			ini.SetValue("RESTORE", "BackupFailed", format("%d", snapFailed).c_str());
			ini.SaveFile(restartInfoLocation.c_str());
			// write the snapUID to a file
			auto const severity = snapFailed ? SevError : SevInfo;
			TraceEvent(severity, "SnapshotCreateStatus").detail("Status", !snapFailed ? "Success" : "Failure");
			snapSucceeded = !snapFailed;
		} else if (testID == 2) {
			// create odd keys after the snapshot
			co_await _create_keys(cx, "snapKey", false /*even*/);
		} else if (testID == 3) {
			CSimpleIni ini;
			ini.SetUnicode();
			ini.LoadFile(restartInfoLocation.c_str());
			bool backupFailed = atoi(ini.GetValue("RESTORE", "BackupFailed"));
			if (backupFailed) {
				// since backup failed, skip the restore checking
				TraceEvent(SevWarnAlways, "BackupFailedSkippingRestoreCheck").log();
				co_return;
			}
			KeySelector begin = firstGreaterOrEqual(normalKeys.begin);
			KeySelector end = firstGreaterOrEqual(normalKeys.end);
			int cnt = 0;
			// read the entire normalKeys range and look at keys prefixed
			// with snapKeys 1) validate that all key ids are even ie -
			// created before snap 2) values are same as the key id 3) # of
			// keys adds up to the total keys created before snap
			tr.reset();
			while (true) {
				Error err;
				try {
					RangeResult kvRange = co_await tr.getRange(begin, end, 1000);
					if (!kvRange.more && kvRange.empty()) {
						TraceEvent("SnapTestNoMoreEntries").log();
						break;
					}

					for (int i = 0; i < kvRange.size(); i++) {
						if (kvRange[i].key.startsWith("snapKey"_sr)) {
							std::string tmp1 = kvRange[i].key.substr(7).toString();
							int64_t id = strtol(tmp1.c_str(), nullptr, 0);
							if (id % 2 != 0) {
								throw operation_failed();
							}
							++cnt;
							std::string tmp2 = kvRange[i].value.toString();
							int64_t value = strtol(tmp2.c_str(), nullptr, 0);
							if (id != value) {
								throw operation_failed();
							}
						}
					}
					begin = firstGreaterThan(kvRange.end()[-1].key);
				} catch (Error& e) {
					err = e;
				}
				if (err.isValid()) {
					co_await tr.onError(err);
				}
			}
			if (cnt != 1000) {
				TraceEvent(SevError, "SnapTestVerifyCntValue").detail("Value", cnt);
				throw operation_failed();
			}
		} else if (testID == 4) {
			// create a snapshot with a non whitelisted binary path and operation
			// should fail
			bool testedFailure = false;
			snapFailed = false;
			while (true) {
				snapUID = deterministicRandom()->randomUniqueID();
				try {
					StringRef snapCmdRef = "/bin/snap_create1.sh"_sr;
					Future<Void> status = snapCreate(cx, snapCmdRef, snapUID);
					co_await status;
					break;
				} catch (Error& e) {
					if (e.code() == error_code_snap_not_fully_recovered_unsupported) {
						snapFailed = true;
						break;
					}
					if (e.code() == error_code_snap_path_not_whitelisted) {
						testedFailure = true;
						break;
					}
				}
			}
			ASSERT(testedFailure || snapFailed);
		} else if (testID == 5) {
			// Run together because consistency checks disable simulated network faults between workloads.
			for (auto scenario : { CleanupCase::DisableFailure, CleanupCase::Timeout, CleanupCase::ReplacedMarker }) {
				while (!(co_await checkSnapshotCleanup(cx, scenario))) {
					co_await delay(SERVER_KNOBS->SNAP_MINIMUM_TIME_GAP);
				}
			}
			snapSucceeded = true;
		}
		co_await delay(0.0);
	}
};

WorkloadFactory<SnapTestWorkload> SnapTestWorkloadFactory;
