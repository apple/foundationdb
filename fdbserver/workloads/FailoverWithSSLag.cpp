/*
 * FailoverWithSSLag.cpp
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

#include "fdbclient/NativeAPI.h"
#include "fdbserver/core/TesterInterface.h"
#include "fdbserver/core/WorkerInterface.h"
#include "fdbserver/tester/workloads.h"
#include "fdbserver/core/Knobs.h"
#include "fdbserver/core/FDBSimulationPolicy.h"
#include "fdbserver/core/RecoveryState.h"
#include "fdbserver/core/ServerDBInfo.h"
#include "fdbrpc/simulator.h"
#include "fdbrpc/SimulatorProcessInfo.h"
#include "fdbclient/ManagementAPI.h"
#include "fdbclient/StatusClient.h"
#include "flow/CoroUtils.h"
#include "flow/UnitTest.h"

// This actor tests failover with remote tlogs being in sync with primary but with remote storage servers lagging
// behind the primary. Failover shouldn't complete until the remote storage servers also get in sync with the primary.
struct FailoverWithSSLagWorkload : TestWorkload {
	static constexpr auto NAME = "FailoverWithSSLagWorkload";
	bool enabled;
	double testDuration;
	bool testSuccess;
	std::vector<IPAddress> tlogs; // remote tlogs
	std::vector<IPAddress> storages; // remote storages

	explicit FailoverWithSSLagWorkload(WorkloadContext const& wcx) : TestWorkload(wcx) {
		enabled =
		    !clientId && g_network->isSimulated(); // only do this on the "first" client, and only when in simulation
		testDuration = getOption(options, "testDuration"_sr, 400.0);
		testSuccess = !enabled;
		fdbSimulationPolicyState().usableRegions = 2;
	}

	void disableFailureInjectionWorkloads(std::set<std::string>& out) const override { out.insert("all"); }

	Future<Void> setup(Database const& cx) override { return Void(); }

	Future<Void> start(Database const& cx) override {
		if (enabled) {
			return timeout(reportErrors(clogClient(cx), "FailoverWithSSLagError"), testDuration, Void());
		}
		return Void();
	}

	Future<bool> check(Database const& cx) override { return testSuccess; }

	void getMetrics(std::vector<PerfMetric>& m) override {}

	// Clog or unclog (based on argument "clog") connections between remote tlogs ("tlogs") and
	// remote storages ("storages").
	void clogUnclogRemoteStorages(bool clog, double seconds = 0) {
		for (const auto& tlog : tlogs) {
			for (const auto& storage : storages) {
				if (clog) {
					g_simulator->clogPair(tlog, storage, seconds);
					g_simulator->clogPair(storage, tlog, seconds);
				} else {
					g_simulator->unclogPair(tlog, storage);
					g_simulator->unclogPair(storage, tlog);
				}
			}
		}
	}

	// Find remote tlogs and remote storage servers and clog connections between them.
	bool findAndClogRemoteStorages(double seconds) {
		ASSERT(dbInfo->get().recoveryState >= RecoveryState::RECOVERY_TRANSACTION);

		// Find all remote tlogs (including remote satellite tlogs).
		for (const auto& tlogset : dbInfo->get().logSystemConfig.tLogs) {
			if (tlogset.isLocal) {
				continue;
			}
			for (const auto& tlog : tlogset.tLogs) {
				tlogs.push_back(tlog.interf().address().ip);
			}
		}

		if (tlogs.empty()) {
			return false;
		}

		// Find all remote storage servers.
		for (const auto& process : g_simulator->getAllProcesses()) {
			if (process->locality.dcId().present() &&
			    process->locality.dcId() == fdbSimulationPolicyState().remoteDcId &&
			    g_simulator->hasRole(process->address, "StorageServer")) {
				storages.push_back(process->address.ip);
			}
		}

		if (storages.empty()) {
			return false;
		}

		// Clog connections between remote tlogs and storage servers.
		clogUnclogRemoteStorages(true /* clog */, seconds);

		return true;
	}

	// Fetches details (versions and seconds) of the specified type of lag (tlog/storage server/data center lag) from
	// the given status json document.
	bool fetchLagFromStatusObject(std::string path, StatusObjectReader& statusObj, Version& versions, double& seconds) {
		StatusObjectReader lagObject;
		if (!statusObj.get(path, lagObject)) {
			return false;
		}

		if (!lagObject.get("versions", versions)) {
			return false;
		}

		if (!lagObject.get("seconds", seconds)) {
			return false;
		}

		return true;
	}

	Future<Optional<Version>> fetchStorageServerLag(Database cx) {
		double startTime = now();
		StatusObject result = co_await StatusClient::statusFetcher(cx);
		double duration = now() - startTime;

		StatusObjectReader statusObj(result);
		StatusObjectReader statusObjCluster;
		if (!statusObj.get("cluster", statusObjCluster)) {
			TraceEvent("SSLagNoCluster");
			co_return Optional<Version>();
		}

		// Fetch the lag between primary and remote tlogs.
		Version tlogLagInVersions = 0;
		double tlogLagInSeconds = 0;
		if (!fetchLagFromStatusObject("logserver_lag", statusObjCluster, tlogLagInVersions, tlogLagInSeconds)) {
			TraceEvent("NoLogServerLagData");
			co_return Optional<Version>();
		}

		// Fetch the lag between primary and remote storage servers.
		Version ssLagInVersions = 0;
		double ssLagInSeconds = 0;
		if (!fetchLagFromStatusObject("storageserver_lag", statusObjCluster, ssLagInVersions, ssLagInSeconds)) {
			TraceEvent("NoStorageServerLagData");
			co_return Optional<Version>();
		}

		// Fetch the lag between primary and remote data centers.
		Version dcLagInVersions = 0;
		double dcLagInSeconds = 0;
		if (!fetchLagFromStatusObject("datacenter_lag", statusObjCluster, dcLagInVersions, dcLagInSeconds)) {
			TraceEvent("NoDataCenterLagData");
			co_return Optional<Version>();
		}

		TraceEvent("LagInfo")
		    .detail("LogServerLagInVersions", tlogLagInVersions)
		    .detail("LogServerLagInSeconds", tlogLagInSeconds)
		    .detail("StorageServerLagInVersions", ssLagInVersions)
		    .detail("StorageServerLagInSeconds", ssLagInSeconds)
		    .detail("DataCenterLagInVersions", dcLagInVersions)
		    .detail("DataCenterLagInSeconds", dcLagInSeconds)
		    .detail("TimeToFetchStatus", duration);

		co_return ssLagInVersions;
	}

	static Future<Void> waitForRemoteDataCenterToLag(auto fetchLag, auto pollDelay) {
		while (true) {
			// The polling interval is not a deadline. Status has its own timeout and can take
			// longer than five seconds while the remote servers are clogged.
			co_await pollDelay();
			auto versionLag = co_await fetchLag();
			if (versionLag.present() && versionLag.get() >= SERVER_KNOBS->MAX_VERSION_DIFFERENCE) {
				TraceEvent("SSLag").detail("Versions", versionLag.get());
				co_return;
			}
		}
	}

	Future<Void> failover(Database cx) {
		TraceEvent("FailoverBegin").log();

		co_await ManagementAPI::changeConfig(cx.getReference(), fdbSimulationPolicyState().disablePrimary, true);
		TraceEvent("Failover_WaitFor_PrimaryDatacenterKey").log();

		// when failover, primaryDC should change to 1
		co_await waitForPrimaryDC(cx, "1"_sr);
		TraceEvent("FailoverComplete").log();
	}

	// The primary key can change before the new log system has recovered. At that point lag
	// measures the opposite direction and can still include the recovery version jump.
	Future<bool> checkRecoveredStorageLag(LogEpoch oldEpoch) {
		while (true) {
			auto changed = dbInfo->onChange();
			const auto dc = dbInfo->get().master.locality.dcId();
			const LogEpoch epoch = dbInfo->get().logSystemConfig.epoch;
			if (epoch <= oldEpoch || !dc.present() || dc.get() != "1"_sr ||
			    dbInfo->get().recoveryState != RecoveryState::FULLY_RECOVERED || !dbInfo->get().ratekeeper.present()) {
				co_await changed;
				continue;
			}

			// Ask the current Ratekeeper directly. Status may still contain a previous sample.
			auto metrics =
			    brokenPromiseToNever(dbInfo->get().ratekeeper.get().getSSVersionLag.getReply(GetSSVersionLagRequest()));
			auto result = co_await race(changed, metrics);
			if (changed.isReady()) {
				continue;
			}
			const auto& sample = std::get<1>(result);
			if (sample.maxPrimarySSVersion <= 0 || sample.maxRemoteSSVersion <= 0) {
				co_await delay(SERVER_KNOBS->VERSION_LAG_METRIC_INTERVAL);
				continue;
			}

			// The first measurable lag after recovery must pass. Never retry a high reading.
			const Version lag = sample.maxPrimarySSVersion - sample.maxRemoteSSVersion;
			TraceEvent("FailoverRecoveredStorageLag")
			    .detail("Epoch", epoch)
			    .detail("PrimaryVersion", sample.maxPrimarySSVersion)
			    .detail("RemoteVersion", sample.maxRemoteSSVersion)
			    .detail("Versions", lag)
			    .detail("Limit", SERVER_KNOBS->MAX_VERSION_DIFFERENCE);
			co_return lag < SERVER_KNOBS->MAX_VERSION_DIFFERENCE;
		}
	}

	Future<Void> doFailover(Database cx) {
		const LogEpoch oldEpoch = dbInfo->get().logSystemConfig.epoch;
		bool connectionsClogged = true;
		bool failoverCompleted = false;
		while (true) {
			auto choice = co_await race(delay(100.0), failover(cx));
			if (choice.index() == 0) {

				if (connectionsClogged) {
					if (failoverCompleted) {
						// Failover completed even while the remote storages are clogged, which
						// shouldn't happen. Mark the test as failed.
						testSuccess = false;
						co_return;
					}
					clogUnclogRemoteStorages(false /* clog */);
					connectionsClogged = false;
				}
			} else if (choice.index() == 1) {

				if (connectionsClogged) {
					// Failover completed even while the remote storages are clogged, which
					// shouldn't happen. Mark the test as failed.
					testSuccess = false;
					co_return;
				}
				failoverCompleted = true;

				testSuccess = co_await checkRecoveredStorageLag(oldEpoch);
				co_return;
			} else {
				UNREACHABLE();
			}
		}
	}

	Future<Void> clogClient(Database cx) {
		while (dbInfo->get().recoveryState < RecoveryState::FULLY_RECOVERED) {
			co_await dbInfo->onChange();
		}

		// Clog connections between remote tlogs and storage servers.
		if (!findAndClogRemoteStorages(testDuration)) {
			// Couldn't find remote tlogs/storage servers. Probably configuration will
			// need to be adjusted.
			testSuccess = false;
			co_return;
		}

		// Wait until the data center/storage server lag goes above the threshold.
		co_await waitForRemoteDataCenterToLag([this, cx] { return fetchStorageServerLag(cx); },
		                                      [] { return delay(5.0); });

		// Initiate failover and verify that it doesn't complete until the data center/
		// storage server lag gets below the threshold.
		co_await doFailover(cx);
	}
};

WorkloadFactory<FailoverWithSSLagWorkload> FailoverWithSSLagWorkloadFactory;

TEST_CASE("/fdbserver/workloads/FailoverWithSSLag/slowStatus") {
	Promise<Void> interval;
	Promise<Optional<Version>> reply;
	int requests = 0;
	auto waiting = FailoverWithSSLagWorkload::waitForRemoteDataCenterToLag(
	    [&] {
		    ++requests;
		    return reply.getFuture();
	    },
	    [&] { return interval.getFuture(); });

	ASSERT(requests == 0);
	Promise<Void> firstInterval;
	firstInterval.swap(interval);
	firstInterval.send(Void());
	ASSERT(requests == 1);
	Promise<Void> secondInterval;
	secondInterval.swap(interval);
	secondInterval.send(Void());
	ASSERT(requests == 1 && !waiting.isReady());
	reply.send(Optional<Version>(SERVER_KNOBS->MAX_VERSION_DIFFERENCE));
	ASSERT(waiting.isReady() && !waiting.isError());
	return Void();
}

TEST_CASE("/fdbserver/workloads/FailoverWithSSLag/retryAndCancel") {
	Promise<Void> interval;
	Promise<Optional<Version>> reply;
	int requests = 0;
	auto waiting = FailoverWithSSLagWorkload::waitForRemoteDataCenterToLag(
	    [&] {
		    ++requests;
		    return reply.getFuture();
	    },
	    [&] { return interval.getFuture(); });

	for (auto sample : { Optional<Version>(), Optional<Version>(SERVER_KNOBS->MAX_VERSION_DIFFERENCE - 1) }) {
		Promise<Void> elapsed;
		elapsed.swap(interval);
		elapsed.send(Void());
		ASSERT(reply.getFutureReferenceCount() > 0);
		reply.send(sample);
		ASSERT(!waiting.isReady() && interval.getFutureReferenceCount() > 0);
		reply.reset();
	}

	Promise<Void> elapsed;
	elapsed.swap(interval);
	elapsed.send(Void());
	ASSERT(requests == 3 && reply.getFutureReferenceCount() > 0);
	waiting.cancel();
	ASSERT(waiting.isError() && waiting.getError().code() == error_code_actor_cancelled);
	ASSERT(reply.getFutureReferenceCount() == 0);
	return Void();
}
