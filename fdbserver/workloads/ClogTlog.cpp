/*
 * ClogTlog.cpp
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

#include "fdbclient/GenericManagementAPI.h"
#include "fdbclient/ManagementAPI.h"
#include "fdbclient/NativeAPI.h"
#include "fdbrpc/Locality.h"
#include "fdbrpc/SimulatorProcessInfo.h"
#include "fdbserver/core/FDBSimulatorProcessInfo.h"
#include "fdbserver/core/RecoveryState.h"
#include "fdbserver/core/ServerDBInfo.h"
#include "fdbserver/core/TesterInterface.h"
#include "fdbserver/tester/workloads.h"
#include "fdbrpc/simulator.h"
#include "flow/CodeProbe.h"
#include "flow/NetworkAddress.h"
#include "flow/Error.h"
#include "flow/ScopeExit.h"
#include "flow/Trace.h"
#include "flow/flow.h"
#include "flow/network.h"
#include "flow/CoroUtils.h"
#include "flow/genericactors.h"

// Isolate a primary TLog from its peers while keeping it reachable from the cluster controller.
// Automatic recovery must work without the manual exclusion used by the clog stress test.
struct ClogTlogWorkload : TestWorkload {
	static constexpr auto NAME = "ClogTlog";
	bool enabled;
	double testDuration;
	bool automaticRecovery;
	bool recovered = false;
	bool useDisconnection = false;
	Optional<NetworkAddress> tlog; // the tlog to be clogged with all other processes except the CC
	std::vector<std::pair<IPAddress, IPAddress>> cloggedPairs;

	explicit ClogTlogWorkload(WorkloadContext const& wcx) : TestWorkload(wcx) {
		enabled = !clientId;
		automaticRecovery = getOption(options, "automaticRecovery"_sr, false);
		testDuration = getOption(options, "testDuration"_sr, 1000.0);
	}

	Future<Void> setup(Database const& cx) override { return Void(); }
	Future<Void> start(Database const& cx) override {
		if (enabled && g_network->isSimulated()) {
			return clogClient(cx);
		}
		return Void();
	}
	Future<bool> check(Database const& cx) override { return !enabled || !g_network->isSimulated() || recovered; }
	void getMetrics(std::vector<PerfMetric>& m) override {}

	void clogTlog(double seconds) {
		ASSERT(dbInfo->get().recoveryState >= RecoveryState::RECOVERY_TRANSACTION);

		IPAddress cc = dbInfo->get().clusterInterface.address().ip;
		std::vector<IPAddress> ips; // all FDB process IPs
		for (const auto& process : g_simulator->getAllProcesses()) {
			const auto& ip = process->address.ip;
			if (getSimulatorProcessClass(process) != ProcessClass::TesterClass) {
				ips.push_back(ip);
			}
		}
		ASSERT(!ips.empty());

		// Find all primary tlogs
		std::vector<NetworkAddress> logs; // all primary logs except CC
		for (int i = 0; i < dbInfo->get().logSystemConfig.tLogs.size(); i++) {
			const auto& tlogset = dbInfo->get().logSystemConfig.tLogs[i];
			if (!tlogset.isLocal)
				continue;
			for (const auto& log : tlogset.tLogs) {
				const NetworkAddress& addr = log.interf().address();
				if (cc != addr.ip) {
					if (!tlog.present()) {
						tlog = addr;
					}
					logs.push_back(addr);
				}
			}
		}
		ASSERT(!logs.empty() && tlog.present());

		// clog pairs
		for (const auto& ip : ips) {
			if (ip != tlog.get().ip && ip != cc) {
				if (useDisconnection) {
					g_simulator->disconnectPair(ip, tlog.get().ip, seconds);
					g_simulator->disconnectPair(tlog.get().ip, ip, seconds);
				} else {
					g_simulator->clogPair(ip, tlog.get().ip, seconds);
					g_simulator->clogPair(tlog.get().ip, ip, seconds);
				}
				cloggedPairs.emplace_back(ip, tlog.get().ip);
				cloggedPairs.emplace_back(tlog.get().ip, ip);
			}
		}
		ASSERT(!cloggedPairs.empty());
	}

	void unclogAll() {
		// unclog previously clogged connections
		for (const auto& pair : cloggedPairs) {
			if (useDisconnection) {
				g_simulator->reconnectPair(pair.first, pair.second);
			} else {
				g_simulator->unclogPair(pair.first, pair.second);
			}
		}
		cloggedPairs.clear();
	}

	Future<Void> excludeFailedLog(Database cx) {
		while (true) {
			auto choice = co_await race(dbInfo->onChange(), delay(30));
			if (choice.index() == 0) {

				if (dbInfo->get().recoveryState >= RecoveryState::ACCEPTING_COMMITS) {
					co_return;
				}
			} else if (choice.index() == 1) {

				// recovery state hasn't changed in 30s, exclude the failed tlog
				CODE_PROBE(true, "Exclude failed tlog");
				TraceEvent("ExcludeFailedLog")
				    .detail("TLog", tlog.get())
				    .detail("RecoveryState", dbInfo->get().recoveryState);
				std::string modes = "exclude=" + formatIpPort(tlog.get().ip, tlog.get().port);
				ConfigurationResult r = co_await ManagementAPI::changeConfig(cx.getReference(), modes, /*force=*/true);
				TraceEvent("ExcludeFailedLog").detail("Result", r);
				co_return;
			} else {
				UNREACHABLE();
			}
		}
	}

	Future<Void> waitForReady() {
		// Let Cycle issue some transactions before choosing a live log.
		co_await delay(20.0);
		while (dbInfo->get().recoveryState != RecoveryState::FULLY_RECOVERED) {
			co_await dbInfo->onChange();
		}
	}

	Future<Void> probe(Database cx) {
		// Keep the probe outside Cycle's key range. Read from a fresh transaction to verify visibility.
		const KeyRef key = "/ClogTlog/probe"_sr;
		const Value token = StringRef(deterministicRandom()->randomUniqueID().toString());
		Transaction tr(cx);
		while (true) {
			Error err;
			try {
				tr.set(key, token);
				co_await tr.commit();
				const Version committed = tr.getCommittedVersion();
				const double commitTime = now();
				tr.reset();
				Optional<Value> result = co_await tr.get(key);
				ASSERT(result.present() && result.get() == token);
				TraceEvent("ClogTlogProgress")
				    .detail("CommitVersion", committed)
				    .detail("CommitTime", commitTime)
				    .detail("ReadbackTime", now())
				    .detail("RecoveryCount", dbInfo->get().recoveryCount);
				co_return;
			} catch (Error& e) {
				err = e;
			}
			co_await tr.onError(err);
		}
	}

	Future<Void> waitForRecovery(Database cx, DBRecoveryCount before) {
		while (dbInfo->get().recoveryState == RecoveryState::FULLY_RECOVERED && dbInfo->get().recoveryCount == before) {
			co_await dbInfo->onChange();
		}
		Future<Void> excludeLog = automaticRecovery ? Never() : excludeFailedLog(cx);
		while (true) {
			while (dbInfo->get().recoveryState < RecoveryState::ACCEPTING_COMMITS ||
			       dbInfo->get().recoveryCount <= before) {
				co_await dbInfo->onChange();
			}
			const auto count = dbInfo->get().recoveryCount;
			co_await probe(cx);
			if (dbInfo->get().recoveryCount == count && dbInfo->get().recoveryState == RecoveryState::FULLY_RECOVERED) {
				co_return;
			}
			co_await delay(1.0);
		}
	}

	Future<Void> clogClient(Database cx) {
		useDisconnection = deterministicRandom()->coinflip() || automaticRecovery;
		co_await timeoutError(waitForReady(), testDuration);

		// Bound every wait after injection, including the first recovery transition. The simulator
		// must keep the partition active beyond the deadline even if the cluster cannot recover.
		const auto before = dbInfo->get().recoveryCount;
		const double start = now();
		const double deadline = start + testDuration - 10;
		ScopeExit cleanup([this]() { unclogAll(); });
		clogTlog(testDuration);
		TraceEvent("ClogTlog")
		    .detail("StartTime", start)
		    .detail("EndTime", start + testDuration)
		    .detail("Deadline", deadline)
		    .detail("TLog", tlog.get())
		    .detail("Disconnect", useDisconnection)
		    .detail("AutomaticRecovery", automaticRecovery)
		    .detail("RecoveryCount", before);

		try {
			co_await timeoutError(waitForRecovery(cx, before), deadline - now());
		} catch (Error& e) {
			if (e.code() == error_code_timed_out) {
				TraceEvent(SevError, "ClogTLogFailure")
				    .detail("TLog", tlog.get())
				    .detail("RecoveryState", dbInfo->get().recoveryState)
				    .detail("Elapsed", now() - start);
			}
			throw;
		}
		ASSERT(now() < deadline && !g_simulator->speedUpSimulation);
		recovered = true;
		TraceEvent("ClogDoneFullyRecovered")
		    .detail("Elapsed", now() - start)
		    .detail("RecoveryCount", dbInfo->get().recoveryCount);
	}
};

WorkloadFactory<ClogTlogWorkload> ClogTlogWorkloadFactory;
