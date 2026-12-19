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

#include <set>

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
#include "flow/ScopeExit.h"
#include "flow/genericactors.h"
#include "flow/CodeProbe.h"
#include "flow/NetworkAddress.h"
#include "flow/Error.h"
#include "flow/Trace.h"
#include "flow/flow.h"
#include "flow/network.h"
#include "flow/CoroUtils.h"

// This workload tests a gray failure scenario: a single TLog is network-partitioned from
// the rest of the cluster, except the cluster controller. This will cause proxies to
// fail to progress, and trigger a recovery. During the recovery, if this TLog is again
// recruited, the recovery can become stuck in the initializing_transaction_servers state.
// If that happens, the workload will start a "configure force exclude=IP:PORT" for the
// TLog, which would unblock the recovery to reach fully_recovered state.
struct ClogTlogWorkload : TestWorkload {
	static constexpr auto NAME = "ClogTlog";
	bool enabled;
	double testDuration;
	bool clogged = false;
	bool useDisconnection = false;
	Optional<NetworkAddress> tlog; // the tlog to be clogged with all other processes except the CC
	std::vector<std::pair<IPAddress, IPAddress>> cloggedPairs;

	explicit ClogTlogWorkload(WorkloadContext const& wcx) : TestWorkload(wcx) {
		enabled = !clientId; // only do this on the "first" client
		testDuration = getOption(options, "testDuration"_sr, 1000.0);
	}

	Future<Void> setup(Database const& cx) override { return Void(); }
	Future<Void> start(Database const& cx) override {
		if (g_network->isSimulated() && enabled)
			return timeout(reportErrors(clogClient(cx), "ClogTlogError"), testDuration, Void());
		else
			return Void();
	}
	Future<bool> check(Database const& cx) override { return true; }
	void getMetrics(std::vector<PerfMetric>& m) override {}

	// Clog a random tlog with all other processes so that this triggers a recovery
	// and the recovery may become stuck if the clogged tlog is recruited again.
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
		clogged = true;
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

	Future<Void> clogClient(Database cx) {
		if (deterministicRandom()->coinflip()) {
			useDisconnection = true;
		}

		// Let cycle workload issue some transactions.
		co_await delay(20.0);

		while (dbInfo->get().recoveryState < RecoveryState::FULLY_RECOVERED) {
			co_await dbInfo->onChange();
		}

		double startTime = now();
		double workloadEnd = now() + testDuration - 10;
		TraceEvent("ClogTlog").detail("StartTime", startTime).detail("EndTime", workloadEnd);

		// Clog and wait for recovery to happen
		clogTlog(workloadEnd - now());
		while (dbInfo->get().recoveryState == RecoveryState::FULLY_RECOVERED) {
			co_await dbInfo->onChange();
		}

		bool useGrayFailureToRecover = false;
		if (deterministicRandom()->coinflip() && useDisconnection) {
			// Use gray failure instead of exclusion to recover the cluster.
			TraceEvent("ClogTLogUseGrayFailreToRecover").log();
			useGrayFailureToRecover = true;
		}

		// start exclusion and wait for fully recovery. When using gray failure, the cluster should recover by itself
		// eventually.
		Future<Void> excludeLog = useGrayFailureToRecover ? Never() : excludeFailedLog(cx);
		Future<Void> onChange = dbInfo->onChange();
		while (true) {
			auto choice = co_await race(onChange, delayUntil(workloadEnd));
			if (choice.index() == 0) {

				if (dbInfo->get().recoveryState == RecoveryState::FULLY_RECOVERED) {
					TraceEvent("ClogDoneFullyRecovered").log();
					unclogAll();
					co_return;
				}
				onChange = dbInfo->onChange();
			} else if (choice.index() == 1) {

				// Expect to reach fully recovered state before workload ends
				TraceEvent(SevError, "ClogTLogFailure").detail("RecoveryState", dbInfo->get().recoveryState);
				co_return;
			} else {
				UNREACHABLE();
			}
		}
	}
};

WorkloadFactory<ClogTlogWorkload> ClogTlogWorkloadFactory;

struct ClogTlogTransientWorkload : ClogTlogWorkload {
	static constexpr auto NAME = "ClogTlogTransient";
	using ClogTlogWorkload::ClogTlogWorkload;
	bool verified = false;

	Future<Void> start(Database const& cx) override {
		if (enabled && g_network->isSimulated()) {
			return timeoutError(runTransient(cx), testDuration);
		}
		return Void();
	}

	Future<bool> check(Database const& cx) override { return !enabled || !g_network->isSimulated() || verified; }

	Future<Void> verifyProgress(Database cx, Value value) {
		const KeyRef key = "/ClogTlogTransient/probe"_sr;
		Transaction tr(cx);
		while (true) {
			Error err;
			try {
				tr.set(key, value);
				co_await tr.commit();
				tr.reset();
				Optional<Value> result = co_await tr.get(key);
				ASSERT(result.present() && result.get() == value);
				co_return;
			} catch (Error& e) {
				if (e.code() == error_code_actor_cancelled) {
					throw;
				}
				err = e;
			}
			co_await tr.onError(err);
		}
	}

	// Watch independently so a retrying transaction cannot hide a short recovery.
	Future<Void> watchRecovery(DBRecoveryCount generation) {
		while (dbInfo->get().recoveryState == RecoveryState::FULLY_RECOVERED &&
		       dbInfo->get().recoveryCount == generation) {
			co_await dbInfo->onChange();
		}
		TraceEvent(SevError, "ClogTlogTransientUnexpectedRecovery")
		    .detail("Before", generation)
		    .detail("After", dbInfo->get().recoveryCount)
		    .detail("State", dbInfo->get().recoveryState);
		throw operation_failed();
	}

	Future<Void> briefDisconnect(Database cx, Value token) {
		Future<Void> inFlight;
		{
			ScopeExit cleanup([this]() { unclogAll(); });
			useDisconnection = true;
			clogTlog(1.0);
			ASSERT(!cloggedPairs.empty() && !g_simulator->speedUpSimulation);
			std::set<IPAddress> witnesses;
			for (const auto& proxy : dbInfo->get().client.commitProxies) {
				if (proxy.address().ip != dbInfo->get().clusterInterface.address().ip &&
				    proxy.address().ip != tlog.get().ip) {
					witnesses.insert(proxy.address().ip);
				}
			}
			TraceEvent("ClogTlogTransientStart")
			    .detail("TLog", tlog.get())
			    .detail("RecoveryCount", dbInfo->get().recoveryCount)
			    .detail("ProxyHosts", witnesses.size())
			    .detail("Attempt", token);
			inFlight = verifyProgress(cx, token);
			co_await delay(1.0);
		}
		co_await inFlight;
		TraceEvent("ClogTlogTransientProgress").detail("Attempt", token);
	}

	Future<Void> exercisePartition(Database cx) {
		// A successful commit between interruptions must clear the previous stall.
		co_await briefDisconnect(cx, "first"_sr);
		co_await delay(3.0);
		co_await briefDisconnect(cx, "second"_sr);
		// Keep watching past the commit proxy's normal 20-second liveness timeout.
		co_await delay(25.0);
		co_await verifyProgress(cx, "after"_sr);
	}

	Future<Void> runTransient(Database cx) {
		while (true) {
			while (dbInfo->get().recoveryState != RecoveryState::FULLY_RECOVERED) {
				co_await dbInfo->onChange();
			}
			const auto generation = dbInfo->get().recoveryCount;
			co_await delay(15.0);
			co_await verifyProgress(cx, "before"_sr);
			if (dbInfo->get().recoveryState == RecoveryState::FULLY_RECOVERED &&
			    dbInfo->get().recoveryCount == generation) {
				co_await (watchRecovery(generation) || exercisePartition(cx));
				TraceEvent("ClogTlogTransientComplete").detail("RecoveryCount", generation);
				verified = true;
				co_return;
			}
		}
	}
};

WorkloadFactory<ClogTlogTransientWorkload> ClogTlogTransientWorkloadFactory;
