/*
 * SlowTLogMonitor.cpp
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

// Correlate intermittent TLog stalls with local I/O and waits on other machines.

#include "ClusterController.h"
#include "fdbclient/ClusterConnectionMemoryRecord.h"
#include "fdbrpc/SlowTLogMetrics.h"
#include "fdbserver/core/ServerDBInfo.h"
#include "fdbserver/core/WorkerEvents.h"
#include "flow/UnitTest.h"

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <deque>
#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace {

constexpr double slowCommitSeconds = 0.100;
constexpr double slowIOSeconds = 0.050;
constexpr int windowMinutes = 30;
constexpr int quietMinutes = 180;

// Allow for the sketch's relative error on both sides of each comparison.
// A value at the threshold can round up into the first bucket above it.
double lowerEstimate(double seconds) {
	return seconds / (1 + slow_tlog::RELATIVE_ERROR);
}

double upperEstimate(double seconds) {
	return seconds / (1 - slow_tlog::RELATIVE_ERROR);
}

struct RoleLocation {
	NetworkAddress address;
	UID workerId;
	std::string machine;
	std::string dc;

	bool operator==(RoleLocation const&) const = default;
};

struct Participants {
	UID recruitment;
	std::map<UID, RoleLocation> logs;
	std::map<UID, RoleLocation> proxies;

	bool operator==(Participants const&) const = default;
};

// Only the current local log sets receive pushes from commit proxies. A worker
// can serve multiple roles, but needs only one request for its completed minute.
Participants participants(ClusterControllerData const& controller, std::vector<WorkerDetails>* workers = nullptr) {
	auto const& info = controller.db.serverInfo->get();
	Participants result;
	if (info.recoveryState < RecoveryState::ACCEPTING_COMMITS || info.logSystemConfig.stopped) {
		return result;
	}
	result.recruitment = info.logSystemConfig.recruitmentID;
	std::set<UID> requested;
	auto add = [&](auto& roles, UID id, NetworkAddress address, Optional<Key> const& process) {
		auto it = controller.id_worker.find(process);
		if (!process.present() || it == controller.id_worker.end() || !it->second.verified) {
			return;
		}
		auto const& worker = it->second.details.interf;
		auto machine = worker.locality.machineId();
		if (worker.address() != address || !machine.present() || machine.get().empty()) {
			return;
		}
		auto dc = worker.locality.dcId();
		roles.emplace(
		    id,
		    RoleLocation{ address, worker.id(), machine.get().toString(), dc.present() ? dc.get().toString() : "" });
		if (workers && requested.insert(worker.id()).second) {
			workers->push_back(it->second.details);
		}
	};
	for (auto const& log : info.logSystemConfig.allLocalLogs()) {
		add(result.logs, log.id(), log.address(), log.filteredLocality.processId());
	}
	for (auto const& proxy : info.client.commitProxies) {
		if (!proxy.provisional) {
			add(result.proxies, proxy.id(), proxy.address(), proxy.processId);
		}
	}
	return result;
}

// An absent or invalid field cannot establish either a slow operation or a healthy peer.
Optional<double> latency(TraceEventFields const& report, std::string const& key) {
	std::string value;
	double seconds;
	if (report.tryGetValue(key, value) && report.tryGetDouble(key, seconds) && std::isfinite(seconds) && seconds >= 0) {
		return seconds;
	}
	return {};
}

struct SlowMinute {
	int64_t minute;
	double durable;
	double worstPeer;
	Optional<double> io;
	int slowProxyMachines;
};

struct Warning {
	UID log;
	bool newEpisode;
	int slowMinutes;
	int ioMinutes;
	int proxyMinutes;
	SlowMinute latest;
};

class SlowTLogMonitor {
	Participants roles;
	std::map<UID, std::deque<SlowMinute>> history;
	std::map<std::pair<std::string, std::string>, int64_t> lastMatch;
	int64_t lastMinute = -1;

	Optional<SlowMinute> checkMinute(UID log,
	                                 int64_t minute,
	                                 std::map<UID, double> const& durable,
	                                 WorkerEvents const& reports) const {
		auto const& target = roles.logs.at(log);
		double delay = durable.at(log);
		if (lowerEstimate(delay) <= slowCommitSeconds) {
			return {};
		}

		std::set<std::string> peers;
		double worstPeer = 0;
		for (auto const& [id, seconds] : durable) {
			auto const& peer = roles.logs.at(id);
			if (peer.dc == target.dc && peer.machine != target.machine) {
				peers.insert(peer.machine);
				worstPeer = std::max(worstPeer, seconds);
			}
		}
		if (peers.size() < 2 || lowerEstimate(delay) <= 10 * upperEstimate(worstPeer)) {
			return {};
		}

		auto const& local = reports.at(target.address);
		auto io = latency(local, "Write");
		auto sync = latency(local, "Sync");
		if (sync.present() && (!io.present() || sync.get() > io.get())) {
			io = sync;
		}
		std::set<std::string> slowProxies;
		auto key = slow_tlog::pushKey(log);
		for (auto const& [id, proxy] : roles.proxies) {
			auto it = reports.find(proxy.address);
			if (proxy.machine != target.machine && it != reports.end() &&
			    lowerEstimate(latency(it->second, key).orDefault(0.0)) > slowCommitSeconds) {
				slowProxies.insert(proxy.machine);
			}
		}
		return SlowMinute{ minute, delay, worstPeer, io, static_cast<int>(slowProxies.size()) };
	}

public:
	std::vector<Warning> observe(Participants const& current, int64_t minute, WorkerEvents reports) {
		if (roles != current) {
			roles = current;
			history.clear();
		}
		if (minute <= lastMinute) {
			return {};
		}
		lastMinute = minute;
		std::erase_if(lastMatch, [minute](auto const& entry) { return minute - entry.second >= quietMinutes; });
		std::erase_if(reports, [expected = std::to_string(minute)](auto const& entry) {
			std::string reported;
			return !entry.second.tryGetValue("Minute", reported) || reported != expected;
		});

		std::map<UID, double> durable;
		for (auto const& [id, location] : roles.logs) {
			auto it = reports.find(location.address);
			if (it != reports.end()) {
				auto seconds = latency(it->second, slow_tlog::durableKey(id));
				if (seconds.present()) {
					durable.emplace(id, seconds.get());
				}
			}
		}

		std::vector<Warning> warnings;
		for (auto const& [id, location] : roles.logs) {
			auto& samples = history[id];
			while (!samples.empty() && minute - samples.front().minute >= windowMinutes) {
				samples.pop_front();
			}
			auto sample = durable.contains(id) ? checkMinute(id, minute, durable, reports) : Optional<SlowMinute>();
			if (sample.present()) {
				samples.push_back(sample.get());
			}
			if (samples.size() < 3) {
				continue;
			}

			// Disk and proxy evidence can occur in different slow minutes.
			int ioMinutes = 0;
			int proxyMinutes = 0;
			for (auto const& s : samples) {
				ioMinutes += s.io.present() && lowerEstimate(s.io.get()) > slowIOSeconds;
				proxyMinutes += s.slowProxyMachines >= 2;
			}
			if (ioMinutes >= 2 && proxyMinutes >= 2) {
				auto machine = std::make_pair(location.dc, location.machine);
				bool newEpisode = !lastMatch.contains(machine);
				lastMatch[machine] = minute;
				// Keep the episode open while the window matches. Only trace fresh evidence.
				if (sample.present()) {
					warnings.push_back(
					    { id, newEpisode, static_cast<int>(samples.size()), ioMinutes, proxyMinutes, sample.get() });
				}
			}
		}
		return warnings;
	}
};

} // namespace

Future<Void> ClusterControllerData::monitorSlowTLogs() {
	SlowTLogMonitor monitor;
	while (true) {
		// Give workers time to close the same wall-clock minute before polling.
		double wall = g_network->timer();
		co_await delay((std::floor((wall - 5) / 60) + 1) * 60 + 5 - wall);
		int64_t minute = slow_tlog::currentMinute() - 1;
		std::vector<WorkerDetails> workers;
		auto roles = participants(*this, &workers);
		if (roles.logs.empty() || roles.proxies.empty()) {
			monitor.observe(roles, minute, {});
			continue;
		}
		auto result = co_await latestEventOnWorkers(std::move(workers), slow_tlog::EVENT_NAME);
		auto current = participants(*this);
		if (!result.present() || current != roles || slow_tlog::currentMinute() != minute + 1) {
			monitor.observe(current, minute, {});
			continue;
		}
		for (auto const& warning : monitor.observe(roles, minute, std::move(result.get().first))) {
			auto const& location = roles.logs.at(warning.log);
			TraceEvent event(warning.newEpisode ? SevWarn : SevInfo, "SuspectedSlowTLogDisk", warning.log);
			event.detail("TLog", location.address)
			    .detail("MachineId", location.machine)
			    .detail("DCId", location.dc)
			    .detail("NewEpisode", warning.newEpisode)
			    .detail("WindowEnd", (minute + 1) * 60)
			    .detail("SlowMinutes", warning.slowMinutes)
			    .detail("SlowIOMinutes", warning.ioMinutes)
			    .detail("SlowProxyMinutes", warning.proxyMinutes)
			    .detail("LastSlowMinuteStart", warning.latest.minute * 60)
			    .detail("LastDurableP999Seconds", warning.latest.durable)
			    .detail("LastWorstPeerP999Seconds", warning.latest.worstPeer)
			    .detail("LastSlowProxyMachines", warning.latest.slowProxyMachines);
			if (warning.latest.io.present()) {
				event.detail("LastLocalIOP999Seconds", warning.latest.io.get());
			}
		}
	}
}

namespace {

TEST_CASE("/fdbserver/clustercontroller/SlowTLog/CurrentWorkers") {
	ClusterControllerData controller(ClusterControllerFullInterface(),
	                                 LocalityData(),
	                                 ServerCoordinators(Reference<IClusterConnectionRecord>(
	                                     new ClusterConnectionMemoryRecord(ClusterConnectionString()))),
	                                 makeReference<AsyncVar<Optional<UID>>>());
	NetworkAddress address(1, 4500);
	LocalityData locality;
	locality.set(LocalityData::keyProcessId, "worker"_sr);
	locality.set(LocalityData::keyMachineId, "host"_sr);
	auto& registration = controller.id_worker[locality.processId()];
	registration.details.interf = WorkerInterface(locality);
	registration.details.interf.tLog = RequestStream<InitializeTLogRequest>(Endpoint({ address }, UID(1, 2)));

	TLogInterface log(locality);
	log.peekMessages = RequestStream<TLogPeekRequest>(Endpoint({ address }, UID(3, 4)));
	TLogSet local;
	local.tLogs.push_back(OptionalInterface(log));
	CommitProxyInterface proxy;
	proxy.processId = locality.processId();
	proxy.provisional = false;
	proxy.commit = PublicRequestStream<CommitTransactionRequest>(Endpoint({ address }, UID(5, 6)));
	ServerDBInfo info;
	info.recoveryState = RecoveryState::ACCEPTING_COMMITS;
	info.logSystemConfig.tLogs.push_back(local);
	info.client.commitProxies.push_back(proxy);
	controller.db.serverInfo->set(info);
	ASSERT(participants(controller).logs.empty());
	registration.verified = true;
	std::vector<WorkerDetails> workers;
	auto current = participants(controller, &workers);
	ASSERT(current.logs.contains(log.id()));
	ASSERT(current.proxies.contains(proxy.id()));
	ASSERT_EQ(workers.size(), 1);

	info.logSystemConfig.tLogs.front().isLocal = false;
	info.client.commitProxies.front().provisional = true;
	info.id = deterministicRandom()->randomUniqueID();
	controller.db.serverInfo->set(info);
	auto inactive = participants(controller);
	ASSERT(inactive.logs.empty() && inactive.proxies.empty());
	return Void();
}

struct SlowTLogFixture {
	UID target{ 1, 1 }, peerA{ 2, 2 }, peerB{ 3, 3 }, proxyA{ 4, 4 }, proxyB{ 5, 5 };
	Participants roles;
	SlowTLogMonitor monitor;

	SlowTLogFixture() {
		roles.logs[target] = { NetworkAddress(1, 4500), target, "target", "dc" };
		roles.logs[peerA] = { NetworkAddress(2, 4500), peerA, "peerA", "dc" };
		roles.logs[peerB] = { NetworkAddress(3, 4500), peerB, "peerB", "dc" };
		roles.proxies[proxyA] = { NetworkAddress(4, 4500), proxyA, "proxyA", "dc" };
		roles.proxies[proxyB] = { NetworkAddress(5, 4500), proxyB, "proxyB", "dc" };
	}

	WorkerEvents reports(int64_t minute,
	                     std::string durable = "0.2",
	                     std::string peer = "0.005",
	                     std::string io = "0.08",
	                     std::string push = "0.15",
	                     std::string operation = "Write") const {
		WorkerEvents result;
		auto& local = result[roles.logs.at(target).address];
		local.addField(slow_tlog::durableKey(target), durable);
		if (!io.empty()) {
			local.addField(operation, io);
		}
		result[roles.logs.at(peerA).address].addField(slow_tlog::durableKey(peerA), "0.001");
		result[roles.logs.at(peerB).address].addField(slow_tlog::durableKey(peerB), peer);
		for (auto const& [id, proxy] : roles.proxies) {
			result[proxy.address].addField(slow_tlog::pushKey(target), push);
		}
		for (auto& [address, fields] : result) {
			fields.addField("Minute", std::to_string(minute));
		}
		return result;
	}

	std::vector<Warning> observe(int64_t minute) { return monitor.observe(roles, minute, reports(minute)); }
};

TEST_CASE("/fdbserver/clustercontroller/SlowTLog/IndependentEvidence") {
	SlowTLogFixture f;
	ASSERT(f.monitor.observe(f.roles, 0, f.reports(0, "0.2", "0.005", "0.08", "0.1")).empty());
	ASSERT(f.monitor.observe(f.roles, 12, f.reports(12, "0.2", "0.005", "0.08", "0.15", "Sync")).empty());
	auto warnings = f.monitor.observe(f.roles, 29, f.reports(29, "0.2", "0.005", ""));
	ASSERT_EQ(warnings.size(), 1);
	auto const& w = warnings.front();
	ASSERT(w.log == f.target && w.newEpisode);
	ASSERT_EQ(w.slowMinutes, 3);
	ASSERT_EQ(w.ioMinutes, 2);
	ASSERT_EQ(w.proxyMinutes, 2);
	ASSERT(!w.latest.io.present());
	ASSERT(f.observe(29).empty());
	// Minute zero supplied the second disk vote. Once it expires, another slow
	// minute without local I/O evidence cannot sustain the match.
	ASSERT(f.monitor.observe(f.roles, 30, f.reports(30, "0.2", "0.005", "")).empty());
	return Void();
}

TEST_CASE("/fdbserver/clustercontroller/SlowTLog/SketchThresholds") {
	// Exercise the actual worker report format, including rounding at each cutoff.
	auto detects = [](double durable, double peer, double io, double push) {
		SlowTLogFixture f;
		std::map<NetworkAddress, slow_tlog::Sampler> workers;
		for (int minute = 0; minute < 3; ++minute) {
			for (auto const& [id, location] : f.roles.logs) {
				auto& worker = workers[location.address];
				worker.add(minute, slow_tlog::Metric::Durable, id == f.target ? durable : peer, id);
				if (id == f.target) {
					worker.add(minute, slow_tlog::Metric::Sync, io);
				}
			}
			for (auto const& [id, location] : f.roles.proxies) {
				workers[location.address].add(minute, slow_tlog::Metric::Push, push, f.target);
			}
			WorkerEvents reports;
			for (auto& [address, worker] : workers) {
				reports[address] = worker.completedMinute(minute + 1);
			}
			if (!f.monitor.observe(f.roles, minute, std::move(reports)).empty()) {
				return true;
			}
		}
		return false;
	};
	ASSERT(detects(0.2, 0.005, 0.080, 0.15));
	ASSERT(!detects(0.1, 0.005, 0.080, 0.15));
	ASSERT(!detects(0.2, 0.020, 0.080, 0.15));
	ASSERT(!detects(0.2, 0.005, 0.050, 0.15));
	ASSERT(!detects(0.2, 0.005, 0.080, 0.10));
	return Void();
}

TEST_CASE("/fdbserver/clustercontroller/SlowTLog/RejectWeakEvidence") {
	SlowTLogFixture f;
	for (int i = 0; i < 3; ++i) {
		ASSERT(f.monitor.observe(f.roles, i, f.reports(i, "0.1")).empty());
	}
	for (int i = 3; i < 6; ++i) {
		ASSERT(f.monitor.observe(f.roles, i, f.reports(i, "0.2", "0.02")).empty());
	}
	for (int i = 6; i < 9; ++i) {
		ASSERT(f.monitor.observe(f.roles, i, f.reports(i, "0.2", "invalid")).empty());
	}
	for (int i = 9; i < 12; ++i) {
		ASSERT(f.monitor.observe(f.roles, i, f.reports(i, "0.2", "0.005", "0.05")).empty());
	}
	// Two genuine observations are still insufficient if the remaining reports are stale.
	SlowTLogFixture sparse;
	ASSERT(sparse.observe(0).empty());
	ASSERT(sparse.observe(1).empty());
	ASSERT(sparse.monitor.observe(sparse.roles, 2, sparse.reports(1)).empty());
	auto missingPeer = sparse.reports(3);
	missingPeer.erase(sparse.roles.logs.at(sparse.peerB).address);
	ASSERT(sparse.monitor.observe(sparse.roles, 3, std::move(missingPeer)).empty());
	return Void();
}

TEST_CASE("/fdbserver/clustercontroller/SlowTLog/DistinctMachinesAndRoles") {
	SlowTLogFixture f;
	auto noWarning = [&](int first) {
		for (int i = first; i < first + 3; ++i) {
			ASSERT(f.observe(i).empty());
		}
	};
	f.roles.logs[f.peerB].machine = "peerA";
	noWarning(0);
	f.roles.logs[f.peerB].machine = "peerB";
	f.roles.logs[f.peerB].dc = "other";
	noWarning(3);
	f.roles.logs[f.peerB].dc = "dc";
	f.roles.proxies[f.proxyB].machine = "proxyA";
	noWarning(6);
	f.roles.proxies[f.proxyB].machine = "target";
	noWarning(9);
	f.roles.proxies[f.proxyB].machine = "proxyB";
	ASSERT(f.observe(12).empty());
	ASSERT(f.observe(13).empty());
	f.roles.recruitment = UID(42, 42);
	ASSERT(f.observe(14).empty());
	ASSERT(f.observe(15).empty());
	f.roles.logs[f.target].workerId = UID(7, 7);
	ASSERT(f.observe(16).empty());
	ASSERT(f.observe(17).empty());
	ASSERT_EQ(f.observe(18).size(), 1);
	return Void();
}

TEST_CASE("/fdbserver/clustercontroller/SlowTLog/GroupByMachine") {
	SlowTLogFixture f;
	ASSERT(f.observe(0).empty());
	ASSERT(f.observe(1).empty());
	auto first = f.observe(2);
	ASSERT(first.size() == 1 && first.front().newEpisode);
	auto update = f.observe(3);
	ASSERT(update.size() == 1 && !update.front().newEpisode);
	// Recovery discards the evidence, but a recurrence on this machine belongs to the same episode.
	f.roles.recruitment = UID(8, 8);
	auto replacement = f.roles.logs.extract(f.target);
	f.target = UID(9, 9);
	replacement.key() = f.target;
	f.roles.logs.insert(std::move(replacement));
	ASSERT(f.observe(180).empty());
	ASSERT(f.observe(181).empty());
	auto repeat = f.observe(182);
	ASSERT(repeat.size() == 1 && !repeat.front().newEpisode);
	ASSERT(f.observe(360).empty());
	ASSERT(f.observe(361).empty());
	auto next = f.observe(362);
	ASSERT(next.size() == 1 && next.front().newEpisode);
	return Void();
}

} // namespace
