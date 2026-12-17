/*
 * sim_validation.cpp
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

#include "fdbrpc/sim_validation.h"
#include "fdbrpc/TraceFileIO.h"
#include "flow/network.h"
#include "fdbrpc/simulator.h"
#include "fdbrpc/SimulatorProcessInfo.h"
#include "flow/UnitTest.h"

// used for simulation validations
static std::map<std::string, int64_t> validationData;
static std::map<int64_t, double> timedVersionsValidationData;
static std::set<UID> disabledMachines;

struct RollbackInfo {
	RollbackVersions rollback;
	std::unordered_set<UID> processedBy;
	bool forced;
};

struct ClusterRollbackData {
	// keyed by fromVersion
	std::map<int64_t, RollbackInfo> rollbacks;
	// the storage servers that made each version durable
	std::map<int64_t, std::unordered_set<UID>> durableVersions;
};

static std::unordered_map<int, ClusterRollbackData> perClusterRollbackData;

static bool versionValidationDisabled() {
	if (!g_network->isSimulated()) {
		return true;
	}
	auto policy = g_simulator->getSimulationPolicy();
	return policy && !policy->shouldRunVersionValidation();
}

void debug_setVersionCheckEnabled(UID uid, bool enabled) {
	if (enabled)
		disabledMachines.erase(uid);
	else {
		disabledMachines.insert(uid);
		debug_removeVersions(uid);
	}
}

void debug_advanceCommittedVersions(UID id, int64_t minVersion, int64_t maxVersion) {
	debug_advanceMinCommittedVersion(id, minVersion);
	debug_advanceMaxCommittedVersion(id, maxVersion);
}

void debug_advanceVersion(UID id, int64_t version, const char* suffix) {
	if (!disabledMachines.contains(id)) {
		auto& entry = validationData[id.toString() + suffix];
		if (version > entry)
			entry = version;
	}
}

void debug_advanceMinCommittedVersion(UID id, int64_t version) {
	if (versionValidationDisabled())
		return;
	debug_advanceVersion(id, version, "min");
}

void debug_advanceMaxCommittedVersion(UID id, int64_t version) {
	if (versionValidationDisabled())
		return;
	debug_advanceVersion(id, version, "max");
}

bool debug_checkPartRestoredVersion(UID id,
                                    int64_t version,
                                    std::string context,
                                    std::string minormax,
                                    Severity sev = SevError) {
	if (versionValidationDisabled())
		return false;
	if (disabledMachines.contains(id))
		return false;
	if (!validationData.contains(id.toString() + minormax)) {
		TraceEvent(SevWarn, (context + "UnknownVersion").c_str(), id).detail("RestoredVersion", version);
		return false;
	}
	int sign = minormax == "min" ? 1 : -1;
	if (version * sign < validationData[id.toString() + minormax] * sign) {
		TraceEvent(sev, (context + "DurabilityError").c_str(), id)
		    .detail("RestoredVersion", version)
		    .detail("Checking", minormax)
		    .detail("MinVersion", validationData[id.toString() + "min"])
		    .detail("MaxVersion", validationData[id.toString() + "max"]);
		return true;
	}
	return false;
}

bool debug_checkRestoredVersion(UID id, int64_t version, std::string context, Severity sev) {
	if (versionValidationDisabled())
		return false;
	return debug_checkPartRestoredVersion(id, version, context, "min", sev) ||
	       debug_checkPartRestoredVersion(id, version, context, "max", sev);
}

void debug_removeVersions(UID id) {
	if (versionValidationDisabled())
		return;
	validationData.erase(id.toString() + "min");
	validationData.erase(id.toString() + "max");
}

bool debug_versionsExist(UID id) {
	if (versionValidationDisabled())
		return false;
	return validationData.contains(id.toString() + "min") || validationData.contains(id.toString() + "max");
}

bool debug_checkMinRestoredVersion(UID id, int64_t version, std::string context, Severity sev) {
	if (versionValidationDisabled())
		return false;
	return debug_checkPartRestoredVersion(id, version, context, "min", sev);
}

bool debug_checkMaxRestoredVersion(UID id, int64_t version, std::string context, Severity sev) {
	if (versionValidationDisabled())
		return false;
	return debug_checkPartRestoredVersion(id, version, context, "max", sev);
}

static bool checkRelocationDuration;

bool debug_isCheckRelocationDuration() {
	return checkRelocationDuration;
}

void debug_setCheckRelocationDuration(bool check) {
	checkRelocationDuration = check;
}
void debug_advanceVersionTimestamp(int64_t version, double t) {
	if (versionValidationDisabled())
		return;
	timedVersionsValidationData[version] = t;
}

bool debug_checkVersionTime(int64_t version, double t, std::string context, Severity sev) {
	if (versionValidationDisabled())
		return false;
	if (!timedVersionsValidationData.contains(version)) {
		TraceEvent(SevWarn, (context + "UnknownTime").c_str())
		    .detail("VersionChecking", version)
		    .detail("TimeChecking", t);
		return false;
	}
	if (t > timedVersionsValidationData[version]) {
		TraceEvent(sev, (context + "VersionTimeError").c_str())
		    .detail("VersionChecking", version)
		    .detail("TimeChecking", t)
		    .detail("MaxTime", timedVersionsValidationData[version]);
		return true;
	}
	return false;
}

static ClusterRollbackData& currentClusterRollbackData() {
	// the unit test forces validation outside simulation, where it's all one cluster
	return perClusterRollbackData[g_network->isSimulated() ? g_simulator->getCurrentProcess()->cluster : -1];
}

Optional<RollbackVersions> debug_checkValidDurableVersion(UID id, int64_t durableVersion, bool force) {
	if (!force && versionValidationDisabled()) {
		return {};
	}
	auto& clusterData = currentClusterRollbackData();
	clusterData.durableVersions[durableVersion].insert(id);

	// A storage server that hasn't seen a forced recovery yet may be in the region it dropped, so its durable versions
	// inside the window are only checked once it processes the recovery (see debug_checkValidRollback)
	auto it = clusterData.rollbacks.lower_bound(durableVersion);
	if (it != clusterData.rollbacks.end() && !it->second.forced && durableVersion > it->second.rollback.toVersion &&
	    durableVersion < it->second.rollback.fromVersion && !it->second.processedBy.contains(id)) {
		return it->second.rollback;
	}
	return {};
}

Optional<int64_t> debug_checkValidRollback(UID id, RollbackVersions rollback, bool force) {
	if (!force && versionValidationDisabled()) {
		return {};
	}
	auto& clusterData = currentClusterRollbackData();
	auto const& info =
	    clusterData.rollbacks
	        .try_emplace(rollback.fromVersion, RollbackInfo{ .rollback = rollback, .processedBy = {}, .forced = false })
	        .first->second;

	// A forced recovery drops versions the region it lost committed, so only this storage server's own durable versions
	// must stay out of the window, since it survived the recovery
	for (auto it = clusterData.durableVersions.upper_bound(rollback.toVersion);
	     it != clusterData.durableVersions.end() && it->first < rollback.fromVersion;
	     ++it) {
		for (UID const& server : it->second) {
			if (!info.processedBy.contains(server) && (!info.forced || server == id)) {
				return it->first;
			}
		}
	}
	return {};
}

void debug_registerForcedRecoveryRollback(RollbackVersions rollback, bool force) {
	if (!force && versionValidationDisabled()) {
		return;
	}
	auto& clusterData = currentClusterRollbackData();
	auto [it, inserted] = clusterData.rollbacks.try_emplace(
	    rollback.fromVersion, RollbackInfo{ .rollback = rollback, .processedBy = {}, .forced = true });
	it->second.forced = true;
}

void debug_processRollbackInDurableVersionUpdate(UID id, RollbackVersions rollback, bool force) {
	if (!force && versionValidationDisabled()) {
		return;
	}
	auto& clusterData = currentClusterRollbackData();
	auto it = clusterData.rollbacks.find(rollback.fromVersion);
	if (it == clusterData.rollbacks.end()) {
		TraceEvent(SevError, "SSFoundMissedRecoveryVersion", id).detail("Rollback", rollback);
		return;
	}
	it->second.processedBy.insert(id);
}

TEST_CASE("/fdbrpc/rollbackValidation") {
	perClusterRollbackData.clear();

	// rollbacks after durable versions
	ASSERT(!debug_checkValidDurableVersion(UID(), 10, true).present());
	ASSERT(!debug_checkValidDurableVersion(UID(), 30, true).present());
	ASSERT(!debug_checkValidRollback(UID(), { 20, 10 }, true).present());
	ASSERT_EQ(debug_checkValidRollback(UID(), { 15, 5 }, true), Optional<int64_t>(10));
	ASSERT_EQ(debug_checkValidRollback(UID(), { 35, 25 }, true), Optional<int64_t>(30));
	perClusterRollbackData.clear();

	// durable versions after rollbacks
	ASSERT(!debug_checkValidRollback(UID(), { 40, 30 }, true).present());
	ASSERT(!debug_checkValidRollback(UID(), { 20, 10 }, true).present());
	ASSERT(!debug_checkValidDurableVersion(UID(), 20, true).present());
	ASSERT(!debug_checkValidDurableVersion(UID(), 10, true).present());
	ASSERT_EQ(debug_checkValidDurableVersion(UID(), 15, true), Optional<RollbackVersions>(RollbackVersions{ 20, 10 }));
	ASSERT(!debug_checkValidDurableVersion(UID(), 30, true).present());
	ASSERT(!debug_checkValidDurableVersion(UID(), 40, true).present());
	ASSERT(!debug_checkValidDurableVersion(UID(), 29, true).present());
	ASSERT_EQ(debug_checkValidDurableVersion(UID(), 35, true), Optional<RollbackVersions>(RollbackVersions{ 40, 30 }));

	// a storage server that processed the rollback may make versions inside it durable, even one another server that
	// hasn't processed it also proposes
	UID const processed = deterministicRandom()->randomUniqueID();
	debug_processRollbackInDurableVersionUpdate(processed, { 40, 30 }, true);
	ASSERT(!debug_checkValidDurableVersion(processed, 36, true).present());
	ASSERT_EQ(debug_checkValidDurableVersion(UID(), 36, true), Optional<RollbackVersions>(RollbackVersions{ 40, 30 }));
	perClusterRollbackData.clear();

	// every server that sees a rollback checks it, not just the first, and processed servers' durable versions are
	// skipped
	UID const first = deterministicRandom()->randomUniqueID();
	UID const second = deterministicRandom()->randomUniqueID();
	ASSERT(!debug_checkValidRollback(first, { 40, 30 }, true).present());
	debug_processRollbackInDurableVersionUpdate(first, { 40, 30 }, true);
	ASSERT(!debug_checkValidDurableVersion(first, 35, true).present());
	ASSERT(!debug_checkValidRollback(second, { 40, 30 }, true).present());
	ASSERT_EQ(debug_checkValidDurableVersion(UID(), 33, true), Optional<RollbackVersions>(RollbackVersions{ 40, 30 }));
	ASSERT_EQ(debug_checkValidRollback(second, { 40, 30 }, true), Optional<int64_t>(33));
	perClusterRollbackData.clear();

	// a forced recovery's window may hold durable versions of servers in the region it dropped, but not of a server
	// that survived it
	UID const dropped = deterministicRandom()->randomUniqueID();
	UID const survivor = deterministicRandom()->randomUniqueID();
	UID const lagging = deterministicRandom()->randomUniqueID();
	ASSERT(!debug_checkValidDurableVersion(dropped, 15, true).present());
	debug_registerForcedRecoveryRollback({ 40, 10 }, true);
	ASSERT(!debug_checkValidDurableVersion(dropped, 25, true).present());
	ASSERT(!debug_checkValidRollback(survivor, { 40, 10 }, true).present());
	debug_processRollbackInDurableVersionUpdate(survivor, { 40, 10 }, true);
	ASSERT(!debug_checkValidDurableVersion(survivor, 30, true).present());
	ASSERT(!debug_checkValidDurableVersion(lagging, 20, true).present());
	ASSERT_EQ(debug_checkValidRollback(lagging, { 40, 10 }, true), Optional<int64_t>(20));
	perClusterRollbackData.clear();

	return Void();
}
