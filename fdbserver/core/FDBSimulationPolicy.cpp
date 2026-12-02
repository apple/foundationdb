/*
 * FDBSimulationPolicy.cpp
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

#include "fdbserver/core/FDBSimulationPolicy.h"

#include <algorithm>
#include <map>
#include <set>
#include <vector>

#include "fdbclient/GenericManagementAPI.h"
#include "fdbclient/SimulationCapabilities.h"
#include "fdbclient/SystemData.h"
#include "fdbrpc/Replication.h"
#include "fdbrpc/ReplicationUtils.h"
#include "fdbrpc/SimulatorProcessInfo.h"
#include "fdbrpc/simulator.h"
#include "fdbserver/core/FDBSimulatorProcessInfo.h"
#include "flow/UnitTest.h"

FDBExtraDatabaseMode stringToFDBExtraDatabaseMode(const std::string& databaseMode) {
	if (databaseMode == "Disabled") {
		return FDBExtraDatabaseMode::Disabled;
	} else if (databaseMode == "LocalOrSingle") {
		return FDBExtraDatabaseMode::LocalOrSingle;
	} else if (databaseMode == "Single") {
		return FDBExtraDatabaseMode::Single;
	} else if (databaseMode == "Local") {
		return FDBExtraDatabaseMode::Local;
	} else if (databaseMode == "Multiple") {
		return FDBExtraDatabaseMode::Multiple;
	} else {
		TraceEvent(SevError, "UnknownExtraDatabaseMode").detail("DatabaseMode", databaseMode);
		ASSERT(false);
		throw internal_error();
	}
}

namespace {

std::string regionConfigurationString(StatusArray const& regions) {
	return "regions=" + json_spirit::write_string(json_spirit::mValue(regions), json_spirit::Output_options::none);
}

std::string disabledRegionConfiguration(StatusArray regions, std::string const& dcId) {
	int matches = 0;
	for (auto& region : regions) {
		for (auto& datacenter : region.get_obj().at("datacenters").get_array()) {
			auto& dc = datacenter.get_obj();
			auto satellite = dc.find("satellite");
			if (satellite != dc.end() && satellite->second.get_int() == 1) {
				continue;
			}
			if (dc.at("id").get_str() == dcId) {
				dc["priority"] = -1;
				++matches;
			} else if (dc.at("priority").get_int() < 0) {
				dc["priority"] = 1;
			}
		}
	}
	ASSERT_EQ(matches, 1);
	return regionConfigurationString(regions);
}

void restoreRestartedRegionConfiguration(FDBSimulationPolicyState& state,
                                         DatabaseConfiguration const& configuration,
                                         bool restartingTest) {
	if (!restartingTest || configuration.usableRegions < 2 || configuration.regions.size() != 2 ||
	    !state.originalRegions.empty()) {
		return;
	}

	// Older restart files do not contain these commands. Preserve the persisted region JSON, including its
	// ordering and satellite settings, and capture it only once before a workload changes the configuration.
	Optional<ValueRef> storedRegions = configuration.get("regions"_sr.withPrefix(configKeysPrefix));
	ASSERT(storedRegions.present());
	auto regions = BinaryReader::fromStringRef<StatusObject>(storedRegions.get(), IncludeVersion());
	state.setRegionConfiguration(regions.at("regions").get_array(),
	                             configuration.regions[0].dcId.toString(),
	                             configuration.regions[1].dcId.toString());
}

FDBSimulationPolicyState& policyState() {
	static auto* state = new FDBSimulationPolicyState;
	return *state;
}

// Applies FDB replication and test configuration to availability, process-kill, and
// storage capability decisions without exposing FDB-specific state to the generic simulator.
class FDBSimulationPolicy final : public IFDBSimulationPolicy {
public:
	bool shouldIncludeInAvailabilityCheck(ProcessInfo const& processInfo) const override {
		return isAvailableSimulatorProcessClass(processInfo);
	}

	bool datacenterDead(Optional<Standalone<StringRef>> dcId,
	                    std::vector<ProcessInfo*> const& allProcesses) const override {
		if (!dcId.present()) {
			return false;
		}

		LocalityGroup primaryProcessesDead;
		std::vector<LocalityData> primaryLocalitiesLeft;

		for (auto processInfo : allProcesses) {
			if (!processInfo->isSpawnedKVProcess() && isAvailableSimulatorProcessClass(processInfo) &&
			    processInfo->locality.dcId() == dcId) {
				if (processInfo->isExcluded() || processInfo->isCleared() || !processInfo->isAvailable()) {
					primaryProcessesDead.add(processInfo->locality);
				} else {
					primaryLocalitiesLeft.push_back(processInfo->locality);
				}
			}
		}

		std::vector<LocalityData> badCombo;
		auto const& state = fdbSimulationPolicyState();

		bool primaryTLogsDead = state.tLogWriteAntiQuorum ? !validateAllCombinations(badCombo,
		                                                                             primaryProcessesDead,
		                                                                             state.tLogPolicy,
		                                                                             primaryLocalitiesLeft,
		                                                                             state.tLogWriteAntiQuorum,
		                                                                             false)
		                                                  : primaryProcessesDead.validate(state.tLogPolicy);
		if (state.usableRegions > 1 && state.remoteTLogPolicy && !primaryTLogsDead) {
			primaryTLogsDead = primaryProcessesDead.validate(state.remoteTLogPolicy);
		}
		return primaryTLogsDead || primaryProcessesDead.validate(state.storagePolicy);
	}

	bool shouldRunVersionValidation() const override { return fdbSimulationPolicyState().extraDatabases.empty(); }

	bool canSwapToMachine(Optional<Standalone<StringRef>> const&) const override {
		return fdbSimulationPolicyState().extraDatabases.empty();
	}

	bool checkInjectedCorruption(NetworkAddress const& address) const override {
		auto const& corruptWorkerMap = fdbSimulationPolicyState().corruptWorkerMap;
		auto iter = corruptWorkerMap.find(address);
		if (iter != corruptWorkerMap.end()) {
			return iter->second;
		}
		return false;
	}

	bool hasCapability(FDBSimulationCapability capability) const override {
		switch (capability) {
		case FDBSimulationCapability::WarnOnStorageMismatch:
			return fdbSimulationPolicyState().tssMode == FDBTSSMode::EnabledDropMutations;
		case FDBSimulationCapability::StorageReplicaFaultInjection:
			return fdbSimulationPolicyState().tssMode >= FDBTSSMode::EnabledAddDelay;
		case FDBSimulationCapability::StorageReplicaDelay:
			return fdbSimulationPolicyState().tssMode == FDBTSSMode::EnabledAddDelay;
		case FDBSimulationCapability::StorageReplicaMutationDrop:
			return fdbSimulationPolicyState().tssMode == FDBTSSMode::EnabledDropMutations;
		case FDBSimulationCapability::LimitStorageServerReadBytes:
			return fdbSimulationPolicyState().tssMode == FDBTSSMode::Disabled;
		}
		UNREACHABLE();
	}

	bool canKillProcesses(std::vector<ProcessInfo*> const& availableProcesses,
	                      std::vector<ProcessInfo*> const& deadProcesses,
	                      KillType kt,
	                      KillType* newKillType) const override {
		auto const& state = fdbSimulationPolicyState();
		bool canSurvive = true;
		int nQuorum = ((state.desiredCoordinators + 1) / 2) * 2 - 1;

		KillType newKt = kt;
		if ((kt == KillType::KillInstantly) || (kt == KillType::InjectFaults) || (kt == KillType::FailDisk) ||
		    (kt == KillType::RebootAndDelete) || (kt == KillType::RebootProcessAndDelete)) {
			LocalityGroup primaryProcessesLeft, primaryProcessesDead;
			LocalityGroup primarySatelliteProcessesLeft, primarySatelliteProcessesDead;
			LocalityGroup remoteProcessesLeft, remoteProcessesDead;
			LocalityGroup remoteSatelliteProcessesLeft, remoteSatelliteProcessesDead;

			std::vector<LocalityData> primaryLocalitiesDead, primaryLocalitiesLeft;
			std::vector<LocalityData> primarySatelliteLocalitiesDead, primarySatelliteLocalitiesLeft;
			std::vector<LocalityData> remoteLocalitiesDead, remoteLocalitiesLeft;
			std::vector<LocalityData> remoteSatelliteLocalitiesDead, remoteSatelliteLocalitiesLeft;

			std::vector<LocalityData> badCombo;
			std::set<Optional<Standalone<StringRef>>> uniqueMachines;

			if (!state.primaryDcId.present() || state.usableRegions == 1) {
				for (auto processInfo : availableProcesses) {
					primaryProcessesLeft.add(processInfo->locality);
					primaryLocalitiesLeft.push_back(processInfo->locality);
					uniqueMachines.insert(processInfo->locality.zoneId());
				}
				for (auto processInfo : deadProcesses) {
					primaryProcessesDead.add(processInfo->locality);
					primaryLocalitiesDead.push_back(processInfo->locality);
				}
			} else {
				for (auto processInfo : availableProcesses) {
					uniqueMachines.insert(processInfo->locality.zoneId());
					if (processInfo->locality.dcId() == state.primaryDcId) {
						primaryProcessesLeft.add(processInfo->locality);
						primaryLocalitiesLeft.push_back(processInfo->locality);
					}
					if (processInfo->locality.dcId() == state.remoteDcId) {
						remoteProcessesLeft.add(processInfo->locality);
						remoteLocalitiesLeft.push_back(processInfo->locality);
					}
					if (std::find(state.primarySatelliteDcIds.begin(),
					              state.primarySatelliteDcIds.end(),
					              processInfo->locality.dcId()) != state.primarySatelliteDcIds.end()) {
						primarySatelliteProcessesLeft.add(processInfo->locality);
						primarySatelliteLocalitiesLeft.push_back(processInfo->locality);
					}
					if (std::find(state.remoteSatelliteDcIds.begin(),
					              state.remoteSatelliteDcIds.end(),
					              processInfo->locality.dcId()) != state.remoteSatelliteDcIds.end()) {
						remoteSatelliteProcessesLeft.add(processInfo->locality);
						remoteSatelliteLocalitiesLeft.push_back(processInfo->locality);
					}
				}
				for (auto processInfo : deadProcesses) {
					if (processInfo->locality.dcId() == state.primaryDcId) {
						primaryProcessesDead.add(processInfo->locality);
						primaryLocalitiesDead.push_back(processInfo->locality);
					}
					if (processInfo->locality.dcId() == state.remoteDcId) {
						remoteProcessesDead.add(processInfo->locality);
						remoteLocalitiesDead.push_back(processInfo->locality);
					}
					if (std::find(state.primarySatelliteDcIds.begin(),
					              state.primarySatelliteDcIds.end(),
					              processInfo->locality.dcId()) != state.primarySatelliteDcIds.end()) {
						primarySatelliteProcessesDead.add(processInfo->locality);
						primarySatelliteLocalitiesDead.push_back(processInfo->locality);
					}
					if (std::find(state.remoteSatelliteDcIds.begin(),
					              state.remoteSatelliteDcIds.end(),
					              processInfo->locality.dcId()) != state.remoteSatelliteDcIds.end()) {
						remoteSatelliteProcessesDead.add(processInfo->locality);
						remoteSatelliteLocalitiesDead.push_back(processInfo->locality);
					}
				}
			}

			bool tooManyDead = false;
			bool notEnoughLeft = false;
			bool primaryTLogsDead = state.tLogWriteAntiQuorum ? !validateAllCombinations(badCombo,
			                                                                             primaryProcessesDead,
			                                                                             state.tLogPolicy,
			                                                                             primaryLocalitiesLeft,
			                                                                             state.tLogWriteAntiQuorum,
			                                                                             false)
			                                                  : primaryProcessesDead.validate(state.tLogPolicy);
			if (state.usableRegions > 1 && state.remoteTLogPolicy && !primaryTLogsDead) {
				primaryTLogsDead = primaryProcessesDead.validate(state.remoteTLogPolicy);
			}

			if (!state.primaryDcId.present()) {
				tooManyDead = primaryTLogsDead || primaryProcessesDead.validate(state.storagePolicy);
				notEnoughLeft = !primaryProcessesLeft.validate(state.tLogPolicy) ||
				                !primaryProcessesLeft.validate(state.storagePolicy);
			} else {
				bool remoteTLogsDead = state.tLogWriteAntiQuorum ? !validateAllCombinations(badCombo,
				                                                                            remoteProcessesDead,
				                                                                            state.tLogPolicy,
				                                                                            remoteLocalitiesLeft,
				                                                                            state.tLogWriteAntiQuorum,
				                                                                            false)
				                                                 : remoteProcessesDead.validate(state.tLogPolicy);
				if (state.usableRegions > 1 && state.remoteTLogPolicy && !remoteTLogsDead) {
					remoteTLogsDead = remoteProcessesDead.validate(state.remoteTLogPolicy);
				}

				if (!state.hasSatelliteReplication) {
					if (state.usableRegions > 1) {
						tooManyDead = primaryTLogsDead || remoteTLogsDead ||
						              (primaryProcessesDead.validate(state.storagePolicy) &&
						               remoteProcessesDead.validate(state.storagePolicy));
						notEnoughLeft = !primaryProcessesLeft.validate(state.tLogPolicy) ||
						                !primaryProcessesLeft.validate(state.remoteTLogPolicy) ||
						                !primaryProcessesLeft.validate(state.storagePolicy) ||
						                !remoteProcessesLeft.validate(state.tLogPolicy) ||
						                !remoteProcessesLeft.validate(state.remoteTLogPolicy) ||
						                !remoteProcessesLeft.validate(state.storagePolicy);
					} else {
						tooManyDead = primaryTLogsDead || remoteTLogsDead ||
						              primaryProcessesDead.validate(state.storagePolicy) ||
						              remoteProcessesDead.validate(state.storagePolicy);
						notEnoughLeft = !primaryProcessesLeft.validate(state.tLogPolicy) ||
						                !primaryProcessesLeft.validate(state.storagePolicy) ||
						                !remoteProcessesLeft.validate(state.tLogPolicy) ||
						                !remoteProcessesLeft.validate(state.storagePolicy);
					}
				} else {
					bool primarySatelliteTLogsDead =
					    state.satelliteTLogWriteAntiQuorumFallback
					        ? !validateAllCombinations(badCombo,
					                                   primarySatelliteProcessesDead,
					                                   state.satelliteTLogPolicyFallback,
					                                   primarySatelliteLocalitiesLeft,
					                                   state.satelliteTLogWriteAntiQuorumFallback,
					                                   false)
					        : primarySatelliteProcessesDead.validate(state.satelliteTLogPolicyFallback);

					if (state.usableRegions > 1) {
						notEnoughLeft = !primaryProcessesLeft.validate(state.tLogPolicy) ||
						                !primaryProcessesLeft.validate(state.remoteTLogPolicy) ||
						                !primaryProcessesLeft.validate(state.storagePolicy) ||
						                !primarySatelliteProcessesLeft.validate(state.satelliteTLogPolicy) ||
						                !remoteProcessesLeft.validate(state.tLogPolicy) ||
						                !remoteProcessesLeft.validate(state.remoteTLogPolicy) ||
						                !remoteProcessesLeft.validate(state.storagePolicy) ||
						                !remoteSatelliteProcessesLeft.validate(state.satelliteTLogPolicy);
					} else {
						notEnoughLeft = !primaryProcessesLeft.validate(state.tLogPolicy) ||
						                !primaryProcessesLeft.validate(state.storagePolicy) ||
						                !primarySatelliteProcessesLeft.validate(state.satelliteTLogPolicy) ||
						                !remoteProcessesLeft.validate(state.tLogPolicy) ||
						                !remoteProcessesLeft.validate(state.storagePolicy) ||
						                !remoteSatelliteProcessesLeft.validate(state.satelliteTLogPolicy);
					}

					if (state.usableRegions > 1 && state.allowLogSetKills) {
						tooManyDead = (primaryTLogsDead && primarySatelliteTLogsDead) || remoteTLogsDead ||
						              (primaryTLogsDead && remoteTLogsDead) ||
						              (primaryProcessesDead.validate(state.storagePolicy) &&
						               remoteProcessesDead.validate(state.storagePolicy));
					} else {
						tooManyDead = primaryTLogsDead || remoteTLogsDead ||
						              primaryProcessesDead.validate(state.storagePolicy) ||
						              remoteProcessesDead.validate(state.storagePolicy);
					}
				}
			}

			if (tooManyDead || (state.usableRegions > 1 && notEnoughLeft)) {
				newKt = KillType::Reboot;
				canSurvive = false;
				TraceEvent("KillChanged")
				    .detail("KillType", kt)
				    .detail("NewKillType", newKt)
				    .detail("TLogPolicy", state.tLogPolicy->info())
				    .detail("Reason", "Too many dead processes that cannot satisfy tLogPolicy.");
			} else if ((kt < KillType::RebootAndDelete) && notEnoughLeft) {
				newKt = KillType::RebootAndDelete;
				canSurvive = false;
				TraceEvent("KillChanged")
				    .detail("KillType", kt)
				    .detail("NewKillType", newKt)
				    .detail("TLogPolicy", state.tLogPolicy->info())
				    .detail("Reason", "Not enough tLog left to satisfy tLogPolicy.");
			} else if ((kt < KillType::RebootAndDelete) && (nQuorum > uniqueMachines.size())) {
				newKt = KillType::RebootAndDelete;
				canSurvive = false;
				TraceEvent("KillChanged")
				    .detail("KillType", kt)
				    .detail("NewKillType", newKt)
				    .detail("StoragePolicy", state.storagePolicy->info())
				    .detail("Quorum", nQuorum)
				    .detail("Machines", uniqueMachines.size())
				    .detail("Reason", "Not enough unique machines to perform auto configuration of coordinators.");
			} else {
				TraceEvent("CanSurviveKills")
				    .detail("KillType", kt)
				    .detail("TLogPolicy", state.tLogPolicy->info())
				    .detail("StoragePolicy", state.storagePolicy->info())
				    .detail("Quorum", nQuorum)
				    .detail("Machines", uniqueMachines.size());
			}
		}
		if (newKillType) {
			*newKillType = newKt;
		}
		return canSurvive;
	}
};

} // namespace

void installFDBSimulationPolicy() {
	ASSERT(g_simulator);
	g_simulator->setSimulationPolicy(makeReference<FDBSimulationPolicy>());
}

FDBSimulationPolicyState& fdbSimulationPolicyState() {
	return policyState();
}

void FDBSimulationPolicyState::setRegionConfiguration(StatusArray const& regions,
                                                      std::string const& primaryDc,
                                                      std::string const& remoteDc) {
	ASSERT_EQ(regions.size(), 2);
	ASSERT_NE(primaryDc, remoteDc);
	std::string original = regionConfigurationString(regions);
	std::string primary = disabledRegionConfiguration(regions, primaryDc);
	std::string remote = disabledRegionConfiguration(regions, remoteDc);
	originalRegions = std::move(original);
	disablePrimary = std::move(primary);
	disableRemote = std::move(remote);
}

void updateFDBSimulationPolicy(DatabaseConfiguration const& configuration, bool restartingTest) {
	auto& state = fdbSimulationPolicyState();
	restoreRestartedRegionConfiguration(state, configuration, restartingTest);
	state.storagePolicy = configuration.storagePolicy;
	state.tLogPolicy = configuration.tLogPolicy;
	state.tLogWriteAntiQuorum = configuration.tLogWriteAntiQuorum;
	state.remoteTLogPolicy = configuration.remoteTLogPolicy;
	state.usableRegions = configuration.usableRegions;
	state.primaryDcId = Optional<Standalone<StringRef>>();
	state.remoteDcId = Optional<Standalone<StringRef>>();
	state.hasSatelliteReplication = false;
	state.satelliteTLogPolicy = Reference<IReplicationPolicy>();
	state.satelliteTLogPolicyFallback = Reference<IReplicationPolicy>();
	state.satelliteTLogWriteAntiQuorum = 0;
	state.satelliteTLogWriteAntiQuorumFallback = 0;
	state.primarySatelliteDcIds.clear();
	state.remoteSatelliteDcIds.clear();

	if (!configuration.regions.empty()) {
		state.primaryDcId = configuration.regions[0].dcId;
		state.hasSatelliteReplication = configuration.regions[0].satelliteTLogReplicationFactor > 0;
		if (configuration.regions[0].satelliteTLogUsableDcsFallback > 0) {
			state.satelliteTLogPolicyFallback = configuration.regions[0].satelliteTLogPolicyFallback;
			state.satelliteTLogWriteAntiQuorumFallback = configuration.regions[0].satelliteTLogWriteAntiQuorumFallback;
		} else {
			state.satelliteTLogPolicyFallback = configuration.regions[0].satelliteTLogPolicy;
			state.satelliteTLogWriteAntiQuorumFallback = configuration.regions[0].satelliteTLogWriteAntiQuorum;
		}
		state.satelliteTLogPolicy = configuration.regions[0].satelliteTLogPolicy;
		state.satelliteTLogWriteAntiQuorum = configuration.regions[0].satelliteTLogWriteAntiQuorum;

		for (const auto& s : configuration.regions[0].satellites) {
			state.primarySatelliteDcIds.push_back(s.dcId);
		}
	}

	if (configuration.regions.size() == 2) {
		state.remoteDcId = configuration.regions[1].dcId;
		for (const auto& s : configuration.regions[1].satellites) {
			state.remoteSatelliteDcIds.push_back(s.dcId);
		}
	}

	if (restartingTest || state.usableRegions < 2 || !state.hasSatelliteReplication) {
		state.allowLogSetKills = false;
	}
}

void setFDBSimulationPolicyRemoteTLogPolicy(Reference<IReplicationPolicy> remoteTLogPolicy) {
	fdbSimulationPolicyState().remoteTLogPolicy = remoteTLogPolicy;
}

namespace {

StatusArray regionCommandTestRegions() {
	json_spirit::mValue value;
	const std::string json = R"json([
          {
            "datacenters": [
              {"id":"region-b","priority":8,"satellite":1,"satellite_logs":2},
              {"id":"region-a","priority":3},
              {"id":"satellite-a","priority":4,"satellite":1}
            ],
            "satellite_redundancy_mode":"two_satellite_fast",
            "satellite_logs":4,
            "preserved_extension":{"value":1}
          },
          {
            "datacenters": [
              {"id":"region-a","priority":7,"satellite":1},
              {"id":"region-b","priority":9}
            ],
            "satellite_redundancy_mode":"one_satellite_double",
            "satellite_logs":3
          }
        ])json";
	ASSERT(json_spirit::read_string(json, value));
	return value.get_array();
}

DatabaseConfiguration regionCommandTestConfiguration(StatusArray const& regions, int usableRegions = 2) {
	std::map<std::string, std::string> options;
	ASSERT(
	    buildConfiguration("usable_regions=" + std::to_string(usableRegions) + " " + regionConfigurationString(regions),
	                       options) == ConfigurationResult::SUCCESS);
	DatabaseConfiguration configuration;
	for (auto const& [key, value] : options) {
		configuration.set(StringRef(key), StringRef(value));
	}
	return configuration;
}

void checkRegionCommand(std::string const& command, StatusArray const& expected) {
	std::map<std::string, std::string> options;
	ASSERT(buildConfiguration(command + " repopulate_anti_quorum=1", options) == ConfigurationResult::SUCCESS);
	ASSERT_EQ(options.size(), 2);
	ASSERT_EQ(options.at(configKeysPrefix.toString() + "repopulate_anti_quorum"), "1");
	auto decoded = BinaryReader::fromStringRef<StatusObject>(
	    StringRef(options.at(configKeysPrefix.toString() + "regions")), IncludeVersion());
	ASSERT_EQ(regionConfigurationString(decoded.at("regions").get_array()), regionConfigurationString(expected));
}

} // namespace

TEST_CASE("/fdbserver/FDBSimulationPolicy/RestartRegionCommands") {
	StatusArray regions = regionCommandTestRegions();
	DatabaseConfiguration configuration = regionCommandTestConfiguration(regions);
	ASSERT_EQ(configuration.regions[0].dcId, "region-b"_sr);
	ASSERT_EQ(configuration.regions[1].dcId, "region-a"_sr);

	FDBSimulationPolicyState state;
	restoreRestartedRegionConfiguration(state, configuration, true);
	ASSERT_EQ(state.originalRegions, regionConfigurationString(regions));
	ASSERT(state.startingDisabledConfiguration.empty());

	StatusArray primaryDisabled = regions;
	primaryDisabled[1].get_obj().at("datacenters").get_array()[1].get_obj()["priority"] = -1;
	checkRegionCommand(state.disablePrimary, primaryDisabled);
	StatusArray remoteDisabled = regions;
	remoteDisabled[0].get_obj().at("datacenters").get_array()[1].get_obj()["priority"] = -1;
	checkRegionCommand(state.disableRemote, remoteDisabled);

	// A restart can inherit a disabled remote. If the primary fails, the remote must be eligible to take over.
	FDBSimulationPolicyState restarted;
	restoreRestartedRegionConfiguration(restarted, regionCommandTestConfiguration(remoteDisabled), true);
	ASSERT_EQ(restarted.originalRegions, regionConfigurationString(remoteDisabled));
	primaryDisabled[0].get_obj().at("datacenters").get_array()[1].get_obj()["priority"] = 1;
	checkRegionCommand(restarted.disablePrimary, primaryDisabled);
	return Void();
}

TEST_CASE("/fdbserver/FDBSimulationPolicy/RegionCommandInitialization") {
	StatusArray regions = regionCommandTestRegions();
	DatabaseConfiguration configuration = regionCommandTestConfiguration(regions);
	FDBSimulationPolicyState state;
	restoreRestartedRegionConfiguration(state, configuration, false);
	ASSERT(state.originalRegions.empty());
	restoreRestartedRegionConfiguration(state, regionCommandTestConfiguration(regions, 1), true);
	ASSERT(state.originalRegions.empty());
	StatusArray singleRegion;
	singleRegion.push_back(regions[0]);
	restoreRestartedRegionConfiguration(state, regionCommandTestConfiguration(singleRegion), true);
	ASSERT(state.originalRegions.empty());
	restoreRestartedRegionConfiguration(state, DatabaseConfiguration(), true);
	ASSERT(state.originalRegions.empty());

	state.setRegionConfiguration(regions, "region-b", "region-a");
	const std::string original = state.originalRegions;
	const std::string primary = state.disablePrimary;
	const std::string remote = state.disableRemote;
	regions[0].get_obj().at("datacenters").get_array()[1].get_obj()["priority"] = 10;
	restoreRestartedRegionConfiguration(state, regionCommandTestConfiguration(regions), true);
	ASSERT_EQ(state.originalRegions, original);
	ASSERT_EQ(state.disablePrimary, primary);
	ASSERT_EQ(state.disableRemote, remote);
	return Void();
}
