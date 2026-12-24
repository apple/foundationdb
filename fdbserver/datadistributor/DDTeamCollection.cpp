/*
 * DDTeamCollection.cpp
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

#include <climits>
#include <unordered_set>

#include "fdbclient/SystemData.h"
#include "fdbrpc/simulator.h"
#include "fdbserver/core/FDBSimulationPolicy.h"
#include "fdbserver/core/Knobs.h"
#include "fdbserver/core/ProcessClassRecruitment.h"
#include "DDTeamCollection.h"
#include "DataDistributionTeam.h"
#include "TCInfo.h"
#include "ExclusionTracker.h"
#include "flow/IRandom.h"
#include "flow/ScopeExit.h"
#include "flow/Trace.h"
#include "flow/network.h"
#include "flow/TxnCounters.h"

#include "flow/CoroUtils.h"

namespace {

// Helper function for STL containers, with flow-friendly error handling
template <class MapContainer, class K>
auto get(MapContainer& m, K const& k) -> decltype(m.at(k)) {
	auto it = m.find(k);
	ASSERT(it != m.end());
	return it->second;
}

} // namespace

namespace data_distribution {
int EligibilityCounter::fromGetTeamRequest(GetTeamRequest const& req) {
	// equivalent to bit set operation
	return req.preferLowerDiskUtil * EligibilityCounter::LOW_DISK_UTIL +
	       // When preferLowerReadUtil, CPU stat is for admittance to eligible pool, and ReadLoad is for sorting inside
	       // the pool.
	       req.preferLowerReadUtil * EligibilityCounter::LOW_CPU;
}

void EligibilityCounter::increase(Type type) {
	type_count[type]++;
}

void EligibilityCounter::reset(Type type) {
	type_count[type] = 0;
}

int EligibilityCounter::getCount(int combinedType) const {
	unsigned minCount = std::numeric_limits<unsigned>::max();
	for (auto& [t, c] : type_count) {
		if ((combinedType & t) > 0 && minCount > c) {
			minCount = c;
		}
	}
	return minCount;
}

} // namespace data_distribution

static TxnCounters* updateNextWigglingStorageIDCounters() {
	static auto* c = makeCounters("/dd/updateNextWigglingStorageID");
	return c;
}
static TxnCounters* perpetualStorageWigglerCounters() {
	static auto* c = makeCounters("/dd/perpetualStorageWiggler");
	return c;
}
static TxnCounters* waitHealthyZoneChangeCounters() {
	static auto* c = makeCounters("/dd/waitHealthyZoneChange");
	return c;
}
static TxnCounters* updateStorageMetadataCounters() {
	static auto* c = makeCounters("/dd/updateStorageMetadata");
	return c;
}

class DDTeamCollectionImpl {
	static Future<Void> checkAndRemoveInvalidLocalityAddr(DDTeamCollection* self) {
		double start = now();
		bool hasCorrectedLocality = false;

		while (true) {
			try {
				co_await delay(SERVER_KNOBS->DD_CHECK_INVALID_LOCALITY_DELAY, TaskPriority::DataDistribution);

				// Because worker's processId can be changed when its locality is changed, we cannot watch on the old
				// processId; This actor is inactive most time, so iterating all workers incurs little performance
				// overhead.
				std::vector<ProcessData> workers = co_await self->db->getWorkers();
				std::set<AddressExclusion> existingAddrs;
				for (int i = 0; i < workers.size(); i++) {
					const ProcessData& workerData = workers[i];
					AddressExclusion addr(workerData.address.ip, workerData.address.port);
					existingAddrs.insert(addr);
					if (self->invalidLocalityAddr.contains(addr) &&
					    self->isValidLocality(self->configuration.storagePolicy, workerData.locality)) {
						// The locality info on the addr has been corrected
						self->invalidLocalityAddr.erase(addr);
						hasCorrectedLocality = true;
						TraceEvent("InvalidLocalityCorrected").detail("Addr", addr.toString());
					}
				}

				co_await yield(TaskPriority::DataDistribution);

				// In case system operator permanently excludes workers on the address with invalid locality
				for (auto addr = self->invalidLocalityAddr.begin(); addr != self->invalidLocalityAddr.end();) {
					if (!existingAddrs.contains(*addr)) {
						// The address no longer has a worker
						addr = self->invalidLocalityAddr.erase(addr);
						hasCorrectedLocality = true;
						TraceEvent("InvalidLocalityNoLongerExists").detail("Addr", addr->toString());
					} else {
						++addr;
					}
				}

				if (hasCorrectedLocality) {
					// Recruit on address who locality has been corrected
					self->restartRecruiting.trigger();
					hasCorrectedLocality = false;
				}

				if (self->invalidLocalityAddr.empty()) {
					break;
				}

				if (now() - start > 300) { // Report warning if invalid locality is not corrected within 300 seconds
					// The incorrect locality info has not been properly corrected in a reasonable time
					TraceEvent(SevWarn, "PersistentInvalidLocality")
					    .detail("Addresses", self->invalidLocalityAddr.size());
					start = now();
				}
			} catch (Error& e) {
				TraceEvent("CheckAndRemoveInvalidLocalityAddrRetry", self->distributorId).error(e);
			}
		}
	}

public:
	static Future<Void> logOnCompletion(DDTeamCollection* self, Future<Void> signal) {
		co_await signal;
		co_await delay(SERVER_KNOBS->LOG_ON_COMPLETION_DELAY, TaskPriority::DataDistribution);

		if (!self->primary || self->configuration.usableRegions == 1) {
			TraceEvent("DDTrackerStarting", self->distributorId)
			    .detail("State", "Active")
			    .trackLatest(self->ddTrackerStartingEventHolder->trackingKey);
		}
	}

	static Future<Void> interruptableBuildTeams(DDTeamCollection* self) {
		if (!self->addSubsetComplete.isSet()) {
			co_await addSubsetOfEmergencyTeams(self);
			self->addSubsetComplete.send(Void());
		}

		while (true) {
			auto res = co_await race(self->buildTeams(), self->restartTeamBuilder.onTrigger());
			if (res.index() == 0) {
				co_return;
			}
		}
	}

	static Future<Void> checkBuildTeams(DDTeamCollection* self) {
		co_await self->checkTeamDelay;
		while (!self->teamBuilder.isReady())
			co_await self->teamBuilder;

		if (self->doBuildTeams && self->readyToStart.isReady()) {
			self->doBuildTeams = false;
			self->teamBuilder = self->interruptableBuildTeams();
			co_await self->teamBuilder;
		}
	}

	// Find the team with the exact storage servers as req.src.
	static void getTeamByServers(DDTeamCollection* self, GetTeamRequest req) {
		getTeamByServersConsistencyCheckInSim(self);
		Optional<Reference<IDataDistributionTeam>> res;
		auto it = self->teamsByServerIDs.find(TCTeamInfo::serversToString(req.src));
		if (it != self->teamsByServerIDs.end()) {
			res = it->second;
		}
		req.reply.send(std::make_pair(res, false));
	}

	// Random selection for load balance
	static Future<Void> getTeamForBulkLoad(DDTeamCollection* self, GetTeamRequest req) {
		try {
			TraceEvent(bulkLoadVerboseEventSev(), "DDBulkLoadEngineTaskGetTeamReqReceived", self->distributorId)
			    .detail("TCReady", self->readyToStart.isReady())
			    .detail("TeamBuilderValid", self->teamBuilder.isValid())
			    .detail("TeamBuilderReady", self->teamBuilder.isValid() ? self->teamBuilder.isReady() : false)
			    .detail("SrcIds", describe(req.src))
			    .detail("Primary", self->isPrimary())
			    .detail("TeamSize", self->teams.size());
			co_await self->checkBuildTeams();

			TraceEvent(bulkLoadVerboseEventSev(), "DDBulkLoadEngineTaskGetTeamCheckBuildTeamDone", self->distributorId)
			    .detail("TCReady", self->readyToStart.isReady())
			    .detail("TeamBuilderValid", self->teamBuilder.isValid())
			    .detail("TeamBuilderReady", self->teamBuilder.isValid() ? self->teamBuilder.isReady() : false)
			    .detail("SrcIds", describe(req.src))
			    .detail("Primary", self->isPrimary())
			    .detail("TeamSize", self->teams.size());

			if (!self->primary && !self->readyToStart.isReady()) {
				// When remote DC is not ready, DD shouldn't reply with a new team because
				// a data movement to that team can't be completed and such a move
				// may block the primary DC from reaching "storage_recovered".
				auto team = self->findTeamFromServers(req.completeSources, /*wantHealthy=*/false);
				TraceEvent(SevWarn, "DDBulkLoadEngineTaskGetTeamRemoteDCNotReady", self->distributorId)
				    .suppressFor(1.0)
				    .detail("Primary", self->primary)
				    .detail("Team", team.present() ? describe(team.get()->getServerIDs()) : "");
				req.reply.send(std::make_pair(team, true));
				co_return;
			}

			self->updateTeamPivotValues();

			// Step 1: find all valid teams from team collection
			std::vector<Reference<TCTeamInfo>> validTeams;
			int unhealthyTeamCount = 0;
			int notEligibileTeamCount = 0;
			int duplicatedCount = 0;
			for (const auto& dest : self->teams) {
				if (!dest->isHealthy()) {
					unhealthyTeamCount++;
					continue;
				}
				// In the simulation, the available disk space is simulated randomly.
				// So, it is possible that a random low disk space can cause the bulkload test
				// stuck at failing to get an eligible team.
				// We still want to have this low disk space check in the simulation, but we
				// do not want this check blocking the simulation. So, we randomly do the check.
				if (!g_network->isSimulated() || deterministicRandom()->random01() < 0.5) {
					bool anyDestServerHaveLowDiskUtil =
					    dest->getEligibilityCount(data_distribution::EligibilityCounter::LOW_DISK_UTIL) > 0;
					if (!anyDestServerHaveLowDiskUtil) {
						notEligibileTeamCount++;
						continue;
					}
				}
				bool ok = true;
				for (const auto& srcId : req.src) {
					std::vector<UID> serverIds = dest->getServerIDs();
					for (const auto& serverId : serverIds) {
						if (serverId == srcId) {
							ok = false; // Do not select a team that has a server owning the bulk loading range.
							break;
						}
					}
					if (!ok) {
						break;
					}
				}
				if (!ok) {
					duplicatedCount++;
					continue;
				}
				validTeams.push_back(dest);
			}

			// Step 2: Conduct Power-of-D-Choice to select a team
			std::vector<Reference<TCTeamInfo>> candidateTeams;
			if (validTeams.size() <= SERVER_KNOBS->DD_BULKLOAD_POWER_OF_D_RATIO) {
				candidateTeams = validTeams;
			} else {
				deterministicRandom()->randomShuffle(validTeams);
				candidateTeams = std::vector<Reference<TCTeamInfo>>(
				    validTeams.begin(),
				    validTeams.begin() + std::floor(validTeams.size() / SERVER_KNOBS->DD_BULKLOAD_POWER_OF_D_RATIO));
			}

			Optional<Reference<IDataDistributionTeam>> res;
			int minOngoingBulkLoadTaskCount = std::numeric_limits<int>::max();
			for (int i = 0; i < candidateTeams.size(); i++) {
				int ongoingBulkLoadTaskCount = -1;
				for (const auto& ssid : candidateTeams[i]->getServerIDs()) {
					ongoingBulkLoadTaskCount =
					    std::max(ongoingBulkLoadTaskCount, self->bulkLoadTaskCollection->busyMap.getTaskCount(ssid));
				}
				if (!res.present() || ongoingBulkLoadTaskCount < minOngoingBulkLoadTaskCount) {
					minOngoingBulkLoadTaskCount = ongoingBulkLoadTaskCount;
					res = candidateTeams[i];
				}
			}

			if (res.present()) {
				TraceEvent(bulkLoadVerboseEventSev(), "DDBulkLoadEngineTaskGetTeamReply", self->distributorId)
				    .detail("TCReady", self->readyToStart.isReady())
				    .detail("SrcIds", describe(req.src))
				    .detail("Primary", self->isPrimary())
				    .detail("TeamSize", self->teams.size())
				    .detail("ValidTeamSize", validTeams.size())
				    .detail("UnhealthyTeamCount", unhealthyTeamCount)
				    .detail("DuplicatedCount", duplicatedCount)
				    .detail("NotEligibileTeamCount", notEligibileTeamCount)
				    .detail("DestIds", describe(res.get()->getServerIDs()))
				    .detail("DestTeam", res.get()->getTeamID());
			} else {
				TraceEvent(SevWarnAlways, "DDBulkLoadEngineTaskGetTeamFailedToFindValidTeam", self->distributorId)
				    .detail("TCReady", self->readyToStart.isReady())
				    .detail("SrcIds", describe(req.src))
				    .detail("Primary", self->isPrimary())
				    .detail("TeamSize", self->teams.size())
				    .detail("ValidTeamSize", validTeams.size())
				    .detail("UnhealthyTeamCount", unhealthyTeamCount)
				    .detail("DuplicatedCount", duplicatedCount)
				    .detail("NotEligibileTeamCount", notEligibileTeamCount);
			}
			req.reply.send(std::make_pair(res, false));
		} catch (Error& e) {
			if (e.code() != error_code_actor_cancelled && req.reply.canBeSet())
				req.reply.sendError(e);
			throw;
		}
	}

	// Probabilistic consistency check between teams and teamsByServerIDs
	// Run only in simulation with a probability of DD_TEAMS_BY_SERVER_IDS_CONSISTENCY_CHECK_PROB_SIM
	// We may need to tune this knob if simulation runs too slowly (in real-time) and results in
	// ExternalTimeout in Joshua
	static void getTeamByServersConsistencyCheckInSim(DDTeamCollection* self) {
		// This check can be expensive in prod so only run it in simulation
		if (!g_network->isSimulated()) {
			return;
		}

		if (deterministicRandom()->random01() < SERVER_KNOBS->DD_TEAMS_BY_SERVER_IDS_CONSISTENCY_CHECK_PROB_SIM) {
			std::unordered_map<std::string, Reference<TCTeamInfo>> expected;
			for (const auto& team : self->teams) {
				expected[team->getServerIDsStr()] = team;
			}
			ASSERT(expected.size() == self->teamsByServerIDs.size());
			for (const auto& [key, value] : expected) {
				auto it = self->teamsByServerIDs.find(key);
				ASSERT(it != self->teamsByServerIDs.end());
				ASSERT(it->second == value);
			}
			TraceEvent("TeamByServerIDsConsistencyCheckPassed")
			    .suppressFor(5.0)
			    .detail("TeamsSize", self->teams.size())
			    .detail("MapSize", self->teamsByServerIDs.size());
		}
	}

	// Return a threshold of team queue size which guarantees at least DD_LONG_STORAGE_QUEUE_TEAM_MAJORITY_PERCENTILE
	// portion of teams that have longer storage queues
	// A team storage queue size is defined as the longest storage queue size among all SSes of the team
	static int64_t calculateTeamStorageQueueThreshold(const std::vector<Reference<TCTeamInfo>>& teams) {
		if (teams.empty()) {
			return std::numeric_limits<int64_t>::max(); // disable this funcationality
		}
		std::vector<int64_t> queueLengthList;
		for (const auto& team : teams) {
			Optional<int64_t> storageQueueSize = team->getLongestStorageQueueSize();
			if (!storageQueueSize.present()) {
				// This team may have an unhealthy SS, so avoid selecting it
				queueLengthList.push_back(std::numeric_limits<int64_t>::max());
			} else {
				queueLengthList.push_back(storageQueueSize.get());
			}
		}
		double percentile = std::max(0.0, std::min(SERVER_KNOBS->DD_LONG_STORAGE_QUEUE_TEAM_MAJORITY_PERCENTILE, 1.0));
		int position = (queueLengthList.size() - 1) * (1 - percentile);
		std::nth_element(queueLengthList.begin(), queueLengthList.begin() + position, queueLengthList.end());
		int64_t threshold = queueLengthList[position];
		TraceEvent(SevInfo, "StorageQueueAwareGotThreshold").suppressFor(5.0).detail("Threshold", threshold);
		return threshold;
	}

	// Returns the overall best team that matches the requirement from `req`. When preferWithinShardLimit is true, it
	// also tries to select a team whose existing shard is less than SERVER_KNOBS->DESIRED_MAX_SHARDS_PER_TEAM.
	static Optional<Reference<IDataDistributionTeam>> getBestTeam(DDTeamCollection* self,
	                                                              const GetTeamRequest& req,
	                                                              bool preferWithinShardLimit,
	                                                              int& numSkippedSSFailedGetQueueLength,
	                                                              int& numSkippedSSQueueTooLong,
	                                                              Optional<int64_t> storageQueueThreshold) {
		ASSERT(!req.storageQueueAware || storageQueueThreshold.present());
		auto& startIndex = req.preferLowerDiskUtil ? self->lowestUtilizationTeam : self->highestUtilizationTeam;
		if (startIndex >= self->teams.size()) {
			startIndex = 0;
		}
		Optional<Reference<IDataDistributionTeam>> bestOption;
		int64_t bestLoadBytes = 0;
		bool wigglingBestOption = false; // best option contains server in paused wiggle state
		int bestIndex = startIndex;
		for (int i = 0; i < self->teams.size(); i++) {
			int currentIndex = (startIndex + i) % self->teams.size();
			if (self->teams[currentIndex]->isHealthy()) {
				int eligibilityType = data_distribution::EligibilityCounter::fromGetTeamRequest(req);
				if (eligibilityType != data_distribution::EligibilityCounter::NONE &&
				    self->teams[currentIndex]->getEligibilityCount(eligibilityType) <= 0) {
					continue;
				}

				int64_t loadBytes = self->teams[currentIndex]->getLoadBytes(true, req.inflightPenalty);
				if (req.storageQueueAware) {
					Optional<int64_t> storageQueueSize = self->teams[currentIndex]->getLongestStorageQueueSize();
					if (!storageQueueSize.present()) {
						numSkippedSSFailedGetQueueLength++;
						continue; // this team may have an unhealthy SS, skip
					} else if (storageQueueSize.get() > storageQueueThreshold.get()) {
						numSkippedSSQueueTooLong++;
						continue; // this team has a SS with a too long storage queue, skip
					}
				}

				auto team = ShardsAffectedByTeamFailure::Team(self->teams[currentIndex]->getServerIDs(), self->primary);
				if ((!req.teamMustHaveShards || self->shardsAffectedByTeamFailure->hasShards(team)) &&
				    // sort conditions
				    (!bestOption.present() ||
				     req.lessCompare(bestOption.get(), self->teams[currentIndex], bestLoadBytes, loadBytes))) {

					// bestOption doesn't contain wiggling SS while current team does. Don't replace bestOption
					// in this case
					if (bestOption.present() && !wigglingBestOption &&
					    self->teams[currentIndex]->hasWigglePausedServer()) {
						continue;
					}

					if (SERVER_KNOBS->ENFORCE_SHARD_COUNT_PER_TEAM && preferWithinShardLimit &&
					    self->shardsAffectedByTeamFailure->getNumberOfShards(team) >
					        SERVER_KNOBS->DESIRED_MAX_SHARDS_PER_TEAM) {
						continue;
					}

					bestLoadBytes = loadBytes;
					bestOption = self->teams[currentIndex];
					bestIndex = currentIndex;
					wigglingBestOption = self->teams[bestIndex]->hasWigglePausedServer();
				}
			}
		}
		startIndex = bestIndex;
		return bestOption;
	}

	// Returns the best team from `candidates` that matches the requirement from `req`. When preferWithinShardLimit is
	// true, it also tries to select a team whose existing team is less than SERVER_KNOBS->DESIRED_MAX_SHARDS_PER_TEAM.
	// Do not check storage queue size since getTeam has checked the size when selecting the input candidates
	static Optional<Reference<IDataDistributionTeam>> getBestTeamFromCandidates(
	    DDTeamCollection* self,
	    const GetTeamRequest& req,
	    const std::vector<Reference<TCTeamInfo>>& candidates,
	    bool preferWithinShardLimit,
	    int& numSkippedSSFailedGetQueueLength,
	    int& numSkippedSSQueueTooLong) {
		Optional<Reference<IDataDistributionTeam>> bestOption;
		int64_t bestLoadBytes = 0;
		bool wigglingBestOption = false; // best option contains server in paused wiggle state
		for (int i = 0; i < candidates.size(); i++) {
			int64_t loadBytes = candidates[i]->getLoadBytes(true, req.inflightPenalty);
			if (!bestOption.present() || req.lessCompare(bestOption.get(), candidates[i], bestLoadBytes, loadBytes)) {

				// bestOption doesn't contain wiggling SS while current team does. Don't replace bestOption
				// in this case
				if (bestOption.present() && !wigglingBestOption && candidates[i]->hasWigglePausedServer()) {
					continue;
				}

				if (SERVER_KNOBS->ENFORCE_SHARD_COUNT_PER_TEAM && preferWithinShardLimit &&
				    self->shardsAffectedByTeamFailure->getNumberOfShards(ShardsAffectedByTeamFailure::Team(
				        candidates[i]->getServerIDs(), self->primary)) > SERVER_KNOBS->DESIRED_MAX_SHARDS_PER_TEAM) {
					continue;
				}

				bestLoadBytes = loadBytes;
				bestOption = candidates[i];
				wigglingBestOption = candidates[i]->hasWigglePausedServer();
			}
		}
		return bestOption;
	}

	// SOMEDAY: Make bestTeam better about deciding to leave a shard where it is (e.g. in PRIORITY_TEAM_HEALTHY case)
	//		    use keys, src, dest, metrics, priority, system load, etc.. to decide...
	static Future<Void> getTeam(DDTeamCollection* self, GetTeamRequest req) {
		try {
			co_await self->checkBuildTeams();

			if (!self->primary && !self->readyToStart.isReady()) {
				// When remote DC is not ready, DD shouldn't reply with a new team because
				// a data movement to that team can't be completed and such a move
				// may block the primary DC from reaching "storage_recovered".
				auto team = self->findTeamFromServers(req.completeSources, /*wantHealthy=*/false);
				TraceEvent("GetTeamNotReady", self->distributorId)
				    .suppressFor(1.0)
				    .detail("Primary", self->primary)
				    .detail("Team", team.present() ? describe(team.get()->getServerIDs()) : "");
				req.reply.send(std::make_pair(team, true));
				co_return;
			}

			// report the pivot values
			self->updateTeamPivotValues();

			bool foundSrc = false;
			for (const auto& id : req.src) {
				if (self->server_info.contains(id)) {
					foundSrc = true;
					break;
				}
			}

			// Select the best team
			// Currently the metric is minimum used disk space (adjusted for data in flight)
			// Only healthy teams may be selected. The team has to be healthy at the moment we update
			//   shardsAffectedByTeamFailure or we could be dropping a shard on the floor (since team
			//   tracking is "edge triggered")
			// SOMEDAY: Account for capacity, load (when shardMetrics load is high)

			// self->teams.size() can be 0 under the ConfigureTest.txt test when we change configurations
			// The situation happens rarely. We may want to eliminate this situation someday
			if (self->teams.empty()) {
				req.reply.send(std::make_pair(Optional<Reference<IDataDistributionTeam>>(), foundSrc));
				co_return;
			}

			Optional<Reference<IDataDistributionTeam>> bestOption;
			int numSkippedSSFailedGetQueueLength = 0;
			int numSkippedSSQueueTooLong = 0;

			if (ddLargeTeamEnabled() && req.keys.present()) {
				int customReplicas = self->configuration.storageTeamSize;
				for (auto it : self->userRangeConfig->intersectingRanges(req.keys->begin, req.keys->end)) {
					customReplicas = std::max(customReplicas, it->value().replicationFactor.orDefault(0));
				}
				if (customReplicas > self->configuration.storageTeamSize) {
					auto newTeam = self->buildLargeTeam(customReplicas);
					auto& firstFailureTime = self->firstLargeTeamFailure[customReplicas];
					if (newTeam) {
						if (newTeam->size() < customReplicas) {
							if (!firstFailureTime.present()) {
								firstFailureTime = now();
							}
							if (now() - firstFailureTime.get() < SERVER_KNOBS->DD_LARGE_TEAM_DELAY) {
								req.reply.send(std::make_pair(Optional<Reference<IDataDistributionTeam>>(), foundSrc));
								co_return;
							}
							self->underReplication.insert(req.keys.get(), true);
						} else {
							firstFailureTime = Optional<double>();
						}
						TraceEvent("ReplicatingToLargeTeam", self->distributorId)
						    .detail("Team", newTeam->getDesc())
						    .detail("Healthy", newTeam->isHealthy())
						    .detail("DesiredReplicas", customReplicas)
						    .detail("UnderReplicated", newTeam->size() < customReplicas);
						req.reply.send(std::make_pair(newTeam, foundSrc));
						co_return;
					} else {
						if (!firstFailureTime.present()) {
							firstFailureTime = now();
						}
						if (now() - firstFailureTime.get() < SERVER_KNOBS->DD_LARGE_TEAM_DELAY) {
							req.reply.send(std::make_pair(Optional<Reference<IDataDistributionTeam>>(), foundSrc));
							co_return;
						}
						TraceEvent(SevWarnAlways, "LargeTeamNotFound", self->distributorId)
						    .suppressFor(1.0)
						    .detail("Replicas", customReplicas)
						    .detail("StorageTeamSize", self->configuration.storageTeamSize)
						    .detail("LargeTeamDiff", now() - firstFailureTime.get());
						self->underReplication.insert(req.keys.get(), true);
					}
				}
			}

			// Note: this block does not apply any filters from the request
			if (req.teamSelect == TeamSelect::WANT_COMPLETE_SRCS) {
				auto healthyTeam = self->findTeamFromServers(req.completeSources, /* wantHealthy=*/true);
				if (healthyTeam.present()) {
					req.reply.send(std::make_pair(healthyTeam, foundSrc));
					co_return;
				}
			}

			Optional<int64_t> storageQueueThreshold;
			if (req.storageQueueAware) {
				storageQueueThreshold = calculateTeamStorageQueueThreshold(self->teams);
			}
			if (req.teamSelect == TeamSelect::WANT_TRUE_BEST || req.wantTrueBestIfMoveout) {
				ASSERT(!bestOption.present());
				if (SERVER_KNOBS->ENFORCE_SHARD_COUNT_PER_TEAM && req.preferWithinShardLimit) {
					bestOption = getBestTeam(self,
					                         req,
					                         /*preferWithinShardLimit=*/true,
					                         numSkippedSSFailedGetQueueLength,
					                         numSkippedSSQueueTooLong,
					                         storageQueueThreshold);
					if (!bestOption.present()) {
						// In case, we may return a team whose shard count is more than DESIRED_MAX_SHARDS_PER_TEAM.
						TraceEvent("GetBestTeamPreferWithinShardLimitFailed").log();
					}
				}
				if (!bestOption.present()) {
					bestOption = getBestTeam(self,
					                         req,
					                         /*preferWithinShardLimit=*/false,
					                         numSkippedSSFailedGetQueueLength,
					                         numSkippedSSQueueTooLong,
					                         storageQueueThreshold);
				}
			} else {
				ASSERT(!bestOption.present());
				std::vector<Reference<TCTeamInfo>> randomTeams;
				int nTries = 0;
				while (randomTeams.size() < SERVER_KNOBS->BEST_TEAM_OPTION_COUNT &&
				       nTries < SERVER_KNOBS->BEST_TEAM_MAX_TEAM_TRIES) {
					// If unhealthy team is majority, we may not find an ok dest in this while loop
					Reference<TCTeamInfo> dest = deterministicRandom()->randomChoice(self->teams);

					bool ok = dest->isHealthy();
					if (ok) {
						int eligibilityType = data_distribution::EligibilityCounter::fromGetTeamRequest(req);
						ok = eligibilityType == data_distribution::EligibilityCounter::NONE ||
						     dest->getEligibilityCount(eligibilityType) > 0;
					}

					for (int i = 0; ok && i < randomTeams.size(); i++) {
						if (randomTeams[i]->getServerIDs() == dest->getServerIDs()) {
							// Found a duplicate team. Skip `dest`.
							ok = false;
							break;
						}
					}

					ok = ok && (!req.teamMustHaveShards ||
					            self->shardsAffectedByTeamFailure->hasShards(
					                ShardsAffectedByTeamFailure::Team(dest->getServerIDs(), self->primary)));

					if (req.storageQueueAware) {
						Optional<int64_t> storageQueueSize = dest->getLongestStorageQueueSize();
						if (!storageQueueSize.present()) {
							numSkippedSSFailedGetQueueLength++;
							ok = false; // this team may have an unhealthy SS, skip
						} else if (storageQueueSize.get() > storageQueueThreshold.get()) {
							numSkippedSSQueueTooLong++;
							ok = false; // this team has a SS with a too long storage queue, skip
						}
					}

					if (ok)
						randomTeams.push_back(dest);
					else
						nTries++;
				}

				// Log BestTeamStuck reason when we have healthy teams but they do not have healthy free space
				if (randomTeams.empty() && !self->zeroHealthyTeams->get()) {
					self->bestTeamKeepStuckCount++;
				} else {
					self->bestTeamKeepStuckCount = 0;
				}

				if (!randomTeams.empty()) {
					if (SERVER_KNOBS->ENFORCE_SHARD_COUNT_PER_TEAM && req.preferWithinShardLimit) {
						bestOption = getBestTeamFromCandidates(self,
						                                       req,
						                                       randomTeams,
						                                       /*preferWithinShardLimit=*/true,
						                                       numSkippedSSFailedGetQueueLength,
						                                       numSkippedSSQueueTooLong);
						if (!bestOption.present()) {
							// In case, we may return a team whose shard count is more than DESIRED_MAX_SHARDS_PER_TEAM.
							TraceEvent("GetBestTeamFromCandidatesPreferWithinShardLimitFailed").log();
						}
					}

					if (!bestOption.present()) {
						bestOption = getBestTeamFromCandidates(self,
						                                       req,
						                                       randomTeams,
						                                       /*preferWithinShardLimit=*/false,
						                                       numSkippedSSFailedGetQueueLength,
						                                       numSkippedSSQueueTooLong);
					}
				}
			}

			// Note: req.completeSources can be empty and all servers (and server teams) can be unhealthy.
			// We will get stuck at this! This only happens when a DC fails. No need to consider it right now.
			// Note: this block does not apply any filters from the request
			if (!bestOption.present() && self->zeroHealthyTeams->get()) {
				// Attempt to find the unhealthy source server team and return it
				auto healthyTeam = self->findTeamFromServers(req.completeSources, /* wantHealthy=*/false);
				if (healthyTeam.present()) {
					req.reply.send(std::make_pair(healthyTeam, foundSrc));
					co_return;
				}
			}
			if (g_network->isSimulated() && !bestOption.present()) {
				TraceEvent(SevDebug, "GetTeamReturnEmpty")
				    .detail("Request", req.getDesc())
				    .detail("HealthyTeams", self->healthyTeamCount)
				    .detail("PivotCPU", self->teamPivots.pivotCPU)
				    .detail("PivotDiskSpace", self->teamPivots.pivotAvailableSpaceRatio)
				    .detail("StorageQueueAware", req.storageQueueAware)
				    .detail("NumSkippedSSFailedGetQueueLength", numSkippedSSFailedGetQueueLength)
				    .detail("NumSkippedSSQueueTooLong", numSkippedSSQueueTooLong);
				// self->traceAllInfo(true);
			}

			if (!bestOption.present() && (req.storageQueueAware || req.wantTrueBestIfMoveout)) {
				// re-run getTeam without storageQueueAware and wantTrueBestIfMoveout
				req.storageQueueAware = false;
				req.wantTrueBestIfMoveout = false;
				TraceEvent(SevWarn, "GetTeamRetry", self->distributorId)
				    .detail("OldStorageQueueAware", req.storageQueueAware)
				    .detail("OldWantTrueBestIfMoveout", req.wantTrueBestIfMoveout);
				co_await getTeam(self, req);
			} else {
				req.reply.send(std::make_pair(bestOption, foundSrc));
			}
		} catch (Error& e) {
			if (e.code() != error_code_actor_cancelled && req.reply.canBeSet())
				req.reply.sendError(e);
			throw;
		}
	}

	// FIXME: describe purpose
	static Future<Void> addSubsetOfEmergencyTeams(DDTeamCollection* self) {
		int idx = 0;
		std::vector<Reference<TCServerInfo>> servers;
		std::vector<UID> serverIds;
		Reference<LocalitySet> tempSet = makeReference<LocalityMap<UID>>();
		LocalityMap<UID>* tempMap = nullptr;
		std::vector<Reference<TCTeamInfo>> largeOrBadTeams = self->badTeams;
		largeOrBadTeams.insert(largeOrBadTeams.end(), self->largeTeams.begin(), self->largeTeams.end());
		tempMap = static_cast<LocalityMap<UID>*>(tempSet.getPtr());

		for (; idx < largeOrBadTeams.size(); idx++) {
			servers.clear();
			serverIds.clear();
			for (const auto& server : largeOrBadTeams[idx]->getServers()) {
				if (server->isInDesiredDC() && !self->server_status.get(server->getId()).isUnhealthy()) {
					servers.push_back(server);
					serverIds.push_back(server->getId());
				}
			}

			// For the bad team that is too big (too many servers), we will try to find a subset of servers in the
			// team to construct a new healthy team, so that moving data to the new healthy team will not cause too
			// much data movement overhead
			if (servers.size() >= self->configuration.storageTeamSize) {
				if (!self->findTeamFromServers(serverIds, /*wantHealthy=*/false).present()) {
					if (self->satisfiesPolicy(servers)) {
						if (servers.size() == self->configuration.storageTeamSize ||
						    self->satisfiesPolicy(servers, self->configuration.storageTeamSize)) {
							servers.resize(self->configuration.storageTeamSize);
							self->addTeam(servers, IsInitialTeam::True);
						} else {
							tempSet->clear();
							for (const auto& it : servers) {
								tempMap->add(it->getLastKnownInterface().locality, &it->getId());
							}

							std::vector<LocalityEntry> resultEntries, forcedEntries;
							bool result = tempSet->selectReplicas(
							    self->configuration.storagePolicy, forcedEntries, resultEntries);
							ASSERT(result && resultEntries.size() == self->configuration.storageTeamSize);

							serverIds.clear();
							for (auto& it : resultEntries) {
								serverIds.push_back(*tempMap->getObject(it));
							}
							std::sort(serverIds.begin(), serverIds.end());
							self->addTeam(serverIds, IsInitialTeam::True);
						}
					} else {
						serverIds.clear();
						for (const auto& it : servers) {
							serverIds.push_back(it->getId());
						}
						TraceEvent(SevWarnAlways, "CannotAddSubset", self->distributorId)
						    .detail("Servers", describe(serverIds));
					}
				}
			}
			co_await yield();
		}

		// Trace and record the current number of teams for correctness test
		self->traceTeamCollectionInfo();
	}

	static Future<Void> init(DDTeamCollection* self,
	                         Reference<InitialDataDistribution> initTeams,
	                         const DDEnabledState* ddEnabledState) {

		self->userRangeConfig = initTeams->userRangeConfig;
		self->healthyZone.set(initTeams->initHealthyZoneValue);
		// SOMEDAY: If some servers have teams and not others (or some servers have more data than others) and there is
		// an address/locality collision, should we preferentially mark the least used server as undesirable?
		for (auto& [server, procClass] : initTeams->allServers) {
			if (self->shouldHandleServer(server)) {
				if (!self->isValidLocality(self->configuration.storagePolicy, server.locality)) {
					TraceEvent(SevWarnAlways, "MissingLocality")
					    .detail("Server", server.uniqueID)
					    .detail("Locality", server.locality.toString());
					auto addr = server.stableAddress();
					self->invalidLocalityAddr.insert(AddressExclusion(addr.ip, addr.port));
					if (self->checkInvalidLocalities.isReady()) {
						self->checkInvalidLocalities = checkAndRemoveInvalidLocalityAddr(self);
						self->addActor.send(self->checkInvalidLocalities);
					}
				}
				self->addServer(server, procClass, self->serverTrackerErrorOut, 0, *ddEnabledState);
			}
		}

		auto teamIter = self->primary ? initTeams->primaryTeams.begin() : initTeams->remoteTeams.begin();
		auto teamIterEnd = self->primary ? initTeams->primaryTeams.end() : initTeams->remoteTeams.end();
		for (; teamIter != teamIterEnd; ++teamIter) {
			self->addTeam(*teamIter, IsInitialTeam::True);
			co_await yield();
		}
	}

	static Future<Void> buildTeams(DDTeamCollection* self) {
		int desiredTeams{ 0 };
		int serverCount = 0;
		std::set<Optional<Standalone<StringRef>>> machines;

		// wait to see whether restartTeamBuilder is triggered
		co_await delay(0, g_network->getCurrentTask());
		// make team builder don't build team during the interval between excluding the wiggled process and recruited a
		// new SS to avoid redundant teams
		while (self->pauseWiggle && !self->pauseWiggle->get() && self->waitUntilRecruited.get()) {
			auto const recruitedOrPauseChanged =
			    co_await timeout(self->waitUntilRecruited.onChange() || self->pauseWiggle->onChange(),
			                     SERVER_KNOBS->PERPETUAL_WIGGLE_DELAY,
			                     g_network->getCurrentTask());
			if (!recruitedOrPauseChanged.present()) {
				break;
			}
		}

		for (const auto& [serverID, server] : self->server_info) {
			if (!self->server_status.get(serverID).isUnhealthy()) {
				++serverCount;
				LocalityData const& serverLocation = server->getLastKnownInterface().locality;
				machines.insert(serverLocation.zoneId());
			}
		}

		int uniqueMachines = machines.size();
		TraceEvent("BuildTeams", self->distributorId)
		    .detail("ServerCount", self->server_info.size())
		    .detail("UniqueMachines", uniqueMachines)
		    .detail("Primary", self->primary)
		    .detail("StorageTeamSize", self->configuration.storageTeamSize);

		if (uniqueMachines >= self->configuration.storageTeamSize) {
			desiredTeams = SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER * serverCount;
			int maxTeams = SERVER_KNOBS->MAX_TEAMS_PER_SERVER * serverCount;

			// Exclude teams who have members in the wrong configuration, since we don't want these teams
			int teamCount = 0;
			int totalTeamCount = 0;
			int wigglingTeams = 0;
			for (int i = 0; i < self->teams.size(); ++i) {
				if (!self->teams[i]->isWrongConfiguration()) {
					if (self->teams[i]->isHealthy()) {
						teamCount++;
					}
					totalTeamCount++;
				}
				if (self->teams[i]->getPriority() == SERVER_KNOBS->PRIORITY_PERPETUAL_STORAGE_WIGGLE) {
					wigglingTeams++;
				}
			}

			// teamsToBuild is calculated such that we will not build too many teams in the situation
			// when all (or most of) teams become unhealthy temporarily and then healthy again
			int teamsToBuild = std::max(0, std::min(desiredTeams - teamCount, maxTeams - totalTeamCount));

			if (teamCount == 0 && teamsToBuild == 0 && SERVER_KNOBS->DD_BUILD_EXTRA_TEAMS_OVERRIDE > 0) {
				// Use DD_BUILD_EXTRA_TEAMS_OVERRIDE > 0 as the feature flag: Set to 0 to disable it
				TraceEvent(SevWarnAlways, "BuildServerTeamsHaveTooManyUnhealthyTeams")
				    .detail("Hint", "Build teams may stuck and prevent DD from relocating data")
				    .detail("BuildExtraServerTeamsOverride", SERVER_KNOBS->DD_BUILD_EXTRA_TEAMS_OVERRIDE);
				teamsToBuild = SERVER_KNOBS->DD_BUILD_EXTRA_TEAMS_OVERRIDE;
			}

			TraceEvent("BuildTeamsBegin", self->distributorId)
			    .detail("Primary", self->isPrimary())
			    .detail("TeamsToBuild", teamsToBuild)
			    .detail("DesiredTeams", desiredTeams)
			    .detail("MaxTeams", maxTeams)
			    .detail("BadServerTeams", self->badTeams.size())
			    .detail("PerpetualWigglingTeams", wigglingTeams)
			    .detail("UniqueMachines", uniqueMachines)
			    .detail("TeamSize", self->configuration.storageTeamSize)
			    .detail("Servers", self->server_info.size())
			    .detail("HealthyServers", serverCount)
			    .detail("CurrentTrackedServerTeams", self->teams.size())
			    .detail("HealthyTeamCount", teamCount)
			    .detail("TotalTeamCount", totalTeamCount)
			    .detail("MachineTeamCount", self->machineTeams.size())
			    .detail("MachineCount", self->machine_info.size())
			    .detail("DesiredTeamsPerServer", SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER);

			self->lastBuildTeamsFailed = false;
			if (teamsToBuild > 0 || self->notEnoughTeamsForAServer()) {
				// addTeamsBestOf() will not add more teams than needed.
				// If the team number is more than the desired, the extra teams are added in the code path when
				// a team is added as an initial team
				int addedTeams = self->addTeamsBestOf(teamsToBuild, desiredTeams, maxTeams);

				if (addedTeams <= 0 && self->teams.empty()) {
					TraceEvent(SevWarn, "NoTeamAfterBuildTeam", self->distributorId)
					    .detail("ServerTeamNum", self->teams.size())
					    .detail("Debug", "Check information below");
					// Debug: set true for traceAllInfo() to print out more information
					self->traceAllInfo();
				}
			} else {
				int totalHealthyMachineCount = self->calculateHealthyMachineCount();

				int desiredMachineTeams = SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER * totalHealthyMachineCount;
				int maxMachineTeams = SERVER_KNOBS->MAX_TEAMS_PER_SERVER * totalHealthyMachineCount;
				int healthyMachineTeamCount = self->getHealthyMachineTeamCount();

				auto [minTeamsOnServer, maxTeamsOnServer] = self->calculateMinMaxServerTeamsOnServer();
				auto [minMachineTeamsOnMachine, maxMachineTeamsOnMachine] =
				    self->calculateMinMaxMachineTeamsOnMachine();

				TraceEvent("TeamCollectionInfo", self->distributorId)
				    .detail("Primary", self->primary)
				    .detail("AddedTeams", 0)
				    .detail("TeamsToBuild", teamsToBuild)
				    .detail("CurrentServerTeams", self->teams.size())
				    .detail("Servers", self->server_info.size())
				    .detail("HealthyServers", serverCount)
				    .detail("DesiredTeams", desiredTeams)
				    .detail("MaxTeams", maxTeams)
				    .detail("StorageTeamSize", self->configuration.storageTeamSize)
				    .detail("CurrentMachineTeams", self->machineTeams.size())
				    .detail("CurrentHealthyMachineTeams", healthyMachineTeamCount)
				    .detail("DesiredMachineTeams", desiredMachineTeams)
				    .detail("MaxMachineTeams", maxMachineTeams)
				    .detail("TotalHealthyMachines", totalHealthyMachineCount)
				    .detail("MinTeamsOnServer", minTeamsOnServer)
				    .detail("MaxTeamsOnServer", maxTeamsOnServer)
				    .detail("MinMachineTeamsOnMachine", maxMachineTeamsOnMachine)
				    .detail("MaxMachineTeamsOnMachine", minMachineTeamsOnMachine)
				    .detail("DoBuildTeams", self->doBuildTeams)
				    .trackLatest(self->teamCollectionInfoEventHolder->trackingKey);
			}
		} else {
			// If there are too few machines to even build teams or there are too few represented datacenters, can't
			// build any team.
			self->lastBuildTeamsFailed = true;
			TraceEvent(SevWarnAlways, "BuildTeamsLastBuildTeamsFailed", self->distributorId)
			    .detail("Reason", "Do not have enough unique machines")
			    .detail("Primary", self->primary)
			    .detail("UniqueMachines", uniqueMachines)
			    .detail("Replication", self->configuration.storageTeamSize);
		}

		self->evaluateTeamQuality();

		// Building teams can cause servers to become undesired, which can make teams unhealthy.
		// Let all of these changes get worked out before responding to the get team request
		co_await delay(0, TaskPriority::DataDistributionLaunch);
	}

	// Track a team and issue RelocateShards when the level of degradation changes
	// A badTeam can be unhealthy or just a redundantTeam removed by machineTeamRemover() or serverTeamRemover()
	static Future<Void> teamTracker(DDTeamCollection* self,
	                                Reference<TCTeamInfo> team,
	                                IsBadTeam badTeam,
	                                IsRedundantTeam redundantTeam,
	                                double checkTeamDelay) {
		int lastServersLeft = team->size();
		bool lastAnyUndesired = false;
		bool lastAnyWigglingServer = false;
		bool logTeamEvents =
		    g_network->isSimulated() || !badTeam || team->size() <= self->configuration.storageTeamSize;
		bool lastReady = false;
		bool lastHealthy{ false };
		bool lastOptimal{ false };
		bool lastWrongConfiguration = team->isWrongConfiguration();
		bool lastContainsFailed = false;
		bool trackHealthyTeam = team->size() == self->configuration.storageTeamSize;
		bool lastZeroHealthy = self->zeroHealthyTeams->get();
		bool firstCheck = true;
		bool firstHealthChangeTrace = true;
		bool lastProcessingUnhealthy = self->processingUnhealthy->get();
		bool retryDue = false;
		Future<Void> retryTimer;
		std::unordered_set<KeyRange> submittedShards;

		Future<Void> zeroServerLeftLogger;

		if (logTeamEvents) {
			TraceEvent("ServerTeamTrackerStarting", self->distributorId)
			    .detail("Reason", "Initial wait complete (sc)")
			    .detail("ServerTeam", team->getDesc());
		}
		self->priority_teams[team->getPriority()]++;

		try {
			while (true) {
				// Check if the number of degraded machines has changed
				std::vector<Future<Void>> change;
				bool anyUndesired = false;
				bool anyWrongConfiguration = false;
				bool anyWigglingServer = false;
				const bool ignoreSSFailures = !badTeam && self->healthyZone.get().present() &&
				                              (self->healthyZone.get().get() == ignoreSSFailuresZoneString);
				int serversLeft = 0, serverUndesired = 0, serverWrongConf = 0, serverWiggling = 0;

				for (const UID& uid : team->getServerIDs()) {
					change.push_back(self->server_status.onChange(uid));
					auto& status = self->server_status.get(uid);
					if (!status.isFailed || ignoreSSFailures) {
						serversLeft++;
					}
					if (status.isUndesired) {
						anyUndesired = true;
						serverUndesired++;
					}
					if (status.isWrongConfiguration) {
						anyWrongConfiguration = true;
						serverWrongConf++;
					}
					if (status.isWiggling) {
						anyWigglingServer = true;
						serverWiggling++;
					}
				}

				if (serversLeft == 0) {
					logTeamEvents = true;
				}

				// Failed server should not trigger DD if SS failures are set to be ignored
				if (ignoreSSFailures) {
					ASSERT_WE_THINK(serversLeft == team->size());
				}

				if (!self->initialFailureReactionDelay.isReady()) {
					change.push_back(self->initialFailureReactionDelay);
				}
				if (!badTeam) {
					// SS failure suppression changes effective team health without changing server status.
					change.push_back(self->healthyZone.onChange());
				}
				change.push_back(self->zeroHealthyTeams->onChange());

				bool healthy = !badTeam && !anyUndesired && serversLeft == team->size();
				team->setHealthy(healthy); // Unhealthy teams won't be chosen by bestTeam
				bool optimal = team->isOptimal() && healthy;
				bool containsFailed = self->teamContainsFailedServer(team);
				bool retryUnhealthyShards =
				    !healthy && self->shardsAffectedByTeamFailure->hasShards(
				                    ShardsAffectedByTeamFailure::Team(team->getServerIDs(), self->primary));
				if (retryUnhealthyShards) {
					if (!retryTimer.isValid()) {
						retryTimer = delay(checkTeamDelay, TaskPriority::DataDistributionLow);
					} else if (retryTimer.isReady()) {
						retryDue = true;
						retryTimer = delay(checkTeamDelay, TaskPriority::DataDistributionLow);
					}
					change.push_back(self->processingUnhealthy->onChange());
					change.push_back(self->pipelineFull->onChange());
				} else {
					retryTimer = Future<Void>();
					retryDue = false;
				}
				const bool healthyTeamBecameAvailable = lastZeroHealthy && !self->zeroHealthyTeams->get();
				const bool processingUnhealthy = self->processingUnhealthy->get();
				const bool pipelineFull = self->pipelineFull->get();
				const bool unhealthyDrained = lastProcessingUnhealthy && !processingUnhealthy;
				lastProcessingUnhealthy = processingUnhealthy;
				bool recheck = !healthy && (lastReady != self->initialFailureReactionDelay.isReady() ||
				                            healthyTeamBecameAvailable || containsFailed || retryUnhealthyShards);
				bool teamStateChanged = serversLeft != lastServersLeft || anyUndesired != lastAnyUndesired ||
				                        anyWrongConfiguration != lastWrongConfiguration ||
				                        anyWigglingServer != lastAnyWigglingServer ||
				                        containsFailed != lastContainsFailed;
				// A retry timer can wake many trackers at once; avoid collection-wide scans when team state is
				// unchanged.
				if (logTeamEvents && (firstHealthChangeTrace || teamStateChanged)) {
					TraceEvent("ServerTeamHealthChangeDetected", self->distributorId)
					    .detail("ServerTeam", team->getDesc())
					    .detail("Primary", self->primary)
					    .detail("IsReady", self->initialFailureReactionDelay.isReady());
					self->traceTeamCollectionInfo();
				}
				firstHealthChangeTrace = false;

				TraceEvent(SevVerbose, "TeamHealthChangeDetected", self->distributorId)
				    .detail("Team", team->getDesc())
				    .detail("ServersLeft", serversLeft)
				    .detail("LastServersLeft", lastServersLeft)
				    .detail("AnyUndesired", anyUndesired)
				    .detail("LastAnyUndesired", lastAnyUndesired)
				    .detail("AnyWrongConfiguration", anyWrongConfiguration)
				    .detail("LastWrongConfiguration", lastWrongConfiguration)
				    .detail("ContainsWigglingServer", anyWigglingServer)
				    .detail("Recheck", recheck)
				    .detail("BadTeam", badTeam)
				    .detail("LastZeroHealthy", lastZeroHealthy)
				    .detail("ZeroHealthyTeam", self->zeroHealthyTeams->get());

				lastReady = self->initialFailureReactionDelay.isReady();
				lastZeroHealthy = self->zeroHealthyTeams->get();

				if (firstCheck && trackHealthyTeam) {
					firstCheck = false;
					if (healthy) {
						self->healthyTeamCount++;
						self->zeroHealthyTeams->set(false);
					}
					lastHealthy = healthy;

					if (optimal) {
						self->optimalTeamCount++;
						self->zeroOptimalTeams.set(false);
					}
					lastOptimal = optimal;
				}

				if (teamStateChanged || recheck) { // NOTE: do not check wrongSize
					if (logTeamEvents) {
						TraceEvent("ServerTeamHealthChanged", self->distributorId)
						    .suppressFor(1.0)
						    .detail("ServerTeam", team->getDesc())
						    .detail("ServersLeft", serversLeft)
						    .detail("LastServersLeft", lastServersLeft)
						    .detail("ContainsUndesiredServer", anyUndesired)
						    .detail("ContainsWigglingServer", anyWigglingServer)
						    .detail("HealthyTeamsCount", self->healthyTeamCount)
						    .detail("IsWrongConfiguration", anyWrongConfiguration);
					}

					team->setWrongConfiguration(anyWrongConfiguration);

					if (trackHealthyTeam) {
						if (optimal != lastOptimal) {
							lastOptimal = optimal;
							self->optimalTeamCount += optimal ? 1 : -1;

							ASSERT_GE(self->optimalTeamCount, 0);
							self->zeroOptimalTeams.set(self->optimalTeamCount == 0);
						}

						if (lastHealthy != healthy) {
							lastHealthy = healthy;
							// Update healthy team count when the team healthy changes
							self->healthyTeamCount += healthy ? 1 : -1;

							ASSERT_GE(self->healthyTeamCount, 0);
							self->zeroHealthyTeams->set(self->healthyTeamCount == 0);

							if (self->healthyTeamCount == 0) {
								TraceEvent(SevWarn, "ZeroServerTeamsHealthySignalling", self->distributorId)
								    .suppressFor(1.0)
								    .detail("SignallingTeam", team->getDesc())
								    .detail("Primary", self->primary);
							}

							if (logTeamEvents) {
								TraceEvent("ServerTeamHealthDifference", self->distributorId)
								    .detail("ServerTeam", team->getDesc())
								    .detail("LastOptimal", lastOptimal)
								    .detail("LastHealthy", lastHealthy)
								    .detail("Optimal", optimal)
								    .detail("OptimalTeamCount", self->optimalTeamCount);
							}
						}
					}

					lastServersLeft = serversLeft;
					lastAnyUndesired = anyUndesired;
					lastWrongConfiguration = anyWrongConfiguration;
					lastAnyWigglingServer = anyWigglingServer;
					lastContainsFailed = containsFailed;

					int lastPriority = team->getPriority();
					if (team->size() == 0) {
						team->setPriority(SERVER_KNOBS->PRIORITY_POPULATE_REGION);
					} else if (serversLeft < team->size()) {
						if (serversLeft == 0)
							team->setPriority(SERVER_KNOBS->PRIORITY_TEAM_0_LEFT);
						else if (serversLeft == 1)
							team->setPriority(SERVER_KNOBS->PRIORITY_TEAM_1_LEFT);
						else if (serversLeft == 2)
							team->setPriority(SERVER_KNOBS->PRIORITY_TEAM_2_LEFT);
						else
							team->setPriority(SERVER_KNOBS->PRIORITY_TEAM_UNHEALTHY);
					} else if (!badTeam && anyWigglingServer && serverWiggling == serverWrongConf &&
					           serverWiggling == serverUndesired) {
						// the wrong configured and undesired server is the wiggling server
						team->setPriority(SERVER_KNOBS->PRIORITY_PERPETUAL_STORAGE_WIGGLE);

					} else if (badTeam || anyWrongConfiguration) {
						if (redundantTeam) {
							team->setPriority(SERVER_KNOBS->PRIORITY_TEAM_REDUNDANT);
						} else {
							team->setPriority(SERVER_KNOBS->PRIORITY_TEAM_UNHEALTHY);
						}
					} else if (anyUndesired) {
						team->setPriority(SERVER_KNOBS->PRIORITY_TEAM_CONTAINS_UNDESIRED_SERVER);
					} else {
						team->setPriority(SERVER_KNOBS->PRIORITY_TEAM_HEALTHY);
					}

					if (lastPriority != team->getPriority()) {
						self->priority_teams[lastPriority]--;
						self->priority_teams[team->getPriority()]++;
						if (lastPriority == SERVER_KNOBS->PRIORITY_TEAM_0_LEFT &&
						    team->getPriority() < SERVER_KNOBS->PRIORITY_TEAM_0_LEFT) {
							zeroServerLeftLogger = Void();
						}
						if (logTeamEvents) {
							int dataLoss = team->getPriority() == SERVER_KNOBS->PRIORITY_TEAM_0_LEFT;
							Severity severity = dataLoss ? SevWarnAlways : SevInfo;
							TraceEvent(severity, "ServerTeamPriorityChange", self->distributorId)
							    .detail("Priority", team->getPriority())
							    .detail("Info", team->getDesc())
							    .detail("ZeroHealthyServerTeams", self->zeroHealthyTeams->get())
							    .detail("Hint",
							            severity == SevWarnAlways ? "No replicas remain of some data"
							                                      : "The priority of this team changed");
							if (team->getPriority() == SERVER_KNOBS->PRIORITY_TEAM_0_LEFT) {
								// 0 servers left in this team, data might be lost.
								zeroServerLeftLogger = zeroServerLeftLoggerActor(self, team);
							}
						}
					}

					lastZeroHealthy = self->zeroHealthyTeams
					                      ->get(); // set this again in case it changed from this teams health changing
					if ((self->initialFailureReactionDelay.isReady() && !self->zeroHealthyTeams->get()) ||
					    containsFailed) {

						std::vector<KeyRange> shards = self->shardsAffectedByTeamFailure->getShardsFor(
						    ShardsAffectedByTeamFailure::Team(team->getServerIDs(), self->primary));
						if (teamStateChanged || !retryUnhealthyShards || healthyTeamBecameAvailable ||
						    unhealthyDrained || (retryDue && !processingUnhealthy && !pipelineFull)) {
							// Undesired and explicitly failed relocations do not set processingUnhealthy. Keep
							// retrying stranded ranges at the polling interval when the queue can accept them.
							// A transient pipeline-full edge must not clear the dedupe set and resubmit all ranges.
							submittedShards.clear();
							retryDue = false;
							if (retryUnhealthyShards) {
								retryTimer = delay(checkTeamDelay, TaskPriority::DataDistributionLow);
							}
						} else {
							// An unchanged range may still be waiting behind the relocation pipeline gate. Only retry
							// newly mapped ranges while unhealthy relocations remain in the queue, and forget ranges
							// that disappeared.
							std::unordered_set<KeyRange> mappedShards(shards.begin(), shards.end());
							for (auto it = submittedShards.begin(); it != submittedShards.end();) {
								if (!mappedShards.contains(*it)) {
									it = submittedShards.erase(it);
								} else {
									++it;
								}
							}
						}

						TraceEvent(SevVerbose, "ServerTeamRelocatingShards", self->distributorId)
						    .detail("Info", team->getDesc())
						    .detail("TeamID", team->getTeamID())
						    .detail("Shards", shards.size());

						for (int i = 0; i < shards.size(); i++) {
							if (retryUnhealthyShards && !submittedShards.insert(shards[i]).second) {
								continue;
							}
							// Make it high priority to move keys off failed server or else RelocateShards may never be
							// addressed
							int maxPriority = containsFailed ? SERVER_KNOBS->PRIORITY_TEAM_FAILED : team->getPriority();
							// The shard split/merge and DD rebooting may make a shard mapped to multiple teams,
							// so we need to recalculate the shard's priority
							if (maxPriority < SERVER_KNOBS->PRIORITY_TEAM_FAILED) {
								std::pair<std::vector<ShardsAffectedByTeamFailure::Team>,
								          std::vector<ShardsAffectedByTeamFailure::Team>>
								    teams = self->shardsAffectedByTeamFailure->getTeamsForFirstShard(shards[i]);
								for (int j = 0; j < teams.first.size() + teams.second.size(); j++) {
									// t is the team in primary DC or the remote DC
									auto& t =
									    j < teams.first.size() ? teams.first[j] : teams.second[j - teams.first.size()];
									if (t.servers.empty()) {
										maxPriority = std::max(maxPriority, SERVER_KNOBS->PRIORITY_POPULATE_REGION);
										break;
									}

									auto tc = self->teamCollections[t.primary ? 0 : 1];
									if (tc == nullptr) {
										// teamTracker only works when all teamCollections are valid.
										// Always check if all teamCollections are valid, and throw error if any
										// teamCollection has been destructed, because the teamTracker can be triggered
										// after a DDTeamCollection was destroyed and before the other DDTeamCollection
										// is destroyed. Do not throw actor_cancelled() because flow treat it
										// differently.
										throw dd_cancelled();
									}
									ASSERT_EQ(tc->primary, t.primary);
									// tc->traceAllInfo();
									if (tc->server_info.contains(t.servers[0])) {
										auto& info = tc->server_info[t.servers[0]];

										bool found = false;
										for (int k = 0; k < info->getTeams().size(); k++) {
											if (info->getTeams()[k]->getServerIDs() == t.servers) {
												maxPriority = std::max(maxPriority, info->getTeams()[k]->getPriority());
												found = true;

												break;
											}
										}

										// If we cannot find the team, it could be a bad team so assume unhealthy
										// priority
										if (!found) {
											// If the input team (in function parameters) is a redundant team, found
											// will be false We want to differentiate the redundant_team from
											// unhealthy_team in terms of relocate priority
											maxPriority =
											    std::max<int>(maxPriority,
											                  redundantTeam ? SERVER_KNOBS->PRIORITY_TEAM_REDUNDANT
											                                : SERVER_KNOBS->PRIORITY_TEAM_UNHEALTHY);
										}
									} else {
										CODE_PROBE(true,
										           "A removed server is still associated with a team in "
										           "ShardsAffectedByTeamFailure");
									}
								}
							}

							RelocateShard rs(
							    shards[i], maxPriority, RelocateReason::OTHER, deterministicRandom()->randomUniqueID());

							self->output.send(rs);
							TraceEvent("SendRelocateToDDQueue", self->distributorId)
							    .suppressFor(1.0)
							    .detail("TraceId", rs.traceId)
							    .detail("ServerPrimary", self->primary)
							    .detail("ServerTeam", team->getDesc())
							    .detail("KeyBegin", rs.keys.begin)
							    .detail("KeyEnd", rs.keys.end)
							    .detail("Priority", rs.priority)
							    .detail("ServerTeamFailedMachines", team->size() - serversLeft)
							    .detail("ServerTeamOKMachines", serversLeft);
						}
					} else {
						if (logTeamEvents) {
							TraceEvent("ServerTeamHealthNotReady", self->distributorId)
							    .detail("HealthyServerTeamCount", self->healthyTeamCount)
							    .detail("ServerTeamID", team->getTeamID());
						}
					}
				}

				if (retryUnhealthyShards) {
					// Partial moves can leave a merged shard associated with this team without another health change.
					change.push_back(retryTimer);
				}
				// Wait for any of the machines to change status
				co_await quorum(change, 1);
				co_await yield();
			}
		} catch (Error& e) {
			if (logTeamEvents) {
				TraceEvent("TeamTrackerStopping", self->distributorId)
				    .errorUnsuppressed(e)
				    .detail("ServerPrimary", self->primary)
				    .detail("Team", team->getDesc())
				    .detail("Priority", team->getPriority());
			}
			self->priority_teams[team->getPriority()]--;
			if (trackHealthyTeam) {
				if (team->isHealthy()) {
					self->healthyTeamCount--;
					ASSERT_GE(self->healthyTeamCount, 0);

					if (self->healthyTeamCount == 0) {
						TraceEvent(SevWarn, "ZeroTeamsHealthySignalling", self->distributorId)
						    .suppressFor(1.0)
						    .detail("ServerPrimary", self->primary)
						    .detail("SignallingServerTeam", team->getDesc());
						self->zeroHealthyTeams->set(true);
					}
				}
				if (lastOptimal) {
					self->optimalTeamCount--;
					ASSERT_GE(self->optimalTeamCount, 0);
					self->zeroOptimalTeams.set(self->optimalTeamCount == 0);
				}
			}
			throw;
		}
	}

	static Future<Void> storageServerTracker(
	    DDTeamCollection* self,
	    TCServerInfo* server, // This actor is owned by this TCServerInfo, point to server_info[id]
	    Promise<Void> errorOut,
	    Version addedVersion,
	    const DDEnabledState* ddEnabledState,
	    bool isTss) {
		Future<Void> failureTracker;
		ServerStatus status(server->getLastKnownInterface().locality);
		bool lastIsUnhealthy = false;
		Future<Void> metricsTracker = server->serverMetricsPolling(self->db);

		Future<std::pair<StorageServerInterface, ProcessClass>> interfaceChanged = server->onInterfaceChanged;
		bool hasWrongDC = !self->isCorrectDC(*server);
		bool hasInvalidLocality =
		    !self->isValidLocality(self->configuration.storagePolicy, server->getLastKnownInterface().locality);
		int targetTeamNumPerServer =
		    (SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER * (self->configuration.storageTeamSize + 1)) / 2;
		Future<Void> storageMetadataTracker = self->updateStorageMetadata(server);
		std::vector<Future<Void>> otherChanges;
		Error err;
		try {
			while (true) {
				{
					bool versionLagUndesired =
					    !self->disableFailingLaggingServers.get() && server->ssVersionTooFarBehind.get();
					if (versionLagUndesired && !status.isUndesired) {
						TraceEvent(SevWarn, "UndesiredStorageServer", self->distributorId)
						    .detail("Server", server->getId())
						    .detail("Address", server->getLastKnownInterface().address())
						    .detail("Reason", "VersionLag");
					}
					status.isUndesired = versionLagUndesired;
				}
				status.isWrongConfiguration = false;
				status.isWiggling = false;
				hasWrongDC = !self->isCorrectDC(*server);
				hasInvalidLocality =
				    !self->isValidLocality(self->configuration.storagePolicy, server->getLastKnownInterface().locality);

				// If there is any other server on this exact NetworkAddress, this server is undesired and will
				// eventually be eliminated. This samAddress checking must be redo whenever the server's state (e.g.,
				// storeType, dcLocation, interface) is changed.
				otherChanges = std::vector<Future<Void>>();
				std::vector<Promise<Void>> wakeUpTrackers;
				for (const auto& i : self->server_and_tss_info) {
					if (i.second.getPtr() != server &&
					    i.second->getLastKnownInterface().address() == server->getLastKnownInterface().address()) {
						auto& statusInfo = self->server_status.get(i.first);
						TraceEvent("SameAddress", self->distributorId)
						    .detail("Failed", statusInfo.isFailed)
						    .detail("Undesired", statusInfo.isUndesired)
						    .detail("Server", server->getId())
						    .detail("OtherServer", i.second->getId())
						    .detail("Address", server->getLastKnownInterface().address())
						    .detail("NumShards", self->shardsAffectedByTeamFailure->getNumberOfShards(server->getId()))
						    .detail("OtherNumShards",
						            self->shardsAffectedByTeamFailure->getNumberOfShards(i.second->getId()))
						    .detail("OtherHealthy", !self->server_status.get(i.second->getId()).isUnhealthy());
						// wait for the server's ip to be changed
						otherChanges.push_back(self->server_status.onChange(i.second->getId()));
						if (!self->server_status.get(i.second->getId()).isUnhealthy()) {
							if (self->shardsAffectedByTeamFailure->getNumberOfShards(i.second->getId()) >=
							    self->shardsAffectedByTeamFailure->getNumberOfShards(server->getId())) {
								TraceEvent(SevWarn, "UndesiredStorageServer", self->distributorId)
								    .detail("Server", server->getId())
								    .detail("Address", server->getLastKnownInterface().address())
								    .detail("Reason", "SameAddress")
								    .detail("OtherServer", i.second->getId())
								    .detail("NumShards",
								            self->shardsAffectedByTeamFailure->getNumberOfShards(server->getId()))
								    .detail("OtherNumShards",
								            self->shardsAffectedByTeamFailure->getNumberOfShards(i.second->getId()));

								status.isUndesired = true;
							} else {
								wakeUpTrackers.push_back(i.second->wakeUpTracker);
							}
						}
					}
				}

				for (auto& p : wakeUpTrackers) {
					if (!p.isSet())
						p.send(Void());
				}

				if (recruitment::machineClassFitness(server->getLastKnownClass(), recruitment::Storage) >
				    recruitment::UnsetFit) {
					// NOTE: Should not use self->healthyTeamCount > 0 in if statement, which will cause status bouncing
					// between healthy and unhealthy and result in OOM (See PR#2228).

					if (self->optimalTeamCount > 0) {
						TraceEvent(SevWarn, "UndesiredStorageServer", self->distributorId)
						    .detail("Server", server->getId())
						    .detail("Address", server->getLastKnownInterface().address())
						    .detail("Reason", "WrongMachineClass")
						    .detail("OptimalTeamCount", self->optimalTeamCount)
						    .detail(
						        "Fitness",
						        recruitment::machineClassFitness(server->getLastKnownClass(), recruitment::Storage));
						status.isUndesired = true;
					}
					otherChanges.push_back(self->zeroOptimalTeams.onChange());
				}

				// If this storage server has the wrong key-value store type, then mark it undesired so it will be
				// replaced with a server having the correct type
				if (hasWrongDC || hasInvalidLocality) {
					TraceEvent(SevWarn, "UndesiredDCOrLocality", self->distributorId)
					    .detail("Server", server->getId())
					    .detail("WrongDC", hasWrongDC)
					    .detail("InvalidLocality", hasInvalidLocality);
					status.isUndesired = true;
					status.isWrongConfiguration = true;
				}
				if (server->wrongStoreTypeToRemove.get()) {
					TraceEvent(SevWarn, "WrongStoreTypeToRemove", self->distributorId)
					    .detail("Server", server->getId())
					    .detail("StoreType", "?");
					status.isUndesired = true;
					status.isWrongConfiguration = true;
				}

				// An invalid wiggle server should set itself the right status. Otherwise, it cannot be re-included by
				// wiggler.
				auto invalidWiggleServer =
				    [](const AddressExclusion& addr, const DDTeamCollection* tc, const TCServerInfo* server) {
					    return !tc->wigglingId.present() || server->getId() != tc->wigglingId.get();
				    };
				// If the storage server is in the excluded servers list, it is undesired
				NetworkAddress a = server->getLastKnownInterface().address();
				AddressExclusion worstAddr(a.ip, a.port);
				DDTeamCollection::Status worstStatus = self->excludedServers.get(worstAddr);

				if (worstStatus == DDTeamCollection::Status::WIGGLING && invalidWiggleServer(worstAddr, self, server)) {
					TraceEvent(SevInfo, "InvalidWiggleServer", self->distributorId)
					    .detail("Address", worstAddr.toString())
					    .detail("ServerId", server->getId())
					    .detail("WigglingId", self->wigglingId.present() ? self->wigglingId.get().toString() : "");
					worstStatus = DDTeamCollection::Status::NONE;
				}
				otherChanges.push_back(self->excludedServers.onChange(worstAddr));

				// Check the remaining exclusion forms: primary IP, secondary address and port, and secondary IP.
				for (int i = 0; i < 3; i++) {
					if (i > 0 && !server->getLastKnownInterface().secondaryAddress().present()) {
						break;
					}
					AddressExclusion testAddr;
					if (i == 0) {
						testAddr = AddressExclusion(a.ip);
					} else if (i == 1) {
						testAddr = AddressExclusion(server->getLastKnownInterface().secondaryAddress().get().ip,
						                            server->getLastKnownInterface().secondaryAddress().get().port);
					} else if (i == 2) {
						testAddr = AddressExclusion(server->getLastKnownInterface().secondaryAddress().get().ip);
					}
					DDTeamCollection::Status testStatus = self->excludedServers.get(testAddr);

					if (testStatus == DDTeamCollection::Status::WIGGLING &&
					    invalidWiggleServer(testAddr, self, server)) {
						TraceEvent(SevInfo, "InvalidWiggleServer", self->distributorId)
						    .detail("Address", worstAddr.toString())
						    .detail("ServerId", server->getId())
						    .detail("WigglingId", self->wigglingId.present() ? self->wigglingId.get().toString() : "");
						testStatus = DDTeamCollection::Status::NONE;
					}

					if (testStatus > worstStatus) {
						worstStatus = testStatus;
						worstAddr = testAddr;
					}
					otherChanges.push_back(self->excludedServers.onChange(testAddr));
				}

				if (worstStatus != DDTeamCollection::Status::NONE) {
					const char* exclusionType = worstStatus == DDTeamCollection::Status::WIGGLING   ? "Wiggling"
					                            : worstStatus == DDTeamCollection::Status::FAILED   ? "Failed"
					                            : worstStatus == DDTeamCollection::Status::EXCLUDED ? "Excluded"
					                                                                                : "Unknown";
					TraceEvent(SevWarn, "UndesiredStorageServer", self->distributorId)
					    .detail("Server", server->getId())
					    .detail("Address", server->getLastKnownInterface().address())
					    .detail("Reason", "Excluded")
					    .detail("ExclusionType", exclusionType)
					    .detail("ExcludedAddress", worstAddr.toString());
					status.isUndesired = true;
					status.isWrongConfiguration = true;

					if (worstStatus == DDTeamCollection::Status::WIGGLING && !isTss) {
						status.isWiggling = true;
						TraceEvent("PerpetualStorageWiggleSS", self->distributorId)
						    .detail("Primary", self->primary)
						    .detail("Server", server->getId())
						    .detail("ProcessId", server->getLastKnownInterface().locality.processId())
						    .detail("Address", worstAddr.toString());
					} else if (worstStatus == DDTeamCollection::Status::FAILED && !isTss) {
						TraceEvent(SevWarn, "FailedServerRemoveKeys", self->distributorId)
						    .detail("Server", server->getId())
						    .detail("Excluded", worstAddr.toString());
						co_await delay(0.0); // Do not throw an error while still inside trackExcludedServers
						while (!ddEnabledState->isEnabled()) {
							co_await delay(1.0);
						}
						if (self->removeFailedServer.canBeSet()) {
							self->removeFailedServer.send(server->getId());
						}
						throw movekeys_conflict();
					}
				}

				failureTracker = storageServerFailureTracker(self, server, &status, addedVersion);
				// We need to recruit new storage servers if the key value store type has changed
				if (hasWrongDC || hasInvalidLocality || server->wrongStoreTypeToRemove.get()) {
					self->restartRecruiting.trigger();
				}

				if (lastIsUnhealthy && !status.isUnhealthy() && !isTss &&
				    (server->getTeams().size() < targetTeamNumPerServer || self->lastBuildTeamsFailed)) {
					self->doBuildTeams = true;
					self->restartTeamBuilder
					    .trigger(); // This does not trigger building teams if there exist healthy teams
				}
				lastIsUnhealthy = status.isUnhealthy();

				bool recordTeamCollectionInfo = false;
				auto serverRemoved = failureTracker || server->onTSSPairRemoved || server->killTss.getFuture();
				// Do not start the quorum when an earlier branch is already ready.
				Future<Void> otherChange = serverRemoved.isReady() || interfaceChanged.isReady() || otherChanges.empty()
				                               ? Future<Void>(Never())
				                               : quorum(otherChanges, 1);
				auto res = co_await race(std::move(serverRemoved),
				                         interfaceChanged,
				                         std::move(otherChange),
				                         server->wrongStoreTypeToRemove.onChange(),
				                         server->wakeUpTracker.getFuture(),
				                         storageMetadataTracker,
				                         server->ssVersionTooFarBehind.onChange(),
				                         self->disableFailingLaggingServers.onChange(),
				                         server->longStorageQueue.onChange());
				if (res.index() == 0) {
					// The server is failed AND all data has been removed from it, so permanently remove it.
					TraceEvent("StatusMapChange", self->distributorId)
					    .detail("ServerID", server->getId())
					    .detail("Status", "Removing");

					if (server->updated.canBeSet()) {
						server->updated.send(Void());
					}

					// Remove server from FF/serverList
					storageMetadataTracker.cancel();
					co_await self->db->removeStorageServer(
					    server->getId(), server->getLastKnownInterface().tssPairID, self->lock, ddEnabledState);

					TraceEvent("StatusMapChange", self->distributorId)
					    .detail("ServerID", server->getId())
					    .detail("Status", "Removed");
					// Sets removeSignal (alerting dataDistributionTeamCollection to remove the storage server from
					// its own data structures)
					server->removed.send(Void());
					if (isTss) {
						self->removedTSS.send(server->getId());
					} else {
						self->removedServers.send(server->getId());
					}
					co_return;
				} else if (res.index() == 1) {
					auto newInterface = std::get<1>(std::move(res));
					auto const& lastKnownInterface = server->getLastKnownInterface();
					bool restartRecruiting = newInterface.first.waitFailure.getEndpoint().getPrimaryAddress() !=
					                         lastKnownInterface.waitFailure.getEndpoint().getPrimaryAddress();
					bool localityChanged = lastKnownInterface.locality != newInterface.first.locality;
					bool zoneLocalityChanged =
					    lastKnownInterface.locality.zoneId().get() != newInterface.first.locality.zoneId().get();
					TraceEvent("StorageServerInterfaceChanged", self->distributorId)
					    .detail("ServerID", server->getId())
					    .detail("NewWaitFailureToken", newInterface.first.waitFailure.getEndpoint().token)
					    .detail("OldWaitFailureToken", lastKnownInterface.waitFailure.getEndpoint().token)
					    .detail("LocalityChanged", localityChanged)
					    .detail("ZoneLocalityChanged", zoneLocalityChanged);

					server->updateLastKnown(newInterface.first, newInterface.second);
					if (localityChanged && !isTss) {
						CODE_PROBE(true, "Server locality changed");

						// Machine teams are keyed by zone ID, so zone locality changes require updating
						// machine-team membership for this server.
						if (zoneLocalityChanged) {
							// First handle the impact on the server's old zone-keyed machine.
							Reference<TCMachineInfo> machine = server->machine;
							ASSERT_GE(machine->serversOnMachine.size(), 1);
							if (machine->serversOnMachine.size() == 1) {
								// When this is the last server on the zone-keyed machine,
								// remove the machine and related machine teams.
								self->removeMachine(machine);
								server->machine = Reference<TCMachineInfo>();
							} else {
								// Remove the server from the zone-keyed machine. The representative locality
								// entry is left stale until machineLocalityMap is rebuilt.
								int serverIndex = -1;
								for (int i = 0; i < machine->serversOnMachine.size(); ++i) {
									if (machine->serversOnMachine[i].getPtr() == server) {
										// NOTE: now the machine's locality is wrong. Need update it whenever uses
										// it.
										serverIndex = i;
										machine->serversOnMachine[i] = machine->serversOnMachine.back();
										machine->serversOnMachine.pop_back();
										break; // Invariant: server only appear on the machine once
									}
								}
								ASSERT(serverIndex != -1);
								// NOTE: we do not update the machine's locality map even when
								// its representative server is changed.
							}

							// Next handle the destination zone-keyed machine. Create it if necessary;
							// otherwise add the server and update its machine reference.
							Reference<TCMachineInfo> destMachine =
							    self->checkAndCreateMachine(self->server_info[server->getId()]);
							ASSERT(destMachine.isValid());
						}

						// Ensure the server's server team belong to a machine team, and
						// Get the newBadTeams due to the locality change
						std::vector<Reference<TCTeamInfo>> newBadTeams;
						for (auto& serverTeam : server->getTeams()) {
							if (!self->satisfiesPolicy(serverTeam->getServers())) {
								newBadTeams.push_back(serverTeam);
								continue;
							}
							if (zoneLocalityChanged) {
								Reference<TCMachineTeamInfo> machineTeam = self->checkAndCreateMachineTeam(serverTeam);
								ASSERT(machineTeam.isValid());
								serverTeam->machineTeam = machineTeam;
							}
						}

						server->updateInDesiredDC(self->includedDCs);
						self->resetLocalitySet();

						bool addedNewBadTeam = false;
						for (const auto& it : newBadTeams) {
							if (self->removeTeam(it)) {
								self->addTeam(it->getServers(), IsInitialTeam::True);
								addedNewBadTeam = true;
							}
						}
						if (addedNewBadTeam && self->badTeamRemover.isReady()) {
							// TODO: Improve simulation testing to test locality changes. Until then, we
							// realistically don't expect this code probe to be hit.
							CODE_PROBE(true, "Server locality change created bad teams", probe::decoration::rare);
							self->doBuildTeams = true;
							self->badTeamRemover = removeBadTeams(self);
							self->addActor.send(self->badTeamRemover);
							// The team number changes, so we need to update the team number info
							// self->traceTeamCollectionInfo();
							recordTeamCollectionInfo = true;
						}
						// The locality change of the server will invalid the server's old teams,
						// so we need to rebuild teams for the server
						self->doBuildTeams = true;
					}

					interfaceChanged = server->onInterfaceChanged;
					// Old failureTracker for the old interface will be actorCancelled since the handler of the old
					// actor now points to the new failure monitor actor.
					status.locality = server->getLastKnownInterface().locality;
					status.isWrongConfiguration = false;

					// self->traceTeamCollectionInfo();
					recordTeamCollectionInfo = true;
					// Restart the storeTracker for the new interface. This will cancel the previous
					// keyValueStoreTypeTracker
					storageMetadataTracker = self->updateStorageMetadata(server);
					hasWrongDC = !self->isCorrectDC(*server);
					hasInvalidLocality = !self->isValidLocality(self->configuration.storagePolicy,
					                                            server->getLastKnownInterface().locality);
					self->restartTeamBuilder.trigger();

					if (restartRecruiting)
						self->restartRecruiting.trigger();
				} else if (res.index() == 2) {
					TraceEvent("SameAddressChangedStatus", self->distributorId).detail("ServerID", server->getId());
				} else if (res.index() == 3) {
					TraceEvent("UndesiredStorageServerTriggered", self->distributorId)
					    .detail("Server", server->getId())
					    .detail("StoreType", server->getStoreType())
					    .detail("ConfigStoreType", self->configuration.storageServerStoreType)
					    .detail("WrongStoreTypeRemoved", server->wrongStoreTypeToRemove.get());
				} else if (res.index() == 4) {
					server->wakeUpTracker = Promise<Void>();
				} else if (res.index() == 8) {
					int64_t threshold = calculateTeamStorageQueueThreshold(self->teams);
					// threshold represents the queue length of majority teams
					// team queue length is defined as the max queue size among all SSes of the team
					if (server->longStorageQueue.get() < threshold) {
						TraceEvent(SevInfo, "TriggerStorageQueueRebalanceIgnored", self->distributorId)
						    .detail("SSID", server->getId());
					} else {
						TraceEvent(SevInfo, "TriggerStorageQueueRebalance", self->distributorId)
						    .detail("SSID", server->getId());
						std::vector<ShardsAffectedByTeamFailure::Team> teams;
						for (const auto& team : server->getTeams()) {
							std::vector<UID> servers;
							for (const auto& server : team->getServers()) {
								servers.push_back(server->getId());
							}
							teams.push_back(ShardsAffectedByTeamFailure::Team(servers, self->primary));
						}
						self->triggerStorageQueueRebalance.send(
						    RebalanceStorageQueueRequest(server->getId(), teams, self->primary));
					}
				}

				if (recordTeamCollectionInfo) {
					self->traceTeamCollectionInfo();
				}
			}
		} catch (Error& e) {
			err = e;
		}
		TraceEvent("StorageServerTrackerCancelled", self->distributorId)
		    .errorUnsuppressed(err)
		    .suppressFor(1.0)
		    .detail("Primary", self->primary)
		    .detail("Server", server->getId());
		if (err.code() != error_code_actor_cancelled && errorOut.canBeSet()) {
			errorOut.sendError(err);
			co_await delay(0); // Check for cancellation, since errorOut.sendError(err) could delete self
		}
		throw err;
	}

	static Future<Void> removeWrongStoreType(DDTeamCollection* self) {
		// Wait for storage servers to initialize its storeType
		co_await delay(SERVER_KNOBS->DD_REMOVE_STORE_ENGINE_DELAY);

		Future<Void> fisServerRemoved = Never();

		TraceEvent("WrongStoreTypeRemoverStart", self->distributorId).detail("Servers", self->server_info.size());
		while (true) {
			// Removing a server here when DD is not healthy may lead to rare failure scenarios, for example,
			// the server with wrong storeType is shutting down while this actor marks it as to-be-removed.
			// In addition, removing servers cause extra data movement, which should be done while a cluster is healthy
			co_await self->waitUntilHealthy();

			bool foundSSToRemove = false;

			for (auto& server : self->server_info) {
				// If this server isn't the right storage type and its wrong-type trigger has not yet been set
				// then set it if we're in aggressive mode and log its presence either way.
				if (!(server.second->isCorrectStoreType(self->configuration.storageServerStoreType) ||
				      server.second->isCorrectStoreType(self->configuration.perpetualStoreType)) &&
				    !server.second->wrongStoreTypeToRemove.get()) {
					// Server may be removed due to failure while the wrongStoreTypeToRemove is sent to the
					// storageServerTracker. This race may cause the server to be removed before react to
					// wrongStoreTypeToRemove
					if (self->configuration.storageMigrationType == StorageMigrationType::AGGRESSIVE) {
						// if the Storage Migration type is aggressive, let DD remove SS with wrong storage type
						server.second->wrongStoreTypeToRemove.set(true);
					}
					// Otherwise, wait Perpetual Wiggler to wiggle the SS with wrong storage type
					foundSSToRemove = true;
					TraceEvent("WrongStoreTypeRemover", self->distributorId)
					    .detail("Server", server.first)
					    .detail("StoreType", server.second->getStoreType())
					    .detail("ConfiguredStoreType", self->configuration.storageServerStoreType)
					    .detail("RemovingNow",
					            self->configuration.storageMigrationType == StorageMigrationType::AGGRESSIVE);
				}
			}

			// Stop if no incorrect storage types were found, or if we're not in aggressive mode and can't act on any
			// found. Aggressive mode is checked at this location so that in non-aggressive mode the loop will execute
			// once and log any incorrect storage types found.
			if (!foundSSToRemove || self->configuration.storageMigrationType != StorageMigrationType::AGGRESSIVE) {
				break;
			}
		}
	}

	// NOTE: this actor returns when the cluster is healthy and stable (no server is expected to be removed in a period)
	// processingWiggle and processingUnhealthy indicate that some servers are going to be removed.
	static Future<Void> waitUntilHealthy(DDTeamCollection const* self, double extraDelay, WaitWiggle waitWiggle) {
		int waitCount = 0;
		while (true) {
			while (self->zeroHealthyTeams->get() || self->processingUnhealthy->get() ||
			       (waitWiggle && self->processingWiggle->get())) {
				// processingUnhealthy: true when there exists data movement
				// processingWiggle: true when there exists data movement because we want to wiggle a SS
				TraceEvent("WaitUntilHealthyStalled", self->distributorId)
				    .detail("Primary", self->primary)
				    .detail("ZeroHealthy", self->zeroHealthyTeams->get())
				    .detail("ProcessingUnhealthy", self->processingUnhealthy->get())
				    .detail("ProcessingPerpetualWiggle", self->processingWiggle->get());
				co_await race(self->zeroHealthyTeams->onChange(),
				              self->processingUnhealthy->onChange(),
				              self->processingWiggle->onChange());
				waitCount = 0;
			}
			co_await delay(SERVER_KNOBS->DD_STALL_CHECK_DELAY,
			               TaskPriority::Low); // After the team trackers wait on the initial failure reaction delay,
			                                   // they yield. We want to make sure every tracker has had the opportunity
			                                   // to send their relocations to the queue.
			if (!self->zeroHealthyTeams->get() && !self->processingUnhealthy->get() &&
			    (!waitWiggle || !self->processingWiggle->get())) {
				if (extraDelay <= 0.01 || waitCount >= 1) {
					// Return healthy if we do not need extraDelay or when DD are healthy in at least two consecutive
					// check
					co_return;
				} else {
					co_await delay(extraDelay, TaskPriority::Low);
					waitCount++;
				}
			}
		}
	}

	static Future<Void> removeBadTeams(DDTeamCollection* self) {
		co_await self->initialFailureReactionDelay;
		co_await self->waitUntilHealthy();
		co_await self->addSubsetComplete.getFuture();
		TraceEvent("DDRemovingBadServerTeams", self->distributorId).detail("Primary", self->primary);
		for (const auto& it : self->badTeams) {
			it->tracker.cancel();
		}
		self->badTeams.clear();
	}

	static Future<Void> zeroServerLeftLoggerActor(DDTeamCollection* self, Reference<TCTeamInfo> team) {
		co_await delay(SERVER_KNOBS->DD_TEAM_ZERO_SERVER_LEFT_LOG_DELAY);
		std::vector<KeyRange> shards = self->shardsAffectedByTeamFailure->getShardsFor(
		    ShardsAffectedByTeamFailure::Team(team->getServerIDs(), self->primary));
		std::vector<Future<StorageMetrics>> sizes;
		sizes.reserve(shards.size());

		for (auto const& shard : shards) {
			sizes.emplace_back(brokenPromiseToNever(self->getShardMetrics.getReply(GetMetricsRequest(shard))));
			TraceEvent(SevWarnAlways, "DDShardLost", self->distributorId)
			    .detail("ServerTeamID", team->getTeamID())
			    .detail("ShardBegin", shard.begin)
			    .detail("ShardEnd", shard.end);
		}

		co_await waitForAll(sizes);

		int64_t bytesLost = 0;
		for (auto const& size : sizes) {
			bytesLost += size.get().bytes;
		}

		TraceEvent(SevWarnAlways, "DDZeroServerLeftInTeam", self->distributorId)
		    .detail("Team", team->getDesc())
		    .detail("TotalBytesLost", bytesLost);
	}

	static Future<Void> storageServerFailureTracker(DDTeamCollection* self,
	                                                TCServerInfo* server,
	                                                ServerStatus* status,
	                                                Version addedVersion) {
		StorageServerInterface interf = server->getLastKnownInterface();
		const Endpoint& endpoint = interf.getValue.getEndpoint();
		if (status->readabilityEndpoint != endpoint) {
			status->readabilityEndpoint = Endpoint();
		}
		while (true) {
			const bool inHealthyZone = self->isFailureMasked(interf.locality);
			if (inHealthyZone) {
				status->isFailed = false;
				status->readabilityEndpoint = Endpoint();
				if (self->healthyZone.get().get() == ignoreSSFailuresZoneString) {
					TraceEvent("SSFailureTracker", self->distributorId)
					    .suppressFor(1.0)
					    .detail("IgnoredFailure", "BeforeChooseWhen")
					    .detail("ServerID", interf.id())
					    .detail("Status", status->toString());
				}
			} else if (!status->isFailed) {
				status->readabilityEndpoint = endpoint;
			}

			if (!interf.isTss()) {
				if (self->server_status.get(interf.id()).initialized) {
					bool unhealthy = self->server_status.get(interf.id()).isUnhealthy();
					if (unhealthy && !status->isUnhealthy()) {
						TraceEvent("StorageServerBecomeHealthy", self->distributorId)
						    .detail("ServerID", interf.id())
						    .detail("ServerIpAddress", interf.address());
						self->unhealthyServers--;
					}
					if (!unhealthy && status->isUnhealthy()) {
						TraceEvent(SevWarn, "StorageServerUnhealthy", self->distributorId)
						    .detail("ServerID", interf.id())
						    .detail("ServerIpAddress", interf.address());
						self->unhealthyServers++;
					}
				} else if (status->isUnhealthy()) {
					TraceEvent(SevWarn, "StorageServerUnhealthy", self->distributorId)
					    .detail("ServerID", interf.id())
					    .detail("ServerIpAddress", interf.address());
					self->unhealthyServers++;
				}
			}

			self->setServerStatus(interf.id(), *status);
			if (status->isFailed) {
				TraceEvent("RestartRecruiting", self->distributorId)
				    .detail("FailedServerID", interf.id())
				    .detail("IsTSS", interf.isTss());
				self->restartRecruiting.trigger();
			}

			Future<Void> healthChanged = Never();
			if (status->isFailed) {
				ASSERT(!inHealthyZone);
				healthChanged = IFailureMonitor::failureMonitor().onStateEqual(interf.waitFailure.getEndpoint(),
				                                                               FailureStatus(false));
			} else if (!inHealthyZone) {
				healthChanged = waitFailureClientStrict(interf.waitFailure,
				                                        SERVER_KNOBS->DATA_DISTRIBUTION_FAILURE_REACTION_TIME,
				                                        TaskPriority::DataDistribution);
			}
			// Relocation can carry a failure across a restart. Confirm it for this endpoint.
			Future<Void> confirmFailure = Never();
			if (status->isFailed && !status->readabilityEndpoint.isValid() && !healthChanged.isReady()) {
				confirmFailure = waitFailureClientStrict(interf.waitFailure,
				                                         SERVER_KNOBS->DATA_DISTRIBUTION_FAILURE_REACTION_TIME,
				                                         TaskPriority::DataDistribution);
			}
			// Avoid starting a removal transaction when the earlier health-change branch is ready.
			auto res = co_await race(healthChanged,
			                         !healthChanged.isReady() && status->isUnhealthy()
			                             ? self->waitForAllDataRemoved(interf.id(), addedVersion)
			                             : Future<Void>(Never()),
			                         self->healthyZone.onChange(),
			                         confirmFailure);
			if (res.index() == 0) {
				status->readabilityEndpoint = endpoint;
				status->isFailed = !status->isFailed;
				if (status->isFailed && self->healthyZone.get().present()) {
					if (self->healthyZone.get().get() == ignoreSSFailuresZoneString) {
						// Ignore the failed storage server
						TraceEvent("SSFailureTracker", self->distributorId)
						    .detail("IgnoredFailure", "InsideChooseWhen")
						    .detail("ServerID", interf.id())
						    .detail("Status", status->toString());
						status->isFailed = false;
					} else if (SERVER_KNOBS->DD_REMOVE_MAINTENANCE_ON_FAILURE &&
					           self->clearHealthyZoneFuture.isReady()) {
						self->clearHealthyZoneFuture = clearHealthyZone(self->dbContext());
						// For now we are not logging the duration here, e.g. in cases where another storage
						// server outside of the maintenance zone failed.
						TraceEvent("MaintenanceZoneCleared", self->distributorId).log();
						self->healthyZone.set(Optional<Key>());
					}
				}
				if (!status->isUnhealthy()) {
					// On server transition from unhealthy -> healthy, trigger buildTeam check,
					// handles scenario when team building failed due to insufficient healthy servers.
					// Operation cost is minimal if currentTeamCount == desiredTeamCount/maxTeamCount.
					self->doBuildTeams = true;
				}

				TraceEvent(SevDebug, "StatusMapChange", self->distributorId)
				    .detail("ServerID", interf.id())
				    .detail("Status", status->toString())
				    .detail("Available",
				            IFailureMonitor::failureMonitor().getState(interf.waitFailure.getEndpoint()).isAvailable());
			} else if (res.index() == 1) {
				break;
			} else if (res.index() == 3) {
				status->readabilityEndpoint = endpoint;
			}
		}

		co_return; // Don't ignore failures
	}

	static Future<Void> machineTeamRemover(DDTeamCollection* self) {
		int numMachineTeamRemoved = 0;
		while (true) {
			// In case the machineTeamRemover cause problems in production, we can disable it
			if (SERVER_KNOBS->TR_FLAG_DISABLE_MACHINE_TEAM_REMOVER) {
				co_return;
			}

			// To avoid removing machine teams too fast, which is unlikely happen though
			co_await delay(SERVER_KNOBS->TR_REMOVE_MACHINE_TEAM_DELAY, TaskPriority::DataDistribution);

			co_await self->waitUntilHealthy(SERVER_KNOBS->TR_REMOVE_SERVER_TEAM_EXTRA_DELAY);

			// Wait for the badTeamRemover() to avoid the potential race between adding the bad team (add the team
			// tracker) and remove bad team (cancel the team tracker).
			co_await self->badTeamRemover;

			if (SERVER_KNOBS->TR_LOW_SPACE_PIVOT_DELAY_SEC > 0 &&
			    self->teamPivots.pivotAvailableSpaceRatio < SERVER_KNOBS->TARGET_AVAILABLE_SPACE_RATIO) {
				TraceEvent(SevWarn, "MachineTeamRemoverDelayedForLowSpacePivot", self->distributorId)
				    .detail("IsPrimary", self->primary)
				    .detail("CurrentSpacePivot", self->teamPivots.pivotAvailableSpaceRatio)
				    .detail("TargetSpacePivot", SERVER_KNOBS->TARGET_AVAILABLE_SPACE_RATIO);
				co_await delay(SERVER_KNOBS->TR_LOW_SPACE_PIVOT_DELAY_SEC);
				continue;
			}

			int healthyMachineCount = self->calculateHealthyMachineCount();
			// Check if all machines are healthy, if not, we wait for 1 second and loop back.
			// Eventually, all machines will become healthy.
			if (healthyMachineCount != self->machine_info.size()) {
				continue;
			}

			// In most cases, all machine teams should be healthy teams at this point.
			int desiredMachineTeams = SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER * healthyMachineCount;
			int totalMTCount = self->machineTeams.size();
			// Pick the machine team to remove. After release-6.2 version,
			// we remove the machine team with most machine teams, the same logic as serverTeamRemover
			std::pair<Reference<TCMachineTeamInfo>, int> foundMTInfo =
			    SERVER_KNOBS->TR_FLAG_REMOVE_MT_WITH_MOST_TEAMS ? self->getMachineTeamWithMostMachineTeams()
			                                                    : self->getMachineTeamWithLeastProcessTeams();

			if (totalMTCount > desiredMachineTeams && foundMTInfo.first.isValid()) {
				Reference<TCMachineTeamInfo> mt = foundMTInfo.first;
				int minNumProcessTeams = foundMTInfo.second;
				ASSERT(mt.isValid());

				// Pick one process team, and mark it as a bad team
				// Remove the machine by removing its process team one by one
				Reference<TCTeamInfo> team;
				int teamIndex = 0;
				for (teamIndex = 0; teamIndex < mt->getServerTeams().size(); ++teamIndex) {
					team = mt->getServerTeams()[teamIndex];
					ASSERT(team->machineTeam->getMachineIDs() == mt->getMachineIDs()); // Sanity check

					// Check if a server will have 0 team after the team is removed
					for (auto& s : team->getServers()) {
						if (s->getTeams().empty()) {
							TraceEvent(SevError, "MachineTeamRemoverTooAggressive", self->distributorId)
							    .detail("Server", s->getId())
							    .detail("ServerTeam", team->getDesc());
							self->traceAllInfo(true);
						}
					}

					// The team will be marked as a bad team
					bool foundTeam = self->removeTeam(team);
					ASSERT(foundTeam);
					// removeTeam() has side effect of swapping the last element to the current pos
					// in the serverTeams vector in the machine team.
					--teamIndex;
					self->addTeam(team->getServers(), IsInitialTeam::True, IsRedundantTeam::True);
					CODE_PROBE(true, "Removed machine team");
				}

				self->doBuildTeams = true;

				if (self->badTeamRemover.isReady()) {
					self->badTeamRemover = removeBadTeams(self);
					self->addActor.send(self->badTeamRemover);
				}

				TraceEvent("MachineTeamRemover", self->distributorId)
				    .detail("MachineTeamIDToRemove", mt->id().shortString())
				    .detail("ZoneIDsToRemove", mt->getMachineIDsStr())
				    .detail("NumProcessTeamsOnTheMachineTeam", minNumProcessTeams)
				    .detail("CurrentMachineTeams", self->machineTeams.size())
				    .detail("DesiredMachineTeams", desiredMachineTeams);

				// Remove the machine team
				bool foundRemovedMachineTeam = self->removeMachineTeam(mt);
				// When we remove the last server team on a machine team in removeTeam(), we also remove the machine
				// team This is needed for removeTeam() functoin. So here the removeMachineTeam() should not find the
				// machine team
				ASSERT(foundRemovedMachineTeam);
				numMachineTeamRemoved++;
			} else {
				if (numMachineTeamRemoved > 0) {
					// Only trace the information when we remove a machine team
					TraceEvent("MachineTeamRemoverDone", self->distributorId)
					    .detail("HealthyMachines", healthyMachineCount)
					    // .detail("CurrentHealthyMachineTeams", currentHealthyMTCount)
					    .detail("CurrentMachineTeams", self->machineTeams.size())
					    .detail("DesiredMachineTeams", desiredMachineTeams)
					    .detail("NumMachineTeamsRemoved", numMachineTeamRemoved);
					self->traceTeamCollectionInfo();
					numMachineTeamRemoved = 0; // Reset the counter to avoid keep printing the message
				}
			}
		}
	}

	static Future<Void> serverTeamRemover(DDTeamCollection* self) {
		int numServerTeamRemoved = 0;
		while (true) {
			// In case the serverTeamRemover cause problems in production, we can disable it
			if (SERVER_KNOBS->TR_FLAG_DISABLE_SERVER_TEAM_REMOVER) {
				co_return;
			}

			double removeServerTeamDelay = SERVER_KNOBS->TR_REMOVE_SERVER_TEAM_DELAY;
			if (g_network->isSimulated()) {
				// Speed up the team remover in simulation; otherwise,
				// it may time out because we need to remove hundreds of teams
				removeServerTeamDelay = removeServerTeamDelay / 100;
			}
			// To avoid removing server teams too fast, which is unlikely happen though
			co_await delay(removeServerTeamDelay, TaskPriority::DataDistribution);

			if (SERVER_KNOBS->PERPETUAL_WIGGLE_DISABLE_REMOVER && self->pauseWiggle) {
				while (!self->pauseWiggle->get()) {
					co_await self->pauseWiggle->onChange();
				}
			} else {
				co_await self->waitUntilHealthy(SERVER_KNOBS->TR_REMOVE_SERVER_TEAM_EXTRA_DELAY);
			}
			// Wait for the badTeamRemover() to avoid the potential race between
			// adding the bad team (add the team tracker) and remove bad team (cancel the team tracker).
			co_await self->badTeamRemover;

			if (SERVER_KNOBS->TR_LOW_SPACE_PIVOT_DELAY_SEC > 0 &&
			    self->teamPivots.pivotAvailableSpaceRatio < SERVER_KNOBS->TARGET_AVAILABLE_SPACE_RATIO) {
				TraceEvent(SevWarn, "ServerTeamRemoverDelayedForLowSpacePivot", self->distributorId)
				    .detail("IsPrimary", self->primary)
				    .detail("CurrentSpacePivot", self->teamPivots.pivotAvailableSpaceRatio)
				    .detail("TargetSpacePivot", SERVER_KNOBS->TARGET_AVAILABLE_SPACE_RATIO);
				co_await delay(SERVER_KNOBS->TR_LOW_SPACE_PIVOT_DELAY_SEC);
				continue;
			}

			// From this point, all server teams should be healthy, because we wait above
			// until processingUnhealthy is done, and all machines are healthy
			int desiredServerTeams = SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER * self->server_info.size();
			int totalSTCount = self->teams.size();
			// Pick the server team whose members are on the most number of server teams, and mark it undesired
			std::pair<Reference<TCTeamInfo>, int> foundSTInfo = self->getServerTeamWithMostProcessTeams();

			if (totalSTCount > desiredServerTeams * (1 + SERVER_KNOBS->TR_REDUNDANT_TEAM_PERCENTAGE_THRESHOLD) &&
			    foundSTInfo.first.isValid()) {
				ASSERT(foundSTInfo.first.isValid());
				Reference<TCTeamInfo> st = foundSTInfo.first;
				int maxNumProcessTeams = foundSTInfo.second;
				ASSERT(st.isValid());
				// The team will be marked as a bad team
				bool foundTeam = self->removeTeam(st);
				ASSERT(foundTeam);
				self->addTeam(st->getServers(), IsInitialTeam::True, IsRedundantTeam::True);
				CODE_PROBE(true, "Marked team as a bad team");

				self->doBuildTeams = true;

				if (self->badTeamRemover.isReady()) {
					self->badTeamRemover = removeBadTeams(self);
					self->addActor.send(self->badTeamRemover);
				}

				TraceEvent("ServerTeamRemover", self->distributorId)
				    .detail("ServerTeamToRemove", st->getServerIDsStr())
				    .detail("ServerTeamID", st->getTeamID())
				    .detail("NumProcessTeamsOnTheServerTeam", maxNumProcessTeams)
				    .detail("CurrentServerTeams", totalSTCount)
				    .detail("DesiredServerTeams", desiredServerTeams)
				    .detail("Primary", self->primary);

				numServerTeamRemoved++;
			} else {
				if (numServerTeamRemoved > 0) {
					// Only trace the information when we remove a machine team
					TraceEvent("ServerTeamRemoverDone", self->distributorId)
					    .detail("CurrentServerTeams", self->teams.size())
					    .detail("DesiredServerTeams", desiredServerTeams)
					    .detail("NumServerTeamRemoved", numServerTeamRemoved)
					    .detail("Primary", self->primary);
					self->traceTeamCollectionInfo();
					numServerTeamRemoved = 0; // Reset the counter to avoid keep printing the message
				}
			}
		}
	}

	static Future<Void> fixUnderReplicationLoop(DDTeamCollection* self) {
		while (true) {
			co_await delay(SERVER_KNOBS->DD_FIX_WRONG_REPLICAS_DELAY);
			self->cleanupLargeTeams();
			self->fixUnderReplication();
		}
	}

	static Future<Void> trackExcludedServers(DDTeamCollection* self) {
		ExclusionTracker exclusionTracker(self->dbContext());
		while (true) {
			// wait for new set of excluded servers
			co_await exclusionTracker.changed.onTrigger();

			// Reset and reassign self->excludedServers based on excluded, but we only
			// want to trigger entries that are different
			// Do not retrigger and double-overwrite failed or wiggling servers
			auto old = self->excludedServers.getKeys();
			for (const auto& o : old) {
				if (!exclusionTracker.excluded.contains(o) && !exclusionTracker.failed.contains(o) &&
				    !(self->excludedServers.count(o) &&
				      self->excludedServers.get(o) == DDTeamCollection::Status::WIGGLING)) {
					self->excludedServers.set(o, DDTeamCollection::Status::NONE);
				}
			}
			for (const auto& n : exclusionTracker.excluded) {
				if (!exclusionTracker.failed.contains(n)) {
					self->excludedServers.set(n, DDTeamCollection::Status::EXCLUDED);
				}
			}

			for (const auto& f : exclusionTracker.failed) {
				self->excludedServers.set(f, DDTeamCollection::Status::FAILED);
			}

			TraceEvent("DDExcludedServersChanged", self->distributorId)
			    .detail("AddressesExcluded", exclusionTracker.excluded.size())
			    .detail("AddressesFailed", exclusionTracker.failed.size())
			    .detail("Primary", self->isPrimary());

			self->restartRecruiting.trigger();
		}
	}

	static Future<Void> updateNextWigglingStorageID(DDTeamCollection* self) {
		auto* counters = updateNextWigglingStorageIDCounters();
		StorageWiggleData wiggleState;
		KeyBackedObjectMap<UID, StorageWiggleValue, decltype(IncludeVersion())> metadataMap =
		    wiggleState.wigglingStorageServer(PrimaryRegion(self->primary));

		UID nextId = co_await self->getNextWigglingServerID();
		StorageWiggleValue value(nextId);
		auto tr = makeReference<ReadYourWritesTransaction>(self->dbContext());
		while (true) {
			counters->started->increment(1);
			// write the next server id
			Error err;
			try {
				tr->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
				metadataMap.set(tr, nextId, value);
				co_await tr->commit();
				counters->committed->increment(1);
				break;
			} catch (Error& e) {
				counters->aborted->increment(1);
				err = e;
			}
			co_await tr->onError(err);
		}

		self->nextWiggleInfo.send(value);
		TraceEvent(SevDebug, "PerpetualStorageWiggleNextID", self->distributorId)
		    .detail("Primary", self->primary)
		    .detail("WriteID", nextId);
	}

	static Future<Void> waitPerpetualWiggleDelay(DDTeamCollection* self) {
		if (g_network->isSimulated() && fdbSimulationPolicyState().isConsistencyChecked) {
			// Wiggle can cause consistency check to repeatedly restart. So we want to
			// slow it down to avoid consistency check timeout.
			co_await delay(300);
			co_return;
		} else if (SERVER_KNOBS->PERPETUAL_WIGGLE_DELAY <= 60.0) {
			co_await delay(SERVER_KNOBS->PERPETUAL_WIGGLE_DELAY);
			co_return;
		}
		double nextDelay = 60.0;
		while (true) {
			co_await delay(nextDelay);

			double totalDelay = co_await self->storageWiggler->wiggleData.addPerpetualWiggleDelay(
			    self->dbContext().getReference(), PrimaryRegion(self->primary), nextDelay);
			nextDelay = std::min(SERVER_KNOBS->PERPETUAL_WIGGLE_DELAY - totalDelay, 60.0);

			if (totalDelay >= SERVER_KNOBS->PERPETUAL_WIGGLE_DELAY) {
				co_await self->storageWiggler->wiggleData.clearPerpetualWiggleDelay(self->dbContext().getReference(),
				                                                                    PrimaryRegion(self->primary));
				co_return;
			}
		}
	}

	static Future<Void> perpetualStorageWiggleRest(DDTeamCollection* self) {
		bool takeRest = true;
		Promise<int64_t> avgShardBytes;
		while (takeRest) {
			// a minimal delay to avoid excluding and including SS too fast
			co_await waitPerpetualWiggleDelay(self);

			avgShardBytes.reset();
			self->getAverageShardBytes.send(avgShardBytes);
			int64_t avgBytes = co_await avgShardBytes.getFuture();
			double ratio;
			bool imbalance, noMinAvailSpace;
			int numSSToBeLoadBytesBalanced;

			if (SERVER_KNOBS->PW_MAX_SS_LESSTHAN_MIN_BYTES_BALANCE_RATIO) {
				// PW_MAX_SS_LESSTHAN_MIN_BYTES_BALANCE_RATIO: Maximum number of storage servers that can
				// have the load bytes less than PERPETUAL_WIGGLE_MIN_BYTES_BALANCE_RATIO before perpetual
				// wiggle will start the next wiggle.
				// The wiggle waits until the numSSToBeLoadBytesBalanced to be less than
				// PW_MAX_SS_LESSTHAN_MIN_BYTES_BALANCE_RATIO before starting the next wiggle. With this we can have
				// multiple SS that are in balancing state. Used to speed up wiggling rather than waiting for every
				// SS to get balanced/filledup before starting the next wiggle.
				numSSToBeLoadBytesBalanced =
				    self->numSSToBeLoadBytesBalanced(avgBytes * SERVER_KNOBS->PERPETUAL_WIGGLE_SMALL_LOAD_RATIO);
				imbalance = numSSToBeLoadBytesBalanced > SERVER_KNOBS->PW_MAX_SS_LESSTHAN_MIN_BYTES_BALANCE_RATIO;
			} else {
				ratio = self->loadBytesBalanceRatio(avgBytes * SERVER_KNOBS->PERPETUAL_WIGGLE_SMALL_LOAD_RATIO);
				imbalance = ratio < SERVER_KNOBS->PERPETUAL_WIGGLE_MIN_BYTES_BALANCE_RATIO;
			}
			CODE_PROBE(imbalance, "Perpetual Wiggle pause because cluster is imbalance.");

			noMinAvailSpace =
			    !self->allServersHaveMinAvailableSpace(SERVER_KNOBS->PERPETUAL_WIGGLE_MIN_AVAILABLE_SPACE_RATIO);

			// there must not have other teams to place wiggled data
			takeRest = self->server_info.size() <= self->configuration.storageTeamSize ||
			           self->machine_info.size() < self->configuration.storageTeamSize || imbalance || noMinAvailSpace;

			if (SERVER_KNOBS->PERPETUAL_WIGGLE_PAUSE_AFTER_TSS_TARGET_MET &&
			    self->configuration.storageMigrationType == StorageMigrationType::DEFAULT) {
				takeRest = takeRest || (self->getTargetTSSInDC() > 0 && self->reachTSSPairTarget());
			}

			// log the extra delay and change the wiggler state
			if (takeRest) {
				self->storageWiggler->setWiggleState(StorageWiggler::PAUSE);
				Severity sev =
				    self->configuration.storageMigrationType == StorageMigrationType::GRADUAL ? SevWarn : SevInfo;
				TraceEvent(sev, "PerpetualStorageWiggleSleep", self->distributorId)
				    .suppressFor(SERVER_KNOBS->PERPETUAL_WIGGLE_DELAY * 4)
				    .detail("Primary", self->primary)
				    .detail("ImbalanceFactor",
				            SERVER_KNOBS->PW_MAX_SS_LESSTHAN_MIN_BYTES_BALANCE_RATIO ? numSSToBeLoadBytesBalanced
				                                                                     : ratio)
				    .detail("ServerSize", self->server_info.size())
				    .detail("MachineSize", self->machine_info.size())
				    .detail("StorageTeamSize", self->configuration.storageTeamSize)
				    .detail("TargetTSSInDC", self->getTargetTSSInDC())
				    .detail("ReachTSSPairTarget", self->reachTSSPairTarget())
				    .detail("NoMinAvailableSpace", noMinAvailSpace)
				    .detail("MigrationType", self->configuration.storageMigrationType.toString());
			}
		}
	}

	static Future<Void> perpetualStorageWiggleIterator(DDTeamCollection* teamCollection,
	                                                   AsyncVar<bool>* stopSignal,
	                                                   FutureStream<Void> finishStorageWiggleSignal) {
		while (true) {
			auto res = co_await race(stopSignal->onChange(), finishStorageWiggleSignal);
			if (res.index() == 1) {
				// delay to avoid delete and update ServerList too frequently, which could result busy loop or over
				// utilize the disk of other active SS
				co_await perpetualStorageWiggleRest(teamCollection);
				co_await updateNextWigglingStorageID(teamCollection);
			}
			if (stopSignal->get()) {
				break;
			}
		}
	}

	static Future<Void> clusterHealthCheckForPerpetualWiggle(DDTeamCollection* self, int* extraTeamCount) {
		int pausePenalty = 1;
		while (true) {
			Promise<int> countp;
			self->getUnhealthyRelocationCount.send(countp);
			int count = co_await countp.getFuture();
			// pause wiggle when
			// a. DDQueue is busy with unhealthy relocation request
			// b. healthy teams are not enough
			// c. the overall disk space is not enough
			if (count >= SERVER_KNOBS->DD_STORAGE_WIGGLE_PAUSE_THRESHOLD || self->healthyTeamCount <= *extraTeamCount ||
			    self->bestTeamKeepStuckCount > SERVER_KNOBS->DD_STORAGE_WIGGLE_STUCK_THRESHOLD) {
				// if we pause wiggle not because the reason a, increase extraTeamCount. This helps avoid oscillation
				// between pause and non-pause status.
				if ((self->healthyTeamCount <= *extraTeamCount ||
				     self->bestTeamKeepStuckCount > SERVER_KNOBS->DD_STORAGE_WIGGLE_PAUSE_THRESHOLD) &&
				    !self->pauseWiggle->get()) {
					*extraTeamCount = std::min(*extraTeamCount + pausePenalty, (int)self->teams.size());
					pausePenalty = std::min(pausePenalty * 2, (int)self->teams.size());
				}
				self->pauseWiggle->set(true);
				TraceEvent("PerpetualWigglePausedDueToClusterHealth")
				    .detail("UnhealthyRelocation", count)
				    .detail("HealthyTeamCount", self->healthyTeamCount)
				    .detail("BestTeamStuckCount", self->bestTeamKeepStuckCount)
				    .detail("PausePenalty", pausePenalty)
				    .detail("Primary", self->primary);
			} else {
				self->pauseWiggle->set(false);
			}
			co_await delay(SERVER_KNOBS->CHECK_TEAM_DELAY, TaskPriority::DataDistributionLow);
		}
	}

	static Future<Void> perpetualStorageWiggler(DDTeamCollection* self,
	                                            AsyncVar<bool>* stopSignal,
	                                            PromiseStream<Void> finishStorageWiggleSignal) {
		StorageWiggleData wiggleState;
		KeyBackedObjectMap<UID, StorageWiggleValue, decltype(IncludeVersion())> metadataMap =
		    wiggleState.wigglingStorageServer(PrimaryRegion(self->primary));

		Future<StorageWiggleValue> nextFuture = Never();
		Future<Void> moveFinishFuture = Never();
		int extraTeamCount = 0;
		Future<Void> ddQueueCheck = clusterHealthCheckForPerpetualWiggle(self, &extraTeamCount);
		FutureStream<StorageWiggleValue> nextStream = self->nextWiggleInfo.getFuture();

		co_await readStorageWiggleMap(self);

		if (!self->wigglingId.present()) {
			// skip to the next valid ID
			nextFuture = waitAndForward(nextStream);
			finishStorageWiggleSignal.send(Void());
		}

		while (true) {
			Future<Void> pauseChanged = self->pauseWiggle->onChange();
			Future<Void> stopChanged = stopSignal->onChange();
			if (self->wigglingId.present()) {
				UID id = self->wigglingId.get();
				if (self->pauseWiggle->get()) {
					CODE_PROBE(true, "paused because cluster is unhealthy");
					moveFinishFuture = Never();
					self->includeStorageServersForWiggle();
					self->storageWiggler->setWiggleState(StorageWiggler::PAUSE);
					TraceEvent(self->configuration.storageMigrationType == StorageMigrationType::AGGRESSIVE ? SevInfo
					                                                                                        : SevWarn,
					           "PerpetualStorageWigglePause",
					           self->distributorId)
					    .detail("Primary", self->primary)
					    .detail("ServerId", id)
					    .detail("BestTeamKeepStuckCount", self->bestTeamKeepStuckCount)
					    .detail("ExtraHealthyTeamCount", extraTeamCount)
					    .detail("HealthyTeamCount", self->healthyTeamCount);
				} else {
					auto res = co_await race(self->waitUntilHealthy(), pauseChanged);
					if (res.index() == 1) {
						continue;
					}
					CODE_PROBE(true, "start wiggling");
					co_await self->storageWiggler->startWiggle();
					moveFinishFuture = self->excludeStorageServersForWiggle(id);
					self->storageWiggler->setWiggleState(StorageWiggler::RUN);
					TraceEvent("PerpetualStorageWiggleStart", self->distributorId)
					    .detail("Primary", self->primary)
					    .detail("ServerId", id)
					    .detail("ExtraHealthyTeamCount", extraTeamCount)
					    .detail("HealthyTeamCount", self->healthyTeamCount);
				}
			}

			// Do not start the signal wait if a higher-priority branch is already ready.
			auto res = co_await race(nextFuture,
			                         moveFinishFuture,
			                         nextFuture.isReady() || moveFinishFuture.isReady()
			                             ? Future<Void>(Never())
			                             : ddQueueCheck || pauseChanged || stopChanged);
			if (res.index() == 0) {
				StorageWiggleValue value = std::get<0>(res);
				ASSERT(!self->wigglingId.present()); // the previous wiggle must be finished
				nextFuture = Never();
				self->wigglingId = value.id;
				// random delay
				co_await delayJittered(5.0, TaskPriority::DataDistributionLow);
			} else if (res.index() == 1) {
				ASSERT(self->wigglingId.present());
				self->waitUntilRecruited.set(true);
				self->restartTeamBuilder.trigger();

				moveFinishFuture = Never();
				self->includeStorageServersForWiggle();
				TraceEvent("PerpetualStorageWiggleFinish", self->distributorId)
				    .detail("Primary", self->primary)
				    .detail("ServerId", self->wigglingId.get());

				co_await (self->eraseStorageWiggleMap(&metadataMap, self->wigglingId.get()) &&
				          self->storageWiggler->finishWiggle());
				self->wigglingId.reset();
				nextFuture = waitAndForward(nextStream);
				finishStorageWiggleSignal.send(Void());
				extraTeamCount = std::max(0, extraTeamCount - 1);
			}

			if (stopSignal->get()) {
				break;
			}
		}

		if (self->wigglingId.present()) {
			self->includeStorageServersForWiggle();
			TraceEvent("PerpetualStorageWiggleExitingPause", self->distributorId)
			    .detail("Primary", self->primary)
			    .detail("ServerId", self->wigglingId.get());
			self->wigglingId.reset();
		}
	}

	// This coroutine sets a watch to monitor the value change of `perpetualStorageWiggleKey` which is controlled by
	// command `configure perpetual_storage_wiggle=$value` if the value is 1, this actor start 2 actors,
	// `perpetualStorageWiggleIterator` and `perpetualStorageWiggler`. Otherwise, it sends stop signal to them.
	static Future<Void> monitorPerpetualStorageWiggle(DDTeamCollection* self) {
		auto* counters = perpetualStorageWigglerCounters();
		int speed = 0;
		PromiseStream<Void> finishStorageWiggleSignal;
		SignalableActorCollection collection;
		self->pauseWiggle = makeReference<AsyncVar<bool>>(true);
		ASSERT(self->storageWiggler->isStopped());

		while (true) {
			ReadYourWritesTransaction tr(self->dbContext());
			while (true) {
				counters->started->increment(1);
				Error err;
				try {
					tr.setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
					Optional<Standalone<StringRef>> value = co_await tr.get(perpetualStorageWiggleKey);

					if (value.present()) {
						speed = std::stoi(value.get().toString());
					}
					Future<Void> watchFuture = tr.watch(perpetualStorageWiggleKey);
					co_await tr.commit();
					counters->committed->increment(1);

					ASSERT(speed == 1 || speed == 0);
					if (speed == 1 && self->storageWiggler->isStopped()) { // avoid duplicated start
						self->storageWiggler->setStopSignal(false);
						co_await self->storageWiggler->restoreStats();
						collection.add(self->perpetualStorageWiggleIterator(self->storageWiggler->stopWiggleSignal,
						                                                    finishStorageWiggleSignal.getFuture()));
						collection.add(self->perpetualStorageWiggler(self->storageWiggler->stopWiggleSignal,
						                                             finishStorageWiggleSignal));
						TraceEvent("PerpetualStorageWiggleOpen", self->distributorId).detail("Primary", self->primary);
					} else if (speed == 0) {
						if (!self->storageWiggler->isStopped()) {
							self->storageWiggler->setStopSignal(true);
							co_await collection.signalAndReset();
							self->pauseWiggle->set(true);
						}
						co_await self->storageWiggler->resetStats();
						TraceEvent("PerpetualStorageWiggleClose", self->distributorId).detail("Primary", self->primary);
					}
					co_await watchFuture;
					break;
				} catch (Error& e) {
					counters->aborted->increment(1);
					err = e;
				}
				co_await tr.onError(err);
			}
		}
	}

	// Persists the version at which the current maintenance mode was started, so that a DD
	// recruited mid-maintenance (see getOrRecordMaintenanceStart) can recover the true start.
	static Version recordNewMaintenanceStart(ReadYourWritesTransaction* tr) {
		Version version = tr->getReadVersion().get();
		BinaryWriter bw(Unversioned());
		bw << version;
		tr->set(healthyZoneStartVersionKey, bw.toValue());
		return version;
	}

	// Adopts the start version persisted by whichever DD instance first observed the current
	// maintenance mode, for the case where this DD was (re)recruited while the maintenance was active.
	// Falls back to recording a fresh start now if the key was never written.
	static Future<Version> getOrRecordMaintenanceStart(ReadYourWritesTransaction* tr) {
		Optional<Value> startVal = co_await tr->get(healthyZoneStartVersionKey);
		if (startVal.present()) {
			co_return BinaryReader::fromStringRef<Version>(startVal.get(), Unversioned());
		}
		co_return recordNewMaintenanceStart(tr);
	}

	// -1.0 if the start version was never established (should only happen if this DD instance
	// raced a commit failure with a window's start/end); otherwise the elapsed window duration.
	static double maintenanceDurationSeconds(ReadYourWritesTransaction* tr, Version startVersion) {
		if (startVersion == invalidVersion) {
			return -1.0;
		}
		return (tr->getReadVersion().get() - startVersion) / (double)SERVER_KNOBS->VERSIONS_PER_SECOND;
	}

	static Future<Void> waitHealthyZoneChange(DDTeamCollection* self) {
		auto* counters = waitHealthyZoneChangeCounters();
		ReadYourWritesTransaction tr(self->dbContext());
		// maintenanceStartVersion tracks the version at which the current maintenance/disable-DD
		// window began, durably persisted via healthyZoneStartVersionKey, so that
		// MaintenanceZoneEnd*/DataDistributionDisabledForStorageServerFailuresEnd can report an
		// accurate Duration even if this DD instance was recruited mid-window.
		Version maintenanceStartVersion = invalidVersion;
		while (true) {
			counters->started->increment(1);
			Error err;
			bool hasErr = false;
			try {
				tr.setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
				tr.setOption(FDBTransactionOptions::LOCK_AWARE);
				Optional<Value> val = co_await tr.get(healthyZoneKey);
				Future<Void> healthyZoneTimeout = Never();
				if (val.present()) {
					auto p = decodeHealthyZoneValue(val.get());
					if (p.first == ignoreSSFailuresZoneString) {
						// healthyZone is now overloaded for DD disabling purpose, which does not timeout
						if (self->healthyZone.get() != p.first) {
							TraceEvent("DataDistributionDisabledForStorageServerFailuresStart", self->distributorId)
							    .log();
							maintenanceStartVersion = recordNewMaintenanceStart(&tr);
						} else if (maintenanceStartVersion == invalidVersion) {
							maintenanceStartVersion = co_await getOrRecordMaintenanceStart(&tr);
						}
						healthyZoneTimeout = Never();
						self->healthyZone.set(p.first);
					} else if (p.second > tr.getReadVersion().get()) {
						double timeoutSeconds =
						    (p.second - tr.getReadVersion().get()) / (double)SERVER_KNOBS->VERSIONS_PER_SECOND;
						healthyZoneTimeout = delay(timeoutSeconds, TaskPriority::DataDistribution);
						if (self->healthyZone.get() != p.first) {
							TraceEvent("MaintenanceZoneStart", self->distributorId)
							    .detail("ZoneID", printable(p.first))
							    .detail("EndVersion", p.second)
							    .detail("Duration", timeoutSeconds);
							self->healthyZone.set(p.first);
							maintenanceStartVersion = recordNewMaintenanceStart(&tr);
						} else if (maintenanceStartVersion == invalidVersion) {
							maintenanceStartVersion = co_await getOrRecordMaintenanceStart(&tr);
						}
					} else if (self->healthyZone.get().present()) {
						// maintenance hits timeout
						TraceEvent("MaintenanceZoneEndTimeout", self->distributorId)
						    .detail("Duration", maintenanceDurationSeconds(&tr, maintenanceStartVersion));
						self->healthyZone.set(Optional<Key>());
						tr.clear(healthyZoneStartVersionKey);
						maintenanceStartVersion = invalidVersion;
					}
				} else if (self->healthyZone.get().present()) {
					// `healthyZone` has been cleared
					double duration = maintenanceDurationSeconds(&tr, maintenanceStartVersion);
					if (self->healthyZone.get().get() == ignoreSSFailuresZoneString) {
						TraceEvent("DataDistributionDisabledForStorageServerFailuresEnd", self->distributorId)
						    .detail("Duration", duration);
					} else {
						TraceEvent("MaintenanceZoneEndManualClear", self->distributorId).detail("Duration", duration);
					}
					self->healthyZone.set(Optional<Key>());
					tr.clear(healthyZoneStartVersionKey);
					maintenanceStartVersion = invalidVersion;
				}

				Future<Void> watchFuture = tr.watch(healthyZoneKey);
				co_await tr.commit();
				counters->committed->increment(1);
				co_await (watchFuture || healthyZoneTimeout);
				tr.reset();
			} catch (Error& e) {
				counters->aborted->increment(1);
				err = e;
				hasErr = true;
			}
			if (hasErr) {
				co_await tr.onError(err);
			}
		}
	}

	static Future<Void> monitorStorageServerRecruitment(DDTeamCollection* self) {
		bool recruiting = false;
		bool lastIsTss = false;
		TraceEvent("StorageServerRecruitment", self->distributorId)
		    .detail("State", "Idle")
		    .detail("Primary", self->primary)
		    .trackLatest(self->storageServerRecruitmentEventHolder->trackingKey);
		while (true) {
			if (!recruiting) {
				while (self->recruitingStream.get() == 0) {
					co_await self->recruitingStream.onChange();
				}
				TraceEvent("StorageServerRecruitment", self->distributorId)
				    .detail("State", "Recruiting")
				    .detail("IsTSS", self->isTssRecruiting ? "True" : "False")
				    .detail("Primary", self->primary)
				    .trackLatest(self->storageServerRecruitmentEventHolder->trackingKey);
				recruiting = true;
				lastIsTss = self->isTssRecruiting;
			} else {
				while (true) {
					auto res =
					    co_await race(self->recruitingStream.onChange(),
					                  self->recruitingStream.get() == 0
					                      ? delay(SERVER_KNOBS->RECRUITMENT_IDLE_DELAY, TaskPriority::DataDistribution)
					                      : Future<Void>(Never()));
					if (res.index() == 0) {
						if (lastIsTss != self->isTssRecruiting) {
							TraceEvent("StorageServerRecruitment", self->distributorId)
							    .detail("State", "Recruiting")
							    .detail("Primary", self->primary)
							    .detail("IsTSS", self->isTssRecruiting ? "True" : "False")
							    .trackLatest(self->storageServerRecruitmentEventHolder->trackingKey);
							lastIsTss = self->isTssRecruiting;
						}
					} else {
						break;
					}
				}
				TraceEvent("StorageServerRecruitment", self->distributorId)
				    .detail("State", "Idle")
				    .detail("Primary", self->primary)
				    .trackLatest(self->storageServerRecruitmentEventHolder->trackingKey);
				recruiting = false;
			}
		}
	}

	static Future<Void> initializeStorage(DDTeamCollection* self,
	                                      RecruitStorageReply candidateWorker,
	                                      const DDEnabledState* ddEnabledState,
	                                      bool recruitTss,
	                                      Reference<TSSPairState> tssState) {
		// SOMEDAY: Cluster controller waits for availability, retry quickly if a server's Locality changes
		self->recruitingStream.set(self->recruitingStream.get() + 1);
		bool countedAsRecruiting = true;

		const NetworkAddress& netAddr = candidateWorker.worker.stableAddress();
		AddressExclusion workerAddr(netAddr.ip, netAddr.port);
		if (self->numExistingSSOnAddr(workerAddr) <= 2 &&
		    self->recruitingLocalities.find(candidateWorker.worker.stableAddress()) ==
		        self->recruitingLocalities.end()) {
			// Only allow at most 2 storage servers on an address, because
			// too many storage server on the same address (i.e., process) can cause OOM.
			// Ask the candidateWorker to initialize a SS only if the worker does not have a pending request
			UID interfaceId = deterministicRandom()->randomUniqueID();

			// insert recruiting localities BEFORE actor waits, to ensure we don't send many recruitment requests to the
			// same storage
			self->recruitingIds.insert(interfaceId);
			self->recruitingLocalities.insert(candidateWorker.worker.stableAddress());

			InitializeStorageRequest isr{};
			isr.storeType = recruitTss ? self->configuration.testingStorageServerStoreType
			                           : self->configuration.storageServerStoreType;

			// Check if perpetual storage wiggle is enabled and perpetualStoreType is set. If so, we use
			// perpetualStoreType for all new SSes that match perpetualStorageWiggleLocality.
			// Note that this only applies to regular storage servers, not TSS.
			if (!recruitTss && self->configuration.storageMigrationType == StorageMigrationType::GRADUAL &&
			    self->configuration.perpetualStoreType.isValid()) {
				if (self->configuration.perpetualStorageWiggleLocality == "0") {
					isr.storeType = self->configuration.perpetualStoreType;
				} else {
					std::vector<std::pair<Optional<Value>, Optional<Value>>> localityKeyValues =
					    ParsePerpetualStorageWiggleLocality(self->configuration.perpetualStorageWiggleLocality);
					if (localityMatchInList(localityKeyValues, candidateWorker.worker.locality)) {
						isr.storeType = self->configuration.perpetualStoreType;
					}
				}
			}
			isr.seedTag = invalidTag;
			isr.reqId = deterministicRandom()->randomUniqueID();
			isr.interfaceId = interfaceId;

			// if tss, wait for pair ss to finish and add its id to isr. If pair fails, don't recruit tss
			bool doRecruit = true;
			if (recruitTss) {
				TraceEvent("TSS_Recruit", self->distributorId)
				    .detail("ReqID", isr.reqId)
				    .detail("TSSID", interfaceId)
				    .detail("Stage", "TSSWaitingPair")
				    .detail("TSSAddr", candidateWorker.worker.address())
				    .detail("TSSLocality", candidateWorker.worker.locality.toString())
				    .detail("Primary", self->primary);

				Optional<std::pair<UID, Version>> ssPairInfoResult = co_await tssState->waitOnSS();
				if (ssPairInfoResult.present()) {
					isr.tssPairIDAndVersion = ssPairInfoResult.get();

					TraceEvent("TSS_Recruit", self->distributorId)
					    .detail("ReqID", isr.reqId)
					    .detail("SSID", ssPairInfoResult.get().first)
					    .detail("TSSID", interfaceId)
					    .detail("Stage", "TSSGotPair")
					    .detail("TSSAddr", candidateWorker.worker.address())
					    .detail("SSVersion", ssPairInfoResult.get().second)
					    .detail("TSSLocality", candidateWorker.worker.locality.toString())
					    .detail("Primary", self->primary);
				} else {
					doRecruit = false;

					TraceEvent(SevWarnAlways, "TSS_RecruitError", self->distributorId)
					    .detail("ReqID", isr.reqId)
					    .detail("TSSID", interfaceId)
					    .detail("Reason", "TSS failed to get SS pair for some reason")
					    .detail("TSSAddr", candidateWorker.worker.address())
					    .detail("TSSLocality", candidateWorker.worker.locality.toString())
					    .detail("Primary", self->primary);
				}
			}

			TraceEvent("DDRecruiting")
			    .detail("ReqID", isr.reqId)
			    .detail("Primary", self->primary)
			    .detail("State", "Sending request to worker")
			    .detail("WorkerID", candidateWorker.worker.id())
			    .detail("WorkerLocality", candidateWorker.worker.locality.toString())
			    .detail("Interf", interfaceId)
			    .detail("Addr", candidateWorker.worker.address())
			    .detail("TSS", recruitTss ? "true" : "false")
			    .detail("RecruitingStream", self->recruitingStream.get())
			    .detail("StoreType", isr.storeType);

			Future<ErrorOr<InitializeStorageReply>> fRecruit =
			    doRecruit
			        ? candidateWorker.worker.storage.tryGetReply(isr, TaskPriority::DataDistribution)
			        : Future<ErrorOr<InitializeStorageReply>>(ErrorOr<InitializeStorageReply>(recruitment_failed()));

			ErrorOr<InitializeStorageReply> newServer = co_await fRecruit;

			if (doRecruit && newServer.isError()) {
				TraceEvent(SevWarn, "DDRecruitmentError").error(newServer.getError());
				if (!newServer.isError(error_code_recruitment_failed) &&
				    !newServer.isError(error_code_request_maybe_delivered)) {
					tssState->markComplete();
					throw newServer.getError();
				}
				// A recruitment_failed reply is definitive that this request will not later deliver a successful
				// reply, so do not report the cooldown as active recruitment. Unlike request_maybe_delivered,
				// it is safe to release the ID: if startup reached serverList before failing, waitServerListChange
				// must be able to discover that entry while the worker locality remains excluded during the retry
				// delay.
				if (newServer.isError(error_code_recruitment_failed)) {
					self->recruitingIds.erase(interfaceId);
					self->recruitingStream.set(self->recruitingStream.get() - 1);
					countedAsRecruiting = false;
				}
				co_await delay(SERVER_KNOBS->STORAGE_RECRUITMENT_DELAY, TaskPriority::DataDistribution);
			}

			if (!recruitTss && newServer.present() &&
			    tssState->ssRecruitSuccess(std::pair(interfaceId, newServer.get().addedVersion))) {
				// SS has a tss pair. send it this id, but try to wait for add server until tss is recruited

				TraceEvent("TSS_Recruit", self->distributorId)
				    .detail("ReqID", isr.reqId)
				    .detail("SSID", interfaceId)
				    .detail("Stage", "SSSignaling")
				    .detail("SSAddr", candidateWorker.worker.address())
				    .detail("SSLocality", candidateWorker.worker.locality.toString())
				    .detail("Primary", self->primary);

				// wait for timeout, but eventually move on if no TSS pair recruited
				Optional<bool> tssSuccessful =
				    co_await timeout(tssState->waitOnTSS(), SERVER_KNOBS->TSS_RECRUITMENT_TIMEOUT);

				if (tssSuccessful.present() && tssSuccessful.get()) {
					TraceEvent("TSS_Recruit", self->distributorId)
					    .detail("ReqID", isr.reqId)
					    .detail("SSID", interfaceId)
					    .detail("Stage", "SSGotPair")
					    .detail("SSAddr", candidateWorker.worker.address())
					    .detail("SSLocality", candidateWorker.worker.locality.toString())
					    .detail("Primary", self->primary);
				} else {
					TraceEvent(SevWarn, "TSS_RecruitError", self->distributorId)
					    .detail("ReqID", isr.reqId)
					    .detail("SSID", interfaceId)
					    .detail("Reason",
					            tssSuccessful.present() ? "TSS recruitment failed for some reason"
					                                    : "TSS recruitment timed out")
					    .detail("SSAddr", candidateWorker.worker.address())
					    .detail("SSLocality", candidateWorker.worker.locality.toString())
					    .detail("Primary", self->primary);
				}
			}

			self->recruitingIds.erase(interfaceId);
			self->recruitingLocalities.erase(candidateWorker.worker.stableAddress());

			TraceEvent("DDRecruiting")
			    .detail("ReqID", isr.reqId)
			    .detail("Primary", self->primary)
			    .detail("State", "Finished request")
			    .detail("WorkerID", candidateWorker.worker.id())
			    .detail("WorkerLocality", candidateWorker.worker.locality.toString())
			    .detail("Interf", interfaceId)
			    .detail("Addr", candidateWorker.worker.address())
			    .detail("RecruitingStream", self->recruitingStream.get())
			    .detail("TSS", recruitTss ? "true" : "false")
			    .detail("StoreType", isr.storeType);

			if (newServer.present()) {
				UID id = newServer.get().interf.id();
				if (!self->server_and_tss_info.contains(id)) {
					if (!recruitTss || tssState->tssRecruitSuccess()) {
						self->addServer(newServer.get().interf,
						                candidateWorker.processClass,
						                self->serverTrackerErrorOut,
						                newServer.get().addedVersion,
						                *ddEnabledState);
						TraceEvent("DDRecruiting")
						    .detail("ReqID", isr.reqId)
						    .detail("Primary", self->primary)
						    .detail("State", "Add new SS to DD")
						    .detail("WorkerID", candidateWorker.worker.id())
						    .detail("WorkerLocality", candidateWorker.worker.locality.toString())
						    .detail("Interf", interfaceId)
						    .detail("Addr", candidateWorker.worker.address())
						    .detail("RecruitingStream", self->recruitingStream.get())
						    .detail("TSS", recruitTss ? "true" : "false")
						    .detail("StoreType", isr.storeType);
						self->waitUntilRecruited.set(false);
						// signal all done after adding tss to tracking info
						tssState->markComplete();
					}
				} else {
					TraceEvent(SevWarn, "DDRecruitmentError")
					    .detail("ReqID", isr.reqId)
					    .detail("Reason", "Server ID already recruited")
					    .detail("ServerID", id)
					    .detail("Primary", self->primary);
				}
			}
		}

		// SS and/or TSS recruitment failed at this point, update tssState
		if (recruitTss && tssState->tssRecruitFailed()) {
			tssState->markComplete();
			CODE_PROBE(true, "TSS recruitment failed for some reason");
		}
		if (!recruitTss && tssState->ssRecruitFailed()) {
			CODE_PROBE(true, "SS with pair TSS recruitment failed for some reason");
		}

		if (countedAsRecruiting) {
			self->recruitingStream.set(self->recruitingStream.get() - 1);
		}
		self->restartRecruiting.trigger();
	}

	static Future<Void> storageRecruiter(DDTeamCollection* self,
	                                     Reference<IAsyncListener<RequestStream<RecruitStorageRequest>>> recruitStorage,
	                                     DDEnabledState const* ddEnabledState) {
		Future<RecruitStorageReply> fCandidateWorker;
		RecruitStorageRequest lastRequest;

		// tss-specific recruitment state
		int32_t tssToRecruit = 0;
		int inProgressTSSCount = 0;
		PromiseStream<Future<Void>> addTSSInProgress;
		Future<Void> inProgressTSS =
		    actorCollection(addTSSInProgress.getFuture(), &inProgressTSSCount, nullptr, nullptr, nullptr);
		auto tssState = makeReference<TSSPairState>();
		Future<Void> checkTss = self->initialFailureReactionDelay;
		bool pendingTSSCheck = false;

		TraceEvent(SevDebug, "TSS_RecruitUpdated", self->distributorId).detail("Count", tssToRecruit);

		while (true) {
			try {
				int32_t targetTSSInDC = self->getTargetTSSInDC();
				int newTssToRecruit = targetTSSInDC - self->tss_info_by_pair.size() - inProgressTSSCount;
				// FIXME: Should log this if the recruit count stays the same but the other numbers update?
				if (newTssToRecruit != tssToRecruit) {
					TraceEvent("TSS_RecruitUpdated", self->distributorId)
					    .detail("Desired", targetTSSInDC)
					    .detail("Existing", self->tss_info_by_pair.size())
					    .detail("InProgress", inProgressTSSCount)
					    .detail("NotStarted", newTssToRecruit)
					    .detail("Primary", self->primary);
					tssToRecruit = newTssToRecruit;

					// if we need to get rid of some TSS processes, signal to either cancel recruitment or kill existing
					// TSS processes
					if (!pendingTSSCheck && (tssToRecruit < 0 || self->zeroHealthyTeams->get()) &&
					    (self->isTssRecruiting || (self->zeroHealthyTeams->get() && !self->tss_info_by_pair.empty()))) {
						checkTss = self->initialFailureReactionDelay;
					}
				}
				std::map<AddressExclusion, int> numSSPerAddr;
				bool hasHealthyTeam = (self->healthyTeamCount != 0);
				{
					std::map<AddressExclusion, int> numSSIgnoredPerAddr;
					RecruitStorageRequest rsr;
					std::set<AddressExclusion> exclusions;
					// Exclude existing servers running SS from being recruited again.
					for (auto s = self->server_and_tss_info.begin(); s != self->server_and_tss_info.end(); ++s) {
						auto serverStatus = self->server_status.get(s->second->getLastKnownInterface().id());
						auto addr = s->second->getLastKnownInterface().stableAddress();
						AddressExclusion addrExcl(addr.ip, addr.port);
						if (serverStatus.excludeOnRecruit()) {
							TraceEvent(SevDebug, "DDRecruitExcl1")
							    .detail("Primary", self->primary)
							    .detail("Excluding", s->second->getLastKnownInterface().address());
							exclusions.insert(addrExcl);
							numSSPerAddr[addrExcl]++; // increase from 0
						} else {
							numSSIgnoredPerAddr[addrExcl]++;
						}
					}
					for (auto addr : self->recruitingLocalities) {
						exclusions.insert(AddressExclusion(addr.ip, addr.port));
					}

					auto excl = self->excludedServers.getKeys();
					for (const auto& s : excl) {
						if (self->excludedServers.get(s) != DDTeamCollection::Status::NONE) {
							TraceEvent(SevDebug, "DDRecruitExcl2")
							    .detail("Primary", self->primary)
							    .detail("Excluding", s.toString());
							exclusions.insert(s);
						}
					}

					// Exclude workers that have invalid locality
					for (auto& addr : self->invalidLocalityAddr) {
						TraceEvent(SevDebug, "DDRecruitExclInvalidAddr").detail("Excluding", addr.toString());
						exclusions.insert(addr);
					}

					for (auto& it : numSSIgnoredPerAddr) {
						if (it.second > 2) {
							// In this case, we know initialize storage will skip recruiting this host due to too many
							// storages already on the process. Exclude it from the request to the CC to try to find a
							// better fit, especially in the critical recruitment case. This is temporary while storages
							// are in this state. Either these failed storages will eventually have data moved away,
							// which will trigger restartRecruiting again, or the host will become healthy again, in
							// which case we won't need to recruit on it and it would be counted with Excl1.
							exclusions.insert(it.first);
							TraceEvent(SevDebug, "DDRecruitExcl3")
							    .detail("Primary", self->primary)
							    .detail("Excluding", it.first.toString())
							    .detail("IgnoredCount", it.second);
						}
					}

					rsr.criticalRecruitment = !hasHealthyTeam;
					for (auto it : exclusions) {
						rsr.excludeAddresses.push_back(it);
					}

					rsr.includeDCs = self->includedDCs;

					TraceEvent(rsr.criticalRecruitment ? SevWarn : SevInfo, "DDRecruiting")
					    .detail("Primary", self->primary)
					    .detail("State", "Sending request to CC")
					    .detail("Exclusions", rsr.excludeAddresses.size())
					    .detail("Critical", rsr.criticalRecruitment)
					    .detail("IncludedDCsSize", rsr.includeDCs.size());

					if (rsr.criticalRecruitment) {
						TraceEvent(SevWarn, "DDRecruitingEmergency", self->distributorId)
						    .detail("Primary", self->primary);
					}

					if (!fCandidateWorker.isValid() || fCandidateWorker.isReady() ||
					    rsr.excludeAddresses != lastRequest.excludeAddresses ||
					    rsr.criticalRecruitment != lastRequest.criticalRecruitment) {
						lastRequest = rsr;
						fCandidateWorker =
						    brokenPromiseToNever(recruitStorage->get().getReply(rsr, TaskPriority::DataDistribution));
					}
				}

				{
					auto res = co_await race(fCandidateWorker,
					                         recruitStorage->onChange(),
					                         self->zeroHealthyTeams->onChange(),
					                         checkTss,
					                         self->restartRecruiting.onTrigger());
					if (res.index() == 0) {
						RecruitStorageReply candidateWorker = std::get<0>(std::move(res));
						// Note that this call may be blocked in CC when there are no more storage process matching
						// the criteria in RecruitStorageRequest.
						AddressExclusion candidateSSAddr(candidateWorker.worker.stableAddress().ip,
						                                 candidateWorker.worker.stableAddress().port);
						int numExistingSS = numSSPerAddr[candidateSSAddr];
						if (numExistingSS >= 2) {
							TraceEvent(SevWarnAlways, "StorageRecruiterTooManySSOnSameAddr", self->distributorId)
							    .detail("Primary", self->primary)
							    .detail("Addr", candidateSSAddr.toString())
							    .detail("NumExistingSS", numExistingSS);
						}

						if (hasHealthyTeam && !tssState->isActive() && tssToRecruit > 0) {
							TraceEvent("TSS_Recruit", self->distributorId)
							    .detail("Stage", "HoldTSS")
							    .detail("Addr", candidateSSAddr.toString())
							    .detail("Locality", candidateWorker.worker.locality.toString())
							    .detail("Primary", self->primary);

							CODE_PROBE(true, "Starting TSS recruitment");
							self->isTssRecruiting = true;
							tssState = makeReference<TSSPairState>(candidateWorker.worker.locality);

							addTSSInProgress.send(tssState->waitComplete());
							self->addActor.send(
							    initializeStorage(self, candidateWorker, ddEnabledState, true, tssState));
							checkTss = self->initialFailureReactionDelay;
						} else {
							if (tssState->isActive() && tssState->inDataZone(candidateWorker.worker.locality)) {
								CODE_PROBE(true, "TSS recruits pair in same dc/datahall");
								self->isTssRecruiting = false;
								TraceEvent("TSS_Recruit", self->distributorId)
								    .detail("Stage", "PairSS")
								    .detail("Addr", candidateSSAddr.toString())
								    .detail("Locality", candidateWorker.worker.locality.toString())
								    .detail("Primary", self->primary);
								self->addActor.send(
								    initializeStorage(self, candidateWorker, ddEnabledState, false, tssState));
								// successfully started recruitment of pair, reset tss recruitment state
								tssState = makeReference<TSSPairState>();
							} else {
								CODE_PROBE(
								    tssState->isActive(),
								    "TSS recruitment skipped potential pair because it's in a different dc/datahall");
								self->addActor.send(initializeStorage(
								    self, candidateWorker, ddEnabledState, false, makeReference<TSSPairState>()));
							}
						}
					} else if (res.index() == 1) {
						fCandidateWorker = Future<RecruitStorageReply>();
					} else if (res.index() == 2) {
						if (!pendingTSSCheck && self->zeroHealthyTeams->get() &&
						    (self->isTssRecruiting || !self->tss_info_by_pair.empty())) {
							checkTss = self->initialFailureReactionDelay;
						}
					} else if (res.index() == 3) {
						bool cancelTss = self->isTssRecruiting && (tssToRecruit < 0 || self->zeroHealthyTeams->get());
						// Can't kill more tss' than we have. Kill 1 if zero healthy teams, otherwise kill enough to get
						// back to the desired amount
						int tssToKill = std::min((int)self->tss_info_by_pair.size(),
						                         std::max(-tssToRecruit, self->zeroHealthyTeams->get() ? 1 : 0));
						if (cancelTss) {
							CODE_PROBE(tssToRecruit < 0, "tss recruitment cancelled due to too many TSS");
							CODE_PROBE(self->zeroHealthyTeams->get(),
							           "tss recruitment cancelled due zero healthy teams");

							TraceEvent(SevWarn, "TSS_RecruitCancelled", self->distributorId)
							    .detail("Primary", self->primary)
							    .detail("Reason", tssToRecruit <= 0 ? "TooMany" : "ZeroHealthyTeams");
							tssState->cancel();
							tssState = makeReference<TSSPairState>();
							self->isTssRecruiting = false;

							pendingTSSCheck = true;
							checkTss = delay(SERVER_KNOBS->TSS_DD_CHECK_INTERVAL);
						} else if (tssToKill > 0) {
							auto itr = self->tss_info_by_pair.begin();
							for (int i = 0; i < tssToKill; i++, itr++) {
								UID tssId = itr->second->getId();
								StorageServerInterface tssi = itr->second->getLastKnownInterface();

								if (self->shouldHandleServer(tssi) && self->server_and_tss_info.contains(tssId)) {
									Promise<Void> killPromise = itr->second->killTss;
									if (killPromise.canBeSet()) {
										CODE_PROBE(tssToRecruit < 0, "Killing TSS due to too many TSS");
										CODE_PROBE(self->zeroHealthyTeams->get(), "Killing TSS due zero healthy teams");
										TraceEvent(SevWarn, "TSS_DDKill", self->distributorId)
										    .detail("Primary", self->primary)
										    .detail("TSSID", tssId)
										    .detail("Reason",
										            self->zeroHealthyTeams->get() ? "ZeroHealthyTeams" : "TooMany");
										Promise<Void> shutdown = self->shutdown;
										killPromise.send(Void());
										if (!shutdown.canBeSet()) {
											co_return; // "self" got destroyed, so return.
										}
									}
								}
							}
							// If we're killing a TSS because of zero healthy teams, wait a bit to give the replacing SS
							// a change to join teams and stuff before killing another TSS
							pendingTSSCheck = true;
							checkTss = delay(SERVER_KNOBS->TSS_DD_CHECK_INTERVAL);
						} else if (self->isTssRecruiting) {
							// check again later in case we need to cancel recruitment
							pendingTSSCheck = true;
							checkTss = delay(SERVER_KNOBS->TSS_DD_CHECK_INTERVAL);
							// FIXME: better way to do this than timer?
						} else {
							pendingTSSCheck = false;
							if (!self->zeroHealthyTeams->get()) {
								checkTss = Never();
							} else {
								checkTss = delay(SERVER_KNOBS->TSS_DD_CHECK_INTERVAL);
							}
						}
					}
				}
				co_await delay(FLOW_KNOBS->PREVENT_FAST_SPIN_DELAY, TaskPriority::DataDistribution);
			} catch (Error& e) {
				if (e.code() != error_code_timed_out) {
					throw;
				}
				CODE_PROBE(true, "Storage recruitment timed out");
			}
		}
	}

	static Future<Void> updateReplicasKey(DDTeamCollection* self, Optional<Key> dcId) {
		std::vector<Future<Void>> serverUpdates;
		serverUpdates.reserve(self->server_info.size());

		for (auto& it : self->server_info) {
			serverUpdates.push_back(it.second->updated.getFuture());
		}

		co_await (self->initialFailureReactionDelay && waitForAll(serverUpdates));
		co_await self->waitUntilHealthy();
		TraceEvent("DDUpdatingReplicas", self->distributorId)
		    .detail("Primary", self->primary)
		    .detail("DcId", dcId)
		    .detail("Replicas", self->configuration.storageTeamSize);

		int oldReplicas = co_await self->db->tryUpdateReplicasKeyForDc(dcId, self->configuration.storageTeamSize);
		if (oldReplicas == self->configuration.storageTeamSize) {
			TraceEvent("DDUpdatedAlready", self->distributorId)
			    .detail("Primary", self->primary)
			    .detail("DcId", dcId)
			    .detail("Replicas", self->configuration.storageTeamSize);
		} else {
			TraceEvent("DDUpdatedReplicas", self->distributorId)
			    .detail("Primary", self->primary)
			    .detail("DcId", dcId)
			    .detail("Replicas", self->configuration.storageTeamSize)
			    .detail("OldReplicas", oldReplicas);
		}
	}

	static Future<Void> serverGetTeamRequests(DDTeamCollection* self, TeamCollectionInterface tci) {
		while (true) {
			GetTeamRequest req = co_await tci.getTeam.getFuture();
			if (req.findTeamByServers) {
				getTeamByServers(self, req);
			} else if (req.findTeamForBulkLoad) {
				self->addActor.send(getTeamForBulkLoad(self, req));
			} else {
				self->addActor.send(self->getTeam(req));
			}
		}
	}

	static Future<Void> monitorHealthyTeams(DDTeamCollection* self) {
		TraceEvent("DDMonitorHealthyTeamsStart").detail("ZeroHealthyTeams", self->zeroHealthyTeams->get());
		while (true) {
			if (self->zeroHealthyTeams->get()) {
				auto const zeroHealthyTeamsChanged = co_await timeout(self->zeroHealthyTeams->onChange(),
				                                                      SERVER_KNOBS->DD_ZERO_HEALTHY_TEAM_DELAY,
				                                                      TaskPriority::DataDistribution);
				if (!zeroHealthyTeamsChanged.present()) {
					self->doBuildTeams = true;
					co_await self->checkBuildTeams();
				}
			} else {
				co_await self->zeroHealthyTeams->onChange();
			}
		}
	}

	static Future<Void> waitServerListChange(DDTeamCollection* self,
	                                         FutureStream<Void> serverRemoved,
	                                         const DDEnabledState* ddEnabledState) {
		Future<Void> checkSignal = delay(SERVER_KNOBS->SERVER_LIST_DELAY, TaskPriority::DataDistributionLaunch);
		Future<ServerWorkerInfos> serverListAndProcessClasses = Never();
		bool isFetchingResults = false;
		while (true) {
			auto res = co_await race(checkSignal, serverListAndProcessClasses, serverRemoved);
			if (res.index() == 0) {
				checkSignal = Never();
				isFetchingResults = true;
				serverListAndProcessClasses = self->db->getServerListAndProcessClasses();
			} else if (res.index() == 1) {
				ServerWorkerInfos infos = std::get<1>(std::move(res));
				auto& servers = infos.servers;
				serverListAndProcessClasses = Never();
				isFetchingResults = false;

				for (int i = 0; i < servers.size(); i++) {
					UID serverId = servers[i].first.id();
					StorageServerInterface const& ssi = servers[i].first;
					ProcessClass const& processClass = servers[i].second;
					if (!self->shouldHandleServer(ssi)) {
						continue;
					} else if (self->server_and_tss_info.contains(serverId)) {
						auto& serverInfo = self->server_and_tss_info[serverId];
						if (ssi.getValue.getEndpoint() != serverInfo->getLastKnownInterface().getValue.getEndpoint() ||
						    processClass != serverInfo->getLastKnownClass().classType()) {
							Promise<std::pair<StorageServerInterface, ProcessClass>> currentInterfaceChanged =
							    serverInfo->interfaceChanged;
							serverInfo->interfaceChanged = Promise<std::pair<StorageServerInterface, ProcessClass>>();
							serverInfo->onInterfaceChanged = Future<std::pair<StorageServerInterface, ProcessClass>>(
							    serverInfo->interfaceChanged.getFuture());
							currentInterfaceChanged.send(std::make_pair(ssi, processClass));
						}
					} else if (!self->recruitingIds.contains(ssi.id())) {
						self->addServer(
						    ssi, processClass, self->serverTrackerErrorOut, infos.readVersion.get(), *ddEnabledState);
					}
				}

				checkSignal = delay(SERVER_KNOBS->SERVER_LIST_DELAY, TaskPriority::DataDistributionLaunch);
			} else if (isFetchingResults) {
				serverListAndProcessClasses = self->db->getServerListAndProcessClasses();
			}
		}
	}

	static Future<UID> getNextWigglingServerID(
	    Reference<StorageWiggler> wiggler,
	    std::vector<std::pair<Optional<Value>, Optional<Value>>> localityKeyValues =
	        std::vector<std::pair<Optional<Value>, Optional<Value>>>(),
	    DDTeamCollection* teamCollection = nullptr) {
		ASSERT(wiggler->teamCollection == teamCollection);
		while (true) {
			// when the DC need more
			Optional<UID> id =
			    wiggler->getNextServerId(teamCollection == nullptr || teamCollection->reachTSSPairTarget());
			if (!id.present()) {
				co_await wiggler->onCheck();
				continue;
			}

			// if perpetual_storage_wiggle_locality has value and not 0(disabled).
			if (!localityKeyValues.empty()) {
				// Whether the selected server matches the locality
				auto server = teamCollection->server_info.at(id.get());
				// TraceEvent("PerpetualLocality").detail("Server", server->getLastKnownInterface().locality.get(localityKey)).detail("Desire", localityValue);
				if (localityMatchInList(localityKeyValues, server->getLastKnownInterface().locality)) {
					co_return id.get();
				}

				if (wiggler->empty()) {
					// None of the entries in wiggle queue matches the given locality.
					TraceEvent("PerpetualStorageWiggleEmptyQueue", teamCollection->distributorId)
					    .detail("Primary", teamCollection->primary)
					    .detail("WriteValue", "No process matched the given perpetualStorageWiggleLocality")
					    .detail("PerpetualStorageWiggleLocality",
					            teamCollection->configuration.perpetualStorageWiggleLocality);
				}
				continue;
			}
			co_return id.get();
		}
	}

	// read the current map of `perpetualStorageWiggleIDPrefix`, then restore wigglingId.
	static Future<Void> readStorageWiggleMap(DDTeamCollection* self) {
		StorageWiggleData wiggleState;
		KeyBackedObjectMap<UID, StorageWiggleValue, decltype(IncludeVersion())> metadataMap =
		    wiggleState.wigglingStorageServer(PrimaryRegion(self->primary));
		std::vector<std::pair<UID, StorageWiggleValue>> res =
		    co_await readStorageWiggleValues(self->dbContext(), self->primary, false);

		if (!res.empty()) {
			// SOMEDAY: support wiggle multiple SS at once
			ASSERT(!self->wigglingId.present()); // only single process wiggle is allowed

			std::vector<std::pair<Optional<Value>, Optional<Value>>> localityKeyValues;
			if (self->configuration.perpetualStorageWiggleLocality != "0") {
				localityKeyValues =
				    ParsePerpetualStorageWiggleLocality(self->configuration.perpetualStorageWiggleLocality);
			}

			// if perpetual_storage_wiggle_locality has value and not 0(disabled).
			if (!localityKeyValues.empty()) {
				if (self->server_info.contains(res.begin()->first)) {
					auto server = self->server_info.at(res.begin()->first);
					for (const auto& [localityKey, localityValue] : localityKeyValues) {
						// Update the wigglingId only if it matches the locality.
						if (server->getLastKnownInterface().locality.get(localityKey.get()) == localityValue) {
							self->wigglingId = res.begin()->first;
							break;
						}
					}

					if (!self->wigglingId.present()) {
						co_await self->eraseStorageWiggleMap(&metadataMap, res.begin()->first);
					}
				}
			} else {
				self->wigglingId = res.begin()->first;
			}
		}
	}

	static Future<Void> updateStorageMetadata(DDTeamCollection* self, TCServerInfo* server) {
		{
			TxnCounters* counters = updateStorageMetadataCounters();
			KeyBackedObjectMap<UID, StorageMetadataType, decltype(IncludeVersion())> metadataMap(
			    serverMetadataKeys.begin, IncludeVersion());
			auto tr = makeReference<ReadYourWritesTransaction>(self->dbContext());

			bool isTss = server->getLastKnownInterface().isTss();
			// Update server's storeType, especially when it was created
			co_await server->updateStoreType();
			if (server->getStoreType() == KeyValueStoreType::SSD_SHARDED_ROCKSDB &&
			    !self->configuration.shardMetadataFormatIsEncoded().orDefault(
			        SERVER_KNOBS->SHARD_ENCODE_LOCATION_METADATA)) {
				TraceEvent(SevError, "PhysicalShardNotEnabledForShardedRocks", self->getDistributorId())
				    .detail("StorageServer", server->getId());
				throw internal_error();
			}
			StorageMetadataType data(
			    StorageMetadataType::currentTime(),
			    server->getStoreType(),
			    !(server->isCorrectStoreType(isTss ? self->configuration.testingStorageServerStoreType
			                                       : (self->configuration.perpetualStoreType.isValid()
			                                              ? self->configuration.perpetualStoreType
			                                              : self->configuration.storageServerStoreType))));

			bool metadataUpdated{ false };
			// read storage metadata
			while (true) {
				counters->started->increment(1);
				Error err;
				try {
					tr->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
					Optional<Value> serverInterfaceValue = co_await tr->get(serverListKeyFor(server->getId()));
					// The storage server is removed
					if (!serverInterfaceValue.present()) {
						TraceEvent("UpdateStorageMetadataNoOp", self->getDistributorId())
						    .detail("Server", server->getId())
						    .detail("IsTss", isTss)
						    .detail("Reason", "Absent server list item");
						break;
					}
					Optional<StorageMetadataType> metadata = co_await metadataMap.get(tr, server->getId());
					// NOTE: in upgrade testing, there may not be any metadata
					// TODO: change to ASSERT(metadata.present()) in a release version only supports upgrade from 71.3
					if (metadata.present()) {
						data.createdTime = metadata.get().createdTime;
					}
					metadataMap.set(tr, server->getId(), data);
					tr->set(serverMetadataChangeKey, deterministicRandom()->randomUniqueID().toString());
					co_await tr->commit();
					counters->committed->increment(1);
					metadataUpdated = true;
					break;
				} catch (Error& e) {
					counters->aborted->increment(1);
					err = e;
				}
				co_await tr->onError(err);
			}
			if (metadataUpdated) {
				// printf("------ updated metadata %s\n", server->getId().toString().c_str());
				TraceEvent("UpdateStorageMetadata", self->getDistributorId())
				    .detail("Server", server->getId())
				    .detail("IsTss", isTss);

				// wrong store type handler
				if (!isTss) {
					if (!(server->isCorrectStoreType(self->configuration.storageServerStoreType) ||
					      server->isCorrectStoreType(self->configuration.perpetualStoreType)) &&
					    self->wrongStoreTypeRemover.isReady()) {
						self->wrongStoreTypeRemover = removeWrongStoreType(self);
						self->addActor.send(self->wrongStoreTypeRemover);
					}
					// add server to wiggler
					if (self->storageWiggler->contains(server->getId())) {
						self->storageWiggler->updateMetadata(server->getId(), data);
					} else {
						self->storageWiggler->addServer(server->getId(), data);
					}
				}
			}
		}

		// Release the metadata transaction before keeping the tracker pending.
		co_await Future<Void>(Never());
	}

	static Future<Void> run(Reference<DDTeamCollection> teamCollection,
	                        Reference<InitialDataDistribution> initData,
	                        TeamCollectionInterface tci,
	                        Reference<IAsyncListener<RequestStream<RecruitStorageRequest>>> recruitStorage,
	                        DDEnabledState const* ddEnabledState) {
		DDTeamCollection* self = teamCollection.getPtr();
		PromiseStream<Void> serverRemoved;
		Future<Void> error = actorCollection(self->addActor.getFuture());

		try {
			co_await self->init(initData, *ddEnabledState);
			initData.clear(); // release reference count
			self->addActor.send(self->serverGetTeamRequests(tci));
			// Server trackers already run while the remote collection waits for log recovery.
			self->addActor.send(self->waitHealthyZoneChange());

			TraceEvent("DDTeamCollectionBegin", self->distributorId).detail("Primary", self->primary);
			co_await (self->readyToStart || error);
			TraceEvent("DDTeamCollectionReadyToStart", self->distributorId).detail("Primary", self->primary);

			// removeBadTeams() does not always run. We may need to restart the actor when needed.
			// So we need the badTeamRemover variable to check if the actor is ready.
			if (self->badTeamRemover.isReady()) {
				self->badTeamRemover = self->removeBadTeams();
				self->addActor.send(self->badTeamRemover);
			}

			self->addActor.send(self->machineTeamRemover());
			self->addActor.send(self->serverTeamRemover());
			if (ddLargeTeamEnabled()) {
				self->addActor.send(self->fixUnderReplicationLoop());
			}

			if (self->wrongStoreTypeRemover.isReady()) {
				self->wrongStoreTypeRemover = self->removeWrongStoreType();
				self->addActor.send(self->wrongStoreTypeRemover);
			}

			self->traceTeamCollectionInfo();

			if (!self->includedDCs.empty()) {
				// start this actor before any potential recruitments can happen
				self->addActor.send(self->updateReplicasKey(self->includedDCs[0]));
			}

			// The following actors (e.g. storageRecruiter) do not need to be assigned to a variable because
			// they are always running.
			self->addActor.send(self->serverEligibilityLogger());
			self->addActor.send(self->monitorHealthyTeams());

			self->addActor.send(self->storageRecruiter(recruitStorage, *ddEnabledState));
			self->addActor.send(self->monitorStorageServerRecruitment());
			self->addActor.send(self->waitServerListChange(serverRemoved.getFuture(), *ddEnabledState));
			self->addActor.send(self->trackExcludedServers());
			self->addActor.send(self->monitorPerpetualStorageWiggle());
			// SOMEDAY: Monitor FF/serverList for (new) servers that aren't in allServers and add or remove them
			Future<int> loggingTrigger = self->sampleRemoteOnlyShardAvailability(0);

			while (true) {
				auto res =
				    co_await race(self->removedServers.getFuture(),
				                  self->removedTSS.getFuture(),
				                  self->zeroHealthyTeams->onChange(),
				                  loggingTrigger,
				                  self->serverTrackerErrorOut.getFuture(), // Propagate storageServerTracker errors.
				                  error);
				if (res.index() == 0) {
					UID removedServer = std::get<0>(res);
					CODE_PROBE(true, "Storage server removed from database");
					self->removeServer(removedServer);
					serverRemoved.send(Void());

					self->restartRecruiting.trigger();
				} else if (res.index() == 1) {
					UID removedTSS = std::get<1>(res);
					CODE_PROBE(true, "TSS removed from database");
					self->removeTSS(removedTSS);
					serverRemoved.send(Void());

					self->restartRecruiting.trigger();
				} else if (res.index() == 2) {
					if (self->zeroHealthyTeams->get()) {
						self->restartRecruiting.trigger();
						self->noHealthyTeams();
					}
				} else if (res.index() == 3) {
					int highestPriority = 0;
					for (auto it : self->priority_teams) {
						if (it.second > 0) {
							highestPriority = std::max(highestPriority, it.first);
						}
					}

					int highestPrimaryTeamPriority = self->getHighestTeamPriority(IsPrimary::True);
					int highestRemoteTeamPriority = self->getHighestTeamPriority(IsPrimary::False);
					int highestTeamPriority = highestPrimaryTeamPriority < 0 || highestRemoteTeamPriority < 0
					                              ? -1
					                              : std::max(highestPrimaryTeamPriority, highestRemoteTeamPriority);
					TraceEvent("TotalDataInFlight", self->distributorId)
					    .detail("Primary", self->primary)
					    .detail("TotalBytes", self->getDebugTotalDataInFlight())
					    .detail("UnhealthyServers", self->unhealthyServers)
					    .detail("ServerCount", self->server_info.size())
					    .detail("StorageTeamSize", self->configuration.storageTeamSize)
					    .detail("ZeroHealthy", self->zeroOptimalTeams.get())
					    .detail("HighestPriority", highestPriority)
					    .detail("HighestTeamPriority", highestTeamPriority)
					    .detail("HighestPrimaryTeamPriority", highestPrimaryTeamPriority)
					    .detail("HighestRemoteTeamPriority", highestRemoteTeamPriority)
					    .detail("RemoteOnlyShardUnavailable", std::get<3>(res))
					    .trackLatest(self->primary ? "TotalDataInFlight"
					                               : "TotalDataInFlightRemote"); // This trace event's trackLatest
					                                                             // lifetime is controlled by
					// DataDistributor::totalDataInFlightEventHolder or
					// DataDistributor::totalDataInFlightRemoteEventHolder.
					// The track latest key we use here must match the key used in
					// the holder.

					loggingTrigger =
					    self->sampleRemoteOnlyShardAvailability(SERVER_KNOBS->DATA_DISTRIBUTION_LOGGING_INTERVAL);
				}
			}
		} catch (Error& e) {
			if (e.code() != error_code_movekeys_conflict)
				TraceEvent(SevError, "DataDistributionTeamCollectionError", self->distributorId).error(e);
			throw e;
		}
	}

	// Take a snapshot of necessary data structures from `DDTeamCollection` and print them out with yields to avoid slow
	// task on the run loop.
	static Future<Void> printSnapshotTeamsInfo(Reference<DDTeamCollection> self) {
		DatabaseConfiguration configuration;
		std::map<UID, Reference<TCServerInfo>> server_info;
		std::map<UID, ServerStatus> server_status;
		std::vector<Reference<TCTeamInfo>> teams;
		std::map<Standalone<StringRef>, Reference<TCMachineInfo>> machine_info;
		std::vector<Reference<TCMachineTeamInfo>> machineTeams;
		// state std::vector<std::string> internedLocalityRecordKeyNameStrings;
		// state int machineLocalityMapEntryArraySize;
		// state std::vector<Reference<LocalityRecord>> machineLocalityMapRecordArray;
		int traceEventsPrinted = 0;
		std::vector<const UID*> serverIDs;
		double lastPrintTime = 0;
		while (true) {

			co_await (self->printDetailedTeamsInfo.onTrigger() || self->db->waitDDTeamInfoPrintSignal());

			if (now() - lastPrintTime < SERVER_KNOBS->DD_TEAMS_INFO_PRINT_INTERVAL) {
				continue;
			}
			lastPrintTime = now();

			traceEventsPrinted = 0;

			double snapshotStart = now();

			configuration = self->configuration;
			server_info = self->server_info;
			teams = self->teams;
			// Perform deep copy so we have a consistent snapshot, even if yields are performed
			for (const auto& [machineId, info] : self->machine_info) {
				machine_info.emplace(machineId, info->clone());
			}
			machineTeams = self->machineTeams;
			// internedLocalityRecordKeyNameStrings = self->machineLocalityMap._keymap->_lookuparray;
			// machineLocalityMapEntryArraySize = self->machineLocalityMap.size();
			// machineLocalityMapRecordArray = self->machineLocalityMap.getRecordArray();
			std::vector<const UID*> _uids = self->machineLocalityMap.getObjects();
			serverIDs = _uids;

			auto const& keys = self->server_status.getKeys();
			for (auto const& key : keys) {
				// Add to or update the local server_status map
				server_status[key] = self->server_status.get(key);
			}

			TraceEvent("DDPrintSnapshotTeamsInfo", self->getDistributorId())
			    .detail("SnapshotSpeed", now() - snapshotStart)
			    .detail("Primary", self->isPrimary());

			// Print to TraceEvents
			TraceEvent("DDConfig", self->getDistributorId())
			    .detail("StorageTeamSize", configuration.storageTeamSize)
			    .detail("DesiredTeamsPerServer", SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER)
			    .detail("MaxTeamsPerServer", SERVER_KNOBS->MAX_TEAMS_PER_SERVER)
			    .detail("Primary", self->isPrimary());

			TraceEvent("ServerInfo", self->getDistributorId())
			    .detail("Size", server_info.size())
			    .detail("Primary", self->isPrimary());

			int i{ 0 };
			auto server = server_info.begin();
			for (i = 0; i < server_info.size(); i++) {
				auto serverStats = server->second->getStorageStats();
				TraceEvent("ServerInfo", self->getDistributorId())
				    .detail("ServerInfoIndex", i)
				    .detail("ServerID", server->first.toString())
				    .detail("ServerTeamOwned", server->second->getTeams().size())
				    .detail("ZoneID", server->second->machine->machineID.contents().toString())
				    .detail("Primary", self->isPrimary())
				    .detail("IsInDesiredDC", server->second->isInDesiredDC())
				    .detail("DataInFlightToServer", server->second->getDataInFlightToServer())
				    .detail("ReadInFlightToServer", server->second->getReadInFlightToServer())
				    .detail("IsWigglePausedServer", server->second->isWigglePausedServer())
				    .detail("SpaceBytesAvailable",
				            server->second->metricsPresent() ? server->second->spaceBytes().first : -1)
				    .detail("SpaceBytesCapacity",
				            server->second->metricsPresent() ? server->second->spaceBytes().second : -1)
				    .detail("LoadBytes", server->second->metricsPresent() ? server->second->loadBytes() : -1)
				    .detail("CpuUsage", serverStats.present() ? serverStats.get().cpuUsage : 100.0);
				// If storage server hasn't gotten the health metrics updated, we assume it's too busy to respond so
				// return 100.0;
				server++;
				if (++traceEventsPrinted % SERVER_KNOBS->DD_TEAMS_INFO_PRINT_YIELD_COUNT == 0) {
					co_await yield();
				}
			}

			server = server_info.begin();
			for (i = 0; i < server_info.size(); i++) {
				const UID& uid = server->first;

				TraceEvent e("ServerStatus", self->getDistributorId());
				e.detail("ServerUID", uid)
				    .detail("MachineIsValid", server_info[uid]->machine.isValid())
				    .detail("IsMachineHealthy", self->isMachineHealthy(server_info[uid]->machine))
				    .detail("MachineTeamSize",
				            server_info[uid]->machine.isValid() ? server_info[uid]->machine->machineTeams.size() : -1)
				    .detail("Primary", self->isPrimary());

				// ServerStatus might not be known if server was very recently added and
				// storageServerFailureTracker() has not yet updated self->server_status If the UID is not found, do
				// not assume the server is healthy or unhealthy
				auto it = server_status.find(uid);
				if (it != server_status.end()) {
					e.detail("Healthy", !it->second.isUnhealthy());
					e.detail("IsWiggling", it->second.isWiggling);
					e.detail("IsFailed", it->second.isFailed);
					e.detail("IsUndesired", it->second.isUndesired);
					e.detail("IsWrongConfiguration", it->second.isWrongConfiguration);
					e.detail("Initialized", it->second.initialized);
					e.detail("ExcludeOnRecruit", it->second.excludeOnRecruit());
					e.detail("IsUnhealthy", it->second.isUnhealthy());
					e.detail("Locality", it->second.locality.toString());
				}
				e.log();

				server++;
				if (++traceEventsPrinted % SERVER_KNOBS->DD_TEAMS_INFO_PRINT_YIELD_COUNT == 0) {
					co_await yield();
				}
			}

			TraceEvent("ServerTeamInfo", self->getDistributorId())
			    .detail("Size", teams.size())
			    .detail("Primary", self->isPrimary());

			for (i = 0; i < teams.size(); i++) {
				const auto& team = teams[i];

				TraceEvent("ServerTeamInfo", self->getDistributorId())
				    .detail("TeamIndex", i)
				    .detail("Healthy", team->isHealthy())
				    .detail("TeamSize", team->size())
				    .detail("MemberIDs", team->getServerIDsStr())
				    .detail("Primary", self->isPrimary())
				    .detail("TeamID", team->getTeamID())
				    .detail("InflightDataToTeam", team->getDataInFlightToTeam())
				    .detail("LoadBytes", team->getLoadBytes())
				    .detail("ReadLoad", team->getReadLoad())
				    .detail("AverageCPU", team->getAverageCPU())
				    .detail("ReadInFlightToTeam", team->getReadInFlightToTeam())
				    .detail("MinAvailableSpace", team->getMinAvailableSpace())
				    .detail("MinAvailableSpaceRatio", team->getMinAvailableSpaceRatio())
				    .detail("IsOptimal", team->isOptimal())
				    .detail("IsWrongConfiguration", team->isWrongConfiguration())
				    .detail("IsHealthy", team->isHealthy())
				    .detail("Priority", team->getPriority())
				    .detail("HasWigglePausedServer", team->hasWigglePausedServer())
				    .detail("Shards",
				            self->shardsAffectedByTeamFailure
				                ->getShardsFor(ShardsAffectedByTeamFailure::Team(team->getServerIDs(), self->primary))
				                .size());
				if (++traceEventsPrinted % SERVER_KNOBS->DD_TEAMS_INFO_PRINT_YIELD_COUNT == 0) {
					co_await yield();
				}
			}

			TraceEvent("MachineInfo", self->getDistributorId())
			    .detail("Size", machine_info.size())
			    .detail("Primary", self->isPrimary());
			auto machine = machine_info.begin();
			bool isMachineHealthy = false;
			for (i = 0; i < machine_info.size(); i++) {
				Reference<TCMachineInfo> _machine = machine->second;
				bool zoneIDFound = machine_info.find(_machine->machineID) != machine_info.end();
				bool zeroHealthyServersOnMachine = true;
				if (!_machine.isValid() || !zoneIDFound || _machine->serversOnMachine.empty()) {
					isMachineHealthy = false;
				}

				// Healthy machine has at least one healthy server
				for (auto& server : _machine->serversOnMachine) {
					// ServerStatus might not be known if server was very recently added and
					// storageServerFailureTracker() has not yet updated self->server_status If the UID is not
					// found, do not assume the server is healthy
					auto it = server_status.find(server->getId());
					if (it != server_status.end() && !it->second.isUnhealthy()) {
						isMachineHealthy = true;
						zeroHealthyServersOnMachine = false;
						break;
					}
				}

				TraceEvent("MachineInfo", self->getDistributorId())
				    .detail("MachineInfoIndex", i)
				    .detail("Healthy", isMachineHealthy)
				    .detail("ZoneIDFound", zoneIDFound)
				    .detail("ZeroServersOnMachine", _machine->serversOnMachine.empty())
				    .detail("ZeroHealthyServersOnMachine", zeroHealthyServersOnMachine)
				    .detail("ZoneID", machine->first.contents().toString())
				    .detail("MachineTeamOwned", machine->second->machineTeams.size())
				    .detail("ServerNumOnMachine", machine->second->serversOnMachine.size())
				    .detail("ServersID", machine->second->getServersIDStr())
				    .detail("Primary", self->isPrimary());
				machine++;
				if (++traceEventsPrinted % SERVER_KNOBS->DD_TEAMS_INFO_PRINT_YIELD_COUNT == 0) {
					co_await yield();
				}
			}

			TraceEvent("MachineTeamInfo", self->getDistributorId())
			    .detail("Size", machineTeams.size())
			    .detail("Primary", self->isPrimary());

			for (i = 0; i < machineTeams.size(); i++) {
				const auto& team = machineTeams[i];
				TraceEvent(g_network->isSimulated() ? SevVerbose : SevInfo, "MachineTeamInfo", self->getDistributorId())
				    .detail("TeamIndex", i)
				    .detail("ZoneIDs", team->getMachineIDsStr())
				    .detail("ServerTeams", team->getServerTeams().size())
				    .detail("Primary", self->isPrimary());
				if (++traceEventsPrinted % SERVER_KNOBS->DD_TEAMS_INFO_PRINT_YIELD_COUNT == 0) {
					co_await yield();
				}
			}

			// TODO: re-enable the following logging or remove them.
			// TraceEvent("LocalityRecordKeyName", self->getDistributorId())
			//     .detail("Size", internedLocalityRecordKeyNameStrings.size())
			//     .detail("Primary", self->isPrimary());
			// for (i = 0; i < internedLocalityRecordKeyNameStrings.size(); i++) {
			// 	TraceEvent("LocalityRecordKeyIndexName", self->getDistributorId())
			// 	    .detail("KeyIndex", i)
			// 	    .detail("KeyName", internedLocalityRecordKeyNameStrings[i])
			// 	    .detail("Primary", self->isPrimary());
			// 	if (++traceEventsPrinted % SERVER_KNOBS->DD_TEAMS_INFO_PRINT_YIELD_COUNT == 0) {
			// 		wait(yield());
			// 	}
			// }

			// TraceEvent("MachineLocalityMap", self->getDistributorId())
			//     .detail("Size", machineLocalityMapEntryArraySize)
			//     .detail("Primary", self->isPrimary());
			// for (i = 0; i < serverIDs.size(); i++) {
			// 	const auto& serverID = serverIDs[i];
			// 	Reference<LocalityRecord> record = machineLocalityMapRecordArray[i];
			// 	if (record.isValid()) {
			// 		TraceEvent("MachineLocalityMap", self->getDistributorId())
			// 		    .detail("LocalityIndex", i)
			// 		    .detail("UID", serverID->toString())
			// 		    .detail("LocalityRecord", record->toString())
			// 		    .detail("Primary", self->isPrimary());
			// 	} else {
			// 		TraceEvent("MachineLocalityMap", self->getDistributorId())
			// 		    .detail("LocalityIndex", i)
			// 		    .detail("UID", serverID->toString())
			// 		    .detail("LocalityRecord", "[NotFound]")
			// 		    .detail("Primary", self->isPrimary());
			// 	}
			// 	if (++traceEventsPrinted % SERVER_KNOBS->DD_TEAMS_INFO_PRINT_YIELD_COUNT == 0) {
			// 		wait(yield());
			// 	}
			// }
		}
	}
}; // class DDTeamCollectionImpl

void DDTeamCollection::updateAvailableSpacePivots() {
	std::vector<double> teamAvailableSpace;
	for (int i = 0; i < teams.size(); ++i) {
		if (teams[i]->isHealthy()) {
			teamAvailableSpace.push_back(teams[i]->getMinAvailableSpaceRatio());
		}
	}

	if (!teamAvailableSpace.empty()) {
		ASSERT_LT(SERVER_KNOBS->AVAILABLE_SPACE_PIVOT_RATIO, 1.0);
		size_t pivot = teamAvailableSpace.size() * SERVER_KNOBS->AVAILABLE_SPACE_PIVOT_RATIO;
		std::nth_element(
		    teamAvailableSpace.begin(), teamAvailableSpace.begin() + pivot, teamAvailableSpace.end(), std::greater{});
		teamPivots.pivotAvailableSpaceRatio =
		    std::max(SERVER_KNOBS->MIN_AVAILABLE_SPACE_RATIO,
		             std::min(SERVER_KNOBS->TARGET_AVAILABLE_SPACE_RATIO, teamAvailableSpace[pivot]));
	} else {
		teamPivots.pivotAvailableSpaceRatio = SERVER_KNOBS->MIN_AVAILABLE_SPACE_RATIO;
	}

	if (teamPivots.pivotAvailableSpaceRatio < SERVER_KNOBS->TARGET_AVAILABLE_SPACE_RATIO) {
		TraceEvent(SevWarn, "DDTeamPivotAvailableSpaceTooSmall", distributorId)
		    .detail("PivotAvailableSpaceRatio", teamPivots.pivotAvailableSpaceRatio)
		    .detail("TargetAvailableSpaceRatio", SERVER_KNOBS->TARGET_AVAILABLE_SPACE_RATIO)
		    .detail("Primary", primary);
		printDetailedTeamsInfo.trigger();
	}
}

void DDTeamCollection::updateCpuPivots() {
	std::vector<double> teamAverageCPU;
	for (int i = 0; i < teams.size(); ++i) {
		if (teams[i]->isHealthy()) {
			teamAverageCPU.emplace_back(teams[i]->getAverageCPU());
			teamPivots.minTeamAvgCPU = std::min(teamPivots.minTeamAvgCPU, teamAverageCPU.back());
		}
	}

	if (!teamAverageCPU.empty()) {
		ASSERT_LT(SERVER_KNOBS->CPU_PIVOT_RATIO, 1.0);
		size_t pivot = teamAverageCPU.size() * SERVER_KNOBS->CPU_PIVOT_RATIO;
		std::nth_element(teamAverageCPU.begin(), teamAverageCPU.begin() + pivot, teamAverageCPU.end());
		teamPivots.pivotCPU = teamAverageCPU[pivot];
	} else {
		teamPivots.pivotCPU = SERVER_KNOBS->MAX_DEST_CPU_PERCENT;
	}

	if (teamPivots.pivotCPU > SERVER_KNOBS->MAX_DEST_CPU_PERCENT) {
		TraceEvent(SevWarnAlways, "DDTeamPivotCPUTooHigh", distributorId)
		    .detail("PivotCPU", teamPivots.pivotCPU)
		    .detail("MinTeamAvgCPU", teamPivots.minTeamAvgCPU)
		    .detail("Primary", primary);
	}
}

void DDTeamCollection::updateTeamEligibility() {
	int healthyCount = 0, lowDiskUtilTotal = 0, lowCpuTotal = 0, allMetricsLow = 0;
	for (auto& team : teams) {
		if (team->isHealthy()) {
			bool lowDiskUtil = team->hasHealthyAvailableSpace(teamPivots.pivotAvailableSpaceRatio);
			bool lowCPU = team->hasLowerCpu(teamPivots.pivotCPU);
			healthyCount++;

			DisabledTraceEvent(SevDebug, "EligiblityTeamDebug")
			    .detail("TeamId", team->getTeamID())
			    .detail("CPU", team->getAverageCPU())
			    .detail("AvailableSpace", team->getMinAvailableSpace())
			    .detail("AvailableSpaceRatio", team->getMinAvailableSpaceRatio())
			    .detail("LowDiskUtil", lowDiskUtil)
			    .detail("LowCPU", lowCPU)
			    .detail("PivotSpace", teamPivots.pivotAvailableSpaceRatio)
			    .detail("PivotCPU", teamPivots.pivotCPU);

			if (lowDiskUtil) {
				lowDiskUtilTotal++;
				team->increaseEligibilityCount(data_distribution::EligibilityCounter::LOW_DISK_UTIL);
			} else {
				team->resetEligibilityCount(data_distribution::EligibilityCounter::LOW_DISK_UTIL);
			}

			if (lowCPU) {
				lowCpuTotal++;
				team->increaseEligibilityCount(data_distribution::EligibilityCounter::LOW_CPU);
			} else {
				team->resetEligibilityCount(data_distribution::EligibilityCounter::LOW_CPU);
			}

			if (lowDiskUtil && lowCPU) {
				allMetricsLow++;
			}
		} else {
			team->resetEligibilityCount(data_distribution::EligibilityCounter::LOW_DISK_UTIL);
			team->resetEligibilityCount(data_distribution::EligibilityCounter::LOW_CPU);
		}
	}

	TraceEvent("TeamEligibilityCount", distributorId)
	    .detail("Primary", primary)
	    .detail("TotalTeam", teams.size())
	    .detail("HealthyTeam", healthyCount)
	    .detail("AllMetricsLowTeam", allMetricsLow)
	    .detail("LowDiskUtilTeam", lowDiskUtilTotal)
	    .detail("LowCPUTeam", lowCpuTotal)
	    .detail("PivotAvailableSpaceRatio", teamPivots.pivotAvailableSpaceRatio)
	    .detail("PivotCpuRatio", teamPivots.pivotCPU);

	lastEligibilitySurvey = now();
}

Future<Void> DDTeamCollection::serverEligibilityLogger() {
	while (true) {
		// Body before the delay, so a new collection -- every distributor restart -- reports at once.
		traceServerEligibility();
		co_await delay(SERVER_KNOBS->DD_SERVER_ELIGIBILITY_LOGGING_INTERVAL, TaskPriority::FlushTrace);
	}
}

// Per-server counterpart to TeamEligibilityCount. Reuses the counters the last survey left behind, so
// the figures can be up to DD_TEAM_PIVOT_UPDATE_DELAY stale; SurveyAgeSeconds reports that, and -1 says
// no survey has run and the eligibility figures are unknown rather than zero.
void DDTeamCollection::traceServerEligibility() const {
	const bool surveyed = lastEligibilitySurvey.present();

	const int targetTeamsPerServer = (SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER * (configuration.storageTeamSize + 1)) / 2;
	int healthyServers = 0, serversWithoutEligibleTeam = 0, serversWithMetrics = 0;
	int serversBelowTeamTarget = 0, minTeamsPerServer = std::numeric_limits<int>::max();
	double minFreeRatio = 1.0, maxFreeRatio = 0.0;

	for (auto const& [serverId, server] : server_info) {
		if (server_status.get(serverId).isUnhealthy()) {
			continue;
		}
		++healthyServers;

		if (surveyed) {
			bool anyEligible = false;
			for (auto const& team : server->getTeams()) {
				if (team->getEligibilityCount(data_distribution::EligibilityCounter::LOW_DISK_UTIL) > 0) {
					anyEligible = true;
					break;
				}
			}
			if (!anyEligible) {
				++serversWithoutEligibleTeam;
			}
		}

		const int serverTeams = server->getTeams().size();
		if (serverTeams < targetTeamsPerServer) {
			++serversBelowTeamTarget;
		}
		minTeamsPerServer = std::min(minTeamsPerServer, serverTeams);

		if (server->metricsPresent()) {
			auto [available, capacity] = server->spaceBytes();
			if (capacity > 0) {
				double freeRatio = std::max(0.0, (double)available / capacity);
				minFreeRatio = std::min(minFreeRatio, freeRatio);
				maxFreeRatio = std::max(maxFreeRatio, freeRatio);
				++serversWithMetrics;
			}
		}
	}

	TraceEvent("DDServerEligibility", distributorId)
	    .detail("Primary", primary)
	    .detail("HealthyServers", healthyServers)
	    .detail("ServersWithoutEligibleTeam", surveyed ? serversWithoutEligibleTeam : -1)
	    .detail("SurveyAgeSeconds", surveyed ? now() - lastEligibilitySurvey.get() : -1.0)
	    .detail("ServersBelowTeamTarget", serversBelowTeamTarget)
	    .detail("TargetTeamsPerServer", targetTeamsPerServer)
	    .detail("MinTeamsPerServer", healthyServers ? minTeamsPerServer : -1)
	    .detail("LastBuildTeamsFailed", lastBuildTeamsFailed)
	    .detail("TotalTeams", teams.size())
	    .detail("MachineTeams", machineTeams.size())
	    .detail("MinServerFreeRatio", serversWithMetrics ? minFreeRatio : -1.0)
	    .detail("MaxServerFreeRatio", serversWithMetrics ? maxFreeRatio : -1.0);
}

void DDTeamCollection::updateTeamPivotValues() {
	if (now() - teamPivots.lastPivotValuesUpdate >= SERVER_KNOBS->DD_TEAM_PIVOT_UPDATE_DELAY) {
		updateAvailableSpacePivots();
		updateCpuPivots();
		updateTeamEligibility();
		teamPivots.lastPivotValuesUpdate = now();
	}
}

int32_t DDTeamCollection::getTargetTSSInDC() const {
	int32_t targetTSSInDC = configuration.desiredTSSCount;
	if (configuration.usableRegions > 1) {
		targetTSSInDC /= configuration.usableRegions;
		if (primary) {
			// put extras in primary DC if it's uneven
			targetTSSInDC += (configuration.desiredTSSCount % configuration.usableRegions);
		}
	}
	return targetTSSInDC;
}

bool DDTeamCollection::reachTSSPairTarget() const {
	return tss_info_by_pair.size() >= getTargetTSSInDC();
}

Reference<TCMachineTeamInfo> DDTeamCollection::findMachineTeam(
    std::vector<Standalone<StringRef>> const& machineIDs) const {
	if (machineIDs.empty()) {
		return Reference<TCMachineTeamInfo>();
	}

	Standalone<StringRef> machineID = machineIDs[0];
	for (auto& machineTeam : get(machine_info, machineID)->machineTeams) {
		if (machineTeam->getMachineIDs() == machineIDs) {
			return machineTeam;
		}
	}

	return Reference<TCMachineTeamInfo>();
}

void DDTeamCollection::traceServerInfo() const {
	int i = 0;

	TraceEvent("ServerInfo", distributorId).detail("Size", server_info.size());
	for (auto& [serverID, server] : server_info) {
		TraceEvent("ServerInfo", distributorId)
		    .detail("ServerInfoIndex", i++)
		    .detail("ServerID", serverID.toString())
		    .detail("ServerTeamOwned", server->getTeams().size())
		    .detail("ZoneID", server->machine->machineID.contents().toString())
		    .detail("StoreType", server->getStoreType().toString())
		    .detail("InDesiredDC", server->isInDesiredDC());
	}
	i = 0;
	for (auto& server : server_info) {
		const UID& serverID = server.first;
		const ServerStatus& status = server_status.get(serverID);
		TraceEvent("ServerStatus", distributorId)
		    .detail("ServerInfoIndex", i++)
		    .detail("ServerID", serverID)
		    .detail("Healthy", !status.isUnhealthy())
		    .detail("StatusString", status.toString())
		    .detail("MachineIsValid", get(server_info, serverID)->machine.isValid())
		    .detail("MachineTeamSize",
		            get(server_info, serverID)->machine.isValid()
		                ? get(server_info, serverID)->machine->machineTeams.size()
		                : -1);
	}
}

bool DDTeamCollection::isMachineTeamHealthy(std::vector<Standalone<StringRef>> const& machineIDs) const {
	int healthyNum = 0;

	// A healthy machine team should have the desired number of machines
	if (machineIDs.size() != configuration.storageTeamSize)
		return false;

	for (auto& id : machineIDs) {
		auto& machine = get(machine_info, id);
		if (isMachineHealthy(machine)) {
			healthyNum++;
		}
	}
	return (healthyNum == machineIDs.size());
}

bool DDTeamCollection::isMachineTeamHealthy(TCMachineTeamInfo const& machineTeam) const {
	// A healthy machine team should have the desired number of machines
	if (machineTeam.size() != configuration.storageTeamSize)
		return false;

	for (auto const& machine : machineTeam.getMachines()) {
		if (!isMachineHealthy(machine)) {
			return false;
		}
	}
	return true;
}

bool DDTeamCollection::isMachineHealthy(Reference<TCMachineInfo> const& machine) const {
	if (!machine.isValid() || machine_info.find(machine->machineID) == machine_info.end() ||
	    machine->serversOnMachine.empty()) {
		return false;
	}

	// Healthy machine has at least one healthy server
	for (auto& server : machine->serversOnMachine) {
		if (!server_status.get(server->getId()).isUnhealthy()) {
			return true;
		}
	}

	return false;
}

bool DDTeamCollection::teamContainsFailedServer(Reference<TCTeamInfo> team) const {
	auto ssis = team->getLastKnownServerInterfaces();
	for (const auto& ssi : ssis) {
		AddressExclusion addr(ssi.address().ip, ssi.address().port);
		AddressExclusion ipaddr(ssi.address().ip);
		if (excludedServers.get(addr) == DDTeamCollection::Status::FAILED ||
		    excludedServers.get(ipaddr) == DDTeamCollection::Status::FAILED) {
			return true;
		}
		if (ssi.secondaryAddress().present()) {
			AddressExclusion saddr(ssi.secondaryAddress().get().ip, ssi.secondaryAddress().get().port);
			AddressExclusion sipaddr(ssi.secondaryAddress().get().ip);
			if (excludedServers.get(saddr) == DDTeamCollection::Status::FAILED ||
			    excludedServers.get(sipaddr) == DDTeamCollection::Status::FAILED) {
				return true;
			}
		}
	}
	return false;
}

Optional<Reference<IDataDistributionTeam>> DDTeamCollection::findTeamFromServers(const std::vector<UID>& servers,
                                                                                 bool wantHealthy) {
	const std::set<UID> completeSources(servers.begin(), servers.end());

	for (const auto& server : servers) {
		if (!server_info.contains(server)) {
			continue;
		}
		auto const& teamList = server_info[server]->getTeams();
		for (const auto& team : teamList) {
			bool found = true;
			for (const UID& s : team->getServerIDs()) {
				if (!completeSources.contains(s)) {
					found = false;
					break;
				}
			}
			if (found && (!wantHealthy || team->isHealthy())) {
				return team;
			}
		}
	}
	return Optional<Reference<IDataDistributionTeam>>();
}

Future<Void> DDTeamCollection::logOnCompletion(Future<Void> signal) {
	return DDTeamCollectionImpl::logOnCompletion(this, signal);
}

Future<Void> DDTeamCollection::interruptableBuildTeams() {
	return DDTeamCollectionImpl::interruptableBuildTeams(this);
}

Future<Void> DDTeamCollection::checkBuildTeams() {
	return DDTeamCollectionImpl::checkBuildTeams(this);
}

Future<Void> DDTeamCollection::getTeam(GetTeamRequest req) {
	return DDTeamCollectionImpl::getTeam(this, req);
}

Future<Void> DDTeamCollection::addSubsetOfEmergencyTeams() {
	return DDTeamCollectionImpl::addSubsetOfEmergencyTeams(this);
}

Future<Void> DDTeamCollection::init(Reference<InitialDataDistribution> initTeams,
                                    DDEnabledState const& ddEnabledState) {
	return DDTeamCollectionImpl::init(this, initTeams, &ddEnabledState);
}

Future<Void> DDTeamCollection::buildTeams() {
	return DDTeamCollectionImpl::buildTeams(this);
}

Future<Void> DDTeamCollection::teamTracker(Reference<TCTeamInfo> team,
                                           IsBadTeam isBadTeam,
                                           IsRedundantTeam isRedundantTeam,
                                           double checkTeamDelay) {
	return DDTeamCollectionImpl::teamTracker(this, team, isBadTeam, isRedundantTeam, checkTeamDelay);
}

Future<Void> DDTeamCollection::storageServerTracker(TCServerInfo* server,
                                                    Promise<Void> errorOut,
                                                    Version addedVersion,
                                                    DDEnabledState const& ddEnabledState,
                                                    bool isTss) {
	return DDTeamCollectionImpl::storageServerTracker(this, server, errorOut, addedVersion, &ddEnabledState, isTss);
}

Future<Void> DDTeamCollection::removeWrongStoreType() {
	return DDTeamCollectionImpl::removeWrongStoreType(this);
}

Future<Void> DDTeamCollection::waitUntilHealthy(double extraDelay, WaitWiggle waitWiggle) const {
	return DDTeamCollectionImpl::waitUntilHealthy(this, extraDelay, waitWiggle);
}

bool DDTeamCollection::isCorrectDC(TCServerInfo const& server) const {
	return (includedDCs.empty() ||
	        std::find(includedDCs.begin(), includedDCs.end(), server.getLastKnownInterface().locality.dcId()) !=
	            includedDCs.end());
}

Future<Void> DDTeamCollection::removeBadTeams() {
	return DDTeamCollectionImpl::removeBadTeams(this);
}

bool DDTeamCollection::allServersHaveMinAvailableSpace(double minAvailableSpaceRatio) const {
	for (auto& [id, s] : server_info) {
		// If a healthy SS don't have storage metrics, skip this round
		if (server_status.get(s->getId()).isUnhealthy() || !s->metricsPresent()) {
			TraceEvent(SevDebug, "AllServersHaveMinAvailableSpaceNoMetrics").detail("Server", id);
			return false;
		}

		if (!s->hasHealthyAvailableSpace(minAvailableSpaceRatio)) {
			TraceEvent(SevDebug, "AllServersHaveMinAvailableSpaceNotTrue").detail("Server", id);
			return false;
		}
	}

	return true;
}

double DDTeamCollection::loadBytesBalanceRatio(int64_t smallLoadThreshold) const {
	double minLoadBytes = std::numeric_limits<double>::max();
	double totalLoadBytes = 0;
	int count = 0;
	for (auto& [id, s] : server_info) {
		// If a healthy SS don't have storage metrics, skip this round
		if (server_status.get(s->getId()).isUnhealthy() || !s->metricsPresent()) {
			TraceEvent(SevDebug, "LoadBytesBalanceRatioNoMetrics").detail("Server", id);
			return 0;
		}

		double load = s->loadBytes();
		totalLoadBytes += load;
		++count;
		minLoadBytes = std::min(minLoadBytes, load);
	}

	TraceEvent(SevDebug, "LoadBytesBalanceRatioMetrics")
	    .detail("TotalLoad", totalLoadBytes)
	    .detail("MinLoadBytes", minLoadBytes)
	    .detail("SmallLoadThreshold", smallLoadThreshold)
	    .detail("Count", count);

	// avoid division-by-zero
	double avgLoad = totalLoadBytes / count;
	if (totalLoadBytes == 0 || avgLoad < smallLoadThreshold) {
		CODE_PROBE(true, "The cluster load is small enough to ignore load bytes balance.", probe::decoration::rare);
		return 1;
	}

	return minLoadBytes / avgLoad;
}

int DDTeamCollection::numSSToBeLoadBytesBalanced(int64_t smallLoadThreshold) const {
	double totalLoadBytes = 0;
	int count = 0;
	for (auto& [id, s] : server_info) {
		// If a healthy SS don't have storage metrics, skip this round
		if (server_status.get(s->getId()).isUnhealthy() || !s->metricsPresent()) {
			TraceEvent(SevDebug, "NumSSToBeLoadBytesBalancedNoMetrics").detail("Server", id);
			return INT_MAX; // return all are imbalanced
		}

		totalLoadBytes += s->loadBytes();
		++count;
	}

	if (!count)
		return INT_MAX;

	double avgLoad = totalLoadBytes / count;
	if (totalLoadBytes == 0 || avgLoad < smallLoadThreshold) {
		return 0;
	}

	int numSSToBeLoadBytesBalanced = 0;
	double balanceRatio;
	for (auto& [id, s] : server_info) {
		// If a healthy SS don't have storage metrics, skip this round
		if (server_status.get(s->getId()).isUnhealthy() || !s->metricsPresent()) {
			TraceEvent(SevDebug, "NumSSToBeLoadBytesBalancedNoMetrics").detail("Server", id);
			return INT_MAX;
		}

		balanceRatio = s->loadBytes() / avgLoad;
		if (balanceRatio < SERVER_KNOBS->PERPETUAL_WIGGLE_MIN_BYTES_BALANCE_RATIO) {
			numSSToBeLoadBytesBalanced++;
		}
	}

	TraceEvent(SevDebug, "NumSSToBeLoadBytesBalancedMetrics")
	    .detail("NumSSToBeLoadBytesBalanced", numSSToBeLoadBytesBalanced)
	    .detail("TotalLoad", totalLoadBytes)
	    .detail("AvgLoad", avgLoad)
	    .detail("SmallLoadThreshold", smallLoadThreshold)
	    .detail("Count", count);

	return numSSToBeLoadBytesBalanced;
}

Future<Void> DDTeamCollection::storageServerFailureTracker(TCServerInfo* server,
                                                           ServerStatus* status,
                                                           Version addedVersion) {
	return DDTeamCollectionImpl::storageServerFailureTracker(this, server, status, addedVersion);
}

Future<Void> DDTeamCollection::waitForAllDataRemoved(UID serverID, Version addedVersion) const {
	return db->waitForAllDataRemoved(serverID, addedVersion, shardsAffectedByTeamFailure);
}

Future<Void> DDTeamCollection::machineTeamRemover() {
	return DDTeamCollectionImpl::machineTeamRemover(this);
}

Future<Void> DDTeamCollection::serverTeamRemover() {
	return DDTeamCollectionImpl::serverTeamRemover(this);
}

Future<Void> DDTeamCollection::fixUnderReplicationLoop() {
	return DDTeamCollectionImpl::fixUnderReplicationLoop(this);
}

void DDTeamCollection::fixUnderReplication() {
	int maxTeamSize = maxLargeTeamSize();
	int checkCount = 0;
	for (auto& it : underReplication.ranges()) {
		if (!it.value()) {
			// The key range is not under-replicated
			continue;
		}
		for (auto& r : shardsAffectedByTeamFailure->intersectingRanges(it.range())) {
			if (++checkCount > SERVER_KNOBS->DD_MAXIMUM_LARGE_TEAM_CLEANUP) {
				return;
			}

			auto& teams = r.value();
			if (!teams.second.empty()) {
				// The key range is currently being moved
				continue;
			}

			int customReplicas = configuration.storageTeamSize;
			for (auto it : userRangeConfig->intersectingRanges(r.range().begin, r.range().end)) {
				customReplicas = std::max(customReplicas, it->value().replicationFactor.orDefault(0));
			}

			int currentSize = 0;
			for (auto& c : teams.first) {
				if (c.primary == primary) {
					currentSize = c.servers.size();
				}
			}

			if (currentSize < customReplicas) {
				// check if a larger team exists
				if (maxTeamSize > currentSize) {
					TraceEvent("FixUnderReplication", distributorId)
					    .suppressFor(1.0)
					    .detail("MaxTeamSize", maxTeamSize)
					    .detail("Current", currentSize)
					    .detail("Desired", customReplicas);
					RelocateShard rs(r.range(),
					                 SERVER_KNOBS->PRIORITY_TEAM_UNHEALTHY,
					                 RelocateReason::OTHER,
					                 deterministicRandom()->randomUniqueID());
					output.send(rs);
					underReplication.insert(r.range(), false);
					return;
				}
			} else {
				underReplication.insert(r.range(), false);
				return;
			}
		}
	}
}

Future<Void> DDTeamCollection::trackExcludedServers() {
	return DDTeamCollectionImpl::trackExcludedServers(this);
}

Future<Void> DDTeamCollection::updateNextWigglingStorageID() {
	return DDTeamCollectionImpl::updateNextWigglingStorageID(this);
}

Future<Void> DDTeamCollection::perpetualStorageWiggleIterator(AsyncVar<bool>& stopSignal,
                                                              FutureStream<Void> finishStorageWiggleSignal) {
	return DDTeamCollectionImpl::perpetualStorageWiggleIterator(this, &stopSignal, finishStorageWiggleSignal);
}

Future<Void> DDTeamCollection::clusterHealthCheckForPerpetualWiggle(int& extraTeamCount) {
	return DDTeamCollectionImpl::clusterHealthCheckForPerpetualWiggle(this, &extraTeamCount);
}

Future<Void> DDTeamCollection::perpetualStorageWiggler(AsyncVar<bool>& stopSignal,
                                                       PromiseStream<Void> finishStorageWiggleSignal) {
	return DDTeamCollectionImpl::perpetualStorageWiggler(this, &stopSignal, finishStorageWiggleSignal);
}

Future<Void> DDTeamCollection::monitorPerpetualStorageWiggle() {
	return DDTeamCollectionImpl::monitorPerpetualStorageWiggle(this);
}

Future<Void> DDTeamCollection::waitServerListChange(FutureStream<Void> serverRemoved,
                                                    DDEnabledState const& ddEnabledState) {
	return DDTeamCollectionImpl::waitServerListChange(this, serverRemoved, &ddEnabledState);
}

Future<Void> DDTeamCollection::waitHealthyZoneChange() {
	return DDTeamCollectionImpl::waitHealthyZoneChange(this);
}

Future<Void> DDTeamCollection::monitorStorageServerRecruitment() {
	return DDTeamCollectionImpl::monitorStorageServerRecruitment(this);
}

Future<Void> DDTeamCollection::initializeStorage(RecruitStorageReply candidateWorker,
                                                 DDEnabledState const& ddEnabledState,
                                                 bool recruitTss,
                                                 Reference<TSSPairState> tssState) {
	return DDTeamCollectionImpl::initializeStorage(this, candidateWorker, &ddEnabledState, recruitTss, tssState);
}

Future<Void> DDTeamCollection::storageRecruiter(
    Reference<IAsyncListener<RequestStream<RecruitStorageRequest>>> recruitStorage,
    DDEnabledState const& ddEnabledState) {
	return DDTeamCollectionImpl::storageRecruiter(this, recruitStorage, &ddEnabledState);
}

Future<Void> DDTeamCollection::updateReplicasKey(Optional<Key> dcId) {
	return DDTeamCollectionImpl::updateReplicasKey(this, dcId);
}

Future<Void> DDTeamCollection::serverGetTeamRequests(TeamCollectionInterface tci) {
	return DDTeamCollectionImpl::serverGetTeamRequests(this, tci);
}

Future<Void> DDTeamCollection::monitorHealthyTeams() {
	return DDTeamCollectionImpl::monitorHealthyTeams(this);
}

Future<UID> DDTeamCollection::getNextWigglingServerID() {
	std::vector<std::pair<Optional<Value>, Optional<Value>>> localityKeyValues;

	// NOTE: because normal \xff/conf change through `changeConfig` now will cause DD throw `movekeys_conflict()`
	// then recruit a new DD, we only need to read current configuration once
	if (configuration.perpetualStorageWiggleLocality != "0") {
		localityKeyValues = ParsePerpetualStorageWiggleLocality(configuration.perpetualStorageWiggleLocality);
	}
	return DDTeamCollectionImpl::getNextWigglingServerID(storageWiggler, localityKeyValues, this);
}

Future<Void> DDTeamCollection::readStorageWiggleMap() {
	return DDTeamCollectionImpl::readStorageWiggleMap(this);
}

Future<Void> DDTeamCollection::updateStorageMetadata(TCServerInfo* server) {
	return DDTeamCollectionImpl::updateStorageMetadata(this, server);
}

void DDTeamCollection::resetLocalitySet() {
	storageServerSet = makeReference<LocalityMap<UID>>();
	auto* storageServerMap = static_cast<LocalityMap<UID>*>(storageServerSet.getPtr());

	for (auto& it : server_info) {
		it.second->localityEntry =
		    storageServerMap->add(it.second->getLastKnownInterface().locality, &it.second->getId());
	}
}

int DDTeamCollection::getHighestTeamPriority(IsPrimary primaryRegion) const {
	if (teamCollections.empty()) {
		return -1;
	}
	int highestPriority = 0;
	bool foundRegion = false;
	for (const auto* collection : teamCollections) {
		if (collection == nullptr) {
			return -1;
		}
		if (collection->primary != primaryRegion) {
			continue;
		}
		foundRegion = true;
		if (!collection->initialFailureReactionDelay.isReady()) {
			return -1;
		}
		// Team health is independent of relocation admission and completion. Keep counting degraded teams
		// until their trackers are retired.
		int collectionPriority = -1;
		for (const auto& [priority, count] : collection->priority_teams) {
			if (count > 0) {
				collectionPriority = std::max(collectionPriority, priority);
			}
		}
		if (collectionPriority < 0) {
			return -1;
		}
		highestPriority = std::max(highestPriority, collectionPriority);
	}
	return foundRegion || (!primaryRegion && configuration.usableRegions <= 1) ? highestPriority : -1;
}

bool DDTeamCollection::isFailureMasked(const LocalityData& locality) const {
	const auto& zone = healthyZone.get();
	return zone.present() && (zone.get() == ignoreSSFailuresZoneString || locality.zoneId() == zone);
}

void DDTeamCollection::setServerStatus(UID id, ServerStatus status) {
	const auto& previous = server_status.get(id);
	if (status.initialized) {
		const bool changed = !previous.initialized || previous.isFailed != status.isFailed ||
		                     previous.readabilityEndpoint != status.readabilityEndpoint;
		status.readabilityChangedAt = changed ? now() : previous.readabilityChangedAt;
		if (changed) {
			auto server = server_info.find(id);
			if (server != server_info.end()) {
				server->second->resetStorageMetricsEvidence();
			}
		}
	}
	if (previous.initialized && !previous.isFailed &&
	    (status.isFailed || previous.readabilityEndpoint != status.readabilityEndpoint)) {
		shardsAffectedByTeamFailure->invalidateRemoteOnlyAvailability();
	}
	server_status.set(id, status);
}

Future<int> DDTeamCollection::sampleRemoteOnlyShardAvailability(double delaySeconds) {
	auto candidate = shardsAffectedByTeamFailure->nextRemoteOnlyRange();
	// Periodic tracing can run every event-loop turn. Limit metadata probes to one per second.
	constexpr double minProbeInterval = 1.0;
	co_await delay(primary && candidate.present() ? std::max(delaySeconds, minProbeInterval) : delaySeconds,
	               TaskPriority::FlushTrace);
	if (!candidate.present()) {
		co_return 0;
	}
	if (!primary) {
		co_return -1;
	}

	Optional<Key> verifiedEnd;
	int unavailable = -1;
	try {
		const double lookupStart = now();
		auto sources = co_await timeout(db->getSourceServersForFirstShard(*candidate, verifiedEnd),
		                                std::max(SERVER_KNOBS->DATA_DISTRIBUTION_LOGGING_INTERVAL, minProbeInterval),
		                                IDDTxnProcessor::RegisteredSources());
		bool allFailed = !sources.empty();
		for (const auto& source : sources) {
			if (!source.present()) {
				allFailed = false;
				continue;
			}
			bool knownFailed = false;
			for (const auto* collection : teamCollections) {
				if (collection) {
					const auto& status = collection->server_status.get(source->id());
					// The assignment can change before its reply arrives. Accept only liveness evidence that
					// was already in effect when the fresh assignment read started.
					if (!status.initialized || status.readabilityChangedAt >= lookupStart ||
					    status.readabilityEndpoint != source->getValue.getEndpoint() ||
					    collection->isFailureMasked(status.locality)) {
						continue;
					}
					const auto server = collection->server_info.find(source->id());
					if (server == collection->server_info.end() ||
					    server->second->getLastKnownInterface().getValue.getEndpoint() != status.readabilityEndpoint) {
						continue;
					}
					if (status.isFailed) {
						knownFailed |=
						    IFailureMonitor::failureMonitor().getState(source->waitFailure.getEndpoint()).isFailed();
					} else if (source->isAcceptingRequests() &&
					           server->second->hasStorageMetricsEvidenceBefore(lookupStart,
					                                                        shardsAffectedByTeamFailure)) {
						co_return shardsAffectedByTeamFailure->recordRemoteOnlyAvailability(verifiedEnd, 0);
					}
				}
			}
			allFailed &= knownFailed;
		}
		unavailable = allFailed ? 1 : -1;
	} catch (Error& e) {
		if (e.code() == error_code_actor_cancelled) {
			throw;
		}
		TraceEvent(SevWarn, "RemoteOnlyShardLocationError", distributorId).suppressFor(5.0).errorUnsuppressed(e);
	}
	co_return shardsAffectedByTeamFailure->recordRemoteOnlyAvailability(verifiedEnd, unavailable);
}

bool DDTeamCollection::satisfiesPolicy(const std::vector<Reference<TCServerInfo>>& team, int amount) const {
	std::vector<LocalityEntry> forcedEntries, resultEntries;
	if (amount == -1) {
		amount = team.size();
	}

	forcedEntries.reserve(amount);
	for (int i = 0; i < amount; i++) {
		forcedEntries.push_back(team[i]->localityEntry);
	}

	bool result = storageServerSet->selectReplicas(configuration.storagePolicy, forcedEntries, resultEntries);
	return result && resultEntries.empty();
}

DDTeamCollection::DDTeamCollection(DDTeamCollectionInitParams const& params)
  : db(params.db), doBuildTeams(true), lastBuildTeamsFailed(false), teamBuilder(Void()), lock(params.lock),
    output(params.output), unhealthyServers(0), storageWiggler(makeReference<StorageWiggler>(this)),
    processingWiggle(params.processingWiggle), shardsAffectedByTeamFailure(params.shardsAffectedByTeamFailure),
    initialFailureReactionDelay(
        delayed(params.readyToStart, SERVER_KNOBS->INITIAL_FAILURE_REACTION_DELAY, TaskPriority::DataDistribution)),
    initializationDoneActor(logOnCompletion(params.readyToStart && initialFailureReactionDelay)), recruitingStream(0),
    restartRecruiting(SERVER_KNOBS->DEBOUNCE_RECRUITING_DELAY), healthyTeamCount(0),
    zeroHealthyTeams(params.zeroHealthyTeams), optimalTeamCount(0), zeroOptimalTeams(true), isTssRecruiting(false),
    includedDCs(params.includedDCs), otherTrackedDCs(params.otherTrackedDCs),
    processingUnhealthy(params.processingUnhealthy), pipelineFull(params.pipelineFull),
    getAverageShardBytes(params.getAverageShardBytes),
    triggerStorageQueueRebalance(params.triggerStorageQueueRebalance), readyToStart(params.readyToStart),
    checkTeamDelay(delay(SERVER_KNOBS->CHECK_TEAM_DELAY, TaskPriority::DataDistribution)), badTeamRemover(Void()),
    checkInvalidLocalities(Void()), wrongStoreTypeRemover(Void()), clearHealthyZoneFuture(true),
    lowestUtilizationTeam(0), highestUtilizationTeam(0), getShardMetrics(params.getShardMetrics),
    getUnhealthyRelocationCount(params.getUnhealthyRelocationCount), removeFailedServer(params.removeFailedServer),
    ddTrackerStartingEventHolder(makeReference<EventCacheHolder>("DDTrackerStarting")),
    teamCollectionInfoEventHolder(makeReference<EventCacheHolder>("TeamCollectionInfo")),
    storageServerRecruitmentEventHolder(
        makeReference<EventCacheHolder>("StorageServerRecruitment_" + params.distributorId.toString())),
    primary(params.primary), distributorId(params.distributorId), underReplication(false),
    configuration(params.configuration), storageServerSet(new LocalityMap<UID>()),
    bulkLoadTaskCollection(params.bulkLoadTaskCollection) {

	if (!primary || configuration.usableRegions == 1) {
		TraceEvent("DDTrackerStarting", distributorId)
		    .detail("State", "Inactive")
		    .trackLatest(ddTrackerStartingEventHolder->trackingKey);
	}
	teamPivots = { .lastPivotValuesUpdate = 0,
		           .pivotAvailableSpaceRatio = SERVER_KNOBS->MIN_AVAILABLE_SPACE_RATIO,
		           .pivotCPU = SERVER_KNOBS->MAX_DEST_CPU_PERCENT,
		           .minTeamAvgCPU = std::numeric_limits<double>::max() };
}

DDTeamCollection::~DDTeamCollection() {
	TraceEvent("DDTeamCollectionDestructed", distributorId).detail("Primary", primary);
	// Signal that the object is being destroyed.
	shutdown.send(Void());

	// Cancel the teamBuilder to avoid creating new teams after teams are cancelled.
	teamBuilder.cancel();
	// TraceEvent("DDTeamCollectionDestructed", distributorId)
	//    .detail("Primary", primary)
	//    .detail("TeamBuilderDestroyed", server_info.size());

	// Other teamCollections also hold pointer to this teamCollection;
	// TeamTracker may access the destructed DDTeamCollection if we do not reset the pointer
	for (int i = 0; i < teamCollections.size(); i++) {
		if (teamCollections[i] != nullptr && teamCollections[i] != this) {
			for (int j = 0; j < teamCollections[i]->teamCollections.size(); ++j) {
				if (teamCollections[i]->teamCollections[j] == this) {
					teamCollections[i]->teamCollections[j] = nullptr;
				}
			}
		}
	}
	// Team tracker has pointers to DDTeamCollections both in primary and remote.
	// The following kills a reference cycle between the teamTracker actor and the TCTeamInfo that both holds and is
	// held by the actor It also ensures that the trackers are done fiddling with healthyTeamCount before we free
	// this
	for (auto& team : teams) {
		team->tracker.cancel();
	}
	// The commented TraceEvent log is useful in detecting what is running during the destruction
	// TraceEvent("DDTeamCollectionDestructed", distributorId)
	//     .detail("Primary", primary)
	//     .detail("TeamTrackerDestroyed", teams.size());
	for (auto& badTeam : badTeams) {
		badTeam->tracker.cancel();
	}

	for (auto& largeTeam : largeTeams) {
		largeTeam->tracker.cancel();
	}

	// TraceEvent("DDTeamCollectionDestructed", distributorId)
	//     .detail("Primary", primary)
	//     .detail("BadTeamTrackerDestroyed", badTeams.size());
	// The following makes sure that, even if a reference to a team is held in the DD Queue, the tracker will be
	// stopped
	//  before the server_status map to which it has a pointer, is destroyed.
	for (auto& [_, info] : server_and_tss_info) {
		info->cancel();
	}

	storageWiggler->teamCollection = nullptr;
	// TraceEvent("DDTeamCollectionDestructed", distributorId)
	//    .detail("Primary", primary)
	//    .detail("ServerTrackerDestroyed", server_info.size());
}

void DDTeamCollection::addLaggingStorageServer(Key zoneId) {
	lagging_zones[zoneId]++;
	if (lagging_zones.size() > std::max(1, configuration.storageTeamSize - 1) && !disableFailingLaggingServers.get())
		disableFailingLaggingServers.set(true);
}

void DDTeamCollection::removeLaggingStorageServer(Key zoneId) {
	auto iter = lagging_zones.find(zoneId);
	ASSERT(iter != lagging_zones.end());
	iter->second--;
	ASSERT_GE(iter->second, 0);
	if (iter->second == 0)
		lagging_zones.erase(iter);
	if (lagging_zones.size() <= std::max(1, configuration.storageTeamSize - 1) && disableFailingLaggingServers.get())
		disableFailingLaggingServers.set(false);
}

bool DDTeamCollection::isWigglePausedServer(const UID& server) const {
	return pauseWiggle && pauseWiggle->get() && wigglingId == server;
}

std::vector<UID> DDTeamCollection::getRandomHealthyTeam(const UID& excludeServer) {
	std::vector<int> candidates, backup;
	for (int i = 0; i < teams.size(); ++i) {
		if (teams[i]->isHealthy() && !teams[i]->hasServer(excludeServer)) {
			candidates.push_back(i);
		} else if (teams[i]->size() - (teams[i]->hasServer(excludeServer) ? 1 : 0) > 0) {
			// If a team has at least one other server besides excludeServer, select it
			// as a backup candidate.
			backup.push_back(i);
		}
	}

	// Prefer a healthy team not containing excludeServer.
	if (!candidates.empty()) {
		return teams[candidates[deterministicRandom()->randomInt(0, candidates.size())]]->getServerIDs();
	} else if (!backup.empty()) {
		// The backup choice is a team with at least one server besides excludeServer, in this
		// case, the team will be possibly relocated to a healthy destination later by DD.
		std::vector<UID> servers = teams[backup[deterministicRandom()->randomInt(0, backup.size())]]->getServerIDs();
		std::vector<UID> res;
		for (const UID& id : servers) {
			if (id != excludeServer) {
				res.push_back(id);
			}
		}
		TraceEvent("FoundNonoptimalTeamForDroppedShard", excludeServer).detail("Team", describe(res));
		return res;
	}

	return std::vector<UID>();
}

int64_t DDTeamCollection::getDebugTotalDataInFlight() const {
	int64_t total = 0;
	for (const auto& [_, server] : server_info) {
		total += server->getDataInFlightToServer();
	}
	return total;
}

bool DDTeamCollection::isValidLocality(Reference<IReplicationPolicy> storagePolicy,
                                       const LocalityData& locality) const {
	// Future: Once we add simulation test that misconfigure a cluster, such as not setting some locality entries,
	// DD_VALIDATE_LOCALITY should always be true. Otherwise, simulation test may fail.
	if (!SERVER_KNOBS->DD_VALIDATE_LOCALITY) {
		// Disable the checking if locality is valid
		return true;
	}

	std::set<std::string> replicationPolicyKeys = storagePolicy->attributeKeys();
	for (auto& policy : replicationPolicyKeys) {
		if (!locality.isPresent(policy)) {
			return false;
		}
	}

	return true;
}

void DDTeamCollection::evaluateTeamQuality() const {
	int teamCount = teams.size(), serverCount = allServers.size();
	double teamsPerServer = (double)teamCount * configuration.storageTeamSize / serverCount;
	const int targetTeamNumPerServer =
	    (SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER * (configuration.storageTeamSize + 1)) / 2;
	ASSERT_EQ(serverCount, server_info.size());

	int minTeams = std::numeric_limits<int>::max();
	int maxTeams = std::numeric_limits<int>::min();
	double varTeams = 0;

	std::map<Optional<Standalone<StringRef>>, int> machineTeams;
	for (const auto& [id, info] : server_info) {
		if (!server_status.get(id).isUnhealthy()) {
			int stc = info->getTeams().size();
			minTeams = std::min(minTeams, stc);
			maxTeams = std::max(maxTeams, stc);
			varTeams += (stc - teamsPerServer) * (stc - teamsPerServer);
			machineTeams[info->getLastKnownInterface().locality.zoneId()] += stc;
			// Check invariant: if latest buildTeam succeeds, then each server must have at least
			// targetTeamNumPerServer serverTeams
			// lastBuildTeamsFailed is set only when (1) machine count is less than configured team size;
			// (2) Not find any server team candidates when creating server team; (3) failed to add machine team
			if (SERVER_KNOBS->DD_VALIDATE_SERVER_TEAM_COUNT_AFTER_BUILD_TEAM && !lastBuildTeamsFailed &&
			    stc < targetTeamNumPerServer) {
				TraceEvent(SevError, "NewAddServerNotMatchTargetSTCount", distributorId)
				    .detail("CurrentServerTeams", stc)
				    .detail("TargetServerTeams", targetTeamNumPerServer);
			}
		}
	}
	varTeams /= teamsPerServer * teamsPerServer;

	int minMachineTeams = std::numeric_limits<int>::max();
	int maxMachineTeams = std::numeric_limits<int>::min();
	for (auto m = machineTeams.begin(); m != machineTeams.end(); ++m) {
		minMachineTeams = std::min(minMachineTeams, m->second);
		maxMachineTeams = std::max(maxMachineTeams, m->second);
	}

	TraceEvent(minTeams > 0 ? SevInfo : SevWarn, "DataDistributionTeamQuality", distributorId)
	    .detail("Servers", serverCount)
	    .detail("Teams", teamCount)
	    .detail("TeamsPerServer", teamsPerServer)
	    .detail("Variance", varTeams / serverCount)
	    .detail("ServerMinTeams", minTeams)
	    .detail("ServerMaxTeams", maxTeams)
	    .detail("MachineMinTeams", minMachineTeams)
	    .detail("MachineMaxTeams", maxMachineTeams);
}

int DDTeamCollection::overlappingMembers(const std::vector<UID>& team) const {
	if (team.empty()) {
		return 0;
	}

	int maxMatchingServers = 0;
	const UID& serverID = team[0];
	const auto it = server_info.find(serverID);
	ASSERT(it != server_info.end());
	const auto& usedTeams = it->second->getTeams();
	for (const auto& usedTeam : usedTeams) {
		auto used = usedTeam->getServerIDs();
		int teamIdx = 0;
		int usedIdx = 0;
		int matchingServers = 0;
		while (teamIdx < team.size() && usedIdx < used.size()) {
			if (team[teamIdx] == used[usedIdx]) {
				matchingServers++;
				teamIdx++;
				usedIdx++;
			} else if (team[teamIdx] < used[usedIdx]) {
				teamIdx++;
			} else {
				usedIdx++;
			}
		}
		ASSERT_GT(matchingServers, 0);
		maxMatchingServers = std::max(maxMatchingServers, matchingServers);
		if (maxMatchingServers == team.size()) {
			return maxMatchingServers;
		}
	}

	return maxMatchingServers;
}

int DDTeamCollection::overlappingMachineMembers(std::vector<Standalone<StringRef>> const& team) const {
	if (team.empty()) {
		return 0;
	}

	int maxMatchingServers = 0;
	auto it = machine_info.find(team[0]);
	ASSERT(it != machine_info.end());
	auto const& machineTeams = it->second->machineTeams;
	for (auto const& usedTeam : machineTeams) {
		auto used = usedTeam->getMachineIDs();
		int teamIdx = 0;
		int usedIdx = 0;
		int matchingServers = 0;
		while (teamIdx < team.size() && usedIdx < used.size()) {
			if (team[teamIdx] == used[usedIdx]) {
				matchingServers++;
				teamIdx++;
				usedIdx++;
			} else if (team[teamIdx] < used[usedIdx]) {
				teamIdx++;
			} else {
				usedIdx++;
			}
		}
		ASSERT_GT(matchingServers, 0);
		maxMatchingServers = std::max(maxMatchingServers, matchingServers);
		if (maxMatchingServers == team.size()) {
			return maxMatchingServers;
		}
	}

	return maxMatchingServers;
}

void DDTeamCollection::cleanupLargeTeams() {
	for (int t = 0; t < std::min<int>(largeTeams.size(), SERVER_KNOBS->DD_MAXIMUM_LARGE_TEAM_CLEANUP); t++) {
		if (!shardsAffectedByTeamFailure->hasShards(
		        ShardsAffectedByTeamFailure::Team(largeTeams[t]->getServerIDs(), primary))) {
			largeTeams[t]->tracker.cancel();
			largeTeams[t--] = largeTeams.back();
			largeTeams.pop_back();
		}
	}
}

int DDTeamCollection::maxLargeTeamSize() const {
	std::vector<Reference<TCServerInfo>> healthy;
	for (auto& [serverID, server] : server_info) {
		if (!server_status.get(serverID).isUnhealthy()) {
			healthy.push_back(server);
		}
	}

	if (!satisfiesPolicy(healthy)) {
		return -1;
	}
	return healthy.size();
}

struct ServerPriority {
	int healthyShards = 0;
	int unhealthyShards = 0;
	int64_t loadBytes = std::numeric_limits<int64_t>::max();
	UID id;
	Reference<TCServerInfo> info;

	ServerPriority() = default;
	ServerPriority(int healthyShards, int unhealthyShards, int64_t loadBytes, UID id, Reference<TCServerInfo> info)
	  : healthyShards(healthyShards), unhealthyShards(unhealthyShards), loadBytes(loadBytes), id(id), info(info) {}

	bool operator<(ServerPriority const& r) const {
		if (healthyShards != r.healthyShards) {
			return healthyShards < r.healthyShards;
		} else if (unhealthyShards != r.unhealthyShards) {
			return unhealthyShards < r.unhealthyShards;
		} else if (loadBytes != r.loadBytes) {
			return loadBytes < r.loadBytes;
		} else {
			return id < r.id;
		}
	}
};

Reference<TCTeamInfo> DDTeamCollection::buildLargeTeam(int teamSize) {
	cleanupLargeTeams();

	std::map<UID, ServerPriority> server_priority;
	for (auto& [serverID, server] : server_info) {
		if (!server_status.get(serverID).isUnhealthy()) {
			server_priority[serverID] =
			    ServerPriority(0,
			                   0,
			                   server->metricsPresent() ? server->loadBytes() : std::numeric_limits<int64_t>::max(),
			                   serverID,
			                   server);
		}
	}

	int totalShardCount = 0;
	for (auto& team : largeTeams) {
		const auto servers = team->getServerIDs();
		const int shardCount =
		    shardsAffectedByTeamFailure->getNumberOfShards(ShardsAffectedByTeamFailure::Team(servers, primary));
		totalShardCount += shardCount;
		if (team->isHealthy()) {
			for (auto& it : servers) {
				auto f = server_priority.find(it);
				if (f != server_priority.end()) {
					f->second.healthyShards += shardCount;
				}
			}
		} else {
			for (auto& it : servers) {
				auto f = server_priority.find(it);
				if (f != server_priority.end()) {
					f->second.unhealthyShards += shardCount;
				}
			}
		}
	}

	if (totalShardCount >= SERVER_KNOBS->DD_MAX_SHARDS_ON_LARGE_TEAMS) {
		TraceEvent(SevWarnAlways, "TooManyShardsOnLargeTeams", distributorId)
		    .suppressFor(1.0)
		    .detail("TeamCount", largeTeams.size())
		    .detail("ShardCount", totalShardCount);
		return Reference<TCTeamInfo>();
	}

	// The set of all healthy servers sorted so the most desirable option is first in the list
	std::vector<ServerPriority> sortedServers;

	sortedServers.reserve(server_priority.size());
	for (auto& it : server_priority) {
		sortedServers.emplace_back(it.second);
	}
	std::sort(sortedServers.begin(), sortedServers.end());

	std::set<UID> serverIds;
	std::vector<Reference<TCServerInfo>> candidateTeam;
	for (int i = 0; i < sortedServers.size(); i++) {
		if (candidateTeam.size() >= teamSize && satisfiesPolicy(candidateTeam)) {
			break;
		}
		candidateTeam.push_back(sortedServers[i].info);
	}
	if (candidateTeam.size() <= configuration.storageTeamSize || !satisfiesPolicy(candidateTeam)) {
		TraceEvent(SevWarnAlways, "TooFewServersForLargeTeam", distributorId)
		    .suppressFor(1.0)
		    .detail("TeamSize", candidateTeam.size())
		    .detail("Desired", teamSize)
		    .detail("SatisfiesPolicy", satisfiesPolicy(candidateTeam));
		return Reference<TCTeamInfo>();
	} else if (candidateTeam.size() > teamSize) {
		Reference<LocalitySet> tempSet = makeReference<LocalityMap<UID>>();
		auto* tempMap = static_cast<LocalityMap<UID>*>(tempSet.getPtr());
		tempSet->clear();
		for (auto& it : candidateTeam) {
			tempMap->add(it->getLastKnownInterface().locality, &it->getId());
		}

		std::vector<LocalityEntry> resultEntries, forcedEntries;
		bool result = tempSet->selectReplicas(configuration.storagePolicy, forcedEntries, resultEntries);
		ASSERT(result && resultEntries.size() == configuration.storageTeamSize);

		for (auto& it : resultEntries) {
			serverIds.insert(*tempMap->getObject(it));
		}
		for (int i = 0; i < sortedServers.size(); i++) {
			if (serverIds.size() >= teamSize) {
				break;
			}
			serverIds.insert(sortedServers[i].id);
		}
	} else {
		for (auto& it : candidateTeam) {
			serverIds.insert(it->getId());
		}
	}

	const std::vector<UID> serverIDVector(serverIds.begin(), serverIds.end());
	for (int t = 0; t < largeTeams.size(); t++) {
		if (largeTeams[t]->getServerIDs() == serverIDVector) {
			return largeTeams[t];
		}
	}

	candidateTeam.clear();
	for (auto& it : serverIds) {
		candidateTeam.push_back(server_info[it]);
	}
	auto teamInfo = makeReference<TCTeamInfo>(candidateTeam);
	teamInfo->tracker = teamTracker(teamInfo, IsBadTeam::False, IsRedundantTeam::False);
	largeTeams.push_back(teamInfo);
	return teamInfo;
}

void DDTeamCollection::addTeam(std::vector<UID> const& team, IsInitialTeam isInitialTeam) {
	std::vector<Reference<TCServerInfo>> newTeamServers;
	for (auto const& serverID : team) {
		if (auto server = server_info.find(serverID); server != server_info.end()) {
			newTeamServers.push_back(server->second);
		}
	}

	addTeam(newTeamServers, isInitialTeam);
}

void DDTeamCollection::addTeam(std::set<UID> const& team, IsInitialTeam isInitialTeam) {
	addTeam(std::vector<UID>(team.begin(), team.end()), isInitialTeam);
}

void DDTeamCollection::addTeam(const std::vector<Reference<TCServerInfo>>& newTeamServers,
                               IsInitialTeam isInitialTeam,
                               IsRedundantTeam redundantTeam,
                               double checkTeamDelay) {
	auto teamInfo = makeReference<TCTeamInfo>(newTeamServers);

	// Move satisfiesPolicy to the end for performance benefit
	auto badTeam = IsBadTeam{ redundantTeam || !satisfiesPolicy(teamInfo->getServers()) ||
		                      (!ddLargeTeamEnabled() && teamInfo->size() != configuration.storageTeamSize) };

	if (!badTeam) {
		// A rebuilt team owns the same shard mappings as its old bad-team entries. Keeping both
		// trackers alive can repeatedly relocate a shard to itself.
		for (size_t i = 0; i < badTeams.size();) {
			if (badTeams[i]->getServerIDs() != teamInfo->getServerIDs()) {
				++i;
				continue;
			}
			auto obsoleteTeam = badTeams[i];
			badTeams[i] = badTeams.back();
			badTeams.pop_back();
			obsoleteTeam->tracker.cancel();
		}
	}

	teamInfo->tracker = teamTracker(teamInfo, badTeam, redundantTeam, checkTeamDelay);
	// ASSERT( teamInfo->serverIDs.size() > 0 ); //team can be empty at DB initialization
	if (badTeam) {
		badTeams.push_back(teamInfo);
		return;
	}

	if (teamInfo->size() > configuration.storageTeamSize) {
		largeTeams.push_back(teamInfo);
		return;
	}

	// For a good team, we add it to teams and create machine team for it when necessary
	teams.push_back(teamInfo);
	teamsByServerIDs[teamInfo->getServerIDsStr()] = teamInfo;
	for (auto& server : newTeamServers) {
		server->addTeam(teamInfo);
	}

	// Find or create machine team for the server team
	// Add the reference of machineTeam (with machineIDs) into process team
	std::vector<Standalone<StringRef>> machineIDs;
	for (auto& server : newTeamServers) {
		ASSERT_WE_THINK(server->machine.isValid());
		machineIDs.push_back(server->machine->machineID);
	}
	sort(machineIDs.begin(), machineIDs.end());
	Reference<TCMachineTeamInfo> machineTeamInfo = findMachineTeam(machineIDs);

	// A team is not initial team if it is added by addTeamsBestOf() which always create a team with correct size
	// A non-initial team must have its machine team created and its size must be correct
	ASSERT(isInitialTeam || machineTeamInfo.isValid());

	// Create a machine team if it does not exist
	// Note an initial team may be added at init() even though the team size is not storageTeamSize
	if (!machineTeamInfo.isValid() && !machineIDs.empty()) {
		machineTeamInfo = addMachineTeam(machineIDs.begin(), machineIDs.end());
	}

	if (!machineTeamInfo.isValid()) {
		TraceEvent(SevWarn, "AddTeamWarning")
		    .detail("NotFoundMachineTeam", "OKIfTeamIsEmpty")
		    .detail("TeamInfo", teamInfo->getDesc());
	}

	teamInfo->machineTeam = machineTeamInfo;
	machineTeamInfo->addServerTeam(teamInfo);
	if (g_network->isSimulated()) {
		// Update server team information for consistency check in simulation
		traceTeamCollectionInfo();
	}
}

Reference<TCMachineTeamInfo> DDTeamCollection::addMachineTeam(std::vector<Reference<TCMachineInfo>> machines) {
	auto machineTeamInfo = makeReference<TCMachineTeamInfo>(machines);
	machineTeams.push_back(machineTeamInfo);

	// Assign machine teams to machine
	for (const auto& machine : machines) {
		// A machine's machineTeams vector should not hold duplicate machineTeam members
		ASSERT_WE_THINK(std::count(machine->machineTeams.begin(), machine->machineTeams.end(), machineTeamInfo) == 0);
		machine->machineTeams.push_back(machineTeamInfo);
	}

	return machineTeamInfo;
}

Reference<TCMachineTeamInfo> DDTeamCollection::addMachineTeam(std::vector<Standalone<StringRef>>::iterator begin,
                                                              std::vector<Standalone<StringRef>>::iterator end) {
	std::vector<Reference<TCMachineInfo>> machines;

	for (auto i = begin; i != end; ++i) {
		if (machine_info.find(*i) != machine_info.end()) {
			machines.push_back(machine_info[*i]);
		} else {
			TraceEvent(SevWarn, "AddMachineTeamError").detail("ZoneIDNotExist", i->contents().toString());
		}
	}

	return addMachineTeam(machines);
}

int DDTeamCollection::constructMachinesFromServers() {
	int totalServerIndex = 0;
	for (auto& [serverID, server] : server_info) {
		if (!server_status.get(serverID).isUnhealthy()) {
			checkAndCreateMachine(server);
			totalServerIndex++;
		}
	}

	return totalServerIndex;
}

void DDTeamCollection::traceConfigInfo() const {
	TraceEvent("DDConfig", distributorId)
	    .detail("StorageTeamSize", configuration.storageTeamSize)
	    .detail("DesiredTeamsPerServer", SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER)
	    .detail("MaxTeamsPerServer", SERVER_KNOBS->MAX_TEAMS_PER_SERVER)
	    .detail("StoreType", configuration.storageServerStoreType);
}

void DDTeamCollection::traceServerTeamInfo() const {
	int i = 0;

	TraceEvent("ServerTeamInfo", distributorId).detail("Size", teams.size());
	for (auto& team : teams) {
		TraceEvent("ServerTeamInfo", distributorId)
		    .detail("TeamIndex", i++)
		    .detail("Healthy", team->isHealthy())
		    .detail("TeamSize", team->size())
		    .detail("MemberIDs", team->getServerIDsStr())
		    .detail("TeamID", team->getTeamID());
	}
}

void DDTeamCollection::traceMachineInfo() const {
	int i = 0;

	TraceEvent("MachineInfo").detail("Size", machine_info.size());
	for (auto& [machineName, machineInfo] : machine_info) {
		TraceEvent("MachineInfo", distributorId)
		    .detail("MachineInfoIndex", i++)
		    .detail("Healthy", isMachineHealthy(machineInfo))
		    .detail("ZoneID", machineName.contents().toString())
		    .detail("MachineTeamOwned", machineInfo->machineTeams.size())
		    .detail("ServerNumOnMachine", machineInfo->serversOnMachine.size())
		    .detail("ServersID", machineInfo->getServersIDStr());
	}
}

void DDTeamCollection::traceMachineTeamInfo() const {
	int i = 0;

	TraceEvent("MachineTeamInfo", distributorId).detail("Size", machineTeams.size());
	for (auto& team : machineTeams) {
		TraceEvent("MachineTeamInfo", distributorId)
		    .detail("TeamIndex", i++)
		    .detail("ZoneIDs", team->getMachineIDsStr())
		    .detail("ServerTeams", team->getServerTeams().size());
	}
}

void DDTeamCollection::traceLocalityArrayIndexName() const {
	TraceEvent("LocalityRecordKeyName").detail("Size", machineLocalityMap._keymap->_lookuparray.size());
	for (int i = 0; i < machineLocalityMap._keymap->_lookuparray.size(); ++i) {
		TraceEvent("LocalityRecordKeyIndexName")
		    .detail("KeyIndex", i)
		    .detail("KeyName", machineLocalityMap._keymap->_lookuparray[i]);
	}
}

void DDTeamCollection::traceMachineLocalityMap() const {
	int i = 0;

	TraceEvent("MachineLocalityMap", distributorId).detail("Size", machineLocalityMap.size());
	for (auto& uid : machineLocalityMap.getObjects()) {
		Reference<LocalityRecord> record = machineLocalityMap.getRecord(i);
		if (record.isValid()) {
			TraceEvent("MachineLocalityMap", distributorId)
			    .detail("LocalityIndex", i++)
			    .detail("UID", uid->toString())
			    .detail("LocalityRecord", record->toString());
		} else {
			TraceEvent("MachineLocalityMap")
			    .detail("LocalityIndex", i++)
			    .detail("UID", uid->toString())
			    .detail("LocalityRecord", "[NotFound]");
		}
	}
}

void DDTeamCollection::traceAllInfo(bool shouldPrint) const {

	if (!shouldPrint)
		return;
	// Record all team collections IDs
	for (int i = 0; i < teamCollections.size(); ++i) {
		if (teamCollections[i] != nullptr) {
			TraceEvent("TraceAllInfo", distributorId)
			    .detail("TeamCollectionIndex", i)
			    .detail("Primary", teamCollections[i]->primary);
		}
	}

	// TODO: flush trace log to avoid trace buffer overflow when DD has too many servers and teams
	TraceEvent("TraceAllInfo", distributorId).detail("Primary", primary);
	traceConfigInfo();
	traceServerInfo();
	traceServerTeamInfo();
	traceMachineInfo();
	traceMachineTeamInfo();
	traceLocalityArrayIndexName();
	traceMachineLocalityMap();
}

void DDTeamCollection::rebuildMachineLocalityMap() {
	machineLocalityMap.clear();
	for (auto& [_, machine] : machine_info) {
		if (machine->serversOnMachine.empty()) {
			TraceEvent(SevWarn, "RebuildMachineLocalityMapError")
			    .detail("MachineID", machine->machineID.toString())
			    .detail("NumServersOnMachine", 0);
			continue;
		}
		if (!isMachineHealthy(machine)) {
			continue;
		}
		Reference<TCServerInfo> representativeServer = machine->serversOnMachine[0];
		auto& locality = representativeServer->getLastKnownInterface().locality;
		if (!isValidLocality(configuration.storagePolicy, locality)) {
			TraceEvent(SevWarn, "RebuildMachineLocalityMapError")
			    .detail("MachineID", machine->machineID.toString())
			    .detail("InvalidLocality", locality.toString());
			continue;
		}
		const LocalityEntry& localityEntry = machineLocalityMap.add(locality, &representativeServer->getId());
		machine->localityEntry = localityEntry;
	}
}

int DDTeamCollection::addBestMachineTeams(int machineTeamsToBuild) {
	int addedMachineTeams = 0;

	ASSERT_GE(machineTeamsToBuild, 0);
	// The number of machines is always no smaller than the storageTeamSize in a correct configuration
	ASSERT_GE(machine_info.size(), configuration.storageTeamSize);
	// Future: Consider if we should overbuild more machine teams to
	// allow machineTeamRemover() to get a more balanced machine teams per machine

	// Step 1: Create machineLocalityMap which will be used in building machine team
	rebuildMachineLocalityMap();

	// Add a team in each iteration
	while (addedMachineTeams < machineTeamsToBuild || notEnoughMachineTeamsForAMachine()) {
		// Step 2: Get least used machines from which we choose machines as a machine team
		std::vector<Reference<TCMachineInfo>> leastUsedMachines; // A less used machine has less number of teams
		int minTeamCount = std::numeric_limits<int>::max();
		for (auto& machine : machine_info) {
			// Skip invalid machine whose representative server is not in server_info
			ASSERT_WE_THINK(server_info.find(machine.second->serversOnMachine[0]->getId()) != server_info.end());
			// Skip unhealthy machines
			if (!isMachineHealthy(machine.second))
				continue;
			// Skip machine with incomplete locality
			if (!isValidLocality(configuration.storagePolicy,
			                     machine.second->serversOnMachine[0]->getLastKnownInterface().locality)) {
				continue;
			}

			// Invariant: We only create correct size machine teams.
			// When configuration (e.g., team size) is changed, the DDTeamCollection will be destroyed and rebuilt
			// so that the invariant will not be violated.
			int teamCount = machine.second->machineTeams.size();

			if (teamCount < minTeamCount) {
				leastUsedMachines.clear();
				minTeamCount = teamCount;
			}
			if (teamCount == minTeamCount) {
				leastUsedMachines.push_back(machine.second);
			}
		}

		std::vector<UID*> team;
		std::vector<LocalityEntry> forcedAttributes;
		std::vector<UID*> bestTeam;
		int bestScore = std::numeric_limits<int>::max();
		int maxAttempts = SERVER_KNOBS->BEST_OF_AMT; // BEST_OF_AMT = 4
		for (int i = 0; i < maxAttempts && i < 100; ++i) {
			// Step 3: Create a representative process for each machine.
			// Construct forcedAttribute from leastUsedMachines.
			// We will use forcedAttribute to call existing function to form a team
			if (!leastUsedMachines.empty()) {
				forcedAttributes.clear();
				// Randomly choose 1 least used machine
				Reference<TCMachineInfo> tcMachineInfo = deterministicRandom()->randomChoice(leastUsedMachines);
				ASSERT(!tcMachineInfo->serversOnMachine.empty());
				LocalityEntry process = tcMachineInfo->localityEntry;
				forcedAttributes.push_back(process);
				TraceEvent("ChosenMachine")
				    .suppressFor(30.0)
				    .detail("ZoneID", tcMachineInfo->machineID)
				    .detail("LeaseUsedMachinesSize", leastUsedMachines.size())
				    .detail("ForcedAttributesSize", forcedAttributes.size());
			} else {
				// when leastUsedMachine is empty, we will never find a team later, so we can simply return.
				return addedMachineTeams;
			}

			// Choose a team that balances the # of teams per server among the teams
			// that have the least-utilized server
			team.clear();
			ASSERT_WE_THINK(forcedAttributes.size() == 1);
			// Step 4: Reuse Policy's selectReplicas() to create team for the representative process.
			auto success = machineLocalityMap.selectReplicas(configuration.storagePolicy, forcedAttributes, team);
			// NOTE: selectReplicas() should always return success when storageTeamSize = 1
			ASSERT_WE_THINK(configuration.storageTeamSize > 1 || (configuration.storageTeamSize == 1 && success));
			if (!success) {
				continue; // Try up to maxAttempts, since next time we may choose a different forcedAttributes
			}
			ASSERT_GT(forcedAttributes.size(), 0);
			team.push_back((UID*)machineLocalityMap.getObject(forcedAttributes[0]));

			// selectReplicas() may NEVER return server not in server_info.
			for (auto& pUID : team) {
				ASSERT_WE_THINK(server_info.find(*pUID) != server_info.end());
			}

			// selectReplicas() should always return a team with correct size. otherwise, it has a bug
			ASSERT_EQ(team.size(), configuration.storageTeamSize);

			int score = 0;
			std::vector<Standalone<StringRef>> machineIDs;
			for (auto process = team.begin(); process != team.end(); process++) {
				Reference<TCServerInfo> server = server_info[**process];
				score += server->machine->machineTeams.size();
				Standalone<StringRef> zone_id = server->getLastKnownInterface().locality.zoneId().get();
				machineIDs.push_back(zone_id);
			}

			// Only choose healthy machines into machine team
			ASSERT_WE_THINK(isMachineTeamHealthy(machineIDs));

			std::sort(machineIDs.begin(), machineIDs.end());
			int overlap = overlappingMachineMembers(machineIDs);
			if (overlap == machineIDs.size()) {
				maxAttempts += 1;
				continue;
			}
			score += SERVER_KNOBS->DD_OVERLAP_PENALTY * overlap;

			// SOMEDAY: randomly pick one from teams with the lowest score
			if (score < bestScore) {
				// bestTeam is the team which has the smallest number of teams its team members belong to.
				bestTeam = team;
				bestScore = score;
			}
		}

		// bestTeam should be a new valid team to be added into machine team now
		// Step 5: Restore machine from its representative process team and get the machine team
		if (bestTeam.size() == configuration.storageTeamSize) {
			// machineIDs is used to quickly check if the machineIDs belong to an existed team
			// machines keep machines reference for performance benefit by avoiding looking up machine by machineID
			std::vector<Reference<TCMachineInfo>> machines;
			for (auto process = bestTeam.begin(); process < bestTeam.end(); process++) {
				Reference<TCMachineInfo> machine = server_info[**process]->machine;
				machines.push_back(machine);
			}

			addMachineTeam(machines);
			addedMachineTeams++;
		} else {
			// When too many teams exist in simulation, traceAllInfo will buffer too many trace logs before
			// trace has a chance to flush its buffer, which causes assertion failure.
			traceAllInfo(!g_network->isSimulated());
			TraceEvent(SevWarn, "BuildTeamsLastBuildTeamsFailed", distributorId)
			    .detail("Primary", primary)
			    .detail("Reason", "Unable to make desired machineTeams")
			    .detail("Hint", "Check TraceAllInfo event");
			lastBuildTeamsFailed = true;
			break;
		}
	}

	return addedMachineTeams;
}

Reference<TCServerInfo> DDTeamCollection::findOneLeastUsedServer() const {
	std::vector<Reference<TCServerInfo>> leastUsedServers;
	int minTeams = std::numeric_limits<int>::max();
	for (auto& [serverID, server] : server_info) {
		// Only pick healthy server, which is not failed or excluded.
		if (server_status.get(serverID).isUnhealthy())
			continue;
		if (!isValidLocality(configuration.storagePolicy, server->getLastKnownInterface().locality))
			continue;

		int numTeams = server->getTeams().size();
		if (numTeams < minTeams) {
			minTeams = numTeams;
			leastUsedServers.clear();
		}
		if (minTeams == numTeams) {
			leastUsedServers.push_back(server);
		}
	}

	if (leastUsedServers.empty()) {
		// If we cannot find a healthy server with valid locality
		TraceEvent("NoHealthyAndValidLocalityServers")
		    .detail("Servers", server_info.size())
		    .detail("UnhealthyServers", unhealthyServers);
		return Reference<TCServerInfo>();
	} else {
		return deterministicRandom()->randomChoice(leastUsedServers);
	}
}

Reference<TCMachineTeamInfo> DDTeamCollection::findOneRandomMachineTeam(TCServerInfo const& chosenServer) const {
	if (!chosenServer.machine->machineTeams.empty()) {
		std::vector<Reference<TCMachineTeamInfo>> healthyMachineTeamsForChosenServer;
		for (auto& mt : chosenServer.machine->machineTeams) {
			if (isMachineTeamHealthy(*mt)) {
				healthyMachineTeamsForChosenServer.push_back(mt);
			}
		}
		if (!healthyMachineTeamsForChosenServer.empty()) {
			return deterministicRandom()->randomChoice(healthyMachineTeamsForChosenServer);
		}
	}

	// If we cannot find a healthy machine team
	TraceEvent("NoHealthyMachineTeamForServer")
	    .detail("ServerID", chosenServer.getId())
	    .detail("MachineTeams", chosenServer.machine->machineTeams.size());
	return Reference<TCMachineTeamInfo>();
}

bool DDTeamCollection::isOnSameMachineTeam(TCTeamInfo const& team) const {
	std::vector<Standalone<StringRef>> machineIDs;
	for (const auto& server : team.getServers()) {
		if (!server->machine.isValid())
			return false;
		machineIDs.push_back(server->machine->machineID);
	}
	std::sort(machineIDs.begin(), machineIDs.end());

	int numExistence = 0;
	for (const auto& server : team.getServers()) {
		for (const auto& candidateMachineTeam : server->machine->machineTeams) {
			if (candidateMachineTeam->matches(machineIDs)) {
				numExistence++;
				break;
			}
		}
	}
	return (numExistence == team.size());
}

bool DDTeamCollection::sanityCheckTeams() const {
	for (auto& team : teams) {
		if (!isOnSameMachineTeam(*team)) {
			return false;
		}
	}

	return true;
}

int DDTeamCollection::calculateHealthyServerCount() const {
	int serverCount = 0;
	for (const auto& [id, _] : server_info) {
		if (!server_status.get(id).isUnhealthy()) {
			++serverCount;
		}
	}
	return serverCount;
}

int DDTeamCollection::calculateHealthyMachineCount() const {
	int totalHealthyMachineCount = 0;
	for (auto& m : machine_info) {
		if (isMachineHealthy(m.second)) {
			++totalHealthyMachineCount;
		}
	}

	return totalHealthyMachineCount;
}

std::pair<int64_t, int64_t> DDTeamCollection::calculateMinMaxServerTeamsOnServer() const {
	int64_t minTeams = std::numeric_limits<int64_t>::max();
	int64_t maxTeams = 0;
	for (auto& [serverID, server] : server_info) {
		if (server_status.get(serverID).isUnhealthy()) {
			continue;
		}
		minTeams = std::min((int64_t)server->getTeams().size(), minTeams);
		maxTeams = std::max((int64_t)server->getTeams().size(), maxTeams);
	}
	return std::make_pair(minTeams, maxTeams);
}

std::pair<int64_t, int64_t> DDTeamCollection::calculateMinMaxMachineTeamsOnMachine() const {
	int64_t minTeams = std::numeric_limits<int64_t>::max();
	int64_t maxTeams = 0;
	for (auto& [_, machine] : machine_info) {
		if (!isMachineHealthy(machine)) {
			continue;
		}
		minTeams = std::min<int64_t>((int64_t)machine->machineTeams.size(), minTeams);
		maxTeams = std::max<int64_t>((int64_t)machine->machineTeams.size(), maxTeams);
	}
	return std::make_pair(minTeams, maxTeams);
}

bool DDTeamCollection::isServerTeamCountCorrect(Reference<TCMachineTeamInfo> const& mt) const {
	int num = 0;
	bool ret = true;
	for (auto& team : teams) {
		if (team->machineTeam->getMachineIDs() == mt->getMachineIDs()) {
			++num;
		}
	}
	if (num != mt->getServerTeams().size()) {
		ret = false;
		TraceEvent(SevError, "ServerTeamCountOnMachineIncorrect")
		    .detail("ZoneIDs", mt->getMachineIDsStr())
		    .detail("ServerTeamsSize", mt->getServerTeams().size())
		    .detail("CountedServerTeams", num);
	}
	return ret;
}

std::pair<Reference<TCMachineTeamInfo>, int> DDTeamCollection::getMachineTeamWithLeastProcessTeams() const {
	Reference<TCMachineTeamInfo> retMT;
	int minNumProcessTeams = std::numeric_limits<int>::max();

	for (auto& mt : machineTeams) {
		if (EXPENSIVE_VALIDATION) {
			ASSERT(isServerTeamCountCorrect(mt));
		}

		if (mt->getServerTeams().size() < minNumProcessTeams) {
			minNumProcessTeams = mt->getServerTeams().size();
			retMT = mt;
		}
	}

	return std::pair<Reference<TCMachineTeamInfo>, int>(retMT, minNumProcessTeams);
}

std::pair<Reference<TCMachineTeamInfo>, int> DDTeamCollection::getMachineTeamWithMostMachineTeams() const {
	Reference<TCMachineTeamInfo> retMT;
	int maxNumMachineTeams = 0;
	int targetMachineTeamNumPerMachine =
	    (SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER * (configuration.storageTeamSize + 1)) / 2;

	for (auto& mt : machineTeams) {
		// The representative team number for the machine team mt is
		// the minimum number of machine teams of a machine in the team mt
		int representNumMachineTeams = std::numeric_limits<int>::max();
		for (auto& m : mt->getMachines()) {
			representNumMachineTeams = std::min<int>(representNumMachineTeams, m->machineTeams.size());
		}
		if (representNumMachineTeams > targetMachineTeamNumPerMachine &&
		    representNumMachineTeams > maxNumMachineTeams) {
			maxNumMachineTeams = representNumMachineTeams;
			retMT = mt;
		}
	}

	return std::pair<Reference<TCMachineTeamInfo>, int>(retMT, maxNumMachineTeams);
}

std::pair<Reference<TCTeamInfo>, int> DDTeamCollection::getServerTeamWithMostProcessTeams() const {
	Reference<TCTeamInfo> retST;
	int maxNumProcessTeams = 0;
	int targetTeamNumPerServer = (SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER * (configuration.storageTeamSize + 1)) / 2;

	for (auto& t : teams) {
		// The minimum number of teams of a server in a team is the representative team number for the team t
		int representNumProcessTeams = std::numeric_limits<int>::max();
		for (auto& server : t->getServers()) {
			representNumProcessTeams = std::min<int>(representNumProcessTeams, server->getTeams().size());
		}
		// We only remove the team whose representNumProcessTeams is larger than the targetTeamNumPerServer number
		// otherwise, teamBuilder will build the to-be-removed team again
		if (representNumProcessTeams > targetTeamNumPerServer && representNumProcessTeams > maxNumProcessTeams) {
			maxNumProcessTeams = representNumProcessTeams;
			retST = t;
		}
	}

	return std::pair<Reference<TCTeamInfo>, int>(retST, maxNumProcessTeams);
}

int DDTeamCollection::getHealthyMachineTeamCount() const {
	int healthyTeamCount = 0;
	for (const auto& mt : machineTeams) {
		ASSERT_EQ(mt->getMachines().size(), configuration.storageTeamSize);

		if (isMachineTeamHealthy(*mt)) {
			++healthyTeamCount;
		}
	}

	return healthyTeamCount;
}

bool DDTeamCollection::notEnoughMachineTeamsForAMachine() const {
	// If we want to remove the machine team with most machine teams, we use the same logic as
	// notEnoughTeamsForAServer
	int targetMachineTeamNumPerMachine =
	    SERVER_KNOBS->TR_FLAG_REMOVE_MT_WITH_MOST_TEAMS
	        ? (SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER * (configuration.storageTeamSize + 1)) / 2
	        : SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER;
	for (auto& [_, machine] : machine_info) {
		// If SERVER_KNOBS->TR_FLAG_REMOVE_MT_WITH_MOST_TEAMS is false,
		// The desired machine team number is not the same with the desired server team number
		// in notEnoughTeamsForAServer() below, because the machineTeamRemover() does not
		// remove a machine team with the most number of machine teams.
		if (machine->machineTeams.size() < targetMachineTeamNumPerMachine && isMachineHealthy(machine)) {
			return true;
		}
	}

	return false;
}

bool DDTeamCollection::notEnoughTeamsForAServer() const {
	// We build more teams than we finally want so that we can use serverTeamRemover() actor to remove the teams
	// whose member belong to too many teams. This allows us to get a more balanced number of teams per server.
	// We want to ensure every server has targetTeamNumPerServer teams.
	// The numTeamsPerServerFactor is calculated as
	// (SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER + ideal_num_of_teams_per_server) / 2
	// ideal_num_of_teams_per_server is (#teams * storageTeamSize) / #servers, which is
	// (#servers * DESIRED_TEAMS_PER_SERVER * storageTeamSize) / #servers.
	int targetTeamNumPerServer = (SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER * (configuration.storageTeamSize + 1)) / 2;
	ASSERT_GT(targetTeamNumPerServer, 0);
	for (auto& [serverID, server] : server_info) {
		if (server->getTeams().size() < targetTeamNumPerServer && !server_status.get(serverID).isUnhealthy()) {
			return true;
		}
	}

	return false;
}

int DDTeamCollection::addTeamsBestOf(int teamsToBuild, int desiredTeams, int maxTeams) {
	ASSERT_GE(teamsToBuild, 0);
	ASSERT_WE_THINK(!machine_info.empty() || server_info.empty());
	ASSERT_WE_THINK(SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER >= 1 && configuration.storageTeamSize >= 1);

	int addedTeams = 0;

	// Exclude machine teams who have members in the wrong configuration.
	// When we change configuration, we may have machine teams with storageTeamSize in the old configuration.
	int healthyMachineTeamCount = getHealthyMachineTeamCount();
	int totalMachineTeamCount = machineTeams.size();
	int totalHealthyMachineCount = calculateHealthyMachineCount();

	int desiredMachineTeams = SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER * totalHealthyMachineCount;
	int maxMachineTeams = SERVER_KNOBS->MAX_TEAMS_PER_SERVER * totalHealthyMachineCount;
	// machineTeamsToBuild mimics how the teamsToBuild is calculated in buildTeams()
	int machineTeamsToBuild =
	    std::max(0, std::min(desiredMachineTeams - healthyMachineTeamCount, maxMachineTeams - totalMachineTeamCount));
	if (healthyMachineTeamCount == 0 && machineTeamsToBuild == 0 && SERVER_KNOBS->DD_BUILD_EXTRA_TEAMS_OVERRIDE > 0) {
		// Use DD_BUILD_EXTRA_TEAMS_OVERRIDE > 0 as the feature flag: Set to 0 to disable it
		TraceEvent(SevWarnAlways, "BuildMachineTeamsHaveTooManyUnhealthyMachineTeams")
		    .detail("Hint", "Build teams may stuck and prevent DD from relocating data")
		    .detail("BuildExtraMachineTeamsOverride", SERVER_KNOBS->DD_BUILD_EXTRA_TEAMS_OVERRIDE);
		machineTeamsToBuild = SERVER_KNOBS->DD_BUILD_EXTRA_TEAMS_OVERRIDE;
	}
	if (g_network->isSimulated() && deterministicRandom()->random01() < 0.1) {
		// Test when the system has lots of unhealthy machine teams, which may prevent TC from building new teams.
		// The scenario creates a deadlock situation that DD cannot relocate data.
		int totalMachineTeams = nChooseK(machine_info.size(), configuration.storageTeamSize);
		TraceEvent("BuildMachineTeams")
		    .detail("Primary", primary)
		    .detail("CalculatedMachineTeamsToBuild", machineTeamsToBuild)
		    .detail("OverwriteMachineTeamsToBuildForTesting", totalMachineTeams);

		machineTeamsToBuild = totalMachineTeams;
	}

	{
		TraceEvent te("BuildMachineTeams");
		te.detail("Primary", primary)
		    .detail("TotalMachines", machine_info.size())
		    .detail("TotalHealthyMachine", totalHealthyMachineCount)
		    .detail("HealthyMachineTeamCount", healthyMachineTeamCount)
		    .detail("DesiredMachineTeams", desiredMachineTeams)
		    .detail("MaxMachineTeams", maxMachineTeams)
		    .detail("TotalMachineTeams", totalMachineTeamCount)
		    .detail("MachineTeamsToBuild", machineTeamsToBuild);
		// Pre-build all machine teams until we have the desired number of machine teams
		if (machineTeamsToBuild > 0 || notEnoughMachineTeamsForAMachine()) {
			auto addedMachineTeams = addBestMachineTeams(machineTeamsToBuild);
			te.detail("MachineTeamsAdded", addedMachineTeams);
		}
	}

	while (addedTeams < teamsToBuild || notEnoughTeamsForAServer()) {
		std::vector<UID> bestServerTeam;
		int bestScore = std::numeric_limits<int>::max();
		int maxAttempts = SERVER_KNOBS->BEST_OF_AMT; // BEST_OF_AMT = 4
		bool earlyQuitBuild = false;
		for (int i = 0; i < maxAttempts && i < 100; ++i) {
			// Step 1: Choose 1 least used server and then choose 1 least used machine team from the server
			Reference<TCServerInfo> chosenServer = findOneLeastUsedServer();
			if (!chosenServer.isValid()) {
				TraceEvent(SevWarn, "NoValidServer").detail("Primary", primary);
				earlyQuitBuild = true;
				break;
			}
			// Note: To avoid creating correlation of picked machine teams, we simply choose a random machine team
			// instead of choosing the least used machine team.
			// The correlation happens, for example, when we add two new machines, we may always choose the machine
			// team with these two new machines because they are typically less used.
			Reference<TCMachineTeamInfo> chosenMachineTeam = findOneRandomMachineTeam(*chosenServer);

			if (!chosenMachineTeam.isValid()) {
				// We may face the situation that temporarily we have no healthy machine.
				TraceEvent(SevWarn, "MachineTeamNotFound")
				    .detail("Primary", primary)
				    .detail("MachineTeams", machineTeams.size());
				continue; // try randomly to find another least used server
			}

			// From here, chosenMachineTeam must have a healthy server team
			// Step 2: Randomly pick 1 server from each machine in the chosen machine team to form a server team
			std::vector<UID> serverTeam;
			int chosenServerCount = 0;
			for (auto& machine : chosenMachineTeam->getMachines()) {
				UID serverID;
				if (machine == chosenServer->machine) {
					// If the machine is from `chosenServer`, use `chosenServer` from this machine, since it is a least
					// utilized server on this machine.
					serverID = chosenServer->getId();
					++chosenServerCount;
				} else {
					std::vector<Reference<TCServerInfo>> healthyProcesses;
					for (const auto& it : machine->serversOnMachine) {
						if (!server_status.get(it->getId()).isUnhealthy()) {
							healthyProcesses.push_back(it);
						}
					}
					serverID = deterministicRandom()->randomChoice(healthyProcesses)->getId();
				}
				serverTeam.push_back(serverID);
			}

			ASSERT_EQ(chosenServerCount, 1); // chosenServer should be used exactly once
			ASSERT_EQ(serverTeam.size(), configuration.storageTeamSize);

			std::sort(serverTeam.begin(), serverTeam.end());
			int overlap = overlappingMembers(serverTeam);
			if (overlap == serverTeam.size()) {
				maxAttempts += 1;
				continue;
			}

			// Pick the server team with smallest score in all attempts
			// If we use different metric here, DD may oscillate infinitely in creating and removing teams.
			// SOMEDAY: Improve the code efficiency by using reservoir algorithm
			int score = SERVER_KNOBS->DD_OVERLAP_PENALTY * overlap;
			for (auto& server : serverTeam) {
				score += server_info[server]->getTeams().size();
			}
			TraceEvent(SevDebug, "BuildServerTeams")
			    .detail("Score", score)
			    .detail("BestScore", bestScore)
			    .detail("TeamSize", serverTeam.size())
			    .detail("StorageTeamSize", configuration.storageTeamSize);
			if (score < bestScore) {
				bestScore = score;
				bestServerTeam = serverTeam;
			}
		}

		if (earlyQuitBuild) {
			break;
		}
		if (bestServerTeam.size() != configuration.storageTeamSize) {
			// Not find any team and will unlikely find a team
			lastBuildTeamsFailed = true;
			TraceEvent(SevWarn, "BuildTeamsLastBuildTeamsFailed", distributorId)
			    .detail("Reason", "Unable to find any valid serverTeam")
			    .detail("Primary", primary)
			    .detail("BestServerTeam", describe(bestServerTeam))
			    .detail("ConfigStorageTeamSize", configuration.storageTeamSize);
			break;
		}

		// Step 4: Add the server team
		addTeam(bestServerTeam, IsInitialTeam::False);
		addedTeams++;
	}

	healthyMachineTeamCount = getHealthyMachineTeamCount();

	auto [minTeamsOnServer, maxTeamsOnServer] = calculateMinMaxServerTeamsOnServer();
	auto [minMachineTeamsOnMachine, maxMachineTeamsOnMachine] = calculateMinMaxMachineTeamsOnMachine();

	TraceEvent("TeamCollectionInfo", distributorId)
	    .detail("Primary", primary)
	    .detail("AddedTeams", addedTeams)
	    .detail("TeamsToBuild", teamsToBuild)
	    .detail("CurrentServerTeams", teams.size())
	    .detail("DesiredTeams", desiredTeams)
	    .detail("MaxTeams", maxTeams)
	    .detail("StorageTeamSize", configuration.storageTeamSize)
	    .detail("CurrentMachineTeams", machineTeams.size())
	    .detail("CurrentHealthyMachineTeams", healthyMachineTeamCount)
	    .detail("DesiredMachineTeams", desiredMachineTeams)
	    .detail("MaxMachineTeams", maxMachineTeams)
	    .detail("TotalHealthyMachines", totalHealthyMachineCount)
	    .detail("MinTeamsOnServer", minTeamsOnServer)
	    .detail("MaxTeamsOnServer", maxTeamsOnServer)
	    .detail("MinMachineTeamsOnMachine", minMachineTeamsOnMachine)
	    .detail("MaxMachineTeamsOnMachine", maxMachineTeamsOnMachine)
	    .detail("DoBuildTeams", doBuildTeams)
	    .trackLatest(teamCollectionInfoEventHolder->trackingKey);

	return addedTeams;
}

void DDTeamCollection::traceTeamCollectionInfo() const {
	int totalHealthyServerCount = calculateHealthyServerCount();
	int desiredServerTeams = SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER * totalHealthyServerCount;
	int maxServerTeams = SERVER_KNOBS->MAX_TEAMS_PER_SERVER * totalHealthyServerCount;

	int totalHealthyMachineCount = calculateHealthyMachineCount();
	int desiredMachineTeams = SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER * totalHealthyMachineCount;
	int maxMachineTeams = SERVER_KNOBS->MAX_TEAMS_PER_SERVER * totalHealthyMachineCount;
	int healthyMachineTeamCount = getHealthyMachineTeamCount();

	auto [minTeamsOnServer, maxTeamsOnServer] = calculateMinMaxServerTeamsOnServer();
	auto [minMachineTeamsOnMachine, maxMachineTeamsOnMachine] = calculateMinMaxMachineTeamsOnMachine();

	TraceEvent("TeamCollectionInfo", distributorId)
	    .detail("Primary", primary)
	    .detail("AddedTeams", 0)
	    .detail("TeamsToBuild", 0)
	    .detail("CurrentServerTeams", teams.size())
	    .detail("DesiredTeams", desiredServerTeams)
	    .detail("MaxTeams", maxServerTeams)
	    .detail("StorageTeamSize", configuration.storageTeamSize)
	    .detail("CurrentMachineTeams", machineTeams.size())
	    .detail("CurrentHealthyMachineTeams", healthyMachineTeamCount)
	    .detail("DesiredMachineTeams", desiredMachineTeams)
	    .detail("MaxMachineTeams", maxMachineTeams)
	    .detail("TotalHealthyMachines", totalHealthyMachineCount)
	    .detail("MinTeamsOnServer", minTeamsOnServer)
	    .detail("MaxTeamsOnServer", maxTeamsOnServer)
	    .detail("MinMachineTeamsOnMachine", minMachineTeamsOnMachine)
	    .detail("MaxMachineTeamsOnMachine", maxMachineTeamsOnMachine)
	    .detail("DoBuildTeams", doBuildTeams)
	    .trackLatest(teamCollectionInfoEventHolder->trackingKey);

	// Advance time so that we will not have multiple TeamCollectionInfo at the same time, otherwise
	// simulation test will randomly pick one TeamCollectionInfo trace, which could be the one before build teams
	// wait(delay(0.01));

	// Debug purpose
	// if (healthyMachineTeamCount > desiredMachineTeams || machineTeams.size() > maxMachineTeams) {
	// 	// When the number of machine teams is over the limit, print out the current team info.
	// 	traceAllInfo(true);
	// }
}

void DDTeamCollection::noHealthyTeams() const {
	std::set<UID> desiredServerSet;
	std::string desc;
	for (auto& [serverID, server] : server_info) {
		ASSERT(serverID == server->getId());
		if (!server_status.get(serverID).isFailed) {
			desiredServerSet.insert(serverID);
			desc += serverID.shortString() + " (" + server->getLastKnownInterface().toString() + "), ";
		}
	}

	TraceEvent(SevWarn, "NoHealthyTeams", distributorId)
	    .suppressFor(5.0)
	    .detail("CurrentServerTeamCount", teams.size())
	    .detail("ServerCount", server_info.size())
	    .detail("NonFailedServerCount", desiredServerSet.size());
}

bool DDTeamCollection::shouldHandleServer(const StorageServerInterface& newServer) const {
	return (includedDCs.empty() ||
	        std::find(includedDCs.begin(), includedDCs.end(), newServer.locality.dcId()) != includedDCs.end() ||
	        (otherTrackedDCs.present() &&
	         std::find(otherTrackedDCs.get().begin(), otherTrackedDCs.get().end(), newServer.locality.dcId()) ==
	             otherTrackedDCs.get().end()));
}

void DDTeamCollection::addServer(StorageServerInterface newServer,
                                 ProcessClass processClass,
                                 Promise<Void> errorOut,
                                 Version addedVersion,
                                 DDEnabledState const& ddEnabledState) {
	if (!shouldHandleServer(newServer)) {
		return;
	}

	if (!newServer.isTss()) {
		allServers.push_back(newServer.id());
	}

	TraceEvent(newServer.isTss() ? "AddedTSS" : "AddedStorageServer", distributorId)
	    .detail("ServerID", newServer.id())
	    .detail("ProcessID", newServer.locality.processId())
	    .detail("ProcessClass", processClass.toString())
	    .detail("WaitFailureToken", newServer.waitFailure.getEndpoint().token)
	    .detail("Address", newServer.waitFailure.getEndpoint().getPrimaryAddress());

	auto& r = server_and_tss_info[newServer.id()] = makeReference<TCServerInfo>(
	    newServer,
	    this,
	    processClass,
	    includedDCs.empty() ||
	        std::find(includedDCs.begin(), includedDCs.end(), newServer.locality.dcId()) != includedDCs.end(),
	    storageServerSet,
	    addedVersion);

	if (newServer.isTss()) {
		tss_info_by_pair[newServer.tssPairID.get()] = r;

		if (server_info.contains(newServer.tssPairID.get())) {
			r->onTSSPairRemoved = server_info[newServer.tssPairID.get()]->onRemoved;
		}
	} else {
		server_info[newServer.id()] = r;
		// Establish the relation between server and machine
		checkAndCreateMachine(r);
	}

	r->setTracker(storageServerTracker(r.getPtr(), errorOut, addedVersion, ddEnabledState, newServer.isTss()));

	if (!newServer.isTss()) {
		// link and wake up tss' tracker so it knows when this server gets removed
		if (tss_info_by_pair.contains(newServer.id())) {
			tss_info_by_pair[newServer.id()]->onTSSPairRemoved = r->onRemoved;
			if (tss_info_by_pair[newServer.id()]->wakeUpTracker.canBeSet()) {
				auto p = tss_info_by_pair[newServer.id()]->wakeUpTracker;
				// This callback could delete tss_info_by_pair[newServer.id()], so use a copy
				p.send(Void());
			}
		}

		doBuildTeams = true; // Adding a new server triggers to build new teams
		restartTeamBuilder.trigger();
	}
}

bool DDTeamCollection::removeTeam(Reference<TCTeamInfo> team) {
	TraceEvent("RemovedServerTeam", distributorId).detail("Team", team->getDesc());
	auto it = teamsByServerIDs.find(team->getServerIDsStr());
	if (it != teamsByServerIDs.end()) {
		teamsByServerIDs.erase(it);
	}
	bool found = false;
	for (int t = 0; t < teams.size(); t++) {
		if (teams[t] == team) {
			teams[t--] = teams.back();
			teams.pop_back();
			found = true;
			break;
		}
	}

	for (auto& server : team->getServers()) {
		server->removeTeam(team);
	}

	// Remove the team from its machine team
	bool foundInMachineTeam = team->machineTeam->removeServerTeam(team);

	ASSERT_WE_THINK(foundInMachineTeam);
	team->tracker.cancel();
	team->setHealthy(false);
	if (g_network->isSimulated()) {
		// Update server team information for consistency check in simulation
		traceTeamCollectionInfo();
	}
	return found;
}

Reference<TCMachineInfo> DDTeamCollection::checkAndCreateMachine(Reference<TCServerInfo> server) {
	ASSERT(server.isValid() && server_info.find(server->getId()) != server_info.end());
	auto const& locality = server->getLastKnownInterface().locality;
	Standalone<StringRef> zone_id = locality.zoneId().get();

	Reference<TCMachineInfo> machineInfo;
	if (machine_info.find(zone_id) == machine_info.end()) {
		// uid is the first storage server process on the zone-keyed machine.
		CODE_PROBE(true, "First storage server in process on the zone-keyed machine");
		// Store the first server's localityEntry for this zone-keyed machine for later use.
		LocalityEntry localityEntry = machineLocalityMap.add(locality, &server->getId());
		machineInfo = makeReference<TCMachineInfo>(server, localityEntry);
		machine_info.insert(std::make_pair(zone_id, machineInfo));
	} else {
		machineInfo = machine_info.find(zone_id)->second;
		machineInfo->serversOnMachine.push_back(server);
	}
	server->machine = machineInfo;
	ASSERT(machineInfo->machineID == zone_id); // invariant for TC to work

	return machineInfo;
}

Reference<TCMachineTeamInfo> DDTeamCollection::checkAndCreateMachineTeam(Reference<TCTeamInfo> serverTeam) {
	std::vector<Standalone<StringRef>> machineIDs;
	for (auto& server : serverTeam->getServers()) {
		Reference<TCMachineInfo> machine = server->machine;
		machineIDs.push_back(machine->machineID);
	}

	std::sort(machineIDs.begin(), machineIDs.end());
	Reference<TCMachineTeamInfo> machineTeam = findMachineTeam(machineIDs);
	if (!machineTeam.isValid()) { // Create the machine team if it does not exist
		machineTeam = addMachineTeam(machineIDs.begin(), machineIDs.end());
	}

	machineTeam->addServerTeam(serverTeam);

	return machineTeam;
}

void DDTeamCollection::removeMachine(Reference<TCMachineInfo> removedMachineInfo) {
	// Find machines that share teams with the removed machine
	std::set<Standalone<StringRef>> machinesWithAjoiningTeams;
	for (auto& machineTeam : removedMachineInfo->machineTeams) {
		machinesWithAjoiningTeams.insert(machineTeam->getMachineIDs().begin(), machineTeam->getMachineIDs().end());
	}
	machinesWithAjoiningTeams.erase(removedMachineInfo->machineID);
	// For each machine in a machine team with the removed machine,
	// erase shared machine teams from the list of teams.
	for (auto it = machinesWithAjoiningTeams.begin(); it != machinesWithAjoiningTeams.end(); ++it) {
		auto& machineTeams = machine_info[*it]->machineTeams;
		for (int t = 0; t < machineTeams.size(); t++) {
			auto& machineTeam = machineTeams[t];
			if (machineTeam->containsMachine(removedMachineInfo->machineID)) {
				machineTeams[t--] = machineTeams.back();
				machineTeams.pop_back();
			}
		}
	}
	removedMachineInfo->machineTeams.clear();

	// Remove global machine team that includes removedMachineInfo
	for (int t = 0; t < machineTeams.size(); t++) {
		auto& machineTeam = machineTeams[t];
		if (machineTeam->containsMachine(removedMachineInfo->machineID)) {
			removeMachineTeam(machineTeam);
			// removeMachineTeam will swap the last team in machineTeams vector into [t];
			// t-- to avoid skipping the element
			t--;
		}
	}

	// Remove removedMachineInfo from machine's global info
	machine_info.erase(removedMachineInfo->machineID);
	TraceEvent("MachineLocalityMapUpdate").detail("ZoneIDRemoved", removedMachineInfo->machineID.toString());

	// We do not update machineLocalityMap when a machine is removed because we will do so when we use it in
	// addBestMachineTeams()
	// rebuildMachineLocalityMap();
}

bool DDTeamCollection::removeMachineTeam(Reference<TCMachineTeamInfo> targetMT) {
	bool foundMachineTeam = false;
	for (int i = 0; i < machineTeams.size(); i++) {
		Reference<TCMachineTeamInfo> mt = machineTeams[i];
		if (mt->getMachineIDs() == targetMT->getMachineIDs()) {
			machineTeams[i--] = machineTeams.back();
			machineTeams.pop_back();
			foundMachineTeam = true;
			break;
		}
	}
	// Remove machine team on each machine
	for (auto& machine : targetMT->getMachines()) {
		for (int i = 0; i < machine->machineTeams.size(); ++i) {
			if (machine->machineTeams[i]->getMachineIDs() == targetMT->getMachineIDs()) {
				machine->machineTeams[i--] = machine->machineTeams.back();
				machine->machineTeams.pop_back();
				break; // The machineTeams on a machine should never duplicate
			}
		}
	}

	return foundMachineTeam;
}

void DDTeamCollection::removeTSS(UID removedServer) {
	// much simpler than remove server. tss isn't in any teams, so just remove it from data structures
	TraceEvent("RemovedTSS", distributorId).detail("ServerID", removedServer);
	Reference<TCServerInfo> removedServerInfo = server_and_tss_info[removedServer];

	tss_info_by_pair.erase(removedServerInfo->getLastKnownInterface().tssPairID.get());
	server_and_tss_info.erase(removedServer);

	server_status.clear(removedServer);
}

void DDTeamCollection::removeServer(UID removedServer) {
	TraceEvent("RemovedStorageServer", distributorId).detail("ServerID", removedServer);

	// ASSERT( !shardsAffectedByTeamFailure->getServersForTeam( t ) for all t in teams that contain removedServer )
	Reference<TCServerInfo> removedServerInfo = server_info[removedServer];
	// Step: Remove TCServerInfo from storageWiggler
	storageWiggler->removeServer(removedServer);

	// Step: Remove server team that relate to removedServer
	// Find all servers with which the removedServer shares teams
	std::set<UID> serversWithAjoiningTeams;
	auto const& sharedTeams = removedServerInfo->getTeams();
	for (int i = 0; i < sharedTeams.size(); ++i) {
		auto& teamIds = sharedTeams[i]->getServerIDs();
		serversWithAjoiningTeams.insert(teamIds.begin(), teamIds.end());
	}
	serversWithAjoiningTeams.erase(removedServer);

	// For each server in a team with the removedServer, erase shared teams from the list of teams in that other
	// server
	for (auto it = serversWithAjoiningTeams.begin(); it != serversWithAjoiningTeams.end(); ++it) {
		server_info[*it]->removeTeamsContainingServer(removedServer);
	}

	// Step: Remove all teams that contain removedServer
	// SOMEDAY: can we avoid walking through all teams, since we have an index of teams in which removedServer
	// participated
	int removedCount = 0;
	for (int t = 0; t < teams.size(); t++) {
		if (std::count(teams[t]->getServerIDs().begin(), teams[t]->getServerIDs().end(), removedServer)) {
			TraceEvent("ServerTeamRemoved")
			    .detail("Primary", primary)
			    .detail("TeamServerIDs", teams[t]->getServerIDsStr())
			    .detail("TeamID", teams[t]->getTeamID());
			// removeTeam also needs to remove the team from the machine team info.
			removeTeam(teams[t]);
			t--;
			removedCount++;
		}
	}

	if (removedCount == 0) {
		TraceEvent(SevInfo, "NoTeamsRemovedWhenServerRemoved")
		    .detail("Primary", primary)
		    .detail("Debug", "ThisShouldRarelyHappen_CheckInfoBelow");
	}

	for (int t = 0; t < badTeams.size(); t++) {
		if (std::count(badTeams[t]->getServerIDs().begin(), badTeams[t]->getServerIDs().end(), removedServer)) {
			badTeams[t]->tracker.cancel();
			badTeams[t--] = badTeams.back();
			badTeams.pop_back();
		}
	}

	for (int t = 0; t < largeTeams.size(); t++) {
		if (std::count(largeTeams[t]->getServerIDs().begin(), largeTeams[t]->getServerIDs().end(), removedServer)) {
			largeTeams[t]->tracker.cancel();
			largeTeams[t--] = largeTeams.back();
			largeTeams.pop_back();
		}
	}

	// Step: Remove machine info related to removedServer
	// Remove the server from its machine
	Reference<TCMachineInfo> removedMachineInfo = removedServerInfo->machine;
	for (int i = 0; i < removedMachineInfo->serversOnMachine.size(); ++i) {
		if (removedMachineInfo->serversOnMachine[i] == removedServerInfo) {
			// Safe even when removedServerInfo is the last one
			removedMachineInfo->serversOnMachine[i--] = removedMachineInfo->serversOnMachine.back();
			removedMachineInfo->serversOnMachine.pop_back();
			break;
		}
	}
	// Remove machine if no server on it
	// Note: Remove machine (and machine team) after server teams have been removed, because
	// we remove a machine team only when the server teams on it have been removed
	if (removedMachineInfo->serversOnMachine.empty()) {
		removeMachine(removedMachineInfo);
	}

	// If the machine uses removedServer's locality and the machine still has servers, the the machine's
	// representative server will be updated when it is used in addBestMachineTeams()
	// Note that since we do not rebuildMachineLocalityMap() here, the machineLocalityMap can be stale.
	// This is ok as long as we do not arbitrarily validate if machine team satisfies replication policy.

	if (server_info[removedServer]->wrongStoreTypeToRemove.get()) {
		if (wrongStoreTypeRemover.isReady()) {
			wrongStoreTypeRemover = removeWrongStoreType();
			addActor.send(wrongStoreTypeRemover);
		}
	}

	// Step: Remove removedServer from server's global data
	for (int s = 0; s < allServers.size(); s++) {
		if (allServers[s] == removedServer) {
			allServers[s--] = allServers.back();
			allServers.pop_back();
		}
	}
	server_info.erase(removedServer);
	server_and_tss_info.erase(removedServer);

	if (server_status.get(removedServer).initialized && server_status.get(removedServer).isUnhealthy()) {
		unhealthyServers--;
	}
	setServerStatus(removedServer, ServerStatus());

	// FIXME: add remove support to localitySet so we do not have to recreate it
	resetLocalitySet();

	doBuildTeams = true;
	restartTeamBuilder.trigger();

	TraceEvent("DataDistributionTeamCollectionUpdate", distributorId)
	    .detail("ServerTeams", teams.size())
	    .detail("BadServerTeams", badTeams.size())
	    .detail("Servers", allServers.size())
	    .detail("Machines", machine_info.size())
	    .detail("MachineTeams", machineTeams.size())
	    .detail("DesiredTeamsPerServer", SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER);
}

Future<Void> DDTeamCollection::excludeStorageServersForWiggle(const UID& id) {
	Future<Void> moveFuture = Void();
	if (this->server_info.contains(id)) {
		auto& info = server_info.at(id);
		AddressExclusion addr(info->getLastKnownInterface().address().ip, info->getLastKnownInterface().address().port);

		// don't overwrite the value set by actor trackExcludedServer
		bool abnormal =
		    this->excludedServers.count(addr) && this->excludedServers.get(addr) != DDTeamCollection::Status::NONE;

		if (info->getLastKnownInterface().secondaryAddress().present()) {
			AddressExclusion addr2(info->getLastKnownInterface().secondaryAddress().get().ip,
			                       info->getLastKnownInterface().secondaryAddress().get().port);
			abnormal |= this->excludedServers.count(addr2) &&
			            this->excludedServers.get(addr2) != DDTeamCollection::Status::NONE;
		}

		if (!abnormal) {
			this->wiggleAddresses.push_back(addr);
			this->excludedServers.set(addr, DDTeamCollection::Status::WIGGLING);
			moveFuture = info->onRemoved;
			this->restartRecruiting.trigger();
		}
	}
	return moveFuture;
}

void DDTeamCollection::includeStorageServersForWiggle() {
	bool included = false;
	for (auto& address : this->wiggleAddresses) {
		if (!this->excludedServers.count(address) ||
		    this->excludedServers.get(address) != DDTeamCollection::Status::WIGGLING) {
			continue;
		}
		included = true;
		this->excludedServers.set(address, DDTeamCollection::Status::NONE);
	}
	this->wiggleAddresses.clear();
	if (included) {
		this->restartRecruiting.trigger();
	}
}

int DDTeamCollection::numExistingSSOnAddr(const AddressExclusion& addr) const {
	int numExistingSS = 0;
	for (auto& server : server_and_tss_info) {
		const NetworkAddress& netAddr = server.second->getLastKnownInterface().stableAddress();
		AddressExclusion usedAddr(netAddr.ip, netAddr.port);
		if (usedAddr == addr) {
			++numExistingSS;
		}
	}

	return numExistingSS;
}

bool DDTeamCollection::exclusionSafetyCheck(std::vector<UID>& excludeServerIDs) {
	std::sort(excludeServerIDs.begin(), excludeServerIDs.end());
	for (const auto& team : teams) {
		std::vector<UID> teamServerIDs = team->getServerIDs();
		std::sort(teamServerIDs.begin(), teamServerIDs.end());
		TraceEvent(SevDebug, "DDExclusionSafetyCheck", distributorId)
		    .detail("Excluding", describe(excludeServerIDs))
		    .detail("Existing", team->getDesc());
		// Find size of set intersection of both vectors and see if the leftover team is valid
		std::vector<UID> intersectSet(teamServerIDs.size());
		auto it = std::set_intersection(excludeServerIDs.begin(),
		                                excludeServerIDs.end(),
		                                teamServerIDs.begin(),
		                                teamServerIDs.end(),
		                                intersectSet.begin());
		intersectSet.resize(it - intersectSet.begin());
		if (teamServerIDs.size() - intersectSet.size() < SERVER_KNOBS->DD_EXCLUDE_MIN_REPLICAS) {
			return false;
		}
	}
	return true;
}

std::pair<StorageWiggler::State, double> DDTeamCollection::getStorageWigglerState() const {
	if (storageWiggler) {
		return storageWiggler->getWiggleStateSnapshot();
	}
	return { StorageWiggler::INVALID, 0.0 };
}

Future<Void> DDTeamCollection::run(Reference<DDTeamCollection> teamCollection,
                                   Reference<InitialDataDistribution> initData,
                                   TeamCollectionInterface tci,
                                   Reference<IAsyncListener<RequestStream<RecruitStorageRequest>>> recruitStorage,
                                   DDEnabledState const& ddEnabledState) {
	return DDTeamCollectionImpl::run(teamCollection, initData, tci, recruitStorage, &ddEnabledState);
}

Future<Void> DDTeamCollection::printSnapshotTeamsInfo(Reference<DDTeamCollection> self) {
	return DDTeamCollectionImpl::printSnapshotTeamsInfo(self);
}

// Synthetic base endpoint for an instance of a fixture storage server.
static Endpoint testStorageEndpoint(UID id) {
	return Endpoint({ NetworkAddress(IPAddress(0x01010101), id.first()) }, UID(id.first(), 1));
}

// Reconstruct the method endpoints from the base token, as a real registration read does.
static StorageServerInterface testStorageRegistration(UID id) {
	StorageServerInterface interf(id);
	interf.getValue = PublicRequestStream<GetValueRequest>(testStorageEndpoint(id));
	interf.startAcceptingRequests();
	return decodeServerListValue(serverListValue(interf));
}

class DDTeamCollectionTestTxnProcessor final : public DDTxnProcessor {
public:
	explicit DDTeamCollectionTestTxnProcessor(Database database) : DDTxnProcessor(database) {}

	Future<Void> waitForAllDataRemoved(const UID&,
	                                   const Version&,
	                                   Reference<ShardsAffectedByTeamFailure>) const override {
		++dataRemovalCheckCount;
		return Never();
	}

	Future<ServerWorkerInfos> getServerListAndProcessClasses() override {
		serverListReplies.emplace_back();
		return serverListReplies.back().getFuture();
	}

	Future<RegisteredSources> getSourceServersForFirstShard(KeyRangeRef keys, Optional<Key>& verifiedEnd) override {
		lookups.emplace_back(keys);
		for (const auto& [range, sources] : locations) {
			if (range.contains(keys.begin)) {
				verifiedEnd = std::min(keys.end, range.end);
				RegisteredSources registered;
				for (UID id : sources) {
					auto it = registrations.find(id);
					if (it != registrations.end()) {
						registered.push_back(it->second);
					} else {
						registered.emplace_back(testStorageRegistration(id));
					}
				}
				auto reply = tag(releaseLookup, registered);
				lookupStarted.trigger();
				return reply;
			}
		}
		return RegisteredSources();
	}
	std::map<UID, Optional<StorageServerInterface>> registrations;
	std::vector<std::pair<KeyRange, std::vector<UID>>> locations;
	std::vector<KeyRange> lookups;
	Future<Void> releaseLookup = Void();
	AsyncTrigger lookupStarted;

	int getDataRemovalCheckCount() const { return dataRemovalCheckCount; }

	int getServerListFetchCount() const { return static_cast<int>(serverListReplies.size()); }

	bool isServerListFetchActive(int index) const { return serverListReplies.at(index).getFutureReferenceCount() > 0; }

	void completeServerListFetch(int index, ServerWorkerInfos result) {
		serverListReplies.at(index).send(std::move(result));
	}

private:
	mutable int dataRemovalCheckCount = 0;
	std::vector<Promise<ServerWorkerInfos>> serverListReplies;
};

class DDTeamCollectionUnitTest {
public:
	static void setTestEndpoint(StorageServerInterface& interface, int id) {
		// These unit tests do not run storage server actors, but team tracking still logs each
		// interface's address. Give every fixture interface a synthetic, unregistered endpoint.
		interface.getValue = PublicRequestStream<GetValueRequest>(testStorageEndpoint(UID(id, 0)));
	}

	static void setTestServerStatus(DDTeamCollection* collection, UID id, ServerStatus status) {
		status.readabilityEndpoint = testStorageEndpoint(id);
		collection->setServerStatus(id, std::move(status));
	}

	static std::unique_ptr<DDTeamCollection> testTeamCollection(
	    int teamSize,
	    Reference<IReplicationPolicy> policy,
	    int processCount,
	    Reference<ShardsAffectedByTeamFailure> shardsAffectedByTeamFailure) {
		Database database = DatabaseContext::create(
		    makeReference<AsyncVar<ClientDBInfo>>(), Never(), LocalityData(), EnableLocalityLoadBalance::False);
		auto txnProcessor = makeReference<DDTxnProcessor>(database);
		DatabaseConfiguration conf;
		conf.storageTeamSize = teamSize;
		conf.storagePolicy = policy;

		auto collection = std::unique_ptr<DDTeamCollection>(
		    new DDTeamCollection(DDTeamCollectionInitParams{ txnProcessor,
		                                                     UID(0, 0),
		                                                     MoveKeysLock(),
		                                                     PromiseStream<RelocateShard>(),
		                                                     shardsAffectedByTeamFailure,
		                                                     conf,
		                                                     {},
		                                                     {},
		                                                     Future<Void>(Void()),
		                                                     makeReference<AsyncVar<bool>>(true),
		                                                     IsPrimary::True,
		                                                     makeReference<AsyncVar<bool>>(false),
		                                                     makeReference<AsyncVar<bool>>(false),
		                                                     PromiseStream<GetMetricsRequest>(),
		                                                     Promise<UID>(),
		                                                     PromiseStream<Promise<int>>(),
		                                                     PromiseStream<Promise<int64_t>>(),
		                                                     PromiseStream<RebalanceStorageQueueRequest>(),
		                                                     makeReference<BulkLoadTaskCollection>(UID(0, 0)) }));

		for (int id = 1; id <= processCount; ++id) {
			UID uid(id, 0);
			StorageServerInterface interface;
			interface.uniqueID = uid;
			setTestEndpoint(interface, id);
			interface.locality.set("machineid"_sr, Standalone<StringRef>(std::to_string(id)));
			interface.locality.set("zoneid"_sr, Standalone<StringRef>(std::to_string(id % 5)));
			interface.locality.set("data_hall"_sr, Standalone<StringRef>(std::to_string(id % 3)));
			collection->server_info[uid] = makeReference<TCServerInfo>(
			    interface, collection.get(), ProcessClass(), true, collection->storageServerSet);
			setTestServerStatus(collection.get(), uid, ServerStatus(interface.locality));
			collection->checkAndCreateMachine(collection->server_info[uid]);
		}

		return collection;
	}

	static std::unique_ptr<DDTeamCollection> testTeamCollection(int teamSize,
	                                                            Reference<IReplicationPolicy> policy,
	                                                            int processCount) {
		auto shardsAffectedByTeamFailure = makeReference<ShardsAffectedByTeamFailure>();
		return testTeamCollection(teamSize, policy, processCount, shardsAffectedByTeamFailure);
	}

	// Supply stable observations for tests of assignment lookup and sweep ordering.
	struct TestStorageStatuses {
		std::map<NetworkAddress, FailureStatus> saved;
		void set(DDTeamCollection* collection, UID id, ServerStatus status) {
			auto interf = testStorageRegistration(id);
			auto address = interf.address();
			auto& monitor = IFailureMonitor::failureMonitor();
			saved.try_emplace(address, monitor.getState(address));
			monitor.setStatus(address, FailureStatus(status.isFailed));

			auto& server = collection->server_info[id];
			if (!server.isValid()) {
				server = makeReference<TCServerInfo>(
				    interf, collection, ProcessClass(), true, collection->storageServerSet);
			} else {
				interf.locality = server->getLastKnownInterface().locality;
				server->updateLastKnown(interf, server->getLastKnownClass());
			}
			status.readabilityEndpoint = interf.getValue.getEndpoint();
			collection->setServerStatus(id, status);
			if (!status.isFailed) {
				server->storageMetricsConfirmedAt = now();
				server->storageMetricsDisconnected = Never();
			}
		}

		~TestStorageStatuses() {
			for (const auto& [address, status] : saved) {
				IFailureMonitor::failureMonitor().setStatus(address, status);
			}
		}
	};

	// Keep all methods on one worker and give each role instance its own endpoint tokens.
	static StorageServerInterface localStorageRole(TCServerInfo* server) {
		StorageServerInterface interf(server->getId());
		interf.locality = server->getLastKnownInterface().locality;
		interf.initEndpoints();
		interf.startAcceptingRequests();
		return interf;
	}

	static Future<Void> replyToStorageMetrics(TCServerInfo* server) {
		auto requests = server->getLastKnownInterface().getStorageMetrics.getFuture();
		auto poll = server->updateServerMetrics();
		auto request = co_await requests;
		GetStorageMetricsReply reply;
		reply.lastUpdate = now();
		request.reply.send(reply);
		co_await poll;
	}

	static Future<Void> RemoteOnlyShardAvailabilityDuringMaintenance() {
		auto shards = makeReference<ShardsAffectedByTeamFailure>();
		auto primary = testTeamCollection(1, makeReference<PolicyOne>(), 0, shards);
		Reference<DDTeamCollection> remote(testTeamCollection(1, makeReference<PolicyOne>(), 2, shards).release());
		remote->primary = false;
		remote->readyToStart = Never();
		primary->teamCollections = { primary.get(), remote.getPtr() };
		remote->teamCollections = primary->teamCollections;
		auto processor = makeReference<DDTeamCollectionTestTxnProcessor>(primary->dbContext());
		primary->db = remote->db = processor;
		DDEnabledState ddEnabledState;
		const auto started = waitHealthyZoneChangeCounters()->started->get();
		auto run = DDTeamCollection::run(remote, makeReference<InitialDataDistribution>(), {}, {}, ddEnabledState);
		// No servers or teams in initData, so startup reaches its first maintenance read synchronously.
		ASSERT_EQ(waitHealthyZoneChangeCounters()->started->get(), started + 1);

		const KeyRange range = KeyRangeRef("a"_sr, "z"_sr);
		const UID owner(1, 0), other(2, 0);
		TestStorageStatuses statuses;
		statuses.set(remote.getPtr(), other, remote->server_status.get(other));
		auto server = remote->server_info.at(owner);
		auto interf = localStorageRole(server.getPtr());
		server->updateLastKnown(interf, ProcessClass());
		processor->registrations[owner] = interf;
		auto failureRequests = interf.waitFailure.getFuture();
		ServerStatus status(IsFailed::True, IsUndesired::False, IsWiggling::False, interf.locality);
		status.readabilityEndpoint = interf.getValue.getEndpoint();
		auto& monitor = IFailureMonitor::failureMonitor();
		const auto address = interf.waitFailure.getEndpoint().getPrimaryAddress();
		const auto previous = monitor.getState(address);
		ScopeExit restoreStatus([&]() { monitor.setStatus(address, previous); });
		monitor.setStatus(address, FailureStatus(true));
		auto tracker = remote->storageServerFailureTracker(server.getPtr(), &status, 1);

		shards->trackRemoteOnlyRange(range);
		processor->locations = { { range, { owner } } };
		auto sample = [&]() { return primary->sampleRemoteOnlyShardAvailability(0); };
		ASSERT_EQ(co_await sample(), 1);
		// Maintenance has committed at the assignment's read version, but the watch has not fired.
		processor->registrations[owner] = {};
		ASSERT_EQ(co_await sample(), -1);
		remote->healthyZone.set(interf.locality.zoneId());
		ASSERT(!status.isFailed); // Maintenance suppresses relocation of the failed owner.
		ASSERT(!failureRequests.isReady());
		ASSERT_EQ(co_await sample(), -1);
		monitor.setStatus(address, FailureStatus(false)); // The worker is up while its storage role restarts.

		processor->locations = { { range, { owner, other } } };
		ASSERT_EQ(co_await sample(), 0);
		// The previously healthy second owner must also be masked before the global watch fires.
		processor->registrations[other] = {};
		ASSERT_EQ(co_await sample(), -1);
		remote->healthyZone.set(ignoreSSFailuresZoneString);
		ASSERT_EQ(co_await sample(), -1);

		processor->registrations[owner] = interf;
		processor->locations = { { range, { owner } } };
		ASSERT_EQ(co_await sample(), -1); // The tracker still has the old maintenance setting.
		auto metricsRequests = interf.getStorageMetrics.getFuture();
		auto stalePoll = server->updateServerMetrics();
		auto staleRequest = co_await metricsRequests;
		remote->healthyZone.set(Optional<Key>());
		// The old registration still accepts requests. Only its worker has answered.
		ASSERT_EQ(co_await sample(), -1);
		GetStorageMetricsReply reply;
		reply.lastUpdate = now();
		staleRequest.reply.send(reply);
		co_await stalePoll;
		ASSERT_EQ(co_await sample(), -1); // The request predates the end of maintenance.

		auto sampleAcrossMetricsReply = [&]() -> Future<int> {
			Promise<Void> release;
			processor->releaseLookup = release.getFuture();
			auto lookupStarted = processor->lookupStarted.onTrigger();
			auto pending = sample();
			co_await lookupStarted;
			co_await replyToStorageMetrics(server.getPtr());
			release.send(Void());
			co_return co_await pending;
		};
		ASSERT_EQ(co_await sampleAcrossMetricsReply(), -1); // The first role reply arrived during the lookup.
		ASSERT_EQ(co_await sampleAcrossMetricsReply(), 0); // The earlier reply stayed valid through the next poll.

		// Observe the worker disconnect during a read, before the relocation delay can expire.
		Promise<Void> release;
		processor->releaseLookup = release.getFuture();
		auto lookupStarted = processor->lookupStarted.onTrigger();
		auto pending = sample();
		co_await lookupStarted;
		monitor.setStatus(address, FailureStatus(true));
		release.send(Void());
		ASSERT_EQ(co_await pending, -1);
		monitor.setStatus(address, FailureStatus(false));
		ASSERT_EQ(co_await sample(), -1); // The worker returned. The role has yet to answer again.
		co_await replyToStorageMetrics(server.getPtr());
		ASSERT_EQ(co_await sample(), 0);

		// Both ranges are readable until the first owner's metrics endpoint disappears during the second read.
		const KeyRange secondRange = KeyRangeRef("za"_sr, "zz"_sr);
		shards->trackRemoteOnlyRange(secondRange);
		processor->locations.emplace_back(secondRange, std::vector<UID>{ other });
		processor->registrations.erase(other);
		ASSERT_EQ(co_await sample(), -1);
		ASSERT_EQ(co_await sample(), 0);
		ASSERT_EQ(co_await sample(), 0);
		ASSERT_EQ(processor->lookups.back(), range);

		Promise<Void> finishSecond;
		processor->releaseLookup = finishSecond.getFuture();
		lookupStarted = processor->lookupStarted.onTrigger();
		auto secondSample = sample();
		co_await lookupStarted;
		ASSERT_EQ(processor->lookups.back(), secondRange);
		monitor.endpointNotFound(interf.getStorageMetrics.getEndpoint());
		ASSERT(monitor.getState(address).isAvailable());
		co_await delay(0, TaskPriority::FlushTrace); // Deliver the endpoint failure before the metadata reply.
		finishSecond.send(Void());
		ASSERT_EQ(co_await secondSample, -1);
		ASSERT(!remote->readyToStart.isReady());
		ASSERT(!run.isReady());
	}

	static void HighestTeamPriorityByRegion() {
		auto primary = testTeamCollection(1, makeReference<PolicyOne>(), 0);
		auto remote = testTeamCollection(1, makeReference<PolicyOne>(), 0);
		primary->configuration.usableRegions = 2;
		remote->primary = false;
		primary->teamCollections = { primary.get(), remote.get() };
		remote->teamCollections = primary->teamCollections;
		primary->initialFailureReactionDelay = Future<Void>(Void());
		remote->initialFailureReactionDelay = Future<Void>(Void());
		primary->priority_teams = { { SERVER_KNOBS->PRIORITY_TEAM_HEALTHY, 1 } };
		remote->priority_teams = { { SERVER_KNOBS->PRIORITY_TEAM_0_LEFT, 1 } };

		ASSERT_EQ(primary->getHighestTeamPriority(IsPrimary::True), SERVER_KNOBS->PRIORITY_TEAM_HEALTHY);
		ASSERT_EQ(primary->getHighestTeamPriority(IsPrimary::False), SERVER_KNOBS->PRIORITY_TEAM_0_LEFT);

		std::swap(primary->primary, remote->primary);
		ASSERT_EQ(primary->getHighestTeamPriority(IsPrimary::True), SERVER_KNOBS->PRIORITY_TEAM_0_LEFT);
		ASSERT_EQ(primary->getHighestTeamPriority(IsPrimary::False), SERVER_KNOBS->PRIORITY_TEAM_HEALTHY);
		std::swap(primary->primary, remote->primary);

		remote->initialFailureReactionDelay = Never();
		ASSERT_EQ(primary->getHighestTeamPriority(IsPrimary::True), SERVER_KNOBS->PRIORITY_TEAM_HEALTHY);
		ASSERT_EQ(primary->getHighestTeamPriority(IsPrimary::False), -1);

		primary->teamCollections = { primary.get() };
		ASSERT_EQ(primary->getHighestTeamPriority(IsPrimary::False), -1);
		primary->configuration.usableRegions = 1;
		ASSERT_EQ(primary->getHighestTeamPriority(IsPrimary::False), 0);
		primary->teamCollections.clear();
	}

	static Future<Void> RemoteOnlyShardAvailability() {
		auto shards = makeReference<ShardsAffectedByTeamFailure>();
		auto primary = testTeamCollection(1, makeReference<PolicyOne>(), 1, shards);
		auto remote = testTeamCollection(1, makeReference<PolicyOne>(), 0, shards);
		remote->primary = false;
		primary->teamCollections = { primary.get(), remote.get() };
		remote->teamCollections = primary->teamCollections;
		auto processor = makeReference<DDTeamCollectionTestTxnProcessor>(primary->db->context());
		primary->db = processor;
		const UID oldRemote(2, 0), newRemote(3, 0), partialPrimary(4, 0), unknown(5, 0);
		const UID primaryServer(1, 0);
		const KeyRange left = KeyRangeRef("a"_sr, "m"_sr);
		const KeyRange prefix = KeyRangeRef(left.begin, "g"_sr);
		const KeyRange suffix = KeyRangeRef(prefix.end, left.end);
		const KeyRange right = KeyRangeRef("p"_sr, "z"_sr);
		TestStorageStatuses statuses;
		const ServerStatus live(LocalityData{});
		const ServerStatus failed(IsFailed::True, IsUndesired::False, IsWiggling::False, LocalityData{});
		auto sample = [&]() { return primary->sampleRemoteOnlyShardAvailability(0); };
		auto idle = sample();
		ASSERT(!idle.isReady()); // The logging loop must yield even at a zero interval.
		ASSERT_EQ(co_await idle, 0);
		ASSERT(processor->lookups.empty());

		shards->trackRemoteOnlyRange(left);
		statuses.set(primary.get(), primaryServer, live);
		statuses.set(remote.get(), oldRemote, live);
		statuses.set(remote.get(), newRemote, failed);
		statuses.set(primary.get(), partialPrimary, failed);
		processor->locations = { { left, { oldRemote } } };
		ASSERT_EQ(co_await sample(), 0);

		// A first-stage move can commit before its actor sees the acknowledgement.
		// The old remote and the rest of the planned primary team remain live.
		shards->assignRangeToTeams(left, { { {}, true }, { { oldRemote }, false } });
		shards->moveShard(left, { { { primaryServer, partialPrimary }, true }, { { newRemote }, false } });
		processor->locations = { { left, { partialPrimary, newRemote } } };
		remote->initialFailureReactionDelay = Never();
		ASSERT_EQ(primary->getHighestTeamPriority(IsPrimary::False), -1);
		ASSERT_EQ(co_await sample(), 1);
		statuses.set(primary.get(), partialPrimary, live);
		ASSERT_EQ(co_await sample(), 0);

		// A full repair is readable. A later assignment can still lose every source.
		processor->locations = { { left, { primaryServer, newRemote } } };
		ASSERT_EQ(co_await sample(), 0);
		processor->locations = { { left, { newRemote } } };
		ASSERT_EQ(co_await sample(), 1);

		// Retain both pieces of a split, even if the prefix always lacks status.
		processor->locations = { { prefix, { unknown, newRemote } }, { suffix, { newRemote } } };
		processor->releaseLookup = Never(); // Tag resolution stalls after the boundary read.
		ASSERT_EQ(co_await sample(), -1);
		processor->releaseLookup = Void();
		ASSERT_EQ(co_await sample(), -1); // The prefix has an unknown source.
		ASSERT_EQ(co_await sample(), 1);
		ASSERT_EQ(processor->lookups.back(), suffix);
		shards->trackRemoteOnlyRange(right);
		processor->locations = { { prefix, { unknown } }, { suffix, { newRemote } }, { right, { newRemote } } };
		processor->releaseLookup = Never();
		ASSERT_EQ(co_await sample(), -1);
		processor->releaseLookup = Void();
		ASSERT_EQ(co_await sample(), -1);
		ASSERT_EQ(processor->lookups.back(), prefix);
		ASSERT_EQ(co_await sample(), 1);
		ASSERT_EQ(processor->lookups.back(), right);
		ASSERT_EQ(processor->lookups.size(), 11);

		processor->locations = { { allKeys, { primaryServer, newRemote } } };
		ASSERT_EQ(co_await sample(), -1);
		ASSERT_EQ(co_await sample(), -1);
		ASSERT_EQ(co_await sample(), 0);
	}

	static Future<Void> RemoteOnlyShardAvailabilityDuringRepair() {
		auto shards = makeReference<ShardsAffectedByTeamFailure>();
		auto collection = testTeamCollection(1, makeReference<PolicyOne>(), 0, shards);
		collection->teamCollections = { collection.get() };
		auto processor = makeReference<DDTeamCollectionTestTxnProcessor>(collection->db->context());
		collection->db = processor;
		const KeyRange repaired = KeyRangeRef("a"_sr, "b"_sr), other = KeyRangeRef("c"_sr, "d"_sr);
		const UID oldOwner(1, 0), newOwner(2, 0), otherOwner(3, 0);
		TestStorageStatuses statuses;
		const ServerStatus live(LocalityData{});
		const ServerStatus failed(IsFailed::True, IsUndesired::False, IsWiggling::False, LocalityData{});
		shards->trackRemoteOnlyRange(repaired);
		shards->trackRemoteOnlyRange(other);
		statuses.set(collection.get(), oldOwner, live);
		statuses.set(collection.get(), newOwner, live);
		statuses.set(collection.get(), otherOwner, failed);
		processor->locations = { { repaired, { oldOwner } }, { other, { otherOwner } } };

		Promise<Void> release;
		processor->releaseLookup = release.getFuture();
		auto lookupStarted = processor->lookupStarted.onTrigger();
		auto sample = collection->sampleRemoteOnlyShardAvailability(0);
		co_await lookupStarted;
		// The repair commits before the old owner fails. The pending reply still names the old owner.
		processor->locations.front().second = { newOwner };
		statuses.set(collection.get(), oldOwner, failed);
		release.send(Void());
		ASSERT_EQ(co_await sample, -1);
		ASSERT_EQ(co_await collection->sampleRemoteOnlyShardAvailability(0), 1);
		ASSERT_EQ(processor->lookups.back(), other);

		statuses.set(collection.get(), otherOwner, live);
		ASSERT_EQ(co_await collection->sampleRemoteOnlyShardAvailability(0), -1);
		ASSERT_EQ(co_await collection->sampleRemoteOnlyShardAvailability(0), 0);
		ASSERT_EQ(processor->lookups.back(), repaired);
	}

	static Future<Void> RemoteOnlyShardAvailabilityDuringRestart() {
		auto collection = testTeamCollection(1, makeReference<PolicyOne>(), 1);
		collection->teamCollections = { collection.get() };
		auto processor = makeReference<DDTeamCollectionTestTxnProcessor>(collection->dbContext());
		collection->db = processor;
		const UID owner(1, 0);
		const KeyRange range = KeyRangeRef("a"_sr, "z"_sr);
		collection->shardsAffectedByTeamFailure->trackRemoteOnlyRange(range);
		processor->locations = { { range, { owner } } };
		auto sample = [&]() { return collection->sampleRemoteOnlyShardAvailability(0); };
		auto server = collection->server_info.at(owner);
		collection->server_and_tss_info[owner] = server;
		auto oldInterface = localStorageRole(server.getPtr());
		server->updateLastKnown(oldInterface, ProcessClass());
		processor->registrations[owner] = oldInterface;
		auto& monitor = IFailureMonitor::failureMonitor();
		auto address = oldInterface.address();
		auto previous = monitor.getState(address);
		ScopeExit restoreStatus([&]() { monitor.setStatus(address, previous); });
		monitor.setStatus(address, FailureStatus(true));
		ServerStatus status = collection->server_status.get(owner);
		status.readabilityEndpoint = oldInterface.getValue.getEndpoint();
		status.isFailed = true;
		collection->setServerStatus(owner, status);
		ASSERT_EQ(co_await sample(), 1);

		DDEnabledState ddEnabledState;
		PromiseStream<Void> removed;
		auto poll = collection->waitServerListChange(removed.getFuture(), ddEnabledState);
		co_await delay(SERVER_KNOBS->SERVER_LIST_DELAY + FLOW_KNOBS->MAX_BUGGIFIED_DELAY + 0.01,
		               TaskPriority::DataDistributionLaunch);
		ASSERT(processor->isServerListFetchActive(0));
		// The new instance uses the same ID and address, but a different endpoint token.
		auto replacement = localStorageRole(server.getPtr());
		ASSERT_EQ(replacement.address(), oldInterface.address());
		processor->registrations[owner] = replacement;
		ASSERT_EQ(co_await sample(), -1); // The old endpoint's failure cannot prove outage.
		monitor.setStatus(address, FailureStatus(false));
		status.isFailed = false;
		collection->setServerStatus(owner, status);
		co_await replyToStorageMetrics(server.getPtr());
		processor->registrations[owner] = oldInterface;
		ASSERT_EQ(co_await sample(), 0);
		processor->registrations[owner] = replacement;
		ASSERT_EQ(co_await sample(), -1); // Its health cannot prove readability either.

		// Deliver the poll while another probe is reading the replacement registration.
		Promise<Void> release;
		processor->releaseLookup = release.getFuture();
		auto lookupStarted = processor->lookupStarted.onTrigger();
		auto pending = sample();
		co_await lookupStarted;
		auto interfaceChanged = server->onInterfaceChanged;
		ServerWorkerInfos infos;
		infos.servers.emplace_back(replacement, ProcessClass());
		infos.readVersion = 1;
		processor->completeServerListFetch(0, std::move(infos));
		auto [newInterface, newClass] = co_await interfaceChanged;
		server->updateLastKnown(newInterface, newClass);

		monitor.setStatus(address, FailureStatus(true));
		auto failureRequests = newInterface.waitFailure.getFuture();
		status.isFailed = true; // Relocation still carries the old failure into the new tracker.
		auto tracker = collection->storageServerFailureTracker(server.getPtr(), &status, 1);
		ASSERT(!status.readabilityEndpoint.isValid());
		auto statusChanged = collection->server_status.onChange(owner);
		monitor.setStatus(address, FailureStatus(false));
		co_await timeout(statusChanged, 5.0);
		ASSERT(!status.isFailed); // The worker is available for relocation.
		co_await delay(0); // Let the failure tracker finish publishing before the role answers.
		co_await replyToStorageMetrics(server.getPtr());
		release.send(Void());
		ASSERT_EQ(co_await pending, -1); // The new endpoint became known after the lookup began.

		replacement.stopAcceptingRequests();
		processor->registrations[owner] = replacement;
		ASSERT_EQ(co_await sample(), -1);
		replacement.startAcceptingRequests();
		processor->registrations[owner] = replacement;
		ASSERT_EQ(co_await sample(), 0);
		processor->registrations[owner].reset();
		ASSERT_EQ(co_await sample(), -1);
		processor->registrations[owner] = replacement;
		ASSERT_EQ(co_await sample(), 0);
		// The worker is still available, but the monitor has learned that its read endpoint is missing.
		monitor.endpointNotFound(replacement.getValue.getEndpoint());
		ASSERT(monitor.getState(address).isAvailable());
		ASSERT(monitor.getState(replacement.getValue.getEndpoint()).isFailed());
		ASSERT_EQ(co_await sample(), -1);
	}

	static std::unique_ptr<DDTeamCollection> testMachineTeamCollection(int teamSize,
	                                                                   Reference<IReplicationPolicy> policy,
	                                                                   int processCount) {
		Database database = DatabaseContext::create(
		    makeReference<AsyncVar<ClientDBInfo>>(), Never(), LocalityData(), EnableLocalityLoadBalance::False);
		auto txnProcessor = makeReference<DDTxnProcessor>(database);
		DatabaseConfiguration conf;
		conf.storageTeamSize = teamSize;
		conf.storagePolicy = policy;

		auto collection = std::unique_ptr<DDTeamCollection>(
		    new DDTeamCollection(DDTeamCollectionInitParams{ txnProcessor,
		                                                     UID(0, 0),
		                                                     MoveKeysLock(),
		                                                     PromiseStream<RelocateShard>(),
		                                                     makeReference<ShardsAffectedByTeamFailure>(),
		                                                     conf,
		                                                     {},
		                                                     {},
		                                                     Future<Void>(Void()),
		                                                     makeReference<AsyncVar<bool>>(true),
		                                                     IsPrimary::True,
		                                                     makeReference<AsyncVar<bool>>(false),
		                                                     makeReference<AsyncVar<bool>>(false),
		                                                     PromiseStream<GetMetricsRequest>(),
		                                                     Promise<UID>(),
		                                                     PromiseStream<Promise<int>>(),
		                                                     PromiseStream<Promise<int64_t>>(),
		                                                     PromiseStream<RebalanceStorageQueueRequest>(),
		                                                     makeReference<BulkLoadTaskCollection>(UID(0, 0)) }));

		for (int id = 1; id <= processCount; id++) {
			UID uid(id, 0);
			StorageServerInterface interface;
			interface.uniqueID = uid;
			setTestEndpoint(interface, id);
			int process_id = id;
			int dc_id = process_id / 1000;
			int data_hall_id = process_id / 100;
			int zone_id = process_id / 10;
			int machine_id = process_id / 5;

			printf("testMachineTeamCollection: process_id:%d zone_id:%d machine_id:%d ip_addr:%s\n",
			       process_id,
			       zone_id,
			       machine_id,
			       interface.address().toString().c_str());
			interface.locality.set("processid"_sr, Standalone<StringRef>(std::to_string(process_id)));
			interface.locality.set("machineid"_sr, Standalone<StringRef>(std::to_string(machine_id)));
			interface.locality.set("zoneid"_sr, Standalone<StringRef>(std::to_string(zone_id)));
			interface.locality.set("data_hall"_sr, Standalone<StringRef>(std::to_string(data_hall_id)));
			interface.locality.set("dcid"_sr, Standalone<StringRef>(std::to_string(dc_id)));
			collection->server_info[uid] = makeReference<TCServerInfo>(
			    interface, collection.get(), ProcessClass(), true, collection->storageServerSet);

			collection->server_status.set(
			    uid, ServerStatus(IsFailed::False, IsUndesired::False, IsWiggling::False, interface.locality));
		}

		int totalServerIndex = collection->constructMachinesFromServers();
		printf("testMachineTeamCollection: construct machines for %d servers\n", totalServerIndex);

		return collection;
	}

	static Future<Void> AddTeamsBestOf_UseMachineID() {
		co_await Future<Void>(Void());

		int teamSize = 3; // replication size
		int processSize = 60;
		int desiredTeams = SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER * processSize;
		int maxTeams = SERVER_KNOBS->MAX_TEAMS_PER_SERVER * processSize;

		Reference<IReplicationPolicy> policy =
		    makeReference<PolicyAcross>(teamSize, "zoneid", makeReference<PolicyOne>());
		std::unique_ptr<DDTeamCollection> collection = testMachineTeamCollection(teamSize, policy, processSize);

		collection->addTeamsBestOf(30, desiredTeams, maxTeams);

		ASSERT(collection->sanityCheckTeams() == true);
	}

	static Future<Void> AddTeamsBestOf_NotUseMachineID() {
		co_await Future<Void>(Void());

		int teamSize = 3; // replication size
		int processSize = 60;
		int desiredTeams = SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER * processSize;
		int maxTeams = SERVER_KNOBS->MAX_TEAMS_PER_SERVER * processSize;

		Reference<IReplicationPolicy> policy =
		    makeReference<PolicyAcross>(teamSize, "zoneid", makeReference<PolicyOne>());
		std::unique_ptr<DDTeamCollection> collection = testMachineTeamCollection(teamSize, policy, processSize);

		if (collection == nullptr) {
			fprintf(stderr, "collection is null\n");
			co_return;
		}

		collection->addBestMachineTeams(30); // Create machine teams to help debug
		collection->addTeamsBestOf(30, desiredTeams, maxTeams);
		collection->sanityCheckTeams(); // Server team may happen to be on the same machine team, although unlikely
	}

	static void AddAllTeams_isExhaustive() {
		Reference<IReplicationPolicy> policy = makeReference<PolicyAcross>(3, "zoneid", makeReference<PolicyOne>());
		int processSize = 10;
		int desiredTeams = SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER * processSize;
		int maxTeams = SERVER_KNOBS->MAX_TEAMS_PER_SERVER * processSize;
		std::unique_ptr<DDTeamCollection> collection = testTeamCollection(3, policy, processSize);

		int result = collection->addTeamsBestOf(200, desiredTeams, maxTeams);

		// The maximum number of available server teams without considering zone locality is 120
		// The maximum number of available server teams with zone locality constraint is 120 - 40, because
		// the 40 (5*4*2) server teams whose servers come from the same zone are invalid.
		ASSERT(result == 80);
	}

	static void AddAllTeams_withLimit() {
		Reference<IReplicationPolicy> policy = makeReference<PolicyAcross>(3, "zoneid", makeReference<PolicyOne>());
		int processSize = 10;
		int desiredTeams = SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER * processSize;
		int maxTeams = SERVER_KNOBS->MAX_TEAMS_PER_SERVER * processSize;

		std::unique_ptr<DDTeamCollection> collection = testTeamCollection(3, policy, processSize);

		int result = collection->addTeamsBestOf(10, desiredTeams, maxTeams);

		ASSERT(result >= 10);
	}

	static Future<Void> AddTeamsBestOf_SkippingBusyServers() {
		co_await Future<Void>(Void());
		Reference<IReplicationPolicy> policy = makeReference<PolicyAcross>(3, "zoneid", makeReference<PolicyOne>());
		int processSize = 10;
		int desiredTeams = SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER * processSize;
		int maxTeams = SERVER_KNOBS->MAX_TEAMS_PER_SERVER * processSize;
		int teamSize = 3;
		// state int targetTeamsPerServer = SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER * (teamSize + 1) / 2;
		std::unique_ptr<DDTeamCollection> collection = testTeamCollection(teamSize, policy, processSize);

		collection->addTeam(std::set<UID>({ UID(1, 0), UID(2, 0), UID(3, 0) }), IsInitialTeam::True);
		collection->addTeam(std::set<UID>({ UID(1, 0), UID(3, 0), UID(4, 0) }), IsInitialTeam::True);

		int result = collection->addTeamsBestOf(8, desiredTeams, maxTeams);

		ASSERT(result >= 8);

		for (const auto& [serverID, server] : collection->server_info) {
			auto teamCount = server->getTeams().size();
			ASSERT(teamCount >= 1);
			// ASSERT(teamCount <= targetTeamsPerServer);
		}
	}

	// Due to the randomness in choosing the machine team and the server team from the machine team, it is possible that
	// we may not find the remaining several (e.g., 1 or 2) available teams.
	// It is hard to conclude what is the minimum number of  teams the addTeamsBestOf() should create in this situation.
	static Future<Void> AddTeamsBestOf_NotEnoughServers() {
		co_await Future<Void>(Void());
		Reference<IReplicationPolicy> policy = makeReference<PolicyAcross>(3, "zoneid", makeReference<PolicyOne>());
		int processSize = 5;
		int desiredTeams = SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER * processSize;
		int maxTeams = SERVER_KNOBS->MAX_TEAMS_PER_SERVER * processSize;
		int teamSize = 3;
		std::unique_ptr<DDTeamCollection> collection = testTeamCollection(teamSize, policy, processSize);

		collection->addTeam(std::set<UID>({ UID(1, 0), UID(2, 0), UID(3, 0) }), IsInitialTeam::True);
		collection->addTeam(std::set<UID>({ UID(1, 0), UID(3, 0), UID(4, 0) }), IsInitialTeam::True);

		collection->addBestMachineTeams(10);
		int result = collection->addTeamsBestOf(10, desiredTeams, maxTeams);

		if (collection->machineTeams.size() != 10 || result != 8) {
			collection->traceAllInfo(true); // Debug message
		}

		// NOTE: Due to the pure randomness in selecting a machine for a machine team,
		// we cannot guarantee that all machine teams are created.
		// When we change the selectReplicas function to achieve such guarantee, we can enable the following ASSERT
		ASSERT(collection->machineTeams.size() == 10); // Should create all machine teams

		// We need to guarantee a server always have at least a team so that the server can participate in data
		// distribution
		for (const auto& [serverID, server] : collection->server_info) {
			auto teamCount = server->getTeams().size();
			ASSERT(teamCount >= 1);
		}

		// If we find all available teams, result will be 8 because we prebuild 2 teams
		ASSERT(result == 8);
	}

	static Future<Void> GetTeam_NewServersNotNeeded() {
		Reference<IReplicationPolicy> policy = makeReference<PolicyAcross>(3, "zoneid", makeReference<PolicyOne>());
		int processSize = 5;
		int teamSize = 3;
		std::unique_ptr<DDTeamCollection> collection = testTeamCollection(teamSize, policy, processSize);

		GetStorageMetricsReply mid_avail;
		mid_avail.capacity.bytes = 1000LL * 1024 * 1024;
		mid_avail.available.bytes = 400LL * 1024 * 1024;
		mid_avail.load.bytes = 100LL * 1024 * 1024;

		GetStorageMetricsReply high_avail;
		high_avail.capacity.bytes = 1000LL * 1024 * 1024;
		high_avail.available.bytes = 800LL * 1024 * 1024;
		high_avail.load.bytes = 90LL * 1024 * 1024;

		collection->addTeam(std::set<UID>({ UID(1, 0), UID(2, 0), UID(3, 0) }), IsInitialTeam::True);
		collection->addTeam(std::set<UID>({ UID(2, 0), UID(3, 0), UID(4, 0) }), IsInitialTeam::True);
		collection->disableBuildingTeams();
		collection->setCheckTeamDelay();

		collection->server_info[UID(1, 0)]->setMetrics(mid_avail);
		collection->server_info[UID(2, 0)]->setMetrics(high_avail);
		collection->server_info[UID(3, 0)]->setMetrics(high_avail);
		collection->server_info[UID(4, 0)]->setMetrics(high_avail);

		/*
		 * Suppose  1, 2 and 3 are complete sources, i.e., they have all shards in
		 * the key range being considered for movement. If the caller says that they
		 * don't strictly need new servers and all of these servers are healthy,
		 * maintain status quo.
		 */
		std::vector<UID> completeSources{ UID(1, 0), UID(2, 0), UID(3, 0) };

		GetTeamRequest req(TeamSelect::WANT_COMPLETE_SRCS,
		                   PreferLowerDiskUtil::True,
		                   TeamMustHaveShards::False,
		                   PreferLowerReadUtil::False,
		                   PreferWithinShardLimit::False);
		req.completeSources = completeSources;

		co_await collection->getTeam(req);

		const auto [resTeam, srcFound] = req.reply.getFuture().get();

		std::set<UID> expectedServers{ UID(1, 0), UID(2, 0), UID(3, 0) };
		ASSERT(resTeam.present());
		auto servers = resTeam.get()->getServerIDs();
		const std::set<UID> selectedServers(servers.begin(), servers.end());
		ASSERT(expectedServers == selectedServers);
	}

	static Future<Void> GetTeam_HealthyCompleteSource() {
		Reference<IReplicationPolicy> policy = makeReference<PolicyAcross>(3, "zoneid", makeReference<PolicyOne>());
		int processSize = 5;
		int teamSize = 3;
		std::unique_ptr<DDTeamCollection> collection = testTeamCollection(teamSize, policy, processSize);

		GetStorageMetricsReply mid_avail;
		mid_avail.capacity.bytes = 1000LL * 1024 * 1024;
		mid_avail.available.bytes = 400LL * 1024 * 1024;
		mid_avail.load.bytes = 100LL * 1024 * 1024;

		GetStorageMetricsReply high_avail;
		high_avail.capacity.bytes = 1000LL * 1024 * 1024;
		high_avail.available.bytes = 800LL * 1024 * 1024;
		high_avail.load.bytes = 90LL * 1024 * 1024;

		collection->addTeam(std::set<UID>({ UID(1, 0), UID(2, 0), UID(3, 0) }), IsInitialTeam::True);
		collection->addTeam(std::set<UID>({ UID(2, 0), UID(3, 0), UID(4, 0) }), IsInitialTeam::True);
		collection->disableBuildingTeams();
		collection->setCheckTeamDelay();

		collection->server_info[UID(1, 0)]->setMetrics(mid_avail);
		collection->server_info[UID(2, 0)]->setMetrics(high_avail);
		collection->server_info[UID(3, 0)]->setMetrics(high_avail);
		collection->server_info[UID(4, 0)]->setMetrics(high_avail);
		collection->server_info[UID(1, 0)]->markTeamUnhealthy(0);

		/*
		 * Suppose  1, 2, 3 and 4 are complete sources, i.e., they have all shards in
		 * the key range being considered for movement. If the caller says that they don't
		 * strictly need new servers but '1' is not healthy, see that the other team of
		 * complete sources is selected.
		 */
		std::vector<UID> completeSources{ UID(1, 0), UID(2, 0), UID(3, 0), UID(4, 0) };

		GetTeamRequest req(TeamSelect::WANT_COMPLETE_SRCS,
		                   PreferLowerDiskUtil::True,
		                   TeamMustHaveShards::False,
		                   PreferLowerReadUtil::False,
		                   PreferWithinShardLimit::False);
		req.completeSources = completeSources;

		co_await collection->getTeam(req);

		const auto [resTeam, srcFound] = req.reply.getFuture().get();

		std::set<UID> expectedServers{ UID(2, 0), UID(3, 0), UID(4, 0) };
		ASSERT(resTeam.present());
		auto servers = resTeam.get()->getServerIDs();
		const std::set<UID> selectedServers(servers.begin(), servers.end());

		ASSERT(expectedServers == selectedServers);
	}

	static Future<Void> GetTeam_TrueBestLeastUtilized() {
		Reference<IReplicationPolicy> policy = makeReference<PolicyAcross>(3, "zoneid", makeReference<PolicyOne>());
		int processSize = 5;
		int teamSize = 3;
		std::unique_ptr<DDTeamCollection> collection = testTeamCollection(teamSize, policy, processSize);

		GetStorageMetricsReply mid_avail;
		mid_avail.capacity.bytes = 1000LL * 1024 * 1024;
		mid_avail.available.bytes = 400LL * 1024 * 1024;
		mid_avail.load.bytes = 100LL * 1024 * 1024;

		GetStorageMetricsReply high_avail;
		high_avail.capacity.bytes = 1000LL * 1024 * 1024;
		high_avail.available.bytes = 800LL * 1024 * 1024;
		high_avail.load.bytes = 90LL * 1024 * 1024;

		collection->addTeam(std::set<UID>({ UID(1, 0), UID(2, 0), UID(3, 0) }), IsInitialTeam::True);
		collection->addTeam(std::set<UID>({ UID(2, 0), UID(3, 0), UID(4, 0) }), IsInitialTeam::True);
		collection->disableBuildingTeams();
		collection->setCheckTeamDelay();

		/*
		 * Among server teams that have healthy space available, pick the team that is
		 * least utilized, if the caller says they preferLowerDiskUtil.
		 */

		collection->server_info[UID(1, 0)]->setMetrics(mid_avail);
		collection->server_info[UID(2, 0)]->setMetrics(high_avail);
		collection->server_info[UID(3, 0)]->setMetrics(high_avail);
		collection->server_info[UID(4, 0)]->setMetrics(high_avail);

		std::vector<UID> completeSources{ UID(1, 0), UID(2, 0), UID(3, 0) };

		GetTeamRequest req(TeamSelect::WANT_TRUE_BEST,
		                   PreferLowerDiskUtil::True,
		                   TeamMustHaveShards::False,
		                   PreferLowerReadUtil::False,
		                   PreferWithinShardLimit::False);
		req.completeSources = completeSources;

		co_await collection->getTeam(req);

		const auto [resTeam, srcFound] = req.reply.getFuture().get();

		std::set<UID> expectedServers{ UID(2, 0), UID(3, 0), UID(4, 0) };
		ASSERT(resTeam.present());
		auto servers = resTeam.get()->getServerIDs();
		const std::set<UID> selectedServers(servers.begin(), servers.end());
		ASSERT(expectedServers == selectedServers);
	}

	static Future<Void> GetTeam_TrueBestMostUtilized() {
		Reference<IReplicationPolicy> policy = makeReference<PolicyAcross>(3, "zoneid", makeReference<PolicyOne>());
		int processSize = 5;
		int teamSize = 3;
		std::unique_ptr<DDTeamCollection> collection = testTeamCollection(teamSize, policy, processSize);

		GetStorageMetricsReply mid_avail;
		mid_avail.capacity.bytes = 1000LL * 1024 * 1024;
		mid_avail.available.bytes = 400LL * 1024 * 1024;
		mid_avail.load.bytes = 100LL * 1024 * 1024;

		GetStorageMetricsReply high_avail;
		high_avail.capacity.bytes = 1000LL * 1024 * 1024;
		high_avail.available.bytes = 800LL * 1024 * 1024;
		high_avail.load.bytes = 90LL * 1024 * 1024;

		collection->addTeam(std::set<UID>({ UID(1, 0), UID(2, 0), UID(3, 0) }), IsInitialTeam::True);
		collection->addTeam(std::set<UID>({ UID(2, 0), UID(3, 0), UID(4, 0) }), IsInitialTeam::True);
		collection->disableBuildingTeams();
		collection->setCheckTeamDelay();

		collection->server_info[UID(1, 0)]->setMetrics(mid_avail);
		collection->server_info[UID(2, 0)]->setMetrics(high_avail);
		collection->server_info[UID(3, 0)]->setMetrics(high_avail);
		collection->server_info[UID(4, 0)]->setMetrics(high_avail);

		/*
		 * Among server teams that have healthy space available, pick the team that is
		 * most utilized, if the caller says they don't preferLowerDiskUtil.
		 */
		std::vector<UID> completeSources{ UID(1, 0), UID(2, 0), UID(3, 0) };

		GetTeamRequest req(TeamSelect::WANT_TRUE_BEST,
		                   PreferLowerDiskUtil::False,
		                   TeamMustHaveShards::False,
		                   PreferLowerReadUtil::False,
		                   PreferWithinShardLimit::False);
		req.completeSources = completeSources;

		co_await collection->getTeam(req);

		const auto [resTeam, srcFound] = req.reply.getFuture().get();

		std::set<UID> expectedServers{ UID(1, 0), UID(2, 0), UID(3, 0) };
		ASSERT(resTeam.present());
		auto servers = resTeam.get()->getServerIDs();
		const std::set<UID> selectedServers(servers.begin(), servers.end());
		ASSERT(expectedServers == selectedServers);
	}

	static Future<Void> GetTeam_ServerUtilizationBelowCutoff() {
		Reference<IReplicationPolicy> policy = makeReference<PolicyAcross>(3, "zoneid", makeReference<PolicyOne>());
		int processSize = 5;
		int teamSize = 3;
		std::unique_ptr<DDTeamCollection> collection = testTeamCollection(teamSize, policy, processSize);

		GetStorageMetricsReply low_avail;
		low_avail.capacity.bytes = SERVER_KNOBS->MIN_AVAILABLE_SPACE * 20;
		low_avail.available.bytes = SERVER_KNOBS->MIN_AVAILABLE_SPACE / 2;
		low_avail.load.bytes = 90LL * 1024 * 1024;

		GetStorageMetricsReply high_avail;
		high_avail.capacity.bytes = 2000LL * 1024 * 1024;
		high_avail.available.bytes = 800LL * 1024 * 1024;
		high_avail.load.bytes = 90LL * 1024 * 1024;

		collection->addTeam(std::set<UID>({ UID(1, 0), UID(2, 0), UID(3, 0) }), IsInitialTeam::True);
		collection->addTeam(std::set<UID>({ UID(2, 0), UID(3, 0), UID(4, 0) }), IsInitialTeam::True);
		collection->disableBuildingTeams();
		collection->setCheckTeamDelay();
		// Force the eligibility survey: updateTeamPivotValues() only refreshes once
		// DD_TEAM_PIVOT_UPDATE_DELAY has elapsed, so without this the case depends on how much time
		// earlier tests consumed and fails when run alone.
		collection->teamPivots.lastPivotValuesUpdate = -100;

		collection->server_info[UID(1, 0)]->setMetrics(high_avail);
		collection->server_info[UID(2, 0)]->setMetrics(low_avail);
		collection->server_info[UID(3, 0)]->setMetrics(high_avail);
		collection->server_info[UID(4, 0)]->setMetrics(low_avail);
		collection->server_info[UID(1, 0)]->markTeamUnhealthy(0);

		/*
		 * If the only available team is one where at least one server is low on
		 * space, decline to pick that team. Every server must have some minimum
		 * free space defined by the MIN_AVAILABLE_SPACE server knob.
		 */
		std::vector<UID> completeSources{ UID(1, 0), UID(2, 0), UID(3, 0) };

		GetTeamRequest req(TeamSelect::WANT_TRUE_BEST,
		                   PreferLowerDiskUtil::True,
		                   TeamMustHaveShards::False,
		                   PreferLowerReadUtil::False,
		                   PreferWithinShardLimit::False);
		req.completeSources = completeSources;

		co_await collection->getTeam(req);

		const auto [resTeam, srcFound] = req.reply.getFuture().get();

		ASSERT(!resTeam.present());
	}

	static Future<Void> GetTeam_ServerUtilizationNearCutoff() {
		Reference<IReplicationPolicy> policy = makeReference<PolicyAcross>(3, "zoneid", makeReference<PolicyOne>());
		int processSize = 5;
		int teamSize = 3;
		std::unique_ptr<DDTeamCollection> collection = testTeamCollection(teamSize, policy, processSize);

		GetStorageMetricsReply low_avail;
		if (SERVER_KNOBS->MIN_AVAILABLE_SPACE_RATIO > 0) {
			/* Pick a capacity where MIN_AVAILABLE_SPACE_RATIO of the capacity would be higher than MIN_AVAILABLE_SPACE
			 */
			low_avail.capacity.bytes =
			    SERVER_KNOBS->MIN_AVAILABLE_SPACE * (2 / SERVER_KNOBS->MIN_AVAILABLE_SPACE_RATIO);
		} else {
			low_avail.capacity.bytes = 2000LL * 1024 * 1024;
		}
		low_avail.available.bytes = (SERVER_KNOBS->MIN_AVAILABLE_SPACE_RATIO * 1.1) * low_avail.capacity.bytes;
		low_avail.load.bytes = 90LL * 1024 * 1024;

		GetStorageMetricsReply high_avail;
		high_avail.capacity.bytes = 2000LL * 1024 * 1024;
		high_avail.available.bytes = 800LL * 1024 * 1024;
		high_avail.load.bytes = 90LL * 1024 * 1024;

		collection->addTeam(std::set<UID>({ UID(1, 0), UID(2, 0), UID(3, 0) }), IsInitialTeam::True);
		collection->addTeam(std::set<UID>({ UID(2, 0), UID(3, 0), UID(4, 0) }), IsInitialTeam::True);
		collection->addTeam(std::set<UID>({ UID(3, 0), UID(4, 0), UID(5, 0) }), IsInitialTeam::True);
		collection->disableBuildingTeams();
		collection->setCheckTeamDelay();
		// Force the eligibility survey; see GetTeam_ServerUtilizationBelowCutoff.
		collection->teamPivots.lastPivotValuesUpdate = -100;

		collection->server_info[UID(1, 0)]->setMetrics(high_avail);
		collection->server_info[UID(2, 0)]->setMetrics(low_avail);
		collection->server_info[UID(3, 0)]->setMetrics(high_avail);
		collection->server_info[UID(4, 0)]->setMetrics(low_avail);
		collection->server_info[UID(5, 0)]->setMetrics(high_avail);
		collection->server_info[UID(1, 0)]->markTeamUnhealthy(0);

		/*
		 * If the only available team is one where all servers are low on space,
		 * test that each server has at least MIN_AVAILABLE_SPACE_RATIO (server knob)
		 * percentage points of capacity free before picking that team.
		 */
		std::vector<UID> completeSources{ UID(1, 0), UID(2, 0), UID(3, 0) };

		GetTeamRequest req(TeamSelect::WANT_TRUE_BEST,
		                   PreferLowerDiskUtil::True,
		                   TeamMustHaveShards::False,
		                   PreferLowerReadUtil::False,
		                   PreferWithinShardLimit::False);
		req.completeSources = completeSources;

		co_await collection->getTeam(req);

		const auto& [resTeam, srcTeamFound] = req.reply.getFuture().get();

		ASSERT(!resTeam.present());
	}

	// Above AVAILABLE_SPACE_RATIO_CUTOFF the free-space multiplier is identically 1.0, so destination
	// ranking degenerates to absolute bytes: a team at 10% free is preferred over one at 90% free if it
	// holds slightly fewer bytes. Free space is an eligibility floor, not a gradient, so nothing pushes
	// DD to level utilization between two teams that both have room.
	//
	// If free space is ever given influence above the cutoff this test should fail: invert the
	// expectation to the roomier team rather than deleting the case, so the policy change stays visible.
	static Future<Void> GetTeam_FreeSpaceIgnoredAboveCutoff() {
		Reference<IReplicationPolicy> policy = makeReference<PolicyAcross>(3, "zoneid", makeReference<PolicyOne>());
		int processSize = 6;
		int teamSize = 3;
		std::unique_ptr<DDTeamCollection> collection = testTeamCollection(teamSize, policy, processSize);

		const int64_t MB = 1024LL * 1024;
		const int64_t capacity = 10000 * MB;

		// 90% free, holding 100 MB.
		GetStorageMetricsReply roomy;
		roomy.capacity.bytes = capacity;
		roomy.available.bytes = 9000 * MB;
		roomy.load.bytes = 100 * MB;

		// 10% free, holding 90 MB. Stays above MIN_AVAILABLE_SPACE_RATIO +
		// MIN_AVAILABLE_SPACE_RATIO_SAFETY_BUFFER (0.06), so it remains an eligible destination.
		GetStorageMetricsReply nearlyFull;
		nearlyFull.capacity.bytes = capacity;
		nearlyFull.available.bytes = 1000 * MB;
		nearlyFull.load.bytes = 90 * MB;

		collection->addTeam(std::set<UID>({ UID(1, 0), UID(2, 0), UID(3, 0) }), IsInitialTeam::True);
		collection->addTeam(std::set<UID>({ UID(4, 0), UID(5, 0), UID(6, 0) }), IsInitialTeam::True);
		collection->disableBuildingTeams();
		collection->setCheckTeamDelay();

		for (int id = 1; id <= 3; ++id) {
			collection->server_info[UID(id, 0)]->setMetrics(roomy);
		}
		for (int id = 4; id <= 6; ++id) {
			collection->server_info[UID(id, 0)]->setMetrics(nearlyFull);
		}

		// Force the first refresh, or destination eligibility is never computed and this asserts
		// nothing: DD_TEAM_PIVOT_UPDATE_DELAY never elapses while now() is still near zero.
		collection->teamPivots.lastPivotValuesUpdate = -100;

		// Both teams are healthy, so the pivot is the median of {0.90, 0.10} = 0.10, which the
		// nearly-full team meets exactly: both are eligible and the choice is made purely on bytes.
		GetTeamRequest req(TeamSelect::WANT_TRUE_BEST,
		                   PreferLowerDiskUtil::True,
		                   TeamMustHaveShards::False,
		                   PreferLowerReadUtil::False,
		                   PreferWithinShardLimit::False);

		co_await collection->getTeam(req);

		const auto& [resTeam, srcFound] = req.reply.getFuture().get();

		ASSERT(resTeam.present());
		auto ids = resTeam.get()->getServerIDs();
		const std::set<UID> selected(ids.begin(), ids.end());

		// Asking for the least-utilized team yields the one with 10% free, not the one with 90%.
		const std::set<UID> nearlyFullTeam{ UID(4, 0), UID(5, 0), UID(6, 0) };
		ASSERT(selected == nearlyFullTeam);
		ASSERT_LT(resTeam.get()->getMinAvailableSpaceRatio(), 0.5);
	}

	// A destination team must be *fully* healthy, so during a migration a brand-new empty server whose
	// teams all still contain an excluded member has no eligible destination team and receives nothing,
	// however much free space it has: DD prefers a half-full healthy team to an empty unhealthy one.
	// Health filtering is right in itself; what this pins down is that per-team eligibility turns "not
	// the best destination" into "not a destination at all" until those teams are rebuilt.
	//
	// trackTeamHealth does not run in these fixtures, so the team is marked unhealthy directly and
	// server_status is set only to document intent.
	//
	// A change that lets such a server receive data should fail this case: update the expectation
	// rather than deleting it.
	static Future<Void> GetTeam_UnhealthyTeamStrandsEmptyServer() {
		Reference<IReplicationPolicy> policy = makeReference<PolicyAcross>(3, "zoneid", makeReference<PolicyOne>());
		int processSize = 6;
		int teamSize = 3;
		std::unique_ptr<DDTeamCollection> collection = testTeamCollection(teamSize, policy, processSize);

		const int64_t MB = 1024LL * 1024;
		const int64_t capacity = 10000 * MB;

		// Surviving old hosts: half full, and holding real data.
		GetStorageMetricsReply loaded;
		loaded.capacity.bytes = capacity;
		loaded.available.bytes = 5000 * MB;
		loaded.load.bytes = 500 * MB;

		// Freshly added hosts: empty.
		GetStorageMetricsReply empty;
		empty.capacity.bytes = capacity;
		empty.available.bytes = 9900 * MB;
		empty.load.bytes = 0;

		collection->addTeam(std::set<UID>({ UID(1, 0), UID(2, 0), UID(3, 0) }), IsInitialTeam::True);
		collection->addTeam(std::set<UID>({ UID(4, 0), UID(5, 0), UID(6, 0) }), IsInitialTeam::True);
		collection->disableBuildingTeams();
		collection->setCheckTeamDelay();

		for (int id = 1; id <= 3; ++id) {
			collection->server_info[UID(id, 0)]->setMetrics(loaded);
		}
		for (int id = 4; id <= 6; ++id) {
			collection->server_info[UID(id, 0)]->setMetrics(empty);
		}

		// Server 4 stands in for a still-excluded old host teamed with new servers 5 and 6; server 6 is
		// the new host expected to be stranded.
		const UID excludedServer(4, 0);
		collection->server_status.set(
		    excludedServer,
		    ServerStatus(IsFailed::False,
		                 IsUndesired::True,
		                 IsWiggling::False,
		                 collection->server_info[excludedServer]->getLastKnownInterface().locality));
		collection->server_info[excludedServer]->markTeamUnhealthy(0);

		// Force the pivot refresh, so the empty team is proven rejected on health rather than merely
		// left uncomputed.
		collection->teamPivots.lastPivotValuesUpdate = -100;

		GetTeamRequest req(TeamSelect::WANT_TRUE_BEST,
		                   PreferLowerDiskUtil::True,
		                   TeamMustHaveShards::False,
		                   PreferLowerReadUtil::False,
		                   PreferWithinShardLimit::False);

		co_await collection->getTeam(req);

		const auto& [resTeam, srcFound] = req.reply.getFuture().get();

		ASSERT(resTeam.present());
		auto ids = resTeam.get()->getServerIDs();
		const std::set<UID> selected(ids.begin(), ids.end());

		// The half-full team is chosen and the empty one is never offered, so the empty servers cannot
		// converge toward the rest of the cluster.
		const std::set<UID> loadedTeam{ UID(1, 0), UID(2, 0), UID(3, 0) };
		ASSERT(selected == loadedTeam);
		ASSERT(!selected.contains(UID(6, 0)));
		ASSERT_GT(resTeam.get()->getLoadBytes(false), 0);
	}

	static Future<Void> GetTeam_TrueBestLeastReadBandwidth() {
		Reference<IReplicationPolicy> policy = makeReference<PolicyAcross>(1, "zoneid", makeReference<PolicyOne>());
		int processSize = 5;
		int teamSize = 1;
		std::unique_ptr<DDTeamCollection> collection = testTeamCollection(teamSize, policy, processSize);

		int64_t capacity = 1000LL * 1024 * 1024, available = 800LL * 1024 * 1024;
		std::vector<int64_t> read_bandwidths{
			300LL * 1024 * 1024, 100LL * 1024 * 1024, 500LL * 1024 * 1024, 100LL * 1024 * 1024, 900LL * 1024 * 1024
		};
		std::vector<int64_t> load_bytes{
			50LL * 1024 * 1024, 600LL * 1024 * 1024, 800LL * 1024 * 1024, 200LL * 1024 * 1024, 100LL * 1024 * 1024
		};
		GetStorageMetricsReply metrics[5];
		for (int i = 0; i < 5; ++i) {
			metrics[i].capacity.bytes = capacity;
			metrics[i].available.bytes = available;
			metrics[i].load.bytesReadPerKSecond = read_bandwidths[i];
			metrics[i].load.bytes = load_bytes[i];
			collection->addTeam(std::set<UID>({ UID(i + 1, 0) }), IsInitialTeam::True);
			collection->server_info[UID(i + 1, 0)]->setMetrics(metrics[i]);
		}

		collection->disableBuildingTeams();
		collection->setCheckTeamDelay();

		auto preferLowerDiskUtil = PreferLowerDiskUtil::True;
		auto teamMustHaveShards = TeamMustHaveShards::False;
		auto forReadBalance = ForReadBalance::True;
		std::vector<UID> completeSources{ UID(1, 0), UID(2, 0), UID(3, 0) };

		GetTeamRequest req(TeamSelect::WANT_TRUE_BEST,
		                   preferLowerDiskUtil,
		                   teamMustHaveShards,
		                   PreferLowerReadUtil::True,
		                   PreferWithinShardLimit::False,
		                   forReadBalance);
		req.completeSources = completeSources;

		GetTeamRequest reqHigh(TeamSelect::WANT_TRUE_BEST,
		                       PreferLowerDiskUtil::False,
		                       teamMustHaveShards,
		                       PreferLowerReadUtil::False,
		                       PreferWithinShardLimit::False,
		                       forReadBalance);

		co_await (collection->getTeam(req) && collection->getTeam(reqHigh));
		auto [resTeam, resTeamSrcFound] = req.reply.getFuture().get();
		auto [resTeamHigh, resTeamHighSrcFound] = reqHigh.reply.getFuture().get();

		std::set<UID> expectedServers{ UID(4, 0) };
		std::set<UID> expectedServersHigh{ UID(5, 0) };

		ASSERT(resTeam.present());
		ASSERT(resTeamHigh.present());
		auto servers = resTeam.get()->getServerIDs(), serversHigh = resTeamHigh.get()->getServerIDs();
		const std::set<UID> selectedServers(servers.begin(), servers.end()),
		    selectedServersHigh(serversHigh.begin(), serversHigh.end());
		// for (auto id : selectedServers)
		// 	std::cout << id.toString() << std::endl;
		ASSERT(expectedServers == selectedServers);
		ASSERT(expectedServersHigh == selectedServersHigh);

		resTeam.get()->addReadInFlightToTeam(50);
		req.reply.reset();
		co_await collection->getTeam(req);
		auto [resTeam1, resTeam1Found] = req.reply.getFuture().get();
		std::set<UID> expectedServers1{ UID(2, 0) };
		auto servers1 = resTeam1.get()->getServerIDs();
		const std::set<UID> selectedServers1(servers1.begin(), servers1.end());
		ASSERT(expectedServers1 == selectedServers1);
	}

	static Future<Void> GetTeam_DeprioritizeWigglePausedTeam() {
		Reference<IReplicationPolicy> policy = makeReference<PolicyAcross>(3, "zoneid", makeReference<PolicyOne>());
		int processSize = 5;
		int teamSize = 3;
		std::unique_ptr<DDTeamCollection> collection = testTeamCollection(teamSize, policy, processSize);
		GetStorageMetricsReply mid_avail;
		mid_avail.capacity.bytes = 1000LL * 1024 * 1024;
		mid_avail.available.bytes = 400LL * 1024 * 1024;
		mid_avail.load.bytes = 100LL * 1024 * 1024;

		GetStorageMetricsReply high_avail;
		high_avail.capacity.bytes = 1000LL * 1024 * 1024;
		high_avail.available.bytes = 800LL * 1024 * 1024;
		high_avail.load.bytes = 90LL * 1024 * 1024;

		collection->addTeam(std::set<UID>({ UID(1, 0), UID(2, 0), UID(3, 0) }), IsInitialTeam::True);
		collection->addTeam(std::set<UID>({ UID(2, 0), UID(3, 0), UID(4, 0) }), IsInitialTeam::True);
		collection->disableBuildingTeams();
		collection->setCheckTeamDelay();

		collection->server_info[UID(1, 0)]->setMetrics(mid_avail);
		collection->server_info[UID(2, 0)]->setMetrics(high_avail);
		collection->server_info[UID(3, 0)]->setMetrics(high_avail);
		collection->server_info[UID(4, 0)]->setMetrics(high_avail);

		collection->wigglingId = UID(4, 0);
		collection->pauseWiggle = makeReference<AsyncVar<bool>>(true);

		std::vector<UID> completeSources{ UID(1, 0), UID(2, 0), UID(3, 0) };

		GetTeamRequest req(TeamSelect::WANT_TRUE_BEST,
		                   PreferLowerDiskUtil::True,
		                   TeamMustHaveShards::False,
		                   PreferLowerReadUtil::False,
		                   PreferWithinShardLimit::False);
		req.completeSources = completeSources;

		co_await collection->getTeam(req);

		const auto [resTeam, srcFound] = req.reply.getFuture().get();

		std::set<UID> expectedServers{ UID(1, 0), UID(2, 0), UID(3, 0) };
		ASSERT(resTeam.present());
		auto servers = resTeam.get()->getServerIDs();
		const std::set<UID> selectedServers(servers.begin(), servers.end());
		ASSERT(expectedServers == selectedServers);
	}

	// Cut off high Cpu teams
	static Future<Void> GetTeam_CutOffByCpu() {
		Reference<IReplicationPolicy> policy = makeReference<PolicyAcross>(1, "zoneid", makeReference<PolicyOne>());
		int processSize = 4;
		int teamSize = 1;
		std::unique_ptr<DDTeamCollection> collection = testTeamCollection(teamSize, policy, processSize);
		GetTeamRequest bestReq(TeamSelect::WANT_TRUE_BEST,
		                       PreferLowerDiskUtil::True,
		                       TeamMustHaveShards::False,
		                       PreferLowerReadUtil::True,
		                       PreferWithinShardLimit::False,
		                       ForReadBalance::True);
		GetTeamRequest randomReq(TeamSelect::ANY,
		                         PreferLowerDiskUtil::True,
		                         TeamMustHaveShards::False,
		                         PreferLowerReadUtil::True,
		                         PreferWithinShardLimit::False,
		                         ForReadBalance::True);
		collection->teamPivots.lastPivotValuesUpdate = -100;

		int64_t capacity = SERVER_KNOBS->MIN_AVAILABLE_SPACE * 20, loadBytes = 90LL * 1024 * 1024;
		GetStorageMetricsReply high_s_high_r;
		high_s_high_r.capacity.bytes = capacity;
		high_s_high_r.available.bytes = SERVER_KNOBS->MIN_AVAILABLE_SPACE * 5;
		high_s_high_r.load.bytes = loadBytes;
		high_s_high_r.load.opsReadPerKSecond = 7000LL * 1000;

		GetStorageMetricsReply high_s_low_r;
		high_s_low_r.capacity.bytes = capacity;
		high_s_low_r.available.bytes = SERVER_KNOBS->MIN_AVAILABLE_SPACE * 5;
		high_s_low_r.load.bytes = loadBytes;
		high_s_low_r.load.opsReadPerKSecond = 100LL * 1000;

		GetStorageMetricsReply low_s_low_r;
		low_s_low_r.capacity.bytes = capacity;
		low_s_low_r.available.bytes = SERVER_KNOBS->MIN_AVAILABLE_SPACE / 2;
		low_s_low_r.load.bytes = loadBytes;
		low_s_low_r.load.opsReadPerKSecond = 100LL * 1000;

		HealthMetrics::StorageStats low_cpu, mid_cpu, high_cpu;
		// use constant cutoff value
		bool maxCutoff = deterministicRandom()->coinflip();
		if (!maxCutoff) {
			// use pivot value as cutoff
			auto ratio = KnobValueRef::create(double{ 0.7 });
			setServerKnob("cpu_pivot_ratio", ratio);
		}
		low_cpu.cpuUsage = SERVER_KNOBS->MAX_DEST_CPU_PERCENT - 60;
		mid_cpu.cpuUsage = SERVER_KNOBS->MAX_DEST_CPU_PERCENT - 40;
		high_cpu.cpuUsage = maxCutoff ? SERVER_KNOBS->MAX_DEST_CPU_PERCENT + 1 : SERVER_KNOBS->MAX_DEST_CPU_PERCENT - 1;

		// high space, low cpu, high read (in pool)
		collection->addTeam(std::set<UID>({ UID(1, 0) }), IsInitialTeam::True);
		collection->server_info[UID(1, 0)]->setMetrics(high_s_high_r);
		collection->server_info[UID(1, 0)]->setStorageStats(low_cpu);
		// high space, mid cpu, low read (in pool)
		collection->addTeam(std::set<UID>({ UID(2, 0) }), IsInitialTeam::True);
		collection->server_info[UID(2, 0)]->setMetrics(high_s_low_r);
		collection->server_info[UID(2, 0)]->setStorageStats(mid_cpu);
		// low space, low cpu, low read (not in pool)
		collection->addTeam(std::set<UID>({ UID(3, 0) }), IsInitialTeam::True);
		collection->server_info[UID(3, 0)]->setMetrics(low_s_low_r);
		collection->server_info[UID(3, 0)]->setStorageStats(low_cpu);
		// high space, high cpu, low read (not in pool)
		collection->addTeam(std::set<UID>({ UID(4, 0) }), IsInitialTeam::True);
		collection->server_info[UID(4, 0)]->setMetrics(high_s_low_r);
		collection->server_info[UID(4, 0)]->setStorageStats(high_cpu);

		collection->disableBuildingTeams();
		collection->setCheckTeamDelay();

		co_await collection->getTeam(bestReq);
		const auto [bestTeam, found1] = bestReq.reply.getFuture().get();
		fmt::print("{} {} {}\n",
		           SERVER_KNOBS->CPU_PIVOT_RATIO,
		           collection->teamPivots.pivotCPU,
		           collection->teamPivots.pivotAvailableSpaceRatio);
		ASSERT(bestTeam.present());
		ASSERT_EQ(bestTeam.get()->getServerIDs(), std::vector<UID>{ UID(2, 0) });

		co_await collection->getTeam(randomReq);
		const auto [randomTeam, found2] = randomReq.reply.getFuture().get();
		if (randomTeam.present()) {
			CODE_PROBE(true, "Unit Test Random Team Return Candidate.");
			ASSERT_NE(randomTeam.get()->getServerIDs(), std::vector<UID>{ UID(3, 0) });
			ASSERT_NE(randomTeam.get()->getServerIDs(), std::vector<UID>{ UID(4, 0) });
		}
	}

	static Future<Void> GetTeam_PreferShardsWithinLimit() {
		ASSERT(SERVER_KNOBS->ENFORCE_SHARD_COUNT_PER_TEAM);
		Reference<IReplicationPolicy> policy = makeReference<PolicyAcross>(3, "zoneid", makeReference<PolicyOne>());
		int processSize = 5;
		int teamSize = 3;
		auto shardsAffectedByTeamFailure = makeReference<ShardsAffectedByTeamFailure>();
		std::unique_ptr<DDTeamCollection> collection =
		    testTeamCollection(teamSize, policy, processSize, shardsAffectedByTeamFailure);

		collection->addTeam(std::set<UID>({ UID(1, 0), UID(2, 0), UID(3, 0) }), IsInitialTeam::True);
		collection->addTeam(std::set<UID>({ UID(2, 0), UID(3, 0), UID(4, 0) }), IsInitialTeam::True);
		collection->disableBuildingTeams();
		collection->setCheckTeamDelay();

		// Assign more than SERVER_KNOBS->DESIRED_MAX_SHARDS_PER_TEAM shards to the first team.
		std::vector<Key> randomKeys;
		for (int i = 0; i < SERVER_KNOBS->DESIRED_MAX_SHARDS_PER_TEAM + 10; ++i) {
			Key randomKey = Key(deterministicRandom()->randomAlphaNumeric(deterministicRandom()->randomInt(1, 1500)));
			randomKeys.push_back(randomKey);
		}
		std::sort(randomKeys.begin(), randomKeys.end());
		ShardsAffectedByTeamFailure::Team highShardTeam({ UID(1, 0), UID(2, 0), UID(3, 0) }, true);
		ASSERT(!randomKeys.empty());
		for (int i = 0; i < randomKeys.size() - 1; ++i) {
			shardsAffectedByTeamFailure->assignRangeToTeams(KeyRangeRef(randomKeys[i], randomKeys[i + 1]),
			                                                { highShardTeam });
		}

		// Call getTeam and check that the second team should always be the selected team.
		GetTeamRequest req(deterministicRandom()->coinflip() ? TeamSelect::WANT_TRUE_BEST : TeamSelect::ANY,
		                   PreferLowerDiskUtil::False,
		                   TeamMustHaveShards::False,
		                   PreferLowerReadUtil::False,
		                   PreferWithinShardLimit::True);

		co_await collection->getTeam(req);

		const auto [resTeam, srcFound] = req.reply.getFuture().get();

		std::set<UID> expectedServers{ UID(2, 0), UID(3, 0), UID(4, 0) };
		ASSERT(resTeam.present());
		auto servers = resTeam.get()->getServerIDs();
		const std::set<UID> selectedServers(servers.begin(), servers.end());
		ASSERT(expectedServers == selectedServers);
	}

	static Future<Void> InitializeStorage_RecruitmentFailedCooldownReleasesId() {
		auto collection = testTeamCollection(1, makeReference<PolicyOne>(), 0);

		RecruitStorageReply candidate;
		const NetworkAddress workerAddress(IPAddress(0x01010101), 4500);
		candidate.worker.tLog = RequestStream<InitializeTLogRequest>(Endpoint({ workerAddress }, UID(1, 2)));
		candidate.worker.storage = RequestStream<InitializeStorageRequest>();

		DDEnabledState ddEnabledState;
		Future<Void> recruitment =
		    collection->initializeStorage(candidate, ddEnabledState, false, makeReference<TSSPairState>());
		InitializeStorageRequest request = co_await candidate.worker.storage.getFuture();

		ASSERT(collection->recruitingStream.get() == 1);
		ASSERT(collection->recruitingIds.contains(request.interfaceId));
		ASSERT(collection->recruitingLocalities.contains(workerAddress));

		Future<Void> countChanged = collection->recruitingStream.onChange();
		request.reply.sendError(recruitment_failed());
		co_await countChanged;

		ASSERT(!recruitment.isReady());
		ASSERT(collection->recruitingStream.get() == 0);
		ASSERT(!collection->recruitingIds.contains(request.interfaceId));
		ASSERT(collection->recruitingLocalities.contains(workerAddress));

		recruitment.cancel();
		co_await delay(0);
	}

	struct TimedRelocation {
		double receivedAt;
		RelocateShard request;
	};

	static Future<std::vector<TimedRelocation>> observePeriodicRelocations(
	    FutureStream<RelocateShard> relocations,
	    Reference<AsyncVar<bool>> processingUnhealthy) {
		std::vector<TimedRelocation> observed;
		observed.reserve(4);
		for (int i = 0; i < 4; ++i) {
			RelocateShard request = co_await relocations;
			observed.push_back({ now(), std::move(request) });
		}

		// Close the observation window, then unwind the synchronous output.send() callback before
		// the caller can destroy the collection.
		processingUnhealthy->set(true);
		co_await delay(0);
		co_return observed;
	}

	static Future<Void> StorageServerFailureTracker_ReadyRecoverySkipsRemovalCheck() {
		auto collection = testTeamCollection(1, makeReference<PolicyOne>(), 1);
		auto txnProcessor = makeReference<DDTeamCollectionTestTxnProcessor>(collection->dbContext());
		collection->db = txnProcessor;

		Reference<TCServerInfo> server = collection->server_info.at(UID(1, 0));
		StorageServerInterface interface = server->getLastKnownInterface();
		FutureStream<ReplyPromise<Void>> failureRequests = interface.waitFailure.getFuture();

		NetworkAddress address = interface.waitFailure.getEndpoint().getPrimaryAddress();
		IFailureMonitor& failureMonitor = IFailureMonitor::failureMonitor();
		FailureStatus previousStatus = failureMonitor.getState(address);
		failureMonitor.setStatus(address, FailureStatus(false));

		collection->doBuildTeams = false;
		ServerStatus status(IsFailed::True, IsUndesired::False, IsWiggling::False, interface.locality);
		Future<Void> tracker = collection->storageServerFailureTracker(server.getPtr(), &status, 1);

		ASSERT(!tracker.isReady());
		ASSERT(failureRequests.isReady());
		ASSERT(!status.isFailed);
		ASSERT(!collection->server_status.get(server->getId()).isFailed);
		ASSERT(collection->doBuildTeams);
		ASSERT_EQ(txnProcessor->getDataRemovalCheckCount(), 0);

		tracker.cancel();
		failureMonitor.setStatus(address, previousStatus);
		co_await delay(0);
	}

	static Future<Void> MonitorStorageServerRecruitment_TracksRecruitmentTransitions() {
		auto collection = testTeamCollection(1, makeReference<PolicyOne>(), 0);
		const std::string trackingKey = collection->storageServerRecruitmentEventHolder->trackingKey;
		// Sim2 can delay the production timer independently of the test's timer.
		const double idleWait = SERVER_KNOBS->RECRUITMENT_IDLE_DELAY + FLOW_KNOBS->MAX_BUGGIFIED_DELAY + 0.01;
		Future<Void> monitor = collection->monitorStorageServerRecruitment();

		ASSERT_EQ(latestEventCache.get(trackingKey).getValue("State"), "Idle");

		collection->recruitingStream.set(1);
		ASSERT_EQ(latestEventCache.get(trackingKey).getValue("State"), "Recruiting");
		ASSERT_EQ(latestEventCache.get(trackingKey).getValue("IsTSS"), "False");

		collection->isTssRecruiting = true;
		collection->recruitingStream.set(2);
		ASSERT_EQ(latestEventCache.get(trackingKey).getValue("State"), "Recruiting");
		ASSERT_EQ(latestEventCache.get(trackingKey).getValue("IsTSS"), "True");

		collection->recruitingStream.set(0);
		ASSERT_EQ(latestEventCache.get(trackingKey).getValue("State"), "Recruiting");
		collection->recruitingStream.set(1);
		co_await delay(idleWait, TaskPriority::DataDistribution);
		ASSERT_EQ(latestEventCache.get(trackingKey).getValue("State"), "Recruiting");

		collection->recruitingStream.set(0);
		co_await delay(idleWait, TaskPriority::DataDistribution);
		ASSERT_EQ(latestEventCache.get(trackingKey).getValue("State"), "Idle");

		monitor.cancel();
		co_await delay(0);
	}

	static Future<Void> WaitServerListChange_RestartsFetchOnRemoval() {
		auto collection = testTeamCollection(1, makeReference<PolicyOne>(), 0);
		auto txnProcessor = makeReference<DDTeamCollectionTestTxnProcessor>(collection->dbContext());
		collection->db = txnProcessor;

		DDEnabledState ddEnabledState;
		PromiseStream<Void> serverRemoved;
		FutureStream<Void> removalEvents = serverRemoved.getFuture();
		Future<Void> monitor = collection->waitServerListChange(removalEvents, ddEnabledState);

		ASSERT_EQ(txnProcessor->getServerListFetchCount(), 0);
		co_await delay(SERVER_KNOBS->SERVER_LIST_DELAY + FLOW_KNOBS->MAX_BUGGIFIED_DELAY + 0.01,
		               TaskPriority::DataDistributionLaunch);
		ASSERT_EQ(txnProcessor->getServerListFetchCount(), 1);
		ASSERT(txnProcessor->isServerListFetchActive(0));

		serverRemoved.send(Void());
		ASSERT(!removalEvents.isReady());
		ASSERT_EQ(txnProcessor->getServerListFetchCount(), 2);
		ASSERT(!txnProcessor->isServerListFetchActive(0));
		ASSERT(txnProcessor->isServerListFetchActive(1));

		ServerWorkerInfos infos;
		infos.readVersion = 1;
		txnProcessor->completeServerListFetch(1, std::move(infos));
		ASSERT(!txnProcessor->isServerListFetchActive(1));
		ASSERT(!monitor.isReady());

		monitor.cancel();
		co_await delay(0);
	}

	static Future<Void> TeamTracker_RetriesMergedShardForUndesiredServer() {
		constexpr double checkTeamDelay = 0.05;

		auto shards = makeReference<ShardsAffectedByTeamFailure>();
		shards->setCheckMode(ShardsAffectedByTeamFailure::CheckMode::ForceCheck);

		const UID undesired(1, 0), leftServer(2, 0), rightServer(3, 0), healthy1(4, 0), healthy2(5, 0);
		const ShardsAffectedByTeamFailure::Team left({ undesired, leftServer }, true);
		const ShardsAffectedByTeamFailure::Team right({ undesired, rightServer }, true);
		const ShardsAffectedByTeamFailure::Team healthy({ healthy1, healthy2 }, true);
		const KeyRange mergedRange = KeyRangeRef("a"_sr, "c"_sr);
		const KeyRange leftRange = KeyRangeRef("a"_sr, "b"_sr);
		const KeyRange rightRange = KeyRangeRef("b"_sr, "c"_sr);

		shards->assignRangeToTeams(leftRange, { left });
		shards->assignRangeToTeams(rightRange, { right });

		Reference<IReplicationPolicy> policy = makeReference<PolicyAcross>(2, "zoneid", makeReference<PolicyOne>());
		auto collection = testTeamCollection(2, policy, 5, shards);
		collection->teamCollections = { collection.get() };
		collection->initialFailureReactionDelay = Future<Void>(Void());
		ASSERT(!collection->processingUnhealthy->get());
		collection->teamCollectionInfoEventHolder =
		    makeReference<EventCacheHolder>("TeamTrackerRetriesMergedShardForUndesiredServer");
		collection->server_status.set(
		    undesired,
		    ServerStatus(IsFailed::False,
		                 IsUndesired::True,
		                 IsWiggling::False,
		                 collection->server_info[undesired]->getLastKnownInterface().locality));
		FutureStream<RelocateShard> relocations = collection->output.getFuture();

		const int processingUnhealthyListenersWithoutTrackers =
		    collection->processingUnhealthy->onChange().getFutureReferenceCount();
		const int pipelineFullListenersWithoutTrackers = collection->pipelineFull->onChange().getFutureReferenceCount();
		collection->addTeam({ collection->server_info[healthy1], collection->server_info[healthy2] },
		                    IsInitialTeam::True,
		                    IsRedundantTeam::False,
		                    checkTeamDelay);
		co_await delay(0.01);
		ASSERT_EQ(collection->processingUnhealthy->onChange().getFutureReferenceCount(),
		          processingUnhealthyListenersWithoutTrackers);
		ASSERT_EQ(collection->pipelineFull->onChange().getFutureReferenceCount(), pipelineFullListenersWithoutTrackers);

		collection->addTeam({ collection->server_info[undesired], collection->server_info[leftServer] },
		                    IsInitialTeam::True,
		                    IsRedundantTeam::False,
		                    checkTeamDelay);
		collection->addTeam({ collection->server_info[undesired], collection->server_info[rightServer] },
		                    IsInitialTeam::True,
		                    IsRedundantTeam::False,
		                    checkTeamDelay);
		co_await delay(0.01);

		ASSERT(relocations.isReady());
		RelocateShard initialLeft = relocations.pop();
		ASSERT(relocations.isReady());
		RelocateShard initialRight = relocations.pop();
		ASSERT(!relocations.isReady());
		ASSERT((initialLeft.keys == leftRange && initialRight.keys == rightRange) ||
		       (initialLeft.keys == rightRange && initialRight.keys == leftRange));
		TraceEventFields initialTeamCollectionInfo =
		    latestEventCache.get(collection->teamCollectionInfoEventHolder->trackingKey);
		ASSERT_GT(initialTeamCollectionInfo.size(), 0);
		const std::string initialTeamCollectionInfoTime = initialTeamCollectionInfo.getValue("Time");

		shards->defineShard(mergedRange);
		shards->moveShard(leftRange, { healthy });
		shards->finishMove(leftRange);
		shards->moveShard(rightRange, { healthy });
		shards->finishMove(rightRange);
		ASSERT_EQ(shards->getNumberOfShards(undesired), 2);

		co_await delay(checkTeamDelay + 0.01);
		ASSERT(relocations.isReady());
		RelocateShard retryLeft = relocations.pop();
		ASSERT(relocations.isReady());
		RelocateShard retryRight = relocations.pop();
		ASSERT(!relocations.isReady());
		ASSERT(retryLeft.keys == mergedRange);
		ASSERT(retryRight.keys == mergedRange);
		ASSERT_EQ(retryLeft.priority, SERVER_KNOBS->PRIORITY_TEAM_CONTAINS_UNDESIRED_SERVER);
		ASSERT_EQ(retryRight.priority, SERVER_KNOBS->PRIORITY_TEAM_CONTAINS_UNDESIRED_SERVER);

		// Undesired relocations never make processingUnhealthy true, so unchanged stranded ranges
		// must still be retried at the next polling interval.
		co_await delay(checkTeamDelay + 0.01);
		ASSERT(relocations.isReady());
		ASSERT_EQ(relocations.pop().keys, mergedRange);
		ASSERT(relocations.isReady());
		ASSERT_EQ(relocations.pop().keys, mergedRange);
		ASSERT(!relocations.isReady());
		ASSERT(!collection->processingUnhealthy->get());

		// A full pipeline must retain submitted ranges even when undesired relocations are not
		// reflected in processingUnhealthy; otherwise every retry interval grows its input backlog.
		collection->pipelineFull->set(true);
		co_await delay(2 * checkTeamDelay + 0.01);
		ASSERT(!relocations.isReady());
		collection->pipelineFull->set(false);
		co_await delay(0.01);
		ASSERT(relocations.isReady());
		ASSERT_EQ(relocations.pop().keys, mergedRange);
		ASSERT(relocations.isReady());
		ASSERT_EQ(relocations.pop().keys, mergedRange);
		ASSERT(!relocations.isReady());

		// A brief full/clear flap can be caused by a duplicate crossing the pipeline gate. It must not
		// immediately clear submitted ranges and feed another duplicate back into the gate.
		for (int i = 0; i < 3; ++i) {
			collection->pipelineFull->set(true);
			co_await delay(0.002);
			collection->pipelineFull->set(false);
			co_await delay(0.002);
			ASSERT(!relocations.isReady());
		}
		co_await delay(checkTeamDelay + 0.01);
		ASSERT(relocations.isReady());
		ASSERT_EQ(relocations.pop().keys, mergedRange);
		ASSERT(relocations.isReady());
		ASSERT_EQ(relocations.pop().keys, mergedRange);
		ASSERT(!relocations.isReady());

		collection->processingUnhealthy->set(true);
		co_await delay(checkTeamDelay + 0.01);
		ASSERT(!relocations.isReady());
		ASSERT_EQ(latestEventCache.get(collection->teamCollectionInfoEventHolder->trackingKey).getValue("Time"),
		          initialTeamCollectionInfoTime);

		collection->processingUnhealthy->set(false);
		co_await delay(0.01);
		ASSERT(relocations.isReady());
		ASSERT_EQ(relocations.pop().keys, mergedRange);
		ASSERT(relocations.isReady());
		ASSERT_EQ(relocations.pop().keys, mergedRange);
		ASSERT(!relocations.isReady());

		collection->processingUnhealthy->set(true);
		co_await delay(checkTeamDelay + 0.01);
		ASSERT(!relocations.isReady());

		collection->zeroHealthyTeams->set(true);
		co_await delay(0.01);
		ASSERT(!relocations.isReady());
		collection->zeroHealthyTeams->set(false);
		co_await delay(0.01);
		ASSERT(relocations.isReady());
		ASSERT_EQ(relocations.pop().keys, mergedRange);
		ASSERT(relocations.isReady());
		ASSERT_EQ(relocations.pop().keys, mergedRange);
		ASSERT(!relocations.isReady());

		co_await delay(checkTeamDelay + 0.01);
		ASSERT(!relocations.isReady());

		NetworkAddress failedAddress = collection->server_info[undesired]->getLastKnownInterface().address();
		collection->excludedServers.set(AddressExclusion(failedAddress.ip, failedAddress.port),
		                                DDTeamCollection::Status::FAILED);
		co_await delay(checkTeamDelay + 0.01);
		ASSERT(relocations.isReady());
		RelocateShard failedLeft = relocations.pop();
		ASSERT(relocations.isReady());
		RelocateShard failedRight = relocations.pop();
		ASSERT(!relocations.isReady());
		ASSERT(failedLeft.keys == mergedRange);
		ASSERT(failedRight.keys == mergedRange);
		ASSERT_EQ(failedLeft.priority, SERVER_KNOBS->PRIORITY_TEAM_FAILED);
		ASSERT_EQ(failedRight.priority, SERVER_KNOBS->PRIORITY_TEAM_FAILED);

		// Explicitly failed-team relocations are also absent from processingUnhealthy and must remain
		// retryable after the tracked unhealthy queue is idle.
		collection->processingUnhealthy->set(false);
		co_await delay(0.01);
		ASSERT(relocations.isReady());
		ASSERT_EQ(relocations.pop().priority, SERVER_KNOBS->PRIORITY_TEAM_FAILED);
		ASSERT(relocations.isReady());
		ASSERT_EQ(relocations.pop().priority, SERVER_KNOBS->PRIORITY_TEAM_FAILED);
		ASSERT(!relocations.isReady());

		// A buggified observation delay can span multiple valid retry intervals. Observe the next
		// four retries continuously and check that two trackers cannot send three requests within
		// one polling interval.
		const auto periodicRetries =
		    co_await timeoutError(observePeriodicRelocations(relocations, collection->processingUnhealthy), 5.0);
		for (const auto& retry : periodicRetries) {
			ASSERT_EQ(retry.request.keys, mergedRange);
			ASSERT_EQ(retry.request.priority, SERVER_KNOBS->PRIORITY_TEAM_FAILED);
		}
		for (size_t i = 2; i < periodicRetries.size(); ++i) {
			ASSERT_GE(periodicRetries[i].receivedAt + INetwork::TIME_EPS,
			          periodicRetries[i - 2].receivedAt + checkTeamDelay);
		}
		ASSERT(!relocations.isReady());
		ASSERT_NE(latestEventCache.get(collection->teamCollectionInfoEventHolder->trackingKey).getValue("Time"),
		          initialTeamCollectionInfoTime);
	}

	static Future<Void> TeamTracker_RetiresRecreatedRedundantTeam() {
		constexpr double checkTeamDelay = 0.05;
		const UID first(1, 0), second(2, 0), third(3, 0), fourth(4, 0);
		const ShardsAffectedByTeamFailure::Team target({ first, second }, true);
		const KeyRange keys = KeyRangeRef("a"_sr, "b"_sr);
		auto shards = makeReference<ShardsAffectedByTeamFailure>();
		shards->setCheckMode(ShardsAffectedByTeamFailure::CheckMode::ForceCheck);
		shards->assignRangeToTeams(keys, { target });

		Reference<IReplicationPolicy> policy = makeReference<PolicyAcross>(2, "zoneid", makeReference<PolicyOne>());
		auto collection = testTeamCollection(2, policy, 4, shards);
		collection->teamCollections = { collection.get() };
		collection->initialFailureReactionDelay = Future<Void>(Void());
		collection->teamCollectionInfoEventHolder =
		    makeReference<EventCacheHolder>("TeamTrackerRetiresRecreatedRedundantTeam");
		FutureStream<RelocateShard> relocations = collection->output.getFuture();
		collection->addTeam(std::set<UID>({ first, second }), IsInitialTeam::True);
		collection->addTeam(std::set<UID>({ third, fourth }), IsInitialTeam::True);
		co_await delay(0.01);
		ASSERT_EQ(collection->healthyTeamCount, 2);
		const int initialOptimalTeamCount = collection->optimalTeamCount;
		ASSERT(!relocations.isReady());

		Reference<TCTeamInfo> original = collection->teams.front();
		ASSERT(collection->removeTeam(original));
		collection->addTeam(original->getServers(), IsInitialTeam::True, IsRedundantTeam::True, checkTeamDelay);
		Reference<TCTeamInfo> obsolete = collection->badTeams.back();
		collection->addTeam({ collection->server_info[first], collection->server_info[third] },
		                    IsInitialTeam::True,
		                    IsRedundantTeam::True,
		                    checkTeamDelay);
		Reference<TCTeamInfo> unrelated = collection->badTeams.back();
		co_await delay(0.01);
		ASSERT(relocations.isReady());
		RelocateShard initial = relocations.pop();
		ASSERT_EQ(initial.keys, keys);
		ASSERT_EQ(initial.priority, SERVER_KNOBS->PRIORITY_TEAM_REDUNDANT);
		ASSERT(!relocations.isReady());
		ASSERT_EQ(collection->priority_teams[SERVER_KNOBS->PRIORITY_TEAM_REDUNDANT], 2);

		collection->processingUnhealthy->set(true);
		collection->addTeam(original->getServers(), IsInitialTeam::True, IsRedundantTeam::False, checkTeamDelay);
		co_await delay(0.01);
		ASSERT(obsolete->tracker.isReady());
		ASSERT(obsolete->tracker.isError());
		ASSERT_EQ(obsolete->tracker.getError().code(), error_code_actor_cancelled);
		ASSERT_EQ(collection->badTeams.size(), 1);
		ASSERT(collection->badTeams.front() == unrelated);
		ASSERT_EQ(collection->priority_teams[SERVER_KNOBS->PRIORITY_TEAM_REDUNDANT], 1);
		ASSERT_EQ(collection->healthyTeamCount, 2);
		ASSERT_EQ(collection->optimalTeamCount, initialOptimalTeamCount);
		ASSERT_EQ(collection->teams.size(), 2);
		ASSERT_EQ(collection->teamsByServerIDs.size(), collection->teams.size());
		Reference<TCTeamInfo> replacement = collection->teamsByServerIDs.at(original->getServerIDsStr());
		ASSERT(replacement != original);
		ASSERT(replacement->isHealthy());
		for (const auto& server : replacement->getServers()) {
			ASSERT_EQ(std::count(server->getTeams().begin(), server->getTeams().end(), replacement), 1);
		}
		ASSERT_EQ(std::count(replacement->machineTeam->getServerTeams().begin(),
		                     replacement->machineTeam->getServerTeams().end(),
		                     replacement),
		          1);
		ASSERT(collection->sanityCheckTeams());
		ASSERT(shards->hasShards(target));

		collection->processingUnhealthy->set(false);
		collection->pipelineFull->set(true);
		co_await delay(0.01);
		collection->pipelineFull->set(false);
		co_await delay(2 * checkTeamDelay + 0.01);
		ASSERT(!relocations.isReady());

		collection->server_status.set(first,
		                              ServerStatus(IsFailed::True,
		                                           IsUndesired::False,
		                                           IsWiggling::False,
		                                           collection->server_info[first]->getLastKnownInterface().locality));
		co_await delay(0.01);
		ASSERT(relocations.isReady());
		RelocateShard recovery = relocations.pop();
		ASSERT_EQ(recovery.keys, keys);
		ASSERT_EQ(recovery.priority, SERVER_KNOBS->PRIORITY_TEAM_1_LEFT);
		ASSERT(!relocations.isReady());
		ASSERT(!replacement->isHealthy());
		ASSERT_EQ(collection->healthyTeamCount, 1);
	}

	static Future<Void> TeamTracker_RechecksHealthyZone() {
		Reference<IReplicationPolicy> policy = makeReference<PolicyAcross>(3, "zoneid", makeReference<PolicyOne>());
		auto collection = testTeamCollection(3, policy, 3);
		const UID failedServer(1, 0);

		collection->healthyZone.set(ignoreSSFailuresZoneString);
		collection->server_status.set(
		    failedServer,
		    ServerStatus(IsFailed::True,
		                 IsUndesired::False,
		                 IsWiggling::False,
		                 collection->server_info[failedServer]->getLastKnownInterface().locality));
		collection->addTeam(std::set<UID>({ failedServer, UID(2, 0), UID(3, 0) }), IsInitialTeam::True);
		co_await delay(0.1);

		ASSERT_EQ(collection->teams.size(), 1);
		ASSERT(collection->teams.front()->isHealthy());
		ASSERT_EQ(collection->teams.front()->getPriority(), SERVER_KNOBS->PRIORITY_TEAM_HEALTHY);

		collection->healthyZone.set(Optional<Key>());
		co_await delay(0.1);

		ASSERT(!collection->teams.front()->isHealthy());
		ASSERT_EQ(collection->teams.front()->getPriority(), SERVER_KNOBS->PRIORITY_TEAM_2_LEFT);
	}
};

TEST_CASE("DataDistribution/AddTeamsBestOf/UseMachineID") {
	co_await DDTeamCollectionUnitTest::AddTeamsBestOf_UseMachineID();
}

TEST_CASE("DataDistribution/AddTeamsBestOf/NotUseMachineID") {
	co_await DDTeamCollectionUnitTest::AddTeamsBestOf_NotUseMachineID();
}

TEST_CASE("DataDistribution/AddAllTeams/isExhaustive") {
	DDTeamCollectionUnitTest::AddAllTeams_isExhaustive();
	co_return;
}

TEST_CASE("/DataDistribution/AddAllTeams/withLimit") {
	DDTeamCollectionUnitTest::AddAllTeams_withLimit();
	co_return;
}

TEST_CASE("/DataDistribution/RemoteOnlyShardAvailability") {
	co_await DDTeamCollectionUnitTest::RemoteOnlyShardAvailability();
}

TEST_CASE("/DataDistribution/RemoteOnlyShardAvailabilityDuringRestart") {
	co_await DDTeamCollectionUnitTest::RemoteOnlyShardAvailabilityDuringRestart();
}

TEST_CASE("/DataDistribution/RemoteOnlyShardAvailabilityDuringRepair") {
	co_await DDTeamCollectionUnitTest::RemoteOnlyShardAvailabilityDuringRepair();
}

TEST_CASE("/DataDistribution/RemoteOnlyShardAvailabilityDuringMaintenance") {
	co_await DDTeamCollectionUnitTest::RemoteOnlyShardAvailabilityDuringMaintenance();
}

TEST_CASE("/DataDistribution/HighestTeamPriorityByRegion") {
	DDTeamCollectionUnitTest::HighestTeamPriorityByRegion();
	co_return;
}

TEST_CASE("/DataDistribution/AddTeamsBestOf/SkippingBusyServers") {
	co_await DDTeamCollectionUnitTest::AddTeamsBestOf_SkippingBusyServers();
}

TEST_CASE("/DataDistribution/AddTeamsBestOf/NotEnoughServers") {
	co_await DDTeamCollectionUnitTest::AddTeamsBestOf_NotEnoughServers();
}

TEST_CASE("/DataDistribution/GetTeam/NewServersNotNeeded") {
	co_await DDTeamCollectionUnitTest::GetTeam_NewServersNotNeeded();
}

TEST_CASE("/DataDistribution/GetTeam/HealthyCompleteSource") {
	co_await DDTeamCollectionUnitTest::GetTeam_HealthyCompleteSource();
}

TEST_CASE("/DataDistribution/GetTeam/TrueBestLeastUtilized") {
	co_await DDTeamCollectionUnitTest::GetTeam_TrueBestLeastUtilized();
}

TEST_CASE("/DataDistribution/GetTeam/TrueBestMostUtilized") {
	co_await DDTeamCollectionUnitTest::GetTeam_TrueBestMostUtilized();
}

TEST_CASE("/DataDistribution/GetTeam/ServerUtilizationBelowCutoff") {
	co_await DDTeamCollectionUnitTest::GetTeam_ServerUtilizationBelowCutoff();
}

TEST_CASE("/DataDistribution/GetTeam/ServerUtilizationNearCutoff") {
	co_await DDTeamCollectionUnitTest::GetTeam_ServerUtilizationNearCutoff();
}

TEST_CASE("/DataDistribution/GetTeam/FreeSpaceIgnoredAboveCutoff") {
	co_await DDTeamCollectionUnitTest::GetTeam_FreeSpaceIgnoredAboveCutoff();
}

TEST_CASE("/DataDistribution/GetTeam/UnhealthyTeamStrandsEmptyServer") {
	co_await DDTeamCollectionUnitTest::GetTeam_UnhealthyTeamStrandsEmptyServer();
}

TEST_CASE("/DataDistribution/GetTeam/TrueBestLeastReadBandwidth") {
	co_await DDTeamCollectionUnitTest::GetTeam_TrueBestLeastReadBandwidth();
}

TEST_CASE("/DataDistribution/GetTeam/DeprioritizeWigglePausedTeam") {
	co_await DDTeamCollectionUnitTest::GetTeam_DeprioritizeWigglePausedTeam();
}

TEST_CASE("/DataDistribution/StorageWiggler/NextIdWithMinAge") {
	auto wiggler = makeReference<StorageWiggler>(nullptr);
	double startTime = now();
	wiggler->addServer(UID(1, 0),
	                   StorageMetadataType(startTime - SERVER_KNOBS->DD_STORAGE_WIGGLE_MIN_SS_AGE_SEC + 5.0,
	                                       KeyValueStoreType::SSD_BTREE_V2));
	wiggler->addServer(UID(2, 0),
	                   StorageMetadataType(startTime + SERVER_KNOBS->DD_STORAGE_WIGGLE_MIN_SS_AGE_SEC,
	                                       KeyValueStoreType::MEMORY,
	                                       true));
	wiggler->addServer(UID(3, 0), StorageMetadataType(startTime - 5.0, KeyValueStoreType::SSD_ROCKSDB_V1, true));
	wiggler->addServer(UID(4, 0),
	                   StorageMetadataType(startTime - SERVER_KNOBS->DD_STORAGE_WIGGLE_MIN_SS_AGE_SEC - 1.0,
	                                       KeyValueStoreType::SSD_BTREE_V2));
	std::vector<Optional<UID>> correctResult{ UID(3, 0), UID(2, 0), UID(4, 0), Optional<UID>() };
	for (int i = 0; i < 4; ++i) {
		auto id = wiggler->getNextServerId();
		ASSERT(id == correctResult[i]);
	}

	{
		std::cout << "Finish Initial Check. Start test getNextWigglingServerID() loop...\n";
		// test the getNextWigglingServerID() loop
		UID id = co_await DDTeamCollectionImpl::getNextWigglingServerID(wiggler);
		ASSERT(id == UID(1, 0));
	}

	std::cout << "Test after addServer() ...\n";
	Future<UID> nextFuture = DDTeamCollectionImpl::getNextWigglingServerID(wiggler);
	ASSERT(!nextFuture.isReady());
	startTime = now();
	StorageMetadataType metadata(startTime + SERVER_KNOBS->DD_STORAGE_WIGGLE_MIN_SS_AGE_SEC + 100.0,
	                             KeyValueStoreType::SSD_BTREE_V2);
	wiggler->addServer(UID(5, 0), metadata);
	ASSERT(!nextFuture.isReady());

	std::cout << "Test after updateServer() ...\n";
	StorageWiggler* ptr = wiggler.getPtr();
	co_await trigger(
	    [ptr]() {
		    ptr->updateMetadata(UID(5, 0),
		                        StorageMetadataType(now() - SERVER_KNOBS->DD_STORAGE_WIGGLE_MIN_SS_AGE_SEC,
		                                            KeyValueStoreType::SSD_BTREE_V2));
	    },
	    delay(5.0));
	co_await nextFuture;
	ASSERT(now() - startTime < SERVER_KNOBS->DD_STORAGE_WIGGLE_MIN_SS_AGE_SEC + 100.0);
	ASSERT(nextFuture.get() == UID(5, 0));
}

TEST_CASE("/DataDistribution/StorageWiggler/NextIdWithTSS") {
	std::unique_ptr<DDTeamCollection> collection =
	    DDTeamCollectionUnitTest::testMachineTeamCollection(1, makeReference<PolicyOne>(), 5);
	auto wiggler = makeReference<StorageWiggler>(collection.get());

	std::cout << "Test when need TSS ... \n";
	collection->configuration.usableRegions = 1;
	collection->configuration.desiredTSSCount = 1;
	double startTime = now();
	wiggler->addServer(UID(1, 0),
	                   StorageMetadataType(startTime + SERVER_KNOBS->DD_STORAGE_WIGGLE_MIN_SS_AGE_SEC + 150.0,
	                                       KeyValueStoreType::SSD_BTREE_V2));
	wiggler->addServer(UID(2, 0),
	                   StorageMetadataType(startTime + SERVER_KNOBS->DD_STORAGE_WIGGLE_MIN_SS_AGE_SEC + 150.0,
	                                       KeyValueStoreType::SSD_BTREE_V2));
	ASSERT(!wiggler->getNextServerId(true).present());
	ASSERT(wiggler->getNextServerId(collection->reachTSSPairTarget()) == UID(1, 0));
	UID id = co_await DDTeamCollectionImpl::getNextWigglingServerID(wiggler, {}, collection.get());
	ASSERT(now() - startTime < SERVER_KNOBS->DD_STORAGE_WIGGLE_MIN_SS_AGE_SEC + 150.0);
	ASSERT(id == UID(2, 0));
}

TEST_CASE("/DataDistribution/GetTeam/CutOffByCpu") {
	co_await DDTeamCollectionUnitTest::GetTeam_CutOffByCpu();
}

TEST_CASE("/DataDistribution/GetTeam/PreferWithinShardRange") {
	if (!SERVER_KNOBS->ENFORCE_SHARD_COUNT_PER_TEAM) {
		co_return;
	}
	co_await DDTeamCollectionUnitTest::GetTeam_PreferShardsWithinLimit();
}

TEST_CASE("/DataDistribution/Recruitment/RecruitmentFailedCooldownReleasesId") {
	co_await DDTeamCollectionUnitTest::InitializeStorage_RecruitmentFailedCooldownReleasesId();
}

TEST_CASE("/DataDistribution/StorageServerFailureTracker/ReadyRecoverySkipsRemovalCheck") {
	co_await DDTeamCollectionUnitTest::StorageServerFailureTracker_ReadyRecoverySkipsRemovalCheck();
}

TEST_CASE("/DataDistribution/Recruitment/MonitorTracksRecruitmentTransitions") {
	co_await DDTeamCollectionUnitTest::MonitorStorageServerRecruitment_TracksRecruitmentTransitions();
}

TEST_CASE("/DataDistribution/ServerList/RestartsFetchOnRemoval") {
	co_await DDTeamCollectionUnitTest::WaitServerListChange_RestartsFetchOnRemoval();
}

TEST_CASE("/DataDistribution/TeamTracker/RetriesMergedShardForUndesiredServer") {
	co_await DDTeamCollectionUnitTest::TeamTracker_RetriesMergedShardForUndesiredServer();
}

TEST_CASE("/DataDistribution/TeamTracker/RetiresRecreatedRedundantTeam") {
	co_await DDTeamCollectionUnitTest::TeamTracker_RetiresRecreatedRedundantTeam();
}

TEST_CASE("/DataDistribution/TeamTracker/RechecksHealthyZone") {
	co_await DDTeamCollectionUnitTest::TeamTracker_RechecksHealthyZone();
}
