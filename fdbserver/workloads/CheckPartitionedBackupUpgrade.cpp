/*
 * CheckPartitionedBackupUpgrade.cpp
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

#include "fdbclient/BackupAgent.h"
#include "fdbclient/JSONDoc.h"
#include "fdbserver/tester/workloads.h"

namespace {

struct LegacyBackup : BackupConfig {
	using BackupConfig::BackupConfig;
	KeyBackedProperty<bool> requested() { return configSpace.pack("partitionedLogEnabled"_sr); }
	KeyBackedProperty<bool> registered() { return configSpace.pack("backupWorkerEnabled"_sr); }
};

// The manual migration wrote the tuple-encoded integer 1 directly.
const StringRef repairedMode = "\x15\x01"_sr;

// Exercise both formats even when the test runner has no old server binary.
// All changes here are confined to the transaction's read-your-writes cache.
Future<Void> checkEncodings(Reference<ReadYourWritesTransaction> tr) {
	LegacyBackup config(deterministicRandom()->randomUniqueID());
	config.firstSnapshotEndVersion().set(tr, 100);
	config.latestLogEndVersion().set(tr, 501);
	ASSERT((co_await config.getLatestRestorableVersion(tr)) == 500);
	config.registered().set(tr, true);
	ASSERT((co_await config.getLatestRestorableVersion(tr)) == 500);
	config.registered().set(tr, false);
	config.requested().set(tr, true);
	ASSERT((co_await config.getLatestRestorableVersion(tr)) == 500);
	config.registered().set(tr, true);
	ASSERT(!(co_await config.getLatestRestorableVersion(tr)).present());
	config.latestBackupWorkerSavedVersion().set(tr, 301);
	ASSERT((co_await config.getLatestRestorableVersion(tr)) == 300);

	ASSERT(!(co_await config.mutationLogType().get(tr)).present());

	// Explicit modes win in both directions.
	config.mutationLogType().set(tr, MutationLogType::RANGE_PARTITIONED_LOG);
	ASSERT((co_await config.getLatestRestorableVersion(tr)) == 500);
	config.mutationLogType().set(tr, MutationLogType::DEFAULT);
	ASSERT((co_await config.getLatestRestorableVersion(tr)) == 500);
	config.requested().set(tr, false);
	tr->set(config.mutationLogType().key, repairedMode);
	ASSERT((co_await config.getLatestRestorableVersion(tr)) == 300);
}

// Status opens its own transaction. Bound its result by worker reads on either side.
Future<Void> checkStatus(Database cx, UID uid, Version before) {
	FileBackupAgent agent;
	auto status = co_await agent.getStatusJSON(cx, BackupAgentBase::getDefaultTagName());
	json_spirit::mValue value;
	ASSERT(json_spirit::read_string(status, value));
	JSONDoc doc(value);
	std::string id;
	Version point = invalidVersion;
	ASSERT(doc.get("UID", id) && id == uid.toString());
	ASSERT(doc.get("LatestRestorablePoint.Version", point));
	std::string type;
	if (doc.get("MutationLogType", type)) {
		ASSERT(type == mutationLogTypeToString(MutationLogType::PARTITIONED_LOG));
	}
	auto tr = makeReference<ReadYourWritesTransaction>(cx);
	tr->setOption(FDBTransactionOptions::READ_SYSTEM_KEYS);
	auto after = co_await BackupConfig(uid).latestBackupWorkerSavedVersion().get(tr);
	TraceEvent("PartitionedUpgradeStatus").detail("UID", uid).detail("Point", point).detail("LogType", type);
	ASSERT(after.present() && before - 1 <= point && point < after.get());
}

struct CheckPartitionedBackupUpgrade : TestWorkload {
	static constexpr auto NAME = "CheckPartitionedBackupUpgrade";
	bool restart;
	bool repair;

	explicit CheckPartitionedBackupUpgrade(WorkloadContext const& wcx) : TestWorkload(wcx) {
		restart = getOption(options, "restart"_sr, false);
		repair = getOption(options, "repair"_sr, false);
	}

	void disableFailureInjectionWorkloads(std::set<std::string>& out) const override { out.insert("all"); }
	Future<Void> setup(Database const&) override { return Void(); }
	Future<bool> check(Database const&) override { return true; }
	void getMetrics(std::vector<PerfMetric>&) override {}

	Future<Void> start(Database const& cx) override {
		if (clientId != 0) {
			co_return;
		}
		auto tr = makeReference<ReadYourWritesTransaction>(cx);
		auto tag = makeBackupTag(BackupAgentBase::getDefaultTagName());
		Optional<UID> uid;
		Optional<Version> first;
		while (true) {
			Error err;
			try {
				tr->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
				if (!restart) {
					co_await checkEncodings(tr);
					co_return;
				}

				// SaveAndKill chooses a random time and can interrupt submission.
				auto binding = co_await tag.get(tr);
				if (!uid.present()) {
					if (!binding.present()) {
						TraceEvent("PartitionedUpgradeBeforeRegistration");
						co_await checkEncodings(tr);
						co_return;
					}
					uid = binding.get().first;
				}
				ASSERT(binding.present() && !binding.get().second && binding.get().first == uid.get());
				LegacyBackup config(uid.get());
				auto mode = co_await tr->get(config.mutationLogType().key);
				bool legacy = co_await config.registered().getD(tr);
				if (legacy) {
					ASSERT(co_await config.requested().getD(tr));
				} else if (!mode.present()) {
					// The restart interrupted the legacy request before workers registered.
					ASSERT(!first.present());
					ASSERT(co_await config.requested().getD(tr));
					TraceEvent("PartitionedUpgradeBeforeRegistration");
					co_await checkEncodings(tr);
					co_return;
				}
				// Without an eligible old binary the runner uses the new binary for both
				// phases. Check the live, explicitly typed backup in that case too.
				if (repair && !mode.present()) {
					ASSERT(!first.present());
					tr->set(config.mutationLogType().key, repairedMode);
					co_await tr->commit();
					tr->reset();
					continue;
				}
				ASSERT((repair || !legacy) ? mode.present() && mode.get() == repairedMode : !mode.present());

				// Read both counters and the reported point at one read version.
				auto snapshot = co_await config.firstSnapshotEndVersion().get(tr);
				auto saved = co_await config.latestBackupWorkerSavedVersion().get(tr);
				if (snapshot.present() && saved.present() && saved.get() > snapshot.get()) {
					auto reported = co_await config.getLatestRestorableVersion(tr);
					auto cursor = co_await config.latestLogEndVersion().get(tr);
					TraceEvent("PartitionedUpgradePoint")
					    .detail("UID", uid.get())
					    .detail("Legacy", legacy)
					    .detail("Explicit", mode.present())
					    .detail("DispatchEnd", cursor.orDefault(invalidVersion))
					    .detail("WorkerSaved", saved.get())
					    .detail("Reported", reported.orDefault(invalidVersion));
					ASSERT(reported == saved.get() - 1);
					if (first.present() && saved.get() > first.get()) {
						co_await checkStatus(cx, uid.get(), saved.get());
						co_return;
					}
					first = saved;
				}
				tr->reset();
				co_await delay(1.0);
				continue;
			} catch (Error& e) {
				err = e;
			}
			co_await tr->onError(err);
		}
	}
};

WorkloadFactory<CheckPartitionedBackupUpgrade> factory;

} // namespace
