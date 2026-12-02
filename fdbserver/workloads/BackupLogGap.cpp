/*
 * BackupLogGap.cpp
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
#include <iterator>
#include <vector>

#include "fdbclient/BackupAgent.h"
#include "fdbclient/BackupContainer.h"
#include "fdbclient/BackupContainerFileSystem.h"
#include "fdbclient/ReadYourWrites.h"
#include "fdbclient/RunRYWTransaction.h"
#include "fdbclient/SystemData.h"
#include "fdbserver/tester/workloads.h"
#include "BackupSteps.h"

// Deletes a mutation log file under a running snapshot of a continuous backup. Checks that the snapshot before it
// keeps the next one at the regular interval, that the snapshot with the gap starts the next one at the initial
// interval, and that the backup restores from that next snapshot. A Cycle workload in the same test checks the
// restored data.
struct BackupLogGapWorkload : TestWorkload {
	static constexpr auto NAME = "BackupLogGap";

	FileBackupAgent backupAgent;
	Key tag;
	double backupAfter;
	MutationLogType mutationLogType;
	int initSnapshotInterval;
	int snapshotInterval;

	explicit BackupLogGapWorkload(WorkloadContext const& wcx) : TestWorkload(wcx) {
		tag = getOption(options, "tag"_sr, "default"_sr);
		backupAfter = getOption(options, "backupAfter"_sr, 10.0);
		mutationLogType = getOption(options, "partitionedLog"_sr, false) ? MutationLogType::PARTITIONED_LOG
		                                                                 : MutationLogType::DEFAULT;
		initSnapshotInterval = getOption(options, "initSnapshotInterval"_sr, deterministicRandom()->randomInt(30, 61));
		// The saved log end trails the range files by up to a minute, so a shorter snapshot could end before any of
		// its logs can be deleted.
		snapshotInterval = getOption(options, "snapshotInterval"_sr, deterministicRandom()->randomInt(150, 251));
	}

	// RandomRangeLock races with the in-place restore.
	void disableFailureInjectionWorkloads(std::set<std::string>& out) const override {
		out.insert({ "RandomRangeLock" });
	}

	struct SnapshotStart {
		Version beginVersion = invalidVersion;
		Version targetEndVersion = invalidVersion;

		int64_t intervalSeconds() const {
			return (targetEndVersion - beginVersion) / CLIENT_KNOBS->CORE_VERSIONSPERSECOND;
		}
	};

	// Waits for a snapshot that begins after `after`. Polls often, since a full-speed snapshot can be short.
	static Future<SnapshotStart> waitForSnapshotAfter(Database cx, BackupConfig config, Version after) {
		while (true) {
			SnapshotStart start;
			co_await runRYWTransaction(cx, [&](Reference<ReadYourWritesTransaction> tr) -> Future<Void> {
				tr->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
				tr->setOption(FDBTransactionOptions::LOCK_AWARE);
				return store(start.beginVersion,
				             config.snapshotBeginVersion().getD(tr, Snapshot::False, invalidVersion)) &&
				       store(start.targetEndVersion,
				             config.snapshotTargetEndVersion().getD(tr, Snapshot::False, invalidVersion));
			});
			if (start.beginVersion > after) {
				co_return start;
			}
			co_await delay(0.1);
		}
	}

	// Every log file below this version has been written.
	KeyBackedProperty<Version> savedLogEndKey(BackupConfig config) const {
		return mutationLogType == MutationLogType::PARTITIONED_LOG ? config.latestBackupWorkerSavedVersion()
		                                                           : config.latestLogEndVersion();
	}

	// Waits until the saved log end passes the end of the latest completed snapshot. A discontinued backup ends once it
	// is restorable, which can be before its logs reach the latest snapshot's end.
	Future<Void> waitForLogsPastLatestSnapshot(Database cx, BackupConfig config) {
		while (true) {
			Optional<Version> snapshotEnd;
			Optional<Version> savedLogEnd;
			co_await runRYWTransaction(cx, [&](Reference<ReadYourWritesTransaction> tr) -> Future<Void> {
				tr->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
				tr->setOption(FDBTransactionOptions::LOCK_AWARE);
				return store(snapshotEnd, config.latestSnapshotEndVersion().get(tr)) &&
				       store(savedLogEnd, savedLogEndKey(config).get(tr));
			});
			if (snapshotEnd.present() && savedLogEnd.present() && savedLogEnd.get() > snapshotEnd.get()) {
				co_return;
			}
			co_await delay(1.0);
		}
	}

	static bool holdsVersion(LogFile const& file, int tagId, Version version) {
		return file.tagId == tagId && file.beginVersion <= version && file.endVersion > version;
	}

	// While `snapshot` runs, picks a log file that begins at or after the snapshot's first range file, deletes every
	// file of its tag that holds its begin version, and returns it. Each deleted file ends below the saved log end, so
	// it is normally never written again. Returns nothing if the snapshot ends first.
	Future<Optional<LogFile>> deleteLogUnderSnapshot(Database cx,
	                                                 BackupConfig config,
	                                                 Reference<BackupContainerFileSystem> bc,
	                                                 SnapshotStart snapshot) {
		while (true) {
			Version beginVersion = invalidVersion;
			BackupConfig::RangeFileMapT::RangeResultType rangeFiles;
			Optional<Version> savedLogEnd;
			co_await runRYWTransaction(cx, [&](Reference<ReadYourWritesTransaction> tr) -> Future<Void> {
				tr->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
				tr->setOption(FDBTransactionOptions::LOCK_AWARE);
				return store(beginVersion, config.snapshotBeginVersion().getD(tr, Snapshot::False, invalidVersion)) &&
				       store(rangeFiles, config.snapshotRangeFileMap().getRange(tr, {}, {}, CLIENT_KNOBS->TOO_MANY)) &&
				       store(savedLogEnd, savedLogEndKey(config).get(tr));
			});
			if (beginVersion != snapshot.beginVersion) {
				co_return Optional<LogFile>();
			}
			if (!rangeFiles.results.empty() && savedLogEnd.present()) {
				Version firstRangeFile = MAX_VERSION;
				for (const auto& [end, slice] : rangeFiles.results) {
					firstRangeFile = std::min(firstRangeFile, slice.version);
				}
				std::vector<LogFile> logs =
				    co_await bc->listLogFiles(firstRangeFile, savedLogEnd.get(), mutationLogType);
				std::sort(logs.begin(), logs.end());
				for (const auto& candidate : logs) {
					if (candidate.beginVersion < firstRangeFile || candidate.endVersion >= savedLogEnd.get()) {
						continue;
					}
					// A retried log task or upload can leave several files that hold the same version.
					std::vector<LogFile> holding;
					std::copy_if(logs.begin(), logs.end(), std::back_inserter(holding), [&](LogFile const& f) {
						return holdsVersion(f, candidate.tagId, candidate.beginVersion);
					});
					if (std::any_of(holding.begin(), holding.end(), [&](LogFile const& f) {
						    return f.endVersion >= savedLogEnd.get();
					    })) {
						continue;
					}
					for (const auto& f : holding) {
						TraceEvent("BackupLogGapDeleteLog")
						    .detail("File", f.fileName)
						    .detail("BeginVersion", f.beginVersion)
						    .detail("EndVersion", f.endVersion)
						    .detail("SavedLogEnd", savedLogEnd.get())
						    .detail("FirstRangeFileVersion", firstRangeFile);
						co_await bc->deleteFile(f.fileName);
					}
					co_return candidate;
				}
			}
			co_await delay(1.0);
		}
	}

	// The snapshots in `desc` that begin at or after `begin` and end before `end`.
	static std::vector<KeyspaceSnapshotFile> snapshotsBetween(BackupDescription const& desc,
	                                                          Version begin,
	                                                          Version end) {
		std::vector<KeyspaceSnapshotFile> result;
		for (const auto& s : desc.snapshots) {
			if (s.beginVersion >= begin && s.endVersion < end) {
				result.push_back(s);
			}
		}
		return result;
	}

	static void checkInterval(const char* snapshotName, SnapshotStart start, int expected) {
		TraceEvent(start.intervalSeconds() == expected ? SevInfo : SevError, "BackupLogGapSnapshotInterval")
		    .detail("Snapshot", snapshotName)
		    .detail("BeginVersion", start.beginVersion)
		    .detail("IntervalSeconds", start.intervalSeconds())
		    .detail("ExpectedSeconds", expected);
	}

	Future<Void> _start(Database cx) {
		co_await delay(backupAfter);

		BackupSteps::SubmitSpec spec;
		spec.backupDir = "file://simfdb/backups/"_sr;
		spec.tag = tag;
		spec.ranges.push_back_deep(spec.ranges.arena(), normalKeys);
		spec.initSnapshotInterval = initSnapshotInterval;
		spec.snapshotInterval = snapshotInterval;
		spec.stopWhenDone = StopWhenDone::False;
		spec.mutationLogType = mutationLogType;
		try {
			co_await BackupSteps::submitBackup(cx, &backupAgent, BackupSteps::BackupVersion::V1, spec);
		} catch (Error& e) {
			// A retried submit that already committed.
			if (e.code() != error_code_backup_duplicate) {
				throw;
			}
		}

		UidAndAbortedFlagT uidFlag = co_await makeBackupTag(tag.toString()).getOrThrow(cx.getReference());
		BackupConfig config(uidFlag.first);
		Reference<IBackupContainer> container = co_await config.backupContainer().getOrThrow(cx.getReference());
		Reference<BackupContainerFileSystem> bc = container.castTo<BackupContainerFileSystem>();

		// A is the initial snapshot, B has the gap, and C is the one after it.
		SnapshotStart a = co_await waitForSnapshotAfter(cx, config, invalidVersion);
		SnapshotStart b = co_await waitForSnapshotAfter(cx, config, a.beginVersion);
		Optional<LogFile> deleted = co_await deleteLogUnderSnapshot(cx, config, bc, b);
		// B checks its logs after writing its manifest, so with no manifest yet the check comes after the delete.
		std::vector<KeyspaceSnapshotFile> written = co_await bc->listKeyspaceSnapshots(b.beginVersion);
		bool deletedBeforeCheck = written.empty();
		SnapshotStart c = co_await waitForSnapshotAfter(cx, config, b.beginVersion);
		// Wait for C to end and for its logs before stopping the backup.
		co_await waitForSnapshotAfter(cx, config, c.beginVersion);
		co_await waitForLogsPastLatestSnapshot(cx, config);
		co_await BackupSteps::stopBackup(cx, &backupAgent, tag);

		// A deep scan, since the cached log end in the container's metadata doesn't see the deleted file.
		BackupDescription desc = co_await bc->describeBackup(true, 0);
		// A log task that outlived its timeout can write the deleted file again. Listing after describe also sees any
		// file that describe saw.
		bool refilled = false;
		if (deleted.present()) {
			Version gapVersion = deleted.get().beginVersion;
			std::vector<LogFile> logs = co_await bc->listLogFiles(gapVersion, gapVersion, mutationLogType);
			refilled = std::any_of(logs.begin(), logs.end(), [&](LogFile const& f) {
				return holdsVersion(f, deleted.get().tagId, gapVersion);
			});
		}
		std::vector<KeyspaceSnapshotFile> aSnapshots = snapshotsBetween(desc, a.beginVersion, b.beginVersion);
		std::vector<KeyspaceSnapshotFile> bSnapshots = snapshotsBetween(desc, b.beginVersion, c.beginVersion);
		std::vector<KeyspaceSnapshotFile> cSnapshots = snapshotsBetween(desc, c.beginVersion, MAX_VERSION);
		bool bRestorable = bSnapshots.size() == 1 && bSnapshots[0].restorable.orDefault(false);
		TraceEvent("BackupLogGapResult")
		    .detail("GapVersion", deleted.present() ? deleted.get().beginVersion : invalidVersion)
		    .detail("DeletedBeforeCheck", deletedBeforeCheck)
		    .detail("Refilled", refilled)
		    .detail("ASnapshots", aSnapshots.size())
		    .detail("BSnapshots", bSnapshots.size())
		    .detail("CSnapshots", cSnapshots.size())
		    .detail("BRestorable", bRestorable);

		// The intervals are long enough for the poll to see every snapshot, so each window between the begins it saw
		// holds exactly one manifest.
		if (aSnapshots.size() != 1 || bSnapshots.size() != 1 || cSnapshots.empty()) {
			TraceEvent(SevError, "BackupLogGapUnexpectedSnapshots")
			    .detail("ASnapshots", aSnapshots.size())
			    .detail("BSnapshots", bSnapshots.size())
			    .detail("CSnapshots", cSnapshots.size());
			co_return;
		}
		// A had no gap, so B uses the regular interval.
		checkInterval("B", b, snapshotInterval);
		// B's check may have run before the delete or after the file came back, so then either interval is right.
		if (!deleted.present() || (deletedBeforeCheck && !refilled)) {
			CODE_PROBE(!bRestorable, "Backup snapshot with a log gap starts the next one at the initial interval");
			checkInterval("C", c, bRestorable ? snapshotInterval : 0);
		}
		co_await runRYWTransaction(cx, [](Reference<ReadYourWritesTransaction> tr) -> Future<Void> {
			tr->clear(normalKeys);
			return Void();
		});
		BackupSteps::RestoreSpec restore;
		restore.tag = Key(tag.toString() + "_restore");
		restore.container = container;
		restore.ranges.push_back_deep(restore.ranges.arena(), normalKeys);
		restore.lockDB = LockDB::True;
		// Restoring to C's end needs C and the logs after the gap. describe can't judge C: past a gap it doesn't skip
		// the duplicate files a retried log task leaves, while restore does.
		restore.targetVersion = cSnapshots.front().endVersion;
		Version restored =
		    co_await BackupSteps::restoreBackup(cx, &backupAgent, BackupSteps::BackupVersion::V1, restore);
		TraceEvent("BackupLogGapRestored").detail("Version", restored);
	}

	Future<Void> setup(Database const& cx) override { return Void(); }
	Future<Void> start(Database const& cx) override { return clientId ? Void() : _start(cx); }
	Future<bool> check(Database const& cx) override { return true; }
	void getMetrics(std::vector<PerfMetric>& m) override {}
};

WorkloadFactory<BackupLogGapWorkload> BackupLogGapWorkloadFactory;
