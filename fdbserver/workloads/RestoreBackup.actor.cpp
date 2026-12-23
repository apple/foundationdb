/*
 * RestoreBackup.actor.cpp
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2013-2024 Apple Inc. and the FoundationDB project authors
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

#include "fdbclient/FDBTypes.h"
#include "fdbclient/ReadYourWrites.h"
#include "fdbclient/SystemData.h"
#include "fdbrpc/simulator.h"
#include "fdbclient/BackupAgent.actor.h"
#include "fdbclient/BackupContainer.h"
#include "fdbclient/BackupContainerFileSystem.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/workloads/workloads.actor.h"
#include "fdbserver/workloads/BackupRangeSpec.h"
#include "fdbserver/workloads/BackupSteps.h"
#include "flow/actorcompiler.h" // This must be the last #include.

struct RestoreBackupWorkload : TestWorkload {

	FileBackupAgent backupAgent;
	Reference<IBackupContainer> backupContainer;

	Standalone<StringRef> backupDir;
	Standalone<StringRef> tag;
	double delayFor;
	StopWhenDone stopWhenDone{ false };
	Optional<std::string> encryptionKeyFileName;
	// A subset of the backup's ranges to restore; the whole backup when unset.
	Optional<Standalone<VectorRef<KeyRangeRef>>> restoreRanges;
	Key addPrefix;
	Key removePrefix;
	UID backupUID;
	// The extra describeBackup() call is skipped in simulation so existing seeds are unaffected.
	bool reportBackupMetrics;
	std::vector<PerfMetric> backupMetrics;
	// Fail unless the backup is completed and has nothing registered with the cluster before the restore starts.
	bool requireBackupStopped;
	Optional<double> restoreDuration;
	Optional<double> snapshotMB;

	RestoreBackupWorkload(WorkloadContext const& wcx) : TestWorkload(wcx) {
		backupDir = getOption(options, "backupDir"_sr, "file://simfdb/backups/"_sr);
		tag = getOption(options, "tag"_sr, "default"_sr);
		delayFor = getOption(options, "delayFor"_sr, 10.0);
		stopWhenDone.set(getOption(options, "stopWhenDone"_sr, false));
		requireBackupStopped = getOption(options, "requireBackupStopped"_sr, true);
		restoreRanges = BackupRangeSpec::readOptionalRanges(options, "restoreRanges"_sr, "restoreRangePrefix"_sr);
		addPrefix = BackupRangeSpec::readKeyOption(options, "addPrefix"_sr);
		removePrefix = BackupRangeSpec::readKeyOption(options, "removePrefix"_sr);
		reportBackupMetrics = getOption(options, "reportBackupMetrics"_sr, !g_network->isSimulated());

		std::string keyFileName = "simfdb/" + getTestEncryptionFileName();
		// Only set encryptionKeyFileName if the encryption key file exists during backup.
		if (fileExists(keyFileName)) {
			encryptionKeyFileName = keyFileName;
		}
	}

	static constexpr auto NAME = "RestoreBackup";

	ACTOR static Future<Void> waitOnBackup(RestoreBackupWorkload* self, Database cx) {
		state Version waitForVersion;
		state Transaction tr(cx);
		loop {
			try {
				Version v = wait(tr.getReadVersion());
				waitForVersion = v;
				break;
			} catch (Error& e) {
				wait(tr.onError(e));
			}
		}
		EBackupState backupState = wait(self->backupAgent.waitBackup(
		    cx, self->tag.toString(), self->stopWhenDone, &self->backupContainer, &self->backupUID));
		if (backupState == EBackupState::STATE_COMPLETED) {
			return Void();
		} else if (backupState == EBackupState::STATE_RUNNING_DIFFERENTIAL) {
			ASSERT(!self->stopWhenDone);
			loop {
				BackupDescription desc = wait(self->backupContainer->describeBackup(true));
				TraceEvent("BackupVersionGate")
				    .detail("MaxLogEndVersion", desc.maxLogEnd.present() ? desc.maxLogEnd.get() : invalidVersion)
				    .detail("ContiguousLogEndVersion",
				            desc.contiguousLogEnd.present() ? desc.contiguousLogEnd.get() : invalidVersion)
				    .detail("TargetVersion", waitForVersion);
				if (desc.contiguousLogEnd.present() && desc.contiguousLogEnd.get() >= waitForVersion) {
					state double stopStart = now();
					wait(BackupSteps::stopBackup(cx, &self->backupAgent, self->tag));
					self->backupMetrics.emplace_back("Backup stop wait (s)", now() - stopStart, Averaged::False);
					return Void();
				}
				wait(delay(5.0));
			}
		} else {
			TraceEvent(SevError, "BadBackupState").detail("BackupState", BackupAgentBase::getStateText(backupState));
			ASSERT(false);
			return Void();
		}
	}

	static double versionsToSeconds(Version v) { return double(v) / SERVER_KNOBS->VERSIONS_PER_SECOND; }

	// Records metrics about the backup being restored, which describe the whole backup even when restoreRanges
	// selects a subset. The snapshot is the restorable one with the greatest
	// endVersion, which is the snapshot a restore to the latest restorable version uses.
	ACTOR static Future<Void> describeBackupMetrics(RestoreBackupWorkload* self) {
		BackupDescription desc = wait(self->backupContainer->describeBackup());
		const KeyspaceSnapshotFile* snapshot = BackupSteps::latestRestorableSnapshot(desc);
		if (snapshot) {
			self->snapshotMB = snapshot->totalSize / 1e6;
			self->backupMetrics.emplace_back("Backup snapshot duration (s)",
			                                 versionsToSeconds(snapshot->endVersion - snapshot->beginVersion),
			                                 Averaged::False);
			self->backupMetrics.emplace_back("Backup snapshot size (MB)", self->snapshotMB.get(), Averaged::False);
		}
		if (desc.minLogBegin.present() && desc.maxLogEnd.present()) {
			self->backupMetrics.emplace_back("Backup log coverage (s)",
			                                 versionsToSeconds(desc.maxLogEnd.get() - desc.minLogBegin.get()),
			                                 Averaged::False);
		}
		if (desc.minLogBegin.present() && desc.contiguousLogEnd.present()) {
			self->backupMetrics.emplace_back("Backup contiguous log coverage (s)",
			                                 versionsToSeconds(desc.contiguousLogEnd.get() - desc.minLogBegin.get()),
			                                 Averaged::False);
		}
		if (desc.minRestorableVersion.present() && desc.maxRestorableVersion.present()) {
			self->backupMetrics.emplace_back(
			    "Backup restorable window (s)",
			    versionsToSeconds(desc.maxRestorableVersion.get() - desc.minRestorableVersion.get()),
			    Averaged::False);
		}
		return Void();
	}

	ACTOR static Future<Void> clearRanges(Database cx, Standalone<VectorRef<KeyRangeRef>> ranges) {
		state Transaction tr(cx);
		loop {
			try {
				tr.setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
				for (auto const& r : ranges) {
					tr.clear(r);
				}
				wait(tr.commit());
				return Void();
			} catch (Error& e) {
				wait(tr.onError(e));
			}
		}
	}

	// A restore must not share the cluster with backup work: a registered mutation log would copy the restore's own
	// writes into the log keyspace.
	ACTOR static Future<Void> confirmBackupStopped(RestoreBackupWorkload* self, Database cx) {
		BackupSteps::BackupStopReport report = wait(BackupSteps::checkBackupStopped(cx, self->backupUID));
		if (!report.stopped()) {
			TraceEvent(self->requireBackupStopped ? SevWarnAlways : SevWarn, "RestoreBackupBackupNotStopped")
			    .detail("Tag", self->tag)
			    .detail("OwnRecordLeft", report.ownRecordLeft)
			    .detail("OtherBackups", report.otherBackups)
			    .detail("LogRangesLeft", report.logRangesLeft)
			    .detail("LogDataLeft", report.logDataLeft);
			if (self->requireBackupStopped) {
				throw backup_error();
			}
		}
		return Void();
	}

	// The ranges must be quiescent: a write between the clear and this check fails the restore.
	ACTOR static Future<Void> checkRangesEmpty(Database cx, Standalone<VectorRef<KeyRangeRef>> ranges) {
		state int i = 0;
		for (; i < ranges.size(); ++i) {
			Optional<Key> first = wait(BackupSteps::firstKeyIn(cx, ranges[i]));
			if (first.present()) {
				TraceEvent(SevWarnAlways, "RestoreBackupRangeNotCleared")
				    .detail("Range", BackupSteps::describeRange(ranges[i]))
				    .detail("FirstKey", first.get());
				throw restore_error();
			}
		}
		return Void();
	}

	// Returns the ranges to restore: restoreRanges if set, else the ranges the backup covers. Every restoreRanges
	// entry must lie within one backup range: submitBackup coalesces them, so a range spanning two is not covered.
	ACTOR static Future<Standalone<VectorRef<KeyRangeRef>>> getRangesToRestore(RestoreBackupWorkload* self,
	                                                                           Database cx) {
		state std::vector<KeyRange> backupRanges = wait(BackupSteps::readBackupRanges(cx, self->backupUID));
		state Standalone<VectorRef<KeyRangeRef>> ranges =
		    BackupSteps::selectBackupRanges(backupRanges, self->restoreRanges, "RestoreRangeNotInBackup");
		for (auto const& r : ranges) {
			if (!r.begin.startsWith(self->removePrefix) || !r.end.startsWith(self->removePrefix)) {
				TraceEvent(SevWarnAlways, "RestoreRangeOutsideRemovePrefix")
				    .detail("RestoreRange", BackupSteps::describeRange(r))
				    .detail("RemovePrefix", self->removePrefix);
				throw restore_error();
			}
		}
		return ranges;
	}

	ACTOR static Future<Void> _start(RestoreBackupWorkload* self, Database cx) {
		wait(delay(self->delayFor));
		wait(waitOnBackup(self, cx));
		wait(confirmBackupStopped(self, cx));
		if (self->reportBackupMetrics) {
			try {
				wait(describeBackupMetrics(self));
			} catch (Error& e) {
				if (e.code() == error_code_actor_cancelled) {
					throw;
				}
				TraceEvent(SevWarn, "RestoreBackupDescribeFailed").error(e);
			}
		}
		state Standalone<VectorRef<KeyRangeRef>> ranges = wait(getRangesToRestore(self, cx));
		// An in-place restore overwrites live keys: it clears exactly the ranges it restores and takes the database
		// lock. With a prefix change the destination must already be empty, so nothing is cleared and the restore
		// must not block other clients or restores.
		state bool inPlace = self->addPrefix.empty() && self->removePrefix.empty();
		if (inPlace) {
			wait(clearRanges(cx, ranges));
			wait(checkRangesEmpty(cx, ranges));
		}

		TraceEvent("RestoreBackupStart")
		    .detail("Tag", self->tag)
		    .detail("InPlace", inPlace)
		    .detail("RangeCount", ranges.size())
		    .detail("AddPrefix", self->addPrefix)
		    .detail("RemovePrefix", self->removePrefix)
		    .detail("SnapshotMB", self->snapshotMB.orDefault(-1));
		state double restoreStart = now();
		state BackupSteps::RestoreSpec spec;
		spec.tag = self->tag;
		spec.container = self->backupContainer;
		spec.ranges = ranges;
		spec.addPrefix = self->addPrefix;
		spec.removePrefix = self->removePrefix;
		spec.lockDB = LockDB(inPlace);
		spec.encryptionKeyFileName = self->encryptionKeyFileName;
		wait(success(BackupSteps::restoreBackup(cx, &self->backupAgent, spec)));
		self->restoreDuration = now() - restoreStart;
		TraceEvent("RestoreBackupDone").detail("Tag", self->tag).detail("DurationSeconds", self->restoreDuration.get());

		return Void();
	}

	Future<Void> setup(Database const& cx) override { return Void(); }
	Future<Void> start(Database const& cx) override { return clientId ? Void() : _start(this, cx); }
	Future<bool> check(Database const& cx) override { return true; }
	void getMetrics(std::vector<PerfMetric>& m) override {
		m.insert(m.end(), backupMetrics.begin(), backupMetrics.end());
		if (!restoreDuration.present()) {
			return;
		}
		m.emplace_back("Restore duration (s)", restoreDuration.get(), Averaged::False);
		// Mutation log bytes are not exposed by BackupDescription, so this is snapshot-only.
		if (snapshotMB.present() && restoreDuration.get() > 0) {
			m.emplace_back(
			    "Restore snapshot throughput (MB/s)", snapshotMB.get() / restoreDuration.get(), Averaged::False);
		}
	}
};

WorkloadFactory<RestoreBackupWorkload> RestoreBackupWorkloadFactory;
