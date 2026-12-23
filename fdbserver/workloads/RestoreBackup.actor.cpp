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
#include <cmath>
#include <limits>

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
	// With an existing backup: restore a random key range of about this many bytes of snapshot data (0: restoreRanges
	// as given), chosen inside restoreRanges when they are given, else anywhere in the backup. The pick is repeatable
	// with a non-zero seed.
	int64_t restoreRandomBytes;
	int64_t restoreRandomSeed;
	Key addPrefix;
	Key removePrefix;
	UID backupUID;
	// The extra describeBackup() call is skipped in simulation so existing seeds are unaffected.
	bool reportBackupMetrics;
	std::vector<PerfMetric> backupMetrics;
	// Fail unless the backup is completed and has nothing registered with the cluster before the restore starts.
	bool requireBackupStopped;
	// Restore the backup that is in the container at backupDir without waiting for or stopping a running backup
	// (stopWhenDone is rejected). The ranges to restore must then be given (restoreRanges or restoreRangePrefix): the
	// backup's own record of its ranges is not read. An in-place restore fails (requireBackupStopped, default true;
	// false only traces) while any backup or DR logs part of the restored ranges: its log would copy the restore's
	// writes.
	bool useExistingBackup;
	// The version to restore to: the latest restorable one when invalid, else a version inside the restorable window
	// of the backup, given directly or as the fraction of that window (0 is its start, 1 its end).
	Version targetVersion;
	Optional<double> targetVersionFraction;
	Optional<double> restoreDuration;
	Optional<double> snapshotMB;

	RestoreBackupWorkload(WorkloadContext const& wcx) : TestWorkload(wcx) {
		backupDir = getOption(options, "backupDir"_sr, "file://simfdb/backups/"_sr);
		tag = getOption(options, "tag"_sr, "default"_sr);
		delayFor = getOption(options, "delayFor"_sr, 10.0);
		stopWhenDone.set(getOption(options, "stopWhenDone"_sr, false));
		requireBackupStopped = getOption(options, "requireBackupStopped"_sr, true);
		restoreRanges = BackupRangeSpec::readOptionalRanges(options, "restoreRanges"_sr, "restoreRangePrefix"_sr);
		restoreRandomBytes = getOption(options, "restoreRandomBytes"_sr, static_cast<int64_t>(0));
		restoreRandomSeed = getOption(options, "restoreRandomSeed"_sr, static_cast<int64_t>(0));
		addPrefix = BackupRangeSpec::readKeyOption(options, "addPrefix"_sr);
		removePrefix = BackupRangeSpec::readKeyOption(options, "removePrefix"_sr);
		reportBackupMetrics = getOption(options, "reportBackupMetrics"_sr, !g_network->isSimulated());
		useExistingBackup = getOption(options, "useExistingBackup"_sr, false);
		targetVersion = getOption(options, "targetVersion"_sr, static_cast<int64_t>(::invalidVersion));
		double fraction = getOption(options, "targetVersionFraction"_sr, std::numeric_limits<double>::quiet_NaN());
		if (!std::isnan(fraction)) {
			targetVersionFraction = fraction;
		}
		if (restoreRandomBytes < 0 || (restoreRandomBytes > 0 && !useExistingBackup)) {
			TraceEvent(SevWarnAlways, "RestoreBackupRandomRangeInvalidOptions")
			    .detail("Tag", tag)
			    .detail("RestoreRandomBytes", restoreRandomBytes)
			    .detail("UseExistingBackup", useExistingBackup);
			throw test_specification_invalid();
		}
		if (useExistingBackup && ((!restoreRanges.present() && restoreRandomBytes == 0) || stopWhenDone)) {
			TraceEvent(SevWarnAlways, "RestoreBackupExistingBackupInvalidOptions")
			    .detail("Tag", tag)
			    .detail("HasRanges", restoreRanges.present())
			    .detail("StopWhenDone", static_cast<bool>(stopWhenDone));
			throw test_specification_invalid();
		}
		if (targetVersionFraction.present() &&
		    (fraction < 0.0 || fraction > 1.0 || targetVersion != ::invalidVersion)) {
			TraceEvent(SevWarnAlways, "RestoreBackupInvalidTargetVersion")
			    .detail("TargetVersion", targetVersion)
			    .detail("TargetVersionFraction", fraction);
			throw test_specification_invalid();
		}

		encryptionKeyFileName = BackupSteps::testEncryptionKeyFile();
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

	ACTOR static Future<Void> openExistingBackup(RestoreBackupWorkload* self) {
		Reference<IBackupContainer> container =
		    wait(BackupSteps::openExistingContainer(self->backupDir.toString(), self->encryptionKeyFileName));
		self->backupContainer = container;
		TraceEvent("RestoreBackupExistingContainer")
		    .detail("Tag", self->tag)
		    .detail("Url", self->backupContainer->getURL());
		return Void();
	}

	// Returns the version to restore to, checked against the restorable window of the backup before anything is
	// cleared: invalid for the latest restorable version, which must exist.
	ACTOR static Future<Version> resolveTargetVersion(RestoreBackupWorkload* self) {
		BackupDescription desc = wait(self->backupContainer->describeBackup());
		Optional<BackupSteps::RestorableWindow> window = BackupSteps::restorableWindow(desc);
		if (!window.present()) {
			TraceEvent(SevWarnAlways, "RestoreBackupNothingRestorable").detail("Tag", self->tag);
			throw restore_error();
		}
		return BackupSteps::resolveTargetVersion(
		    window.get(), self->targetVersion, self->targetVersionFraction, "RestoreBackup");
	}

	// Returns the ranges to restore: restoreRanges if set, else the ranges the backup covers. Every restoreRanges
	// entry must lie within one backup range: submitBackup coalesces them, so a range spanning two is not covered.
	// An existing backup is not read for its ranges: they are restoreRanges.
	ACTOR static Future<Standalone<VectorRef<KeyRangeRef>>> getRangesToRestore(RestoreBackupWorkload* self,
	                                                                           Database cx,
	                                                                           Version restoreTarget) {
		state Standalone<VectorRef<KeyRangeRef>> ranges;
		if (self->restoreRandomBytes > 0) {
			BackupSteps::PickedRange picked = wait(BackupSteps::pickRandomRange(
			    self->backupContainer,
			    restoreTarget,
			    self->restoreRandomBytes,
			    self->restoreRandomSeed,
			    self->restoreRanges.present() ? self->restoreRanges.get() : Standalone<VectorRef<KeyRangeRef>>()));
			ranges.push_back_deep(ranges.arena(), picked.range);
			self->backupMetrics.emplace_back("Picked range files", picked.files, Averaged::False);
			self->backupMetrics.emplace_back("Picked range data (MB)", picked.bytes / 1e6, Averaged::False);
		} else if (self->useExistingBackup) {
			ranges = self->restoreRanges.get();
		} else {
			std::vector<KeyRange> backupRanges = wait(BackupSteps::readBackupRanges(cx, self->backupUID));
			ranges = BackupSteps::selectBackupRanges(backupRanges, self->restoreRanges, "RestoreRangeNotInBackup");
		}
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
		if (self->useExistingBackup) {
			wait(openExistingBackup(self));
		} else {
			wait(waitOnBackup(self, cx));
			wait(confirmBackupStopped(self, cx));
		}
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
		// A running backup is restored to its latest restorable version unless a version is asked for.
		state Version restoreTarget = ::invalidVersion;
		if (self->useExistingBackup || self->targetVersion != ::invalidVersion ||
		    self->targetVersionFraction.present()) {
			Version resolved = wait(resolveTargetVersion(self));
			restoreTarget = resolved;
		}
		state Standalone<VectorRef<KeyRangeRef>> ranges = wait(getRangesToRestore(self, cx, restoreTarget));
		// An in-place restore overwrites live keys: it clears exactly the ranges it restores and takes the database
		// lock. With a prefix change the destination must already be empty, so nothing is cleared and the restore
		// must not block other clients or restores.
		state bool inPlace = self->addPrefix.empty() && self->removePrefix.empty();
		if (inPlace) {
			// An existing backup may be logging the ranges: its log would copy the restore's writes.
			wait(BackupSteps::prepareEmptyRanges(cx,
			                                     ranges,
			                                     "RestoreBackup",
			                                     !self->useExistingBackup     ? BackupSteps::OnLoggedRanges::Ignore
			                                     : self->requireBackupStopped ? BackupSteps::OnLoggedRanges::Fail
			                                                                  : BackupSteps::OnLoggedRanges::Warn));
		}

		TraceEvent("RestoreBackupStart")
		    .detail("Tag", self->tag)
		    .detail("InPlace", inPlace)
		    .detail("RangeCount", ranges.size())
		    .detail("AddPrefix", self->addPrefix)
		    .detail("RemovePrefix", self->removePrefix)
		    .detail("UseExistingBackup", self->useExistingBackup)
		    .detail("TargetVersion", restoreTarget)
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
		spec.targetVersion = restoreTarget;
		Version restoredVersion = wait(BackupSteps::restoreBackup(cx, &self->backupAgent, spec));
		self->restoreDuration = now() - restoreStart;
		TraceEvent("RestoreBackupDone")
		    .detail("Tag", self->tag)
		    .detail("DurationSeconds", self->restoreDuration.get())
		    .detail("RestoredVersion", restoredVersion);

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
