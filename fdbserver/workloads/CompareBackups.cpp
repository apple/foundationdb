/*
 * CompareBackups.cpp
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

#include "fdbclient/BackupAgent.h"
#include "fdbclient/BackupContainer.h"
#include "fdbclient/ReadYourWrites.h"
#include "fdbserver/tester/workloads.h"
#include "BackupRangeSpec.h"
#include "BackupSteps.h"
#include "ValidateRestoreAudit.h"

// Checks that two backups of the same data restore to the same key-values over the given ranges: both are restored to
// the same version next to the live data, backup B under `prefix` and backup A under the validation prefix
// (validateRestoreLogKeys.begin) followed by `prefix`, and the storage servers compare the two copies with a
// ValidateRestore audit of the range under `prefix`. Unlike ValidateBackup it needs no quiescent source: the version
// restored to is inside the restorable window of both backups, so the copies are equal however the live data changes
// meanwhile. The validation prefix has one user at a time. The backups may still be running or finished, or be
// containers made by an earlier run. Each backup is given as the URL of a blob store container or as a file directory
// holding its container (`backup-<time>`; the last by name is used), which is waited for until it exists.
struct CompareBackupsWorkload : TestWorkload {
	static constexpr auto NAME = "CompareBackups";

	FileBackupAgent agentA;
	FileBackupAgent agentB;
	Standalone<StringRef> backupDirA;
	Standalone<StringRef> backupDirB;
	// Where the two backups are restored to: the ranges of the backups prefixed by these, which must be empty and not
	// be logged by any backup. prefixB is a user key prefix, prefixA is the validation prefix followed by prefixB, so
	// that the audit finds every key of the first copy at the validation prefix plus the key of the second.
	Key prefixA;
	Key prefixB;
	// The ranges to restore and compare, as the backups have them. With rangeBytes they are picked once the version is
	// chosen (see below) and `ranges` is empty until then.
	Standalone<VectorRef<KeyRangeRef>> ranges;
	// With rangeBytes > 0: compare a random key range of about this many bytes of snapshot data instead of all of
	// `ranges`. It is picked once, from the files of backup A at the chosen version, inside the given ranges (anywhere
	// in the backup when none are given), and the same range is restored from both backups. The pick is repeatable with
	// a non-zero seed.
	int64_t rangeBytes;
	int64_t rangeSeed;
	Standalone<VectorRef<KeyRangeRef>> pool;
	BackupSteps::BackupVersion version;
	double delayFor;
	// How long to wait for both backups to be restorable.
	double waitRestorableSeconds;
	// The version to restore both to; the latest version restorable in both when invalid.
	Version targetVersion;
	bool clearWhenDone;
	// How long to wait for the audit of one range; a 50 GB range took about 5 minutes on 10 storage servers.
	double auditWaitSeconds;
	Optional<std::string> encryptionKeyFileName;
	std::vector<PerfMetric> metrics;

	explicit CompareBackupsWorkload(WorkloadContext const& wcx) : TestWorkload(wcx) {
		backupDirA = getOption(options, "backupDirA"_sr, ""_sr);
		backupDirB = getOption(options, "backupDirB"_sr, ""_sr);
		prefixB = BackupRangeSpec::readKeyOption(options, "prefix"_sr);
		if (prefixB.empty()) {
			prefixB = Key("compare/"_sr);
		}
		prefixA = Key(validateRestoreLogKeys.begin).withSuffix(prefixB);
		auto requested = BackupRangeSpec::readOptionalRanges(options, "ranges"_sr, "rangePrefix"_sr);
		rangeBytes = getOption(options, "rangeBytes"_sr, static_cast<int64_t>(0));
		rangeSeed = getOption(options, "rangeSeed"_sr, static_cast<int64_t>(0));
		version = BackupSteps::parseBackupVersion(getOption(options, "version"_sr, "v1"_sr));
		delayFor = getOption(options, "delayFor"_sr, 0.0);
		waitRestorableSeconds = getOption(options, "waitRestorableSeconds"_sr, 600.0);
		targetVersion = getOption(options, "targetVersion"_sr, static_cast<int64_t>(::invalidVersion));
		clearWhenDone = getOption(options, "clearWhenDone"_sr, true);
		auditWaitSeconds = getOption(options, "auditWaitSeconds"_sr, 3600.0);
		// The audited range must be user keys.
		if (backupDirA.empty() || backupDirB.empty() || (!requested.present() && rangeBytes <= 0) || rangeBytes < 0 ||
		    prefixB >= normalKeys.end) {
			TraceEvent(SevWarnAlways, "CompareBackupsInvalidOptions")
			    .detail("HasDirectories", !backupDirA.empty() && !backupDirB.empty())
			    .detail("HasRanges", requested.present())
			    .detail("Prefix", prefixB);
			throw test_specification_invalid();
		}
		if (rangeBytes > 0) {
			if (requested.present()) {
				pool = requested.get();
			}
		} else {
			ranges = requested.get();
		}

		encryptionKeyFileName = BackupSteps::testEncryptionKeyFile();
	}

	Standalone<VectorRef<KeyRangeRef>> prefixedRanges(Key const& prefix) const {
		Standalone<VectorRef<KeyRangeRef>> result;
		for (auto const& r : ranges) {
			result.push_back_deep(result.arena(), KeyRangeRef(r.begin.withPrefix(prefix), r.end.withPrefix(prefix)));
		}
		return result;
	}

	// Waits until both backups have a restorable version in common, and returns the version to restore both to and
	// their containers. The containers are looked up again on every attempt: a backup that has not started yet has
	// none.
	Future<Version> chooseVersion(Reference<IBackupContainer>* a, Reference<IBackupContainer>* b) {
		double start = now();
		while (true) {
			Optional<std::string> urlA = co_await BackupSteps::findContainerUrl(backupDirA.toString());
			Optional<std::string> urlB = co_await BackupSteps::findContainerUrl(backupDirB.toString());
			Optional<BackupSteps::RestorableWindow> windowA;
			Optional<BackupSteps::RestorableWindow> windowB;
			if (urlA.present() && urlB.present()) {
				*a = BackupSteps::openContainerAt(urlA.get(), encryptionKeyFileName);
				*b = BackupSteps::openContainerAt(urlB.get(), encryptionKeyFileName);
				windowA = BackupSteps::restorableWindow(co_await (*a)->describeBackup());
				windowB = BackupSteps::restorableWindow(co_await (*b)->describeBackup());
			}
			if (windowA.present() && windowB.present()) {
				// The windows of two backups made at the same time start at different snapshot versions and have no
				// version in common until the logs of the earlier one reach the later one's snapshot.
				BackupSteps::RestorableWindow common = BackupSteps::commonWindow(windowA.get(), windowB.get());
				bool reachable =
				    targetVersion == ::invalidVersion ? common.begin <= common.end : targetVersion <= common.end;
				if (reachable) {
					Version target =
					    BackupSteps::resolveTargetVersion(common, targetVersion, Optional<double>(), "CompareBackups");
					TraceEvent("CompareBackupsVersion")
					    .detail("BeginA", windowA.get().begin)
					    .detail("EndA", windowA.get().end)
					    .detail("BeginB", windowB.get().begin)
					    .detail("EndB", windowB.get().end)
					    .detail("Target", target);
					co_return target == ::invalidVersion ? common.end : target;
				}
			}
			if (now() - start > waitRestorableSeconds) {
				TraceEvent(SevWarnAlways, "CompareBackupsNotRestorable")
				    .detail("FoundA", urlA.present())
				    .detail("FoundB", urlB.present())
				    .detail("BeginA", windowA.present() ? windowA.get().begin : -1)
				    .detail("EndA", windowA.present() ? windowA.get().end : -1)
				    .detail("BeginB", windowB.present() ? windowB.get().begin : -1)
				    .detail("EndB", windowB.present() ? windowB.get().end : -1)
				    .detail("TargetVersion", targetVersion);
				throw restore_error();
			}
			co_await delay(5.0);
		}
	}

	BackupSteps::RestoreSpec restoreSpec(Reference<IBackupContainer> container,
	                                     Key const& tag,
	                                     Key const& prefix,
	                                     Version target) const {
		return BackupSteps::prefixedRestoreSpec(container, tag, ranges, prefix, encryptionKeyFileName, target);
	}

	// The ranges of backup B's copy; the first copy is under the validation prefix, which is cleared separately.
	Standalone<VectorRef<KeyRangeRef>> destinations() const { return prefixedRanges(prefixB); }

	Future<Void> abortRestores(Database cx) {
		for (auto [agent, tag] : { std::pair<FileBackupAgent*, Key>(&agentA, "compareA"_sr),
		                           std::pair<FileBackupAgent*, Key>(&agentB, "compareB"_sr) }) {
			try {
				co_await agent->abortRestore(cx, tag);
			} catch (Error& e) {
				if (e.code() == error_code_actor_cancelled) {
					throw;
				}
				TraceEvent(SevWarn, "CompareBackupsAbortRestoreFailed").error(e).detail("Tag", tag);
			}
		}
	}

	// Restores both backups to the chosen version and has the storage servers compare the copies.
	Future<Void> run(Database cx) {
		Reference<IBackupContainer> containerA;
		Reference<IBackupContainer> containerB;
		Version target = co_await chooseVersion(&containerA, &containerB);
		if (rangeBytes > 0) {
			BackupSteps::PickedRange picked =
			    co_await BackupSteps::pickRandomRange(containerA, target, rangeBytes, rangeSeed, pool);
			ranges.push_back_deep(ranges.arena(), picked.range);
			metrics.emplace_back("Picked range files", picked.files, Averaged::False);
			metrics.emplace_back("Picked range data (MB)", picked.bytes / 1e6, Averaged::False);
			// Backup B must hold the whole range.
			Optional<RestorableFileSet> second = co_await containerB->getRestoreSet(target, ranges);
			if (!second.present() || second.get().ranges.empty()) {
				TraceEvent(SevWarnAlways, "CompareBackupsRangeNotInSecondBackup")
				    .detail("Range", BackupSteps::describeRange(picked.range))
				    .detail("Target", target);
				throw restore_error();
			}
		}
		co_await RestoreValidationGate::lock.take();
		FlowLock::Releaser releaser(RestoreValidationGate::lock);
		// A backup that logs the destinations would copy the restores' writes into its log.
		co_await BackupSteps::prepareEmptyRanges(
		    cx, destinations(), "CompareBackups", BackupSteps::OnLoggedRanges::Fail);
		co_await clearValidationRestoreData(cx);

		double restoreStart = now();
		std::vector<Future<Version>> restores;
		restores.push_back(
		    BackupSteps::restoreBackup(cx, &agentA, version, restoreSpec(containerA, "compareA"_sr, prefixA, target)));
		restores.push_back(
		    BackupSteps::restoreBackup(cx, &agentB, version, restoreSpec(containerB, "compareB"_sr, prefixB, target)));
		co_await waitForAll(restores);
		double restoreSeconds = now() - restoreStart;

		double auditStart = now();
		bool comparedSomething = false;
		for (auto const& r : ranges) {
			KeyRange copy = KeyRangeRef(r.begin.withPrefix(prefixB), r.end.withPrefix(prefixB));
			Optional<Key> first = co_await BackupSteps::firstKeyIn(cx, copy);
			comparedSomething = comparedSomething || first.present();
			AuditWaitOptions auditOptions;
			auditOptions.maxWaitSeconds = auditWaitSeconds;
			co_await runValidateRestoreAudit(cx, copy, auditOptions);
		}
		double auditSeconds = now() - auditStart;
		TraceEvent("CompareBackupsSummary")
		    .detail("Version", target)
		    .detail("Ranges", ranges.size())
		    .detail("RestoreSeconds", restoreSeconds)
		    .detail("AuditSeconds", auditSeconds);
		metrics.emplace_back("Restore both backups duration (s)", restoreSeconds, Averaged::False);
		metrics.emplace_back("Compare duration (s)", auditSeconds, Averaged::False);

		// Two empty copies are equal and prove nothing.
		if (!comparedSomething) {
			TraceEvent(SevWarnAlways, "CompareBackupsNothingCompared");
			throw restore_error();
		}
	}

	Future<Void> _start(Database cx) {
		co_await delay(delayFor);
		Error failure;
		try {
			co_await run(cx);
		} catch (Error& e) {
			if (e.code() == error_code_actor_cancelled) {
				throw;
			}
			failure = e;
		}
		if (failure.code() != invalid_error_code) {
			// Stop a restore that is still running, so that it does not keep writing into the prefixes.
			co_await abortRestores(cx);
		}
		if (clearWhenDone) {
			co_await BackupSteps::clearRanges(cx, destinations());
			co_await clearValidationRestoreData(cx);
		}
		if (failure.code() != invalid_error_code) {
			throw failure;
		}
	}

	Future<Void> setup(Database const& cx) override { return Void(); }
	Future<Void> start(Database const& cx) override { return clientId ? Void() : _start(cx); }
	Future<bool> check(Database const& cx) override { return true; }
	void getMetrics(std::vector<PerfMetric>& m) override { m.insert(m.end(), metrics.begin(), metrics.end()); }
};

WorkloadFactory<CompareBackupsWorkload> CompareBackupsWorkloadFactory;
