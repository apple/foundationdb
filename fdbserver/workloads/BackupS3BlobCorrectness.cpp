/*
 * BackupS3BlobCorrectness.cpp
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

/*
 * S3-SPECIFIC BACKUP CORRECTNESS WORKLOAD
 *
 * This workload is a specialized version of BackupAndRestoreCorrectness specifically
 * designed for testing S3/blobstore:// backup URLs. It differs from the original in
 * several key ways to handle S3's eventual consistency and timing characteristics:
 *
 * KEY DIFFERENCES FROM BackupAndRestoreCorrectness:
 *
 * 1. MockS3Server Registration:
 *    - Registers a MockS3Server for blobstore:// URLs in simulation
 *    - Only client 0 registers to avoid duplicate server instances
 *
 * 2. Encryption Defaults:
 *    - Defaults to NO encryption (encrypted=false) to simplify S3 testing
 *    - Original uses random encryption (50% chance)
 *    - Tests can still explicitly enable encryption via TOML config
 *
 * 3. Status Loop Behavior:
 *    - Exits early when backup reaches "Completed" state or snapshot closes
 *    - Reduces unnecessary polling for S3 metadata that may be eventually consistent
 *    - Original polls continuously until external termination
 *
 * 4. Configurable Snapshot Intervals:
 *    - Accepts initSnapshotInterval and snapshotInterval parameters
 *    - Allows tests to control S3 backup timing characteristics
 *    - Original uses hardcoded random values
 *
 * 5. Configurable Backup URL:
 *    - Accepts backupURL parameter (defaults to file://simfdb/backups/)
 *    - Enables testing with blobstore:// URLs
 *    - Original hardcodes file:// URLs
 *
 * 6. Optional Overwrite Rejection:
 *    - Accepts rejectOverwrites parameter (defaults to false)
 *    - Makes the mock S3 reject a write that would replace an existing object with different content
 *
 * WHY A SEPARATE WORKLOAD?
 *
 * S3/blobstore backups have fundamentally different timing and consistency
 * characteristics than file-based backups. Modifying the shared BackupAndRestoreCorrectness
 * workload to handle both cases introduced subtle race conditions and timing changes
 * that caused flaky failures in file-based backup tests. By creating a separate workload,
 * we ensure:
 *
 * - File-based backup tests maintain their original, stable behavior
 * - S3-specific workarounds don't affect non-S3 tests
 * - S3 tests can be tuned for eventual consistency without impacting other tests
 * - Clear separation of concerns and easier maintenance
 *
 * USAGE:
 *
 * Use this workload in TOML files that test S3/blobstore:// backups:
 *
 *   [[test.workload]]
 *   testName = 'BackupS3BlobCorrectness'
 *   backupURL = 'blobstore://127.0.0.1:8080/bucket'
 *   encrypted = false
 *   initSnapshotInterval = 0
 *   snapshotInterval = 30
 *
 * For file-based backups, continue using the original BackupAndRestoreCorrectness workload.
 */

#include <atomic>
#include "fdbclient/Audit.h"
#include "fdbclient/AuditUtils.h"
#include "fdbclient/DatabaseConfiguration.h"
#include "fdbclient/ManagementAPI.h"
#include "fdbclient/ReadYourWrites.h"
#include "fdbclient/SystemData.h"
#include "fdbrpc/simulator.h"
#include "fdbclient/BackupAgent.h"
#include "fdbclient/BackupContainer.h"
#include "fdbclient/BackupContainerFileSystem.h"
#include "fdbserver/core/Knobs.h"
#include "fdbserver/tester/workloads.h"
#include "fdbserver/tester/TestEncryptionUtils.h"
#include "BulkSetup.h"
#include "MultiBackupRanges.h"
#include "ValidateRestoreAudit.h"
#include "fdbserver/mocks3/MockS3Server.h"
#include "fdbserver/mocks3/MockS3ServerChaos.h"
#include "flow/IRandom.h"

// Counters to verify BulkDump/BulkLoad were actually used
// These are incremented by trace event handlers in the backup/restore code paths
// and checked by the test to ensure the expected paths were taken
extern std::atomic<int> g_bulkDumpTaskCompleteCount;
extern std::atomic<int> g_bulkLoadRestoreTaskCompleteCount;

// S3-specific backup correctness workload - see file header for differences from BackupAndRestoreCorrectness
struct BackupS3BlobCorrectnessWorkload : TestWorkload {
	static constexpr auto NAME = "BackupS3BlobCorrectness";

	// Inside normalKeys but below every printable prefix, so these sort outside any prefix range this
	// workload backs up while still being ordinary user keys. The '_' after the escape keeps \x01 from swallowing
	// a following hex digit.
	static inline const StringRef SENTINEL_PREFIX = "\x01_bs3bc_outside/"_sr;
	static inline const ValueRef SENTINEL_BEFORE_BACKUP = "before_backup"_sr;
	static inline const ValueRef SENTINEL_AFTER_BACKUP = "after_backup"_sr;
	double backupAfter, restoreAfter, abortAndRestartAfter;
	double minBackupAfter;
	double backupStartAt, restoreStartAfterBackupFinished, stopDifferentialAfter;
	Key backupTag;
	// backupRangePrefix: back up only this prefix instead of all of normalKeys. It must be a prefix the
	// data workload writes under; start() fails if the range holds no key.
	Key backupRangePrefix;
	bool differentialBackup, performRestore, agentRequest;
	Standalone<VectorRef<KeyRangeRef>> backupRanges;
	std::vector<Key> outOfRangeSentinels;
	Standalone<VectorRef<KeyRangeRef>> restoreRanges;
	static int backupAgentRequests;
	LockDB locked{ false };
	bool allowPauses;
	bool shareLogRange;
	bool defaultBackup;
	QuiescentValidation validation;
	// -1 for a standalone backup; otherwise this instance's index in a multi-backup scenario (see MultiBackupRanges.h).
	int multiBackupIndex;
	// An instance beyond the scenario's active backup count does nothing.
	bool multiBackupIdle = false;
	Optional<std::string> encryptionKeyFileName;

	// S3-specific additions
	std::string backupURL;
	bool skipDirtyRestore;
	int initSnapshotInterval;
	int snapshotInterval;

	// BulkDump/BulkLoad integration options
	// snapshotMode: 0=RANGEFILE (default), 1=BULKDUMP, 2=BOTH
	int snapshotMode;
	// useRangeFileRestore: false=use BulkLoad (default when backup uses BULKDUMP), true=use traditional rangefile
	bool useRangeFileRestore;
	// performValidation: if true, validates backup by restoring with prefix and running audit_storage validate_restore
	// This must happen BEFORE clearing the database so we can compare original vs restored data
	bool performValidation;
	// expectBulkIncrementalRejection: assert that --incremental is refused on both bulk paths. Kept
	// behind an option and given its own toml so the probes cannot disturb the key-range regression test.
	bool expectBulkIncrementalRejection;
	// expectBulkEncryptionRejection: assert --encryption-key-file is refused on a bulkdump backup. Only
	// the backup side is probed; the comment at the probe records why the restore side cannot be.
	bool expectBulkEncryptionRejection;
	// expectSameLocationRejection: assert a second tag cannot start on the same blobstore URL while the
	// backup runs. The rejection prints to stderr, so the toml must lower StderrSeverity.
	bool expectSameLocationRejection;
	// mutationLogType: 0 = classic blog mutation logs, 1 = partitioned logs written by backup workers,
	// -1 = pick one of the two at random per seed.
	// Only the real backup uses it; the refusal probes keep passing DEFAULT so they stay independent of it.
	int mutationLogType;
	// expectBulkPrefixRejection: assert --add-prefix/--remove-prefix is refused on a bulkload restore.
	bool expectBulkPrefixRejection;
	// minBulkDumpSnapshots: a backup left running must keep taking bulkdump snapshots, as the rangefile
	// loop does, so the count of completed snapshots has to reach this.
	int minBulkDumpSnapshots;
	// modifyActiveSnapshotInterval: while a bulkdump snapshot is in flight, retarget it the way
	// `fdbbackup modify --active-snapshot-interval` does and require the job to carry the new target end.
	// Must differ from snapshotInterval, or the check cannot tell the retarget from the job's own target.
	int modifyActiveSnapshotInterval;
	// expectRestoreFailure: the bulkload restore is expected NOT to complete, so the workload asserts the
	// failure is reported and recovered from rather than that the data arrived.
	bool expectRestoreFailure;

	// Chaos testing options
	bool enableChaos;
	double errorRate, throttleRate, delayRate, corruptionRate, maxDelay;

	// rejectOverwrites: the mock S3 rejects a write that would replace an existing object with different content, as
	// a proxy in front of S3 might. Only the metadata under properties/ is expected to be rewritten.
	bool rejectOverwrites;

	// This workload is not compatible with RandomRangeLock workload because they will race in locked range
	void disableFailureInjectionWorkloads(std::set<std::string>& out) const override {
		out.insert({ "RandomRangeLock" });
	}

	explicit BackupS3BlobCorrectnessWorkload(WorkloadContext const& wcx) : TestWorkload(wcx) {
		locked.set(sharedRandomNumber % 2);
		backupAfter = getOption(options, "backupAfter"_sr, 10.0);
		double minBackupAfter = getOption(options, "minBackupAfter"_sr, backupAfter);
		if (backupAfter > minBackupAfter) {
			backupAfter = deterministicRandom()->random01() * (backupAfter - minBackupAfter) + minBackupAfter;
		}
		restoreAfter = getOption(options, "restoreAfter"_sr, 35.0);
		restoreStartAfterBackupFinished = getOption(options, "restoreStartAfterBackupFinished"_sr, 10.0);
		performRestore = getOption(options, "performRestore"_sr, true);
		backupTag = getOption(options, "backupTag"_sr, BackupAgentBase::getDefaultTag());
		backupRangePrefix = getOption(options, "backupRangePrefix"_sr, ""_sr);
		abortAndRestartAfter =
		    getOption(options,
		              "abortAndRestartAfter"_sr,
		              deterministicRandom()->random01() < 0.5
		                  ? deterministicRandom()->random01() * (restoreAfter - backupAfter) + backupAfter
		                  : 0.0);
		differentialBackup =
		    getOption(options, "differentialBackup"_sr, deterministicRandom()->random01() < 0.5 ? true : false);
		stopDifferentialAfter =
		    getOption(options,
		              "stopDifferentialAfter"_sr,
		              differentialBackup ? deterministicRandom()->random01() *
		                                           (restoreAfter - std::max(abortAndRestartAfter, backupAfter)) +
		                                       std::max(abortAndRestartAfter, backupAfter)
		                                 : 0.0);
		agentRequest = getOption(options, "simBackupAgents"_sr, true);
		allowPauses = getOption(options, "allowPauses"_sr, true);
		shareLogRange = getOption(options, "shareLogRange"_sr, false);
		defaultBackup = getOption(options, "defaultBackup"_sr, false);
		validation.configure(options, restoreAfter);
		multiBackupIndex = getOption(options, "multiBackupIndex"_sr, -1);
		MultiBackupRanges::Scenario multiBackupScenario = MultiBackupRanges::scenarioFor(sharedRandomNumber);
		int multiBackupCount = MultiBackupRanges::activeBackupCount(sharedRandomNumber);
		if (multiBackupIndex >= 0) {
			ASSERT(multiBackupIndex < MultiBackupRanges::MAX_BACKUPS);
			multiBackupIdle = multiBackupIndex >= multiBackupCount;
			// A peer backup may still be running when this one finishes, so the log range can legitimately be shared.
			shareLogRange = true;
			performRestore = performRestore && !multiBackupIdle &&
			                 MultiBackupRanges::shouldRestore(multiBackupScenario, multiBackupIndex, multiBackupCount);
			TraceEvent("BS3BCW_MultiBackup")
			    .detail("Index", multiBackupIndex)
			    .detail("ActiveBackups", multiBackupCount)
			    .detail("Idle", multiBackupIdle)
			    .detail("Scenario", MultiBackupRanges::toString(multiBackupScenario))
			    .detail("PerformRestore", performRestore);
		}

		// S3-specific options
		backupURL = getOption(options, "backupURL"_sr, "file://simfdb/backups/"_sr).toString();
		skipDirtyRestore = getOption(options, "skipDirtyRestore"_sr, true);
		initSnapshotInterval = getOption(options, "initSnapshotInterval"_sr, 0);
		snapshotInterval = getOption(options, "snapshotInterval"_sr, 30);

		// BulkDump/BulkLoad integration options
		// snapshotMode: 0=RANGEFILE (default), 1=BULKDUMP, 2=BOTH
		snapshotMode = getOption(options, "snapshotMode"_sr, 0);
		// useRangeFileRestore: When false and backup used BULKDUMP, restore uses BulkLoad
		// Default to true (traditional restore) for backward compatibility
		useRangeFileRestore = getOption(options, "useRangeFileRestore"_sr, true);
		// performValidation: Validates backup by comparing original data vs restored data
		// Uses audit_storage validate_restore - must happen BEFORE clearing database
		performValidation = getOption(options, "performValidation"_sr, false);
		expectBulkIncrementalRejection = getOption(options, "expectBulkIncrementalRejection"_sr, false);
		expectBulkEncryptionRejection = getOption(options, "expectBulkEncryptionRejection"_sr, false);
		expectSameLocationRejection = getOption(options, "expectSameLocationRejection"_sr, false);
		mutationLogType = getOption(options, "mutationLogType"_sr, 0);
		if (mutationLogType < 0) {
			mutationLogType = deterministicRandom()->coinflip() ? 1 : 0;
		}
		expectBulkPrefixRejection = getOption(options, "expectBulkPrefixRejection"_sr, false);
		minBulkDumpSnapshots = getOption(options, "minBulkDumpSnapshots"_sr, 0);
		modifyActiveSnapshotInterval = getOption(options, "modifyActiveSnapshotInterval"_sr, 0);
		// Mutually exclusive with performValidation, whose audit compares restored contents that by
		// definition do not exist when the restore is expected to fail.
		expectRestoreFailure = getOption(options, "expectRestoreFailure"_sr, false);
		ASSERT(!(expectRestoreFailure && performValidation));

		// Chaos testing options
		enableChaos = getOption(options, "enableChaos"_sr, false);
		errorRate = getOption(options, "errorRate"_sr, 0.0);
		throttleRate = getOption(options, "throttleRate"_sr, 0.0);
		delayRate = getOption(options, "delayRate"_sr, 0.0);
		corruptionRate = getOption(options, "corruptionRate"_sr, 0.0);
		maxDelay = getOption(options, "maxDelay"_sr, 0.0);
		rejectOverwrites = getOption(options, "rejectOverwrites"_sr, false);

		std::vector<std::string> restorePrefixesToInclude =
		    getOption(options, "restorePrefixesToInclude"_sr, std::vector<std::string>());

		// S3-specific: Default to no encryption to simplify S3 testing
		// Tests can explicitly enable encryption by setting encrypted=true in the toml file
		if (getOption(options, "encrypted"_sr, false)) {
			encryptionKeyFileName = "simfdb/" + getTestEncryptionFileName();
		}

		TraceEvent("BS3BCW_ClientId").detail("Id", wcx.clientId);

		if (multiBackupIndex >= 0) {
			// An idle instance still needs non-empty ranges to construct; reuse the last active backup's.
			MultiBackupRanges::addRanges(
			    multiBackupScenario, std::min(multiBackupIndex, multiBackupCount - 1), multiBackupCount, backupRanges);
		} else if (!backupRangePrefix.empty()) {
			// Narrower than normalKeys so the out-of-range sentinels below have an outside to occupy.
			backupRanges.push_back_deep(backupRanges.arena(), prefixRange(backupRangePrefix));
		} else {
			backupRanges.push_back_deep(backupRanges.arena(), normalKeys);
		}

		restoreRanges = backupRanges;

		if (!restorePrefixesToInclude.empty()) {
			Standalone<VectorRef<KeyRangeRef>> filteredRestoreRanges;
			for (const auto& range : restoreRanges) {
				for (const auto& prefix : restorePrefixesToInclude) {
					if (range.begin.startsWith(StringRef(prefix))) {
						filteredRestoreRanges.push_back_deep(filteredRestoreRanges.arena(), range);
						break;
					}
				}
			}
			restoreRanges = filteredRestoreRanges;
		}

		// Which ranges were chosen decides whether the test covers any data at all, so record them.
		TraceEvent ranges("BS3BCW_Ranges");
		ranges.detail("BackupRangeCount", backupRanges.size()).detail("RestoreRangeCount", restoreRanges.size());
		for (int i = 0; i < backupRanges.size() && i < 4; i++) {
			ranges.detail(format("BackupRange%d", i), printable(backupRanges[i]));
		}
	}

	Future<Void> setup(Database const& cx) override {
		if (clientId != 0 || multiBackupIdle) {
			return Void();
		}
		return _setup(cx, this);
	}

	Future<Void> _setup(Database cx, BackupS3BlobCorrectnessWorkload* self) {
		// S3-specific: Register MockS3Server or MockS3ServerChaos for blobstore URLs in simulation
		// Only client 0 registers the server to avoid duplicates
		// Persistence is automatically enabled in registration
		// With several backup workloads sharing one mock server, only index 0 registers it.
		if (self->clientId == 0 && self->multiBackupIndex <= 0 && self->backupURL.rfind("blobstore://", 0) == 0 &&
		    (self->backupURL.find("127.0.0.1") != std::string::npos ||
		     self->backupURL.find("localhost") != std::string::npos) &&
		    g_network->isSimulated()) {
			TraceEvent("BS3BCW_RegisterMockS3")
			    .detail("URL", self->backupURL)
			    .detail("ClientId", self->clientId)
			    .detail("EnableChaos", self->enableChaos);

			if (self->enableChaos) {
				NetworkAddress listenAddress(IPAddress(0x7f000001), 8080);
				co_await startMockS3ServerChaos(listenAddress);

				// Configure chaos rates
				auto injector = S3FaultInjector::injector();
				injector->setErrorRate(self->errorRate);
				injector->setThrottleRate(self->throttleRate);
				injector->setDelayRate(self->delayRate);
				injector->setCorruptionRate(self->corruptionRate);
				injector->setMaxDelay(self->maxDelay);

				TraceEvent("BS3BCW_RegisteredMockS3Chaos")
				    .detail("Address", "127.0.0.1:8080")
				    .detail("ClientId", self->clientId)
				    .detail("ErrorRate", self->errorRate)
				    .detail("ThrottleRate", self->throttleRate)
				    .detail("DelayRate", self->delayRate)
				    .detail("CorruptionRate", self->corruptionRate)
				    .detail("MaxDelay", self->maxDelay);
			} else {
				co_await registerMockS3Server("127.0.0.1", "8080");
				TraceEvent("BS3BCW_RegisteredMockS3")
				    .detail("Address", "127.0.0.1:8080")
				    .detail("ClientId", self->clientId);
			}
			setMockS3RejectOverwrites(self->rejectOverwrites);
		}

		// Keys planted outside the backup ranges, each holding SENTINEL_BEFORE_BACKUP. Once the backup has
		// stopped they are rewritten to SENTINEL_AFTER_BACKUP, so a restore that widens beyond the backup
		// ranges reverts them and is caught. The rewrite has to follow the backup rather than precede it:
		// a value the backup captured would be restored to the value the check expects, and the widening
		// would pass unnoticed. When the ranges cover all of normalKeys there is no outside and the set is
		// empty.
		for (int i = 0; i < 3; i++) {
			Key candidate(SENTINEL_PREFIX.toString() + std::to_string(i));
			bool covered = false;
			for (const auto& range : self->backupRanges) {
				if (range.contains(candidate)) {
					covered = true;
					break;
				}
			}
			if (!covered) {
				self->outOfRangeSentinels.push_back(candidate);
			}
		}

		if (!self->outOfRangeSentinels.empty()) {
			co_await runRYWTransaction(cx, [=](Reference<ReadYourWritesTransaction> tr) -> Future<Void> {
				tr->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
				tr->setOption(FDBTransactionOptions::LOCK_AWARE);
				for (const auto& key : self->outOfRangeSentinels) {
					tr->set(key, SENTINEL_BEFORE_BACKUP);
				}
				return Void();
			});
			TraceEvent("BS3BCW_PlantedOutOfRangeSentinels").detail("Count", self->outOfRangeSentinels.size());
		}
	}

	Future<Void> start(Database const& cx) override {
		// Only client 0 runs backup/restore operations
		// Other clients do nothing - the test harness waits for all clients to complete
		if (clientId != 0 || multiBackupIdle) {
			return Void();
		}
		validation.claim();
		return _start(cx);
	}

	Future<bool> check(Database const& cx) override {
		// The mock outlives this test, so do not leave it rejecting overwrites for the next one.
		if (clientId == 0 && multiBackupIndex <= 0) {
			setMockS3RejectOverwrites(false);
		}
		return true;
	}

	void getMetrics(std::vector<PerfMetric>& m) override {}

	static Future<Void> checkOutOfRangeSentinels(Reference<ReadYourWritesTransaction> tr, std::vector<Key> sentinels) {
		for (const auto& key : sentinels) {
			Optional<Value> value = co_await tr->get(key);
			bool intact = value.present() && value.get() == SENTINEL_AFTER_BACKUP;
			if (!intact) {
				TraceEvent(SevError, "BS3BCW_RestoreWroteOutsideBackupRanges")
				    .detail("Key", printable(key))
				    .detail("Expected", printable(SENTINEL_AFTER_BACKUP))
				    .detail("Actual", value.present() ? printable(value.get()) : std::string("<missing>"));
			}
			ASSERT(intact);
		}
		co_return;
	}

	static Future<Void> changePaused(Database cx, FileBackupAgent* backupAgent) {
		while (true) {
			co_await backupAgent->taskBucket->changePause(cx, deterministicRandom()->coinflip());
			co_await delay(30 * deterministicRandom()->random01());
		}
	}

	static Future<Void> statusLoop(Database cx, std::string tag) {
		FileBackupAgent agent;
		while (true) {
			bool active = co_await agent.checkActive(cx);
			TraceEvent("BS3BCW_AgentActivityCheck").detail("IsActive", active);
			std::string statusText = co_await agent.getStatus(cx, ShowErrors::True, tag);
			// S3-specific: Suppress backup status output during testing to reduce noise
			// puts(statusText.c_str());
			std::string statusJSON = co_await agent.getStatusJSON(cx, tag);
			// puts(statusJSON.c_str());
			co_await delay(2.0);
		}
	}

	// Retargets whichever bulkdump snapshot is in flight and checks the job really carries the new target end. A job
	// that ends before it can be read back says nothing, so it waits for the next one.
	// A later snapshot must not move the version the logs have to pass before the backup is restorable: it is the
	// end of the first snapshot, as on the rangefile path. Moving it makes a restorable backup report that it is not.
	static Future<Void> verifyRestorablePointKept(Database cx, std::string tag) {
		auto tr = makeReference<ReadYourWritesTransaction>(cx);
		while (true) {
			Error err;
			try {
				tr->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
				tr->setOption(FDBTransactionOptions::LOCK_AWARE);
				Optional<UidAndAbortedFlagT> uidAndAbortedFlag = co_await makeBackupTag(tag).get(tr);
				ASSERT(uidAndAbortedFlag.present());
				BackupConfig config(uidAndAbortedFlag.get().first);
				Optional<Version> first = co_await config.firstSnapshotEndVersion().get(tr);
				Optional<Version> bulkDump = co_await config.bulkDumpSnapshotEndVersion().get(tr);
				if (!first.present() || !bulkDump.present() || first.get() != bulkDump.get()) {
					TraceEvent(SevError, "BS3BCW_RestorablePointMoved")
					    .detail("FirstSnapshotEnd", first.orDefault(-1))
					    .detail("BulkDumpSnapshotEnd", bulkDump.orDefault(-1));
				}
				co_return;
			} catch (Error& e) {
				err = e;
			}
			co_await tr->onError(err);
		}
	}

	static Future<Void> verifyActiveIntervalRetarget(Database cx,
	                                                 FileBackupAgent* backupAgent,
	                                                 std::string tag,
	                                                 int seconds) {
		double deadline = now() + 1500.0;
		while (now() < deadline) {
			Optional<UID> jobId = co_await backupAgent->applyActiveBulkDumpInterval(cx, tag, seconds);
			if (jobId.present()) {
				Optional<BulkDumpOwnerInfo> owner = co_await getBulkDumpOwner(cx, jobId.get());
				Optional<BulkJobControlState> control = co_await getBulkJobControl(cx, jobId.get(), true);
				if (owner.present() && control.present() && control.get().hasTargetEndTime()) {
					double expected = owner.get().submitTime + seconds;
					if (std::abs(control.get().targetEndTime - expected) > 0.001) {
						TraceEvent(SevError, "BS3BCW_ActiveSnapshotIntervalIgnored")
						    .detail("BulkDumpJobId", jobId.get())
						    .detail("TargetEndTime", control.get().targetEndTime)
						    .detail("Expected", expected);
					}
					co_return;
				}
			}
			co_await delay(1.0);
		}
		TraceEvent(SevError, "BS3BCW_ActiveSnapshotIntervalNeverApplied");
	}

	static Future<Void> verifyBulkDumpObservability(Database cx, UID expectedBackupUID, std::string backupTag) {
		double startTime = now();
		double maxWaitTime = 30.0;

		TraceEvent("BS3BCW_ObservabilityCheckStart")
		    .detail("ExpectedBackupUID", expectedBackupUID)
		    .detail("BackupTag", backupTag);

		while (true) {
			Optional<BulkDumpProgress> progressOpt = co_await getBulkDumpProgress(cx);

			if (progressOpt.present()) {
				BulkDumpProgress progress = progressOpt.get();

				TraceEvent("BS3BCW_ObservabilityProgress")
				    .detail("JobId", progress.jobId)
				    .detail("TotalTasks", progress.totalTasks)
				    .detail("CompleteTasks", progress.completeTasks)
				    .detail("ProgressPercent", progress.progressPercent())
				    .detail("CompletedBytes", progress.completedBytes);

				Optional<BulkDumpOwnerInfo> ownerInfo = co_await getBulkDumpOwner(cx, progress.jobId);
				if (ownerInfo.present() && ownerInfo.get().ownerUID == expectedBackupUID) {
					TraceEvent("BS3BCW_ObservabilityVerified").detail("BackupUID", expectedBackupUID);
					co_return;
				}
			}

			if (now() - startTime > maxWaitTime) {
				TraceEvent(SevWarn, "BS3BCW_ObservabilityTimeout");
				co_return;
			}

			co_await delay(5.0);
		}
	}

	// While tag is running, a backup on another tag to the same URL must be refused. Reading tag's state in the
	// submitting transaction keeps the expectation exact if the backup finishes concurrently.
	Future<Void> probeSameLocationRejection(FileBackupAgent* backupAgent,
	                                        Database cx,
	                                        Key tag,
	                                        Standalone<VectorRef<KeyRangeRef>> backupRanges,
	                                        UID randomID) {
		auto tr = makeReference<ReadYourWritesTransaction>(cx);
		while (true) {
			Error err;
			try {
				tr->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
				tr->setOption(FDBTransactionOptions::LOCK_AWARE);
				Optional<UidAndAbortedFlagT> uidFlag = co_await makeBackupTag(tag.toString()).get(tr);
				EBackupState state = EBackupState::STATE_NEVERRAN;
				if (uidFlag.present()) {
					state = co_await BackupConfig(uidFlag.get().first)
					            .stateEnum()
					            .getD(tr, Snapshot::False, EBackupState::STATE_NEVERRAN);
				}
				if (!FileBackupAgent::isRunnable(state)) {
					TraceEvent("BS3BCW_SameLocationProbeSkipped", randomID)
					    .detail("Tag", printable(tag))
					    .detail("State", BackupAgentBase::getStateText(state));
					co_return;
				}

				Error rejected;
				try {
					co_await backupAgent->submitBackup(tr,
					                                   StringRef(backupURL),
					                                   {},
					                                   initSnapshotInterval,
					                                   snapshotInterval,
					                                   tag.toString() + "_urlreject",
					                                   backupRanges,
					                                   StopWhenDone::True,
					                                   MutationLogType::DEFAULT,
					                                   IncrementalBackupOnly::False,
					                                   {},
					                                   0,
					                                   snapshotMode);
				} catch (Error& e) {
					if (e.code() != error_code_backup_error) {
						throw;
					}
					rejected = e;
				}
				TraceEvent("BS3BCW_SameLocationRejection", randomID)
				    .error(rejected)
				    .detail("Tag", printable(tag))
				    .detail("Accepted", rejected.code() == error_code_success);
				ASSERT(rejected.code() == error_code_backup_error);
				co_return;
			} catch (Error& e) {
				err = e;
			}
			co_await tr->onError(err);
		}
	}

	static Future<Void> waitForRestorable(Reference<IBackupContainer> backupContainer, int maxAttempts) {
		int restorabilityCheckAttempts = 0;
		bool isRestorable = false;
		int64_t lastSnapshotBytes = 0;

		while (!isRestorable && restorabilityCheckAttempts < maxAttempts) {
			BackupDescription desc = co_await backupContainer->describeBackup();
			isRestorable = desc.maxRestorableVersion.present();
			lastSnapshotBytes = desc.snapshotBytes;
			if (!isRestorable) {
				TraceEvent("BS3BCW_WaitingForRestorable")
				    .detail("Attempt", restorabilityCheckAttempts)
				    .detail("SnapshotBytes", lastSnapshotBytes);
				co_await delay(2.0);
				restorabilityCheckAttempts++;
			}
		}

		// Do one final check after the loop to catch snapshots that completed
		// between the last check and now
		if (!isRestorable) {
			BackupDescription finalDesc = co_await backupContainer->describeBackup();
			isRestorable = finalDesc.maxRestorableVersion.present();
			lastSnapshotBytes = finalDesc.snapshotBytes;
			if (isRestorable) {
				TraceEvent("BS3BCW_BackupRestorableOnFinalCheck").detail("SnapshotBytes", lastSnapshotBytes);
			}
		}

		if (!isRestorable) {
			TraceEvent(SevError, "BS3BCW_BackupNotRestorableAfterWait")
			    .detail("Attempts", restorabilityCheckAttempts)
			    .detail("SnapshotBytes", lastSnapshotBytes);
			throw restore_invalid_version();
		}

		TraceEvent("BS3BCW_BackupRestorable")
		    .detail("AttemptsNeeded", restorabilityCheckAttempts)
		    .detail("SnapshotBytes", lastSnapshotBytes);
	}

	Future<Void> doBackup(double startDelay,
	                      FileBackupAgent* backupAgent,
	                      Database cx,
	                      Key tag,
	                      Standalone<VectorRef<KeyRangeRef>> backupRanges,
	                      double stopDifferentialDelay,
	                      Promise<Void> submitted) {

		UID randomID = nondeterministicRandom()->randomUniqueID();

		// Increment the backup agent requests
		if (agentRequest) {
			BackupS3BlobCorrectnessWorkload::backupAgentRequests++;
		}

		Future<Void> stopDifferentialFuture = delay(stopDifferentialDelay);
		co_await delay(startDelay);

		// S3-specific: Conditional cleanup matching original BackupCorrectness behavior
		// Only abort existing backups on first call (startDelay > 0) or randomly (buggify())
		// This prevents excessive cleanup on test restarts that caused timeouts
		if (startDelay || buggify()) {
			TraceEvent("BS3BCW_DoBackupAbortBackup1", randomID)
			    .detail("Tag", printable(tag))
			    .detail("StartDelay", startDelay);

			try {
				co_await backupAgent->abortBackup(cx, tag.toString());
			} catch (Error& e) {
				TraceEvent("BS3BCW_DoBackupAbortBackupException", randomID).error(e).detail("Tag", printable(tag));
				if (e.code() != error_code_backup_unneeded)
					throw;
			}
		}

		TraceEvent("BS3BCW_DoBackupWaitBackup", randomID).detail("Tag", printable(tag));

		EBackupState statusValue;
		try {
			EBackupState _statusValue = co_await backupAgent->waitBackup(cx, tag.toString(), StopWhenDone::False);
			statusValue = _statusValue;
		} catch (Error& e) {
			// If backup_unneeded, it means there's no active backup (possibly completed from previous test)
			// Treat this as STATE_NEVERRAN so we can start a fresh backup
			if (e.code() == error_code_backup_unneeded) {
				TraceEvent("BS3BCW_DoBackupWaitBackupUnneeded", randomID).detail("Tag", printable(tag));
				statusValue = EBackupState::STATE_NEVERRAN;
			} else {
				throw;
			}
		}

		TraceEvent("BS3BCW_DoBackupWaitBackupStatus", randomID)
		    .detail("Status", BackupAgentBase::getStateText(statusValue))
		    .detail("Tag", printable(tag));

		if (statusValue == EBackupState::STATE_COMPLETED) {
			TraceEvent("BS3BCW_DoBackupDiscontinued", randomID).detail("Tag", printable(tag));
			co_return;
		}

		if (statusValue != EBackupState::STATE_NEVERRAN) {
			TraceEvent("BS3BCW_DoBackupAbortBackup2", randomID).detail("Tag", printable(tag));

			try {
				co_await backupAgent->abortBackup(cx, tag.toString());
			} catch (Error& e) {
				TraceEvent("BS3BCW_DoBackupAbortBackupException", randomID).error(e).detail("Tag", printable(tag));
				if (e.code() != error_code_backup_unneeded)
					throw;
			}
		}

		TraceEvent("BS3BCW_DoBackupSubmitBackup", randomID)
		    .detail("Tag", printable(tag))
		    .detail("StopWhenDone", stopDifferentialDelay ? "False" : "True");

		// S3-specific: Use configurable backup URL and snapshot intervals
		std::string backupContainer = backupURL;
		Future<Void> status = statusLoop(cx, tag.toString());

		// Testing v1 (non-partitioned) backup approach
		// This does not require backup workers
		if (expectBulkIncrementalRejection) {
			// --incremental suppresses the snapshot that a bulk mode exists to produce, so submitBackup
			// must refuse the pair outright. A separate tag keeps a wrongly-accepted submit from
			// colliding with the real backup below; the assert fails the test either way.
			Error rejected;
			try {
				co_await backupAgent->submitBackup(cx,
				                                   StringRef(backupContainer),
				                                   {},
				                                   initSnapshotInterval,
				                                   snapshotInterval,
				                                   tag.toString() + "_incrreject",
				                                   backupRanges,
				                                   StopWhenDone{ !stopDifferentialDelay },
				                                   MutationLogType::DEFAULT,
				                                   IncrementalBackupOnly::True,
				                                   encryptionKeyFileName,
				                                   encryptionKeyFileName.present() ? DEFAULT_ENCRYPTION_BLOCK_SIZE : 0,
				                                   snapshotMode);
			} catch (Error& e) {
				if (e.code() == error_code_actor_cancelled) {
					throw;
				}
				rejected = e;
			}
			TraceEvent("BS3BCW_IncrementalBackupRejection", randomID)
			    .error(rejected)
			    .detail("SnapshotMode", snapshotMode)
			    .detail("Accepted", rejected.code() == error_code_success);
			ASSERT(rejected.code() == error_code_backup_error);
		}

		if (expectBulkEncryptionRejection) {
			// Nothing on the SST path encrypts, so submitBackup must refuse a bulkdump under an encryption
			// key rather than produce a backup whose logs are encrypted and whose SSTs are not. The key
			// file has to be real: openContainer starts reading it before the guard is reached, and a
			// missing file raises SevError FailedToOpenEncryptionKeyFile, which would fail the run for an
			// unrelated reason.
			//
			// Only the backup side is probed. The restore side cannot be: restore() rejects a key supplied
			// against an unencrypted backup with restore_error of its own (FileBackupAgent.cpp, "Backup is
			// not encrypted") before submitRestore runs, so an assertion on restore_error would pass
			// without ever reaching the guard. Reaching it needs an encrypted bulkdump backup, which
			// submitBackup now refuses to create.
			std::string probeKeyFile = "simfdb/" + getTestEncryptionFileName();
			co_await BackupContainerFileSystem::createTestEncryptionKeyFile(probeKeyFile);
			Error rejected;
			try {
				co_await backupAgent->submitBackup(cx,
				                                   StringRef(backupContainer),
				                                   {},
				                                   initSnapshotInterval,
				                                   snapshotInterval,
				                                   tag.toString() + "_encreject",
				                                   backupRanges,
				                                   StopWhenDone{ !stopDifferentialDelay },
				                                   MutationLogType::DEFAULT,
				                                   IncrementalBackupOnly::False,
				                                   probeKeyFile,
				                                   DEFAULT_ENCRYPTION_BLOCK_SIZE,
				                                   snapshotMode);
			} catch (Error& e) {
				if (e.code() == error_code_actor_cancelled) {
					throw;
				}
				rejected = e;
			}
			TraceEvent("BS3BCW_EncryptionBackupRejection", randomID)
			    .error(rejected)
			    .detail("SnapshotMode", snapshotMode)
			    .detail("Accepted", rejected.code() == error_code_success);
			ASSERT(rejected.code() == error_code_backup_error);
		}

		try {
			co_await backupAgent->submitBackup(cx,
			                                   StringRef(backupContainer),
			                                   {},
			                                   initSnapshotInterval,
			                                   snapshotInterval,
			                                   tag.toString(),
			                                   backupRanges,
			                                   StopWhenDone{ !stopDifferentialDelay },
			                                   (MutationLogType)mutationLogType,
			                                   IncrementalBackupOnly::False,
			                                   encryptionKeyFileName,
			                                   encryptionKeyFileName.present() ? DEFAULT_ENCRYPTION_BLOCK_SIZE : 0,
			                                   snapshotMode);
		} catch (Error& e) {
			TraceEvent("BS3BCW_DoBackupSubmitBackupException", randomID).error(e).detail("Tag", printable(tag));
			if (e.code() != error_code_backup_unneeded && e.code() != error_code_backup_duplicate)
				throw;
		}

		// A file:// URL gets a unique directory per submit, so only a blobstore URL can be shared.
		if (expectSameLocationRejection && isBlobstoreUrl(backupContainer)) {
			co_await probeSameLocationRejection(backupAgent, cx, tag, backupRanges, randomID);
		}

		submitted.send(Void());

		Future<Void> observabilityCheck = Void();
		if (snapshotMode == 1 || snapshotMode == 2) {
			KeyBackedTag keyBackedTag = makeBackupTag(tag.toString());
			try {
				UidAndAbortedFlagT uidFlag = co_await keyBackedTag.getOrThrow(cx.getReference());
				UID backupUID = uidFlag.first;
				observabilityCheck = verifyBulkDumpObservability(cx, backupUID, tag.toString());
			} catch (Error& e) {
				TraceEvent(SevWarn, "BS3BCW_CouldNotGetBackupUID").error(e);
			}
		}

		Future<Void> retargetCheck = Void();
		if (modifyActiveSnapshotInterval > 0) {
			retargetCheck = verifyActiveIntervalRetarget(cx, backupAgent, tag.toString(), modifyActiveSnapshotInterval);
		}

		// A differential backup only completes once it is discontinued, so end the log copy at the requested time.
		if (stopDifferentialDelay) {
			co_await stopDifferentialFuture;
			// Discontinuing drops the snapshot in flight, so the requested count must already have completed.
			// The bounded wait leaves a backup that never re-arms to fail the count check rather than hang.
			double snapshotDeadline = now() + 1800.0;
			while (g_bulkDumpTaskCompleteCount.load() < minBulkDumpSnapshots && now() < snapshotDeadline) {
				co_await delay(5.0);
			}
			co_await retargetCheck;
			// In mode 2 firstSnapshotEndVersion belongs to the rangefile snapshot, so only mode 1 can compare the two.
			if (snapshotMode == 1 && minBulkDumpSnapshots > 1) {
				co_await verifyRestorablePointKept(cx, tag.toString());
			}
			TraceEvent("BS3BCW_DoBackupStopDifferential", randomID).detail("Tag", printable(tag));
			// A discontinued backup stops at the version its log copy has reached, so let it catch up first.
			co_await validation.waitForBackupToCover(cx, backupAgent, tag.toString());
			try {
				co_await backupAgent->discontinueBackup(cx, tag);
			} catch (Error& e) {
				if (e.code() != error_code_backup_unneeded && e.code() != error_code_backup_duplicate)
					throw;
			}
		}

		TraceEvent("BS3BCW_DoBackupWaitToDiscontinue", randomID)
		    .detail("Tag", printable(tag))
		    .detail("DifferentialAfter", stopDifferentialDelay);

		try {
			co_await backupAgent->waitBackup(cx, tag.toString(), StopWhenDone::True);
		} catch (Error& e) {
			if (e.code() == error_code_backup_unneeded) {
				TraceEvent("BS3BCW_DoBackupWaitToDiscontinueUnneeded", randomID).detail("Tag", printable(tag));
				co_return;
			}
			throw;
		}

		TraceEvent("BS3BCW_DoBackupDiscontinueBackup", randomID).detail("Tag", printable(tag));

		try {
			co_await backupAgent->discontinueBackup(cx, tag);
		} catch (Error& e) {
			if (e.code() == error_code_backup_unneeded) {
				TraceEvent("BS3BCW_DoBackupDiscontinueBackupUnneeded", randomID).detail("Tag", printable(tag));
				co_return;
			}
			throw;
		}

		TraceEvent("BS3BCW_DoBackupWaitForDiscontinued", randomID).detail("Tag", printable(tag));

		try {
			co_await backupAgent->waitBackup(cx, tag.toString(), StopWhenDone::True);
		} catch (Error& e) {
			if (e.code() == error_code_backup_unneeded) {
				TraceEvent("BS3BCW_DoBackupWaitForDiscontinuedUnneeded", randomID).detail("Tag", printable(tag));
				co_return;
			}
			throw;
		}

		TraceEvent("BS3BCW_DoBackupComplete", randomID).detail("Tag", printable(tag));
	}

	Future<Void> _start(Database cx) {
		FileBackupAgent backupAgent;
		PendingValidationClaim validationClaim = validation.takeClaim();
		validation.begin(cx);
		Future<Void> startValidation = delay(validation.validateAfter);
		Future<Void> stopDifferentialBackup = delay(stopDifferentialAfter);

		TraceEvent("BS3BCW_Arguments")
		    .detail("BackupAfter", backupAfter)
		    .detail("RestoreAfter", restoreAfter)
		    .detail("RestoreStartAfterBackupFinished", restoreStartAfterBackupFinished)
		    .detail("AbortAndRestartAfter", abortAndRestartAfter)
		    .detail("DifferentialAfter", stopDifferentialAfter);

		if (!backupRangePrefix.empty()) {
			KeyRange prefixed = prefixRange(backupRangePrefix);
			RangeResult sample =
			    co_await runRYWTransaction(cx, [=](Reference<ReadYourWritesTransaction> tr) -> Future<RangeResult> {
				    tr->setOption(FDBTransactionOptions::LOCK_AWARE);
				    return tr->getRange(prefixed, 1);
			    });
			if (sample.empty()) {
				TraceEvent(SevError, "BS3BCW_BackupRangeHoldsNoData").detail("Range", printable(prefixed));
				throw internal_error();
			}
		}

		// S3-specific: Clean up state on every test restart to prevent restore_invalid_version errors
		// The test harness restarts tests multiple times. Without cleanup, FDB metadata points to
		// backups that no longer exist in MockS3, causing restore_invalid_version when trying to restore.
		// We must:
		// 1. Abort any existing backup (clears FDB metadata)
		// 2. Clear MockS3 storage (removes old backup data)
		// This ensures FDB and S3 are always in sync at the start of each test run.
		if (agentRequest) {
			TraceEvent("BS3BCW_CleanupOnRestart").detail("Tag", printable(backupTag));
			try {
				co_await backupAgent.abortBackup(cx, backupTag.toString());
			} catch (Error& e) {
				if (e.code() != error_code_backup_unneeded)
					throw;
			}
		}

		// Note: Do NOT clear MockS3 storage here! It would wipe out the persisted backup container
		// metadata that was just initialized when the server was registered. The persistence system
		// handles cleanup properly on its own.

		if (agentRequest) {
			Promise<Void> submitted;
			Future<Void> b =
			    doBackup(backupAfter, &backupAgent, cx, backupTag, backupRanges, stopDifferentialAfter, submitted);

			if (abortAndRestartAfter) {
				TraceEvent("BS3BCW_AbortAndRestartAfter").detail("AbortAndRestartAfter", abortAndRestartAfter);
				co_await submitted.getFuture();
				co_await delay(abortAndRestartAfter - backupAfter);
				TraceEvent("BS3BCW_AbortBackup").detail("Tag", printable(backupTag));
				try {
					co_await backupAgent.abortBackup(cx, backupTag.toString());
				} catch (Error& e) {
					if (e.code() != error_code_backup_unneeded)
						throw;
				}
				TraceEvent("BS3BCW_AbortComplete").detail("Tag", printable(backupTag));
				co_await b;
				TraceEvent("BS3BCW_RestartBackup").detail("Tag", printable(backupTag));
				b = doBackup(0,
				             &backupAgent,
				             cx,
				             backupTag,
				             backupRanges,
				             stopDifferentialAfter - abortAndRestartAfter,
				             Promise<Void>());
			}

			if (validation.enabled) {
				co_await b;
				// Validation compares against the live data, so wait until the workloads writing it have finished.
				co_await startValidation;
				KeyBackedTag keyBackedTag = makeBackupTag(backupTag.toString());
				UidAndAbortedFlagT uidFlag = co_await keyBackedTag.getOrThrow(cx.getReference());
				Reference<IBackupContainer> validationContainer =
				    co_await BackupConfig(uidFlag.first).backupContainer().getD(cx.getReference());
				if (validationContainer) {
					co_await waitForRestorable(validationContainer, 150);
					co_await validateAgainstPrefixedRestore(cx,
					                                        &backupAgent,
					                                        validationContainer,
					                                        backupRanges,
					                                        backupTag,
					                                        ValidationTraceOptions{ "BS3BCW_", UID(), false });
				}
				validationClaim.release();
			}

			if (performRestore) {
				// Adaptive timing: Wait for backup to complete, then wait additional time
				// This ensures the backup metadata is written before restore starts
				TraceEvent("BS3BCW_WaitingForBackupCompletion").detail("WaitingForBackup", true);
				co_await b;
				TraceEvent("BS3BCW_BackupCompleted").detail("BackupFinished", true);

				// Wait additional time after backup completes for metadata to be written
				if (restoreStartAfterBackupFinished > 0) {
					TraceEvent("BS3BCW_WaitingAfterBackupComplete")
					    .detail("DelaySeconds", restoreStartAfterBackupFinished);
					co_await delay(restoreStartAfterBackupFinished);
				}

				TraceEvent("BS3BCW_StartingRestore").detail("RestoreStarting", true);

				// Get the backup container to restore from
				KeyBackedTag keyBackedTag = makeBackupTag(backupTag.toString());
				UidAndAbortedFlagT uidFlag = co_await keyBackedTag.getOrThrow(cx.getReference());
				UID logUid = uidFlag.first;
				Reference<IBackupContainer> lastBackupContainer =
				    co_await BackupConfig(logUid).backupContainer().getD(cx.getReference());

				// Wait for backup to become restorable if it's still in progress
				// Increased timeout for complex multi-region configs
				if (lastBackupContainer) {
					co_await waitForRestorable(lastBackupContainer, 150);

					// Other backups' validation restores read the live data this restore is about to overwrite.
					co_await RestoreValidationGate::waitUntilNonePending();

					// Generate a lock UID for the entire clear+restore operation
					UID lockUID = deterministicRandom()->randomUniqueID();

					// Lock the database to prevent other workloads from seeing inconsistent state
					// during clear+restore. This makes workloads like Cycle get database_locked
					// errors (retriable) instead of encountering missing keys.
					co_await lockDatabase(cx, lockUID);

					TraceEvent("BS3BCW_DatabaseLocked")
					    .detail("LockUID", lockUID)
					    .detail("BackupTag", printable(backupTag));

					// BulkLoad validation: compare BulkLoad restore vs traditional restore
					// 1. Traditional restore with addPrefix to system keyspace (\xff\x02/rlog/)
					// 2. Clear normalKeys
					// 3. BulkLoad restore to normalKeys
					// 4. audit_storage validate_restore compares normalKeys vs prefixed data

					// Prefix for validation - restored data goes to system keyspace
					Key validationPrefix = "\xff\x02/rlog/"_sr;
					Key validationPrefixEnd = "\xff\x02/rlog0"_sr;

					if (performValidation) {
						// Step 1: Restore with prefix using TRADITIONAL (rangefile) mode
						TraceEvent("BS3BCW_ValidationStep1_TraditionalRestore")
						    .detail("BackupTag", printable(backupTag))
						    .detail("ValidationPrefix", printable(validationPrefix));

						Standalone<StringRef> validationRestoreTag(backupTag.toString() + "_validate");
						try {
							Version validationVersion =
							    co_await backupAgent.restore(cx,
							                                 cx,
							                                 validationRestoreTag,
							                                 KeyRef(lastBackupContainer->getURL()),
							                                 lastBackupContainer->getProxy(),
							                                 restoreRanges,
							                                 WaitForComplete::True,
							                                 ::invalidVersion,
							                                 Verbose::True,
							                                 validationPrefix, // addPrefix
							                                 Key(), // removePrefix
							                                 LockDB::False, // already locked
							                                 UnlockDB::False, // don't unlock yet
							                                 OnlyApplyMutationLogs::False,
							                                 InconsistentSnapshotOnly::False,
							                                 ::invalidVersion,
							                                 lastBackupContainer->getEncryptionKeyFileName(),
							                                 lockUID,
							                                 true); // useRangeFileRestore = true (traditional mode)

							TraceEvent("BS3BCW_ValidationStep1_Complete")
							    .detail("ValidationVersion", validationVersion)
							    .detail("ValidationPrefix", printable(validationPrefix));
						} catch (Error& e) {
							TraceEvent(SevError, "BS3BCW_ValidationStep1_Failed").error(e);
							throw;
						}
					}

					// Step 2: Clear the backup ranges before restoring (unless skipDirtyRestore is true)
					if (!skipDirtyRestore) {
						TraceEvent("BS3BCW_ClearingNormalKeys");
						co_await runRYWTransaction(cx, [=](Reference<ReadYourWritesTransaction> tr) -> Future<Void> {
							tr->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
							tr->setOption(FDBTransactionOptions::LOCK_AWARE);
							for (auto& kvrange : backupRanges)
								tr->clear(kvrange);
							return Void();
						});
					}

					// The backup has stopped, so this value cannot reach the snapshot or the mutation logs.
					if (!outOfRangeSentinels.empty()) {
						co_await runRYWTransaction(cx, [=](Reference<ReadYourWritesTransaction> tr) -> Future<Void> {
							tr->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
							tr->setOption(FDBTransactionOptions::LOCK_AWARE);
							for (const auto& key : outOfRangeSentinels) {
								tr->set(key, SENTINEL_AFTER_BACKUP);
							}
							return Void();
						});
						TraceEvent("BS3BCW_BumpedOutOfRangeSentinels").detail("Count", outOfRangeSentinels.size());
					}

					// Step 3: Perform the restore (with BulkLoad if configured)
					TraceEvent("BS3BCW_Restore")
					    .detail("LastBackupContainer", lastBackupContainer->getURL())
					    .detail("BackupTag", printable(backupTag))
					    .detail("LockUID", lockUID)
					    .detail("SkipDirtyRestore", skipDirtyRestore);

					Standalone<StringRef> restoreTag(backupTag.toString() + "_restore");
					// Pass lockDB=False since we already locked, unlockDB=True to release when done,
					// and our lockUID so restore uses the same lock for checkDatabaseLock calls
					Version v = ::invalidVersion;
					Error restoreError;
					if (expectBulkIncrementalRejection) {
						// Mirror on the restore side: bulkload ingests the snapshot --incremental skips,
						// so submitRestore must refuse the pair. Runs against the backup just taken, so
						// the container is describable and a throw can only come from the guard.
						Error rejected;
						try {
							co_await backupAgent.restore(cx,
							                             cx,
							                             Standalone<StringRef>(restoreTag.toString() + "_incrreject"),
							                             KeyRef(lastBackupContainer->getURL()),
							                             lastBackupContainer->getProxy(),
							                             restoreRanges,
							                             WaitForComplete::False,
							                             ::invalidVersion,
							                             Verbose::True,
							                             Key(),
							                             Key(),
							                             LockDB::False,
							                             UnlockDB::False,
							                             OnlyApplyMutationLogs::True,
							                             InconsistentSnapshotOnly::False,
							                             ::invalidVersion,
							                             lastBackupContainer->getEncryptionKeyFileName(),
							                             lockUID,
							                             /*useRangeFileRestore=*/false);
						} catch (Error& e) {
							if (e.code() == error_code_actor_cancelled) {
								throw;
							}
							rejected = e;
						}
						TraceEvent("BS3BCW_IncrementalRestoreRejection")
						    .error(rejected)
						    .detail("Accepted", rejected.code() == error_code_success);
						ASSERT(rejected.code() == error_code_restore_error);
					}
					if (expectBulkPrefixRejection) {
						// Unlike the encryption refusal, this one is reachable through the public API:
						// restore() touches neither prefix before submitRestore. The encryption refusal
						// does sit ahead of it and throws the same error, so the probe only means
						// something while the container is unencrypted.
						ASSERT(!lastBackupContainer->getEncryptionKeyFileName().present());
						bool accepted = true;
						Error rejected;
						try {
							co_await backupAgent.restore(cx,
							                             cx,
							                             Standalone<StringRef>(restoreTag.toString() + "_pfxreject"),
							                             KeyRef(lastBackupContainer->getURL()),
							                             lastBackupContainer->getProxy(),
							                             restoreRanges,
							                             WaitForComplete::False,
							                             ::invalidVersion,
							                             Verbose::True,
							                             "prefix_"_sr, // addPrefix
							                             Key(), // removePrefix
							                             LockDB::False,
							                             UnlockDB::False,
							                             OnlyApplyMutationLogs::False,
							                             InconsistentSnapshotOnly::False,
							                             ::invalidVersion,
							                             lastBackupContainer->getEncryptionKeyFileName(),
							                             lockUID,
							                             /*useRangeFileRestore=*/false);
						} catch (Error& e) {
							if (e.code() == error_code_actor_cancelled) {
								throw;
							}
							accepted = false;
							rejected = e;
						}
						TraceEvent("BS3BCW_PrefixRestoreRejection").error(rejected).detail("Accepted", accepted);
						ASSERT(rejected.code() == error_code_restore_error);
					}
					try {
						v = co_await backupAgent.restore(cx,
						                                 cx,
						                                 restoreTag,
						                                 KeyRef(lastBackupContainer->getURL()),
						                                 lastBackupContainer->getProxy(),
						                                 restoreRanges,
						                                 WaitForComplete::True,
						                                 ::invalidVersion,
						                                 Verbose::True,
						                                 Key(),
						                                 Key(),
						                                 LockDB::False,
						                                 UnlockDB::True,
						                                 OnlyApplyMutationLogs::False,
						                                 InconsistentSnapshotOnly::False,
						                                 ::invalidVersion,
						                                 lastBackupContainer->getEncryptionKeyFileName(),
						                                 lockUID,
						                                 useRangeFileRestore);
					} catch (Error& e) {
						if (e.code() == error_code_actor_cancelled || !expectRestoreFailure) {
							throw;
						}
						restoreError = e;
					}

					if (expectRestoreFailure) {
						// A restore that cannot confirm every task was ingested must fail rather than report
						// success; that silent success is the data loss this guard exists to catch. The client
						// sees restore_error because FileBackupAgentImpl::restore turns any non-COMPLETED
						// final state into it, so restore_bulkload_failed reaches only the restore's own
						// lastErrorPerType.
						TraceEvent("BS3BCW_RestoreFailedAsExpected")
						    .error(restoreError)
						    .detail("BackupTag", printable(backupTag));
						ASSERT(restoreError.code() == error_code_restore_error);
						FileBackupAgent::ERestoreState finalState =
						    co_await backupAgent.waitRestore(cx, restoreTag, Verbose::False);
						ASSERT(finalState == FileBackupAgent::ERestoreState::ABORTED);

						// The tag's aborted flag is what drops the restore's queued tasks. Without it the task
						// bucket keeps re-running the failed bulkload task, resubmitting the job.
						Optional<UidAndAbortedFlagT> tagState = co_await runRYWTransaction(
						    cx, [=](Reference<ReadYourWritesTransaction> tr) -> Future<Optional<UidAndAbortedFlagT>> {
							    tr->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
							    tr->setOption(FDBTransactionOptions::LOCK_AWARE);
							    return makeRestoreTag(restoreTag.toString()).get(tr);
						    });
						TraceEvent("BS3BCW_TagStateAfterFailedRestore")
						    .detail("TagPresent", tagState.present())
						    .detail("Aborted", tagState.present() ? tagState.get().second : false);
						ASSERT(tagState.present() && tagState.get().second);

						// The failure must leave the database usable. ABORTED puts the restore outside
						// isRunnable(), so abortRestore() returns before its own unlockDatabase() and the abort
						// path has to release the lock itself. Assert on the lock key: unlockDatabase() returns
						// silently when the key is already absent, so calling it would prove nothing.
						Transaction lockTr(cx);
						while (true) {
							Error lockErr;
							try {
								lockTr.setOption(FDBTransactionOptions::READ_SYSTEM_KEYS);
								lockTr.setOption(FDBTransactionOptions::READ_LOCK_AWARE);
								Optional<Value> lockVal = co_await lockTr.get(databaseLockedKey);
								TraceEvent("BS3BCW_LockStateAfterFailedRestore").detail("Locked", lockVal.present());
								ASSERT(!lockVal.present());
								break;
							} catch (Error& e) {
								lockErr = e;
							}
							co_await lockTr.onError(lockErr);
						}
						co_return;
					}

					TraceEvent("BS3BCW_RestoreComplete")
					    .detail("BackupTag", printable(backupTag))
					    .detail("RestoreVersion", v);

					// ASSERT: When useRangeFileRestore=false, BulkLoad MUST have been used
					if (!useRangeFileRestore) {
						int bulkLoadCount = g_bulkLoadRestoreTaskCompleteCount.load();
						TraceEvent("BS3BCW_AssertBulkLoadUsed")
						    .detail("UseRangeFileRestore", useRangeFileRestore)
						    .detail("BulkLoadRestoreTaskCompleteCount", bulkLoadCount);
						// FAIL if BulkLoad didn't run
						ASSERT(bulkLoadCount > 0);
					}

					// A restore confined to the backup ranges cannot have touched these keys.
					if (!outOfRangeSentinels.empty()) {
						co_await runRYWTransaction(cx, [=](Reference<ReadYourWritesTransaction> tr) -> Future<Void> {
							tr->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
							tr->setOption(FDBTransactionOptions::LOCK_AWARE);
							return checkOutOfRangeSentinels(tr, outOfRangeSentinels);
						});
					}

					// Step 4: Run audit to compare BulkLoad-restored vs traditional-restored
					if (performValidation) {
						TraceEvent("BS3BCW_ValidationStep4_AuditStarting")
						    .detail("Comparing", "BulkLoad-restored (normalKeys) vs traditional-restored (prefix)");

						AuditWaitOptions auditOptions;
						auditOptions.traceContext = "BS3BCW_ValidationStep4";
						AuditStorageState auditState = co_await auditStorageAndWait(
						    cx, normalKeys, AuditType::ValidateRestore, KeyValueStoreType::END, auditOptions);
						UID auditId = auditState.id;
						if (auditState.getPhase() != AuditPhase::Complete) {
							TraceEvent(SevError, "BS3BCW_ValidationAuditFailed")
							    .detail("AuditID", auditId)
							    .detail("Phase", static_cast<int>(auditState.getPhase()))
							    .detail("Error", auditState.error)
							    .detail("Meaning",
							            "BulkLoad restore produced different data than traditional restore!");
							throw audit_storage_failed();
						}

						TraceEvent("BS3BCW_ValidationAuditComplete")
						    .detail("AuditID", auditId)
						    .detail("Result", "BulkLoad produces identical results to traditional restore");

						// Step 5: Clean up validation data from system keyspace
						co_await runRYWTransaction(cx, [=](Reference<ReadYourWritesTransaction> tr) -> Future<Void> {
							tr->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
							tr->setOption(FDBTransactionOptions::LOCK_AWARE);
							tr->clear(KeyRangeRef(validationPrefix, validationPrefixEnd));
							return Void();
						});

						TraceEvent("BS3BCW_ValidationComplete")
						    .detail("BackupTag", printable(backupTag))
						    .detail("AuditID", auditId);
					}
				}
			}

			// ASSERT: Verify BulkDump was used when snapshotMode=1 (BULKDUMP) or 2 (BOTH)
			if (snapshotMode == 1 || snapshotMode == 2) {
				int bulkDumpCount = g_bulkDumpTaskCompleteCount.load();
				TraceEvent("BS3BCW_AssertBulkDumpUsed")
				    .detail("SnapshotMode", snapshotMode)
				    .detail("BulkDumpTaskCompleteCount", bulkDumpCount);
				// FAIL if BulkDump didn't run
				ASSERT(bulkDumpCount > 0);
				if (bulkDumpCount < minBulkDumpSnapshots) {
					TraceEvent(SevError, "BS3BCW_TooFewBulkDumpSnapshots")
					    .detail("Completed", bulkDumpCount)
					    .detail("Expected", minBulkDumpSnapshots);
				}
			}

			co_await b;
		}
	}
};

int BackupS3BlobCorrectnessWorkload::backupAgentRequests = 0;

WorkloadFactory<BackupS3BlobCorrectnessWorkload> BackupS3BlobCorrectnessWorkloadFactory;
