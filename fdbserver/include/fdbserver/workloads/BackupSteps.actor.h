/*
 * BackupSteps.actor.h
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

#pragma once

// When actually compiled (NO_INTELLISENSE), include the generated
// version of this file.  In intellisense use the source version.
#if defined(NO_INTELLISENSE) && !defined(FDBSERVER_BACKUP_STEPS_ACTOR_G_H)
#define FDBSERVER_BACKUP_STEPS_ACTOR_G_H
#include "fdbserver/workloads/BackupSteps.actor.g.h"
#elif !defined(FDBSERVER_BACKUP_STEPS_ACTOR_H)
#define FDBSERVER_BACKUP_STEPS_ACTOR_H

#include "fdbclient/BackupAgent.actor.h"
#include "fdbclient/BackupContainer.h"
#include "fdbclient/FDBTypes.h"
#include "fdbserver/workloads/workloads.actor.h"
#include "flow/actorcompiler.h" // This must be the last #include.

// Steps shared by the workloads that act on an existing backup, taking explicit parameters.
namespace BackupSteps {

// Discontinues the backup `tag`, tolerating one that no longer needs it.
ACTOR static Future<Void> discontinueBackup(Database cx, FileBackupAgent* agent, Key tag) {
	try {
		TraceEvent("DiscontinuingBackup").log();
		wait(agent->discontinueBackup(cx, tag));
	} catch (Error& e) {
		TraceEvent("ErrorDiscontinuingBackup").error(e);
		if (e.code() != error_code_backup_unneeded) {
			throw;
		}
	}
	return Void();
}

// Which backup system a step drives. Only the file backup agent (v1) is implemented.
enum class BackupVersion { V1 };

// What a restore needs, with named fields instead of the 17 positional arguments of FileBackupAgent::restore.
struct RestoreSpec {
	Key tag;
	Reference<IBackupContainer> container;
	Standalone<VectorRef<KeyRangeRef>> ranges;
	Key addPrefix;
	Key removePrefix;
	// Restoring in place locks the database for the restore and unlocks it afterwards.
	LockDB lockDB{ false };
	Version targetVersion = ::invalidVersion;
	Optional<std::string> encryptionKeyFileName;
};

// Restores `spec` and returns the version restored to.
ACTOR static Future<Version> restoreBackup(Database cx,
                                           FileBackupAgent* agent,
                                           BackupVersion version,
                                           RestoreSpec spec) {
	ASSERT(version == BackupVersion::V1);
	Version restored = wait(agent->restore(cx,
	                                       cx,
	                                       spec.tag,
	                                       Key(spec.container->getURL()),
	                                       spec.container->getProxy(),
	                                       spec.ranges,
	                                       WaitForComplete::True,
	                                       spec.targetVersion,
	                                       Verbose::True,
	                                       spec.addPrefix,
	                                       spec.removePrefix,
	                                       spec.lockDB,
	                                       UnlockDB(spec.lockDB),
	                                       OnlyApplyMutationLogs::False,
	                                       InconsistentSnapshotOnly::False,
	                                       ::invalidVersion,
	                                       spec.encryptionKeyFileName));
	return restored;
}

// What starting a backup needs.
struct SubmitSpec {
	Key backupDir;
	Key tag;
	Standalone<VectorRef<KeyRangeRef>> ranges;
	int initSnapshotInterval = 0;
	int snapshotInterval = 1e8;
	StopWhenDone stopWhenDone{ true };
	MutationLogType mutationLogType = MutationLogType::DEFAULT;
	IncrementalBackupOnly incremental{ false };
	Optional<std::string> encryptionKeyFileName;
};

ACTOR static Future<Void> submitBackup(Database cx, FileBackupAgent* agent, BackupVersion version, SubmitSpec spec) {
	ASSERT(version == BackupVersion::V1);
	wait(agent->submitBackup(cx,
	                         spec.backupDir,
	                         {},
	                         spec.initSnapshotInterval,
	                         spec.snapshotInterval,
	                         spec.tag.toString(),
	                         spec.ranges,
	                         /*encryptionEnabled=*/true,
	                         spec.stopWhenDone,
	                         spec.mutationLogType,
	                         spec.incremental,
	                         spec.encryptionKeyFileName,
	                         spec.encryptionKeyFileName.present() ? DEFAULT_ENCRYPTION_BLOCK_SIZE : 0));
	return Void();
}

// Discontinues the backup `tag` and waits until it is COMPLETED, so that no backup work is left on the cluster.
ACTOR static Future<Void> stopBackup(Database cx, FileBackupAgent* agent, Key tag) {
	wait(discontinueBackup(cx, agent, tag));
	wait(success(agent->waitBackup(cx, tag.toString(), StopWhenDone::True)));
	return Void();
}

} // namespace BackupSteps

#include "flow/unactorcompiler.h"
#endif
