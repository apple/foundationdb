/*
 * BackupSteps.h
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

#ifndef FDBSERVER_BACKUP_STEPS_H
#define FDBSERVER_BACKUP_STEPS_H

#include <algorithm>
#include <string>
#include <vector>

#include "fdbclient/BackupAgent.actor.h"
#include "fdbclient/BackupContainer.h"
#include "fdbclient/FDBTypes.h"
#include "fdbclient/KeyBackedTypes.actor.h"
#include "fdbclient/ReadYourWrites.h"
#include "fdbclient/RunRYWTransaction.actor.h"
#include "fdbclient/SystemData.h"
#include "fdbserver/workloads/workloads.actor.h"

// Steps shared by the workloads that act on an existing backup, taking explicit parameters.
namespace BackupSteps {

// Which backup system a step drives:
//   v1: mutation logs written by the backup agents.
//   v2: partitioned mutation logs written by backup workers; snapshots and restore as in v1.
enum class BackupVersion { V1, V2 };

inline BackupVersion parseBackupVersion(StringRef name) {
	if (name == "v1"_sr) {
		return BackupVersion::V1;
	}
	if (name == "v2"_sr) {
		return BackupVersion::V2;
	}
	TraceEvent(SevWarnAlways, "BackupVersionNotSupported")
	    .detail("Version", name)
	    .detail("Reason",
	            name == "v3"_sr ? "range-partitioned mutation logs cannot be restored yet" : "unknown version");
	throw unsupported_operation();
}

inline MutationLogType mutationLogTypeOf(BackupVersion version) {
	switch (version) {
	case BackupVersion::V1:
		return MutationLogType::DEFAULT;
	case BackupVersion::V2:
		return MutationLogType::PARTITIONED_LOG;
	}
	UNREACHABLE();
}

// Clears `ranges`, user and system keys alike.
inline Future<Void> clearRanges(Database cx, Standalone<VectorRef<KeyRangeRef>> ranges) {
	Transaction tr(cx);
	while (true) {
		Error err;
		try {
			tr.setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
			for (auto const& r : ranges) {
				tr.clear(r);
			}
			co_await tr.commit();
			co_return;
		} catch (Error& e) {
			err = e;
		}
		co_await tr.onError(err);
	}
}

// The versions a backup can be restored to, from its first restorable version to its last.
struct RestorableWindow {
	Version begin;
	Version end;
};

inline Optional<RestorableWindow> restorableWindow(BackupDescription const& desc) {
	if (!desc.minRestorableVersion.present() || !desc.maxRestorableVersion.present()) {
		return Optional<RestorableWindow>();
	}
	return RestorableWindow{ desc.minRestorableVersion.get(), desc.maxRestorableVersion.get() };
}

// The versions inside both windows; empty (begin > end) while they do not overlap.
inline RestorableWindow commonWindow(RestorableWindow const& a, RestorableWindow const& b) {
	return RestorableWindow{ std::max(a.begin, b.begin), std::min(a.end, b.end) };
}

// The version to restore to: `target`, or the given fraction of `window` (0 is its start, 1 its end) when `fraction` is
// set, or invalidVersion for the latest restorable one. A version outside the window is traced as
// <eventPrefix>TargetVersionOutsideWindow and fails with restore_error, before anything is cleared.
inline Version resolveTargetVersion(RestorableWindow const& window,
                                    Version target,
                                    Optional<double> fraction,
                                    std::string eventPrefix) {
	if (fraction.present()) {
		target = window.begin + static_cast<Version>(fraction.get() * double(window.end - window.begin));
	}
	if (target != ::invalidVersion && (target < window.begin || target > window.end)) {
		TraceEvent(SevWarnAlways, (eventPrefix + "TargetVersionOutsideWindow").c_str())
		    .detail("TargetVersion", target)
		    .detail("WindowBegin", window.begin)
		    .detail("WindowEnd", window.end);
		throw restore_error();
	}
	return target;
}

inline Reference<IBackupContainer> openContainerAt(std::string const& url,
                                                   Optional<std::string> const& encryptionKeyFileName) {
	return IBackupContainer::openContainer(
	    url, {}, encryptionKeyFileName, encryptionKeyFileName.present() ? DEFAULT_ENCRYPTION_BLOCK_SIZE : 0);
}

// The URL of the container of an existing backup, if there is one. `url` is the URL of a backup container, or of a
// directory of containers (a backup makes one named `backup-<time>` inside the directory it is given), from which the
// one whose name sorts last is chosen; a directory without one has no backup yet. A directory is not probed by opening
// it as a container: that creates the container's directories inside it. Only a file directory can be listed; a blob
// store URL with a path is taken as the container itself.
inline Future<Optional<std::string>> findContainerUrl(std::string url) {
	std::vector<std::string> inDirectory;
	Error listError;
	try {
		inDirectory = co_await IBackupContainer::listContainers(url, {});
	} catch (Error& e) {
		listError = e;
	}
	if (listError.code() == error_code_backup_invalid_url) {
		co_return url;
	}
	if (listError.code() != invalid_error_code) {
		throw listError;
	}
	std::vector<std::string> backups;
	for (auto const& candidate : inDirectory) {
		std::string path = candidate.substr(0, candidate.find('?'));
		while (!path.empty() && path.back() == '/') {
			path.pop_back();
		}
		if (path.substr(path.find_last_of('/') + 1).starts_with("backup-")) {
			backups.push_back(candidate);
		}
	}
	if (backups.empty()) {
		co_return Optional<std::string>();
	}
	co_return *std::max_element(backups.begin(), backups.end());
}

// The encryption key file of the simulation tests, if it exists: only then are the backups encrypted.
inline Optional<std::string> testEncryptionKeyFile() {
	std::string keyFileName = "simfdb/" + getTestEncryptionFileName();
	return fileExists(keyFileName) ? Optional<std::string>(keyFileName) : Optional<std::string>();
}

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

// A restore of `ranges` (as the backup has them) from `container` under `addPrefix`, to `targetVersion` (the latest
// restorable one when invalid).
inline RestoreSpec prefixedRestoreSpec(Reference<IBackupContainer> container,
                                       Key tag,
                                       Standalone<VectorRef<KeyRangeRef>> ranges,
                                       Key addPrefix,
                                       Optional<std::string> encryptionKeyFileName,
                                       Version targetVersion = ::invalidVersion) {
	RestoreSpec spec;
	spec.tag = tag;
	spec.container = container;
	spec.ranges = ranges;
	spec.addPrefix = addPrefix;
	spec.targetVersion = targetVersion;
	spec.encryptionKeyFileName = encryptionKeyFileName;
	return spec;
}

// Restores `spec` and returns the version restored to.
inline Future<Version> restoreBackup(Database cx, FileBackupAgent* agent, BackupVersion version, RestoreSpec spec) {
	co_return co_await agent->restore(cx,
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
	                                  spec.encryptionKeyFileName);
}

inline Future<Optional<Key>> firstKeyInTx(Reference<ReadYourWritesTransaction> tr, KeyRange range) {
	tr->setOption(FDBTransactionOptions::READ_SYSTEM_KEYS);
	tr->setOption(FDBTransactionOptions::LOCK_AWARE);
	RangeResult first = co_await tr->getRange(range, 1);
	co_return first.empty() ? Optional<Key>() : Optional<Key>(first[0].key);
}

// The first key in `range`, if any. It reads system keys and is lock-aware, so it works for the validation prefix and
// while the database is locked.
inline Future<Optional<Key>> firstKeyIn(Database cx, KeyRange range) {
	return runRYWTransaction(cx, [=](Reference<ReadYourWritesTransaction> tr) { return firstKeyInTx(tr, range); });
}

// The number of mutation-log registrations, of any backup or DR, that cover part of `ranges`. A write to a range that
// is registered is copied into the log keyspace by the commit proxies.
inline Future<int> countLogRangesOverlappingTx(Reference<ReadYourWritesTransaction> tr,
                                               Standalone<VectorRef<KeyRangeRef>> ranges) {
	tr->setOption(FDBTransactionOptions::READ_SYSTEM_KEYS);
	tr->setOption(FDBTransactionOptions::LOCK_AWARE);
	RangeResult registered = co_await tr->getRange(logRangesRange, CLIENT_KNOBS->TOO_MANY);
	int overlapping = 0;
	for (auto const& kv : registered) {
		KeyRef begin = logRangesDecodeKey(kv.key);
		Key end = logRangesDecodeValue(kv.value);
		for (auto const& r : ranges) {
			if (begin < r.end && r.begin < end) {
				++overlapping;
				break;
			}
		}
	}
	co_return overlapping;
}

inline Future<int> countLogRangesOverlapping(Database cx, Standalone<VectorRef<KeyRangeRef>> ranges) {
	return runRYWTransaction(
	    cx, [=](Reference<ReadYourWritesTransaction> tr) { return countLogRangesOverlappingTx(tr, ranges); });
}

inline std::string describeRange(KeyRangeRef const& r) {
	return printable(r.begin) + ":" + printable(r.end);
}

// What to do when a mutation-log registration of any backup or DR covers part of the ranges about to be restored into:
// its log would copy the restore's writes.
enum class OnLoggedRanges { Ignore, Warn, Fail };

// Clears `ranges` and checks that they are empty and, unless `onLogged` is Ignore, that no backup logs them. The ranges
// must be quiescent: a write between the clear and the check fails with restore_error (event
// <eventPrefix>RangeNotCleared); logged ranges are traced as <eventPrefix>LoggingActive and fail with backup_error when
// `onLogged` is Fail.
inline Future<Void> prepareEmptyRanges(Database cx,
                                       Standalone<VectorRef<KeyRangeRef>> ranges,
                                       std::string eventPrefix,
                                       OnLoggedRanges onLogged) {
	if (onLogged != OnLoggedRanges::Ignore) {
		int logging = co_await countLogRangesOverlapping(cx, ranges);
		if (logging > 0) {
			TraceEvent(onLogged == OnLoggedRanges::Fail ? SevWarnAlways : SevWarn,
			           (eventPrefix + "LoggingActive").c_str())
			    .detail("Registrations", logging);
			if (onLogged == OnLoggedRanges::Fail) {
				throw backup_error();
			}
		}
	}
	co_await clearRanges(cx, ranges);
	for (auto const& r : ranges) {
		Optional<Key> first = co_await firstKeyIn(cx, r);
		if (first.present()) {
			TraceEvent(SevWarnAlways, (eventPrefix + "RangeNotCleared").c_str())
			    .detail("Range", describeRange(r))
			    .detail("FirstKey", first.get());
			throw restore_error();
		}
	}
}

} // namespace BackupSteps

#endif
