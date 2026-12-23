/*
 * ValidateRestoreAudit.h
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

#ifndef FDBSERVER_VALIDATE_RESTORE_AUDIT_H
#define FDBSERVER_VALIDATE_RESTORE_AUDIT_H

#include <algorithm>

#include "fdbclient/Audit.h"
#include "fdbclient/AuditUtils.actor.h"
#include "fdbclient/BackupAgent.actor.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/ManagementAPI.actor.h"
#include "fdbclient/ReadYourWrites.h"
#include "fdbclient/RunRYWTransaction.actor.h"
#include "fdbserver/workloads/workloads.actor.h"
#include "fdbserver/workloads/BackupSteps.h"
#include "flow/flow.h"

inline constexpr double validateRestoreAuditRetrySeconds = 600.0;

// How auditStorageAndWait polls and bounds an audit. (The product has this in ManagementAPI from 8.0 on; release-7.4
// only has auditStorage, which triggers an audit and returns its id, so the wait lives here.)
struct AuditWaitOptions {
	double pollIntervalSeconds = 2.0;
	// Bound on the time from the audit being scheduled to it finishing.
	double maxWaitSeconds = 300.0;
	// Triggering the audit is retried this many times when the cluster controller is changing or the data distributor
	// cannot start it.
	int maxScheduleAttempts = 5;
	// Bound on one round trip (triggering the audit, reading audit state) so a recovering cluster is noticed.
	double roundTripTimeoutSeconds = 60.0;
	// Names the caller in the traces, so concurrent waits can be told apart.
	std::string traceContext;
};

inline bool isTransientAuditTriggerError(const Error& e) {
	switch (e.code()) {
	case error_code_timed_out:
	case error_code_audit_storage_failed:
	case error_code_broken_promise:
	case error_code_request_maybe_delivered:
		return true;
	default:
		return false;
	}
}

inline bool isTransientAuditStateReadError(const Error& e) {
	switch (e.code()) {
	case error_code_grv_proxy_memory_limit_exceeded:
	case error_code_commit_proxy_memory_limit_exceeded:
	case error_code_transaction_too_old:
	case error_code_future_version:
	case error_code_tag_throttled:
	case error_code_batch_transaction_throttled:
	case error_code_database_locked:
	case error_code_timed_out:
		return true;
	default:
		return false;
	}
}

// Starts an audit on `range` of the given type and waits for it to finish. Returns the final state, whose phase is
// Complete, Error (the audit reported a problem) or Failed (the data distributor gave up without a verdict). Throws
// timed_out if the audit cannot be triggered within options.maxScheduleAttempts attempts, or does not finish within
// options.maxWaitSeconds of being scheduled.
inline Future<AuditStorageState> auditStorageAndWait(Database cx,
                                                     KeyRange range,
                                                     AuditType type,
                                                     KeyValueStoreType engineType = KeyValueStoreType::END,
                                                     AuditWaitOptions options = AuditWaitOptions()) {
	UID auditId;
	for (int attempt = 1;; ++attempt) {
		Error err;
		try {
			UID id = co_await timeoutError(
			    auditStorage(cx->getConnectionRecord(), range, type, engineType, options.roundTripTimeoutSeconds),
			    options.roundTripTimeoutSeconds);
			auditId = id;
			break;
		} catch (Error& e) {
			err = e;
		}
		if (!isTransientAuditTriggerError(err) || attempt >= options.maxScheduleAttempts) {
			throw err;
		}
		TraceEvent(SevWarn, "AuditStorageAndWaitTriggerRetry")
		    .error(err)
		    .detail("Context", options.traceContext)
		    .detail("AuditType", type)
		    .detail("Range", range)
		    .detail("Attempt", attempt);
		co_await delay(std::min(10.0, 2.0 * attempt));
	}

	const double startTime = now();
	double lastReportTime = startTime;
	TraceEvent("AuditStorageAndWaitScheduled")
	    .detail("Context", options.traceContext)
	    .detail("AuditType", type)
	    .detail("AuditID", auditId)
	    .detail("Range", range);
	while (true) {
		co_await delay(options.pollIntervalSeconds);
		if (now() - startTime > options.maxWaitSeconds) {
			TraceEvent(SevError, "AuditStorageAndWaitTimeout")
			    .detail("Context", options.traceContext)
			    .detail("AuditType", type)
			    .detail("AuditID", auditId)
			    .detail("Range", range);
			throw timed_out();
		}

		std::vector<AuditStorageState> states;
		Error err;
		try {
			std::vector<AuditStorageState> result =
			    co_await timeoutError(getAuditStates(cx, type, /*newFirst=*/true), options.roundTripTimeoutSeconds);
			states = result;
		} catch (Error& e) {
			err = e;
		}
		if (err.isValid()) {
			if (!isTransientAuditStateReadError(err)) {
				throw err;
			}
			continue;
		}
		bool found = false;
		for (const auto& state : states) {
			if (state.id == auditId) {
				found = true;
				if (state.getPhase() != AuditPhase::Running) {
					co_return state;
				}
			}
		}
		if (now() - lastReportTime >= 10.0) {
			TraceEvent("AuditStorageAndWaitProgress")
			    .detail("Context", options.traceContext)
			    .detail("AuditType", type)
			    .detail("AuditID", auditId)
			    .detail("AuditFound", found)
			    .detail("ElapsedTime", now() - startTime);
			lastReportTime = now();
		}
	}
}

// Runs an audit_storage ValidateRestore audit over `range` and waits for it to complete. The audit compares `range`
// of the live database with its copy under validateRestoreLogKeys.begin, as written by a restore with that add-prefix,
// at a single version, so both sides must be quiescent. Throws audit_storage_failed if the audit finds a difference
// (phase Error), and timed_out if it does not finish in time. An audit that fails without a verdict (phase Failed:
// the data distributor gave up reaching storage servers during recoveries or failures) is run again until
// `retryBudgetSeconds` have passed. `completedState`, when set, receives the state of the audit that completed.
inline Future<Void> runValidateRestoreAudit(Database cx,
                                            KeyRange range,
                                            AuditWaitOptions options = AuditWaitOptions(),
                                            double retryBudgetSeconds = validateRestoreAuditRetrySeconds,
                                            AuditStorageState* completedState = nullptr) {
	double firstAttemptTime = now();
	if (options.traceContext.empty()) {
		options.traceContext = "ValidateRestoreAudit";
	}
	for (int attempt = 1;; ++attempt) {
		AuditStorageState state =
		    co_await auditStorageAndWait(cx, range, AuditType::ValidateRestore, KeyValueStoreType::END, options);
		if (state.getPhase() == AuditPhase::Complete) {
			if (completedState) {
				*completedState = state;
			}
			co_return;
		}
		if (state.getPhase() == AuditPhase::Failed && now() - firstAttemptTime < retryBudgetSeconds) {
			TraceEvent(SevWarn, "ValidateRestoreAuditRetry")
			    .detail("AuditID", state.id)
			    .detail("Range", range)
			    .detail("Attempt", attempt);
			co_await delay(std::min(10.0, 2.0 * attempt));
			continue;
		}
		TraceEvent(SevError, "ValidateRestoreAuditFailed")
		    .detail("AuditID", state.id)
		    .detail("Range", range)
		    .detail("Phase", static_cast<int>(state.getPhase()))
		    .detail("Error", state.error);
		throw audit_storage_failed();
	}
}

// Process-wide coordination of validation restores. They share one destination prefix, so they run one at a time, and
// the in-place restore (which overwrites the live data they compare against) waits for all of them. All instances of
// a test run in the same tester, so the state is shared by every workload using it.
struct RestoreValidationGate {
	static inline FlowLock lock{ 1 };
	static inline Reference<AsyncVar<int>> pending = makeReference<AsyncVar<int>>(0);

	// Waits until no validation is pending.
	static Future<Void> waitUntilNonePending() {
		while (pending->get() > 0) {
			co_await pending->onChange();
		}
	}
};

// Clears the validation prefix, the destination of validation restores.
inline Future<Void> clearValidationRestoreData(Database cx) {
	return runRYWTransaction(cx, [](Reference<ReadYourWritesTransaction> tr) -> Future<Void> {
		tr->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
		tr->setOption(FDBTransactionOptions::LOCK_AWARE);
		tr->clear(validateRestoreLogKeys);
		return Void();
	});
}

#endif
