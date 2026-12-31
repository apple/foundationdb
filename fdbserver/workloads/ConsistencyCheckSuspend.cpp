/*
 * ConsistencyCheckSuspend.cpp
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2026 Apple Inc. and the FoundationDB project authors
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

#include "fdbclient/ReadYourWrites.h"
#include "fdbclient/SystemData.h"
#include "fdbserver/tester/workloads.h"

// Suspends and then resumes a concurrently running ConsistencyCheck workload, whose settings monitor must keep working
// after each change of the key.
struct ConsistencyCheckSuspendWorkload : TestWorkload {
	static constexpr auto NAME = "ConsistencyCheckSuspend";

	double suspendDuration;

	explicit ConsistencyCheckSuspendWorkload(WorkloadContext const& wcx) : TestWorkload(wcx) {
		suspendDuration = getOption(options, "suspendDuration"_sr, 10.0);
	}

	Future<Void> setup(Database const& cx) override { return clientId == 0 ? setSuspended(cx, true) : Void(); }

	Future<Void> start(Database const& cx) override { return clientId == 0 ? resume(cx) : Void(); }

	Future<bool> check(Database const& cx) override { return true; }

	void getMetrics(std::vector<PerfMetric>& m) override {}

	Future<Void> resume(Database cx) {
		co_await delay(suspendDuration);
		co_await setSuspended(cx, false);
	}

	Future<Void> setSuspended(Database cx, bool suspended) {
		ReadYourWritesTransaction tr(cx);
		while (true) {
			Error err;
			try {
				tr.setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
				tr.set(fdbShouldConsistencyCheckBeSuspended, BinaryWriter::toValue(suspended, Unversioned()));
				co_await tr.commit();
				TraceEvent("ConsistencyCheckSuspendSet").detail("Suspended", suspended);
				co_return;
			} catch (Error& e) {
				err = e;
			}
			co_await tr.onError(err);
		}
	}
};

WorkloadFactory<ConsistencyCheckSuspendWorkload> ConsistencyCheckSuspendWorkloadFactory;
