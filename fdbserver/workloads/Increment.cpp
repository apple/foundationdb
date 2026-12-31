/*
 * Increment.cpp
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

#include "fdbclient/NativeAPI.h"
#include "fdbserver/core/TesterInterface.h"
#include "fdbserver/tester/workloads.h"
#include "BulkSetup.h"

struct Increment : TestWorkload {
	static constexpr auto NAME = "Increment";
	int actorCount, nodeCount;
	double testDuration, transactionsPerSecond, minExpectedTransactionsPerSecond;

	std::vector<Future<Void>> clients;
	PerfIntCounter transactions, retries, tooOldRetries, commitFailedRetries;
	PerfDoubleCounter totalLatency;

	explicit Increment(WorkloadContext const& wcx)
	  : TestWorkload(wcx), transactions("Transactions"), retries("Retries"), tooOldRetries("Retries.too_old"),
	    commitFailedRetries("Retries.commit_failed"), totalLatency("Latency") {
		testDuration = getOption(options, "testDuration"_sr, 10.0);
		transactionsPerSecond = getOption(options, "transactionsPerSecond"_sr, 5000.0);
		actorCount = getOption(options, "actorsPerClient"_sr, transactionsPerSecond / 5);
		nodeCount = getOption(options, "nodeCount"_sr, transactionsPerSecond * clientCount);
		minExpectedTransactionsPerSecond = transactionsPerSecond * getOption(options, "expectedRate"_sr, 0.7);
	}

	Future<Void> setup(Database const& cx) override { return Void(); }
	Future<Void> start(Database const& cx) override {
		for (int c = 0; c < actorCount; c++)
			clients.push_back(
			    timeout(incrementClient(cx->clone(), actorCount / transactionsPerSecond), testDuration, Void()));
		return delay(testDuration);
	}
	Future<bool> check(Database const& cx) override {
		int errors = 0;
		for (int c = 0; c < clients.size(); c++)
			errors += clients[c].isError();
		if (errors)
			TraceEvent(SevError, "TestFailure").detail("Reason", "There were client errors.");
		clients.clear();
		return incrementCheck(cx->clone(), !errors);
	}
	void getMetrics(std::vector<PerfMetric>& m) override {
		m.push_back(transactions.getMetric());
		m.push_back(retries.getMetric());
		m.push_back(tooOldRetries.getMetric());
		m.push_back(commitFailedRetries.getMetric());
		m.emplace_back("Avg Latency (ms)", 1000 * totalLatency.getValue() / transactions.getValue(), Averaged::True);
		m.emplace_back("Read rows/simsec (approx)", transactions.getValue() * 3 / testDuration, Averaged::False);
		m.emplace_back("Write rows/simsec (approx)", transactions.getValue() * 4 / testDuration, Averaged::False);
	}

	static Key intToTestKey(int i) { return StringRef(format("%016d", i)); }

	Future<Void> incrementClient(Database cx, double delay) {
		double lastTime = now();
		try {
			while (true) {
				co_await poisson(&lastTime, delay);

				double tstart = now();
				Transaction tr(cx);
				while (true) {
					Error err;
					try {
						tr.atomicOp(intToTestKey(deterministicRandom()->randomInt(0, nodeCount / 2)),
						            "\x01"_sr,
						            MutationRef::AddValue);
						tr.atomicOp(intToTestKey(deterministicRandom()->randomInt(nodeCount / 2, nodeCount)),
						            "\x01"_sr,
						            MutationRef::AddValue);
						co_await tr.commit();
						break;
					} catch (Error& e) {
						err = e;
					}
					if (err.code() == error_code_transaction_too_old)
						++tooOldRetries;
					else if (err.code() == error_code_not_committed)
						++commitFailedRetries;
					co_await tr.onError(err);
					++retries;
				}
				++transactions;
				totalLatency += now() - tstart;
			}
		} catch (Error& e) {
			TraceEvent(SevError, "IncrementClient").error(e);
			throw;
		}
	}
	bool incrementCheckData(const VectorRef<KeyValueRef>& data, Version v) {
		CODE_PROBE(transactions.getValue(), "incrementCheckData transaction has value");
		if (transactions.getValue() && data.empty()) {
			TraceEvent(SevError, "TestFailure")
			    .detail("Reason", "No successful increments")
			    .detail("Before", nodeCount)
			    .detail("After", data.size())
			    .detail("Version", v);
			return false;
		}
		int firstSum = 0;
		int secondSum = 0;
		for (auto it : data) {
			ASSERT(it.value.size() <= sizeof(uint64_t));
			uint64_t intValue = 0;
			memcpy(&intValue, it.value.begin(), it.value.size());
			if (it.key < intToTestKey(nodeCount / 2)) {
				firstSum += intValue;
			} else {
				secondSum += intValue;
			}
		}
		if (firstSum != secondSum) {
			TraceEvent(SevError, "TestFailure")
			    .detail("Reason", "Bad increments")
			    .detail("A", firstSum)
			    .detail("B", secondSum);
			return false;
		}
		return true;
	}
	Future<bool> incrementCheck(Database cx, bool ok) {
		if (transactions.getMetric().value() < testDuration * minExpectedTransactionsPerSecond) {
			TraceEvent(SevWarnAlways, "TestFailure")
			    .detail("Reason", "Rate below desired rate")
			    .detail("File", __FILE__)
			    .detail("Details",
			            format("%.2f", transactions.getMetric().value() / (transactionsPerSecond * testDuration)))
			    .detail("TransactionsAchieved", transactions.getMetric().value())
			    .detail("MinTransactionsExpected", testDuration * minExpectedTransactionsPerSecond)
			    .detail("TransactionGoal", transactionsPerSecond * testDuration);
			ok = false;
		}
		if (!clientId) {
			// One client checks the validity of the cycle
			Transaction tr(cx);
			int retryCount = 0;
			while (true) {
				Error err;
				try {
					Version v = co_await tr.getReadVersion();
					RangeResult data = co_await tr.getRange(firstGreaterOrEqual(intToTestKey(0)),
					                                        firstGreaterOrEqual(intToTestKey(nodeCount)),
					                                        nodeCount + 1);
					ok = incrementCheckData(data, v) && ok;
					break;
				} catch (Error& e) {
					err = e;
				}
				retryCount++;
				TraceEvent(retryCount > 20 ? SevWarnAlways : SevWarn, "IncrementCheckError").error(err);
				co_await tr.onError(err);
			}
		}
		co_return ok;
	}
};

WorkloadFactory<Increment> IncrementWorkloadFactory;
