/*
 * RYWDisable.cpp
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
#include "fdbclient/ReadYourWrites.h"
#include "fdbclient/SystemData.h"
#include "fdbserver/tester/workloads.h"

struct RYWDisableWorkload : TestWorkload {
	static constexpr auto NAME = "RYWDisable";

	int nodes, keyBytes;
	double testDuration;
	std::vector<Future<Void>> clients;

	// RandomRangeLock writes conflict with the broad getKey read in the regression test below.
	void disableFailureInjectionWorkloads(std::set<std::string>& out) const override { out.insert("RandomRangeLock"); }

	explicit RYWDisableWorkload(WorkloadContext const& wcx) : TestWorkload(wcx) {
		testDuration = getOption(options, "testDuration"_sr, 600.0);
		nodes = getOption(options, "nodes"_sr, 100);
		keyBytes = std::max(getOption(options, "keyBytes"_sr, 16), 16);
	}

	Future<Void> setup(Database const& cx) override { return Void(); }

	Future<Void> start(Database const& cx) override {
		if (clientId == 0)
			return _start(cx);
		return Void();
	}

	// Regression test for #14478: a getKey that runs past the end of the user keyspace must not conflict with
	// system key writes, but writes in the user keyspace must still conflict.
	Future<Void> getKeyConflictTest(Database cx) {
		// Every attempt needs a clean user keyspace, so any error other than the conflict under test makes the
		// attempt inconclusive. Restart the whole scenario with fresh transactions instead; this also covers the
		// reader failing with transaction_too_old or commit_unknown_result.
		while (true) {
			Error retryError;
			try {
				{
					ReadYourWritesTransaction clearTr(cx);
					while (true) {
						Error err;
						try {
							clearTr.clear(normalKeys);
							co_await clearTr.commit();
							break;
						} catch (Error& e) {
							err = e;
						}
						co_await clearTr.onError(err);
					}

					ReadYourWritesTransaction reader(cx);
					reader.setOption(FDBTransactionOptions::READ_YOUR_WRITES_DISABLE);
					Key key = co_await reader.getKey(firstGreaterOrEqual(""_sr));
					ASSERT(key == normalKeys.end);
					reader.set("rywdisable/test-key"_sr, ""_sr);

					ReadYourWritesTransaction systemWriter(cx);
					while (true) {
						Error err;
						try {
							// ACCESS_SYSTEM_KEYS is not a persistent option, so onError drops it.
							systemWriter.setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
							systemWriter.set("\xff\x02/rywdisable-test"_sr, ""_sr);
							co_await systemWriter.commit();
							break;
						} catch (Error& e) {
							err = e;
						}
						co_await systemWriter.onError(err);
					}

					// A conflict here is the regression the test guards against, so it must fail rather than
					// restart. The outer catch rethrows not_committed for exactly that reason.
					co_await reader.commit();

					ReadYourWritesTransaction cleanup(cx);
					while (true) {
						Error err;
						try {
							cleanup.setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
							cleanup.clear("\xff\x02/rywdisable-test"_sr);
							co_await cleanup.commit();
							break;
						} catch (Error& e) {
							err = e;
						}
						co_await cleanup.onError(err);
					}
				}

				{
					ReadYourWritesTransaction clearAgain(cx);
					while (true) {
						Error err;
						try {
							clearAgain.clear(normalKeys);
							co_await clearAgain.commit();
							break;
						} catch (Error& e) {
							err = e;
						}
						co_await clearAgain.onError(err);
					}

					ReadYourWritesTransaction reader(cx);
					reader.setOption(FDBTransactionOptions::READ_YOUR_WRITES_DISABLE);
					Key key = co_await reader.getKey(firstGreaterOrEqual(""_sr));
					ASSERT(key == normalKeys.end);
					reader.set("rywdisable/test-key"_sr, ""_sr);

					ReadYourWritesTransaction writer(cx);
					while (true) {
						Error err;
						try {
							writer.set("rywdisable/other-key"_sr, ""_sr);
							co_await writer.commit();
							break;
						} catch (Error& e) {
							err = e;
						}
						co_await writer.onError(err);
					}

					// The user key write must conflict with the reader's getKey, so not_committed is the only
					// acceptable outcome. Any other error makes this attempt inconclusive.
					bool committed = true;
					try {
						co_await reader.commit();
					} catch (Error& e) {
						committed = false;
						if (e.code() != error_code_not_committed)
							throw;
					}
					ASSERT(!committed);
				}

				co_return;
			} catch (Error& e) {
				// A conflict in the first scenario is the regression itself; cancellation is not a scenario failure.
				if (e.code() == error_code_not_committed || e.code() == error_code_actor_cancelled ||
				    e.code() == error_code_broken_promise)
					throw;

				// Let the transaction API decide whether this error is retryable. Unexpected errors, including failed
				// assertions, propagate instead of being retried indefinitely.
				retryError = e;
			}
			ReadYourWritesTransaction retry(cx);
			co_await retry.onError(retryError);
		}
	}

	Future<Void> _start(Database cx) {
		co_await getKeyConflictTest(cx);

		double testStart = now();

		while (true) {
			ReadYourWritesTransaction tr(cx);
			while (true) {
				Error err;
				try {
					// do some operations
					int opType = deterministicRandom()->randomInt(0, 4);
					bool shouldError = true;

					if (opType == 0) {
						//TraceEvent("RYWSetting");
						tr.set(keyForIndex(deterministicRandom()->randomInt(0, nodes)), StringRef());
					} else if (opType == 1) {
						//TraceEvent("RYWGetNoWait");
						Future<Optional<Value>> _ = tr.get(keyForIndex(deterministicRandom()->randomInt(0, nodes)));
					} else if (opType == 2) {
						//TraceEvent("RYWGetAndWait");
						co_await tr.get(keyForIndex(deterministicRandom()->randomInt(0, nodes)));
					} else {
						//TraceEvent("RYWNoOp");
						shouldError = false;
					}

					// set ryw disable, check that it fails
					try {
						tr.setOption(FDBTransactionOptions::READ_YOUR_WRITES_DISABLE);
						if (shouldError)
							ASSERT(false);
					} catch (Error& e) {
						if (!shouldError)
							ASSERT(false);
						ASSERT(e.code() == error_code_client_invalid_operation);
					}

					co_await delay(0.1);

					if (now() - testStart > testDuration)
						co_return;

					if (deterministicRandom()->random01() < 0.5)
						break;

					tr.reset();
				} catch (Error& e) {
					err = e;
				}
				if (err.isValid()) {
					co_await tr.onError(err);
				}
			}
		}
	}

	Future<bool> check(Database const& cx) override {
		bool ok = true;
		for (int i = 0; i < clients.size(); i++)
			if (clients[i].isError())
				ok = false;
		clients.clear();
		return ok;
	}

	void getMetrics(std::vector<PerfMetric>& m) override {}

	Key keyForIndex(uint64_t index) {
		Key result = makeString(keyBytes);
		uint8_t* data = mutateString(result);
		memset(data, '.', keyBytes);

		double d = double(index) / nodes;
		emplaceIndex(data, 0, std::bit_cast<int64_t>(d));

		return result;
	}
};

WorkloadFactory<RYWDisableWorkload> RYWDisableWorkloadFactory;
