/*
 * GetRangeStreamSelectorConflicts.cpp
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

#include "fdbclient/NativeAPI.h"
#include "fdbserver/core/TesterInterface.h"
#include "fdbserver/tester/workloads.h"

#include <vector>

struct GetRangeStreamSelectorConflictsWorkload : TestWorkload {
	static constexpr auto NAME = "GetRangeStreamSelectorConflicts";

	struct ConflictCase {
		KeySelectorRef begin;
		KeySelectorRef end;
		KeyRef mutation;
		bool insert;
		Optional<KeyRef> before;
		Optional<KeyRef> after;
	};

	explicit GetRangeStreamSelectorConflictsWorkload(WorkloadContext const& wcx) : TestWorkload(wcx) {}

	Future<Void> setup(Database const& cx) override { return Void(); }
	Future<Void> start(Database const& cx) override { return clientId == 0 ? run(cx->clone()) : Void(); }
	Future<bool> check(Database const& cx) override { return true; }
	void getMetrics(std::vector<PerfMetric>& m) override {}

	static Future<RangeResult> readStream(Transaction* tr, KeySelector begin, KeySelector end) {
		PromiseStream<RangeResult> results;
		Future<Void> stream = tr->getRangeStream(results, begin, end, GetRangeLimits(), Snapshot::False);
		RangeResult result;
		while (true) {
			Optional<RangeResult> batch;
			try {
				batch = co_await results.getFuture();
			} catch (Error& e) {
				if (e.code() != error_code_end_of_stream)
					throw;
				break;
			}
			result.append_deep(result.arena(), batch.get().begin(), batch.get().size());
		}
		co_await stream;
		co_return result;
	}

	static void checkResult(RangeResult const& result, Key const& prefix, Optional<KeyRef> expected) {
		ASSERT_EQ(result.size(), expected.present() ? 1 : 0);
		if (expected.present())
			ASSERT_EQ(result[0].key, prefix.withSuffix(expected.get()));
	}

	static Future<Void> runCase(Database cx, ConflictCase test, int index) {
		Key prefix(format("getRangeStreamSelectorConflicts/%d/", index));
		Key marker = prefix.withSuffix("marker"_sr);
		KeySelector begin(
		    KeySelectorRef(prefix.withSuffix(test.begin.getKey()), test.begin.orEqual, test.begin.offset));
		KeySelector end(KeySelectorRef(prefix.withSuffix(test.end.getKey()), test.end.orEqual, test.end.offset));
		Transaction reader(cx);
		while (true) {
			Error err;
			try {
				reader.reset();
				Transaction setup(cx);
				setup.clear(prefixRange(prefix));
				setup.set(marker, "0"_sr);
				for (int i = 0; i < 10; ++i)
					setup.set(prefix.withSuffix(StringRef(format("%02d", i * 10))), "old"_sr);
				co_await setup.commit();

				reader.set(marker, "1"_sr);
				RangeResult before = co_await readStream(&reader, begin, end);
				checkResult(before, prefix, test.before);

				Transaction writer(cx);
				// Reading the old marker makes a successful reader commit form a serialization cycle.
				Optional<Value> seen = co_await writer.get(marker);
				ASSERT(seen.present() && seen.get() == "0"_sr);
				if (test.insert)
					writer.set(prefix.withSuffix(test.mutation), "new"_sr);
				else
					writer.clear(prefix.withSuffix(test.mutation));
				co_await writer.commit();

				Transaction fresh(cx);
				RangeResult after = co_await fresh.getRange(begin, end, 100, Snapshot::True);
				checkResult(after, prefix, test.after);

				Error commitError;
				try {
					co_await reader.commit();
				} catch (Error& e) {
					if (e.code() == error_code_actor_cancelled)
						throw;
					commitError = e;
				}
				if (commitError.isValid() && commitError.code() != error_code_not_committed)
					throw commitError;
				ASSERT(commitError.isValid());

				Transaction verify(cx);
				Optional<Value> markerValue = co_await verify.get(marker);
				ASSERT(markerValue.present() && markerValue.get() == "0"_sr);
				TraceEvent("GetRangeStreamSelectorConflictChecked")
				    .detail("Case", index)
				    .detail("Insert", test.insert)
				    .detail("BeforeRows", before.size())
				    .detail("AfterRows", after.size());
				co_return;
			} catch (Error& e) {
				if (e.code() == error_code_actor_cancelled)
					throw;
				err = e;
			}
			co_await reader.onError(err);
		}
	}

	static Future<Void> run(Database cx) {
		const std::vector<ConflictCase> cases = {
			{ KeySelectorRef("82"_sr, true, -3), firstGreaterOrEqual("58"_sr), "81"_sr, true, "50"_sr, {} },
			{ firstGreaterOrEqual("42"_sr), KeySelectorRef("18"_sr, false, 5), "19"_sr, true, "50"_sr, {} },
			{ KeySelectorRef("82"_sr, true, -3), firstGreaterOrEqual("48"_sr), "80"_sr, false, {}, "40"_sr },
			{ firstGreaterOrEqual("42"_sr), KeySelectorRef("18"_sr, false, 4), "20"_sr, false, {}, "50"_sr },
			{ firstGreaterOrEqual("50"_sr), firstGreaterOrEqual("58"_sr), "50"_sr, false, "50"_sr, {} }
		};
		for (int i = 0; i < cases.size(); ++i)
			co_await runCase(cx, cases[i], i);
	}
};

WorkloadFactory<GetRangeStreamSelectorConflictsWorkload> GetRangeStreamSelectorConflictsWorkloadFactory;
