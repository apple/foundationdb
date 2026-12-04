/*
 * SelectorCorrectness.cpp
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
#include <algorithm>
#include <limits>
#include <set>
#include <vector>

struct SelectorCorrectnessWorkload : TestWorkload {
	static constexpr auto NAME = "SelectorCorrectness";

	int minOperationsPerTransaction, maxOperationsPerTransaction, maxKeySpace, maxOffset;
	int minShards;
	bool testReadYourWrites;
	double testDuration;

	std::vector<Future<Void>> clients;
	PerfIntCounter transactions, retries;

	explicit SelectorCorrectnessWorkload(WorkloadContext const& wcx)
	  : TestWorkload(wcx), transactions("Transactions"), retries("Retries") {

		minOperationsPerTransaction = getOption(options, "minOperationsPerTransaction"_sr, 10);
		maxOperationsPerTransaction = getOption(options, "minOperationsPerTransaction"_sr, 50);
		maxKeySpace = getOption(options, "maxKeySpace"_sr, 10);
		maxOffset = getOption(options, "maxOffset"_sr, 20);
		testReadYourWrites = getOption(options, "testReadYourWrites"_sr, true);
		testDuration = getOption(options, "testDuration"_sr, 10.0);
		minShards = getOption(options, "minShards"_sr, 0);
	}

	Future<Void> setup(Database const& cx) override { return SelectorCorrectnessSetup(cx->clone(), this); }

	Future<Void> start(Database const& cx) override {
		clients.push_back(timeout(SelectorCorrectnessClient(cx->clone(), this), testDuration, Void()));
		if (clientId == 0) {
			return waitForAll(std::vector<Future<Void>>{ delay(testDuration), checkExtremeOffsets(cx->clone()) });
		}
		return delay(testDuration);
	}

	Future<bool> check(Database const& cx) override {
		clients.clear();
		return true;
	}

	void getMetrics(std::vector<PerfMetric>& m) override {
		m.push_back(transactions.getMetric());
		m.push_back(retries.getMetric());
	}

	// Resolves a selector against the sorted key list `keys` using 64-bit arithmetic, so that extreme offsets cannot
	// overflow the model itself. Returns the index of the selected key; -1 or keys.size() when it falls off an end.
	static int64_t resolveIndex(std::vector<Key> const& keys, KeySelectorRef const& sel) {
		auto it = sel.orEqual ? std::upper_bound(keys.begin(), keys.end(), sel.getKey())
		                      : std::lower_bound(keys.begin(), keys.end(), sel.getKey());
		return int64_t(it - keys.begin()) + int64_t(sel.offset) - 1;
	}

	static std::vector<int> extremeOffsets(int n) {
		constexpr int kMin = std::numeric_limits<int>::min();
		constexpr int kMax = std::numeric_limits<int>::max();
		std::set<int> offsets = { kMin, kMin + 1, kMin + 2, kMin / 2, -1,     0,     1, kMax / 2, kMax - 2, kMax - 1,
			                      kMax, -n - 2,   -n - 1,   -n,       -n + 1, n - 1, n, n + 1,    n + 2,    n / 2 };
		return std::vector<int>(offsets.begin(), offsets.end());
	}

	// Reads every normal key. The data is static while start() runs, because the random clients never commit.
	static Future<std::vector<Key>> readAllKeys(Database cx) {
		Transaction tr(cx);
		std::vector<Key> keys;
		Key begin = normalKeys.begin;
		while (true) {
			Error err;
			try {
				RangeResult r = co_await tr.getRange(KeyRangeRef(begin, normalKeys.end), 10000);
				for (auto& kv : r)
					keys.push_back(Key(kv.key));
				if (!r.more)
					co_return keys;
				begin = keyAfter(r.back().key);
				continue;
			} catch (Error& e) {
				err = e;
			}
			co_await tr.onError(err);
		}
	}

	// A write made locally in the transaction under test and never committed. Sets and clears are idempotent, so
	// they can be reapplied before every attempt: onError resets the transaction and drops them.
	enum class LocalWriteMode { None, Random, ClearEachKey };

	struct LocalWrite {
		bool isSet;
		Key begin;
		Key end; // exclusive; unused for sets
	};

	template <class Tr>
	static void applyLocalWrites(Tr* tr, std::vector<LocalWrite> const& writes) {
		for (auto const& w : writes) {
			if (w.isSet)
				tr->set(w.begin, "v"_sr);
			else
				tr->clear(KeyRangeRef(w.begin, w.end));
		}
	}

	// Each operation retries on its own: the whole check takes much longer than the 5 s transaction lifetime.
	template <class Tr>
	static Future<Key> getKeyRetry(Tr* tr, KeySelectorRef sel, std::vector<LocalWrite> const* writes) {
		while (true) {
			Error err;
			try {
				applyLocalWrites(tr, *writes);
				Key k = co_await tr->getKey(sel);
				co_return k;
			} catch (Error& e) {
				err = e;
			}
			co_await tr->onError(err);
		}
	}

	// Returns the normal keys in [begin, end), in the requested direction. Pages to the end of the range, or with
	// !page returns the answer to a single limited request.
	template <class Tr>
	static Future<std::vector<Key>> getRangeRetry(Tr* tr,
	                                              KeySelectorRef begin,
	                                              KeySelectorRef end,
	                                              Reverse reverse,
	                                              int limit,
	                                              bool page,
	                                              std::vector<LocalWrite> const* writes) {
		std::vector<Key> got;
		KeySelector cursorBegin = begin, cursorEnd = end;
		while (true) {
			Error err;
			try {
				applyLocalWrites(tr, *writes);
				RangeResult r = co_await tr->getRange(cursorBegin, cursorEnd, limit, Snapshot::False, reverse);
				for (auto& kv : r)
					if (kv.key < normalKeys.end)
						got.push_back(Key(kv.key));
				if (!r.more || !page)
					co_return got;
				if (reverse)
					cursorEnd = firstGreaterOrEqual(r.back().key);
				else
					cursorBegin = firstGreaterThan(r.back().key);
				continue;
			} catch (Error& e) {
				err = e;
			}
			got.clear();
			cursorBegin = begin;
			cursorEnd = end;
			co_await tr->onError(err);
		}
	}

	// Compares getKey and getRange results for selectors with offsets near INT_MIN/INT_MAX and near the number of
	// keys against a model of the normal keys. The storage server must not overflow on these, and the residual
	// selector it hands back (when the answer spans shards) must stay exact. A selector that runs past the last
	// normal key ends up in the system keyspace, which the model does not track: only its being >= \xff is checked.
	//
	// With `localWrites`, the transaction first sets and clears keys locally (never committed), so that reads have to
	// merge the storage server's answer with the transaction's own writes.
	template <class Tr>
	Future<Void> checkExtremeOffsetsWith(Database cx, std::vector<Key> keys, LocalWriteMode mode) {
		std::vector<Key> anchors = { Key(), Key("z"_sr) };
		if (!keys.empty()) {
			anchors.push_back(keys.front());
			anchors.push_back(keys[keys.size() / 2]);
			anchors.push_back(keys[keys.size() / 2].withSuffix("\x00"_sr));
			anchors.push_back(keys.back());
		}

		std::vector<LocalWrite> writes;
		if (mode == LocalWriteMode::ClearEachKey) {
			// Many adjacent single-key clears: the read has to skip them, and a skip count added to an offset near
			// INT_MIN/INT_MAX must not overflow it.
			for (auto const& k : keys)
				writes.push_back({ false, k, keyAfter(k) });
			keys.clear();
		} else if (mode == LocalWriteMode::Random && !keys.empty()) {
			int64_t count = keys.size();
			for (int i = 0; i < 5; i++)
				writes.push_back(
				    { true, keys[deterministicRandom()->randomInt64(0, count)].withSuffix("\x01"_sr), Key() });
			for (int i = 0; i < std::min<int64_t>(count / 4, 50); i++) {
				Key const& k = keys[deterministicRandom()->randomInt64(0, count)];
				writes.push_back({ false, k, keyAfter(k) });
			}
			for (int i = 0; i < 2 && count > 1; i++) {
				int64_t from = deterministicRandom()->randomInt64(0, count - 1);
				int64_t to = from + deterministicRandom()->randomInt64(1, std::min<int64_t>(1000, count - from) + 1);
				writes.push_back({ false, keys[from], to < count ? keys[to] : keyAfter(keys.back()) });
			}
			std::set<Key> model(keys.begin(), keys.end());
			for (auto const& w : writes) {
				if (w.isSet) {
					model.insert(w.begin);
				} else {
					model.erase(model.lower_bound(w.begin), model.lower_bound(w.end));
				}
			}
			keys.assign(model.begin(), model.end());
		}
		int64_t n = keys.size();
		std::vector<int> offsets = extremeOffsets(static_cast<int>(n));
		Tr tr(cx);
		int64_t checks = 0;

		for (int offset : offsets) {
			for (bool orEqual : { false, true }) {
				for (Key const& anchor : anchors) {
					KeySelectorRef sel(anchor, orEqual, offset);
					int64_t idx = resolveIndex(keys, sel);
					Key result = co_await getKeyRetry(&tr, sel, &writes);
					bool ok = idx < 0   ? result == allKeys.begin
					          : idx < n ? result == keys[idx]
					                    : result >= normalKeys.end;
					if (!ok) {
						TraceEvent(SevError, "SelectorExtremeOffsetGetKeyMismatch")
						    .detail("Anchor", anchor)
						    .detail("OrEqual", orEqual)
						    .detail("Offset", offset)
						    .detail("Keys", n)
						    .detail("Result", result);
					}
					++checks;
				}
			}
		}

		// Pairs of selectors for getRange, in both directions and with small and large row limits. Every combination
		// of a few anchors and offsets when the database is small enough, a random sample otherwise.
		std::vector<Key> exhaustiveAnchors = { anchors[0], anchors[anchors.size() > 3 ? 3 : 0] };
		std::vector<KeySelectorRef> sels;
		if (n <= 50) {
			for (Key const& anchor : exhaustiveAnchors) {
				for (bool orEqual : { false, true }) {
					for (int offset : offsets) {
						sels.push_back(KeySelectorRef(anchor, orEqual, offset));
					}
				}
			}
		}
		const int64_t S = sels.size();
		const int64_t caseCount = S > 0 ? S * S * 4 : 3000;
		for (int64_t i = 0; i < caseCount; i++) {
			KeySelectorRef begin, end;
			Reverse reverse = Reverse::False;
			int limit;
			if (S > 0) {
				begin = sels[i % S];
				end = sels[(i / S) % S];
				reverse = Reverse((i / (S * S)) % 2 == 1);
				limit = (i / (S * S * 2)) % 2 == 1 ? std::numeric_limits<int>::max() : 1;
			} else {
				auto pick = [&]() {
					return KeySelectorRef(deterministicRandom()->randomChoice(anchors),
					                      deterministicRandom()->coinflip(),
					                      deterministicRandom()->randomChoice(offsets));
				};
				begin = pick();
				end = pick();
				reverse = Reverse(deterministicRandom()->coinflip());
				limit = deterministicRandom()->randomChoice(std::vector<int>{
				    1, 2, 3, 7, 10000, std::numeric_limits<int>::max() - 1, std::numeric_limits<int>::max() });
			}
			int64_t b = std::clamp<int64_t>(resolveIndex(keys, begin), 0, n);
			int64_t e = std::clamp<int64_t>(resolveIndex(keys, end), 0, n);
			std::vector<Key> expected;
			for (int64_t k = b; k < e; k++)
				expected.push_back(keys[k]);
			if (reverse)
				std::reverse(expected.begin(), expected.end());

			// A small limit is only checked when the range stays within the normal keys: in reverse, a range reaching
			// into the system keyspace would spend the limit on keys the model does not track.
			if (resolveIndex(keys, end) > n)
				limit = 10000;
			bool page = limit == 10000;
			if (!page && expected.size() > limit)
				expected.resize(limit);
			std::vector<Key> got = co_await getRangeRetry(&tr, begin, end, reverse, limit, page, &writes);
			if (got != expected) {
				TraceEvent(SevError, "SelectorExtremeOffsetGetRangeMismatch")
				    .detail("BeginKey", begin.getKey())
				    .detail("BeginOrEqual", begin.orEqual)
				    .detail("BeginOffset", begin.offset)
				    .detail("EndKey", end.getKey())
				    .detail("EndOrEqual", end.orEqual)
				    .detail("EndOffset", end.offset)
				    .detail("Reverse", reverse)
				    .detail("Keys", n)
				    .detail("Got", got.size())
				    .detail("Expected", expected.size());
			}
			++checks;
		}
		TraceEvent("SelectorExtremeOffsetsChecked")
		    .detail("Keys", n)
		    .detail("Checks", checks)
		    .detail("ReadYourWrites", std::is_same_v<Tr, ReadYourWritesTransaction>)
		    .detail("LocalWrites", writes.size());
	}

	// Number of shards the normal keyspace is currently split into.
	static Future<int64_t> countShards(Database cx) {
		Transaction tr(cx);
		while (true) {
			Error err;
			try {
				tr.setOption(FDBTransactionOptions::READ_SYSTEM_KEYS);
				RangeResult r =
				    co_await tr.getRange(KeyRangeRef(keyServersKey(normalKeys.begin), keyServersKey(normalKeys.end)),
				                         CLIENT_KNOBS->TOO_MANY);
				co_return r.size();
			} catch (Error& e) {
				err = e;
			}
			co_await tr.onError(err);
		}
	}

	static Future<Void> checkColdCacheExtremeReverseRead(Database cx, std::vector<Key> keys) {
		if (keys.size() < 2)
			co_return;
		ReadYourWritesTransaction tr(cx);
		while (true) {
			Error err;
			try {
				// A previous read can normalize the extreme selector before request planning sees it.
				tr.reset();
				tr.clear(keys.front());
				RangeResult result =
				    co_await tr.getRange(KeySelectorRef(normalKeys.begin, false, std::numeric_limits<int>::min()),
				                         firstGreaterOrEqual(normalKeys.end),
				                         GetRangeLimits(1, 4096),
				                         Snapshot::False,
				                         Reverse::True);
				ASSERT_EQ(result.size(), 1);
				ASSERT_EQ(result[0].key, keys.back());
				TraceEvent("SelectorExtremeOffsetColdCacheReverseChecked").detail("Keys", keys.size());
				co_return;
			} catch (Error& e) {
				err = e;
			}
			co_await tr.onError(err);
		}
	}

	Future<Void> checkExtremeOffsets(Database cx) {
		// Data distribution splits shards some time after the data is written; the check is only meant to cross shard
		// boundaries once it has.
		int64_t shards = co_await countShards(cx);
		for (int i = 0; i < 120 && shards < minShards; i++) {
			co_await delay(5.0);
			shards = co_await countShards(cx);
		}
		if (shards < minShards) {
			TraceEvent(SevError, "SelectorExtremeOffsetsTooFewShards")
			    .detail("Shards", shards)
			    .detail("MinShards", minShards);
		}
		TraceEvent("SelectorExtremeOffsetsShards").detail("Shards", shards);
		std::vector<Key> keys = co_await readAllKeys(cx);
		co_await checkColdCacheExtremeReverseRead(cx, keys);
		co_await checkExtremeOffsetsWith<Transaction>(cx, keys, LocalWriteMode::None);
		co_await checkExtremeOffsetsWith<ReadYourWritesTransaction>(cx, keys, LocalWriteMode::None);
		co_await checkExtremeOffsetsWith<ReadYourWritesTransaction>(cx, keys, LocalWriteMode::Random);
		if (keys.size() <= 50)
			co_await checkExtremeOffsetsWith<ReadYourWritesTransaction>(cx, keys, LocalWriteMode::ClearEachKey);
	}

	Future<Void> SelectorCorrectnessSetup(Database cx, SelectorCorrectnessWorkload* self) {
		Value myValue = StringRef(format("%010d", deterministicRandom()->randomInt(0, 10000000)));
		Transaction tr(cx);

		if (!self->testReadYourWrites) {
			while (true) {
				Error err;
				try {
					for (int i = 0; i < self->maxKeySpace; i += 2)
						tr.set(StringRef(format("%010d", i)), myValue);

					co_await tr.commit();
					break;
				} catch (Error& e) {
					err = e;
				}
				co_await tr.onError(err);
			}
		} else {
			while (true) {
				Error err;
				try {
					for (int i = 0; i < self->maxKeySpace; i += 4)
						tr.set(StringRef(format("%010d", i)), myValue);
					for (int i = 2; i < self->maxKeySpace; i += 4)
						if (deterministicRandom()->random01() > 0.5)
							tr.set(StringRef(format("%010d", i)), myValue);

					co_await tr.commit();
					break;
				} catch (Error& e) {
					err = e;
				}
				co_await tr.onError(err);
			}
		}
	}

	Future<Void> SelectorCorrectnessClient(Database cx, SelectorCorrectnessWorkload* self) {
		int i{ 0 };
		int j{ 0 };
		std::string myKeyA;
		std::string myKeyB;
		Value myValue;
		bool onEqualA{ false };
		bool onEqualB{ false };
		int offsetA{ 0 };
		int offsetB{ 0 };
		Standalone<StringRef> maxKey;
		Reverse reverse = Reverse::False;

		maxKey = Standalone<StringRef>(format("%010d", self->maxKeySpace + 1));

		while (true) {

			Transaction tr(cx);
			ReadYourWritesTransaction trRYOW(cx);

			if (self->testReadYourWrites) {
				myValue = StringRef(format("%010d", deterministicRandom()->randomInt(0, 10000000)));
				for (int i = 2; i < self->maxKeySpace; i += 4)
					trRYOW.set(StringRef(format("%010d", i)), myValue);
				for (int i = 0; i < self->maxKeySpace; i += 4)
					if (deterministicRandom()->random01() > 0.5)
						trRYOW.set(StringRef(format("%010d", i)), myValue);
			}

			Error err;
			try {
				for (i = 0; i < deterministicRandom()->randomInt(self->minOperationsPerTransaction,
				                                                 self->maxOperationsPerTransaction + 1);
				     i++) {
					j = deterministicRandom()->randomInt(0, 2);
					if (j < 1) {
						int searchInt = deterministicRandom()->randomInt(0, self->maxKeySpace);
						myKeyA = format("%010d", searchInt);

						if (self->testReadYourWrites) {
							Optional<Value> getTest = co_await trRYOW.get(StringRef(myKeyA));
							if ((searchInt % 2 == 0 && !getTest.present()) ||
							    (searchInt % 2 == 1 && getTest.present())) {
								TraceEvent(SevError, "RanSelTestFailure")
								    .detail("Reason", "Value not present")
								    .detail("KeyA", myKeyA);
							}
						} else {
							Optional<Value> getTest = co_await tr.get(StringRef(myKeyA));
							if ((searchInt % 2 == 0 && !getTest.present()) ||
							    (searchInt % 2 == 1 && getTest.present())) {
								TraceEvent(SevError, "RanSelTestFailure")
								    .detail("Reason", "Value not present")
								    .detail("KeyA", myKeyA);
							}
						}
					} else {
						int a = deterministicRandom()->randomInt(2, self->maxKeySpace);
						int b = deterministicRandom()->randomInt(2, 2 * self->maxKeySpace);
						int abmax = std::max(a, b);
						int abmin = std::min(a, b) - 1;
						myKeyA = format("%010d", abmin);
						myKeyB = format("%010d", abmax);
						onEqualA = deterministicRandom()->randomInt(0, 2) != 0;
						onEqualB = deterministicRandom()->randomInt(0, 2) != 0;
						offsetA = 1; //-1*deterministicRandom()->randomInt( 0, self->maxOffset );
						offsetB = deterministicRandom()->randomInt(1, self->maxOffset);
						reverse.set(deterministicRandom()->coinflip());

						//TraceEvent("RYOWgetRange").detail("KeyA", myKeyA).detail("KeyB", myKeyB).detail("OnEqualA",onEqualA).detail("OnEqualB",onEqualB).detail("OffsetA",offsetA).detail("OffsetB",offsetB).detail("Direction",direction);
						int expectedSize =
						    (std::min(abmax + 2 * offsetB - (abmax % 2 == 1 ? 1 : (onEqualB ? 0 : 2)),
						              self->maxKeySpace) -
						     (std::max(abmin + 2 * offsetA - (abmin % 2 == 1 ? 1 : (onEqualA ? 0 : 2)), 0))) /
						    2;

						if (self->testReadYourWrites) {
							RangeResult getRangeTest =
							    co_await trRYOW.getRange(KeySelectorRef(StringRef(myKeyA), onEqualA, offsetA),
							                             KeySelectorRef(StringRef(myKeyB), onEqualB, offsetB),
							                             2 * (self->maxKeySpace + self->maxOffset),
							                             Snapshot::False,
							                             reverse);

							int trueSize = 0;
							while (trueSize < getRangeTest.size() &&
							       getRangeTest[!reverse ? trueSize : getRangeTest.size() - trueSize - 1].key < maxKey)
								trueSize++;

							if (trueSize != expectedSize) {
								std::string outStr = "";
								for (int k = 0; k < trueSize; k++) {
									std::string keyStr =
									    printable(getRangeTest[!reverse ? k : getRangeTest.size() - k - 1].key);
									outStr = outStr + keyStr + " ";
								}

								TraceEvent(SevError, "RanSelTestFailure")
								    .detail("Reason", "The getRange results did not match expected size")
								    .detail("Size", trueSize)
								    .detail("Expected", expectedSize)
								    .detail("Data", outStr)
								    .detail("DataSize", getRangeTest.size());
							}
						} else {
							RangeResult getRangeTest =
							    co_await tr.getRange(KeySelectorRef(StringRef(myKeyA), onEqualA, offsetA),
							                         KeySelectorRef(StringRef(myKeyB), onEqualB, offsetB),
							                         2 * (self->maxKeySpace + self->maxOffset),
							                         Snapshot::False,
							                         reverse);

							int trueSize = 0;
							while (trueSize < getRangeTest.size() &&
							       getRangeTest[!reverse ? trueSize : getRangeTest.size() - trueSize - 1].key < maxKey)
								trueSize++;

							if (trueSize != expectedSize) {
								std::string outStr = "";
								for (int k = 0; k < trueSize; k++) {
									std::string keyStr =
									    printable(getRangeTest[!reverse ? k : getRangeTest.size() - k - 1].key);
									outStr = outStr + keyStr + " ";
								}

								TraceEvent(SevError, "RanSelTestFailure")
								    .detail("Reason", "The getRange results did not match expected size")
								    .detail("Size", trueSize)
								    .detail("Expected", expectedSize)
								    .detail("Data", outStr)
								    .detail("DataSize", getRangeTest.size());
							}
						}
					}
				}

				tr.reset();
				trRYOW.reset();
				++self->transactions;
			} catch (Error& e) {
				err = e;
			}
			if (err.isValid()) {
				co_await trRYOW.onError(err);
			}
			trRYOW.reset();
			++self->retries;
		}
	}
};

WorkloadFactory<SelectorCorrectnessWorkload> SelectorCorrectnessWorkloadFactory;
