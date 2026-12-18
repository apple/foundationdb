/*
 * GetMappedRange.cpp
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
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/MutationLogReader.h"
#include "fdbclient/StatusClient.h"
#include "fdbclient/Tuple.h"
#include "ApiWorkload.h"
#include "fdbserver/tester/workloads.h"
#include "fdbserver/core/Knobs.h"
#include "flow/Error.h"
#include "flow/IRandom.h"
#include "flow/flow.h"
#include "flow/CoroUtils.h"

const Value EMPTY = Tuple().pack();
ValueRef SOMETHING = "SOMETHING"_sr;
const KeyRef prefix = "prefix"_sr;
const KeyRef RECORD = "RECORD"_sr;
const KeyRef INDEX = "INDEX"_sr;

int recordSize;
int indexSize;
struct GetMappedRangeWorkload : ApiWorkload {
	static constexpr auto NAME = "GetMappedRange";
	bool enabled;
	Snapshot snapshot = Snapshot::False;

	//	const bool BAD_MAPPER = deterministicRandom()->random01() < 0.1;
	const bool BAD_MAPPER = false;
	//	const bool SPLIT_RECORDS = deterministicRandom()->random01() < 0.5;
	const bool SPLIT_RECORDS = true;
	const static int SPLIT_SIZE = 3;
	double checkStorageQueueSeconds;
	uint64_t queueMaxLength;

	explicit GetMappedRangeWorkload(WorkloadContext const& wcx) : ApiWorkload(wcx) {
		enabled = !clientId; // only do this on the "first" client
		checkStorageQueueSeconds = getOption(options, "checkStorageQueueSeconds"_sr, 60.0);
		queueMaxLength = getOption(options, "queueMaxLength"_sr, UINT64_C(100));
	}

	// TODO: Currently this workload doesn't play well with MachineAttrition, but it probably should
	void disableFailureInjectionWorkloads(std::set<std::string>& out) const override { out.insert("Attrition"); }

	Future<Void> start(Database const& cx) override {
		// This workload is generated different from typical ApiWorkload. So don't use ApiWorkload::_start.
		if (enabled) {
			return _start(cx);
		}
		return Void();
	}

	Future<Void> performSetupImpl(Database cx) {
		std::vector<TransactionType> types;
		types.push_back(NATIVE);
		types.push_back(READ_YOUR_WRITES);

		co_await chooseTransactionFactory(cx, types);
	}

	Future<Void> performSetup(Database const& cx) override { return performSetupImpl(cx); }

	Future<Void> performTest(Database const& cx, Standalone<VectorRef<KeyValueRef>> const& data) override {
		// Ignore this because we are not using ApiWorkload's default ::start.
		return Future<Void>();
	}

	static Key primaryKey(int i) { return Key(format("primary-key-of-record-%08d", i)); }
	static Key indexKey(int i) { return Key(format("index-key-of-record-%08d", i)); }
	static Value dataOfRecord(int i) { return Key(format("data-of-record-%08d", i)); }
	static Value dataOfRecord(int i, int split) { return Key(format("data-of-record-%08d-split-%08d", i, split)); }

	static Key indexEntryKey(int i) { return Tuple::makeTuple(prefix, INDEX, indexKey(i), primaryKey(i)).pack(); }
	static Key recordKey(int i) { return Tuple::makeTuple(prefix, RECORD, primaryKey(i)).pack(); }
	static Key recordKey(int i, int split) { return Tuple::makeTuple(prefix, RECORD, primaryKey(i), split).pack(); }
	static Value recordValue(int i) { return Tuple::makeTuple(dataOfRecord(i)).pack(); }
	static Value recordValue(int i, int split) { return Tuple::makeTuple(dataOfRecord(i, split)).pack(); }

	Future<Void> fillInRecords(Database cx, int n) {
		Transaction tr(cx);
		while (true) {
			std::cout << "start fillInRecords n=" << n << std::endl;
			// TODO: When n is large, split into multiple transactions.
			recordSize = 0;
			indexSize = 0;
			{
				Error err;
				try {
					for (int i = 0; i < n; i++) {
						if (SPLIT_RECORDS) {
							for (int split = 0; split < SPLIT_SIZE; split++) {
								tr.set(recordKey(i, split), recordValue(i, split));
								if (i == 0) {
									recordSize +=
									    recordKey(i, split).size() + recordValue(i, split).size() + sizeof(KeyValueRef);
								}
							}
						} else {
							tr.set(recordKey(i), recordValue(i));
							if (i == 0) {
								recordSize += recordKey(i).size() + recordValue(i).size() + sizeof(KeyValueRef);
							}
						}
						tr.set(indexEntryKey(i), EMPTY);
						if (i == 0) {
							indexSize += indexEntryKey(i).size() + sizeof(KeyValueRef);
						}
					}
					co_await tr.commit();
					std::cout << "finished fillInRecords with version " << tr.getCommittedVersion() << " recordSize "
					          << recordSize << " indexSize " << indexSize << std::endl;
					break;
				} catch (Error& e) {
					err = e;
				}
				std::cout << "failed fillInRecords, retry" << std::endl;
				co_await tr.onError(err);
			}
		}
	}

	static void showResult(const RangeResult& result) {
		std::cout << "result size: " << result.size() << std::endl;
		for (const KeyValueRef* it = result.begin(); it != result.end(); it++) {
			std::cout << "key=" << it->key.printable() << ", value=" << it->value.printable() << std::endl;
		}
	}

	Future<Void> scanRange(Database cx, KeyRangeRef range) {
		std::cout << "start scanRange " << range.toString() << std::endl;
		// TODO: When n is large, split into multiple transactions.
		Transaction tr(cx);
		while (true) {
			Error err;
			try {
				RangeResult result = co_await tr.getRange(range, CLIENT_KNOBS->TOO_MANY);
				//			showResult(result);
				break;
			} catch (Error& e) {
				err = e;
			}
			co_await tr.onError(err);
		}
		std::cout << "finished scanRange" << std::endl;
	}

	// Return true if need to retry.
	bool validateRecord(int expectedId, const MappedKeyValueRef* it, bool allMissing) {
		// std::cout << "validateRecord expectedId " << expectedId << " it->key " << printable(it->key)
		//           << " indexEntryKey(expectedId) " << printable(indexEntryKey(expectedId)) << std::endl;

		ASSERT(it->key == indexEntryKey(expectedId));
		ASSERT(it->value == EMPTY);

		if (SPLIT_RECORDS) {
			ASSERT(std::holds_alternative<GetRangeReqAndResultRef>(it->reqAndResult));
			auto& getRange = std::get<GetRangeReqAndResultRef>(it->reqAndResult);
			auto& rangeResult = getRange.result;
			//					std::cout << "rangeResult.size()=" << rangeResult.size() << std::endl;
			// In the future, we may be able to do the continuation more efficiently by combining partial results
			// together and then validate.
			if (rangeResult.more) {
				// Retry if the underlying request is not fully completed.
				return true;
			}
			if (!allMissing) {
				ASSERT(rangeResult.size() == SPLIT_SIZE);
				for (int split = 0; split < SPLIT_SIZE; split++) {
					auto& kv = rangeResult[split];
					//				std::cout << "kv.key=" << printable(kv.key)
					//						   << ", recordKey(id, split)=" << printable(recordKey(id, split)) <<
					// std::endl; std::cout << "kv.value=" << printable(kv.value)
					//						   << ", recordValue(id, split)=" << printable(recordValue(id,split)) <<
					// std::endl;
					ASSERT(kv.key == recordKey(expectedId, split));
					ASSERT(kv.value == recordValue(expectedId, split));
				}
			}

		} else {
			ASSERT(std::holds_alternative<GetValueReqAndResultRef>(it->reqAndResult));
			auto& getValue = std::get<GetValueReqAndResultRef>(it->reqAndResult);
			ASSERT(getValue.key == recordKey(expectedId));
			ASSERT(getValue.result.present());
			ASSERT(getValue.result.get() == recordValue(expectedId));
		}
		return false;
	}

	Future<MappedRangeResult> scanMappedRangeWithLimits(Database cx,
	                                                    KeySelector beginSelector,
	                                                    KeySelector endSelector,
	                                                    Key mapper,
	                                                    int limit,
	                                                    int byteLimit,
	                                                    int expectedBeginId,
	                                                    bool allMissing) {

		std::cout << "start scanMappedRangeWithLimits beginSelector:" << beginSelector.toString()
		          << " endSelector:" << endSelector.toString() << " expectedBeginId:" << expectedBeginId
		          << " limit:" << limit << " byteLimit: " << byteLimit << "  recordSize: " << recordSize
		          << " STRICTLY_ENFORCE_BYTE_LIMIT: " << SERVER_KNOBS->STRICTLY_ENFORCE_BYTE_LIMIT << " allMissing "
		          << allMissing << std::endl;
		while (true) {
			Reference<TransactionWrapper> tr = createTransaction();
			{
				Error err;
				try {
					MappedRangeResult result = co_await tr->getMappedRange(
					    beginSelector, endSelector, mapper, GetRangeLimits(limit, byteLimit), snapshot, Reverse::False);
					//			showResult(result);
					if (BAD_MAPPER) {
						TraceEvent("GetMappedRangeWorkloadShouldNotReachable").detail("ResultSize", result.size());
					}
					std::cout << "result.size()=" << result.size() << std::endl;
					std::cout << "result.more=" << result.more << std::endl;
					ASSERT(result.size() <= limit);
					int expectedId = expectedBeginId;
					bool needRetry = false;
					int cnt = 0;
					const MappedKeyValueRef* it = result.begin();
					for (; cnt < result.size(); cnt++, it++) {
						if (validateRecord(expectedId, it, allMissing)) {
							needRetry = true;
							break;
						}
						expectedId++;
					}
					if (needRetry) {
						continue;
					}
					std::cout << "finished scanMappedRangeWithLimits" << std::endl;
					co_return result;
				} catch (Error& e) {
					err = e;
				}
				if ((BAD_MAPPER && err.code() == error_code_mapper_bad_index) ||
				    (!SERVER_KNOBS->QUICK_GET_VALUE_FALLBACK && err.code() == error_code_quick_get_value_miss) ||
				    (!SERVER_KNOBS->QUICK_GET_KEY_VALUES_FALLBACK &&
				     err.code() == error_code_quick_get_key_values_miss)) {
					TraceEvent("GetMappedRangeWorkloadExpectedErrorDetected").error(err);
					co_return MappedRangeResult();
				} else if (err.code() == error_code_commit_proxy_memory_limit_exceeded ||
				           err.code() == error_code_operation_cancelled) {
					// requests have overwhelmed commit proxy, rest a bit
					co_await delay(FLOW_KNOBS->PREVENT_FAST_SPIN_DELAY);
					continue;
				} else {
					std::cout << "scan error " << err.what() << "  code is " << err.code() << std::endl;
					co_await tr->onError(err);
				}
				std::cout << "failed scanMappedRangeWithLimits" << std::endl;
			}
		}
	}

	// if sendFirstRequestIndefinitely is true, then this method would send the first request indefinitely
	// it is in order to test the metric
	Future<Void> submitSmallRequestIndefinitely(Database cx, int beginId, int endId, Key mapper) {
		Key beginTuple = Tuple().append(prefix).append(INDEX).append(indexKey(beginId)).getDataAsStandalone();
		KeySelector beginSelector = KeySelector(firstGreaterOrEqual(beginTuple));
		Key endTuple = Tuple().append(prefix).append(INDEX).append(indexKey(endId)).getDataAsStandalone();
		KeySelector endSelector = KeySelector(firstGreaterOrEqual(endTuple));
		int limit = 1;
		int byteLimit = 10000;
		while (true) {
			MappedRangeResult result = co_await scanMappedRangeWithLimits(
			    cx, beginSelector, endSelector, mapper, limit, byteLimit, beginId, false);
			if (result.empty()) {
				TraceEvent("EmptyResult");
			}
			// to avoid requests make proxy memory overwhelmed
			co_await delay(FLOW_KNOBS->PREVENT_FAST_SPIN_DELAY);
		}
	}

	Future<Void> scanMappedRange(Database cx, int beginId, int endId, Key mapper, bool allMissing = false) {
		Key beginTuple = Tuple::makeTuple(prefix, INDEX, indexKey(beginId)).getDataAsStandalone();
		KeySelector beginSelector = KeySelector(firstGreaterOrEqual(beginTuple));
		Key endTuple = Tuple::makeTuple(prefix, INDEX, indexKey(endId)).getDataAsStandalone();
		KeySelector endSelector = KeySelector(firstGreaterOrEqual(endTuple));
		int limit = 100;
		int byteLimit = deterministicRandom()->randomInt(1, 9) * 10000;
		int expectedBeginId = beginId;
		std::cout << "ByteLimit: " << byteLimit << " limit: " << limit
		          << " FRACTION_INDEX_BYTELIMIT_PREFETCH: " << SERVER_KNOBS->FRACTION_INDEX_BYTELIMIT_PREFETCH
		          << " MAX_PARALLEL_QUICK_GET_VALUE: " << SERVER_KNOBS->MAX_PARALLEL_QUICK_GET_VALUE << std::endl;
		while (true) {
			MappedRangeResult result = co_await scanMappedRangeWithLimits(
			    cx, beginSelector, endSelector, mapper, limit, byteLimit, expectedBeginId, allMissing);
			expectedBeginId += result.size();
			if (result.more) {
				if (result.empty()) {
					// This is usually not expected.
					std::cout << "not result but have more, try again" << std::endl;
				} else {
					int size = allMissing ? indexSize : (indexSize + recordSize);
					int expectedCnt = limit;
					int indexByteLimit = byteLimit * SERVER_KNOBS->FRACTION_INDEX_BYTELIMIT_PREFETCH;
					int indexCountByteLimit = indexByteLimit / indexSize + (indexByteLimit % indexSize != 0);
					int indexCount = std::min(limit, indexCountByteLimit);
					// result set cannot be larger than the number of index fetched
					ASSERT(result.size() <= indexCount);

					expectedCnt = std::min(expectedCnt, indexCount);
					int boundByRecord;
					if (SERVER_KNOBS->STRICTLY_ENFORCE_BYTE_LIMIT) {
						// might have 1 additional entry over the limit
						boundByRecord = byteLimit / size + (byteLimit % size != 0);
					} else {
						// might have 1 additional batch over the limit
						int roundSize = size * SERVER_KNOBS->MAX_PARALLEL_QUICK_GET_VALUE;
						int round = byteLimit / roundSize + (byteLimit % roundSize != 0);
						boundByRecord = round * SERVER_KNOBS->MAX_PARALLEL_QUICK_GET_VALUE;
					}
					expectedCnt = std::min(expectedCnt, boundByRecord);
					ASSERT_LE(result.size(), expectedCnt);
					beginSelector = KeySelector(firstGreaterThan(result.back().key));
				}
			} else {
				// No more, finished.
				break;
			}
		}
		ASSERT(expectedBeginId == endId);
	}

	void conflictWriteOnRecord(int conflictRecordId, Reference<TransactionWrapper>& tr) {
		Key writeKey;
		if (deterministicRandom()->random01() < 0.5) {
			// Concurrent write to the primary scanned range
			writeKey = indexEntryKey(conflictRecordId);
		} else {
			// Concurrent write to the underlying scanned ranges/keys
			if (SPLIT_RECORDS) {
				// Update one of the splits is sufficient.
				writeKey = recordKey(conflictRecordId, 0);
			} else {
				writeKey = recordKey(conflictRecordId);
			}
		}
		tr->set(writeKey, SOMETHING);
		std::cout << "conflict write to " << printable(writeKey) << std::endl;
	}

	Future<MappedRangeResult> runGetMappedRange(int beginId, int endId, Reference<TransactionWrapper>& tr) {
		Key mapper = getMapper(false);
		Key beginTuple = Tuple::makeTuple(prefix, INDEX, indexKey(beginId)).getDataAsStandalone();
		KeySelector beginSelector = KeySelector(firstGreaterOrEqual(beginTuple));
		Key endTuple = Tuple::makeTuple(prefix, INDEX, indexKey(endId)).getDataAsStandalone();
		KeySelector endSelector = KeySelector(firstGreaterOrEqual(endTuple));
		return tr->getMappedRange(beginSelector,
		                          endSelector,
		                          mapper,
		                          GetRangeLimits(GetRangeLimits::ROW_LIMIT_UNLIMITED),
		                          snapshot,
		                          Reverse::False);
	}

	// If another transaction writes to our read set (the scanned ranges) before we commit, the transaction should
	// fail.
	Future<Void> testSerializableConflicts() {
		std::cout << "testSerializableConflicts" << std::endl;

		while (true) {
			Reference<TransactionWrapper> tr1 = createTransaction();
			{
				Error err;
				try {
					MappedRangeResult result = co_await runGetMappedRange(5, 10, tr1);

					// Commit another transaction that has conflict writes.
					while (true) {
						Reference<TransactionWrapper> tr2 = createTransaction();
						{
							Error err;
							try {
								conflictWriteOnRecord(7, tr2);
								co_await tr2->commit();
								break;
							} catch (Error& e) {
								err = e;
							}
							std::cout << "tr2 error " << err.what() << std::endl;
							co_await tr2->onError(err);
						}
					}

					// Do some writes so that tr1 is not read-only.
					tr1->set(SOMETHING, SOMETHING);
					co_await tr1->commit();
					UNREACHABLE();
				} catch (Error& e) {
					err = e;
				}
				if (err.code() == error_code_not_committed) {
					std::cout << "tr1 failed because of conflicts (as expected)" << std::endl;
					TraceEvent("GetMappedRangeWorkloadExpectedErrorDetected").error(err);
					co_return;
				} else {
					std::cout << "tr1 error " << err.what() << std::endl;
					co_await tr1->onError(err);
				}
			}
		}
	}

	// checking the max storage queue length is bounded
	Future<Void> reportMetric(Database cx) {
		while (true) {
			StatusObject result = co_await StatusClient::statusFetcher(cx);
			StatusObjectReader statusObj(result);
			StatusObjectReader statusObjCluster;
			StatusObjectReader processesMap;
			int64_t queryQueueMax = 0;
			int waitInterval = 2;
			if (!statusObj.get("cluster", statusObjCluster)) {
				TraceEvent("NoCluster");
				co_await delay(waitInterval);
				continue;
			}

			if (!statusObjCluster.get("processes", processesMap)) {
				TraceEvent("NoProcesses");
				co_await delay(waitInterval);
				continue;
			}
			for (auto proc : processesMap.obj()) {
				StatusObjectReader process(proc.second);
				if (process.has("roles")) {
					StatusArray rolesArray = proc.second.get_obj()["roles"].get_array();
					for (StatusObjectReader role : rolesArray) {
						if (role["role"].get_str() == "storage") {
							role.get("query_queue_max", queryQueueMax);
							CODE_PROBE(queryQueueMax > 0, " SS query queue is non-empty");
							TraceEvent(SevDebug, "QueryQueueMax")
							    .detail("Value", queryQueueMax)
							    .detail("MaxLength", queueMaxLength);
							ASSERT(queryQueueMax < queueMaxLength);
						}
					}
				} else {
					TraceEvent("NoRoles");
				}
			}
			co_await delay(waitInterval);
		}
	}

	// If the same transaction writes to the read set (the scanned ranges) before reading, it should throw read your
	// write exception.
	Future<Void> testRYW() {
		std::cout << "testRYW" << std::endl;
		while (true) {
			Reference<TransactionWrapper> tr1 = createTransaction();
			{
				Error err;
				try {
					// Write something that will be read in getMappedRange.
					conflictWriteOnRecord(7, tr1);
					MappedRangeResult result = co_await runGetMappedRange(5, 10, tr1);
					UNREACHABLE();
				} catch (Error& e) {
					err = e;
				}
				if (err.code() == error_code_get_mapped_range_reads_your_writes) {
					std::cout << "tr1 failed because of read your writes (as expected)" << std::endl;
					TraceEvent("GetMappedRangeWorkloadExpectedErrorDetected").error(err);
					co_return;
				} else {
					std::cout << "tr1 error " << err.what() << std::endl;
					co_await tr1->onError(err);
				}
			}
		}
	}

	Future<Void> testMetric(Database cx, int beginId, int endId, Key mapper, int seconds) {
		while (true) {
			auto choice =
			    co_await race(reportMetric(cx), submitSmallRequestIndefinitely(cx, 10, 490, mapper), delay(seconds));
			if (choice.index() == 0) {

				TraceEvent(SevError, "Error: ReportMetric has ended");
				co_return;
			} else if (choice.index() == 1) {

				TraceEvent(SevError, "Error: submitSmallRequestIndefinitely has ended");
				co_return;
			} else if (choice.index() == 2) {

				co_return;
			} else {
				UNREACHABLE();
			}
		}
	}

	Future<Void> checkEmptyMappedRangeDoesNotConflict(Database cx,
	                                                  KeySelector begin,
	                                                  KeySelector end,
	                                                  Key mapper,
	                                                  GetRangeLimits limits) {
		while (true) {
			ReadYourWritesTransaction reader(cx);
			Transaction writer(cx);
			Error err;
			try {
				co_await reader.getReadVersion();
				MappedRangeResult result =
				    co_await reader.getMappedRange(begin, end, mapper, limits, Snapshot::False, Reverse::False);
				ASSERT(result.empty());
				ASSERT(!result.more);

				writer.set(indexEntryKey(15), EMPTY);
				co_await writer.commit();
				reader.set("mapped-range-empty-no-conflict"_sr, "written"_sr);
				co_await reader.commit();
				co_return;
			} catch (Error& e) {
				err = e;
			}
			ASSERT_NE(err.code(), error_code_not_committed);
			co_await reader.onError(err);
		}
	}

	Future<Void> checkPointMapper(Database cx, int targetSplit) {
		// Use the splits as index entries so that both the key and the nonempty
		// value of interior rows must survive the mapping.
		Key mapper = Tuple::makeTuple(prefix, RECORD, "{K[2]}"_sr, targetSplit).pack();
		Transaction tr(cx);
		while (true) {
			Error err;
			try {
				int split = 0;
				while (split < SPLIT_SIZE) {
					auto rows = co_await tr.getMappedRange(firstGreaterOrEqual(recordKey(10, split)),
					                                       firstGreaterOrEqual(recordKey(11, 0)),
					                                       mapper,
					                                       GetRangeLimits(SPLIT_SIZE),
					                                       Snapshot::True,
					                                       Reverse::False);
					ASSERT(!rows.empty());
					for (const auto& row : rows) {
						ASSERT(row.key == recordKey(10, split));
						ASSERT(row.value == recordValue(10, split));
						const auto* point = std::get_if<GetValueReqAndResultRef>(&row.reqAndResult);
						ASSERT(point && point->key == recordKey(10, targetSplit));
						ASSERT(point->result.present() == (targetSplit < SPLIT_SIZE));
						if (point->result.present()) {
							ASSERT(point->result.get() == recordValue(10, targetSplit));
						}
						++split;
					}
					ASSERT(rows.more || split == SPLIT_SIZE);
				}
				co_return;
			} catch (Error& e) {
				err = e;
			}
			co_await tr.onError(err);
		}
	}

	Future<Void> checkReverseMappedShardConflict(Database cx, Key mapper) {
		Database readerCx = cx->clone();
		for (int id = 500;; ++id) {
			Key boundary = Tuple::makeTuple(prefix, INDEX, indexKey(id)).pack();
			Key insertKey = Tuple::makeTuple(prefix, INDEX, indexKey(id), ""_sr).pack();
			Key row = indexEntryKey(id);
			Key end = keyAfter(row);
			KeyRangeRef shard(boundary, end);
			Transaction setup(readerCx);
			ReadYourWritesTransaction reader(readerCx);
			Error err;
			try {
				if ((co_await setup.get(insertKey)).present()) {
					continue;
				}
				setup.set(row, EMPTY);
				co_await setup.commit();
				auto location = readerCx->getCachedLocation(insertKey);
				if (!location.present() || !location.get().range.contains(shard)) {
					continue;
				}
				// Give only this reader a shard boundary below its lowest index row.
				readerCx->invalidateCache(insertKey);
				readerCx->locationCache.insert(shard, location.get().locations);
				MappedRangeResult page = co_await reader.getMappedRange(lastLessThan(allKeys.begin),
				                                                        firstGreaterOrEqual(end),
				                                                        mapper,
				                                                        GetRangeLimits(100, 100000),
				                                                        Snapshot::False,
				                                                        Reverse::True);
				auto currentLocation = readerCx->getCachedLocation(insertKey);
				if (!currentLocation.present() || currentLocation.get().range != shard) {
					continue; // A location refresh replaced the narrower cache entry.
				}
				ASSERT(page.more && !page.readToBegin);
				ASSERT_EQ(page.size(), 1);
				ASSERT_EQ(page.front().key, row);
				ASSERT(page.readThrough.present() && page.readThrough.get() == boundary);

				Transaction writer(cx);
				writer.set(insertKey, EMPTY);
				co_await writer.commit();
				reader.set("mapped-range-reverse-conflict"_sr, SOMETHING);
				ErrorOr<Void> commit = co_await errorOr(reader.commit());
				ASSERT(commit.isError());
				if (commit.getError().code() == error_code_not_committed) {
					co_return;
				}
				err = commit.getError();
			} catch (Error& e) {
				err = e;
			}
			co_await reader.onError(err);
		}
	}

	Future<Void> checkUnsupportedMappedRange(Database cx,
	                                         Key begin,
	                                         Key end,
	                                         Key mapper,
	                                         Snapshot snapshot,
	                                         bool readYourWritesDisabled) {
		bool rejected = false;
		try {
			ReadYourWritesTransaction tr(cx);
			if (readYourWritesDisabled) {
				tr.setOption(FDBTransactionOptions::READ_YOUR_WRITES_DISABLE);
			}
			co_await tr.getMappedRange(KeySelector(firstGreaterOrEqual(begin), begin.arena()),
			                           KeySelector(firstGreaterOrEqual(end), end.arena()),
			                           mapper,
			                           GetRangeLimits(/*rowLimit=*/100, /*byteLimit=*/100000),
			                           snapshot,
			                           Reverse::False);
		} catch (Error& e) {
			if (e.code() != error_code_unsupported_operation) {
				throw;
			}
			rejected = true;
		}
		ASSERT(rejected);
	}

	Future<Void> checkMappedSelectorBoundaries(Database cx, Key mapper) {
		Key begin = indexEntryKey(10);
		Key end = indexEntryKey(20);
		co_await checkMappedSelectorRange(cx,
		                                  KeySelector(firstGreaterThan(begin), begin.arena()),
		                                  KeySelector(firstGreaterThan(end), end.arena()),
		                                  mapper,
		                                  /*expectedBeginId=*/11,
		                                  /*expectedEndId=*/21);
		co_await checkMappedSelectorRange(cx,
		                                  KeySelector(firstGreaterOrEqual(begin) + 2, begin.arena()),
		                                  KeySelector(firstGreaterOrEqual(end) - 2, end.arena()),
		                                  mapper,
		                                  /*expectedBeginId=*/12,
		                                  /*expectedEndId=*/18);

		co_await checkEmptyMappedRangeDoesNotConflict(cx,
		                                              KeySelector(firstGreaterOrEqual(begin), begin.arena()),
		                                              KeySelector(firstGreaterOrEqual(end), end.arena()),
		                                              mapper,
		                                              GetRangeLimits(/*rowLimit=*/0, /*byteLimit=*/1000));
		co_await checkEmptyMappedRangeDoesNotConflict(cx,
		                                              KeySelector(firstGreaterThan(end), end.arena()),
		                                              KeySelector(firstGreaterOrEqual(begin), begin.arena()),
		                                              mapper,
		                                              GetRangeLimits(/*rowLimit=*/100, /*byteLimit=*/100000));

		co_await checkUnsupportedMappedRange(cx, begin, end, mapper, Snapshot::True, /*readYourWritesDisabled=*/false);
		co_await checkUnsupportedMappedRange(cx, begin, end, mapper, Snapshot::False, /*readYourWritesDisabled=*/true);

		bool specialKeyRejected = false;
		try {
			ReadYourWritesTransaction tr(cx);
			co_await tr.getMappedRange(KeySelector(firstGreaterOrEqual(specialKeys.begin)),
			                           KeySelector(firstGreaterOrEqual(specialKeys.end)),
			                           mapper,
			                           GetRangeLimits(/*rowLimit=*/100, /*byteLimit=*/100000),
			                           Snapshot::False,
			                           Reverse::False);
		} catch (Error& e) {
			if (e.code() != error_code_client_invalid_operation) {
				throw;
			}
			specialKeyRejected = true;
		}
		ASSERT(specialKeyRejected);
		co_return;
	}

	Future<Void> checkMappedSelectorRange(Database cx,
	                                      KeySelector begin,
	                                      KeySelector end,
	                                      Key mapper,
	                                      int expectedBeginId,
	                                      int expectedEndId) {
		int expectedId = expectedBeginId;
		while (true) {
			MappedRangeResult result = co_await scanMappedRangeWithLimits(cx,
			                                                              begin,
			                                                              end,
			                                                              mapper,
			                                                              /*limit=*/100,
			                                                              /*byteLimit=*/100000,
			                                                              expectedId,
			                                                              /*allMissing=*/false);
			expectedId += result.size();
			ASSERT_LE(expectedId, expectedEndId);
			if (!result.more) {
				break;
			}
			if (result.readThrough.present()) {
				begin = KeySelector(firstGreaterOrEqual(result.readThrough.get()), result.arena());
			} else {
				ASSERT(!result.empty());
				begin = KeySelector(firstGreaterThan(result.back().key), result.arena());
			}
		}
		ASSERT_EQ(expectedId, expectedEndId);
	}

	Future<Void> _start(Database cx) {
		TraceEvent("GetMappedRangeWorkloadConfig").detail("BadMapper", BAD_MAPPER);

		// TODO: Use toml to config
		co_await fillInRecords(cx, 500);
		co_await checkPointMapper(cx, 0);
		co_await checkPointMapper(cx, SPLIT_SIZE);
		co_await checkReverseMappedShardConflict(cx, getMapper(false));

		if (transactionType == NATIVE) {
			snapshot = Snapshot::True;
		} else if (transactionType == READ_YOUR_WRITES) {
			snapshot = Snapshot::False;
			co_await checkMappedSelectorBoundaries(cx, getMapper(false));
			const double rand = deterministicRandom()->random01();
			if (rand < 0.1) {
				co_await testSerializableConflicts();
				co_return;
			} else if (rand < 0.2) {
				co_await testRYW();
				co_return;
			} else {
				// Test the happy path where there is no conflicts or RYW
			}
		} else {
			UNREACHABLE();
		}
		if (transactionType == NATIVE) {
			co_await checkMappedSelectorBoundaries(cx, getMapper(false));
		}

		std::cout << "Test configuration: transactionType:" << transactionType << " snapshot:" << snapshot
		          << "bad_mapper:" << BAD_MAPPER << std::endl;

		Key mapper = getMapper(false);
		// The scanned range cannot be too large to hit get_mapped_key_values_has_more. We have a unit validating the
		// error is thrown when the range is large.
		bool originalStrictlyEnforeByteLimit = SERVER_KNOBS->STRICTLY_ENFORCE_BYTE_LIMIT;
		(const_cast<ServerKnobs*>(SERVER_KNOBS))->STRICTLY_ENFORCE_BYTE_LIMIT = deterministicRandom()->coinflip();
		co_await scanMappedRange(cx, 10, 490, mapper);
		co_await testMetric(cx, 10, 490, mapper, checkStorageQueueSeconds);

		// reset it to default
		(const_cast<ServerKnobs*>(SERVER_KNOBS))->STRICTLY_ENFORCE_BYTE_LIMIT = originalStrictlyEnforeByteLimit;
	}

	Key getMapper(bool mapperForAllMissing) {
		Tuple mapperTuple;
		if (BAD_MAPPER) {
			mapperTuple << prefix << RECORD << "{K[xxx]}"_sr;
		} else {
			mapperTuple << prefix << RECORD << (mapperForAllMissing ? "{K[2]}"_sr : "{K[3]}"_sr);
			if (SPLIT_RECORDS) {
				mapperTuple << "{...}"_sr;
			}
		}
		Key mapper = mapperTuple.getDataAsStandalone();
		return mapper;
	}

	Future<bool> check(Database const& cx) override { return true; }

	void getMetrics(std::vector<PerfMetric>& m) override {}
};

WorkloadFactory<GetMappedRangeWorkload> GetMappedRangeWorkloadFactory;
