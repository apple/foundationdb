/*
 * RocksDBCheckpointUtils.cpp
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

#include "fdbserver/checkpoint/RocksDBCheckpointUtils.h"

#ifdef WITH_ROCKSDB
#include <rocksdb/db.h>
#include <rocksdb/env.h>
#include <rocksdb/file_checksum.h>
#include <rocksdb/options.h>
#include <rocksdb/slice.h>
#include <rocksdb/slice_transform.h>
#include <rocksdb/sst_file_reader.h>
#include <rocksdb/types.h>
#include <rocksdb/version.h>
#include "fdbserver/core/FDBRocksDBVersion.h"
#endif // WITH_ROCKSDB

#include "fdbclient/FDBTypes.h"
#include "fdbclient/NativeAPI.h"
#include "fdbserver/core/MutationTracking.h"
#include "fdbclient/StorageCheckpoint.h"
#include "fdbserver/CoroFlow.h"
#include "fdbserver/core/Knobs.h"
#include "flow/IThreadPool.h"
#include "flow/Platform.h"
#include "flow/ThreadHelper.h"
#include "flow/Trace.h"
#include "flow/UnitTest.h"
#include "flow/flow.h"
#include "flow/xxhash.h"

#ifdef WITH_ROCKSDB

// Enforcing rocksdb version.
static_assert((ROCKSDB_MAJOR == FDB_ROCKSDB_MAJOR && ROCKSDB_MINOR == FDB_ROCKSDB_MINOR &&
               ROCKSDB_PATCH == FDB_ROCKSDB_PATCH),
              "Unsupported rocksdb version.");

rocksdb::LiveFileMetaData toRocksDBLiveFileMetaData(const LiveFileMetaData& fileMetaData) {
	rocksdb::LiveFileMetaData liveFileMetaData;
	liveFileMetaData.relative_filename = fileMetaData.relative_filename;
	liveFileMetaData.directory = fileMetaData.directory;
	liveFileMetaData.file_number = fileMetaData.file_number;
	liveFileMetaData.file_type = static_cast<rocksdb::FileType>(fileMetaData.file_type);
	liveFileMetaData.size = fileMetaData.size;
	liveFileMetaData.temperature = static_cast<rocksdb::Temperature>(fileMetaData.temperature);
	liveFileMetaData.file_checksum = fileMetaData.file_checksum;
	liveFileMetaData.file_checksum_func_name = fileMetaData.file_checksum_func_name;
	liveFileMetaData.smallest_seqno = fileMetaData.smallest_seqno;
	liveFileMetaData.largest_seqno = fileMetaData.largest_seqno;
	liveFileMetaData.smallestkey = fileMetaData.smallestkey;
	liveFileMetaData.largestkey = fileMetaData.largestkey;
	liveFileMetaData.num_reads_sampled = fileMetaData.num_reads_sampled;
	liveFileMetaData.being_compacted = fileMetaData.being_compacted;
	liveFileMetaData.num_entries = fileMetaData.num_entries;
	liveFileMetaData.num_deletions = fileMetaData.num_deletions;
	liveFileMetaData.oldest_blob_file_number = fileMetaData.oldest_blob_file_number;
	liveFileMetaData.oldest_ancester_time = fileMetaData.oldest_ancester_time;
	liveFileMetaData.file_creation_time = fileMetaData.file_creation_time;
	liveFileMetaData.epoch_number = fileMetaData.epoch_number;
	liveFileMetaData.name = fileMetaData.name;
	liveFileMetaData.db_path = fileMetaData.db_path;
	liveFileMetaData.column_family_name = fileMetaData.column_family_name;
	liveFileMetaData.level = fileMetaData.level;
	return liveFileMetaData;
}

LiveFileMetaData fromRocksDBLiveFileMetaData(const rocksdb::LiveFileMetaData& fileMetaData) {
	LiveFileMetaData liveFileMetaData;
	liveFileMetaData.relative_filename = fileMetaData.relative_filename;
	liveFileMetaData.directory = fileMetaData.directory;
	liveFileMetaData.file_number = fileMetaData.file_number;
	liveFileMetaData.file_type = static_cast<int>(fileMetaData.file_type);
	liveFileMetaData.size = fileMetaData.size;
	liveFileMetaData.temperature = static_cast<uint8_t>(fileMetaData.temperature);
	liveFileMetaData.file_checksum = fileMetaData.file_checksum;
	liveFileMetaData.file_checksum_func_name = fileMetaData.file_checksum_func_name;
	liveFileMetaData.smallest_seqno = fileMetaData.smallest_seqno;
	liveFileMetaData.largest_seqno = fileMetaData.largest_seqno;
	liveFileMetaData.smallestkey = fileMetaData.smallestkey;
	liveFileMetaData.largestkey = fileMetaData.largestkey;
	liveFileMetaData.num_reads_sampled = fileMetaData.num_reads_sampled;
	liveFileMetaData.being_compacted = fileMetaData.being_compacted;
	liveFileMetaData.num_entries = fileMetaData.num_entries;
	liveFileMetaData.num_deletions = fileMetaData.num_deletions;
	liveFileMetaData.oldest_blob_file_number = fileMetaData.oldest_blob_file_number;
	liveFileMetaData.oldest_ancester_time = fileMetaData.oldest_ancester_time;
	liveFileMetaData.file_creation_time = fileMetaData.file_creation_time;
	liveFileMetaData.epoch_number = fileMetaData.epoch_number;
	liveFileMetaData.name = fileMetaData.name;
	liveFileMetaData.db_path = fileMetaData.db_path;
	liveFileMetaData.column_family_name = fileMetaData.column_family_name;
	liveFileMetaData.level = fileMetaData.level;
	return liveFileMetaData;
}

namespace {

using DB = rocksdb::DB*;
using CF = rocksdb::ColumnFamilyHandle*;

const KeyRef persistVersion = "\xff\xffVersion"_sr;
const KeyRef readerInitialized = "\xff\xff/ReaderInitialized"_sr;
const std::string checkpointCf = "RocksDBCheckpoint";
const std::string checkpointReaderSubDir = "/reader";
const std::string rocksDefaultCf = "default";

rocksdb::ExportImportFilesMetaData getMetaData(const CheckpointMetaData& checkpoint) {
	rocksdb::ExportImportFilesMetaData metaData;
	if (checkpoint.getFormat() != DataMoveRocksCF) {
		return metaData;
	}

	RocksDBColumnFamilyCheckpoint rocksCF = getRocksCF(checkpoint);
	metaData.db_comparator_name = rocksCF.dbComparatorName;

	for (const LiveFileMetaData& fileMetaData : rocksCF.sstFiles) {
		rocksdb::LiveFileMetaData liveFileMetaData = toRocksDBLiveFileMetaData(fileMetaData);
		liveFileMetaData.smallest = fileMetaData.smallest;
		liveFileMetaData.largest = fileMetaData.largest;
		liveFileMetaData.file_type = rocksdb::kTableFile;
		metaData.files.push_back(liveFileMetaData);
	}

	return metaData;
}

rocksdb::Slice toSlice(StringRef s) {
	return rocksdb::Slice(reinterpret_cast<const char*>(s.begin()), s.size());
}

StringRef toStringRef(rocksdb::Slice s) {
	return StringRef(reinterpret_cast<const uint8_t*>(s.data()), s.size());
}

rocksdb::ColumnFamilyOptions getCFOptions() {
	rocksdb::ColumnFamilyOptions options;
	return options;
}

rocksdb::Options getOptions() {
	rocksdb::Options options({}, getCFOptions());
	options.create_if_missing = true;
	options.db_log_dir = g_network->isSimulated() ? "" : SERVER_KNOBS->LOG_DIRECTORY;
	return options;
}

// Set some useful defaults desired for all reads.
rocksdb::ReadOptions getReadOptions() {
	rocksdb::ReadOptions options;
	options.background_purge_on_iterator_cleanup = true;
	options.auto_prefix_mode = (SERVER_KNOBS->SHARDED_ROCKSDB_PREFIX_LEN > 0);
	return options;
}

void logRocksDBError(const rocksdb::Status& status, const std::string& method, const UID& logId) {
	auto level = status.IsTimedOut() ? SevWarn : SevError;
	TraceEvent e(level, "RocksDBCheckpointReaderError", logId);
	e.detail("Error", status.ToString()).detail("Method", method).detail("RocksDBSeverity", status.severity());
	if (status.IsIOError()) {
		e.detail("SubCode", status.subcode());
	}
}

Error statusToError(const rocksdb::Status& s, int fallbackCode = error_code_unknown_error) {
	if (s.IsIOError()) {
		return io_error();
	} else if (s.IsTimedOut()) {
		return transaction_too_old();
	} else {
		return Error(fallbackCode);
	}
}

Error sstReadError(const rocksdb::Status& status) {
	if (status.IsCorruption()) {
		return file_corrupt();
	}
	return statusToError(status, error_code_operation_failed);
}

// Fetch a single sst file from storage server. The progress is checkpointed via cFun.
Future<int64_t> doFetchCheckpointFile(Database cx,
                                      std::string remoteFile,
                                      std::string localFile,
                                      UID ssId,
                                      UID checkpointId,
                                      int maxRetries = 3) {
	Transaction tr(cx);
	StorageServerInterface ssi;
	while (true) {
		Error err;
		try {
			tr.setOption(FDBTransactionOptions::READ_SYSTEM_KEYS);
			Optional<Value> ss = co_await tr.get(serverListKeyFor(ssId));
			if (!ss.present()) {
				throw checkpoint_not_found();
			}
			ssi = decodeServerListValue(ss.get());
			break;
		} catch (Error& e) {
			err = e;
		}
		co_await tr.onError(err);
	}

	int attempt = 0;
	int64_t offset = 0;
	Reference<IAsyncFile> asyncFile;
	while (true) {
		offset = 0;
		Error err;
		try {
			asyncFile = Reference<IAsyncFile>();
			++attempt;
			TraceEvent(SevDebug, "FetchCheckpointFileBegin")
			    .detail("RemoteFile", remoteFile)
			    .detail("LocalFile", localFile)
			    .detail("TargetUID", ssId)
			    .detail("CheckpointId", checkpointId)
			    .detail("Attempt", attempt);

			co_await IAsyncFileSystem::filesystem()->deleteFile(localFile, true);
			const int64_t flags = IAsyncFile::OPEN_ATOMIC_WRITE_AND_CREATE | IAsyncFile::OPEN_READWRITE |
			                      IAsyncFile::OPEN_CREATE | IAsyncFile::OPEN_UNCACHED | IAsyncFile::OPEN_NO_AIO;
			asyncFile = co_await IAsyncFileSystem::filesystem()->open(localFile, flags, 0666);

			ReplyPromiseStream<FetchCheckpointReply> stream =
			    ssi.fetchCheckpoint.getReplyStream(FetchCheckpointRequest(checkpointId, remoteFile));
			TraceEvent(SevDebug, "FetchCheckpointFileReceivingData")
			    .detail("RemoteFile", remoteFile)
			    .detail("LocalFile", localFile)
			    .detail("TargetUID", ssId)
			    .detail("CheckpointId", checkpointId)
			    .detail("Attempt", attempt);
			while (true) {
				FetchCheckpointReply rep = co_await stream.getFuture();
				co_await asyncFile->write(rep.data.begin(), rep.data.size(), offset);
				co_await asyncFile->flush();
				offset += rep.data.size();
			}
		} catch (Error& e) {
			err = e;
		}
		if (err.code() == error_code_actor_cancelled) {
			throw err;
		} else if (err.code() != error_code_end_of_stream) {
			TraceEvent(SevWarnAlways, "FetchCheckpointFileError")
			    .errorUnsuppressed(err)
			    .detail("RemoteFile", remoteFile)
			    .detail("LocalFile", localFile)
			    .detail("TargetUID", ssId)
			    .detail("CheckpointId", checkpointId)
			    .detail("Attempt", attempt);
			if (attempt >= maxRetries) {
				throw err;
			}
		} else {
			co_await asyncFile->sync();
			int64_t fileSize = co_await asyncFile->size();
			TraceEvent(SevDebug, "FetchCheckpointFileEnd")
			    .detail("RemoteFile", remoteFile)
			    .detail("LocalFile", localFile)
			    .detail("TargetUID", ssId)
			    .detail("CheckpointId", checkpointId)
			    .detail("Attempt", attempt)
			    .detail("FileSize", fileSize);
			co_return fileSize;
		}
	}
}

Future<Void> fetchCheckpointBytesSampleFile(Database cx,
                                            std::shared_ptr<CheckpointMetaData> metaData,
                                            std::string dir,
                                            std::function<Future<Void>(const CheckpointMetaData&)> cFun,
                                            int maxRetries = 3) {
	ASSERT(metaData->bytesSampleFile.present());
	std::string localFile = joinPath(dir, metaData->checkpointID.toString() + "_metadata_bytes.sst");
	TraceEvent(SevDebug, "FetchCheckpointByteSampleBegin")
	    .detail("Checkpoint", metaData->toString())
	    .detail("LocalFile", localFile);

	ASSERT(!metaData->src.empty());
	UID ssId = metaData->src.front();

	co_await doFetchCheckpointFile(cx, metaData->bytesSampleFile.get(), localFile, ssId, metaData->checkpointID);
	metaData->bytesSampleFile = localFile;
	if (cFun) {
		co_await cFun(*metaData);
	}
}

// RocksDBColumnFamilyReader reads a RocksDB checkpoint, and returns the key-value pairs via nextKeyValues.
class RocksDBColumnFamilyReader : public ICheckpointReader {
public:
	class RocksCfCheckpointIterator : public ICheckpointIterator {
	public:
		RocksCfCheckpointIterator(RocksDBColumnFamilyReader* reader, const KeyRange& range, const UID& logId)
		  : reader(reader), range(range), logId(logId) {
			ASSERT(reader != nullptr);
			ASSERT(reader->db != nullptr);
			ASSERT(reader->cf != nullptr);
			this->beginSlice = toSlice(this->range.begin);
			this->endSlice = toSlice(this->range.end);
			rocksdb::ReadOptions options = getReadOptions();
			options.iterate_lower_bound = &beginSlice;
			options.iterate_upper_bound = &endSlice;
			options.fill_cache = false; // Optimized for bulk scan.
			options.readahead_size = SERVER_KNOBS->ROCKSDB_CHECKPOINT_READ_AHEAD_SIZE;
			// Note: ROCKSDB_SET_READ_TIMEOUT is false in simulation. If turned on, this code could lead to
			// non-deterministic simulation because of db->GetEnv()->NowMicros().
			if (SERVER_KNOBS->ROCKSDB_SET_READ_TIMEOUT) {
				const uint64_t deadlineMicros =
				    reader->db->GetEnv()->NowMicros() + SERVER_KNOBS->ROCKSDB_READ_CHECKPOINT_TIMEOUT * 1000000;
				options.deadline = std::chrono::microseconds(deadlineMicros);
			}
			this->iterator = std::unique_ptr<rocksdb::Iterator>(reader->db->NewIterator(options, reader->cf));
			iterator->Seek(this->beginSlice);
		}

		~RocksCfCheckpointIterator() override { this->reader->numIter--; }

		Future<RangeResult> nextBatch(const int rowLimit, const int ByteLimit) override;

		rocksdb::Iterator* getIterator() { return iterator.get(); }

		const rocksdb::Slice& end() const { return this->endSlice; }

	private:
		RocksDBColumnFamilyReader* const reader;
		const KeyRange range;
		rocksdb::Slice beginSlice;
		rocksdb::Slice endSlice;
		std::unique_ptr<rocksdb::Iterator> iterator;
		const UID logId;
	};

	class DummyRocksDBCheckpointIterator : public ICheckpointIterator {
	public:
		explicit DummyRocksDBCheckpointIterator(const UID& logId) : logId(logId) {}

		~DummyRocksDBCheckpointIterator() override = default;

		Future<RangeResult> nextBatch(const int rowLimit, const int ByteLimit) override { throw end_of_stream(); }

	private:
		const UID logId;
	};

	RocksDBColumnFamilyReader(const CheckpointMetaData& checkpoint, UID logId);

	Future<Void> init(StringRef token) override;

	Future<RangeResult> nextKeyValues(const int rowLimit, const int byteLimit) override { throw not_implemented(); }

	Future<Standalone<StringRef>> nextChunk(const int byteLimit) override { throw not_implemented(); }

	Future<Void> close() override { return doClose(this); }

	std::unique_ptr<ICheckpointIterator> getIterator(KeyRange range) override;

	bool inUse() const override { return this->numIter > 0; }

private:
	struct Reader : IThreadPoolReceiver {
		struct OpenAction : TypedAction<Reader, OpenAction> {
			explicit OpenAction(CheckpointMetaData checkpoint) : checkpoint(std::move(checkpoint)) {}

			double getTimeEstimate() const override { return SERVER_KNOBS->COMMIT_TIME_ESTIMATE; }

			const CheckpointMetaData checkpoint;
			ThreadReturnPromise<Void> done;
		};

		struct CloseAction : TypedAction<Reader, CloseAction> {
			CloseAction(std::string path, bool deleteOnClose) : path(path), deleteOnClose(deleteOnClose) {}
			double getTimeEstimate() const override { return SERVER_KNOBS->COMMIT_TIME_ESTIMATE; }

			std::string path;
			bool deleteOnClose;
			ThreadReturnPromise<Void> done;
		};

		struct ReadRangeAction : TypedAction<Reader, ReadRangeAction>, FastAllocated<ReadRangeAction> {
			ReadRangeAction(int rowLimit, int byteLimit, RocksCfCheckpointIterator* iterator)
			  : rowLimit(rowLimit), byteLimit(byteLimit), iterator(iterator), startTime(timer_monotonic()) {}

			double getTimeEstimate() const override { return SERVER_KNOBS->READ_RANGE_TIME_ESTIMATE; }

			const int rowLimit, byteLimit;
			RocksCfCheckpointIterator* const iterator;
			const double startTime;
			ThreadReturnPromise<RangeResult> result;
		};

		explicit Reader(DB& db, CF& cf, std::vector<rocksdb::ColumnFamilyHandle*>& handles, const UID& logId);
		~Reader() override = default;

		void init() override {}

		void action(OpenAction& a);

		void action(CloseAction& a);

		void action(ReadRangeAction& a);

		rocksdb::Status tryOpenForRead(const std::string& path);

		rocksdb::Status importCheckpoint(const std::string& path, const CheckpointMetaData& checkpoint);

		rocksdb::Status closeInternal(const std::string& path, const bool deleteOnClose);

		DB& db;
		CF& cf;
		std::vector<rocksdb::ColumnFamilyHandle*>& handles;
		double readRangeTimeout;
		const UID logId;
	};

	Future<RangeResult> nextBatch(const int rowLimit, const int byteLimit, RocksCfCheckpointIterator* iterator);

	static Future<Void> doClose(RocksDBColumnFamilyReader* self);

	DB db = nullptr;
	CF cf = nullptr;
	std::vector<rocksdb::ColumnFamilyHandle*> handles;
	std::string path;
	const UID logId;
	Version version;
	CheckpointMetaData checkpoint;
	Reference<IThreadPool> threads;
	Future<Void> openFuture;
	int numIter;
	bool empty;
};

Future<RangeResult> RocksDBColumnFamilyReader::RocksCfCheckpointIterator::nextBatch(const int rowLimit,
                                                                                    const int ByteLimit) {
	return this->reader->nextBatch(rowLimit, ByteLimit, this);
}

RocksDBColumnFamilyReader::RocksDBColumnFamilyReader(const CheckpointMetaData& checkpoint, UID logId)
  : logId(logId), checkpoint(checkpoint), numIter(0) {
	if (g_network->isSimulated()) {
		threads = CoroThreadPool::createThreadPool();
	} else {
		threads = createGenericThreadPool();
	}
	for (int i = 0; i < SERVER_KNOBS->ROCKSDB_CHECKPOINT_READER_PARALLELISM; ++i) {
		threads->addThread(new Reader(db, cf, handles, logId), "fdb-rocks-cr");
	}
	if (checkpoint.getFormat() == DataMoveRocksCF) {
		const RocksDBColumnFamilyCheckpoint rocksCF = getRocksCF(checkpoint);
		this->empty = rocksCF.sstFiles.empty();
	} else {
		this->empty = false;
	}
}

Future<Void> RocksDBColumnFamilyReader::init(StringRef token) {
	if (openFuture.isValid()) {
		return openFuture;
	}

	if (this->empty) {
		return Void();
	}

	auto a = std::make_unique<Reader::OpenAction>(this->checkpoint);
	openFuture = a->done.getFuture();
	threads->post(a.release());
	return openFuture;
}

Future<RangeResult> RocksDBColumnFamilyReader::nextBatch(const int rowLimit,
                                                         const int byteLimit,
                                                         RocksCfCheckpointIterator* iterator) {
	auto a = std::make_unique<Reader::ReadRangeAction>(rowLimit, byteLimit, iterator);
	auto res = a->result.getFuture();
	threads->post(a.release());
	return res;
}

std::unique_ptr<ICheckpointIterator> RocksDBColumnFamilyReader::getIterator(KeyRange range) {
	++this->numIter;
	if (this->empty) {
		return std::unique_ptr<ICheckpointIterator>(new DummyRocksDBCheckpointIterator(logId));
	} else {
		return std::unique_ptr<ICheckpointIterator>(new RocksCfCheckpointIterator(this, range, logId));
	}
}

RocksDBColumnFamilyReader::Reader::Reader(DB& db,
                                          CF& cf,
                                          std::vector<rocksdb::ColumnFamilyHandle*>& handles,
                                          const UID& logId)
  : db(db), cf(cf), handles(handles), logId(logId) {}

void RocksDBColumnFamilyReader::Reader::action(RocksDBColumnFamilyReader::Reader::OpenAction& a) {
	TraceEvent(SevDebug, "RocksDBCheckpointReaderInitBegin", logId).detail("Checkpoint", a.checkpoint.toString());
	ASSERT(cf == nullptr);

	const CheckpointMetaData& checkpoint = a.checkpoint;
	const CheckpointFormat format = checkpoint.getFormat();
	if (format != DataMoveRocksCF) {
		TraceEvent(SevDebug, "RocksDBCheckpointReaderError", logId).detail("InvalidFormat", checkpoint.toString());
		a.done.sendError(not_implemented());
		return;
	}

	RocksDBColumnFamilyCheckpoint rocksCF = getRocksCF(checkpoint);
	ASSERT(!rocksCF.sstFiles.empty());
	const std::vector<std::string> files = platform::listFiles(rocksCF.sstFiles.front().db_path);
	TraceEvent(SevDebug, "RocksDBColumnFamilyReaderInputFiles", logId).detail("Files", describe(files));
	const std::string path = joinPath(rocksCF.sstFiles.front().db_path, checkpointReaderSubDir);

	// Try to read the existing DB, the checkpoint could have been imported already.
	rocksdb::Status status = tryOpenForRead(path);

	// Existing DB is not ready to use, redo checkpoint import.
	if (!status.ok()) {
		TraceEvent(SevDebug, "RocksDBCheckpointOpenForReadFailed", logId)
		    .detail("Status", status.ToString())
		    .detail("Path", path);
		platform::eraseDirectoryRecursive(path);
		status = importCheckpoint(path, checkpoint);
		if (status.ok()) {
			status = tryOpenForRead(path);
		}
	}

	if (!status.ok()) {
		a.done.sendError(checkpoint_not_found());
		return;
	}

	TraceEvent(SevDebug, "RocksDBCheckpointReaderInitEnd", logId)
	    .detail("Path", path)
	    .detail("ColumnFamily", cf->GetName());
	// Readiness lets another thread close the column family, so finish accessing it before publishing.
	a.done.send(Void());
}

void RocksDBColumnFamilyReader::Reader::action(RocksDBColumnFamilyReader::Reader::CloseAction& a) {
	closeInternal(a.path, a.deleteOnClose);
	a.done.send(Void());
}

void RocksDBColumnFamilyReader::Reader::action(RocksDBColumnFamilyReader::Reader::ReadRangeAction& a) {
	TraceEvent(SevDebug, "RocksDBCheckpointReaderReadRangeBegin", logId);
	ASSERT(a.iterator != nullptr);

	RangeResult result;
	if (a.rowLimit == 0 || a.byteLimit == 0) {
		a.result.send(result);
		return;
	}

	// For now, only forward scan is supported.
	ASSERT(a.rowLimit > 0);

	rocksdb::Iterator* iter = a.iterator->getIterator();
	int accumulatedBytes = 0;
	rocksdb::Status s;
	while (iter->Valid() && iter->key().compare(a.iterator->end()) < 0) {
		KeyValueRef kv(toStringRef(iter->key()), toStringRef(iter->value()));
		accumulatedBytes += sizeof(KeyValueRef) + kv.expectedSize();
		result.push_back_deep(result.arena(), kv);
		iter->Next();
		if (result.size() >= a.rowLimit || accumulatedBytes >= a.byteLimit) {
			break;
		}
	}

	s = iter->status();

	if (!s.ok()) {
		logRocksDBError(s, "ReadRange", logId);
		a.result.sendError(statusToError(s));
		return;
	}

	if (result.empty()) {
		a.result.sendError(end_of_stream());
	} else {
		a.result.send(result);
	}
}

rocksdb::Status RocksDBColumnFamilyReader::Reader::tryOpenForRead(const std::string& path) {
	std::vector<std::string> columnFamilies;
	const rocksdb::Options options = getOptions();
	rocksdb::Status status = rocksdb::DB::ListColumnFamilies(options, path, &columnFamilies);
	if (std::find(columnFamilies.begin(), columnFamilies.end(), rocksDefaultCf) == columnFamilies.end() ||
	    std::find(columnFamilies.begin(), columnFamilies.end(), checkpointCf) == columnFamilies.end()) {
		return rocksdb::Status::Aborted();
	}

	const rocksdb::ColumnFamilyOptions cfOptions = getCFOptions();
	std::vector<rocksdb::ColumnFamilyDescriptor> descriptors;
	descriptors.reserve(columnFamilies.size());
	for (const std::string& name : columnFamilies) {
		descriptors.emplace_back(name, cfOptions);
	}
	std::unique_ptr<rocksdb::DB> dbPtr;
	status = rocksdb::DB::OpenForReadOnly(options, path, descriptors, &handles, &dbPtr);
	db = dbPtr.release();
	if (!status.ok()) {
		logRocksDBError(status, "OpenForReadOnly", logId);
		return status;
	}

	rocksdb::PinnableSlice value;
	rocksdb::ReadOptions readOptions = getReadOptions();
	status = db->Get(readOptions, db->DefaultColumnFamily(), toSlice(readerInitialized), &value);
	if (!status.ok() && !status.IsNotFound()) {
		logRocksDBError(status, "CheckpointCheckInitState", logId);
		auto closeStatus = closeInternal(path, /*deleteOnClose=*/true);
		if (!closeStatus.ok()) {
			logRocksDBError(closeStatus, "CheckpointCloseInternal", logId);
		}
		delete db;
		return status;
	}

	if (status.IsNotFound()) {
		status = closeInternal(path, /*deleteOnClose=*/true);
		if (!status.ok()) {
			logRocksDBError(status, "CheckpointCloseInternal", logId);
		}
		delete db;
		TraceEvent(SevDebug, "RocksDBCheckpointReaderTryOpenError", logId).detail("Path", path);
		return rocksdb::Status::Aborted();
	}

	ASSERT(handles.size() == 2);
	for (rocksdb::ColumnFamilyHandle* handle : handles) {
		if (handle->GetName() == checkpointCf) {
			TraceEvent(SevDebug, "RocksDBCheckpointCF", logId)
			    .detail("Path", path)
			    .detail("ColumnFamily", handle->GetName());
			cf = handle;
			break;
		}
	}

	ASSERT(db != nullptr && cf != nullptr);
	return rocksdb::Status::OK();
}

rocksdb::Status RocksDBColumnFamilyReader::Reader::importCheckpoint(const std::string& path,
                                                                    const CheckpointMetaData& checkpoint) {
	TraceEvent(SevInfo, "CheckpointReaderImportCheckpointBegin", logId)
	    .detail("Path", path)
	    .detail("Checkpoint", checkpoint.toString());
	std::vector<std::string> columnFamilies;
	const rocksdb::Options options = getOptions();
	rocksdb::Status status = rocksdb::DB::ListColumnFamilies(options, path, &columnFamilies);
	if (std::find(columnFamilies.begin(), columnFamilies.end(), rocksDefaultCf) == columnFamilies.end()) {
		columnFamilies.push_back(rocksDefaultCf);
	}
	ASSERT(std::find(columnFamilies.begin(), columnFamilies.end(), checkpointCf) == columnFamilies.end());

	const rocksdb::ColumnFamilyOptions cfOptions = getCFOptions();
	std::vector<rocksdb::ColumnFamilyDescriptor> descriptors;
	descriptors.reserve(columnFamilies.size());
	for (const std::string& name : columnFamilies) {
		descriptors.emplace_back(name, cfOptions);
	}

	std::unique_ptr<rocksdb::DB> dbPtr;
	status = rocksdb::DB::Open(options, path, descriptors, &handles, &dbPtr);
	db = dbPtr.release();
	if (!status.ok()) {
		TraceEvent(SevWarn, "CheckpointReaderOpenedFailed", logId)
		    .detail("Status", status.ToString())
		    .detail("Path", path)
		    .detail("Checkpoint", checkpoint.toString());
		return status;
	}

	TraceEvent(SevInfo, "CheckpointReaderOpenedForImport", logId)
	    .detail("Path", path)
	    .detail("Checkpoint", checkpoint.toString());

	rocksdb::ExportImportFilesMetaData metaData = getMetaData(checkpoint);
	rocksdb::ImportColumnFamilyOptions importOptions;
	importOptions.move_files = false;
	status = db->CreateColumnFamilyWithImport(cfOptions, checkpointCf, importOptions, metaData, &cf);
	if (!status.ok()) {
		logRocksDBError(status, "CheckpointReaderImportCheckpoint", logId);
		return status;
	}
	handles.push_back(cf);
	TraceEvent(SevDebug, "RocksDBCheckpointReaderImportedCF", logId);

	rocksdb::WriteOptions writeOptions;
	writeOptions.sync = !SERVER_KNOBS->ROCKSDB_UNSAFE_AUTO_FSYNC;
	status = db->Put(writeOptions, toSlice(readerInitialized), toSlice("1"_sr));
	if (!status.ok()) {
		logRocksDBError(status, "CheckpointReaderPersistInitKey", logId);
		return status;
	}
	ASSERT(db != nullptr && cf != nullptr);

	return closeInternal(path, /*deleteOnClose=*/false);
}

rocksdb::Status RocksDBColumnFamilyReader::Reader::closeInternal(const std::string& path, const bool deleteOnClose) {
	if (db == nullptr) {
		return rocksdb::Status::OK();
	}

	for (rocksdb::ColumnFamilyHandle* handle : handles) {
		if (handle != nullptr) {
			TraceEvent("RocksDBCheckpointReaderDestroyCF", logId).detail("Path", path).detail("CF", handle->GetName());
			db->DestroyColumnFamilyHandle(handle);
		}
	}
	handles.clear();

	rocksdb::Status s = db->Close();
	if (!s.ok()) {
		logRocksDBError(s, "Close", logId);
	}

	if (deleteOnClose) {
		rocksdb::ColumnFamilyOptions options;
		std::vector<rocksdb::ColumnFamilyDescriptor> descriptors;
		descriptors.emplace_back(rocksDefaultCf, options);
		descriptors.emplace_back(checkpointCf, options);
		s = rocksdb::DestroyDB(path, getOptions(), descriptors);
		if (!s.ok()) {
			logRocksDBError(s, "Destroy", logId);
		} else {
			TraceEvent(SevDebug, "RocksDBColumnFamilyReader", logId).detail("Path", path).detail("Method", "Destroy");
		}
	}

	TraceEvent(SevDebug, "RocksDBColumnFamilyReader", logId).detail("Path", path).detail("Method", "Close");
	return s;
}

Future<Void> RocksDBColumnFamilyReader::doClose(RocksDBColumnFamilyReader* self) {
	if (self == nullptr) {
		co_return;
	}

	auto a = new RocksDBColumnFamilyReader::Reader::CloseAction(self->path, false);
	auto f = a->done.getFuture();
	self->threads->post(a);
	co_await f;

	co_await self->threads->stop();
	delete self->db;
	delete self;
}

// Hashes the file with XXH64 (seed 0) while RocksDB writes it, so the result is independent of any later read-back.
class XXH64FileChecksumGenerator : public rocksdb::FileChecksumGenerator {
public:
	XXH64FileChecksumGenerator() : state(XXH64_createState()) { XXH64_reset(state, 0); }
	~XXH64FileChecksumGenerator() override { XXH64_freeState(state); }

	void Update(const char* data, size_t n) override { XXH64_update(state, data, n); }
	void Finalize() override { checksum = format("%016llx", (unsigned long long)XXH64_digest(state)); }
	std::string GetChecksum() const override { return checksum; }
	const char* Name() const override { return "FileChecksumXXH64"; }

private:
	XXH64_state_t* state;
	std::string checksum;
};

class XXH64FileChecksumGenFactory : public rocksdb::FileChecksumGenFactory {
public:
	std::unique_ptr<rocksdb::FileChecksumGenerator> CreateFileChecksumGenerator(
	    const rocksdb::FileChecksumGenContext&) override {
		return std::make_unique<XXH64FileChecksumGenerator>();
	}
	const char* Name() const override { return "XXH64FileChecksumGenFactory"; }
};

static rocksdb::Options sstFileWriterOptions() {
	rocksdb::Options options;
	options.file_checksum_gen_factory = std::make_shared<XXH64FileChecksumGenFactory>();
	return options;
}

class RocksDBSstFileWriter : public IRocksDBSstFileWriter {
public:
	RocksDBSstFileWriter()
	  : writer(std::make_unique<rocksdb::SstFileWriter>(rocksdb::EnvOptions(), sstFileWriterOptions())),
	    hasData(false) {};

	void open(const std::string localFile) override;

	void write(const KeyRef key, const ValueRef value) override;

	bool finish() override;

	std::string getFileChecksum() const override { return fileChecksum; }

private:
	std::unique_ptr<rocksdb::SstFileWriter> writer;
	std::string localFile;
	std::string fileChecksum;
	bool hasData;
};

void RocksDBSstFileWriter::open(const std::string localFile) {
	this->localFile = abspath(localFile);
	rocksdb::Status status = this->writer->Open(this->localFile);
	if (!status.ok()) {
		TraceEvent(SevError, "RocksDBSstFileWriterWrapperOpenFileError")
		    .detail("LocalFile", this->localFile)
		    .detail("Status", status.ToString());
		throw failed_to_create_checkpoint_shard_metadata();
	}
}

void RocksDBSstFileWriter::write(const KeyRef key, const ValueRef value) {
	rocksdb::Status status = this->writer->Put(toSlice(key), toSlice(value));
	if (!status.ok()) {
		TraceEvent(SevError, "RocksDBSstFileWriterWrapperWriteError")
		    .detail("LocalFile", this->localFile)
		    .detail("Key", key)
		    .detail("Value", value)
		    .detail("Status", status.ToString());
		throw failed_to_create_checkpoint_shard_metadata();
	}
	this->hasData = true;
}

bool RocksDBSstFileWriter::finish() {
	if (!this->hasData) {
		// writer->finish() cannot create sst file with no entries
		// So, we have to check whether any data set to be written to sst file before writer->finish()
		return false;
	}
	rocksdb::ExternalSstFileInfo fileInfo;
	rocksdb::Status status = this->writer->Finish(&fileInfo);
	if (!status.ok()) {
		TraceEvent(SevError, "RocksDBSstFileWriterWrapperCloseError")
		    .detail("LocalFile", this->localFile)
		    .detail("Status", status.ToString());
		throw failed_to_create_checkpoint_shard_metadata();
	}
	ASSERT(!fileInfo.file_checksum.empty());
	this->fileChecksum = fileInfo.file_checksum;
	return true;
}

class RocksDBSstFileReader : public IRocksDBSstFileReader {
public:
	// NOLINTNEXTLINE(modernize-use-equals-default)
	RocksDBSstFileReader() : sstReader(std::make_unique<rocksdb::SstFileReader>(rocksdb::Options())) {};

	RocksDBSstFileReader(const KeyRange& rangeBoundary, size_t rowLimit, size_t byteLimit)
	  : sstReader(std::make_unique<rocksdb::SstFileReader>(rocksdb::Options())), rowLimit(rowLimit),
	    byteLimit(byteLimit) {
		beginSlice = toSlice(rangeBoundary.begin);
		endSlice = toSlice(rangeBoundary.end);
	};

	~RocksDBSstFileReader() override = default;

	void open(const std::string localFile) override;

	KeyValue next() override;

	bool hasNext() const override;

	RangeResult getRange(const KeyRange& range) override;

private:
	std::unique_ptr<rocksdb::SstFileReader> sstReader;
	std::unique_ptr<rocksdb::Iterator> iter;
	std::string localFile;
	rocksdb::Slice beginSlice;
	rocksdb::Slice endSlice;
	size_t byteLimit = -1;
	size_t rowLimit = -1;
};

void RocksDBSstFileReader::open(const std::string localFile) {
	this->localFile = abspath(localFile);
	rocksdb::Status status = sstReader->Open(this->localFile);
	if (status.ok()) {
		rocksdb::ReadOptions readOptions = getReadOptions();
		if (!beginSlice.empty()) {
			readOptions.iterate_lower_bound = &beginSlice;
		}
		if (!endSlice.empty()) {
			readOptions.iterate_upper_bound = &endSlice;
			// Note that iterator can return the endSlice but this endSlice is out of the range.
			// So, we need to check whether the key from iterator is out of the range.
		}
		iter.reset(sstReader->NewIterator(readOptions));
		if (!beginSlice.empty()) {
			iter->Seek(beginSlice);
		} else {
			iter->SeekToFirst();
		}
	} else {
		TraceEvent(SevWarnAlways, "RocksDBSstFileReaderWrapperOpenFileError")
		    .detail("LocalFile", this->localFile)
		    .detail("Status", status.ToString());
		throw sstReadError(status);
	}
}

bool RocksDBSstFileReader::hasNext() const {
	if (!iter) {
		return false;
	}
	if (!iter->Valid()) {
		const auto status = iter->status();
		if (!status.ok()) {
			TraceEvent(SevWarnAlways, "RocksDBSstFileReaderIterationError")
			    .detail("LocalFile", localFile)
			    .detail("Status", status.ToString());
			throw sstReadError(status);
		}
		return false;
	}
	return true;
}

KeyValue RocksDBSstFileReader::next() {
	KeyValue res(KeyValueRef(toStringRef(this->iter->key()), toStringRef(this->iter->value())));
	iter->Next();
	return res;
}

// TODO(BulkLoad): current the bulkload is the only place using the method.
// This is implemented as the sync call for the simplicity. In the future
// we will implement this as async call using action.
RangeResult RocksDBSstFileReader::getRange(const KeyRange& range) {
	RangeResult rep;
	size_t expectedSize = 0;
	size_t keyCount = 0;
	ASSERT(iter != nullptr);
	iter->Seek(toSlice(range.begin));
	while (hasNext() && toStringRef(iter->key()) < range.end) {
		KeyValue kv = KeyValueRef(toStringRef(iter->key()), toStringRef(iter->value()));
		rep.push_back_deep(rep.arena(), kv);
		expectedSize = expectedSize + kv.expectedSize();
		keyCount++;
		if (g_network->isSimulated() && SERVER_KNOBS->BULKLOAD_SIM_FAILURE_INJECTION &&
		    deterministicRandom()->random01() < 0.1) {
			TraceEvent(SevWarnAlways, "TryGetRangeForBulkLoadInjectError");
			throw operation_failed();
		}
		if ((byteLimit > 0 && expectedSize >= byteLimit) || (rowLimit > 0 && keyCount >= rowLimit)) {
			break;
		}
		iter->Next();
	}
	rep.more = hasNext() && toStringRef(iter->key()) < range.end;
	return rep;
}

TEST_CASE("/fdbserver/checkpoint/BulkLoadSstReadError") {
	const std::string path = joinPath(params.getDataDir(), "corrupt-bulk-load.sst");
	{
		RocksDBSstFileWriter writer;
		writer.open(path);
		writer.write("a"_sr, "value"_sr);
		ASSERT(writer.finish());
	}
	std::string bytes = readFileBytes(path, 1 << 20);
	ASSERT(!bytes.empty());
	bytes[0] ^= 1; // Damage the data block but leave the index and footer readable.
	writeFile(path, bytes);
	{
		RocksDBSstFileReader reader;
		reader.open(path);
		try {
			reader.getRange(singleKeyRange("a"_sr));
			ASSERT(false);
		} catch (Error& e) {
			ASSERT_EQ(e.code(), error_code_file_corrupt);
		}
	}
	deleteFile(path);
	return Void();
}

class RocksDBCheckpointByteSampleReader : public ICheckpointByteSampleReader {
public:
	explicit RocksDBCheckpointByteSampleReader(const CheckpointMetaData& checkpoint);
	~RocksDBCheckpointByteSampleReader() override = default;

	KeyValue next() override;

	bool hasNext() const override;

private:
	std::unique_ptr<rocksdb::SstFileReader> sstReader;
	std::unique_ptr<rocksdb::Iterator> iter;
};

RocksDBCheckpointByteSampleReader::RocksDBCheckpointByteSampleReader(const CheckpointMetaData& checkpoint)
  : sstReader(std::make_unique<rocksdb::SstFileReader>(rocksdb::Options())) {
	ASSERT(checkpoint.bytesSampleFile.present());
	rocksdb::Status status = sstReader->Open(checkpoint.bytesSampleFile.get());
	TraceEvent(SevDebug, "RocksDBCheckpointByteSampleReaderInit")
	    .detail("Checkpoint", checkpoint.toString())
	    .detail("Status", status.ToString());
	if (status.ok()) {
		iter.reset(sstReader->NewIterator(getReadOptions()));
		iter->SeekToFirst();
	} else {
		TraceEvent(SevError, "RocksDBCheckpointByteSampleReaderInit")
		    .detail("Checkpoint", checkpoint.toString())
		    .detail("Status", status.ToString());
	}
}

bool RocksDBCheckpointByteSampleReader::hasNext() const {
	return iter != nullptr && this->iter->Valid();
}

KeyValue RocksDBCheckpointByteSampleReader::next() {
	KeyValue res(KeyValueRef(toStringRef(this->iter->key()), toStringRef(this->iter->value())));
	iter->Next();
	return res;
}

// RocksDBCFCheckpointReader reads an exported RocksDB Column Family checkpoint files, and returns the
// serialized checkpoint via nextChunk.
class RocksDBCFCheckpointReader : public ICheckpointReader {
public:
	RocksDBCFCheckpointReader(const CheckpointMetaData& checkpoint, UID logId)
	  : checkpoint_(checkpoint), id_(logId), file_(Reference<IAsyncFile>()), offset_(0) {}

	Future<Void> init(StringRef token) override;

	Future<RangeResult> nextKeyValues(const int rowLimit, const int byteLimit) override { throw not_implemented(); }

	Future<Standalone<StringRef>> nextChunk(const int byteLimit) override;

	Future<Void> close() override;

private:
	static Future<Void> doInit(RocksDBCFCheckpointReader* self) {
		ASSERT(self != nullptr);
		try {
			Reference<IAsyncFile> _file = co_await IAsyncFileSystem::filesystem()->open(
			    self->path_, IAsyncFile::OPEN_READONLY | IAsyncFile::OPEN_UNCACHED | IAsyncFile::OPEN_NO_AIO, 0);
			self->file_ = _file;
			TraceEvent("RocksDBCheckpointReaderOpenFile").detail("File", self->path_);
		} catch (Error& e) {
			TraceEvent(SevWarnAlways, "RocksDBCFCheckpointReaderInitError")
			    .errorUnsuppressed(e)
			    .detail("File", self->path_);
			throw e;
		}
	}

	static Future<Standalone<StringRef>> getNextChunk(RocksDBCFCheckpointReader* self,
	                                                  int byteLimit,
	                                                  Uncancellable = Uncancellable()) {
		int blockSize = std::min(64 * 1024, byteLimit); // Block size read from disk.
		Standalone<StringRef> buf = makeAlignedString(_PAGE_SIZE, blockSize);
		int bytesRead = co_await self->file_->read(mutateString(buf), blockSize, self->offset_);
		if (bytesRead == 0) {
			throw end_of_stream();
		}

		self->offset_ += bytesRead;
		co_return buf.substr(0, bytesRead);
	}

	static Future<Void> doClose(RocksDBCFCheckpointReader* self) {
		co_await delay(0, TaskPriority::FetchKeys);
		delete self;
	}

	CheckpointMetaData checkpoint_;
	UID id_;
	Reference<IAsyncFile> file_;
	int offset_;
	std::string path_;
};

Future<Void> RocksDBCFCheckpointReader::init(StringRef token) {
	ASSERT_EQ(this->checkpoint_.getFormat(), DataMoveRocksCF);
	const std::string name = token.toString();
	this->offset_ = 0;
	this->path_.clear();
	const RocksDBColumnFamilyCheckpoint rocksCF = getRocksCF(this->checkpoint_);
	for (const auto& sstFile : rocksCF.sstFiles) {
		if (sstFile.name == name) {
			this->path_ = sstFile.db_path + sstFile.name;
			break;
		}
	}

	if (this->path_.empty() && this->checkpoint_.bytesSampleFile.present() &&
	    this->checkpoint_.bytesSampleFile.get() == name) {
		this->path_ = name;
	}

	if (this->path_.empty()) {
		TraceEvent("RocksDBCheckpointReaderInitFileNotFound").detail("File", this->path_);
		return checkpoint_not_found();
	}

	return doInit(this);
}

Future<Standalone<StringRef>> RocksDBCFCheckpointReader::nextChunk(const int byteLimit) {
	return getNextChunk(this, byteLimit);
}

Future<Void> RocksDBCFCheckpointReader::close() {
	return doClose(this);
}

// RocksDB file names start with '/'; joinPath() drops it, so check the rest. The name must be a file inside the
// checkpoint directory, not the directory itself.
static bool checkpointFileNameIsContained(const std::string& name) {
	const std::string relativeName = name.starts_with('/') ? name.substr(1) : name;
	return relativePathIsContained(relativeName) && cleanPath(relativeName) != ".";
}

// Names as RocksDB reports them pass; names that could resolve outside the checkpoint directory, or to the directory
// itself, don't.
TEST_CASE("/fdbserver/checkpoint/checkpointFileNameIsContained") {
	for (const char* name : { "/000012.sst", "000012.sst", "/a..b.sst" }) {
		ASSERT(checkpointFileNameIsContained(name));
	}
	for (const char* name : { "/../000012.sst", "../000012.sst", "/a/../000012.sst", "/..", "", "/", "/." }) {
		ASSERT(!checkpointFileNameIsContained(name));
	}
	return Void();
}

// Fetch a single sst file from storage server. The progress is checkpointed via cFun.
Future<Void> fetchCheckpointFile(Database cx,
                                 std::shared_ptr<CheckpointMetaData> metaData,
                                 int idx,
                                 std::string dir,
                                 std::function<Future<Void>(const CheckpointMetaData&)> cFun,
                                 int maxRetries = 3) {
	RocksDBColumnFamilyCheckpoint rocksCF = getRocksCF(*metaData);

	const std::string remoteFile = rocksCF.sstFiles[idx].name;
	if (!checkpointFileNameIsContained(remoteFile)) {
		TraceEvent(SevWarnAlways, "FetchCheckpointFileInvalidName").detail("Name", remoteFile).detail("Dir", dir);
		throw checkpoint_not_found();
	}

	// Skip fetched file.
	if (rocksCF.sstFiles[idx].fetched && rocksCF.sstFiles[idx].db_path == dir) {
		co_return;
	}

	const std::string localFile = joinPath(dir, remoteFile);
	ASSERT_EQ(metaData->src.size(), 1);
	const UID ssId = metaData->src.front();

	co_await doFetchCheckpointFile(cx, remoteFile, localFile, ssId, metaData->checkpointID);
	rocksCF.sstFiles[idx].db_path = dir;
	rocksCF.sstFiles[idx].fetched = true;
	metaData->setSerializedCheckpoint(ObjectWriter::toValue(rocksCF, IncludeVersion()));
	if (cFun) {
		co_await cFun(*metaData);
	}
}

// TODO: Return when a file exceeds a limit.
Future<Void> fetchCheckpointRange(Database cx,
                                  std::shared_ptr<CheckpointMetaData> metaData,
                                  KeyRange range,
                                  std::string dir,
                                  std::shared_ptr<rocksdb::SstFileWriter> writer,
                                  std::function<Future<Void>(const CheckpointMetaData&)> cFun,
                                  int maxRetries = 3) {
	std::string localFile =
	    joinPath(dir, UID(metaData->checkpointID.first(), deterministicRandom()->randomUInt64()).toString() + ".sst");
	RocksDBCheckpointKeyValues rkv = getRocksKeyValuesCheckpoint(*metaData);
	TraceEvent("FetchCheckpointRange", metaData->checkpointID)
	    .detail("InitialState", metaData->toString())
	    .detail("RocksCheckpointKeyValues", rkv.toString())
	    .detail("FilePath", localFile);

	for (const auto& file : rkv.fetchedFiles) {
		ASSERT(!file.range.intersects(range));
	}

	ASSERT(!metaData->src.empty());
	UID ssID = metaData->src.front();
	Transaction tr(cx);
	StorageServerInterface ssi;
	while (true) {
		tr.setOption(FDBTransactionOptions::LOCK_AWARE);
		tr.setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
		Error err;
		try {
			Optional<Value> ss = co_await tr.get(serverListKeyFor(ssID));
			if (!ss.present()) {
				TraceEvent(SevWarnAlways, "FetchCheckpointRangeStorageServerNotFound", metaData->checkpointID)
				    .detail("SSID", ssID)
				    .detail("InitialState", metaData->toString());
				throw checkpoint_not_found();
			}
			ssi = decodeServerListValue(ss.get());
			break;
		} catch (Error& e) {
			err = e;
		}
		co_await tr.onError(err);
	}

	ASSERT(ssi.id() == ssID);

	int attempt = 0;
	int64_t totalBytes = 0;
	int64_t totalKeys = 0;
	rocksdb::Status status;
	Optional<Error> error;
	while (true) {
		totalBytes = 0;
		totalKeys = 0;
		++attempt;
		try {
			TraceEvent(SevInfo, "FetchCheckpointRangeBegin", metaData->checkpointID)
			    .detail("Range", range)
			    .detail("CheckpointID", metaData->checkpointID)
			    .detail("TargetStorageServerUID", ssID)
			    .detail("LocalFile", localFile)
			    .detail("Attempt", attempt)
			    .log();

			co_await IAsyncFileSystem::filesystem()->deleteFile(localFile, true);
			status = writer->Open(localFile);
			if (!status.ok()) {
				Error e = statusToError(status);
				TraceEvent(SevError, "FetchCheckpointRangeOpenFileError", metaData->checkpointID)
				    .detail("LocalFile", localFile)
				    .detail("Status", status.ToString());
				throw e;
			}

			ReplyPromiseStream<FetchCheckpointKeyValuesStreamReply> stream =
			    ssi.fetchCheckpointKeyValues.getReplyStream(
			        FetchCheckpointKeyValuesRequest(metaData->checkpointID, range));
			TraceEvent(SevDebug, "FetchCheckpointKeyValuesReceivingData", metaData->checkpointID)
			    .detail("Range", range)
			    .detail("CheckpointID", metaData->checkpointID)
			    .detail("TargetStorageServerUID", ssID)
			    .detail("LocalFile", localFile)
			    .detail("Attempt", attempt)
			    .log();

			while (true) {
				FetchCheckpointKeyValuesStreamReply rep = co_await stream.getFuture();
				for (int i = 0; i < rep.data.size(); ++i) {
					DEBUG_MUTATION("FetchCheckpointData",
					               metaData->version,
					               MutationRef(MutationRef::SetValue, rep.data[i].key, rep.data[i].value),
					               metaData->checkpointID);
					status = writer->Put(toSlice(rep.data[i].key), toSlice(rep.data[i].value));
					if (!status.ok()) {
						Error e = statusToError(status);
						TraceEvent(SevError, "FetchCheckpointRangeWriteError", metaData->checkpointID)
						    .detail("LocalFile", localFile)
						    .detail("Key", rep.data[i].key)
						    .detail("Value", rep.data[i].value)
						    .detail("Status", status.ToString());
						throw e;
					}
					totalBytes += rep.data[i].expectedSize();
					++totalKeys;
				}
			}
		} catch (Error& e) {
			if (e.code() == error_code_actor_cancelled) {
				throw;
			}
			Error err = e;
			if (totalBytes > 0) {
				status = writer->Finish();
				if (!status.ok()) {
					err = statusToError(status);
				}
			}
			if (err.code() != error_code_end_of_stream) {
				TraceEvent(SevWarn, "FetchCheckpointRangeError", metaData->checkpointID)
				    .errorUnsuppressed(err)
				    .detail("Range", range)
				    .detail("CheckpointID", metaData->checkpointID)
				    .detail("TargetStorageServerUID", ssID)
				    .detail("LocalFile", localFile)
				    .detail("Attempt", attempt);
				if (attempt >= maxRetries) {
					error = err;
					break;
				}
			} else {
				RocksDBCheckpointKeyValues rcp = getRocksKeyValuesCheckpoint(*metaData);
				if (totalBytes > 0) {
					rcp.fetchedFiles.emplace_back(localFile, range, totalBytes);
				} else {
					rcp.fetchedFiles.emplace_back(emptySstFilePath, range, totalBytes);
				}
				metaData->setSerializedCheckpoint(ObjectWriter::toValue(rcp, IncludeVersion()));
				if (!fileExists(localFile)) {
					TraceEvent(SevWarn, "FetchCheckpointRangeEndFileNotFound", metaData->checkpointID)
					    .detail("Range", range)
					    .detail("CheckpointID", metaData->checkpointID)
					    .detail("TargetStorageServerUID", ssID)
					    .detail("LocalFile", localFile)
					    .detail("Attempt", attempt)
					    .detail("TotalKeys", totalKeys)
					    .detail("TotalBytes", totalBytes);
				} else {
					TraceEvent(SevInfo, "FetchCheckpointRangeEnd", metaData->checkpointID)
					    .detail("Range", range)
					    .detail("CheckpointID", metaData->checkpointID)
					    .detail("TargetStorageServerUID", ssID)
					    .detail("LocalFile", localFile)
					    .detail("Attempt", attempt)
					    .detail("TotalKeys", totalKeys)
					    .detail("TotalBytes", totalBytes);
					break;
				}
			}
		}
	}

	if (error.present()) {
		throw error.get();
	}
}

Future<Void> fetchCheckpointRanges(Database cx,
                                   std::shared_ptr<CheckpointMetaData> metaData,
                                   std::string dir,
                                   std::function<Future<Void>(const CheckpointMetaData&)> cFun) {
	RocksDBCheckpointKeyValues rkv = getRocksKeyValuesCheckpoint(*metaData);
	TraceEvent("FetchCheckpointRanges")
	    .detail("InitialState", metaData->toString())
	    .detail("RocksCheckpointKeyValues", rkv.toString());

	KeyRangeMap<CheckpointFile> fileMap;
	for (const auto& file : rkv.fetchedFiles) {
		fileMap.insert(file.range, file);
	}

	std::vector<Future<Void>> fs;
	for (const auto& range : rkv.ranges) {
		auto ranges = fileMap.intersectingRanges(range);
		for (auto r = ranges.begin(); r != ranges.end(); ++r) {
			CheckpointFile& file = r->value();
			KeyRangeRef currentRange = range & r->range();
			if (!file.isValid()) {
				std::shared_ptr<rocksdb::SstFileWriter> writer =
				    std::make_shared<rocksdb::SstFileWriter>(rocksdb::EnvOptions(), rocksdb::Options());
				fs.push_back(fetchCheckpointRange(cx, metaData, currentRange, dir, writer, cFun));
			}
		}
	}
	co_await waitForAll(fs);
	if (cFun) {
		co_await cFun(*metaData);
	}
}
} // namespace

Future<CheckpointMetaData> fetchRocksDBCheckpoint(Database cx,
                                                  CheckpointMetaData initialState,
                                                  std::string dir,
                                                  std::function<Future<Void>(const CheckpointMetaData&)> cFun) {
	TraceEvent(SevInfo, "FetchRocksCheckpointBegin")
	    .detail("InitialState", initialState.toString())
	    .detail("CheckpointDir", dir);

	ASSERT(!initialState.ranges.empty());

	std::shared_ptr<CheckpointMetaData> metaData = std::make_shared<CheckpointMetaData>(initialState);
	std::vector<Future<Void>> futures;

	if (metaData->getFormat() == DataMoveRocksCF) {
		RocksDBColumnFamilyCheckpoint rocksCF = getRocksCF(initialState);
		TraceEvent(SevDebug, "RocksDBCheckpointMetaData").detail("RocksCF", rocksCF.toString());

		for (int i = 0; i < rocksCF.sstFiles.size(); ++i) {
			futures.push_back(fetchCheckpointFile(cx, metaData, i, dir, cFun));
			TraceEvent(SevDebug, "GetCheckpointFetchingFile")
			    .detail("FileName", rocksCF.sstFiles[i].name)
			    .detail("Server", describe(metaData->src));
		}
		if (metaData->bytesSampleFile.present()) {
			futures.push_back(fetchCheckpointBytesSampleFile(cx, metaData, dir, cFun));
		}
		co_await waitForAll(futures);
	} else if (metaData->getFormat() == RocksDBKeyValues) {
		futures.push_back(fetchCheckpointRanges(cx, metaData, dir, cFun));
		if (metaData->bytesSampleFile.present()) {
			futures.push_back(fetchCheckpointBytesSampleFile(cx, metaData, dir, cFun));
		}
		co_await waitForAll(futures);
	} else if (metaData->getFormat() == RocksDB) {
		throw not_implemented();
	}

	co_return *metaData;
}

Future<Void> deleteRocksCheckpoint(CheckpointMetaData checkpoint) {
	TraceEvent(SevInfo, "DeleteRocksCheckpointBegin", checkpoint.checkpointID)
	    .detail("Checkpoint", checkpoint.toString());
	if (checkpoint.getState() == CheckpointMetaData::Fail) {
		co_return;
	}

	CheckpointFormat format = checkpoint.getFormat();
	std::unordered_set<std::string> dirs;
	if (format == DataMoveRocksCF) {
		RocksDBColumnFamilyCheckpoint rocksCF = getRocksCF(checkpoint);
		TraceEvent(SevInfo, "DeleteRocksColumnFamilyCheckpoint", checkpoint.checkpointID)
		    .detail("CheckpointID", checkpoint.checkpointID)
		    .detail("RocksCF", rocksCF.toString());

		for (const LiveFileMetaData& file : rocksCF.sstFiles) {
			dirs.insert(file.db_path);
		}
	} else if (format == RocksDB) {
		RocksDBCheckpoint rocksCheckpoint = getRocksCheckpoint(checkpoint);
		TraceEvent(SevInfo, "DeleteRocksCheckpoint", checkpoint.checkpointID)
		    .detail("CheckpointID", checkpoint.checkpointID)
		    .detail("RocksCheckpoint", rocksCheckpoint.toString());
		dirs.insert(rocksCheckpoint.checkpointDir);
	} else if (format == RocksDBKeyValues) {
		RocksDBCheckpointKeyValues rocksKv = getRocksKeyValuesCheckpoint(checkpoint);
		TraceEvent(SevInfo, "DeleteRocksKeyValuesCheckpoint", checkpoint.checkpointID)
		    .detail("CheckpointID", checkpoint.checkpointID)
		    .detail("RocksCF", rocksKv.toString());

		for (const CheckpointFile& file : rocksKv.fetchedFiles) {
			if (file.path != emptySstFilePath) {
				dirs.insert(file.path);
			}
		}
	} else {
		ASSERT(false);
	}

	for (const std::string& dir : dirs) {
		platform::eraseDirectoryRecursive(dir);
		TraceEvent(SevInfo, "DeleteCheckpointRemovedDir", checkpoint.checkpointID)
		    .detail("CheckpointID", checkpoint.checkpointID)
		    .detail("Dir", dir);
		co_await delay(0, TaskPriority::FetchKeys);
	}
}
#else
Future<CheckpointMetaData> fetchRocksDBCheckpoint(Database cx,
                                                  CheckpointMetaData initialState,
                                                  std::string dir,
                                                  std::function<Future<Void>(const CheckpointMetaData&)> cFun) {
	co_await delay(0);
	co_return initialState;
}

Future<Void> deleteRocksCheckpoint(CheckpointMetaData checkpoint) {
	co_await delay(0);
}
#endif // WITH_ROCKSDB

int64_t getTotalFetchedBytes(const std::vector<CheckpointMetaData>& checkpoints) {
	int64_t totalBytes = 0;
	for (const auto& checkpoint : checkpoints) {
		const CheckpointFormat format = checkpoint.getFormat();
		if (format == DataMoveRocksCF) {
			const RocksDBColumnFamilyCheckpoint rocksCF = getRocksCF(checkpoint);
			for (const auto& file : rocksCF.sstFiles) {
				totalBytes += file.size;
			}
		} else if (format == RocksDB) {
			auto rcp = getRocksCheckpoint(checkpoint);
			for (const auto& file : rcp.fetchedFiles) {
				totalBytes += file.size;
			}
		} else if (format == RocksDBKeyValues) {
			const RocksDBCheckpointKeyValues rkv = getRocksKeyValuesCheckpoint(checkpoint);
			for (const auto& file : rkv.fetchedFiles) {
				totalBytes += file.size;
			}
		}
	}
	return totalBytes;
}

ICheckpointReader* newRocksDBCheckpointReader(const CheckpointMetaData& checkpoint,
                                              const CheckpointAsKeyValues checkpointAsKeyValues,
                                              UID logId) {
#ifdef WITH_ROCKSDB
	const CheckpointFormat format = checkpoint.getFormat();
	if (format == DataMoveRocksCF && !checkpointAsKeyValues) {
		return new RocksDBCFCheckpointReader(checkpoint, logId);
	} else {
		return new RocksDBColumnFamilyReader(checkpoint, logId);
	}
#endif // WITH_ROCKSDB
	return nullptr;
}

std::unique_ptr<IRocksDBSstFileWriter> newRocksDBSstFileWriter() {
#ifdef WITH_ROCKSDB
	std::unique_ptr<IRocksDBSstFileWriter> sstWriter = std::make_unique<RocksDBSstFileWriter>();
	return sstWriter;
#endif // WITH_ROCKSDB
	return nullptr;
}

std::unique_ptr<IRocksDBSstFileReader> newRocksDBSstFileReader() {
#ifdef WITH_ROCKSDB
	std::unique_ptr<IRocksDBSstFileReader> sstReader = std::make_unique<RocksDBSstFileReader>();
	return sstReader;
#endif // WITH_ROCKSDB
	return nullptr;
}

std::unique_ptr<IRocksDBSstFileReader> newRocksDBSstFileReader(const KeyRange& range,
                                                               size_t rowLimit,
                                                               size_t byteLimit) {
#ifdef WITH_ROCKSDB
	std::unique_ptr<IRocksDBSstFileReader> sstReader =
	    std::make_unique<RocksDBSstFileReader>(range, rowLimit, byteLimit);
	return sstReader;
#endif // WITH_ROCKSDB
	return nullptr;
}

std::unique_ptr<ICheckpointByteSampleReader> newCheckpointByteSampleReader(const CheckpointMetaData& checkpoint) {
#ifdef WITH_ROCKSDB
	return std::make_unique<RocksDBCheckpointByteSampleReader>(checkpoint);
#endif // WITH_ROCKSDB
	return nullptr;
}

RocksDBColumnFamilyCheckpoint getRocksCF(const CheckpointMetaData& checkpoint) {
	RocksDBColumnFamilyCheckpoint rocksCF;
	ObjectReader reader(checkpoint.getSerializedCheckpoint(), IncludeVersion());
	reader.deserialize(rocksCF);
	return rocksCF;
}

RocksDBCheckpoint getRocksCheckpoint(const CheckpointMetaData& checkpoint) {
	RocksDBCheckpoint rocksCheckpoint;
	ObjectReader reader(checkpoint.getSerializedCheckpoint(), IncludeVersion());
	reader.deserialize(rocksCheckpoint);
	return rocksCheckpoint;
}

RocksDBCheckpointKeyValues getRocksKeyValuesCheckpoint(const CheckpointMetaData& checkpoint) {
	RocksDBCheckpointKeyValues rocksCheckpoint;
	ObjectReader reader(checkpoint.getSerializedCheckpoint(), IncludeVersion());
	reader.deserialize(rocksCheckpoint);
	return rocksCheckpoint;
}
