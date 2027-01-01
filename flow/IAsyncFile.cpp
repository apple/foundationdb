/*
 * IAsyncFile.cpp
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

#include "flow/IAsyncFile.h"
#include "flow/Knobs.h"
#include "flow/Platform.h"
#include "flow/UnitTest.h"

#include <limits>

IAsyncFile::~IAsyncFile() = default;

const static unsigned int ONE_MEGABYTE = 1 << 20;

static Future<Void> zeroRangeHelper(Reference<IAsyncFile> f, int64_t offset, int64_t length, int fixedbyte) {
	int64_t pos = offset;
	void* zeros = aligned_alloc(ONE_MEGABYTE, ONE_MEGABYTE);
	memset(zeros, fixedbyte, ONE_MEGABYTE);

	while (pos < offset + length) {
		int len = std::min<int64_t>(ONE_MEGABYTE, offset + length - pos);
		co_await f->write(zeros, len, pos);
		pos += len;
		co_await yield();
	}

	aligned_free(zeros);
}

Future<Void> IAsyncFile::zeroRange(int64_t offset, int64_t length) {
	return uncancellable(zeroRangeHelper(Reference<IAsyncFile>::addRef(this), offset, length, 0));
}

Future<Standalone<StringRef>> readOwned(Reference<IAsyncFile> file, int length, int64_t offset) {
	Standalone<StringRef> buf;
	if (length <= 0) {
		co_return buf;
	}
	// Aligned buffers must be a whole number of 4K pages
	ASSERT_LE(length, std::numeric_limits<int>::max() - 4095);
	uint8_t* data = static_cast<uint8_t*>(buf.arena().allocate4kAlignedBuffer((length + 4095) & ~4095));
	int bytesRead = co_await uncancellable(holdWhile(buf, holdWhile(file, file->read(data, length, offset))));
	buf.contents() = StringRef(data, bytesRead);
	co_return buf;
}

Future<Void> writeOwned(Reference<IAsyncFile> file, Standalone<StringRef> data, int64_t offset) {
	return uncancellable(holdWhile(data, holdWhile(file, file->write(data.begin(), data.size(), offset))));
}

static Future<Void> incrementalDeleteHelper(std::string filename,
                                            bool mustBeDurable,
                                            int64_t truncateAmt,
                                            double interval) {
	Reference<IAsyncFile> file;
	int64_t remainingFileSize{ 0 };
	bool exists = fileExists(filename);

	if (exists) {
		Reference<IAsyncFile> f = co_await IAsyncFileSystem::filesystem()->open(
		    filename, IAsyncFile::OPEN_READWRITE | IAsyncFile::OPEN_UNCACHED | IAsyncFile::OPEN_UNBUFFERED, 0);
		file = f;

		int64_t fileSize = co_await file->size();
		remainingFileSize = fileSize;
	}

	co_await IAsyncFileSystem::filesystem()->deleteFile(filename, mustBeDurable);

	if (exists) {
		for (; remainingFileSize > 0; remainingFileSize -= truncateAmt) {
			co_await file->truncate(remainingFileSize);
			co_await file->sync();
			co_await delay(interval);
		}
	}
}

Future<Void> IAsyncFileSystem::incrementalDeleteFile(const std::string& filename, bool mustBeDurable) {
	return uncancellable(incrementalDeleteHelper(filename,
	                                             mustBeDurable,
	                                             FLOW_KNOBS->INCREMENTAL_DELETE_TRUNCATE_AMOUNT,
	                                             FLOW_KNOBS->INCREMENTAL_DELETE_INTERVAL));
}

namespace {

std::string testContents(int size) {
	std::string contents;
	for (int i = 0; i < size; ++i) {
		contents.push_back('a' + i % 26);
	}
	return contents;
}

// Holds every read and write until release(), like a worker thread that cannot stop a request it has started
class HeldIOFile final : public IAsyncFile, public ReferenceCounted<HeldIOFile> {
public:
	static int instances;
	std::string contents;

	explicit HeldIOFile(std::string contents) : contents(std::move(contents)) { ++instances; }
	~HeldIOFile() override { --instances; }

	void addref() override { ReferenceCounted<HeldIOFile>::addref(); }
	void delref() override { ReferenceCounted<HeldIOFile>::delref(); }

	Future<int> read(void* data, int length, int64_t offset) override {
		pending.push_back(Op{ true, static_cast<uint8_t*>(data), length, offset, Promise<int>() });
		return pending.back().done.getFuture();
	}
	Future<Void> write(void const* data, int length, int64_t offset) override {
		pending.push_back(Op{ false, static_cast<uint8_t*>(const_cast<void*>(data)), length, offset, Promise<int>() });
		return success(pending.back().done.getFuture());
	}
	Future<Void> truncate(int64_t size) override { return Void(); }
	Future<Void> sync() override { return Void(); }
	Future<int64_t> size() const override { return contents.size(); }
	std::string getFilename() const override { return "held_io_file"; }
	int64_t debugFD() const override { return 0; }

	int pendingCount() const { return pending.size(); }

	// Finishes every outstanding operation and copies to or from its memory, as the worker thread would
	void release() {
		std::vector<Op> ops = std::move(pending);
		for (auto& op : ops) {
			// The file cannot tell that the caller went away, so someone must still own the memory and wait for the
			// result
			ASSERT_GT(op.done.getFutureReferenceCount(), 0);
			if (op.isRead) {
				int bytes = std::max<int64_t>(0, std::min<int64_t>(op.length, contents.size() - op.offset));
				memcpy(op.data, contents.data() + op.offset, bytes);
				op.done.send(bytes);
			} else {
				if (contents.size() < op.offset + op.length) {
					contents.resize(op.offset + op.length);
				}
				memcpy(contents.data() + op.offset, op.data, op.length);
				op.done.send(op.length);
			}
		}
	}

private:
	struct Op {
		bool isRead;
		uint8_t* data;
		int length;
		int64_t offset;
		Promise<int> done;
	};
	std::vector<Op> pending;
};

int HeldIOFile::instances = 0;

} // namespace

TEST_CASE("/flow/IAsyncFile/readOwned") {
	// Odd sizes above 16K need more than one aligned page
	const std::string contents = testContents(70001);
	std::string path =
	    joinPath(params.getDataDir(), "read_owned_" + deterministicRandom()->randomUniqueID().toString());
	writeFile(path, contents);
	Reference<IAsyncFile> file = co_await IAsyncFileSystem::filesystem()->open(
	    path, IAsyncFile::OPEN_NO_AIO | IAsyncFile::OPEN_READONLY | IAsyncFile::OPEN_UNCACHED, 0);
	Standalone<StringRef> all = co_await readOwned(file, contents.size(), 0);
	ASSERT(all == StringRef(contents));
	Standalone<StringRef> middle = co_await readOwned(file, 16385, 3);
	ASSERT(middle == StringRef(contents).substr(3, 16385));
	Standalone<StringRef> tail = co_await readOwned(file, 100, contents.size() - 10);
	ASSERT(tail == StringRef(contents).substr(contents.size() - 10));
	Standalone<StringRef> empty = co_await readOwned(file, 0, 0);
	ASSERT(empty.empty());
	file = Reference<IAsyncFile>();
	co_await IAsyncFileSystem::filesystem()->deleteFile(path, false);
}

TEST_CASE("/flow/IAsyncFile/readOwned/cancelled") {
	const std::string contents = testContents(70001);
	auto* held = new HeldIOFile(contents);
	Reference<IAsyncFile> file(held);
	Future<Standalone<StringRef>> finished = readOwned(file, 16385, 1);
	Future<Standalone<StringRef>> cancelled = readOwned(file, 16385, 2);
	ASSERT_EQ(held->pendingCount(), 2);

	file = Reference<IAsyncFile>();
	cancelled.cancel();
	// The outstanding reads keep the file open
	ASSERT_EQ(HeldIOFile::instances, 1);
	Reference<HeldIOFile> keep = Reference<HeldIOFile>::addRef(held);
	held->release();
	ASSERT(finished.isReady() && finished.get() == StringRef(contents).substr(1, 16385));
	finished = Future<Standalone<StringRef>>();
	cancelled = Future<Standalone<StringRef>>();
	keep.clear();
	co_await yield();
	// Both reads are done with the file
	ASSERT_EQ(HeldIOFile::instances, 0);
}

TEST_CASE("/flow/IAsyncFile/writeOwned/cancelled") {
	auto* held = new HeldIOFile(std::string());
	Reference<IAsyncFile> file(held);
	const int length = 16385;
	std::vector<Future<Void>> writes;
	for (int i = 0; i < 2; ++i) {
		Standalone<StringRef> data = makeString(length);
		memset(mutateString(data), 'a' + i, length);
		writes.push_back(writeOwned(file, data, int64_t(i) * length));
	}
	ASSERT_EQ(held->pendingCount(), 2);

	// Only the writes hold their data and the file now
	file = Reference<IAsyncFile>();
	writes[1].cancel();
	ASSERT_EQ(HeldIOFile::instances, 1);
	Reference<HeldIOFile> keep = Reference<HeldIOFile>::addRef(held);
	held->release();
	ASSERT(writes[0].isReady() && !writes[0].isError());
	// The cancelled write still lands, from data its caller released
	ASSERT(StringRef(held->contents) == StringRef(std::string(length, 'a') + std::string(length, 'b')));
	keep.clear();
	co_await yield();
	ASSERT_EQ(HeldIOFile::instances, 0);
}
