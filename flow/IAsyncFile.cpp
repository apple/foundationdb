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
	uint8_t* data = static_cast<uint8_t*>(buf.arena().allocate4kAlignedBuffer(length));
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

// In simulation, cancelling a read or write of an uncached file before it finishes fails an assertion, so these tests
// fail unless the helpers keep each operation running after the caller is cancelled
TEST_CASE("/flow/IAsyncFile/readOwned") {
	std::string path =
	    joinPath(params.getDataDir(), "read_owned_" + deterministicRandom()->randomUniqueID().toString());
	std::string content;
	for (int i = 0; i < 65536; ++i) {
		content.push_back('a' + i % 26);
	}
	writeFile(path, content);
	const int64_t flags = IAsyncFile::OPEN_NO_AIO | IAsyncFile::OPEN_READONLY | IAsyncFile::OPEN_UNCACHED;

	Reference<IAsyncFile> file = co_await IAsyncFileSystem::filesystem()->open(path, flags, 0);
	Standalone<StringRef> all = co_await readOwned(file, content.size(), 0);
	ASSERT(all == StringRef(content));
	Standalone<StringRef> tail = co_await readOwned(file, 100, content.size() - 10);
	ASSERT(tail == StringRef(content).substr(content.size() - 10));
	Standalone<StringRef> empty = co_await readOwned(file, 0, 0);
	ASSERT(empty.empty());

	for (int i = 0; i < 50; ++i) {
		file = co_await IAsyncFileSystem::filesystem()->open(path, flags, 0);
		Future<Standalone<StringRef>> read = readOwned(file, content.size(), 0);
		// The read must also keep the file open
		file = Reference<IAsyncFile>();
		co_await (success(read) || delay(deterministicRandom()->random01() * 0.02));
		if (read.isReady()) {
			ASSERT(read.get() == StringRef(content));
		} else {
			read.cancel();
		}
	}
	co_await delay(1.0);
	co_await IAsyncFileSystem::filesystem()->deleteFile(path, false);
}

TEST_CASE("/flow/IAsyncFile/writeOwned") {
	std::string path =
	    joinPath(params.getDataDir(), "write_owned_" + deterministicRandom()->randomUniqueID().toString());
	const int blockSize = 4096;
	const int blocks = 50;
	Reference<IAsyncFile> file = co_await IAsyncFileSystem::filesystem()->open(
	    path,
	    IAsyncFile::OPEN_NO_AIO | IAsyncFile::OPEN_READWRITE | IAsyncFile::OPEN_CREATE |
	        IAsyncFile::OPEN_ATOMIC_WRITE_AND_CREATE | IAsyncFile::OPEN_UNCACHED,
	    0600);

	for (int i = 0; i < blocks; ++i) {
		Standalone<StringRef> data = makeString(blockSize);
		memset(mutateString(data), 'a' + i % 26, blockSize);
		Future<Void> write = writeOwned(file, data, int64_t(i) * blockSize);
		// Only the write holds the data now
		data = Standalone<StringRef>();
		co_await (write || delay(deterministicRandom()->random01() * 0.02));
		if (!write.isReady()) {
			write.cancel();
		}
	}

	// A cancelled write still completes, from the data the caller released
	co_await delay(1.0);
	co_await file->sync();
	Standalone<StringRef> written = co_await readOwned(file, blocks * blockSize, 0);
	ASSERT_EQ(written.size(), blocks * blockSize);
	for (int i = 0; i < blocks; ++i) {
		ASSERT(written.substr(i * blockSize, blockSize) == StringRef(std::string(blockSize, 'a' + i % 26)));
	}
	file = Reference<IAsyncFile>();
	co_await IAsyncFileSystem::filesystem()->deleteFile(path, false);
}
