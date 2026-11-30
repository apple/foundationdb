/*
 * AsyncFileWriteChecker.actor.h
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2013-2024 Apple Inc. and the FoundationDB project authors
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
#if defined(NO_INTELLISENSE) && !defined(ASYNC_FILE_WRITE_CHECKER_ACTOR_G_H)
#define ASYNC_FILE_WRITE_CHECKER_ACTOR_G_H
#include "fdbrpc/AsyncFileWriteChecker.actor.g.h"
#elif !defined(ASYNC_FILE_WRITE_CHECKER_ACTOR_H)
#define ASYNC_FILE_WRITE_CHECKER_ACTOR_H

#include "flow/IAsyncFile.h"
#include "crc32/crc32c.h"

#if VALGRIND
#include <memcheck.h>
#endif

#include "flow/actorcompiler.h"
static double millisecondsPerSecond = 1000;

// this class does checksum for the wrapped IAsyncFile in read and writes opertions.
// it maintains a dynamic data structure to store the recently written page and its checksum.
// it has an actor to continuously read and verify checksums for the recently written page,
// and also deletes the corresponding entry upon a successful to avoid using too much memory.
class AsyncFileWriteChecker : public IAsyncFile, public ReferenceCounted<AsyncFileWriteChecker> {
public:
	void addref() override { ReferenceCounted<AsyncFileWriteChecker>::addref(); }
	void delref() override { ReferenceCounted<AsyncFileWriteChecker>::delref(); }

	virtual StringRef getClassName() override { return "AsyncFileWriteChecker"_sr; }

	// For read() and write(), the data buffer must remain valid until the future is ready
	Future<int> read(void* data, int length, int64_t offset) override {
		// Lambda must hold a reference to this to keep it alive until after the read
		auto self = Reference<AsyncFileWriteChecker>::addRef(this);
		return map(m_f->read(data, length, offset), [self, data, offset](int r) {
			self->updateChecksumHistory(false, offset, r, (uint8_t*)data);
			return r;
		});
	}
	Future<Void> readZeroCopy(void** data, int* length, int64_t offset) override {
		// Lambda must hold a reference to this to keep it alive until after the read
		auto self = Reference<AsyncFileWriteChecker>::addRef(this);
		return map(m_f->readZeroCopy(data, length, offset), [self, data, length, offset](Void r) {
			self->updateChecksumHistory(false, offset, *length, (uint8_t*)data);
			return r;
		});
	}

	Future<Void> write(void const* data, int length, int64_t offset) override {
		auto pages = updateChecksumHistory(true, offset, length, (uint8_t*)data);
		auto self = Reference<AsyncFileWriteChecker>::addRef(this);
		return map(m_f->write(data, length, offset), [self, pages](Void r) {
			for (uint32_t page : pages) {
				self->writing.erase(page);
			}
			return r;
		});
	}

	Future<Void> truncate(int64_t size) override {
		auto self = Reference<AsyncFileWriteChecker>::addRef(this);
		return map(m_f->truncate(size), [self, size](Void r) {
			// pages start at 1, so maxFullPage is the last full page still in the file; remove only the pages after it
			int maxFullPage = size / checksumHistoryPageSize;
			int oldSize = self->lru.size();
			self->lru.truncate(maxFullPage + 1);
			checksumHistoryBudget.get() += oldSize - self->lru.size();
			return r;
		});
	}

	Future<Void> sync() override {
		auto self = Reference<AsyncFileWriteChecker>::addRef(this);
		return map(m_f->sync(), [self](Void r) {
			self->syncedTime = AsyncFileWriteChecker::transformTime(now());
			return r;
		});
	}

	Future<Void> flush() override { return m_f->flush(); }
	Future<int64_t> size() const override { return m_f->size(); }
	std::string getFilename() const override { return m_f->getFilename(); }
	void releaseZeroCopy(void* data, int length, int64_t offset) override {
		return m_f->releaseZeroCopy(data, length, offset);
	}
	int64_t debugFD() const override { return m_f->debugFD(); }

	struct WriteInfo {
		WriteInfo() : checksum(0), timestamp(0) {}
		uint32_t checksum;
		uint64_t timestamp; // keep a precision of ms
	};

	static uint64_t transformTime(double unixTime) { return (uint64_t)(unixTime * millisecondsPerSecond); }

	class LRU {
	private:
		uint64_t step;
		std::string fileName;
		std::map<uint64_t, uint32_t> stepToKey;
		std::map<uint32_t, uint64_t> keyToStep; // std::map is to support ::truncate
		std::unordered_map<uint32_t, AsyncFileWriteChecker::WriteInfo> pageContents;

	public:
		LRU(std::string _fileName) {
			step = 0;
			fileName = _fileName;
		}

		void update(uint32_t page, AsyncFileWriteChecker::WriteInfo writeInfo) {
			if (keyToStep.find(page) != keyToStep.end()) {
				// remove its old entry in stepToKey
				stepToKey.erase(keyToStep[page]);
			}
			keyToStep[page] = step;
			stepToKey[step] = page;
			pageContents[page] = writeInfo;
			step++;
		}

		void truncate(uint32_t page) {
			auto it = keyToStep.lower_bound(page);
			// iterate through keyToStep, and remove each page from all three maps
			while (it != keyToStep.end()) {
				uint64_t step = it->second;
				auto next = it;
				next++;
				pageContents.erase(it->first);
				keyToStep.erase(it);
				stepToKey.erase(step);
				it = next;
			}
		}

		uint32_t randomPage() {
			if (keyToStep.size() == 0) {
				return 0;
			}
			auto it = keyToStep.begin();
			std::advance(it, deterministicRandom()->randomInt(0, (int)keyToStep.size()));
			return it->first;
		}

		int size() { return keyToStep.size(); }

		bool exist(uint32_t page) { return keyToStep.find(page) != keyToStep.end(); }

		AsyncFileWriteChecker::WriteInfo find(uint32_t page) {
			auto it = keyToStep.find(page);
			if (it == keyToStep.end()) {
				TraceEvent(SevError, "LRUCheckerTryFindingPageNotExist")
				    .detail("FileName", fileName)
				    .detail("Page", page)
				    .log();
				return AsyncFileWriteChecker::WriteInfo();
			}
			return pageContents[page];
		}

		uint32_t leastRecentlyUsedPage() {
			if (stepToKey.size() == 0) {
				return 0;
			}
			return stepToKey.begin()->second;
		}

		void remove(uint32_t page) {
			if (keyToStep.find(page) == keyToStep.end()) {
				return;
			}
			pageContents.erase(page);
			stepToKey.erase(keyToStep[page]);
			keyToStep.erase(page);
		}
	};

	AsyncFileWriteChecker(Reference<IAsyncFile> f) : m_f(f), lru(f->getFilename()) {
		// Initialize the static history budget the first time (and only the first time) a file is opened.
		if (!checksumHistoryBudget.present()) {
			checksumHistoryBudget = FLOW_KNOBS->PAGE_WRITE_CHECKSUM_HISTORY;
		}
		// unbuffered files (kernel AIO) need the read buffer aligned to 4 KB
		pageBuffer = allocateFast4kAligned(checksumHistoryPageSize);
		totalCheckedSucceed = 0;
		totalCheckedFail = 0;
		// nothing has been synced yet, so no page can be checked until the first sync
		syncedTime = 0;
		lru = LRU(m_f->getFilename());
		checksumWorker = AsyncFileWriteChecker::sweep(this);
		checksumLogger = runChecksumLogger(this);
	}

	~AsyncFileWriteChecker() override {
		checksumHistoryBudget.get() += lru.size();
		freeFast4kAligned(checksumHistoryPageSize, pageBuffer);
	}

	// for tests
	uint64_t getTotalCheckedFail() const { return totalCheckedFail; }
	uint64_t getTotalCheckedSucceed() const { return totalCheckedSucceed; }
	// for tests: unit tests run with PAGE_WRITE_CHECKSUM_HISTORY = 0, so make room to track some pages
	static void ensureChecksumHistoryBudgetForTest(int pages) {
		if (!checksumHistoryBudget.present() || checksumHistoryBudget.get() < pages) {
			checksumHistoryBudget = pages;
		}
	}

private:
	Reference<IAsyncFile> m_f;
	Future<Void> checksumWorker;
	Future<Void> checksumLogger;
	LRU lru;
	void* pageBuffer;
	uint64_t totalCheckedFail, totalCheckedSucceed;
	// transform from unixTime(double) to uint64_t, to retain ms precision.
	uint64_t syncedTime;
	// to avoid concurrent operation, so that the continuous reader will skip a page if it is being written
	std::unordered_set<uint32_t> writing;
	// This is the most page checksum history blocks we will use across all files.
	static Optional<int> checksumHistoryBudget;
	static int checksumHistoryPageSize;

	ACTOR Future<Void> sweep(AsyncFileWriteChecker* self) {
		loop {
			// for each page, read and do checksum
			// scan from the least recently used, thus it is safe to quit if data has not been synced
			// pick the page again on every loop, so pages written while we waited are found
			state uint32_t page = self->lru.leastRecentlyUsedPage();
			if (page == 0 || self->writing.find(page) != self->writing.end()) {
				// no page to check, or the page is being written (avoid concurrent ops)
				wait(delay(FLOW_KNOBS->ASYNC_FILE_WRITE_CHEKCER_CHECKING_DELAY));
				continue;
			}
			// page numbers start at 1, so page p starts at byte (p - 1) * page size
			int64_t offset = (int64_t)(page - 1) * checksumHistoryPageSize;
			// perform a read to verify checksum, it will remove the entry upon success
			int bytesRead = wait(self->read(self->pageBuffer, checksumHistoryPageSize, offset));
			if (bytesRead < checksumHistoryPageSize) {
				// the page is not fully in the file, so it can't be checked; stop tracking it
				if (self->lru.exist(page)) {
					self->lru.remove(page);
					checksumHistoryBudget.get() += 1;
				}
			} else if (self->lru.leastRecentlyUsedPage() == page) {
				// the page was not removed because it has not been synced yet; wait before checking again
				wait(delay(FLOW_KNOBS->ASYNC_FILE_WRITE_CHEKCER_CHECKING_DELAY));
			}
		}
	}

	ACTOR Future<Void> runChecksumLogger(AsyncFileWriteChecker* self) {
		state double delayDuration = FLOW_KNOBS->ASYNC_FILE_WRITE_CHEKCER_LOGGING_INTERVAL;
		loop {
			wait(delay(delayDuration));
			// TODO: add more stats, such as total checked, current entries, budget
			TraceEvent("AsyncFileWriteChecker")
			    .detail("Delay", delayDuration)
			    .detail("Filename", self->getFilename())
			    .detail("TotalCheckedSucceed", self->totalCheckedSucceed)
			    .detail("TotalCheckedFail", self->totalCheckedFail)
			    .detail("CurrentSize", self->lru.size());
		}
	}

	// return true if there are still remaining valid synced pages to check, otherwise false
	// this method removes the page entry from checksum history once the page is checked
	bool verifyChecksum(uint32_t page, uint32_t checksum, uint8_t* start) {
		if (!lru.exist(page)) {
			// it has already been verified succesfully and removed by checksumWorker
			return true;
		}
		// A write to this page is still in flight, so the data just read may be older than the saved checksum
		// (for example, the sweep's read started just before the write). Don't compare now; the page is checked
		// later, after the write finishes.
		if (writing.find(page) != writing.end()) {
			return false;
		}
		WriteInfo history = lru.find(page);
		// only verify checksum for pages have been synced
		if (history.timestamp < syncedTime) {
			if (history.checksum != checksum) {
				TraceEvent(SevError, "AsyncFileLostWriteDetected")
				    .error(checksum_failed())
				    .detail("Filename", getFilename())
				    .detail("PageNumber", page)
				    .detail("Size", lru.size())
				    .detail("Start", (long)start)
				    .detail("ChecksumOfPage", checksum)
				    .detail("ChecksumHistory", history.checksum)
				    .detail("SyncedTime", syncedTime / millisecondsPerSecond)
				    .detail("LastWriteTime", history.timestamp / millisecondsPerSecond);
				totalCheckedFail += 1;
			} else {
				totalCheckedSucceed += 1;
			}
			// the page has been checked, so stop tracking it, even when the check failed;
			// otherwise a failed page stays the oldest one forever and the sweep can't move past it
			checksumHistoryBudget.get() += 1;
			lru.remove(page);
			return true;
		} else {
			return false;
		}
	}

	// stop tracking a page and give its budget unit back
	void forgetPage(uint32_t page) {
		if (lru.exist(page)) {
			lru.remove(page);
			checksumHistoryBudget.get() += 1;
		}
	}

	// Update or check checksum(s) in history for any full pages covered by this operation
	// return the updated pages when updateChecksum is true
	std::vector<uint32_t> updateChecksumHistory(bool updateChecksum, int64_t offset, int len, uint8_t* buf) {
		std::vector<uint32_t> pages;
		// Check or set each full block in the the range
		// page number starts at 1, as we use 0 to indicate invalid page
		uint32_t page = offset / checksumHistoryPageSize + 1; // First page number
		int slack = offset % checksumHistoryPageSize; // Bytes after most recent page boundary
		uint8_t* start = buf; // Position in buffer to start checking from
		// If offset is not page-aligned, move to next page and adjust start
		if (slack != 0) {
			++page;
			start += (checksumHistoryPageSize - slack);
		}
		uint32_t startPage = page;
		uint32_t pageEnd = (offset + len) / checksumHistoryPageSize + 1; // Last page plus 1 (pages start at 1)
		if (updateChecksum && len > 0) {
			// If a write changes only part of a page, the checksum saved for that page still describes the old
			// content. It can't be updated here, because the write doesn't have the rest of the page (that part is
			// only on disk). Checking the old checksum later would report a lost write that never happened, so stop
			// tracking the first page when the write starts in the middle of it, and the last page when the write
			// ends in the middle of it. The page is tracked again the next time a write covers all of it.
			// For example, SQLite's WAL file has a 32-byte header and 4120-byte frames, which don't line up with
			// 4 KB pages.
			if (slack != 0) {
				forgetPage(offset / checksumHistoryPageSize + 1);
			}
			if ((offset + len) % checksumHistoryPageSize != 0) {
				forgetPage((offset + len - 1) / checksumHistoryPageSize + 1);
			}
		}
		while (page < pageEnd) {
			uint32_t checksum = crc32c_append(0xab12fd93, start, checksumHistoryPageSize);
#if VALGRIND
			// It's possible we'll read or write a page where not all of the data is defined, but the checksum of the
			// page is still valid
			VALGRIND_MAKE_MEM_DEFINED_IF_ADDRESSABLE(&checksum, sizeof(uint32_t));
#endif
			// when updateChecksum is true, just update the stored sum and skip checking
			if (updateChecksum) {
				writing.insert(page);
				pages.push_back(page);
				WriteInfo history;
				if (!lru.exist(page)) {
					if (checksumHistoryBudget.get() > 0) {
						checksumHistoryBudget.get() -= 1;
					} else {
						TraceEvent("SkippedPagesDuringUpdateChecksum")
						    .detail("Filename", getFilename())
						    .detail("StartPage", startPage)
						    .detail("CheckedPage", page)
						    .detail("TotalPage", pageEnd);
						break;
					}
				}
				history.timestamp = AsyncFileWriteChecker::transformTime(now());
				history.checksum = checksum;
				lru.update(page, history);
			} else {
				if (!verifyChecksum(page, checksum, start)) {
					break;
				}
			}
			start += checksumHistoryPageSize;
			++page;
		}
		return pages;
	}
};

#include "flow/unactorcompiler.h"
#endif