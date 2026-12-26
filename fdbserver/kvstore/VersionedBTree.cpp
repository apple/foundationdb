/*
 * VersionedBTree.cpp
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

#include "fdbclient/CommitTransaction.h"
#include "fdbclient/FDBTypes.h"
#include "fdbclient/RandomKeyValueUtils.h"
#include "fdbclient/Tuple.h"
#include "fdbrpc/DDSketch.h"
#include "fdbrpc/simulator.h"
#include "DeltaTree.h"
#include "fdbserver/kvstore/IKeyValueStore.h"
#include "IPager.h"
#include "fdbserver/core/Knobs.h"
#include "fdbserver/core/FDBSimulationPolicy.h"
#include "VersionedBTreeDebug.h"
#include "fdbserver/core/WorkerInterface.h"
#include "flow/ActorCollection.h"
#include "flow/CoroUtils.h"
#include "flow/Error.h"
#include "flow/FastRef.h"
#include "flow/flow.h"
#include "flow/genericactors.h"
#include "flow/Histogram.h"
#include "flow/IAsyncFile.h"
#include "flow/IRandom.h"
#include "flow/Knobs.h"
#include "flow/ObjectSerializer.h"
#include "flow/PriorityMultiLock.h"
#include "flow/network.h"
#include "flow/serialize.h"
#include "flow/Trace.h"
#include "flow/UnitTest.h"
#include "fmt/format.h"

#include <boost/intrusive/list.hpp>
#include <cinttypes>
#include <functional>
#include <limits>
#include <map>
#include <random>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <vector>

using namespace std::string_view_literals;

// Older simulated Redwood files derived the test-only XOR secret from the pager filename after erasing the directory
// prefix with `erase(0, lastSlash)`, which intentionally leaves the final slash in the hashed suffix. Keep that exact
// mapping stable so restarted upgrade tests can still read and continue writing those files.
static uint8_t legacyXorWithForPagerName(std::string filename) {
	size_t lastSlash = filename.find_last_of("\\/");
	if (lastSlash != filename.npos) {
		filename.erase(0, lastSlash);
	}
	return filename.empty()
	           ? 0x5e
	           : static_cast<uint8_t>(filename[XXH3_64bits(filename.data(), filename.size()) % filename.size()]);
}

// Legacy XOR pages need the filename-derived byte installed on the ArenaPage before encode/decode.
// XXHash64 pages ignore this state.
static void prepareLegacyXorCompatibility(const Reference<ArenaPage>& page, const std::string& pagerName) {
	if (page->getEncodingType() == EncodingType::XOREncryption_TestOnly_DEPRECATED) {
		page->setLegacyXorWith(legacyXorWithForPagerName(pagerName));
	}
}

// Returns a string where every line in lines is prefixed with prefix
std::string addPrefix(std::string prefix, std::string lines) {
	StringRef m = lines;
	std::string s;
	while (!m.empty()) {
		StringRef line = m.eat("\n");
		s += prefix;
		s += ' ';
		s += line.toString();
		s += '\n';
	}
	return s;
}

// Some convenience functions for debugging to stringify various structures
// Classes can add compatibility by either specializing toString<T> or implementing
//   std::string toString() const;
template <typename T>
std::string toString(const T& o) {
	return o.toString();
}

std::string toString(const std::string& s) {
	return s;
}

std::string toString(StringRef s) {
	return s.printable();
}

std::string toString(LogicalPageID id) {
	if (id == invalidLogicalPageID) {
		return "LogicalPageID{invalid}";
	}
	return format("LogicalPageID{%u}", id);
}

std::string toString(Version v) {
	if (v == invalidVersion) {
		return "invalidVersion";
	}
	return format("@%" PRId64, v);
}

std::string toString(bool b) {
	return b ? "true" : "false";
}

template <typename T>
std::string toString(const Standalone<T>& s) {
	return toString((T)s);
}

template <typename T>
std::string toString(const T* begin, const T* end) {
	std::string r = "{";

	bool comma = false;
	while (begin != end) {
		if (comma) {
			r += ", ";
		} else {
			comma = true;
		}
		r += toString(*begin++);
	}

	r += "}";
	return r;
}

template <typename T>
std::string toString(const std::vector<T>& v) {
	return toString(&v.front(), &v.back() + 1);
}

template <typename T>
std::string toString(const VectorRef<T>& v) {
	return toString(v.begin(), v.end());
}

template <typename K, typename V>
std::string toString(const std::map<K, V>& m) {
	std::string r = "{";
	bool comma = false;
	for (const auto& [key, value] : m) {
		if (comma) {
			r += ", ";
		} else {
			comma = true;
		}
		r += toString(value);
		r += " ";
		r += toString(key);
	}
	r += "}\n";
	return r;
}

template <typename K, typename V>
std::string toString(const std::unordered_map<K, V>& u) {
	std::string r = "{";
	bool comma = false;
	for (const auto& n : u) {
		if (comma) {
			r += ", ";
		} else {
			comma = true;
		}
		r += toString(n.first);
		r += " => ";
		r += toString(n.second);
	}
	r += "}";
	return r;
}

template <typename T>
std::string toString(const Optional<T>& o) {
	if (o.present()) {
		return toString(o.get());
	}
	return "<not present>";
}

template <typename F, typename S>
std::string toString(const std::pair<F, S>& o) {
	return format("{%s, %s}", toString(o.first).c_str(), toString(o.second).c_str());
}

constexpr static int ioMinPriority = 0;
constexpr static int ioLeafPriority = 1;
constexpr static int ioMaxPriority = 3;

// A FIFO queue of T stored as a linked list of pages.
// Main operations are pop(), pushBack(), pushFront(), and flush().
//
// flush() will ensure all queue pages are written to the pager and move the unflushed
// pushFront()'d records onto the front of the queue, in FIFO order.
//
// pop() will only return records that have been flushed, and pops
// from the front of the queue.
//
// Each page contains some number of T items and a link to the next page and starting position on that page.
// When the queue is flushed, the last page in the chain is ended and linked to a newly allocated
// but not-yet-written-to pageID, which future writes after the flush will write to.
// Items pushed onto the front of the queue are written to a separate linked list until flushed,
// at which point that list becomes the new front of the queue.
//
// The write pattern is designed such that no page is ever expected to be valid after
// being written to or updated but not fsync'd.  This is why a new unused page is added
// to the queue, linked to by the last data page, before commit.  The new page can't be
// added and filled with data as part of the next commit because that would mean modifying
// the previous tail page to update its next link, which risks corrupting it and losing
// data that was not yet popped if that write is never fsync'd.
//
// While FIFOQueue stores data inside a pager, it also is used _by_ the pager to hold internal metadata
// such as free lists and logical page remapping activity.
// Therefore, FIFOQueue
//   - does not use versioned page reads
//   - does not use versioned page updates via atomicUpdatePage()
//   - does not update pages in-place
//   - writes to a Page ID only once before freeing it
//
// For clarity, FIFOQueue Page IDs are always typed as PhysicalPageID, as they are always
// physical page IDs since atomic page updates are not used.
//
// Requirements on T
//   - must be trivially copyable
//     OR have a specialization for FIFOQueueCodec<T>
//     OR have the following methods
//       // Deserialize from src into *this, return number of bytes from src consumed
//       int readFromBytes(const uint8_t *src);
//       // Return the size of *this serialized
//       int bytesNeeded() const;
//       // Serialize *this to dst, return number of bytes written to dst
//       int writeToBytes(uint8_t *dst) const;
//  - must be supported by toString(object) (see above)
template <typename T, typename Enable = void>
struct FIFOQueueCodec {
	static T readFromBytes(const uint8_t* src, int& bytesRead) {
		T x;
		bytesRead = x.readFromBytes(src);
		return x;
	}
	static int bytesNeeded(const T& x) { return x.bytesNeeded(); }
	static int writeToBytes(uint8_t* dst, const T& x) { return x.writeToBytes(dst); }
};

template <typename T>
    requires(std::is_trivially_copyable_v<T>)
struct FIFOQueueCodec<T> {
	static_assert(std::is_trivially_copyable<T>::value);
	static T readFromBytes(const uint8_t* src, int& bytesRead) {
		bytesRead = sizeof(T);
		return *(T*)src;
	}
	static int bytesNeeded(const T& x) { return sizeof(T); }
	static int writeToBytes(uint8_t* dst, const T& x) {
		*(T*)dst = x;
		return sizeof(T);
	}
};

template <typename T, typename Codec = FIFOQueueCodec<T>>
class FIFOQueue {
public:
#pragma pack(push, 1)
	struct QueueState {
		constexpr static FileIdentifier file_identifier = 16482812;

		QueueID queueID;

		// First page in the linked-list queue structure
		PhysicalPageID headPageID;
		// Item offset representing the next item in the queue in the first page
		uint16_t headOffset;
		// Last page in the linked-list queue structure, where new entries will be written
		// Note there is no tailPageOffset, it is always 0 because the tail page has never been written
		PhysicalPageID tailPageID;

		uint32_t numPages;
		// numEntries could technically exceed the max page ID so it is 64 bits
		uint64_t numEntries;

		// State for queues that use pages in contiguous blocks of disk space called extents
		bool usesExtents;
		PhysicalPageID prevExtentEndPageID;
		bool tailPageNewExtent; // Tail page points to the start of a new extent

		std::string toString() const {
			return format("{queueID: %u head: %s:%d  tail: %s  numPages: %" PRId64 "  numEntries: %" PRId64
			              "  usesExtents:%d}",
			              queueID,
			              ::toString(headPageID).c_str(),
			              (int)headOffset,
			              ::toString(tailPageID).c_str(),
			              numPages,
			              numEntries,
			              usesExtents);
		}

		template <class Ar>
		void serialize(Ar& ar) {
			serializer(ar,
			           queueID,
			           headPageID,
			           headOffset,
			           tailPageID,
			           numPages,
			           numEntries,
			           usesExtents,
			           prevExtentEndPageID,
			           tailPageNewExtent);
		}
	};

	struct QueuePage {
		// The next page of the queue after this one
		PhysicalPageID nextPageID;
		// The start offset of the next page
		uint16_t nextOffset;
		// The end offset of the current page's data entries
		uint16_t endOffset;
		// Current page within the extent
		PhysicalPageID extentCurPageID;
		// The end page within the extent
		PhysicalPageID extentEndPageID;
		uint16_t itemSpace;
		// Get pointer to data after page header
		const uint8_t* begin() const { return (const uint8_t*)(this + 1); }
		uint8_t* begin() { return (uint8_t*)(this + 1); }
	};
#pragma pack(pop)

	struct Cursor {
		// Queue mode
		enum Mode { NONE, POP, READONLY, WRITE };
		Mode mode;

		// Queue this cursor is accessing
		FIFOQueue* queue;

		// The current page and pageID being read or written to
		PhysicalPageID pageID;
		Reference<ArenaPage> page;

		// The first page ID to be written to the pager, if this cursor has written anything
		PhysicalPageID firstPageIDWritten;

		// Offset after QueuePage::begin() to next read from or write to
		int offset;

		// A read cursor will not read this page (or beyond)
		PhysicalPageID endPageID;

		// Page future and corresponding page ID for the expected next page to be used.  It may not
		// match the current page's next page link because queues can prepended with new front pages.
		Future<Reference<ArenaPage>> nextPageReader;
		PhysicalPageID nextPageID;

		// Future that represents all outstanding write operations previously issued
		// This exists because writing the queue returns void, not a future
		Future<Void> writeOperations;

		// Serializes operations that must wait for IO. It is always taken with takeNoYield(): a yielding take() leaves
		// the lock held but idle while suspended, so concurrent callers see isBusy() and all take the slow path.
		// Reference counted so an operation that is still unwinding after the cursor is gone can release safely.
		Reference<FlowLock> mutex;

		Cursor() : mode(NONE), mutex(makeReference<FlowLock>(1)) {}

		// Initialize a cursor.
		void init(FIFOQueue* q = nullptr,
		          Mode m = NONE,
		          PhysicalPageID initialPageID = invalidPhysicalPageID,
		          bool initExtentInfo = true,
		          bool tailPageNewExtent = false,
		          PhysicalPageID endPage = invalidPhysicalPageID,
		          int readOffset = 0,
		          PhysicalPageID prevExtentEndPageID = invalidPhysicalPageID) {
			queue = q;
			mode = m;
			firstPageIDWritten = invalidPhysicalPageID;
			offset = readOffset;
			endPageID = endPage;
			page.clear();
			writeOperations = Void();

			if (mode == POP || mode == READONLY) {
				// If cursor is not pointed at the end page then start loading it.
				// The end page will not have been written to disk yet.
				pageID = initialPageID;
				if (pageID != endPageID) {
					// For extent based queues, we loads extents at a time during recovery
					if (queue->usesExtents && initExtentInfo)
						loadExtent();
					else
						startNextPageLoad(pageID);
				} else {
					nextPageID = invalidPhysicalPageID;
				}
			} else {
				pageID = invalidPhysicalPageID;
				ASSERT(mode == WRITE ||
				       (initialPageID == invalidPhysicalPageID && readOffset == 0 && endPage == invalidPhysicalPageID));
			}

			debug_printf("FIFOQueue::Cursor(%s) initialized\n", toString().c_str());

			if (mode == WRITE && initialPageID != invalidPhysicalPageID) {
				debug_printf("FIFOQueue::Cursor(%s) init. Adding new page %u\n", toString().c_str(), initialPageID);
				addNewPage(initialPageID, 0, true, initExtentInfo, tailPageNewExtent, prevExtentEndPageID);
			}
		}

		// Reset the read cursor (this is used only for extent based remap queue after recovering the remap
		// queue contents via fastpath extent reads)
		void resetRead() {
			ASSERT(mode == POP || mode == READONLY);
			page.clear();
			if (pageID != endPageID) {
				startNextPageLoad(pageID);
			}
		}

		// Since cursors can have async operations pending which modify their state they can't be copied cleanly
		Cursor(const Cursor& other) = delete;

		~Cursor() { cancel(); }

		// Cancel outstanding operations.  Further use of cursor is not allowed.
		void cancel() {
			nextPageReader.cancel();
			nextPageReader = Future<Reference<ArenaPage>>();
			writeOperations.cancel();
			writeOperations = Future<Void>();
		}

		// A read cursor can be initialized from a pop cursor
		void initReadOnly(const Cursor& c, bool readExtents = false) {
			ASSERT(c.mode == READONLY || c.mode == POP);
			init(c.queue, READONLY, c.pageID, readExtents, false, c.endPageID, c.offset);
		}

		std::string toString() const {
			if (mode == WRITE) {
				return format("{WriteCursor %s:%p pos=%s:%d rawEndOffset=%d}",
				              queue->name.c_str(),
				              this,
				              ::toString(pageID).c_str(),
				              offset,
				              page ? header()->endOffset : -1);
			}
			if (mode == POP || mode == READONLY) {
				return format("{ReadCursor %s:%p pos=%s:%d rawEndOffset=%d endPage=%s nextPage=%s}",
				              queue->name.c_str(),
				              this,
				              ::toString(pageID).c_str(),
				              offset,
				              (page && header()) ? header()->endOffset : -1,
				              ::toString(endPageID).c_str(),
				              ::toString(nextPageID).c_str());
			}
			ASSERT(mode == NONE);
			return format("{NullCursor=%p}", this);
		}

		// Returns true if the mutex cannot be immediately taken.
		bool isBusy() const { return mutex->available() <= 0; }

		// Wait for all operations started before now to be ready, which is done by
		// obtaining and releasing the mutex.
		Future<Void> notBusy() {
			if (isBusy()) {
				Reference<FlowLock> lock = mutex;
				co_await lock->takeNoYield();
				FlowLock::Releaser releaser(*lock);
			}
		}

		// Returns true if any items have been written to the last page
		bool pendingTailWrites() const { return mode == WRITE && offset != 0; }

		QueuePage* header() const { return ((QueuePage*)(page->mutateData())); }

		void setNext(PhysicalPageID pageID, int offset) {
			ASSERT(mode == WRITE);
			QueuePage* p = header();
			p->nextPageID = pageID;
			p->nextOffset = offset;
		}

		void startNextPageLoad(PhysicalPageID id) {
			nextPageID = id;
			debug_printf(
			    "FIFOQueue::Cursor(%s) loadPage start id=%s\n", toString().c_str(), ::toString(nextPageID).c_str());
			nextPageReader = queue->pager->readPage(
			    PagerEventReasons::MetaData, nonBtreeLevel, nextPageID, ioMaxPriority, true, false);
			if (!nextPageReader.isReady()) {
				nextPageReader = waitOrError(nextPageReader, queue->pagerError);
			}
		}

		Future<Void> loadExtent() {
			ASSERT(mode == POP || mode == READONLY);
			debug_printf("FIFOQueue::Cursor(%s) loadExtent\n", toString().c_str());
			page = co_await queue->pager->readExtent(pageID);
			debug_printf("FIFOQueue::Cursor(%s) loadExtent done. Page: %p\n", toString().c_str(), page->rawData());
		}

		void writePage() {
			ASSERT(mode == WRITE);
			debug_printf("FIFOQueue::Cursor(%s) writePage\n", toString().c_str());

			// Zero unused space within itemspace
			memset(header()->begin() + header()->endOffset, 0, header()->itemSpace - header()->endOffset);

			queue->pager->updatePage(
			    PagerEventReasons::MetaData, nonBtreeLevel, VectorRef<PhysicalPageID>(&pageID, 1), page);
			if (firstPageIDWritten == invalidPhysicalPageID) {
				firstPageIDWritten = pageID;
			}
		}

		// Link the current page to newPageID:newOffset and then write it to the pager.
		// The link destination could be a new page at the end of the queue, or the beginning of
		// an existing chain of queue pages.
		// If initializeNewPage is true a page buffer will be allocated for the new page and it will be initialized
		// as a new tail page.
		// if initializeExtentInfo is true in addition to initializeNewPage, update the extentEndPageID info
		// in the mew page being added using newExtentPage and prevExtentEndPageID parameters
		void addNewPage(PhysicalPageID newPageID,
		                int newOffset,
		                bool initializeNewPage,
		                bool initializeExtentInfo = false,
		                bool newExtentPage = false,
		                PhysicalPageID prevExtentEndPageID = invalidPhysicalPageID) {
			ASSERT(mode == WRITE);
			ASSERT(newPageID != invalidPhysicalPageID);
			debug_printf("FIFOQueue::Cursor(%s) Adding page %s initPage=%d initExtentInfo=%d newExtentPage=%d\n",
			             toString().c_str(),
			             ::toString(newPageID).c_str(),
			             initializeNewPage,
			             initializeExtentInfo,
			             newExtentPage);

			// Update existing page/newLastPageID and write, if it exists
			if (page) {
				setNext(newPageID, newOffset);
				debug_printf("FIFOQueue::Cursor(%s) Linked new page %s:%d\n",
				             toString().c_str(),
				             ::toString(newPageID).c_str(),
				             newOffset);
				writePage();
				prevExtentEndPageID = header()->extentEndPageID;
				if (pageID == prevExtentEndPageID)
					newExtentPage = true;
				debug_printf(
				    "FIFOQueue::Cursor(%s) Linked new page. pageID %u, newPageID %u,  prevExtentEndPageID %u\n",
				    toString().c_str(),
				    pageID,
				    newPageID,
				    prevExtentEndPageID);
			}

			pageID = newPageID;
			offset = newOffset;

			if (initializeNewPage) {
				debug_printf("FIFOQueue::Cursor(%s) Initializing new page. usesExtents: %d, initializeExtentInfo: %d\n",
				             toString().c_str(),
				             queue->usesExtents,
				             initializeExtentInfo);
				page = queue->pager->newPageBuffer();
				page->init(EncodingType::XXHash64,
				           queue->usesExtents ? PageType::QueuePageInExtent : PageType::QueuePageStandalone,
				           (uint8_t)queue->queueID);
				setNext(0, 0);
				auto p = header();
				ASSERT(newOffset == 0);
				p->endOffset = 0;
				p->itemSpace = page->dataSize() - sizeof(QueuePage);
				if (g_network->isSimulated() && deterministicRandom()->coinflip()) {
					// Randomly reduce available item space to cause more queue pages to be needed
					int reducedSpace = deterministicRandom()->randomInt(50, p->itemSpace);

					// Zero the eliminated space
					memset(header()->begin() + reducedSpace, 0, p->itemSpace - reducedSpace);

					p->itemSpace = reducedSpace;
				}

				// For extent based queue, update the index of current page within the extent
				if (queue->usesExtents) {
					debug_printf("FIFOQueue::Cursor(%s) Adding page %s init=%d pageCount % " PRId64 "\n",
					             toString().c_str(),
					             ::toString(newPageID).c_str(),
					             initializeNewPage,
					             queue->pager->getPageCount());
					p->extentCurPageID = newPageID;
					if (initializeExtentInfo) {
						int pagesPerExtent = queue->pagesPerExtent;
						if (newExtentPage) {
							p->extentEndPageID = newPageID + pagesPerExtent - 1;
							debug_printf("FIFOQueue::Cursor(%s) newExtentPage. newPageID %u, pagesPerExtent %d, "
							             "ExtentEndPageID: %s\n",
							             toString().c_str(),
							             newPageID,
							             pagesPerExtent,
							             ::toString(p->extentEndPageID).c_str());
						} else {
							p->extentEndPageID = prevExtentEndPageID;
							debug_printf("FIFOQueue::Cursor(%s) Copied ExtentEndPageID: %s\n",
							             toString().c_str(),
							             ::toString(p->extentEndPageID).c_str());
						}
					}
				} else {
					p->extentCurPageID = invalidPhysicalPageID;
					p->extentEndPageID = invalidPhysicalPageID;
				}
			} else {
				debug_printf("FIFOQueue::Cursor(%s) Clearing new page\n", toString().c_str());
				page.clear();
			}
		}

		// Write item to the next position in the current page or, if it won't fit, add a new page and write it there.
		Future<Void> write_impl(T item) {
			ASSERT(this->mode == WRITE);

			Reference<FlowLock> lock;
			FlowLock::Releaser releaser;
			bool mustWait = this->isBusy();
			int bytesNeeded = Codec::bytesNeeded(item);
			bool needNewPage =
			    this->pageID == invalidPhysicalPageID || this->offset + bytesNeeded > this->header()->itemSpace;

			if (g_network->isSimulated()) {
				// Sometimes (1% probability) decide a new page is needed as long as at least 1 item has been
				// written (indicated by non-zero offset) to the current page.
				if ((this->offset > 0) && deterministicRandom()->random01() < 0.01) {
					needNewPage = true;
				}
			}

			debug_printf("FIFOQueue::Cursor(%s) write(%s) mustWait=%d needNewPage=%d\n",
			             this->toString().c_str(),
			             ::toString(item).c_str(),
			             mustWait,
			             needNewPage);

			// If we have to wait for the mutex because it's busy, or we need a new page, then wait for the mutex.
			if (mustWait || needNewPage) {
				lock = this->mutex;
				co_await lock->takeNoYield();
				releaser = FlowLock::Releaser(*lock);

				// If we had to wait because the mutex was busy, then update needNewPage as another writer
				// would have changed the cursor state
				// Otherwise, taking the mutex would be immediate so no other writer could have run
				if (mustWait) {
					needNewPage =
					    this->pageID == invalidPhysicalPageID || this->offset + bytesNeeded > this->header()->itemSpace;
					if (g_network->isSimulated()) {
						// Sometimes (1% probability) decide a new page is needed as long as at least 1 item has been
						// written (indicated by non-zero offset) to the current page.
						if ((this->offset > 0) && deterministicRandom()->random01() < 0.01) {
							needNewPage = true;
						}
					}
				}
			}

			// If we need a new page, add one.
			if (needNewPage) {
				debug_printf("FIFOQueue::Cursor(%s) write(%s) page is full, adding new page\n",
				             this->toString().c_str(),
				             ::toString(item).c_str());
				PhysicalPageID newPageID;
				// If this is an extent based queue, check if there is an available page in current extent
				if (this->queue->usesExtents) {
					bool allocateNewExtent = false;
					if (this->pageID != invalidPhysicalPageID) {
						auto praw = this->header();
						if (praw->extentCurPageID < praw->extentEndPageID) {
							newPageID = praw->extentCurPageID + 1;
						} else {
							allocateNewExtent = true;
						}
					} else {
						allocateNewExtent = true;
					}
					if (allocateNewExtent) {
						PhysicalPageID newPID = co_await this->queue->pager->newExtentPageID(this->queue->queueID);
						newPageID = newPID;
					}
				} else {
					PhysicalPageID newPID = co_await this->queue->pager->newPageID();
					newPageID = newPID;
				}
				this->addNewPage(newPageID, 0, true, true);

				++this->queue->numPages;
			}

			debug_printf(
			    "FIFOQueue::Cursor(%s) write(%s) writing\n", this->toString().c_str(), ::toString(item).c_str());
			auto p = this->header();
			Codec::writeToBytes(p->begin() + this->offset, item);
			this->offset += bytesNeeded;
			p->endOffset = this->offset;
			++this->queue->numEntries;

			if (mustWait || needNewPage) {
				// Prevent possible stack overflow if too many waiters which require no IO are queued up
				// Using static because multiple Cursors can be involved
				static int sinceYield = 0;
				if (++sinceYield == 1000) {
					sinceYield = 0;
					co_await delay(0);
				}
			}
		}

		void write(const T& item) {
			// Start the write.  It may complete immediately if no IO was being waited on
			Future<Void> w = write_impl(item);
			// If it didn't complete immediately, then store the future in operation
			if (!w.isReady()) {
				writeOperations = writeOperations && w;
			}
		}

		// If readNext() cannot complete immediately because it must wait for IO, it will route to here.
		// The purpose of this function is to serialize simultaneous readers on the cursor while letting the
		// common case (>99.8% of the time) be handled with low overhead by the non-actor readNext() function.
		//
		// The mutex will be taken unless locked is true.
		// The next page will be waited for if load is true.
		// Only mutex holders will wait on the page read.
		Future<Optional<T>> waitThenReadNext(Optional<T> inclusiveMaximum, bool locked, bool load) {
			Reference<FlowLock> lock = this->mutex;
			FlowLock::Releaser releaser;

			// Lock the mutex unless the caller already owns it
			if (!locked) {
				debug_printf("FIFOQueue::Cursor(%s) waitThenReadNext locking mutex\n", this->toString().c_str());
				co_await lock->takeNoYield();
				releaser = FlowLock::Releaser(*lock);
			}

			if (load) {
				debug_printf("FIFOQueue::Cursor(%s) waitThenReadNext waiting for page load\n",
				             this->toString().c_str());
				co_await this->nextPageReader;
			}

			Optional<T> result = co_await this->readNext(inclusiveMaximum, true);

			// If the caller did not own the lock, this actor took it above and releases it when it returns
			if (!locked) {
				// Prevent possible stack overflow if too many waiters which require no IO are queued up
				// Using static because multiple Cursors can be involved
				static int sinceYield = 0;
				if (++sinceYield == 1000) {
					sinceYield = 0;
					co_await delay(0);
				}
			}

			co_return result;
		}

		// Read the next item from the cursor, possibly moving to and waiting for a new page if the prior page was
		// exhausted. If the item is <= inclusiveMaximum, then return it after advancing the cursor to the next item.
		// Otherwise, return nothing and do not advance the cursor.
		// If locked is true, the caller owns the mutex. See waitThenReadNext() for more detail.
		Future<Optional<T>> readNext(const Optional<T>& inclusiveMaximum = {}, bool locked = false) {
			if ((mode != POP && mode != READONLY) || pageID == invalidPhysicalPageID || pageID == endPageID) {
				debug_printf("FIFOQueue::Cursor(%s) readNext returning nothing\n", toString().c_str());
				return Optional<T>();
			}

			// If we don't have a lock and the mutex isn't available then acquire it
			if (!locked && isBusy()) {
				return waitThenReadNext(inclusiveMaximum, locked, false);
			}

			// We now know pageID is valid and should be used, but page might not point to it yet
			if (!page) {
				debug_printf("FIFOQueue::Cursor(%s) loading\n", toString().c_str());

				// If the next pageID loading or loaded is not the page we should be reading then restart the load
				// nextPageID could be different because it could be invalid or it could be no longer relevant
				// if the previous commit added new pages to the front of the queue.
				if (pageID != nextPageID) {
					debug_printf("FIFOQueue::Cursor(%s) reloading\n", toString().c_str());
					startNextPageLoad(pageID);
				}

				if (!nextPageReader.isReady()) {
					return waitThenReadNext(inclusiveMaximum, locked, true);
				}

				page = nextPageReader.get();

				// Start loading the next page if it's not the end page
				auto p = header();
				if (p->nextPageID != endPageID) {
					startNextPageLoad(p->nextPageID);
				} else {
					// Prevent a future next page read from reusing the same result as page would have to be updated
					// before the queue would read it again
					nextPageID = invalidPhysicalPageID;
				}
			}
			auto p = header();
			debug_printf("FIFOQueue::Cursor(%s) readNext reading at current position\n", toString().c_str());
			ASSERT(offset < p->endOffset);
			int bytesRead;
			const T result = Codec::readFromBytes(p->begin() + offset, bytesRead);

			if (inclusiveMaximum.present() && inclusiveMaximum.get() < result) {
				debug_printf("FIFOQueue::Cursor(%s) not popping %s, exceeds upper bound %s\n",
				             toString().c_str(),
				             ::toString(result).c_str(),
				             ::toString(inclusiveMaximum.get()).c_str());

				return Optional<T>();
			}

			offset += bytesRead;
			if (mode == POP) {
				--queue->numEntries;
			}
			debug_printf("FIFOQueue::Cursor(%s) after read of %s\n", toString().c_str(), ::toString(result).c_str());
			ASSERT(offset <= p->endOffset);

			// If this page is exhausted, start reading the next page for the next readNext() to use, unless it's the
			// tail page
			if (offset == p->endOffset) {
				debug_printf("FIFOQueue::Cursor(%s) Page exhausted\n", toString().c_str());
				PhysicalPageID oldPageID = pageID;
				PhysicalPageID extentCurPageID = p->extentCurPageID;
				PhysicalPageID extentEndPageID = p->extentEndPageID;
				pageID = p->nextPageID;
				offset = p->nextOffset;

				// If pageID isn't the tail page and nextPageID isn't pageID then start loading the next page
				if (pageID != endPageID && nextPageID != pageID) {
					startNextPageLoad(pageID);
				}

				if (mode == POP) {
					--queue->numPages;
				}

				page.clear();
				debug_printf("FIFOQueue::Cursor(%s) readNext page exhausted, moved to new page\n", toString().c_str());
				if (mode == POP) {
					if (!queue->usesExtents) {
						// Freeing the old page must happen after advancing the cursor and clearing the page reference
						// because freePage() could cause a push onto a queue that causes a newPageID() call which could
						// pop() from this very same queue. Queue pages are freed at version 0 because they can be
						// reused after the next commit.
						queue->pager->freePage(oldPageID, 0);
					} else if (extentCurPageID == extentEndPageID) {
						// Figure out the beginning of the extent
						int pagesPerExtent = queue->pagesPerExtent;
						queue->pager->freeExtent(oldPageID - pagesPerExtent + 1);
					}
				}
			}

			debug_printf("FIFOQueue(%s) %s(inclusiveMaximum=%s) -> %s\n",
			             queue->name.c_str(),
			             (mode == POP ? "pop" : "peek"),
			             ::toString(inclusiveMaximum).c_str(),
			             ::toString(result).c_str());
			return Optional<T>(result);
		}
	};

public:
	FIFOQueue() : pager(nullptr) {}

	~FIFOQueue() { cancel(); }

	// Cancel outstanding operations.  Further use of queue is not allowed.
	void cancel() {
		headReader.cancel();
		tailWriter.cancel();
		headWriter.cancel();
		newTailPage.cancel();
		newTailPage = Future<PhysicalPageID>();
	}

	FIFOQueue(const FIFOQueue& other) = delete;
	void operator=(const FIFOQueue& rhs) = delete;

	// Create a new queue at newPageID
	void create(IPager2* p, PhysicalPageID newPageID, std::string queueName, QueueID id, bool extent) {
		debug_printf("FIFOQueue(%s) create from page %s. usesExtents %d\n",
		             queueName.c_str(),
		             toString(newPageID).c_str(),
		             extent);
		pager = p;
		pagerError = pager->getError();
		name = queueName;
		queueID = id;
		numPages = 1;
		numEntries = 0;
		usesExtents = extent;
		tailPageNewExtent = false;
		prevExtentEndPageID = invalidPhysicalPageID;
		pagesPerExtent = pager->getPagesPerExtent();
		headReader.init(this, Cursor::POP, newPageID, false, false, newPageID, 0);
		tailWriter.init(this, Cursor::WRITE, newPageID, true, true);
		headWriter.init(this, Cursor::WRITE);
		newTailPage = invalidPhysicalPageID;
		debug_printf("FIFOQueue(%s) created\n", queueName.c_str());
	}

	// Load an existing queue from its queue state
	void recover(IPager2* p, const QueueState& qs, std::string queueName, bool loadExtents = true) {
		debug_printf("FIFOQueue(%s) recover from queue state %s\n", queueName.c_str(), qs.toString().c_str());
		pager = p;
		pagerError = pager->getError();
		name = queueName;
		queueID = qs.queueID;
		numPages = qs.numPages;
		numEntries = qs.numEntries;
		usesExtents = qs.usesExtents;
		tailPageNewExtent = qs.tailPageNewExtent;
		prevExtentEndPageID = qs.prevExtentEndPageID;
		pagesPerExtent = pager->getPagesPerExtent();
		headReader.init(this, Cursor::POP, qs.headPageID, loadExtents, false, qs.tailPageID, qs.headOffset);
		tailWriter.init(this,
		                Cursor::WRITE,
		                qs.tailPageID,
		                true,
		                qs.tailPageNewExtent,
		                invalidPhysicalPageID,
		                0,
		                qs.prevExtentEndPageID);
		headWriter.init(this, Cursor::WRITE);
		newTailPage = invalidPhysicalPageID;
		debug_printf("FIFOQueue(%s) recovered\n", queueName.c_str());
	}

	// Reset the head reader (this is used only for extent based remap queue after recovering the remap
	// queue contents via fastpath extent reads)
	void resetHeadReader() {
		headReader.resetRead();
		debug_printf("FIFOQueue(%s) read cursor reset\n", name.c_str());
	}

	// Fast path extent peekAll (this zooms through the queue reading extents at a time)
	// Output interface is a promise stream and one vector of results per extent found is sent to the promise stream
	// Once we are finished reading all the extents of the queue, end_of_stream() is sent to mark completion
	Future<Void> peekAllExt(PromiseStream<Standalone<VectorRef<T>>> res) {
		Cursor c;
		c.initReadOnly(this->headReader, true);

		debug_printf("FIFOQueue::Cursor(%s) peekAllExt begin\n", c.toString().c_str());
		if (c.pageID == invalidPhysicalPageID || c.pageID == c.endPageID) {
			debug_printf("FIFOQueue::Cursor(%s) peekAllExt returning nothing\n", c.toString().c_str());
			res.sendError(end_of_stream());
			co_return;
		}

		int entriesRead = 0;
		// Loop over all the extents in this queue
		while (true) {
			// We now know we are pointing to PageID and it should be read and used, but it may not be loaded yet.
			if (!c.page) {
				debug_printf("FIFOQueue::Cursor(%s) peekAllExt going to Load Extent %s.\n",
				             c.toString().c_str(),
				             ::toString(c.pageID).c_str());
				co_await c.loadExtent();
				co_await yield();
			}

			Standalone<VectorRef<T>> results;
			results.reserve(results.arena(),
			                static_cast<size_t>(this->pagesPerExtent) * this->pager->getPhysicalPageSize() / sizeof(T));

			// Loop over all the pages in this extent
			int pageIdx = 0;
			while (true) {
				// Position the page pointer to current page in the extent
				Reference<ArenaPage> page = c.page->getSubPage(pageIdx++ * this->pager->getPhysicalPageSize(),
				                                               this->pager->getLogicalPageSize());
				debug_printf("FIFOQueue::Cursor(%s) peekALLExt %s. Offset %d\n",
				             c.toString().c_str(),
				             toString(c.pageID).c_str(),
				             c.pageID * this->pager->getPhysicalPageSize());

				try {
					page->postReadHeader(c.pageID);
					page->postReadPayload(c.pageID);
				} catch (Error& e) {
					bool isInjected = false;
					if (g_network->isSimulated()) {
						auto num4kBlocks = std::max(this->pager->getPhysicalPageSize() / 4096, 1);
						auto startBlock = (c.pageID * this->pager->getPhysicalPageSize()) / 4096;
						auto iter = g_simulator->corruptedBlocks.lower_bound(
						    std::make_pair(this->pager->getName(), startBlock));
						if (iter->first == this->pager->getName() && iter->second < startBlock + num4kBlocks) {
							isInjected = true;
						}
					}
					TraceEvent(isInjected ? SevWarnAlways : SevError, "RedwoodChecksumFailed")
					    .error(e)
					    .detail("PageID", c.pageID)
					    .detail("PageSize", this->pager->getPhysicalPageSize())
					    .detail("Offset", c.pageID * this->pager->getPhysicalPageSize())
					    .detail("Filename", this->pager->getName());

					debug_printf("FIFOQueue::Cursor(%s) peekALLExt getSubPage error=%s for %s. Offset %d ",
					             c.toString().c_str(),
					             e.what(),
					             toString(c.pageID).c_str(),
					             c.pageID * this->pager->getPhysicalPageSize());
					if (isInjected) {
						throw e.asInjectedFault();
					}
					throw;
				}

				const QueuePage* p = (const QueuePage*)(page->data());
				int bytesRead;

				// Now loop over all entries inside the current page
				while (true) {
					ASSERT(c.offset < p->endOffset);
					T result = Codec::readFromBytes(p->begin() + c.offset, bytesRead);
					debug_printf(
					    "FIFOQueue::Cursor(%s) after read of %s\n", c.toString().c_str(), ::toString(result).c_str());
					results.push_back(results.arena(), result);
					entriesRead++;

					c.offset += bytesRead;
					ASSERT(c.offset <= p->endOffset);

					if (c.offset == p->endOffset) {
						c.pageID = p->nextPageID;
						c.offset = p->nextOffset;
						debug_printf("FIFOQueue::Cursor(%s) peekAllExt page exhausted, moved to new page\n",
						             c.toString().c_str());
						debug_printf("FIFOQueue:: nextPageID=%s, extentCurPageID=%s, extentEndPageID=%s\n",
						             ::toString(p->nextPageID).c_str(),
						             ::toString(p->extentCurPageID).c_str(),
						             ::toString(p->extentEndPageID).c_str());
						break;
					}
				} // End of Page

				// Check if we have reached the end of the queue
				if (c.pageID == invalidPhysicalPageID || c.pageID == c.endPageID) {
					debug_printf("FIFOQueue::Cursor(%s) peekAllExt Queue exhausted\n", c.toString().c_str());
					res.send(results);

					// Since we have reached the end of the queue, verify that the number of entries read matches
					// the queue metadata. If it does, send end_of_stream() to mark completion, else throw an error
					if (entriesRead != this->numEntries) {
						Error e = internal_error(); // TODO:  Something better?
						TraceEvent(SevError, "RedwoodQueueNumEntriesMisMatch")
						    .error(e)
						    .detail("EntriesRead", entriesRead)
						    .detail("ExpectedEntries", this->numEntries);
						throw e;
					}
					res.sendError(end_of_stream());
					co_return;
				}

				// Check if we have reached the end of current extent
				if (p->extentCurPageID == p->extentEndPageID) {
					c.page.clear();
					debug_printf("FIFOQueue::Cursor(%s) peekAllExt extent exhausted, moved to new extent\n",
					             c.toString().c_str());

					// send an extent worth of entries to the promise stream
					res.send(results);
					this->pager->releaseExtentReadLock();
					break;
				}
			} // End of Extent
		} // End of Queue
	}

	Future<Standalone<VectorRef<T>>> peekAll() {
		Standalone<VectorRef<T>> results;
		Cursor c;
		c.initReadOnly(this->headReader);
		results.reserve(results.arena(), this->numEntries);

		int sinceYield = 0;
		while (true) {
			Optional<T> x = co_await c.readNext();
			if (!x.present()) {
				break;
			}
			results.push_back(results.arena(), x.get());

			// yield periodically to avoid overflowing the stack
			if (++sinceYield >= 100) {
				sinceYield = 0;
				co_await yield();
			}
		}

		co_return results;
	}

	Future<Optional<T>> peek() {
		Cursor c;
		c.initReadOnly(this->headReader);
		Optional<T> x = co_await c.readNext();
		co_return x;
	}

	// Pop the next item on front of queue if it is <= inclusiveMaximum or if inclusiveMaximum is not present
	Future<Optional<T>> pop(Optional<T> inclusiveMaximum = {}) { return headReader.readNext(inclusiveMaximum); }

	QueueState getState() const {
		QueueState s;
		s.queueID = queueID;
		s.headOffset = headReader.offset;
		s.headPageID = headReader.pageID;
		s.tailPageID = tailWriter.pageID;
		s.numEntries = numEntries;
		s.numPages = numPages;
		s.usesExtents = usesExtents;
		s.tailPageNewExtent = tailPageNewExtent;
		s.prevExtentEndPageID = prevExtentEndPageID;

		debug_printf("FIFOQueue(%s) getState(): %s\n", name.c_str(), s.toString().c_str());
		return s;
	}

	void pushBack(const T& item) {
		debug_printf("FIFOQueue(%s) pushBack(%s)\n", name.c_str(), toString(item).c_str());
		tailWriter.write(item);
	}

	void pushFront(const T& item) {
		debug_printf("FIFOQueue(%s) pushFront(%s)\n", name.c_str(), toString(item).c_str());
		headWriter.write(item);
	}

	bool isBusy() const {
		return headWriter.isBusy() || headReader.isBusy() || tailWriter.isBusy() || !newTailPage.isReady();
	}

	// Wait until all previously started operations on each cursor are done and the new tail page is ready
	Future<Void> notBusy() {
		auto f = headWriter.notBusy() && headReader.notBusy() && tailWriter.notBusy() && ready(newTailPage);
		debug_printf("FIFOQueue(%s) notBusy future ready=%d\n", name.c_str(), f.isReady());
		return f;
	}

	// preFlush() prepares this queue to be flushed to disk, but doesn't actually do it so the queue can still
	// be pushed and popped after this operation. It returns whether or not any operations were pending or
	// started during execution.
	//
	// If one or more queues are used by their pager in newPageID() or freePage() operations, then preFlush()
	// must be called on each of them inside a loop that runs until each of the preFlush() calls have returned
	// false twice in a row.
	//
	// The reason for all this is that:
	//   - queue pop() can call pager->freePage() which can call push() on the same or another queue
	//   - queue push() can call pager->newPageID() which can call pop() on the same or another queue
	// This creates a circular dependency with 1 or more queues when those queues are used by the pager
	// to manage free page IDs.
	Future<bool> preFlush() {
		debug_printf("FIFOQueue(%s) preFlush begin\n", this->name.c_str());
		co_await this->notBusy();

		// Completion of the pending operations as of the start of notBusy() could have began new operations,
		// so see if any work is pending now.
		bool workPending = this->isBusy();

		if (!workPending) {
			// A newly created or flushed queue starts out in a state where its tail page to be written to is empty.
			// After pushBack() is called, this is no longer the case and never will be again until the queue is
			// flushed. Before the non-empty tail page is written it must be linked to a new empty page for use after
			// the next flush.  (This is explained more at the top of FIFOQueue but it is because queue pages can only
			// be written once because once they contain durable data a second write to link to a new page could corrupt
			// the existing data if the subsequent commit never succeeds.)
			//
			// If the newTailPage future is ready but it's an invalid page and the tail page we are currently pointed to
			// has had items added to it, then get a new tail page ID.
			if (this->newTailPage.isReady() && this->newTailPage.get() == invalidPhysicalPageID) {
				if (this->tailWriter.pendingTailWrites()) {
					debug_printf("FIFOQueue(%s) preFlush starting to get new page ID\n", this->name.c_str());
					if (this->usesExtents) {
						if (this->tailWriter.pageID == invalidPhysicalPageID) {
							this->newTailPage = this->pager->newExtentPageID(this->queueID);
							this->tailPageNewExtent = true;
							this->prevExtentEndPageID = invalidPhysicalPageID;
						} else {
							auto p = this->tailWriter.header();
							debug_printf(
							    "FIFOQueue(%s) newTailPage tailWriterPage %u extentCurPageID %u, extentEndPageID %u\n",
							    this->name.c_str(),
							    this->tailWriter.pageID,
							    p->extentCurPageID,
							    p->extentEndPageID);
							if (p->extentCurPageID < p->extentEndPageID) {
								this->newTailPage = p->extentCurPageID + 1;
								this->tailPageNewExtent = false;
								this->prevExtentEndPageID = p->extentEndPageID;
							} else {
								this->newTailPage = this->pager->newExtentPageID(this->queueID);
								this->tailPageNewExtent = true;
								this->prevExtentEndPageID = invalidPhysicalPageID;
							}
						}
						debug_printf("FIFOQueue(%s) newTailPage tailPageNewExtent:%d prevExtentEndPageID: %u "
						             "tailWriterPage %u\n",
						             this->name.c_str(),
						             this->tailPageNewExtent,
						             this->prevExtentEndPageID,
						             this->tailWriter.pageID);
					} else {
						this->newTailPage = this->pager->newPageID();
					}
					workPending = true;
				} else {
					if (this->usesExtents) {
						auto p = this->tailWriter.header();
						this->prevExtentEndPageID = p->extentEndPageID;
						this->tailPageNewExtent = false;
						debug_printf("FIFOQueue(%s) newTailPage tailPageNewExtent: %d prevExtentEndPageID: %u "
						             "tailWriterPage %u\n",
						             this->name.c_str(),
						             this->tailPageNewExtent,
						             this->prevExtentEndPageID,
						             this->tailWriter.pageID);
					}
				}
			}
		}

		debug_printf("FIFOQueue(%s) preFlush returning %d\n", this->name.c_str(), workPending);
		co_return workPending;
	}

	void finishFlush() {
		debug_printf("FIFOQueue(%s) finishFlush start\n", name.c_str());
		ASSERT(!isBusy());
		bool initTailWriter = true;

		// If a new tail page was allocated, link the last page of the tail writer to it.
		if (newTailPage.get() != invalidPhysicalPageID) {
			tailWriter.addNewPage(newTailPage.get(), 0, false, false);
			// The flush sequence allocated a page and added it to the queue so increment numPages
			++numPages;

			// newPage() should be ready immediately since a pageID is being explicitly passed.
			ASSERT(!tailWriter.isBusy());

			newTailPage = invalidPhysicalPageID;
			initTailWriter = true;
		}

		// If the headWriter wrote anything, link its tail page to the headReader position and point the headReader
		// to the start of the headWriter
		if (headWriter.pendingTailWrites()) {
			headWriter.addNewPage(headReader.pageID, headReader.offset, false);
			headReader.pageID = headWriter.firstPageIDWritten;
			headReader.offset = 0;
			headReader.page.clear();
		}

		// Update headReader's end page to the new tail page
		headReader.endPageID = tailWriter.pageID;

		// Reset the write cursors
		debug_printf("FIFOQueue(%s) Reset tailWriter cursor. tailPageNewExtent: %d\n", name.c_str(), tailPageNewExtent);
		tailWriter.init(this,
		                Cursor::WRITE,
		                tailWriter.pageID,
		                initTailWriter /*false*/,
		                tailPageNewExtent,
		                invalidPhysicalPageID,
		                0,
		                prevExtentEndPageID);
		headWriter.init(this, Cursor::WRITE);

		debug_printf("FIFOQueue(%s) finishFlush end\n", name.c_str());
	}

	Future<Void> flush() {
		while (true) {
			bool notDone = co_await this->preFlush();
			if (!notDone) {
				break;
			}
		}
		this->finishFlush();
	}

	IPager2* pager;
	QueueID queueID;
	Future<Void> pagerError;

	int64_t numPages;
	int64_t numEntries;
	int pagesPerExtent;
	bool usesExtents;
	bool tailPageNewExtent;
	PhysicalPageID prevExtentEndPageID;

	Cursor headReader;
	Cursor tailWriter;
	Cursor headWriter;

	Future<PhysicalPageID> newTailPage;

	// For debugging
	std::string name;

	void toTraceEvent(TraceEvent& e, const char* prefix) const {
		e.detail(format("%sRecords", prefix), numEntries);
		e.detail(format("%sPages", prefix), numPages);
		e.detail(format("%sRecordsPerPage", prefix), numPages > 0 ? (double)numEntries / numPages : 0);
	}
};

struct RedwoodMetrics {
	constexpr static unsigned int btreeLevels = 5;
	static int maxRecordCount;

	struct EventReasonsArray {
		unsigned int eventReasons[(size_t)PagerEvents::MAXEVENTS][(size_t)PagerEventReasons::MAXEVENTREASONS];

		EventReasonsArray() { clear(); }
		void clear() { memset(eventReasons, 0, sizeof(eventReasons)); }

		void addEventReason(PagerEvents event, PagerEventReasons reason) {
			eventReasons[(size_t)event][(size_t)reason] += 1;
		}

		unsigned int getEventReason(PagerEvents event, PagerEventReasons reason) const {
			return eventReasons[(size_t)event][(size_t)reason];
		}

		std::string toString(unsigned int level, double elapsed) const {
			std::string result;

			const auto& pairs = (level == 0 ? L0PossibleEventReasonPairs : possibleEventReasonPairs);
			PagerEvents prevEvent = pairs.front().first;
			std::string lineStart = (level == 0) ? "" : "\t";

			for (const auto& p : pairs) {
				if (p.first != prevEvent) {
					result += "\n";
					result += lineStart;
				}

				std::string name =
				    format("%s%s", PagerEventsStrings[(int)p.first], PagerEventReasonsStrings[(int)p.second]);
				int count = getEventReason(p.first, p.second);
				result += format("%-15s %8u %8u/s  ", name.c_str(), count, int(count / elapsed));

				prevEvent = p.first;
			}

			return result;
		}

		void toTraceEvent(TraceEvent* t, unsigned int level) const {
			const auto& pairs = (level == 0 ? L0PossibleEventReasonPairs : possibleEventReasonPairs);
			for (const auto& p : pairs) {
				std::string name =
				    format(level == 0 ? "" : "L%d", level) +
				    format("%s%s", PagerEventsStrings[(int)p.first], PagerEventReasonsStrings[(int)p.second]);
				int count = getEventReason(p.first, p.second);
				t->detail(std::move(name), count);
			}
		}
	};

	// Metrics by level
	struct Level {
		struct Counters {
			unsigned int pageRead;
			unsigned int pageReadExt;
			unsigned int pageBuild;
			unsigned int pageBuildExt;
			unsigned int pageCommitStart;
			unsigned int pageModify;
			unsigned int pageModifyExt;
			unsigned int lazyClearRequeue;
			unsigned int lazyClearRequeueExt;
			unsigned int lazyClearFree;
			unsigned int lazyClearFreeExt;
			unsigned int forceUpdate;
			unsigned int detachChild;
			EventReasonsArray events;
		};
		Counters metrics;
		Reference<Histogram> buildFillPctSketch;
		Reference<Histogram> modifyFillPctSketch;
		Reference<Histogram> buildStoredPctSketch;
		Reference<Histogram> modifyStoredPctSketch;
		Reference<Histogram> buildItemCountSketch;
		Reference<Histogram> modifyItemCountSketch;

		Level() { metrics = {}; }

		void clear() { metrics = {}; }
	};

	struct metrics {
		unsigned int opSet;
		unsigned int opSetKeyBytes;
		unsigned int opSetValueBytes;
		unsigned int opClear;
		unsigned int opClearKey;
		unsigned int opCommit;
		unsigned int opGet;
		unsigned int opGetRange;
		unsigned int pagerDiskWrite;
		unsigned int pagerDiskRead;
		unsigned int pagerRemapFree;
		unsigned int pagerRemapCopy;
		unsigned int pagerRemapSkip;
		unsigned int pagerCacheHit;
		unsigned int pagerCacheMiss;
		unsigned int pagerProbeHit;
		unsigned int pagerProbeMiss;
		unsigned int pagerEvictUnhit;
		unsigned int pagerEvictFail;
		unsigned int btreeLeafPreload;
		unsigned int btreeLeafPreloadExt;
	};

	RedwoodMetrics() {
		// All histograms have reset their buckets to 0 in the constructor.
		kvSizeWritten =
		    makeReference<Histogram>(Reference<HistogramRegistry>(), "kvSize", "Written", Histogram::Unit::bytes);
		kvSizeReadByGet =
		    makeReference<Histogram>(Reference<HistogramRegistry>(), "kvSize", "ReadByGet", Histogram::Unit::bytes);
		kvSizeReadByGetRange = makeReference<Histogram>(
		    Reference<HistogramRegistry>(), "kvSize", "ReadByGetRange", Histogram::Unit::bytes);

		ioLock = nullptr;

		// These histograms are used for Btree events, hence level > 0
		unsigned int levelCounter = 0;
		for (RedwoodMetrics::Level& level : levels) {
			if (levelCounter > 0) {
				std::string levelString = "L" + std::to_string(levelCounter);
				level.buildFillPctSketch = makeReference<Histogram>(
				    Reference<HistogramRegistry>(), "buildFillPct", levelString, Histogram::Unit::percentageLinear);
				level.modifyFillPctSketch = makeReference<Histogram>(
				    Reference<HistogramRegistry>(), "modifyFillPct", levelString, Histogram::Unit::percentageLinear);
				level.buildStoredPctSketch = makeReference<Histogram>(
				    Reference<HistogramRegistry>(), "buildStoredPct", levelString, Histogram::Unit::percentageLinear);
				level.modifyStoredPctSketch = makeReference<Histogram>(
				    Reference<HistogramRegistry>(), "modifyStoredPct", levelString, Histogram::Unit::percentageLinear);
				level.buildItemCountSketch = makeReference<Histogram>(Reference<HistogramRegistry>(),
				                                                      "buildItemCount",
				                                                      levelString,
				                                                      Histogram::Unit::countLinear,
				                                                      0,
				                                                      maxRecordCount);
				level.modifyItemCountSketch = makeReference<Histogram>(Reference<HistogramRegistry>(),
				                                                       "modifyItemCount",
				                                                       levelString,
				                                                       Histogram::Unit::countLinear,
				                                                       0,
				                                                       maxRecordCount);
			}
			++levelCounter;
		}
		clear();
	}

	void clear() {
		for (RedwoodMetrics::Level& level : levels) {
			level.clear();
		}
		metric = {};
		startTime = g_network ? now() : 0;
	}

	// btree levels and one extra level for non btree level.
	Level levels[btreeLevels + 1];
	metrics metric;
	// pointer to the priority multi lock used in pager
	PriorityMultiLock* ioLock;

	Reference<Histogram> kvSizeWritten;
	Reference<Histogram> kvSizeReadByGet;
	Reference<Histogram> kvSizeReadByGetRange;
	double startTime;

	// Return number of pages read or written, from cache or disk
	unsigned int pageOps() const {
		// All page reads are either a cache hit, probe hit, or a disk read
		return metric.pagerDiskWrite + metric.pagerDiskRead + metric.pagerCacheHit + metric.pagerProbeHit;
	}

	Level& level(unsigned int level) {
		// Valid levels are from 0 - btreeLevels
		// Level 0 is for operations that are not BTree level specific, as many of the metrics are the same
		// Level 0 - btreeLevels correspond to BTree node height, however heights above btreeLevels are combined
		//           into the level at btreeLevels
		return levels[std::min(level, btreeLevels)];
	}

	void updateMaxRecordCount(int maxRecords) {
		if (maxRecordCount != maxRecords) {
			maxRecordCount = maxRecords;
			for (int i = 1; i <= btreeLevels; ++i) {
				auto& level = levels[i];
				level.buildItemCountSketch->updateUpperBound(maxRecordCount);
				level.modifyItemCountSketch->updateUpperBound(maxRecordCount);
			}
		}
	}

	void logHistograms(double elapsed) {
		// All histograms have reset their buckets to 0 after writeToLog.
		kvSizeWritten->writeToLog(elapsed);
		kvSizeReadByGet->writeToLog(elapsed);
		kvSizeReadByGetRange->writeToLog(elapsed);
		unsigned int levelCounter = 0;
		for (RedwoodMetrics::Level& level : levels) {
			if (levelCounter > 0) {
				level.buildFillPctSketch->writeToLog(elapsed);
				level.modifyFillPctSketch->writeToLog(elapsed);
				level.buildStoredPctSketch->writeToLog(elapsed);
				level.modifyStoredPctSketch->writeToLog(elapsed);
				level.buildItemCountSketch->writeToLog(elapsed);
				level.modifyItemCountSketch->writeToLog(elapsed);
			}
			++levelCounter;
		}
	}

	// This will populate a trace event and/or a string with Redwood metrics.
	// The string is a reasonably well formatted page of information
	void getFields(TraceEvent* e, std::string* s = nullptr, bool skipZeroes = false);

	void getIOLockFields(TraceEvent* e, std::string* s = nullptr);

	std::string toString(bool clearAfter) {
		std::string s;
		getFields(nullptr, &s);
		getIOLockFields(nullptr, &s);

		if (clearAfter) {
			clear();
		}

		return s;
	}
};

// Using a global for Redwood metrics because a single process shouldn't normally have multiple storage engines
int RedwoodMetrics::maxRecordCount = 315;
RedwoodMetrics g_redwoodMetrics = {};
Future<Void> g_redwoodMetricsActor;

static void printRedwoodStats() {
	printf("Stats:\n%s\n", g_redwoodMetrics.toString(true).c_str());
}

Future<Void> redwoodHistogramsLogger(double interval) {
	double currTime{ 0 };
	while (true) {
		currTime = now();
		co_await delay(interval);
		double elapsed = now() - currTime;
		g_redwoodMetrics.logHistograms(elapsed);
	}
}

Future<Void> redwoodMetricsLogger() {
	g_redwoodMetrics.clear();
	[[maybe_unused]] Future<Void> loggingFuture = redwoodHistogramsLogger(SERVER_KNOBS->REDWOOD_HISTOGRAM_INTERVAL);
	while (true) {
		co_await delay(SERVER_KNOBS->REDWOOD_METRICS_INTERVAL);

		TraceEvent e("RedwoodMetrics");
		double elapsed = now() - g_redwoodMetrics.startTime;
		e.detail("Elapsed", elapsed);
		g_redwoodMetrics.getFields(&e);
		g_redwoodMetrics.getIOLockFields(&e);
		g_redwoodMetrics.clear();
	}
}

// Holds an index of recently used objects.
// ObjectType must have these methods
//
//   // Returns true iff the entry can be evicted
//   bool evictable() const;
//
//	 // Ready when object is safe to evict from cache
//   Future<Void> onEvictable() const;
//
//   // Ready when object destruction is safe
//   // Should cancel pending async operations that are safe to cancel when cache is being destroyed
//   Future<Void> cancel() const;
template <class IndexType, class ObjectType>
class ObjectCache : NonCopyable {
	struct Entry;
	using CacheT = std::unordered_map<IndexType, Entry>;

	struct Entry : public boost::intrusive::list_base_hook<> {
		Entry() : hits(0), size(0), freq(0) {}
		IndexType index;
		ObjectType item;
		int hits;
		int size;
		bool ownedByEvictor;
		// Clock only: hits since the front of the eviction order last passed this entry, capped at maxFreq.
		uint8_t freq;
		CacheT* pCache;
	};

	using EvictionOrderT = boost::intrusive::list<Entry>;

public:
	// Object evictor, manages the eviction order for one or more ObjectCaches
	// Not all objects tracked by the Evictor are in its evictionOrder, as ObjectCaches
	// using this Evictor can temporarily remove entries to an external order but they
	// must eventually give them back with moveIn() or remove them with reclaim().
	// The eviction order has the next eviction candidate at the front, and the policy decides what a hit does to it.
	class Evictor : NonCopyable {
	public:
		enum class Policy : uint8_t {
			// Perfect LRU: a hit moves the entry to the back of the eviction order.
			Lru,
			// CLOCK, or second chance: a hit bumps a small counter in place and the entry keeps its position, which
			// is much cheaper than relinking a list node on the hit path. When the front of the eviction order has a
			// nonzero counter, trim() decrements it and moves the entry to the back instead of evicting it.
			Clock,
		};

		// Capped at 3, the most a 2 bit counter can hold, which also matches the S3-FIFO paper's cap.
		static constexpr uint8_t maxFreq = 3;

		explicit Evictor(int64_t sizeLimit = 0) : sizeLimit(sizeLimit) {}

		// Selects the eviction policy. Both policies share one eviction order, so this is safe with pages already
		// cached and takes effect for later hits and evictions.
		//
		// maxSecondChances bounds the second chances one trim() call grants before it evicts the front of the
		// eviction order whatever its counter says. Without it, trimming after every page was hit walks the whole
		// order up to maxFreq times before anything can go, and each step is a pointer chase to a different page. It
		// is a limit on the call rather than on each eviction, so a call that must evict many pages may force some
		// earlier than Clock strictly would. Ignored under Lru.
		void setPolicy(Policy newPolicy, uint32_t maxSecondChances) {
			CODE_PROBE(newPolicy != policy && !evictionOrder.empty(),
			           "Redwood page cache eviction policy changed with pages cached");
			policy = newPolicy;
			this->maxSecondChances = maxSecondChances;
		}
		Policy getPolicy() const { return policy; }

		// Evictors are normally singletons, either one per real process or one per virtual process in simulation
		static Evictor* getEvictor() {
			static Evictor nonSimEvictor;
			static std::map<NetworkAddress, Evictor> simEvictors;

			if (g_network->isSimulated()) {
				return &simEvictors[g_network->getLocalAddress()];
			} else {
				return &nonSimEvictor;
			}
		}

		// Move an entry to a different eviction order, stored outside of the Evictor,
		// but the entry size is still counted against the evictor
		void moveOut(Entry& e, EvictionOrderT& dest) {
			ASSERT(e.ownedByEvictor);
			dest.splice(dest.end(), evictionOrder, EvictionOrderT::s_iterator_to(e));
			e.ownedByEvictor = false;
			// Only moved out to be evicted next, so it must not get a second chance when it comes back.
			e.freq = 0;
			++movedOutCount;
		}

		// Record a cache hit on an entry that is in the eviction order. Under Lru that moves it to the back, under
		// Clock it bumps the entry's counter.
		void recordHit(Entry& e) {
			ASSERT(e.ownedByEvictor);
			if (policy == Policy::Clock) {
				if (e.freq < maxFreq) {
					++e.freq;
				}
				return;
			}
			evictionOrder.splice(evictionOrder.end(), evictionOrder, EvictionOrderT::s_iterator_to(e));
		}

		// Move entire contents of an external eviction order containing entries whose size is part of
		// this Evictor to the front of its eviction order.
		void moveIn(EvictionOrderT& otherOrder) {
			for (auto& e : otherOrder) {
				ASSERT(!e.ownedByEvictor);
				e.ownedByEvictor = true;
				--movedOutCount;
			}
			evictionOrder.splice(evictionOrder.begin(), otherOrder);
		}

		// Add a new item to the back of the eviction order
		void addNew(Entry& e) {
			sizeUsed += e.size;
			evictionOrder.push_back(e);
			e.ownedByEvictor = true;
		}

		void resize(Entry& e, int size) {
			sizeUsed += int64_t(size) - e.size;
			e.size = size;
		}

		// Claim ownership of an entry, removing its size from the current size and removing it
		// from the eviction order if it exists there
		void reclaim(Entry& e) {
			sizeUsed -= e.size;
			// If e is in evictionOrder then remove it
			if (e.ownedByEvictor) {
				evictionOrder.erase(EvictionOrderT::s_iterator_to(e));
				e.ownedByEvictor = false;
			} else {
				// Otherwise, it wasn't so it had to be a movedOut item so decrement the count
				--movedOutCount;
			}
		}

		// Returns the number of entries evicted
		int trim(int additionalSpaceNeeded = 0, int attemptsLeft = FLOW_KNOBS->MAX_EVICT_ATTEMPTS) {
			// While the cache is too big, evict the oldest entry until the oldest entry can't be evicted.
			int evictedCount = 0;
			uint32_t secondChances = 0;
			while (attemptsLeft > 0 && sizeUsed > (sizeLimit - reservedSize - additionalSpaceNeeded) &&
			       !evictionOrder.empty()) {
				if (policy == Policy::Clock && evictionOrder.front().freq > 0) {
					// Passing an entry is not an attempt to evict it, so second chances are bounded by
					// maxSecondChances instead of using up attempts. Otherwise a run of hit pages at the front as long
					// as the attempts could spend all of them and free nothing, leaving the cache over its limit.
					if (secondChances < maxSecondChances) {
						CODE_PROBE(true, "Redwood page cache clock gave a second chance");
						--evictionOrder.front().freq;
						evictionOrder.shift_forward(1);
						++secondChances;
						continue;
					}
					CODE_PROBE(true,
					           "Redwood page cache clock evicted a hit page because its second chance budget ran out");
				}
				--attemptsLeft;

				Entry& toEvict = evictionOrder.front();

				debug_printf("Evictor count=%d sizeUsed=%" PRId64 " sizeLimit=%" PRId64 " sizePenalty=%" PRId64
				             " needed=%d  Trying to evict %s evictable %d\n",
				             (int)evictionOrder.size(),
				             sizeUsed,
				             sizeLimit,
				             reservedSize,
				             additionalSpaceNeeded,
				             ::toString(toEvict.index).c_str(),
				             toEvict.item.evictable());

				if (!toEvict.item.evictable()) {
					// shift the front to the back
					evictionOrder.shift_forward(1);
					++g_redwoodMetrics.metric.pagerEvictFail;
					break;
				} else {
					if (toEvict.hits == 0) {
						++g_redwoodMetrics.metric.pagerEvictUnhit;
					}
					sizeUsed -= toEvict.size;
					debug_printf("Evicting %s\n", ::toString(toEvict.index).c_str());
					evictionOrder.pop_front();
					toEvict.pCache->erase(toEvict.index);
					++evictedCount;
				}
			}
			return evictedCount;
		}

		int64_t getCountUsed() const { return evictionOrder.size() + movedOutCount; }
		int64_t getCountMoved() const { return movedOutCount; }
		int64_t getSizeUsed() const { return sizeUsed + reservedSize; }

		// Only to be used in tests at a point where all ObjectCache instances should be destroyed.
		bool empty() const { return reservedSize == 0 && sizeUsed == 0 && getCountUsed() == 0; }

		std::string toString() const {
			std::string s = format("Evictor {sizeLimit=%" PRId64 " sizeUsed=%" PRId64 " countUsed=%" PRId64
			                       " sizePenalty=%" PRId64 " movedOutCount=%" PRId64,
			                       sizeLimit,
			                       sizeUsed,
			                       getCountUsed(),
			                       reservedSize,
			                       movedOutCount);
			for (auto& entry : evictionOrder) {
				s += format("\n\tindex %s  size %d  evictable %d\n",
				            ::toString(entry.index).c_str(),
				            entry.size,
				            entry.item.evictable());
			}
			s += "}\n";
			return s;
		}

		// Any external data structures whose memory usage should be counted as part of the object cache
		// budget should add their usage to this total and keep it updated.
		int64_t reservedSize = 0;
		int64_t sizeLimit;

	private:
		Policy policy = Policy::Lru;
		uint32_t maxSecondChances = 0;
		EvictionOrderT evictionOrder;
		// Size of all entries in the eviction order or held in external eviction orders
		int64_t sizeUsed = 0;
		// Number of items that have been moveOut()'d to other evictionOrders and aren't back yet
		int64_t movedOutCount = 0;
	};

	explicit ObjectCache(Evictor* evictor = nullptr) : pEvictor(evictor) {
		if (pEvictor == nullptr) {
			pEvictor = Evictor::getEvictor();
		}
	}

	Evictor& evictor() const { return *pEvictor; }

	int64_t getCount() const { return cache.size(); }

	void reserveCount(int count) { cache.reserve(count); }

	// Get the object for i if it exists, else return nullptr.
	// If the object exists, its eviction order will NOT change as this is not a cache hit.
	ObjectType* getIfExists(const IndexType& index) {
		auto i = cache.find(index);
		if (i != cache.end()) {
			++i->second.hits;
			return &i->second.item;
		}
		return nullptr;
	}

	// If index is in cache and not on the prioritized eviction order list, move it there.
	void prioritizeEviction(const IndexType& index) {
		auto i = cache.find(index);
		if (i != cache.end() && i->second.ownedByEvictor) {
			pEvictor->moveOut(i->second, prioritizedEvictions);
		}
	}

	// Get the object for i or create a new one.
	// After a get(), a new object for i is the last in evictionOrder. A hit moves it last under Lru and leaves it in
	// place under Clock.
	// If noHit is set, do not consider this access to be cache hit if the object is present
	// If noMiss is set, do not consider this access to be a cache miss if the object is not present
	ObjectType& get(const IndexType& index, int size, bool noHit = false) {
		Entry& entry = cache[index];

		// If entry is linked into an evictionOrder
		if (entry.is_linked()) {
			if (entry.size != size) {
				// Reused indices can have a different size. Trimming here could evict the entry being returned.
				pEvictor->resize(entry, size);
			}
			// If this access is meant to be a hit
			if (!noHit) {
				++entry.hits;
				// If item eviction is not prioritized, record the hit in the eviction order
				if (entry.ownedByEvictor) {
					pEvictor->recordHit(entry);
				}
			}
		} else {
			// Otherwise it was a cache miss

			// Finish initializing entry
			entry.index = index;
			entry.pCache = &cache;
			entry.hits = 0;
			entry.size = size;
			entry.freq = 0;

			pEvictor->trim(entry.size);
			pEvictor->addNew(entry);
		}

		return entry.item;
	}

	// Clears the cache, saving the entries to second cache, then waits for each item to be evictable and evicts it.
	Future<Void> clear(bool waitForSafeEviction = false) {
		// Claim ownership of all of our cached items, removing them from the evictor's control and quota.
		for (auto& ie : this->cache) {
			this->pEvictor->reclaim(ie.second);
		}

		// All items are in the cache so we don't need the prioritized eviction order anymore, and the cache is about
		// to be destroyed so the prioritizedEvictions head/tail will become invalid.
		this->prioritizedEvictions.clear();

		auto i = this->cache.begin();
		while (i != this->cache.end()) {
			co_await (waitForSafeEviction ? i->second.item.onEvictable() : i->second.item.cancel());
			++i;
		}
		this->cache.clear();
	}

	// Move the prioritized evictions queued to the front of the eviction order
	void flushPrioritizedEvictions() { pEvictor->moveIn(prioritizedEvictions); }

private:
	Evictor* pEvictor;
	CacheT cache;
	EvictionOrderT prioritizedEvictions;
};

template <class T>
Future<T> forwardErrorSlow(Future<T> f, Promise<Void> target, ExplicitVoid = {}) {
	try {
		T x = co_await f;
		co_return x;
	} catch (Error& e) {
		if (e.code() == error_code_actor_cancelled) {
			Promise<Void> targetToRelease(std::move(target));
			Future<T> inputToRelease(std::move(f));
		} else if (target.canBeSet()) {
			target.sendError(e);
		}
		throw;
	}
}

template <class T>
Future<T> forwardError(Future<T> f, Promise<Void> target) {
	if (!f.isReady()) {
		return forwardErrorSlow(std::move(f), std::move(target));
	}
	if (f.isError()) {
		Error error = f.getError();
		if (error.code() != error_code_actor_cancelled && target.canBeSet()) {
			target.sendError(error);
		}
	}
	return f;
}

TEST_CASE("/fdbserver/kvstore/forwardError") {
	{
		Promise<Void> target;
		Future<int> result = forwardError(Future<int>(42), target);
		ASSERT(result.isReady() && !result.isError());
		ASSERT_EQ(result.get(), 42);
		ASSERT(target.canBeSet());
	}
	{
		Promise<Void> target;
		Future<Void> error = target.getFuture();
		Future<int> result = forwardError(Future<int>(io_error()), target);
		ASSERT(result.isError());
		ASSERT(error.isError());
		ASSERT_EQ(error.getError().code(), error_code_io_error);
	}
	{
		Promise<int> source;
		Promise<Void> target;
		Future<Void> error = target.getFuture();
		Future<int> result = forwardError(source.getFuture(), target);
		ASSERT(!result.isReady());
		source.sendError(io_error());
		ASSERT(result.isError());
		ASSERT(error.isError());
		ASSERT_EQ(error.getError().code(), error_code_io_error);
	}
	{
		Promise<int> source;
		Promise<Void> target;
		Future<int> result = forwardError(source.getFuture(), target);
		result.cancel();
		ASSERT(target.canBeSet());
	}
	return Void();
}

constexpr int initialVersion = invalidVersion;

class DWALPagerSnapshot;

// An implementation of IPager2 that supports atomicUpdate() of a page without forcing a change to new page ID.
// It does this internally mapping the original page ID to alternate page IDs by write version.
// The page id remaps are kept in memory and also logged to a "remap queue" which must be reloaded on cold start.
// To prevent the set of remaps from growing unboundedly, once a remap is old enough to be at or before the
// oldest pager version being maintained the remap can be "undone" by popping it from the remap queue,
// copying the alternate page ID's data over top of the original page ID's data, and deleting the remap from memory.
// This process basically describes a "Delayed" Write-Ahead-Log (DWAL) because the remap queue and the newly allocated
// alternate pages it references basically serve as a write ahead log for pages that will eventually be copied
// back to their original location once the original version is no longer needed.
class DWALPager final : public IPager2 {
public:
	using LogicalPageQueueT = FIFOQueue<LogicalPageID>;
	using VersionToPageMapT = std::map<Version, LogicalPageID>;
	using PageToVersionedMapT = std::unordered_map<LogicalPageID, VersionToPageMapT>;
	struct PageCacheEntry {
		template <bool ReadOnly>
		using PageFuture =
		    std::conditional_t<ReadOnly, Future<Reference<const ArenaPage>>, Future<Reference<ArenaPage>>>;

		Future<Reference<ArenaPage>> readFuture;
		Future<Reference<const ArenaPage>> readOnlyFuture;
		Future<Void> writeFuture;
		Future<Void> durableFuture = Future<Void>(Void());

		static Future<Reference<const ArenaPage>> makeReadOnlyFutureSlow(Future<Reference<ArenaPage>> future) {
			Reference<ArenaPage> page = co_await future;
			co_return Reference<const ArenaPage>(std::move(page));
		}

		template <bool ReadOnly>
		static PageFuture<ReadOnly> makePageFuture(Future<Reference<ArenaPage>> future) {
			if constexpr (!ReadOnly) {
				return future;
			} else {
				if (!future.isReady()) {
					return makeReadOnlyFutureSlow(std::move(future));
				}
				if (future.isError()) {
					return Future<Reference<const ArenaPage>>(future.getError());
				}
				return Future<Reference<const ArenaPage>>(Reference<const ArenaPage>(future.get()));
			}
		}

		template <bool ReadOnly>
		PageFuture<ReadOnly> getReadFuture() {
			if constexpr (!ReadOnly) {
				return readFuture;
			} else {
				if (!readFuture.isReady()) {
					return makeReadOnlyFutureSlow(readFuture);
				}
				if (!readOnlyFuture.isValid()) {
					readOnlyFuture = makePageFuture<true>(readFuture);
				}
				return readOnlyFuture;
			}
		}

		void setReadFuture(Future<Reference<ArenaPage>> future) {
			readOnlyFuture = Future<Reference<const ArenaPage>>();
			readFuture = std::move(future);
		}

		bool initialized() const { return readFuture.isValid(); }

		bool reading() const { return !readFuture.isReady(); }

		bool writing() const { return !writeFuture.isReady(); }

		bool pendingDurable() const { return !durableFuture.isReady(); }

		// A written page must stay cached until the write is durable, otherwise a read could go to disk and see the
		// old or a partially written page
		bool evictable() const { return !reading() && !writing() && !pendingDurable(); }

		// Write errors are propagated (callers can ignore them if needed), read errors are not, so failed reads can be
		// retried once the entry ages out
		Future<Void> onEvictable() const { return ready(readFuture) && writeFuture && durableFuture; }

		// Read and write futures are safe to cancel so just cancel them and return. durableFuture is owned by the
		// pager, so it is left alone.
		Future<Void> cancel() {
			writeFuture.cancel();
			readOnlyFuture.cancel();
			readFuture.cancel();
			return Void();
		}
	};
	using PageCacheT = ObjectCache<LogicalPageID, PageCacheEntry>;

	int64_t* getPageCachePenaltySource() override { return &pageCache.evictor().reservedSize; }

	constexpr static PhysicalPageID primaryHeaderPageID = 0;
	constexpr static PhysicalPageID backupHeaderPageID = 1;

#pragma pack(push, 1)
	struct DelayedFreePage {
		Version version;
		LogicalPageID pageID;

		bool operator<(const DelayedFreePage& rhs) const { return version < rhs.version; }

		std::string toString() const {
			return format("DelayedFreePage{%s @%" PRId64 "}", ::toString(pageID).c_str(), version);
		}
	};

	struct RemappedPage {
		enum Type { NONE = 'N', REMAP = 'R', FREE = 'F', DETACH = 'D' };
		explicit RemappedPage(Version v = invalidVersion,
		                      LogicalPageID o = invalidLogicalPageID,
		                      LogicalPageID n = invalidLogicalPageID)
		  : version(v), originalPageID(o), newPageID(n) {}

		Version version;
		LogicalPageID originalPageID;
		LogicalPageID newPageID;

		static Type getTypeOf(LogicalPageID newPageID) {
			if (newPageID == invalidLogicalPageID) {
				return FREE;
			}
			if (newPageID == 0) {
				return DETACH;
			}
			return REMAP;
		}

		Type getType() const { return getTypeOf(newPageID); }

		bool operator<(const RemappedPage& rhs) const { return version < rhs.version; }

		std::string toString() const {
			return format("RemappedPage(%c: %s -> %s %s}",
			              getType(),
			              ::toString(originalPageID).c_str(),
			              ::toString(newPageID).c_str(),
			              ::toString(version).c_str());
		}
	};

	struct ExtentUsedListEntry {
		QueueID queueID;
		LogicalPageID extentID;

		bool operator<(const ExtentUsedListEntry& rhs) const { return queueID < rhs.queueID; }

		std::string toString() const {
			return format("ExtentUsedListEntry{%s @%s}", ::toString(extentID).c_str(), ::toString(queueID).c_str());
		}
	};

#pragma pack(pop)

	using DelayedFreePageQueueT = FIFOQueue<DelayedFreePage>;
	using RemapQueueT = FIFOQueue<RemappedPage>;
	using ExtentUsedListQueueT = FIFOQueue<ExtentUsedListEntry>;

	// If the file already exists, pageSize might be different than desiredPageSize
	// Use pageCacheSizeBytes == 0 to use default from flow knobs
	// If memoryOnly is true, the pager will exist only in memory and once the cache is full writes will fail.
	DWALPager(int desiredPageSize,
	          int desiredExtentSize,
	          std::string filename,
	          int64_t pageCacheSizeBytes,
	          int64_t remapCleanupWindowBytes,
	          int concurrentExtentReads,
	          bool memoryOnly)
	  : ioLock(makeReference<PriorityMultiLock>(FLOW_KNOBS->MAX_OUTSTANDING, SERVER_KNOBS->REDWOOD_IO_PRIORITIES)),
	    pageCacheBytes(pageCacheSizeBytes), desiredPageSize(desiredPageSize), desiredExtentSize(desiredExtentSize),
	    filename(filename), memoryOnly(memoryOnly), remapCleanupWindowBytes(remapCleanupWindowBytes),
	    concurrentExtentReads(new FlowLock(concurrentExtentReads)) {

		// This sets the page cache size and policy for all PageCacheT instances using the same evictor, so the last
		// pager constructed wins. That only affects performance: both policies keep one eviction order, so switching
		// never loses or reorders a cached page.
		pageCache.evictor().sizeLimit = pageCacheBytes;
		ASSERT_GE(SERVER_KNOBS->REDWOOD_PAGE_CACHE_CLOCK_MAX_SECOND_CHANCES, 0);
		pageCache.evictor().setPolicy(SERVER_KNOBS->REDWOOD_PAGE_CACHE_CLOCK ? PageCacheT::Evictor::Policy::Clock
		                                                                     : PageCacheT::Evictor::Policy::Lru,
		                              SERVER_KNOBS->REDWOOD_PAGE_CACHE_CLOCK_MAX_SECOND_CHANCES);

		g_redwoodMetrics.ioLock = ioLock.getPtr();
		if (!g_redwoodMetricsActor.isValid()) {
			g_redwoodMetricsActor = redwoodMetricsLogger();
		}

		commitFuture = Void();
		recoverFuture = forwardError(recover(this), errorPromise);
	}

	std::string getName() const override { return filename; }

	void setPageSize(int size) {
		// Conservative maximum for number of records that can fit in this page size
		g_redwoodMetrics.updateMaxRecordCount(315.0 * size / 4096);

		logicalPageSize = size;
		// Physical page size is the total size of the smallest number of physical blocks needed to store
		// logicalPageSize bytes
		int blocks = 1 + ((logicalPageSize - 1) / smallestPhysicalBlock);
		physicalPageSize = blocks * smallestPhysicalBlock;
		header.pageSize = logicalPageSize;
	}

	void setExtentSize(int size) {
		// if the specified extent size is smaller than the physical page size, round it off to one physical page size
		// physical extent size has to be a multiple of physical page size
		if (size <= physicalPageSize) {
			pagesPerExtent = 1;
		} else {
			pagesPerExtent = 1 + ((size - 1) / physicalPageSize);
		}
		physicalExtentSize = pagesPerExtent * physicalPageSize;
		header.extentSize = size;
	}

	void updateHeaderPage() {
		Value serializedHeader = ObjectWriter::toValue(header, Unversioned());
		ASSERT(serializedHeader.size() <= headerPage->dataSize());
		serializedHeader.copyTo(headerPage->mutateData());

		// Set remaining header bytes to \xff
		memset(
		    headerPage->mutateData() + serializedHeader.size(), 0xff, headerPage->dataSize() - serializedHeader.size());
	}

	void updateLastCommittedHeader() {
		lastCommittedHeaderPage = headerPage->clone();
		lastCommittedHeader = header;
	}

	static Future<Void> recover(DWALPager* self) {
		ASSERT(!self->recoverFuture.isValid());

		bool exists = false;

		if (!self->memoryOnly) {
			int64_t flags = IAsyncFile::OPEN_UNCACHED | IAsyncFile::OPEN_UNBUFFERED | IAsyncFile::OPEN_READWRITE |
			                IAsyncFile::OPEN_LOCK;
			exists = fileExists(self->filename);
			self->fileInitialized = exists;
			if (!exists) {
				flags |= IAsyncFile::OPEN_ATOMIC_WRITE_AND_CREATE | IAsyncFile::OPEN_CREATE;
			}
			self->pageFile = co_await IAsyncFileSystem::filesystem()->open(self->filename, flags, 0644);
		}

		// Header page is always treated as having a page size of smallestPhysicalBlock
		self->setPageSize(smallestPhysicalBlock);

		int64_t fileSize = 0;
		if (exists) {
			fileSize = co_await self->pageFile->size();
		}

		self->fileExtension = Void();

		debug_printf(
		    "DWALPager(%s) recover exists=%d fileSize=%" PRId64 "\n", self->filename.c_str(), exists, fileSize);

		// If the file already exists then try to recover it
		if (exists) {
			debug_printf("DWALPager(%s) recovering using existing file\n", self->filename.c_str());

			// A file that is too short will not be generated by FDB due to the use of OPEN_ATOMIC_WRITE_AND_CREATE, but
			// a corrupted / truncated file caused by some external change is possible.  If the file does not contain at
			// least the primary and backup header pages then it is not initialized.
			if (fileSize < static_cast<int64_t>(self->smallestPhysicalBlock) * 2) {
				throw storage_engine_not_initialized();
			}

			bool recoveredBackupHeader = false;

			// Try to read primary header
			try {
				self->headerPage = co_await self->readHeaderPage(primaryHeaderPageID);
			} catch (Error& e) {
				debug_printf("DWALPager(%s) Primary header read failed with %s\n", self->filename.c_str(), e.what());

				// Errors that can be caused by a corrupted and unsync'd write to the header page can be ignored and the
				// committed, sync'd backup header will be tried. Notably, page_header_wrong_page_id is not included in
				// this list because it means the header checksum passed but this page data is not meant to be at this
				// location, which is a very serious error so recovery should not continue.
				bool tryBackupHeader =
				    (e.code() == error_code_page_header_version_not_supported ||
				     e.code() == error_code_page_encoding_not_supported ||
				     e.code() == error_code_page_decoding_failed || e.code() == error_code_page_header_checksum_failed);

				TraceEvent(SevWarn, "RedwoodRecoveryErrorPrimaryHeaderFailed")
				    .errorUnsuppressed(e)
				    .detail("Filename", self->filename)
				    .detail("PageID", primaryHeaderPageID)
				    .detail("TryingBackupHeader", tryBackupHeader);

				// Don't throw if trying backup header below
				if (!tryBackupHeader) {
					throw;
				}
			}

			// If primary header wasn't valid, try backup header
			if (!self->headerPage.isValid()) {
				// Try to read backup header
				try {
					self->headerPage = co_await self->readHeaderPage(backupHeaderPageID);
					recoveredBackupHeader = true;
				} catch (Error& e) {
					debug_printf("DWALPager(%s) Backup header read failed with %s\n", self->filename.c_str(), e.what());
					TraceEvent(SevWarn, "RedwoodRecoveryErrorBackupHeaderFailed")
					    .error(e)
					    .detail("Filename", self->filename)
					    .detail("PageID", backupHeaderPageID);

					// If this is a restarted sim test, assume this situation was created by the first phase being
					// killed during initialization so the second phase found the file on disk but it is not
					// recoverable.
					if (g_network->isSimulated() && fdbSimulationPolicyState().restarted) {
						throw e.asInjectedFault();
					}

					throw;
				}
			}

			// Get header from the header page data
			self->header =
			    ObjectReader::fromStringRef<PagerCommitHeader>(self->headerPage->dataAsStringRef(), Unversioned());

			if (self->header.formatVersion != PagerCommitHeader::FORMAT_VERSION) {
				Error e = unsupported_format_version();
				TraceEvent(SevWarnAlways, "RedwoodRecoveryFailedWrongVersion")
				    .error(e)
				    .detail("Filename", self->filename)
				    .detail("Version", self->header.formatVersion)
				    .detail("ExpectedVersion", PagerCommitHeader::FORMAT_VERSION);
				throw e;
			}

			self->setPageSize(self->header.pageSize);
			self->filePageCount = fileSize / self->physicalPageSize;
			self->filePageCountPending = self->filePageCount;

			if (self->logicalPageSize != self->desiredPageSize) {
				TraceEvent(SevWarnAlways, "RedwoodPageSizeMismatch")
				    .detail("InstanceName", self->getName())
				    .detail("ExistingPageSize", self->logicalPageSize)
				    .detail("DesiredPageSize", self->desiredPageSize);
			}

			self->setExtentSize(self->header.extentSize);

			self->freeList.recover(self, self->header.freeList, "FreeListRecovered");
			self->extentFreeList.recover(self, self->header.extentFreeList, "ExtentFreeListRecovered");
			self->delayedFreeList.recover(self, self->header.delayedFreeList, "DelayedFreeListRecovered");
			self->extentUsedList.recover(self, self->header.extentUsedList, "ExtentUsedListRecovered");
			self->remapQueue.recover(self, self->header.remapQueue, "RemapQueueRecovered");

			debug_printf("DWALPager(%s) Queue recovery complete.\n", self->filename.c_str());

			// remapQueue entries are recovered using a fast path reading extents at a time
			// we first issue disk reads for remapQueue extents obtained from extentUsedList
			Standalone<VectorRef<ExtentUsedListEntry>> extents = co_await self->extentUsedList.peekAll();
			debug_printf("DWALPager(%s) ExtentUsedList size: %d.\n", self->filename.c_str(), extents.size());
			if (extents.size() > 1) {
				QueueID remapQueueID = self->remapQueue.queueID;
				for (int i = 1; i < extents.size() - 1; i++) {
					if (extents[i].queueID == remapQueueID) {
						LogicalPageID extID = extents[i].extentID;
						debug_printf("DWALPager Extents: ID: %s ", toString(extID).c_str());
						self->readExtent(extID);
					}
				}
			}

			// And here we consume results of the disk reads and populate the remappedPages map
			// Using a promiseStream for the peeked results ensures that we use the CPU to populate the map
			// and the disk concurrently
			PromiseStream<Standalone<VectorRef<RemappedPage>>> remapStream;
			Future<Void> remapRecoverActor;
			remapRecoverActor = self->remapQueue.peekAllExt(remapStream);
			try {
				while (true) {
					auto res = co_await race(remapStream.getFuture(), remapRecoverActor);
					if (res.index() == 0) {
						Standalone<VectorRef<RemappedPage>> remaps = std::get<0>(std::move(res));

						debug_printf("DWALPager(%s) recovery. remaps size: %d, queueEntries: %" PRId64 "\n",
						             self->filename.c_str(),
						             remaps.size(),
						             self->remapQueue.numEntries);
						for (auto& r : remaps) {
							ASSERT_LE(r.version, self->header.committedVersion);
							self->remappedPages[r.originalPageID][r.version] = r.newPageID;
						}
					} else if (res.index() == 1) {

						remapRecoverActor = Never();
					} else {
						UNREACHABLE();
					}
				}
			} catch (Error& e) {
				if (e.code() != error_code_end_of_stream) {
					throw;
				}
			}

			debug_printf("DWALPager(%s) recovery complete. RemappedPagesMap: %s\n",
			             self->filename.c_str(),
			             toString(self->remappedPages).c_str());

			debug_printf("DWALPager(%s) recovery complete. destroy extent cache\n", self->filename.c_str());
			co_await self->extentCache.clear();

			// If the header was recovered from the backup at Page 1 then write and sync it to Page 0 before continuing.
			// If this fails, the backup header is still in tact for the next recovery attempt.
			if (recoveredBackupHeader) {
				// Write the header to page 0
				co_await self->writeHeaderPage(primaryHeaderPageID, self->headerPage);

				// Wait for all outstanding writes to complete
				co_await waitForAll(self->operations);
				self->operations.clear();
				// Sync header
				co_await self->pageFile->sync();
				debug_printf("DWALPager(%s) Header recovery complete.\n", self->filename.c_str());
			}

			// Update the last committed header with the one that was recovered (which is the last known committed
			// header)
			self->updateLastCommittedHeader();
			self->addSnapshot(self->header.committedVersion, self->header.userCommitRecord);

			// Reset the remapQueue head reader for normal reads
			self->remapQueue.resetHeadReader();

			self->remapCleanupFuture = forwardError(remapCleanup(self), self->errorPromise);
		} else {
			// New file that doesn't exist yet, initialize new pager but don't commit/sync it.
			debug_printf("DWALPager(%s) creating new pager\n", self->filename.c_str());

			self->headerPage = self->newPageBuffer();
			self->headerPage->init(EncodingType::XXHash64, PageType::HeaderPage, 0);

			// Now that the header page has been allocated, set page size to desired
			self->setPageSize(self->desiredPageSize);
			self->filePageCount = 0;
			self->filePageCountPending = 0;

			// Now set the extent size, do this always after setting the page size as
			// extent size is a multiple of page size
			self->setExtentSize(self->desiredExtentSize);

			// Write new header using desiredPageSize
			self->header.formatVersion = PagerCommitHeader::FORMAT_VERSION;
			self->header.committedVersion = initialVersion;
			self->header.oldestVersion = initialVersion;

			// There are 2 reserved pages:
			//   Page 0 - header
			//   Page 1 - header backup
			self->header.pageCount = 2;

			// Create queues
			self->header.queueCount = 0;
			self->freeList.create(self, self->newLastPageID(), "FreeList", self->newLastQueueID(), false);
			self->delayedFreeList.create(self, self->newLastPageID(), "DelayedFreeList", self->newLastQueueID(), false);
			self->extentFreeList.create(self, self->newLastPageID(), "ExtentFreeList", self->newLastQueueID(), false);
			self->extentUsedList.create(self, self->newLastPageID(), "ExtentUsedList", self->newLastQueueID(), false);
			LogicalPageID extID = self->newLastExtentID();
			self->remapQueue.create(self, extID, "RemapQueue", self->newLastQueueID(), true);
			self->extentUsedList.pushBack({ self->remapQueue.queueID, extID });

			// The first commit() below will flush the queues and update the queue states in the header,
			// but since the queues will not be used between now and then their states will not change.
			// In order to populate lastCommittedHeader, update the header now with the queue states.
			self->header.freeList = self->freeList.getState();
			self->header.delayedFreeList = self->delayedFreeList.getState();
			self->header.extentFreeList = self->extentFreeList.getState();
			self->header.extentUsedList = self->extentUsedList.getState();
			self->header.remapQueue = self->remapQueue.getState();

			// Serialize header to header page
			self->updateHeaderPage();

			// There is no previously committed header, but the current header state is sufficient to use as the backup
			// header for the next commit, which if recovered would result in a valid empty pager at version 0.
			self->updateLastCommittedHeader();
			self->addSnapshot(initialVersion, KeyRef());

			self->remapCleanupFuture = Void();
		}

		if (!self->memoryOnly) {
			fileSize = co_await self->pageFile->size();
		}

		TraceEvent e(SevInfo, "RedwoodRecoveredPager");
		e.detail("OpenedExisting", exists);
		self->toTraceEvent(e);
		e.log();

		self->recoveryVersion = self->header.committedVersion;
		debug_printf("DWALPager(%s) recovered.  recoveryVersion=%" PRId64 " oldestVersion=%" PRId64
		             " logicalPageSize=%d physicalPageSize=%d headerPageCount=%" PRId64 " filePageCount=%" PRId64 "\n",
		             self->filename.c_str(),
		             self->recoveryVersion,
		             self->header.oldestVersion,
		             self->logicalPageSize,
		             self->physicalPageSize,
		             self->header.pageCount,
		             self->filePageCount);
	}

	void toTraceEvent(TraceEvent& e) const override {
		e.detail("FileName", filename.c_str());
		e.detail("LogicalFileSize", header.pageCount * physicalPageSize);
		e.detail("PhysicalFileSize", filePageCountPending * physicalPageSize);
		e.detail("CommittedVersion", header.committedVersion);
		e.detail("LogicalPageSize", logicalPageSize);
		e.detail("PhysicalPageSize", physicalPageSize);

		remapQueue.toTraceEvent(e, "RemapQueue");
		delayedFreeList.toTraceEvent(e, "FreeQueue");
		freeList.toTraceEvent(e, "DelayedFreeQueue");
		extentUsedList.toTraceEvent(e, "UsedExtentQueue");
		extentFreeList.toTraceEvent(e, "FreeExtentQueue");
		getStorageBytes().toTraceEvent(e);
	}

	static Future<Void> extentCacheClear_impl(Uncancellable, DWALPager* self) { co_await self->extentCache.clear(); }

	void extentCacheClear() override { extentCacheClear_impl(Uncancellable(), this); }

	// get a list of used extents for a given extent based queue (for testing purpose)
	static Future<Standalone<VectorRef<LogicalPageID>>> getUsedExtents_impl(DWALPager* self, QueueID queueID) {
		Standalone<VectorRef<LogicalPageID>> extentIDs;
		extentIDs.reserve(extentIDs.arena(),
		                  self->extentUsedList.numEntries); // TODO this is overreserving. is that a problem?

		Standalone<VectorRef<ExtentUsedListEntry>> extents = co_await self->extentUsedList.peekAll();
		debug_printf("DWALPager(%s) ExtentUsedList size: %d.\n", self->filename.c_str(), extents.size());
		if (extents.size() > 1) {
			for (int i = 1; i < extents.size() - 1; i++) {
				if (extents[i].queueID == queueID) {
					LogicalPageID extID = extents[i].extentID;
					debug_printf("DWALPager Extents: ID: %s ", toString(extID).c_str());
					extentIDs.push_back(extentIDs.arena(), extID);
				}
			}
		}
		co_return extentIDs;
	}

	Future<Standalone<VectorRef<LogicalPageID>>> getUsedExtents(QueueID queueID) override {
		return getUsedExtents_impl(this, queueID);
	}

	void pushExtentUsedList(QueueID queueID, LogicalPageID extID) override {
		extentUsedList.pushBack({ queueID, extID });
	}

	// Allocate a new queueID
	QueueID newLastQueueID() override { return header.queueCount++; }

	Reference<ArenaPage> newPageBuffer(size_t blocks = 1) override {
		return makeReference<ArenaPage>(logicalPageSize * blocks, physicalPageSize * blocks);
	}

	int getPhysicalPageSize() const override { return physicalPageSize; }
	int getLogicalPageSize() const override { return logicalPageSize; }
	int getPagesPerExtent() const override { return pagesPerExtent; }

	// Get a new, previously available page ID.  The page will be considered in-use after the next commit
	// regardless of whether or not it was written to, until it is returned to the pager via freePage()
	static Future<LogicalPageID> newPageID_impl(DWALPager* self) {
		// First try the free list
		Optional<LogicalPageID> freePageID = co_await self->freeList.pop();
		if (freePageID.present()) {
			debug_printf("DWALPager(%s) newPageID() returning %s from free list\n",
			             self->filename.c_str(),
			             toString(freePageID.get()).c_str());
			co_return freePageID.get();
		}

		// Try to reuse pages up to the earlier of the oldest version set by the user or the oldest snapshot still in
		// the snapshots list
		Optional<DelayedFreePage> delayedFreePageID =
		    co_await self->delayedFreeList.pop(DelayedFreePage{ self->effectiveOldestVersion(), 0 });
		if (delayedFreePageID.present()) {
			debug_printf("DWALPager(%s) newPageID() returning %s from delayed free list\n",
			             self->filename.c_str(),
			             toString(delayedFreePageID.get()).c_str());
			co_return delayedFreePageID.get().pageID;
		}

		// Lastly, add a new page to the pager
		LogicalPageID id = self->newLastPageID();
		debug_printf(
		    "DWALPager(%s) newPageID() returning %s at end of file\n", self->filename.c_str(), toString(id).c_str());
		co_return id;
	};

	// Grow the pager file by one page and return it
	LogicalPageID newLastPageID() {
		LogicalPageID id = header.pageCount;
		growPager(1);
		return id;
	}

	Future<LogicalPageID> newPageID() override { return newPageID_impl(this); }

	void growPager(int64_t pages) { header.pageCount += pages; }

	// Get a new, previously available extent and it's first page ID.  The page will be considered in-use after the next
	// commit regardless of whether or not it was written to, until it is returned to the pager via freePage()
	static Future<LogicalPageID> newExtentPageID_impl(DWALPager* self, QueueID queueID) {
		// First try the free list
		Optional<LogicalPageID> freeExtentID = co_await self->extentFreeList.pop();
		if (freeExtentID.present()) {
			debug_printf("DWALPager(%s) remapQueue newExtentPageID() returning %s from free list\n",
			             self->filename.c_str(),
			             toString(freeExtentID.get()).c_str());
			self->extentUsedList.pushBack({ queueID, freeExtentID.get() });
			self->extentUsedList.getState();
			co_return freeExtentID.get();
		}

		// Lastly, add a new extent to the pager
		LogicalPageID id = self->newLastExtentID();
		debug_printf("DWALPager(%s) remapQueue newExtentPageID() returning %s at end of file\n",
		             self->filename.c_str(),
		             toString(id).c_str());
		self->extentUsedList.pushBack({ queueID, id });
		self->extentUsedList.getState();
		co_return id;
	}

	// Grow the pager file by one extent and return it
	// We reserve all the pageIDs within the extent during this step
	// That translates to extentID being same as the return first pageID
	LogicalPageID newLastExtentID() {
		LogicalPageID id = header.pageCount;
		growPager(pagesPerExtent);
		return id;
	}

	Future<LogicalPageID> newExtentPageID(QueueID queueID) override { return newExtentPageID_impl(this, queueID); }

	// Write one block of a page of a physical page in the page file.  Futures returned must be allowed to complete.
	static Future<Void> writePhysicalBlock(DWALPager* self,
	                                       Reference<ArenaPage> page,
	                                       int blockNum,
	                                       int blockSize,
	                                       PhysicalPageID pageID,
	                                       PagerEventReasons reason,
	                                       unsigned int level,
	                                       bool header,
	                                       Uncancellable = Uncancellable()) {

		PriorityMultiLock::Lock lock = co_await self->ioLock->lock(header ? ioMaxPriority : ioMinPriority);
		++g_redwoodMetrics.metric.pagerDiskWrite;
		g_redwoodMetrics.level(level).metrics.events.addEventReason(PagerEvents::PageWrite, reason);
		if (self->memoryOnly) {
			co_return;
		}

		// If a truncation up to include pageID has not yet been completed
		if (pageID >= self->filePageCount) {
			// And no extension pending will include pageID
			if (pageID >= self->filePageCountPending) {
				// Update extension to a new one that waits on the old one and extends further
				self->fileExtension = extendToCover(self, pageID, self->fileExtension);
			}

			// Wait for extension that covers pageID to complete. Await a copy, since the awaiter refers to the future
			// it is given and later writes replace this member while shutdown resets it
			Future<Void> extension = self->fileExtension;
			co_await extension;
		}

		// Note:  Not using forwardError here so a write error won't be discovered until commit time.
		debug_printf("DWALPager(%s) op=writeBlock %s\n", self->filename.c_str(), toString(pageID).c_str());
		co_await self->pageFile->write(
		    page->rawData() + static_cast<int64_t>(blockNum) * blockSize, blockSize, (int64_t)pageID * blockSize);

		// This next line could crash on shutdown because this actor can't be cancelled so self could be destroyed after
		// write, so enable this line with caution when debugging.
		// debug_printf("DWALPager(%s) op=writeBlockDone %s\n", self->filename.c_str(), toString(pageID).c_str());
	}

	static Future<Void> extendToCover(DWALPager* self, uint64_t pageID, Future<Void> previousExtension) {
		// Calculate new page count, round up to nearest multiple of growth size > pageID
		int64_t newPageCount = pageID + SERVER_KNOBS->REDWOOD_PAGEFILE_GROWTH_SIZE_PAGES -
		                       (pageID % SERVER_KNOBS->REDWOOD_PAGEFILE_GROWTH_SIZE_PAGES);

		// Indicate that extension to this new count has been started
		self->filePageCountPending = newPageCount;

		// Wait for any previous extensions to complete
		co_await previousExtension;

		// Grow the file
		co_await self->pageFile->truncate(newPageCount * self->physicalPageSize);

		// Indicate that extension to the new count has been completed
		self->filePageCount = newPageCount;
	}

	// All returned futures are added to the operations vector
	Future<Void> writePhysicalPage(PagerEventReasons reason,
	                               unsigned int level,
	                               Standalone<VectorRef<PhysicalPageID>> pageIDs,
	                               Reference<ArenaPage> page,
	                               bool header = false) {
		debug_printf("DWALPager(%s) op=%s %s encoding=%d ptr=%p\n",
		             filename.c_str(),
		             (header ? "writePhysicalHeader" : "writePhysicalPage"),
		             toString(pageIDs).c_str(),
		             page->getEncodingType(),
		             page->rawData());

		// The actual next commit version is unknown, so the write version of a page is always the
		// last committed version + 1
		page->setWriteInfo(pageIDs.front(), this->getLastCommittedVersion() + 1);

		if (page->getEncodingType() == EncodingType::XOREncryption_TestOnly_DEPRECATED) {
			page = page->clone();
			prepareLegacyXorCompatibility(page, filename);
		}

		page->preWrite(pageIDs.front());

		int blockSize = header ? smallestPhysicalBlock : physicalPageSize;
		Future<Void> f;
		if (pageIDs.size() == 1) {
			f = writePhysicalBlock(this, page, 0, blockSize, pageIDs.front(), reason, level, header);
		} else {
			std::vector<Future<Void>> writers;
			for (int i = 0; i < pageIDs.size(); ++i) {
				Future<Void> p = writePhysicalBlock(this, page, i, blockSize, pageIDs[i], reason, level, header);
				writers.push_back(p);
			}
			f = waitForAll(writers);
		}

		operations.push_back(f);
		return f;
	}

	Future<Void> writeHeaderPage(PhysicalPageID pageID, Reference<ArenaPage> page) {
		return writePhysicalPage(
		    PagerEventReasons::MetaData, nonBtreeLevel, VectorRef<PhysicalPageID>(&pageID, 1), page, true);
	}

	static Future<Void> writePhysicalPageAfter(DWALPager* self,
	                                           Future<Void> after,
	                                           PagerEventReasons reason,
	                                           unsigned int level,
	                                           Standalone<VectorRef<LogicalPageID>> pageIDs,
	                                           Reference<ArenaPage> data) {
		co_await after;
		co_await self->writePhysicalPage(reason, level, pageIDs, data);
	}

	void updatePage(PagerEventReasons reason,
	                unsigned int level,
	                Standalone<VectorRef<LogicalPageID>> pageIDs,
	                Reference<ArenaPage> data) override {
		// Get the cache entry for this page, without counting it as a cache hit as we're replacing its contents now
		// or as a cache miss because there is no benefit to the page already being in cache
		// Similarly, this does not count as a point lookup for reason.
		ASSERT(pageIDs.front() != invalidLogicalPageID);
		PageCacheEntry& cacheEntry = pageCache.get(pageIDs.front(), pageIDs.size() * physicalPageSize, true);
		debug_printf("DWALPager(%s) op=write %s cached=%d reading=%d writing=%d\n",
		             filename.c_str(),
		             toString(pageIDs).c_str(),
		             cacheEntry.initialized(),
		             cacheEntry.initialized() && cacheEntry.reading(),
		             cacheEntry.initialized() && cacheEntry.writing());

		// If the page is still being read then it's not also being written because a write places
		// the new content into readFuture when the write is launched, not when it is completed.
		// Read/write ordering is being enforced so waiting readers will not see the new write.  This
		// is necessary for remap erasure to work correctly since the oldest version of a page, located
		// at the original page ID, could have a pending read when that version is expired (after which
		// future reads of the version are not allowed) and the write of the next newest version over top
		// of the original page begins.
		if (!cacheEntry.initialized()) {
			cacheEntry.writeFuture = detach(writePhysicalPage(reason, level, pageIDs, data));
		} else if (cacheEntry.reading()) {
			// This is very unlikely, maybe impossible in the current pager use cases
			// Wait for the outstanding read to finish, then start the write
			cacheEntry.writeFuture =
			    writePhysicalPageAfter(this, success(cacheEntry.readFuture), reason, level, pageIDs, data);
			// Track the delayed write now, or a commit could write a header before it is issued
			operations.push_back(cacheEntry.writeFuture);
		}

		// If the page is being written, wait for this write before issuing the new write to ensure the
		// writes happen in the correct order
		else if (cacheEntry.writing()) {
			// This is very unlikely, maybe impossible in the current pager use cases
			// Wait for the previous write to finish, then start new write
			cacheEntry.writeFuture = writePhysicalPageAfter(this, cacheEntry.writeFuture, reason, level, pageIDs, data);
			operations.push_back(cacheEntry.writeFuture);
		} else {
			cacheEntry.writeFuture = detach(writePhysicalPage(reason, level, pageIDs, data));
		}

		// The page may already be readable (e.g. a remap cleanup that isn't committed yet), and until the next sync
		// this entry is the only copy of the new contents, so pin it until then
		cacheEntry.durableFuture = nextPageFileSync.getFuture();

		// Always update the page contents immediately regardless of what happened above.
		cacheEntry.setReadFuture(data);
	}

	Future<LogicalPageID> atomicUpdatePage(PagerEventReasons reason,
	                                       unsigned int level,
	                                       LogicalPageID pageID,
	                                       Reference<ArenaPage> data,
	                                       Version v) override {
		debug_printf("DWALPager(%s) op=writeAtomic %s @%" PRId64 "\n", filename.c_str(), toString(pageID).c_str(), v);
		LogicalPageID newID = co_await newPageID();
		updatePage(reason, level, VectorRef<LogicalPageID>(&newID, 1), data);
		// TODO:  Possibly limit size of remap queue since it must be recovered on cold start
		RemappedPage r{ v, pageID, newID };
		remapQueue.pushBack(r);
		auto& versionedMap = remappedPages[pageID];

		if (SERVER_KNOBS->REDWOOD_EVICT_UPDATED_PAGES) {
			// An update page is unlikely to have its old version read again soon, so prioritize its cache eviction
			// If the versioned map is empty for this page then the prior version of the page is at stored at the
			// PhysicalPageID pageID, otherwise it is the last mapped value in the version-ordered map.
			pageCache.prioritizeEviction(versionedMap.empty() ? pageID : versionedMap.rbegin()->second);
		}
		versionedMap[v] = newID;

		debug_printf("DWALPager(%s) pushed %s\n", filename.c_str(), RemappedPage(r).toString().c_str());
		co_return pageID;
	}

	// Free pageID as of version v.  This means that once the oldest readable pager snapshot is at version v, pageID is
	// not longer in use by any structure so it can be used to write new data.
	void freeUnmappedPage(PhysicalPageID pageID, Version v) {
		// If v is older than the oldest version still readable then mark pageID as free as of the next commit
		if (v < effectiveOldestVersion()) {
			debug_printf("DWALPager(%s) op=freeNow %s @%" PRId64 " oldestVersion=%" PRId64 "\n",
			             filename.c_str(),
			             toString(pageID).c_str(),
			             v,
			             lastCommittedHeader.oldestVersion);
			freeList.pushBack(pageID);
		} else {
			// Otherwise add it to the delayed free list
			debug_printf("DWALPager(%s) op=freeLater %s @%" PRId64 " oldestVersion=%" PRId64 "\n",
			             filename.c_str(),
			             toString(pageID).c_str(),
			             v,
			             lastCommittedHeader.oldestVersion);
			delayedFreeList.pushBack({ v, pageID });
		}

		// A freed page is unlikely to be read again soon so prioritize its cache eviction
		if (SERVER_KNOBS->REDWOOD_EVICT_UPDATED_PAGES) {
			pageCache.prioritizeEviction(pageID);
		}
	}

	LogicalPageID detachRemappedPage(LogicalPageID pageID, Version v) override {
		auto i = remappedPages.find(pageID);
		if (i == remappedPages.end()) {
			// Page is not remapped
			return invalidLogicalPageID;
		}

		// Get the page that id was most recently remapped to
		auto iLast = i->second.rbegin();
		LogicalPageID newID = iLast->second;
		ASSERT(RemappedPage::getTypeOf(newID) == RemappedPage::REMAP);

		// If the last change remap was also at v then change the remap to a delete, as it's essentially
		// the same as the original page being deleted at that version and newID being used from then on.
		if (iLast->first == v) {
			debug_printf("DWALPager(%s) op=detachDelete originalID=%s newID=%s @%" PRId64 " oldestVersion=%" PRId64
			             "\n",
			             filename.c_str(),
			             toString(pageID).c_str(),
			             toString(newID).c_str(),
			             v,
			             lastCommittedHeader.oldestVersion);
			iLast->second = invalidLogicalPageID;
			remapQueue.pushBack(RemappedPage{ v, pageID, invalidLogicalPageID });
		} else {
			debug_printf("DWALPager(%s) op=detach originalID=%s newID=%s @%" PRId64 " oldestVersion=%" PRId64 "\n",
			             filename.c_str(),
			             toString(pageID).c_str(),
			             toString(newID).c_str(),
			             v,
			             lastCommittedHeader.oldestVersion);
			// Mark id as converted to its last remapped location as of v
			i->second[v] = 0;
			remapQueue.pushBack(RemappedPage{ v, pageID, 0 });
		}
		return newID;
	}

	void freePage(LogicalPageID pageID, Version v) override {
		// If pageID has been remapped, then it can't be freed until all existing remaps for that page have been undone,
		// so queue it for later deletion during remap cleanup
		auto i = remappedPages.find(pageID);
		if (i != remappedPages.end()) {
			debug_printf("DWALPager(%s) op=freeRemapped %s @%" PRId64 " oldestVersion=%" PRId64 "\n",
			             filename.c_str(),
			             toString(pageID).c_str(),
			             v,
			             lastCommittedHeader.oldestVersion);
			remapQueue.pushBack(RemappedPage{ v, pageID, invalidLogicalPageID });

			// A freed page is unlikely to be read again soon so prioritize its cache eviction
			if (SERVER_KNOBS->REDWOOD_EVICT_UPDATED_PAGES) {
				PhysicalPageID previousPhysicalPage = i->second.rbegin()->second;
				pageCache.prioritizeEviction(previousPhysicalPage);
			}

			i->second[v] = invalidLogicalPageID;
			return;
		}

		freeUnmappedPage(pageID, v);
	};

	static Future<Void> freeExtent_impl(Uncancellable, DWALPager* self, LogicalPageID pageID) {
		self->extentFreeList.pushBack(pageID);
		Optional<ExtentUsedListEntry> freeExtent = co_await self->extentUsedList.pop();
		// Optional<LogicalPageID> freeExtentPageID = co_await self->extentUsedList.pop();
		if (freeExtent.present()) {
			debug_printf("DWALPager(%s) freeExtentPageID() popped %s from used list\n",
			             self->filename.c_str(),
			             toString(freeExtent.get().extentID).c_str());
		}
	}
	void freeExtent(LogicalPageID pageID) override { freeExtent_impl(Uncancellable(), this, pageID); }

	static Future<int> readPhysicalBlock(DWALPager* self,
	                                     Reference<ArenaPage> pageBuffer,
	                                     int pageOffset,
	                                     int blockSize,
	                                     int64_t offset,
	                                     int priority,
	                                     Uncancellable = Uncancellable()) {
		PriorityMultiLock::Lock lock = co_await self->ioLock->lock(std::min(priority, ioMaxPriority));
		++g_redwoodMetrics.metric.pagerDiskRead;
		int bytes = co_await self->pageFile->read(pageBuffer->rawData() + pageOffset, blockSize, offset);
		co_return bytes;
	}

	// Read a physical page from the page file.  Note that header pages use a page size of smallestPhysicalBlock.
	// If the user chosen physical page size is larger, then there will be a gap of unused space after the header pages
	// and before the user-chosen sized pages.
	static Future<Reference<ArenaPage>> readPhysicalPage(DWALPager* self,
	                                                     PhysicalPageID pageID,
	                                                     int priority,
	                                                     bool header,
	                                                     PagerEventReasons reason) {
		ASSERT(!self->memoryOnly);

		Reference<ArenaPage> page =
		    header ? makeReference<ArenaPage>(smallestPhysicalBlock, smallestPhysicalBlock) : self->newPageBuffer();
		debug_printf("DWALPager(%s) op=readPhysicalStart %s ptr=%p header=%d\n",
		             self->filename.c_str(),
		             toString(pageID).c_str(),
		             page->rawData(),
		             header);

		[[maybe_unused]] int readBytes =
		    co_await readPhysicalBlock(self, page, 0, page->rawSize(), (int64_t)pageID * page->rawSize(), priority);
		debug_printf("DWALPager(%s) op=readPhysicalDiskReadComplete %s ptr=%p bytes=%d\n",
		             self->filename.c_str(),
		             toString(pageID).c_str(),
		             page->rawData(),
		             readBytes);

		try {
			page->postReadHeader(pageID);
			prepareLegacyXorCompatibility(page, self->filename);
			page->postReadPayload(pageID);
			debug_printf("DWALPager(%s) op=readPhysicalVerified %s ptr=%p\n",
			             self->filename.c_str(),
			             toString(pageID).c_str(),
			             page->rawData());
		} catch (Error& e) {
			Error err = e;
			if (g_network->isSimulated() && g_simulator->checkInjectedCorruption()) {
				err = err.asInjectedFault();
			}

			// For header pages, event is a warning because the primary header could be read after an unsync'd write,
			// but no other page can.
			TraceEvent(header ? SevWarnAlways : SevError, "RedwoodPageError")
			    .error(err)
			    .detail("Filename", self->filename.c_str())
			    .detail("PageID", pageID)
			    .detail("PageSize", self->physicalPageSize)
			    .detail("Offset", pageID * self->physicalPageSize);

			debug_printf("DWALPager(%s) postread failed for %s with %s\n",
			             self->filename.c_str(),
			             toString(pageID).c_str(),
			             err.what());

			throw err;
		}

		co_return page;
	}

	static Future<Reference<ArenaPage>> readPhysicalMultiPage(DWALPager* self,
	                                                          Standalone<VectorRef<PhysicalPageID>> pageIDs,
	                                                          int priority,
	                                                          Optional<PagerEventReasons> reason) {
		ASSERT(!self->memoryOnly);

		// if (g_network->getCurrentTask() > TaskPriority::DiskRead) {
		// 	wait(delay(0, TaskPriority::DiskRead));
		// }

		Reference<ArenaPage> page = self->newPageBuffer(pageIDs.size());
		debug_printf("DWALPager(%s) op=readPhysicalMultiStart %s ptr=%p\n",
		             self->filename.c_str(),
		             toString(pageIDs).c_str(),
		             page->rawData());

		// TODO:  Could a dispatched read try to write to page after it has been destroyed if this actor is cancelled?
		int blockSize = self->physicalPageSize;
		std::vector<Future<int>> reads;
		reads.reserve(pageIDs.size());
		for (int i = 0; i < pageIDs.size(); ++i) {
			reads.push_back(
			    readPhysicalBlock(self, page, i * blockSize, blockSize, ((int64_t)pageIDs[i]) * blockSize, priority));
		}
		// wait for all the parallel read futures
		co_await waitForAll(reads);

		debug_printf("DWALPager(%s) op=readPhysicalMultiDiskReadsComplete %s ptr=%p bytes=%d\n",
		             self->filename.c_str(),
		             toString(pageIDs).c_str(),
		             page->rawData(),
		             pageIDs.size() * blockSize);

		try {
			page->postReadHeader(pageIDs.front());
			prepareLegacyXorCompatibility(page, self->filename);
			page->postReadPayload(pageIDs.front());
			debug_printf("DWALPager(%s) op=readPhysicalVerified %s ptr=%p bytes=%d\n",
			             self->filename.c_str(),
			             toString(pageIDs).c_str(),
			             page->rawData(),
			             pageIDs.size() * blockSize);
		} catch (Error& e) {
			// For header pages, error is a warning because recovery may still be possible
			TraceEvent(SevError, "RedwoodPageError")
			    .error(e)
			    .detail("Filename", self->filename.c_str())
			    .detail("PageIDs", pageIDs)
			    .detail("PageSize", self->physicalPageSize);

			debug_printf("DWALPager(%s) postread failed for %s with %s\n",
			             self->filename.c_str(),
			             toString(pageIDs).c_str(),
			             e.what());

			throw;
		}

		co_return page;
	}

	Future<Reference<ArenaPage>> readHeaderPage(PhysicalPageID pageID) {
		debug_printf("DWALPager(%s) readHeaderPage %s\n", filename.c_str(), toString(pageID).c_str());
		return readPhysicalPage(this, pageID, ioMaxPriority, true, PagerEventReasons::MetaData);
	}

	// Reads the most recent version of pageID, either previously committed or written using updatePage()
	// in the current commit
	Future<Reference<ArenaPage>> readPage(PagerEventReasons reason,
	                                      unsigned int level,
	                                      PhysicalPageID pageID,
	                                      int priority,
	                                      bool cacheable,
	                                      bool noHit) override {
		return readPageImpl<false>(reason, level, pageID, priority, cacheable, noHit);
	}

	template <bool ReadOnly>
	PageCacheEntry::PageFuture<ReadOnly> readPageImpl(PagerEventReasons reason,
	                                                  unsigned int level,
	                                                  PhysicalPageID pageID,
	                                                  int priority,
	                                                  bool cacheable,
	                                                  bool noHit) {
		// Use cached page if present, without triggering a cache hit.
		// Otherwise, read the page and return it but don't add it to the cache
		debug_printf("DWALPager(%s) op=read %s reason=%s  noHit=%d\n",
		             filename.c_str(),
		             toString(pageID).c_str(),
		             PagerEventReasonsStrings[(int)reason],
		             noHit);
		auto& eventReasons = g_redwoodMetrics.level(level).metrics.events;
		eventReasons.addEventReason(PagerEvents::CacheLookup, reason);
		if (!cacheable) {
			debug_printf("DWALPager(%s) op=readUncached %s\n", filename.c_str(), toString(pageID).c_str());
			PageCacheEntry* pCacheEntry = pageCache.getIfExists(pageID);
			if (pCacheEntry != nullptr) {
				++g_redwoodMetrics.metric.pagerProbeHit;
				debug_printf("DWALPager(%s) op=readUncachedHit %s\n", filename.c_str(), toString(pageID).c_str());
				return pCacheEntry->getReadFuture<ReadOnly>();
			}
			++g_redwoodMetrics.metric.pagerProbeMiss;
			debug_printf("DWALPager(%s) op=readUncachedMiss %s\n", filename.c_str(), toString(pageID).c_str());
			return PageCacheEntry::makePageFuture<ReadOnly>(
			    forwardError(readPhysicalPage(this, pageID, priority, false, reason), errorPromise));
		}
		PageCacheEntry& cacheEntry = pageCache.get(pageID, physicalPageSize, noHit);
		debug_printf("DWALPager(%s) op=read %s cached=%d reading=%d writing=%d noHit=%d\n",
		             filename.c_str(),
		             toString(pageID).c_str(),
		             cacheEntry.initialized(),
		             cacheEntry.initialized() && cacheEntry.reading(),
		             cacheEntry.initialized() && cacheEntry.writing(),
		             noHit);
		if (!cacheEntry.initialized()) {
			debug_printf("DWALPager(%s) issuing actual read of %s\n", filename.c_str(), toString(pageID).c_str());
			cacheEntry.setReadFuture(
			    forwardError(readPhysicalPage(this, pageID, priority, false, reason), errorPromise));
			cacheEntry.writeFuture = Void();

			++g_redwoodMetrics.metric.pagerCacheMiss;
			eventReasons.addEventReason(PagerEvents::CacheMiss, reason);
		} else {
			++g_redwoodMetrics.metric.pagerCacheHit;
			eventReasons.addEventReason(PagerEvents::CacheHit, reason);
		}
		return cacheEntry.getReadFuture<ReadOnly>();
	}

	Future<Reference<ArenaPage>> readMultiPage(PagerEventReasons reason,
	                                           unsigned int level,
	                                           VectorRef<PhysicalPageID> pageIDs,
	                                           int priority,
	                                           bool cacheable,
	                                           bool noHit) override {
		return readMultiPageImpl<false>(reason, level, pageIDs, priority, cacheable, noHit);
	}

	template <bool ReadOnly>
	PageCacheEntry::PageFuture<ReadOnly> readMultiPageImpl(PagerEventReasons reason,
	                                                       unsigned int level,
	                                                       VectorRef<PhysicalPageID> pageIDs,
	                                                       int priority,
	                                                       bool cacheable,
	                                                       bool noHit) {
		// Use cached page if present, without triggering a cache hit.
		// Otherwise, read the page and return it but don't add it to the cache
		debug_printf("DWALPager(%s) op=read %s reason=%s noHit=%d\n",
		             filename.c_str(),
		             toString(pageIDs).c_str(),
		             PagerEventReasonsStrings[(int)reason],
		             noHit);
		auto& eventReasons = g_redwoodMetrics.level(level).metrics.events;
		eventReasons.addEventReason(PagerEvents::CacheLookup, reason);
		if (!cacheable) {
			debug_printf("DWALPager(%s) op=readUncached %s\n", filename.c_str(), toString(pageIDs).c_str());
			PageCacheEntry* pCacheEntry = pageCache.getIfExists(pageIDs.front());
			if (pCacheEntry != nullptr) {
				++g_redwoodMetrics.metric.pagerProbeHit;
				debug_printf("DWALPager(%s) op=readUncachedHit %s\n", filename.c_str(), toString(pageIDs).c_str());
				return pCacheEntry->getReadFuture<ReadOnly>();
			}
			++g_redwoodMetrics.metric.pagerProbeMiss;
			debug_printf("DWALPager(%s) op=readUncachedMiss %s\n", filename.c_str(), toString(pageIDs).c_str());
			return PageCacheEntry::makePageFuture<ReadOnly>(
			    forwardError(readPhysicalMultiPage(this, pageIDs, priority, reason), errorPromise));
		}

		PageCacheEntry& cacheEntry = pageCache.get(pageIDs.front(), pageIDs.size() * physicalPageSize, noHit);
		debug_printf("DWALPager(%s) op=read %s cached=%d reading=%d writing=%d noHit=%d\n",
		             filename.c_str(),
		             toString(pageIDs).c_str(),
		             cacheEntry.initialized(),
		             cacheEntry.initialized() && cacheEntry.reading(),
		             cacheEntry.initialized() && cacheEntry.writing(),
		             noHit);
		if (!cacheEntry.initialized()) {
			debug_printf("DWALPager(%s) issuing actual read of %s\n", filename.c_str(), toString(pageIDs).c_str());
			cacheEntry.setReadFuture(
			    forwardError(readPhysicalMultiPage(this, pageIDs, priority, reason), errorPromise));
			cacheEntry.writeFuture = Void();

			++g_redwoodMetrics.metric.pagerCacheMiss;
			eventReasons.addEventReason(PagerEvents::CacheMiss, reason);
		} else {
			++g_redwoodMetrics.metric.pagerCacheHit;
			eventReasons.addEventReason(PagerEvents::CacheHit, reason);
		}
		return cacheEntry.getReadFuture<ReadOnly>();
	}

	PhysicalPageID getPhysicalPageID(LogicalPageID pageID, Version v) {
		auto i = remappedPages.find(pageID);

		if (i != remappedPages.end()) {
			auto j = i->second.upper_bound(v);
			if (j != i->second.begin()) {
				--j;
				debug_printf("DWALPager(%s) op=lookupRemapped %s @%" PRId64 " -> %s\n",
				             filename.c_str(),
				             toString(pageID).c_str(),
				             v,
				             toString(j->second).c_str());
				pageID = j->second;
				if (pageID == invalidLogicalPageID) {
					debug_printf(
					    "DWALPager(%s) remappedPagesMap: %s\n", filename.c_str(), toString(remappedPages).c_str());
				}

				ASSERT(pageID != invalidLogicalPageID);
			}
		} else {
			debug_printf("DWALPager(%s) op=lookupNotRemapped %s @%" PRId64 " (not remapped)\n",
			             filename.c_str(),
			             toString(pageID).c_str(),
			             v);
		}

		return (PhysicalPageID)pageID;
	}

	Future<Reference<const ArenaPage>> readPageAtVersion(PagerEventReasons reason,
	                                                     unsigned int level,
	                                                     LogicalPageID logicalID,
	                                                     int priority,
	                                                     Version v,
	                                                     bool cacheable,
	                                                     bool noHit) {
		PhysicalPageID physicalID = getPhysicalPageID(logicalID, v);
		return readPageImpl<true>(reason, level, physicalID, priority, cacheable, noHit);
	}

	Future<Reference<const ArenaPage>> readMultiPageAtSnapshot(PagerEventReasons reason,
	                                                           unsigned int level,
	                                                           VectorRef<PhysicalPageID> pageIDs,
	                                                           int priority,
	                                                           bool cacheable,
	                                                           bool noHit) {
		return readMultiPageImpl<true>(reason, level, pageIDs, priority, cacheable, noHit);
	}

	void releaseExtentReadLock() override { concurrentExtentReads->release(); }

	// Read the physical extent at given pageID
	// NOTE that we use the same interface (<ArenaPage>) for the extent as the page
	static Future<Reference<ArenaPage>> readPhysicalExtent(DWALPager* self, PhysicalPageID pageID, int readSize = 0) {
		// First take the concurrentExtentReads lock to avoid issuing too many reads concurrently
		co_await self->concurrentExtentReads->take();

		ASSERT(!self->memoryOnly);

		if (g_network->getCurrentTask() > TaskPriority::DiskRead) {
			co_await delay(0, TaskPriority::DiskRead);
		}

		// readSize may not be equal to the physical extent size (for the first and last extents)
		// but otherwise use the full physical extent size
		if (readSize == 0) {
			readSize = self->physicalExtentSize;
		}

		auto extent = makeReference<ArenaPage>(readSize, readSize);

		// physicalReadSize is the size of disk read we intend to issue
		auto physicalReadSize = SERVER_KNOBS->REDWOOD_DEFAULT_EXTENT_READ_SIZE;
		auto parallelReads = readSize / physicalReadSize;
		auto lastReadSize = readSize % physicalReadSize;

		debug_printf("DWALPager(%s) op=readPhysicalExtentStart %s readSize %d offset %" PRId64
		             " physicalReadSize %d parallelReads %d\n",
		             self->filename.c_str(),
		             toString(pageID).c_str(),
		             readSize,
		             (int64_t)pageID * (self->physicalPageSize),
		             physicalReadSize,
		             parallelReads);

		// we split the extent read into a number of parallel disk reads based on the determined physical
		// disk read size. All those reads are issued in parallel and their futures are stored into the following
		// reads vector
		std::vector<Future<int>> reads;
		int i;
		int64_t startOffset = (int64_t)pageID * (self->physicalPageSize);
		int64_t currentOffset;
		for (i = 0; i < parallelReads; i++) {
			currentOffset = static_cast<int64_t>(i) * physicalReadSize;
			debug_printf("DWALPager(%s) current offset %" PRId64 "\n", self->filename.c_str(), currentOffset);
			++g_redwoodMetrics.metric.pagerDiskRead;
			reads.push_back(self->readPhysicalBlock(
			    self, extent, currentOffset, physicalReadSize, startOffset + currentOffset, ioMaxPriority));
		}

		// Handle the last read separately as it may be smaller than physicalReadSize
		if (lastReadSize) {
			currentOffset = static_cast<int64_t>(i) * physicalReadSize;
			debug_printf("DWALPager(%s) iter %d current offset %" PRId64 " lastReadSize %d\n",
			             self->filename.c_str(),
			             i,
			             currentOffset,
			             lastReadSize);
			++g_redwoodMetrics.metric.pagerDiskRead;
			reads.push_back(self->readPhysicalBlock(
			    self, extent, currentOffset, lastReadSize, startOffset + currentOffset, ioMaxPriority));
		}

		// wait for all the parallel read futures for the given extent
		co_await waitForAll(reads);

		debug_printf("DWALPager(%s) op=readPhysicalExtentComplete %s ptr=%p bytes=%d file offset=%d\n",
		             self->filename.c_str(),
		             toString(pageID).c_str(),
		             extent->rawData(),
		             readSize,
		             (pageID * self->physicalPageSize));

		co_return extent;
	}

	Future<Reference<ArenaPage>> readExtent(LogicalPageID pageID) override {
		debug_printf("DWALPager(%s) op=readExtent %s\n", filename.c_str(), toString(pageID).c_str());
		PageCacheEntry* pCacheEntry = extentCache.getIfExists(pageID);
		auto& eventReasons = g_redwoodMetrics.level(nonBtreeLevel).metrics.events;
		if (pCacheEntry != nullptr) {
			eventReasons.addEventReason(PagerEvents::CacheLookup, PagerEventReasons::MetaData);
			debug_printf("DWALPager(%s) Cache Entry exists for %s\n", filename.c_str(), toString(pageID).c_str());
			return pCacheEntry->readFuture;
		}
		eventReasons.addEventReason(PagerEvents::CacheLookup, PagerEventReasons::MetaData);

		LogicalPageID headPageID = header.remapQueue.headPageID;
		LogicalPageID tailPageID = header.remapQueue.tailPageID;
		int readSize = physicalExtentSize;
		bool headExt = false;
		bool tailExt = false;
		debug_printf("DWALPager(%s) #extentPages: %d, headPageID: %s, tailPageID: %s\n",
		             filename.c_str(),
		             pagesPerExtent,
		             toString(headPageID).c_str(),
		             toString(tailPageID).c_str());

		if (headPageID >= pageID && ((headPageID - pageID) < pagesPerExtent))
			headExt = true;
		if ((tailPageID - pageID) < pagesPerExtent)
			tailExt = true;
		if (headExt && tailExt) {
			readSize = (tailPageID - headPageID + 1) * physicalPageSize;
		} else if (headExt) {
			readSize = (pagesPerExtent - (headPageID - pageID)) * physicalPageSize;
		} else if (tailExt) {
			readSize = (tailPageID - pageID + 1) * physicalPageSize;
		}

		PageCacheEntry& cacheEntry = extentCache.get(pageID, 1);
		if (!cacheEntry.initialized()) {
			cacheEntry.writeFuture = Void();
			cacheEntry.setReadFuture(
			    forwardError(readPhysicalExtent(this, (PhysicalPageID)pageID, readSize), errorPromise));
			debug_printf("DWALPager(%s) Set the cacheEntry readFuture for page: %s\n",
			             filename.c_str(),
			             toString(pageID).c_str());

			++g_redwoodMetrics.metric.pagerCacheMiss;
			eventReasons.addEventReason(PagerEvents::CacheMiss, PagerEventReasons::MetaData);
			eventReasons.addEventReason(PagerEvents::CacheLookup, PagerEventReasons::MetaData);
		} else {
			++g_redwoodMetrics.metric.pagerCacheHit;
			eventReasons.addEventReason(PagerEvents::CacheHit, PagerEventReasons::MetaData);
			eventReasons.addEventReason(PagerEvents::CacheLookup, PagerEventReasons::MetaData);
		}
		return cacheEntry.readFuture;
	}

	// Get snapshot as of the most recent committed version of the pager
	Reference<IPagerSnapshot> getReadSnapshot(Version v) override;
	void addSnapshot(Version version, KeyRef meta) {
		if (snapshots.empty()) {
			oldestSnapshotVersion = version;
		} else {
			ASSERT(snapshots.back().version != version);
		}

		snapshots.push_back({ version, makeReference<DWALPagerSnapshot>(this, meta, version) });
	}

	// Set the pending oldest versiont to keep as of the next commit
	void setOldestReadableVersion(Version v) override {
		ASSERT(v >= header.oldestVersion);
		ASSERT(v <= header.committedVersion);
		header.oldestVersion = v;
		expireSnapshots(v);
	};

	// Get the oldest *readable* version, which is not the same as the oldest retained version as the version
	// returned could have been set as the oldest version in the pending commit
	Version getOldestReadableVersion() const override { return header.oldestVersion; };

	// Calculate the *effective* oldest version, which can be older than the one set in the last commit since we
	// are allowing active snapshots to temporarily delay page reuse.
	Version effectiveOldestVersion() { return std::min(lastCommittedHeader.oldestVersion, oldestSnapshotVersion); }

	static Future<Void> removeRemapEntry(DWALPager* self, RemappedPage p, Version oldestRetainedVersion) {
		// Get iterator to the versioned page map entry for the original page
		auto iPageMapPair = self->remappedPages.find(p.originalPageID);
		// The iterator must be valid and not empty and its first page map entry must match p's version
		ASSERT(iPageMapPair != self->remappedPages.end());
		ASSERT(!iPageMapPair->second.empty());
		auto iVersionPagePair = iPageMapPair->second.find(p.version);
		ASSERT(iVersionPagePair != iPageMapPair->second.end());

		RemappedPage::Type firstType = p.getType();
		RemappedPage::Type secondType;
		bool secondAfterOldestRetainedVersion = false;
		bool deleteAtSameVersion = false;
		if (p.newPageID == iVersionPagePair->second) {
			auto nextEntry = iVersionPagePair;
			++nextEntry;
			if (nextEntry == iPageMapPair->second.end()) {
				secondType = RemappedPage::NONE;
			} else {
				secondType = RemappedPage::getTypeOf(nextEntry->second);
				secondAfterOldestRetainedVersion = nextEntry->first > oldestRetainedVersion;
			}
		} else {
			ASSERT(iVersionPagePair->second == invalidLogicalPageID);
			secondType = RemappedPage::FREE;
			deleteAtSameVersion = true;
		}
		ASSERT(firstType == RemappedPage::REMAP || secondType == RemappedPage::NONE);

		// Scenarios and actions to take:
		//
		// The first letter (firstType) is the type of the entry just popped from the remap queue.
		// The second letter (secondType) is the type of the next item in the queue for the same
		// original page ID, if present.  If not present, secondType will be NONE.
		//
		// Since the next item can be arbitrarily ahead in the queue, secondType is determined by
		// looking at the remappedPages structure.
		//
		// R == Remap    F == Free   D == Detach   | == oldestRetainedVersion
		//
		// oldestRetainedVersion is the oldest version being maintained as readable, either because it is explicitly the
		// oldest readable version set or because there is an active snapshot for the version even though it is older
		// than the explicitly set oldest readable version.
		//
		//   R R |  free new ID
		//   R F |  free new ID if R and D are at different versions
		//   R D |  do nothing
		//   R | R  copy new to original ID, free new ID
		//   R | F  copy new to original ID, free new ID
		//   R | D  copy new to original ID
		//   R |    copy new to original ID, free new ID
		//   F |    free original ID
		//   D |    free original ID
		//
		// Note that
		//
		// Special case:  Page is detached while it is being read in remapCopyAndFree()
		//   Initial state:  R |
		//   Start remapCopyAndFree(), intending to copy new, ID to originalID and free newID
		//   New state:  R | D
		//   Read of newID completes.
		//   Copy new contents over original, do NOT free new ID
		//   Later popped state:  D |
		//   free original ID
		//
		bool freeNewID =
		    (firstType == RemappedPage::REMAP && secondType != RemappedPage::DETACH && !deleteAtSameVersion);
		bool copyNewToOriginal = (firstType == RemappedPage::REMAP &&
		                          (secondAfterOldestRetainedVersion || secondType == RemappedPage::NONE));
		bool freeOriginalID = (firstType == RemappedPage::FREE || firstType == RemappedPage::DETACH);

		debug_printf("DWALPager(%s) remapCleanup %s secondType=%c mapEntry=%s oldestRetainedVersion=%" PRId64 " \n",
		             self->filename.c_str(),
		             p.toString().c_str(),
		             secondType,
		             ::toString(*iVersionPagePair).c_str(),
		             oldestRetainedVersion);

		if (copyNewToOriginal) {
			if (g_network->isSimulated()) {
				ASSERT(!self->remapDestinationsSimOnly.contains(p.originalPageID));
				self->remapDestinationsSimOnly.insert(p.originalPageID);
			}
			debug_printf("DWALPager(%s) remapCleanup copy %s\n", self->filename.c_str(), p.toString().c_str());

			// Read the data from the page that the original was mapped to
			Reference<ArenaPage> data = co_await self->readPage(
			    PagerEventReasons::MetaData, nonBtreeLevel, p.newPageID, ioLeafPriority, false, true);

			// Write the data to the original page so it can be read using its original pageID
			self->updatePage(
			    PagerEventReasons::MetaData, nonBtreeLevel, VectorRef<LogicalPageID>(&p.originalPageID, 1), data);
			++g_redwoodMetrics.metric.pagerRemapCopy;
		} else if (firstType == RemappedPage::REMAP) {
			++g_redwoodMetrics.metric.pagerRemapSkip;
		}

		// Now that the page contents have been copied to the original page, if the corresponding map entry
		// represented the remap and there wasn't a delete later in the queue at p for the same version then
		// erase the entry.
		if (!deleteAtSameVersion) {
			debug_printf(
			    "DWALPager(%s) remapCleanup deleting map entry %s\n", self->filename.c_str(), p.toString().c_str());
			// Erase the entry and set iVersionPagePair to the next entry or end
			iVersionPagePair = iPageMapPair->second.erase(iVersionPagePair);

			// If the map is now empty, delete it
			if (iPageMapPair->second.empty()) {
				debug_printf(
				    "DWALPager(%s) remapCleanup deleting empty map %s\n", self->filename.c_str(), p.toString().c_str());
				self->remappedPages.erase(iPageMapPair);
			} else if (freeNewID && secondType == RemappedPage::NONE &&
			           iVersionPagePair != iPageMapPair->second.end() &&
			           RemappedPage::getTypeOf(iVersionPagePair->second) == RemappedPage::DETACH) {
				// If we intend to free the new ID and there was no map entry, one could have been added during the wait
				// above. If so, and if it was a detach operation, then we can't free the new page ID as its lifetime
				// will be managed by the client starting at some later version.
				freeNewID = false;
			}
		}

		if (freeNewID) {
			debug_printf("DWALPager(%s) remapCleanup freeNew %s %s\n",
			             self->filename.c_str(),
			             p.toString().c_str(),
			             toString(self->getLastCommittedVersion()).c_str());

			// newID must be freed at the latest committed version to avoid a read race between caching and non-caching
			// readers. It is possible that there are readers of newID in flight right now that either
			//  - Did not read through the page cache
			//  - Did read through the page cache but there was no entry for the page at the time, so one was created
			//  and the read future is still pending
			// In either case the physical read of newID from disk can happen at some time after right now and after the
			// current commit is finished.
			//
			// If newID is freed immediately, meaning as of the end of the current commit, then it could be reused in
			// the next commit which could be before any reads fitting the above description have completed, causing
			// those reads to the new write which is incorrect.  Since such readers could be using pager snapshots at
			// versions up to and including the latest committed version, newID must be freed *after* that version is no
			// longer readable.
			self->freeUnmappedPage(p.newPageID, self->getLastCommittedVersion() + 1);
			++g_redwoodMetrics.metric.pagerRemapFree;
		}

		if (freeOriginalID) {
			debug_printf("DWALPager(%s) remapCleanup freeOriginal %s\n", self->filename.c_str(), p.toString().c_str());
			// originalID can be freed immediately because it is already the case that there are no readers at a version
			// prior to oldestRetainedVersion so no reader will need originalID.
			self->freeUnmappedPage(p.originalPageID, 0);
			++g_redwoodMetrics.metric.pagerRemapFree;
		}
	}

	static Future<Void> remapCleanup(DWALPager* self) {
		ActorCollection tasks(true);
		Promise<Void> signal;
		tasks.add(signal.getFuture());

		self->remapCleanupStop = false;

		// The oldest retained version cannot change during the cleanup run as this would allow multiple read/copy
		// operations with the same original page ID destination to be started and they could complete out of order.
		Version oldestRetainedVersion = self->effectiveOldestVersion();

		// Cutoff is the version we can pop to
		RemappedPage cutoff(oldestRetainedVersion);

		// Maximum number of remaining remap entries to keep before obeying stop command.
		double toleranceRatio = buggify() ? deterministicRandom()->randomInt(0, 10) / 100.0
		                                  : SERVER_KNOBS->REDWOOD_REMAP_CLEANUP_TOLERANCE_RATIO;
		// For simplicity, we assume each entry in the remap queue corresponds to one remapped page.
		uint64_t remapCleanupWindowEntries =
		    static_cast<uint64_t>(self->remapCleanupWindowBytes / self->header.pageSize);
		uint64_t minRemapEntries = static_cast<uint64_t>(remapCleanupWindowEntries * (1.0 - toleranceRatio));
		uint64_t maxRemapEntries = static_cast<uint64_t>(remapCleanupWindowEntries * (1.0 + toleranceRatio));

		debug_printf("DWALPager(%s) remapCleanup oldestRetainedVersion=%" PRId64 " remapCleanupWindowBytes=%" PRId64
		             " pageSize=%" PRIu32 " minRemapEntries=%" PRId64 " maxRemapEntries=%" PRId64 " items=%" PRId64
		             "\n",
		             self->filename.c_str(),
		             oldestRetainedVersion,
		             self->remapCleanupWindowBytes,
		             self->header.pageSize,
		             minRemapEntries,
		             maxRemapEntries,
		             self->remapQueue.numEntries);

		if (g_network->isSimulated()) {
			self->remapDestinationsSimOnly.clear();
		}

		int sinceYield = 0;
		while (true) {
			// Stop if we have cleanup enough remap entries, or if the stop flag is set and the remaining remap
			// entries are less than that allowed by the lag.
			int64_t remainingEntries = self->remapQueue.numEntries;
			if (remainingEntries <= minRemapEntries ||
			    (self->remapCleanupStop && remainingEntries <= maxRemapEntries)) {
				debug_printf("DWALPager(%s) remapCleanup finished remainingEntries=%" PRId64 " minRemapEntries=%" PRId64
				             " maxRemapEntries=%" PRId64,
				             self->filename.c_str(),
				             remainingEntries,
				             minRemapEntries,
				             maxRemapEntries);
				break;
			}
			Optional<RemappedPage> p = co_await self->remapQueue.pop(cutoff);
			debug_printf("DWALPager(%s) remapCleanup popped %s items=%" PRId64 "\n",
			             self->filename.c_str(),
			             ::toString(p).c_str(),
			             self->remapQueue.numEntries);

			// Stop if we have reached the cutoff version, which is the start of the cleanup coalescing window
			if (!p.present()) {
				debug_printf("DWALPager(%s) remapCleanup pop failed cutoffVer=%" PRId64 " items=%" PRId64 "\n",
				             self->filename.c_str(),
				             cutoff.version,
				             self->remapQueue.numEntries);
				break;
			}

			Future<Void> task = removeRemapEntry(self, p.get(), oldestRetainedVersion);
			if (!task.isReady()) {
				tasks.add(task);
			}

			// Yield to prevent slow task in case no IO waits are encountered
			if (++sinceYield >= 100) {
				sinceYield = 0;
				co_await yield();
			}
		}

		debug_printf("DWALPager(%s) remapCleanup stopped stopSignal=%d remap=%" PRId64 " free=%" PRId64
		             " delayedFree=%" PRId64 "\n",
		             self->filename.c_str(),
		             self->remapCleanupStop,
		             self->remapQueue.numEntries,
		             self->freeList.numEntries,
		             self->delayedFreeList.numEntries);
		signal.send(Void());
		co_await tasks.getResult();
	}

	// Flush all queues so they have no operations pending.
	static Future<Void> flushQueues(DWALPager* self) {
		ASSERT(self->remapCleanupFuture.isReady());

		// Flush remap queue and related queues separately, they are not involved in free page management
		co_await self->remapQueue.flush();
		co_await self->extentFreeList.flush();
		co_await self->extentUsedList.flush();

		// Flush the free list and delayed free list queues together as they are used by freePage() and newPageID()
		// Since each queue's preFlush can create work for the other, we must see preflush return false for both
		// twice in row.
		int clear = 0;
		while (true) {
			bool freeBusy = co_await self->freeList.preFlush();
			bool delayedFreeBusy = co_await self->delayedFreeList.preFlush();
			debug_printf("DWALPager(%s) flushQueues freeBusy=%d delayedFreeBusy=%d\n",
			             self->filename.c_str(),
			             freeBusy,
			             delayedFreeBusy);

			// Once preFlush() returns false for both queues then there are no more operations pending
			// on either queue.  If preFlush() returns true for either queue in one loop execution then
			// it could have generated new work for itself or the other queue.
			if (!freeBusy && !delayedFreeBusy) {
				if (++clear == 2) {
					break;
				}
			} else {
				clear = 0;
			}
		}
		self->freeList.finishFlush();
		self->delayedFreeList.finishFlush();
	}

	static Future<Void> commit_impl(DWALPager* self, Version v, Value commitRecord) {
		debug_printf("DWALPager(%s) commit begin %s\n", self->filename.c_str(), ::toString(v).c_str());

		// Write the old commit header to the backup header so we can recover to it if the new commit
		// header is corrupted on update.
		self->writeHeaderPage(backupHeaderPageID, self->lastCommittedHeaderPage);

		// Trigger the remap eraser to stop and then wait for it.
		self->remapCleanupStop = true;
		co_await self->remapCleanupFuture;

		co_await flushQueues(self);

		self->header.committedVersion = v;
		self->header.remapQueue = self->remapQueue.getState();
		self->header.extentFreeList = self->extentFreeList.getState();
		self->header.extentUsedList = self->extentUsedList.getState();
		self->header.freeList = self->freeList.getState();
		self->header.delayedFreeList = self->delayedFreeList.getState();

		// Wait for all outstanding writes to complete
		debug_printf("DWALPager(%s) waiting for outstanding writes\n", self->filename.c_str());
		co_await waitForAll(self->operations);
		self->operations.clear();
		debug_printf("DWALPager(%s) Syncing\n", self->filename.c_str());

		// The pageFile is created with OPEN_ATOMIC_WRITE_AND_CREATE so that the new file is only seen in directory
		// listings after the first call to sync().  A normal commit involves two sync() calls:
		//   Sync 1 flushes all updates to new pages and a backup copy of the old header page
		//   Sync 2 flushes an update to the primary header page to reference the new data
		// For a newly created file, we do not want the file to be seen on the filesystem until after the first Sync 2,
		// so skip Sync 1 for uninitialized files.
		if (!self->memoryOnly && self->fileInitialized) {
			co_await self->syncPageFile();
			debug_printf("DWALPager(%s) commit version %" PRId64 " sync 1\n",
			             self->filename.c_str(),
			             self->header.committedVersion);
		}

		// Update new commit header to the primary header page
		self->header.userCommitRecord = commitRecord;
		self->updateHeaderPage();

		// Update primary header page on disk
		co_await self->writeHeaderPage(primaryHeaderPageID, self->headerPage);

		// Update the primary header page and sync again to make the new commit durable.  If this fails on a new file
		// the file will not exist, if it fails on an existing file the file will recover to the previous commit.
		co_await self->syncPageFile();
		if (!self->memoryOnly) {
			debug_printf("DWALPager(%s) commit version %" PRId64 " sync 2\n",
			             self->filename.c_str(),
			             self->header.committedVersion);

			// File is now initialized if it wasn't already.  It will now be seen in directory listings and is
			// recoverable to the first commit.
			if (!self->fileInitialized) {
				self->fileInitialized = true;
				debug_printf("DWALPager(%s) Atomic file creation complete.\n", self->filename.c_str());
			}
		}

		// Update the last committed header for use in the next commit.
		self->updateLastCommittedHeader();
		self->addSnapshot(v, self->header.userCommitRecord);

		// Try to expire snapshots up to the oldest version, in case some were being kept around due to being in use,
		// because maybe some are no longer in use.
		self->expireSnapshots(self->header.oldestVersion);

		// Start unmapping pages for expired versions
		self->remapCleanupFuture = forwardError(remapCleanup(self), self->errorPromise);

		// If there are prioritized evictions queued, flush them to the regular eviction order.
		self->pageCache.flushPrioritizedEvictions();
	}

	// Also unpins the cache entries written before the sync (see updatePage). Memory-only mode has nothing to sync but
	// still unpins.
	Future<Void> syncPageFile() {
		if (!memoryOnly) {
			co_await pageFile->sync();
		}
		Promise<Void> synced;
		synced.swap(nextPageFileSync);
		synced.send(Void());
	}

	Future<Void> commit(Version v, Value commitRecord) override {
		// Can't have more than one commit outstanding.
		ASSERT(commitFuture.isReady());
		ASSERT(v > lastCommittedHeader.committedVersion);
		commitFuture = forwardError(commit_impl(this, v, commitRecord), errorPromise);
		return commitFuture;
	}

	Value getCommitRecord() const override { return lastCommittedHeader.userCommitRecord; }

	Future<Void> shutdown(Uncancellable, DWALPager* self, bool dispose) {
		// Send to the error promise first and then delay(0) to give users a chance to cancel
		// any outstanding operations
		if (self->errorPromise.canBeSet()) {
			debug_printf("DWALPager(%s) shutdown sending error\n", self->filename.c_str());
			self->errorPromise.sendError(actor_cancelled()); // Ideally this should be shutdown_in_progress
		}
		co_await delay(0);

		// The next section explicitly cancels all pending operations held in the pager
		debug_printf("DWALPager(%s) shutdown kill ioLock\n", self->filename.c_str());
		// kill() rather than halt() so operations still queued for the lock fail instead of waiting forever, since
		// shutdown waits for every operation below
		self->ioLock->kill();

		debug_printf("DWALPager(%s) shutdown cancel recovery\n", self->filename.c_str());
		self->recoverFuture.cancel();
		self->recoverFuture = Future<Void>();
		debug_printf("DWALPager(%s) shutdown cancel commit\n", self->filename.c_str());
		// Cancel explicitly in case a caller still holds the commit result, then release the coroutine state before
		// tearing down the pager.
		self->commitFuture.cancel();
		self->commitFuture = Future<Void>();
		debug_printf("DWALPager(%s) shutdown cancel remap\n", self->filename.c_str());
		self->remapCleanupFuture.cancel();
		self->remapCleanupFuture = Future<Void>();
		debug_printf("DWALPager(%s) shutdown kill file extension\n", self->filename.c_str());
		self->fileExtension.cancel();
		self->fileExtension = Future<Void>();

		// Page writes are uncancellable, so cancelling them doesn't stop their I/O. If the file is reopened in this
		// process, a write still in flight could land after the new instance's recovery writes and corrupt the file, so
		// wait for every operation to finish (errors are fine) instead.
		debug_printf("DWALPager(%s) shutdown wait for operations\n", self->filename.c_str());
		co_await waitForAllReady(self->operations);
		self->operations.clear();

		debug_printf("DWALPager(%s) shutdown cancel queues\n", self->filename.c_str());
		self->freeList.cancel();
		self->delayedFreeList.cancel();
		self->remapQueue.cancel();
		self->extentFreeList.cancel();
		self->extentUsedList.cancel();

		debug_printf("DWALPager(%s) shutdown destroy page cache\n", self->filename.c_str());
		co_await self->extentCache.clear();
		co_await self->pageCache.clear();

		debug_printf("DWALPager(%s) shutdown remappedPagesMap: %s\n",
		             self->filename.c_str(),
		             toString(self->remappedPages).c_str());

		// Unreference the file and clear
		self->pageFile.clear();
		if (dispose) {
			if (!self->memoryOnly) {
				debug_printf("DWALPager(%s) shutdown deleting file\n", self->filename.c_str());
				// We wrap this with ready() because we don't care if incrementalDeleteFile throws an error because:
				// - if the file was unlinked, the file will be cleaned up by the filesystem after the process exits
				// - if the file was not unlinked, the worker will restart and pick it up and it'll be removed later
				co_await ready(IAsyncFileSystem::filesystem()->incrementalDeleteFile(self->filename, true));
			}
		}

		Promise<Void> closedPromise = self->closedPromise;
		delete self;
		closedPromise.send(Void());
	}

	void dispose() override { shutdown(Uncancellable(), this, true); }

	void close() override { shutdown(Uncancellable(), this, false); }

	Future<Void> getError() const override { return errorPromise.getFuture(); }

	Future<Void> onClosed() const override { return closedPromise.getFuture(); }

	StorageBytes getStorageBytes() const override {
		int64_t free;
		int64_t total;
		if (memoryOnly) {
			total = pageCache.evictor().sizeLimit;
			free = pageCache.evictor().getSizeUsed();
		} else {
			g_network->getDiskBytes(parentDirectory(filename), free, total);
		}

		// Size of redwood data file.  Note that filePageCountPending is used here instead of filePageCount.  This is
		// because it is always >= filePageCount and accounts for file size changes which will complete soon.
		int64_t pagerPhysicalSize = filePageCountPending * physicalPageSize;

		// Size of the pager, which can be less than the data file size.  All pages within this size are either in use
		// in a data structure or accounted for in one of the pager's free page lists.
		int64_t pagerLogicalSize = header.pageCount * physicalPageSize;

		// It is not exactly known how many pages on the delayed free list are usable as of right now.  It could be
		// known, if each commit delayed entries that were freeable were shuffled from the delayed free queue to the
		// free queue, but this doesn't seem necessary.

		// Amount of space taken up by all of the items in the free lists
		int64_t reusablePageSpace = (freeList.numEntries + delayedFreeList.numEntries) * physicalPageSize;
		// Amount of space taken up by the free list queues themselves, as if we were to pop and use
		// items on the free lists the space the items are stored in would also become usable
		int64_t reusableQueueSpace = (freeList.numPages + delayedFreeList.numPages) * physicalPageSize;

		// Pager slack is the space at the end of the pager's logical size until the end of the pager file's size.
		// These pages will be used if needed without growing the file size.
		int64_t reusablePagerSlackSpace = pagerPhysicalSize - pagerLogicalSize;

		int64_t reusable = reusablePageSpace + reusableQueueSpace + reusablePagerSlackSpace;

		// Space currently in used by old page versions have have not yet been freed due to the remap cleanup window.
		int64_t temp = remapQueue.numEntries * physicalPageSize;

		return StorageBytes(free, total, pagerPhysicalSize, free + reusable, temp);
	}

	int64_t getPageCacheCount() override { return pageCache.getCount(); }
	int64_t getPageCount() override { return header.pageCount; }
	int64_t getExtentCacheCount() override { return extentCache.getCount(); }

	static Future<Void> getUserPageCount_cleanup(DWALPager* self) {
		// Wait for the remap eraser to finish all of its work (not triggering stop)
		co_await self->remapCleanupFuture;

		// Flush queues so there are no pending freelist operations
		co_await flushQueues(self);

		debug_printf("DWALPager getUserPageCount_cleanup\n");
		self->freeList.getState();
		self->delayedFreeList.getState();
		self->extentFreeList.getState();
		self->extentUsedList.getState();
		self->remapQueue.getState();
	}

	// Get the number of pages in use by the pager's user
	Future<int64_t> getUserPageCount() override {
		co_await getUserPageCount_cleanup(this);
		int64_t userPages =
		    header.pageCount - 2 - freeList.numPages - freeList.numEntries - delayedFreeList.numPages -
		    delayedFreeList.numEntries - ((((remapQueue.numPages - 1) / pagesPerExtent) + 1) * pagesPerExtent) -
		    extentFreeList.numPages - (pagesPerExtent * extentFreeList.numEntries) - extentUsedList.numPages;

		debug_printf("DWALPager(%s) userPages=%" PRId64 " totalPageCount=%" PRId64 " freeQueuePages=%" PRId64
		             " freeQueueCount=%" PRId64 " delayedFreeQueuePages=%" PRId64 " delayedFreeQueueCount=%" PRId64
		             " remapQueuePages=%" PRId64 " remapQueueCount=%" PRId64 "\n",
		             filename.c_str(),
		             userPages,
		             header.pageCount,
		             freeList.numPages,
		             freeList.numEntries,
		             delayedFreeList.numPages,
		             delayedFreeList.numEntries,
		             remapQueue.numPages,
		             remapQueue.numEntries);
		co_return userPages;
	}

	Future<Void> init() override { return recoverFuture; }

	Version getLastCommittedVersion() const override { return lastCommittedHeader.committedVersion; }

private:
	~DWALPager() = default;

	// Try to expire snapshots up to but not including v, but do not expire any snapshots that are in use.
	void expireSnapshots(Version v);

	// Header is the format of page 0 of the database
	struct PagerCommitHeader {
		constexpr static FileIdentifier file_identifier = 11836690;
		constexpr static unsigned int FORMAT_VERSION = 10;

		uint16_t formatVersion;
		uint32_t queueCount;
		uint32_t pageSize;
		int64_t pageCount;
		uint32_t extentSize;
		Version committedVersion;
		Version oldestVersion;
		Value userCommitRecord;
		FIFOQueue<LogicalPageID>::QueueState freeList;
		FIFOQueue<LogicalPageID>::QueueState extentFreeList; // free list for extents
		FIFOQueue<ExtentUsedListEntry>::QueueState extentUsedList; // in-use list for extents
		FIFOQueue<DelayedFreePage>::QueueState delayedFreeList;
		FIFOQueue<RemappedPage>::QueueState remapQueue;

		template <class Ar>
		void serialize(Ar& ar) {
			serializer(ar,
			           formatVersion,
			           queueCount,
			           pageSize,
			           pageCount,
			           extentSize,
			           committedVersion,
			           oldestVersion,
			           userCommitRecord,
			           freeList,
			           extentFreeList,
			           extentUsedList,
			           delayedFreeList,
			           remapQueue);
		}
	};

	static Future<Void> clearRemapQueue_impl(DWALPager* self) {
		// Wait for outstanding commit.
		co_await self->commitFuture;

		// Set remap cleanup window to 0 to allow the remap queue to drain.
		int64_t remapCleanupWindowBytes = self->remapCleanupWindowBytes;
		self->remapCleanupWindowBytes = 0;

		// Try twice to commit and advance version. The first commit should trigger a remap cleanup actor, which picks
		// up the new remap cleanup window being 0. The second commit waits for the remap cleanup actor to finish.
		int attempt = 0;
		for (attempt = 0; attempt < 2; attempt++) {
			self->setOldestReadableVersion(self->getLastCommittedVersion());
			co_await self->commit(self->getLastCommittedVersion() + 1, self->getCommitRecord());
		}
		ASSERT(self->remapQueue.numEntries == 0);

		// Restore remap cleanup window.
		if (remapCleanupWindowBytes != 0)
			self->remapCleanupWindowBytes = remapCleanupWindowBytes;

		TraceEvent e("RedwoodClearRemapQueue");
		self->toTraceEvent(e);
		e.log();
	}

	Future<Void> clearRemapQueue() override { return clearRemapQueue_impl(this); }

private:
	// Physical page sizes will always be a multiple of 4k because AsyncFileNonDurable requires
	// this in simulation, and it also makes sense for current SSDs.
	// Allowing a smaller 'logical' page size is very useful for testing.
	constexpr static int smallestPhysicalBlock = 4096;
	int physicalPageSize;
	int logicalPageSize; // In simulation testing it can be useful to use a small logical page size

	// Extents are multi-page blocks used by the FIFO queues
	int physicalExtentSize;
	int pagesPerExtent;

	Reference<PriorityMultiLock> ioLock;

	int64_t pageCacheBytes;

	// The header will be written to / read from disk as a smallestPhysicalBlock sized chunk.
	Reference<ArenaPage> headerPage;
	PagerCommitHeader header;

	Reference<ArenaPage> lastCommittedHeaderPage;
	PagerCommitHeader lastCommittedHeader;

	// Pages - pages known to be in the file, truncations complete to that size
	int64_t filePageCount;
	// Pages that will be in file once fileExtension is ready
	int64_t filePageCountPending;
	// Future representing the end of all pending truncations
	Future<Void> fileExtension;

	int desiredPageSize;
	int desiredExtentSize;

	Version recoveryVersion;
	std::string filename;
	bool memoryOnly;
	bool fileInitialized = false;

	PageCacheT pageCache;

	// The extent cache isn't a normal cache, it isn't allowed to evict things.  It is populated
	// during recovery with remap queue extents and then cleared.
	PageCacheT::Evictor extentCacheDummyEvictor{ std::numeric_limits<int64_t>::max() };
	PageCacheT extentCache{ &extentCacheDummyEvictor };

	Promise<Void> closedPromise;
	Promise<Void> errorPromise;
	Future<Void> commitFuture;

	// The operations vector is used to hold all disk writes made by the Pager, but could also hold
	// other operations that need to be waited on before a commit can finish.
	std::vector<Future<Void>> operations;

	Future<Void> recoverFuture;
	Future<Void> remapCleanupFuture;
	bool remapCleanupStop;

	Reference<IAsyncFile> pageFile;
	Promise<Void> nextPageFileSync;

	LogicalPageQueueT freeList;

	// The delayed free list will be approximately in Version order.
	// TODO: Make this an ordered container some day.
	DelayedFreePageQueueT delayedFreeList;

	RemapQueueT remapQueue;
	LogicalPageQueueT extentFreeList;
	ExtentUsedListQueueT extentUsedList;
	uint64_t remapCleanupWindowBytes;
	Reference<FlowLock> concurrentExtentReads;
	std::unordered_set<PhysicalPageID> remapDestinationsSimOnly;

	struct SnapshotEntry {
		Version version;
		Reference<DWALPagerSnapshot> snapshot;
	};

	struct SnapshotEntryLessThanVersion {
		bool operator()(Version v, const SnapshotEntry& snapshot) const { return v < snapshot.version; }

		bool operator()(const SnapshotEntry& snapshot, Version v) const { return snapshot.version < v; }
	};

	// TODO: Better data structure
	PageToVersionedMapT remappedPages;

	// Readable snapshots in version order
	std::deque<SnapshotEntry> snapshots;
	Version oldestSnapshotVersion;
};

// Prevents pager from reusing freed pages from version until the snapshot is destroyed
class DWALPagerSnapshot : public IPagerSnapshot, public ReferenceCounted<DWALPagerSnapshot> {
public:
	DWALPagerSnapshot(DWALPager* pager, Key meta, Version version) : pager(pager), version(version), metaKey(meta) {}
	~DWALPagerSnapshot() override = default;

	Future<Reference<const ArenaPage>> getPhysicalPage(PagerEventReasons reason,
	                                                   unsigned int level,
	                                                   LogicalPageID pageID,
	                                                   int priority,
	                                                   bool cacheable,
	                                                   bool noHit) override {

		return pager->readPageAtVersion(reason, level, pageID, priority, version, cacheable, noHit);
	}

	Future<Reference<const ArenaPage>> getMultiPhysicalPage(PagerEventReasons reason,
	                                                        unsigned int level,
	                                                        VectorRef<PhysicalPageID> pageIDs,
	                                                        int priority,
	                                                        bool cacheable,
	                                                        bool noHit) override {

		return pager->readMultiPageAtSnapshot(reason, level, pageIDs, priority, cacheable, noHit);
	}

	Key getMetaKey() const override { return metaKey; }

	Version getVersion() const override { return version; }

	void addref() override { ReferenceCounted<DWALPagerSnapshot>::addref(); }

	void delref() override { ReferenceCounted<DWALPagerSnapshot>::delref(); }

	DWALPager* pager;
	Version version;
	Key metaKey;
};

void DWALPager::expireSnapshots(Version v) {
	debug_printf("DWALPager(%s) expiring snapshots through %" PRId64 " snapshot count %d\n",
	             filename.c_str(),
	             v,
	             (int)snapshots.size());

	// While there is more than one snapshot and the front snapshot is older than v and has no other reference holders
	while (snapshots.size() > 1 && snapshots.front().version < v && snapshots.front().snapshot->isSoleOwner()) {
		debug_printf("DWALPager(%s) expiring snapshot for %" PRId64 " soleOwner=%d\n",
		             filename.c_str(),
		             snapshots.front().version,
		             snapshots.front().snapshot->isSoleOwner());

		// Expire the snapshot and update the oldest snapshot version
		snapshots.pop_front();
		oldestSnapshotVersion = snapshots.front().version;
	}
}

Reference<IPagerSnapshot> DWALPager::getReadSnapshot(Version v) {
	auto i = std::upper_bound(snapshots.begin(), snapshots.end(), v, SnapshotEntryLessThanVersion());
	if (i == snapshots.begin()) {
		throw version_invalid();
	}
	--i;
	return i->snapshot;
}

// TODO: Move this to a flow header once it is mature.
struct SplitStringRef {
	StringRef a;
	StringRef b;

	explicit SplitStringRef(StringRef a = StringRef(), StringRef b = StringRef()) : a(a), b(b) {}

	SplitStringRef(Arena& arena, const SplitStringRef& toCopy) : a(toStringRef(arena)), b() {}

	SplitStringRef prefix(int len) const {
		if (len <= a.size()) {
			return SplitStringRef(a.substr(0, len));
		}
		len -= a.size();
		return SplitStringRef(a, b.substr(0, len));
	}

	StringRef toStringRef(Arena& arena) const {
		StringRef c = makeString(size(), arena);
		memcpy(mutateString(c), a.begin(), a.size());
		memcpy(mutateString(c) + a.size(), b.begin(), b.size());
		return c;
	}

	Standalone<StringRef> toStringRef() const {
		Arena a;
		return Standalone<StringRef>(toStringRef(a), a);
	}

	int size() const { return a.size() + b.size(); }

	int expectedSize() const { return size(); }

	std::string toString() const { return format("%s%s", a.toString().c_str(), b.toString().c_str()); }

	std::string toHexString() const { return format("%s%s", a.toHexString().c_str(), b.toHexString().c_str()); }

	struct const_iterator {
		const uint8_t* ptr;
		const uint8_t* end{ nullptr };
		const uint8_t* next{ nullptr };

		inline bool operator==(const const_iterator& rhs) const { return ptr == rhs.ptr; }
		inline bool operator!=(const const_iterator& rhs) const { return !(*this == rhs); }

		inline const_iterator& operator++() {
			++ptr;
			if (ptr == end) {
				ptr = next;
			}
			return *this;
		}

		inline const_iterator& operator+(int n) {
			ptr += n;
			if (ptr >= end) {
				ptr = next + (ptr - end);
			}
			return *this;
		}

		inline uint8_t operator*() const { return *ptr; }
	};

	inline const_iterator begin() const { return { a.begin(), a.end(), b.begin() }; }

	inline const_iterator end() const { return { b.end() }; }

	template <typename StringT>
	int compare(const StringT& rhs) const {
		auto j = begin();
		auto k = rhs.begin();
		auto jEnd = end();
		auto kEnd = rhs.end();

		while (j != jEnd && k != kEnd) {
			int cmp = *j - *k;
			if (cmp != 0) {
				return cmp;
			}
		}

		// If we've reached the end of *this, then values are equal if rhs is also exhausted, otherwise *this is less
		// than rhs
		if (j == jEnd) {
			return k == kEnd ? 0 : -1;
		}

		return 1;
	}
};

// A BTree node link is a list of LogicalPageID's whose contents should be concatenated together.
using BTreeNodeLinkRef = VectorRef<LogicalPageID>;
using BTreeNodeLink = Standalone<BTreeNodeLinkRef>;

constexpr LogicalPageID maxPageID = (LogicalPageID)-1;

std::string toString(BTreeNodeLinkRef id) {
	return std::string("BTreePageID") + toString(id.begin(), id.end());
}

struct RedwoodRecordRef {
	using byte = uint8_t;

	explicit(false) RedwoodRecordRef(KeyRef key = KeyRef(), Optional<ValueRef> value = {}) : key(key), value(value) {}

	RedwoodRecordRef(Arena& arena, const RedwoodRecordRef& toCopy) : key(arena, toCopy.key) {
		if (toCopy.value.present()) {
			value = ValueRef(arena, toCopy.value.get());
		}
	}

	using Partial = KeyRef;

	void updateCache(Optional<Partial>& cache, Arena& arena) const { cache = KeyRef(arena, key); }

	KeyValueRef toKeyValueRef() const { return KeyValueRef(key, value.get()); }

	// RedwoodRecordRefs are used for both internal and leaf pages of the BTree.
	// Boundary records in internal pages are made from leaf records.
	// These functions make creating and working with internal page records more convenient.
	inline BTreeNodeLinkRef getChildPage() const {
		ASSERT(value.present());
		return BTreeNodeLinkRef((LogicalPageID*)value.get().begin(), value.get().size() / sizeof(LogicalPageID));
	}

	inline void setChildPage(BTreeNodeLinkRef id) {
		value = ValueRef((const uint8_t*)id.begin(), id.size() * sizeof(LogicalPageID));
	}

	inline void setChildPage(Arena& arena, BTreeNodeLinkRef id) {
		value = ValueRef(arena, (const uint8_t*)id.begin(), id.size() * sizeof(LogicalPageID));
	}

	inline RedwoodRecordRef withPageID(BTreeNodeLinkRef id) const {
		return RedwoodRecordRef(key, ValueRef((const uint8_t*)id.begin(), id.size() * sizeof(LogicalPageID)));
	}

	inline RedwoodRecordRef withoutValue() const { return RedwoodRecordRef(key); }

	inline RedwoodRecordRef withMaxPageID() const {
		return RedwoodRecordRef(key, StringRef((uint8_t*)&maxPageID, sizeof(maxPageID)));
	}

	// Truncate (key, version, part) tuple to len bytes.
	void truncate(int len) {
		ASSERT(len <= key.size());
		key = key.substr(0, len);
	}

	// Find the common key prefix between two records, assuming that the first skipLen bytes are the same
	inline int getCommonPrefixLen(const RedwoodRecordRef& other, int skipLen = 0) const {
		return skipLen + commonPrefixLength(key, other.key, skipLen);
	}

	// Compares and orders by key, version, chunk.total, chunk.start, value
	// This is the same order that delta compression uses for prefix borrowing
	int compare(const RedwoodRecordRef& rhs, int skip = 0) const {
		int keySkip = std::min(skip, key.size());
		int cmp = key.compareSuffix(rhs.key, keySkip);

		if (cmp == 0) {
			cmp = value.compare(rhs.value);
		}
		return cmp;
	}

	bool sameUserKey(const StringRef& k, int skipLen) const {
		// Keys are the same if the sizes are the same and either the skipLen is longer or the non-skipped suffixes are
		// the same.
		return (key.size() == k.size()) && (key.substr(skipLen) == k.substr(skipLen));
	}

	bool sameExceptValue(const RedwoodRecordRef& rhs, int skipLen = 0) const { return sameUserKey(rhs.key, skipLen); }

	// TODO: Use SplitStringRef (unless it ends up being slower)
	KeyRef key;
	Optional<ValueRef> value;

	int expectedSize() const { return key.expectedSize() + value.expectedSize(); }
	int kvBytes() const { return expectedSize(); }

#pragma pack(push, 1)
	struct Delta {

		uint8_t flags;

		// Four field sizing schemes ranging from 3 to 8 bytes, with 3 being the most common.
		union {
			struct {
				uint8_t prefixLength;
				uint8_t suffixLength;
				uint8_t valueLength;
			} LengthFormat0;

			struct {
				uint8_t prefixLength;
				uint8_t suffixLength;
				uint16_t valueLength;
			} LengthFormat1;

			struct {
				uint8_t prefixLength;
				uint8_t suffixLength;
				uint32_t valueLength;
			} LengthFormat2;

			struct {
				uint16_t prefixLength;
				uint16_t suffixLength;
				uint32_t valueLength;
			} LengthFormat3;
		};

		constexpr static int LengthFormatSizes[] = { sizeof(LengthFormat0),
			                                         sizeof(LengthFormat1),
			                                         sizeof(LengthFormat2),
			                                         sizeof(LengthFormat3) };

		// Serialized Format
		//
		// Flags - 1 byte
		//    1 bit - borrow source is prev ancestor (otherwise next ancestor)
		//    1 bit - item is deleted
		//    1 bit - has value (different from a zero-length value, which is still a value)
		//    3 unused bits
		//    2 bits - length fields format
		//
		// Length fields using 3 to 8 bytes total depending on length fields format
		//
		// Byte strings
		//    Value bytes
		//    Key suffix bytes

		enum EFlags {
			PREFIX_SOURCE_PREV = 0x80,
			IS_DELETED = 0x40,
			HAS_VALUE = 0x20,
			// 3 unused bits
			LENGTHS_FORMAT = 0x03
		};

		// Figure out which length format must be used for the given lengths
		static inline int determineLengthFormat(int prefixLength, int suffixLength, int valueLength) {
			// Large prefix or suffix length, which should be rare, is format 3
			if (prefixLength > 0xFF || suffixLength > 0xFF) {
				return 3;
			} else if (valueLength < 0x100) {
				return 0;
			} else if (valueLength < 0x10000) {
				return 1;
			} else {
				return 2;
			}
		}

		// Large prefix or suffix length, which should be rare, is format 3
		byte* data() const {
			switch (flags & LENGTHS_FORMAT) {
			case 0:
				return (byte*)(&LengthFormat0 + 1);
			case 1:
				return (byte*)(&LengthFormat1 + 1);
			case 2:
				return (byte*)(&LengthFormat2 + 1);
			case 3:
			default:
				return (byte*)(&LengthFormat3 + 1);
			}
		}

		int getKeyPrefixLength() const {
			switch (flags & LENGTHS_FORMAT) {
			case 0:
				return LengthFormat0.prefixLength;
			case 1:
				return LengthFormat1.prefixLength;
			case 2:
				return LengthFormat2.prefixLength;
			case 3:
			default:
				return LengthFormat3.prefixLength;
			}
		}

		int getKeySuffixLength() const {
			switch (flags & LENGTHS_FORMAT) {
			case 0:
				return LengthFormat0.suffixLength;
			case 1:
				return LengthFormat1.suffixLength;
			case 2:
				return LengthFormat2.suffixLength;
			case 3:
			default:
				return LengthFormat3.suffixLength;
			}
		}

		int getValueLength() const {
			switch (flags & LENGTHS_FORMAT) {
			case 0:
				return LengthFormat0.valueLength;
			case 1:
				return LengthFormat1.valueLength;
			case 2:
				return LengthFormat2.valueLength;
			case 3:
			default:
				return LengthFormat3.valueLength;
			}
		}

		StringRef getKeySuffix() const { return StringRef(data() + getValueLength(), getKeySuffixLength()); }

		StringRef getValue() const { return StringRef(data(), getValueLength()); }

		bool hasValue() const { return flags & HAS_VALUE; }

		void setPrefixSource(bool val) {
			if (val) {
				flags |= PREFIX_SOURCE_PREV;
			} else {
				flags &= ~PREFIX_SOURCE_PREV;
			}
		}

		bool getPrefixSource() const { return flags & PREFIX_SOURCE_PREV; }

		void setDeleted(bool val) {
			if (val) {
				flags |= IS_DELETED;
			} else {
				flags &= ~IS_DELETED;
			}
		}

		bool getDeleted() const { return flags & IS_DELETED; }

		// DeltaTree interface
		RedwoodRecordRef apply(const RedwoodRecordRef& base, Arena& arena) const {
			int keyPrefixLen = getKeyPrefixLength();
			int keySuffixLen = getKeySuffixLength();
			int valueLen = hasValue() ? getValueLength() : 0;
			byte* pData = data();

			StringRef k;
			// If there is a key suffix, reconstitute the complete key into a contiguous string
			if (keySuffixLen > 0) {
				k = makeString(keyPrefixLen + keySuffixLen, arena);
				memcpy(mutateString(k), base.key.begin(), keyPrefixLen);
				memcpy(mutateString(k) + keyPrefixLen, pData + valueLen, keySuffixLen);
			} else {
				// Otherwise just reference the base key's memory
				k = base.key.substr(0, keyPrefixLen);
			}

			return RedwoodRecordRef(k, hasValue() ? ValueRef(pData, valueLen) : Optional<ValueRef>());
		}

		// DeltaTree interface
		RedwoodRecordRef apply(const Partial& cache) {
			return RedwoodRecordRef(cache, hasValue() ? Optional<ValueRef>(getValue()) : Optional<ValueRef>());
		}

		RedwoodRecordRef apply(Arena& arena, const Partial& baseKey, Optional<Partial>& cache) {
			int keyPrefixLen = getKeyPrefixLength();
			int keySuffixLen = getKeySuffixLength();
			int valueLen = hasValue() ? getValueLength() : 0;
			byte* pData = data();

			StringRef k;
			// If there is a key suffix, reconstitute the complete key into a contiguous string
			if (keySuffixLen > 0) {
				k = makeString(keyPrefixLen + keySuffixLen, arena);
				memcpy(mutateString(k), baseKey.begin(), keyPrefixLen);
				memcpy(mutateString(k) + keyPrefixLen, pData + valueLen, keySuffixLen);
			} else {
				// Otherwise just reference the base key's memory
				k = baseKey.substr(0, keyPrefixLen);
			}
			cache = k;

			return RedwoodRecordRef(k, hasValue() ? ValueRef(pData, valueLen) : Optional<ValueRef>());
		}

		RedwoodRecordRef apply(Arena& arena, const RedwoodRecordRef& base, Optional<Partial>& cache) {
			return apply(arena, base.key, cache);
		}

		int size() const {
			int size = 1;
			switch (flags & LENGTHS_FORMAT) {
			case 0:
				return size + sizeof(LengthFormat0) + LengthFormat0.suffixLength + LengthFormat0.valueLength;
			case 1:
				return size + sizeof(LengthFormat1) + LengthFormat1.suffixLength + LengthFormat1.valueLength;
			case 2:
				return size + sizeof(LengthFormat2) + LengthFormat2.suffixLength + LengthFormat2.valueLength;
			case 3:
			default:
				return size + sizeof(LengthFormat3) + LengthFormat3.suffixLength + LengthFormat3.valueLength;
			}
		}

		std::string toString() const {
			std::string flagString = " ";
			if (flags & PREFIX_SOURCE_PREV) {
				flagString += "PrefixSource|";
			}
			if (flags & IS_DELETED) {
				flagString += "IsDeleted|";
			}
			if (hasValue()) {
				flagString += "HasValue|";
			}
			int lengthFormat = flags & LENGTHS_FORMAT;

			int prefixLen = getKeyPrefixLength();
			int keySuffixLen = getKeySuffixLength();
			int valueLen = getValueLength();

			return format("lengthFormat: %d  totalDeltaSize: %d  flags: %s  prefixLen: %d  keySuffixLen: %d  "
			              "valueLen %d  raw: %s",
			              lengthFormat,
			              size(),
			              flagString.c_str(),
			              prefixLen,
			              keySuffixLen,
			              valueLen,
			              StringRef((const uint8_t*)this, size()).toHexString().c_str());
		}
	};

	// Using this class as an alternative for Delta enables reading a DeltaTree2<RecordRef> while only decoding
	// its values, so the Reader does not require the original prev/next ancestors.
	struct DeltaValueOnly : Delta {
		RedwoodRecordRef apply(const RedwoodRecordRef& base, Arena& arena) const {
			return RedwoodRecordRef(KeyRef(), hasValue() ? Optional<ValueRef>(getValue()) : Optional<ValueRef>());
		}

		RedwoodRecordRef apply(const Partial& cache) {
			return RedwoodRecordRef(KeyRef(), hasValue() ? Optional<ValueRef>(getValue()) : Optional<ValueRef>());
		}

		RedwoodRecordRef apply(Arena& arena, const RedwoodRecordRef& base, Optional<Partial>& cache) {
			cache = KeyRef();
			return RedwoodRecordRef(KeyRef(), hasValue() ? Optional<ValueRef>(getValue()) : Optional<ValueRef>());
		}
	};
#pragma pack(pop)

	bool operator==(const RedwoodRecordRef& rhs) const { return compare(rhs) == 0; }

	bool operator!=(const RedwoodRecordRef& rhs) const { return compare(rhs) != 0; }

	bool operator<(const RedwoodRecordRef& rhs) const { return compare(rhs) < 0; }

	bool operator>(const RedwoodRecordRef& rhs) const { return compare(rhs) > 0; }

	bool operator<=(const RedwoodRecordRef& rhs) const { return compare(rhs) <= 0; }

	bool operator>=(const RedwoodRecordRef& rhs) const { return compare(rhs) >= 0; }

	// Worst case overhead means to assume that either the prefix length or the suffix length
	// could contain the full key size
	int deltaSize(const RedwoodRecordRef& base, int skipLen, bool worstCaseOverhead) const {
		int prefixLen = getCommonPrefixLen(base, skipLen);
		int keySuffixLen = key.size() - prefixLen;
		int valueLen = value.present() ? value.get().size() : 0;

		int formatType;
		if (worstCaseOverhead) {
			formatType = Delta::determineLengthFormat(key.size(), key.size(), valueLen);
		} else {
			formatType = Delta::determineLengthFormat(prefixLen, keySuffixLen, valueLen);
		}

		return 1 + Delta::LengthFormatSizes[formatType] + keySuffixLen + valueLen;
	}

	// commonPrefix between *this and base can be passed if known
	int writeDelta(Delta& d, const RedwoodRecordRef& base, int keyPrefixLen = -1) const {
		d.flags = value.present() ? Delta::HAS_VALUE : 0;

		if (keyPrefixLen < 0) {
			keyPrefixLen = getCommonPrefixLen(base, 0);
		}

		StringRef keySuffix = key.substr(keyPrefixLen);
		int valueLen = value.present() ? value.get().size() : 0;

		int formatType = Delta::determineLengthFormat(keyPrefixLen, keySuffix.size(), valueLen);
		d.flags |= formatType;

		switch (formatType) {
		case 0:
			d.LengthFormat0.prefixLength = keyPrefixLen;
			d.LengthFormat0.suffixLength = keySuffix.size();
			d.LengthFormat0.valueLength = valueLen;
			break;
		case 1:
			d.LengthFormat1.prefixLength = keyPrefixLen;
			d.LengthFormat1.suffixLength = keySuffix.size();
			d.LengthFormat1.valueLength = valueLen;
			break;
		case 2:
			d.LengthFormat2.prefixLength = keyPrefixLen;
			d.LengthFormat2.suffixLength = keySuffix.size();
			d.LengthFormat2.valueLength = valueLen;
			break;
		case 3:
		default:
			d.LengthFormat3.prefixLength = keyPrefixLen;
			d.LengthFormat3.suffixLength = keySuffix.size();
			d.LengthFormat3.valueLength = valueLen;
			break;
		}

		uint8_t* wptr = d.data();

		// Write value bytes
		if (valueLen > 0) {
			wptr = value.get().copyTo(wptr);
		}

		// Write key suffix string
		wptr = keySuffix.copyTo(wptr);

		return wptr - (uint8_t*)&d;
	}

	static std::string kvformat(StringRef s, int hexLimit = -1) {
		bool hex = false;

		for (auto c : s) {
			if (!isprint(c)) {
				hex = true;
				break;
			}
		}

		return hex ? s.toHexString(hexLimit) : s.toString();
	}

	std::string toString(bool leaf = true) const {
		std::string r;
		r += format("'%s' => ", key.printable().c_str());
		if (value.present()) {
			if (leaf) {
				r += format("'%s'", kvformat(value.get()).c_str());
			} else {
				r += format("[%s]", ::toString(getChildPage()).c_str());
			}
		} else {
			r += "(absent)";
		}
		return r;
	}
};

struct BTreePage {
	using BinaryTree = DeltaTree2<RedwoodRecordRef>;
	using ValueTree = DeltaTree2<RedwoodRecordRef, RedwoodRecordRef::DeltaValueOnly>;

#pragma pack(push, 1)
	struct {
		// treeOffset allows for newer versions to have additional fields but older code to read them
		uint8_t treeOffset;
		uint8_t height;
		uint32_t kvBytes;
	};

#pragma pack(pop)

	void init(unsigned int height, unsigned int kvBytes) {
		ASSERT(height < 0xf0);
		treeOffset = sizeof(BTreePage);
		this->height = height;
		this->kvBytes = kvBytes;
	}

	int size() const { return treeOffset + tree()->size(); }

	uint8_t* treeBuffer() const { return (uint8_t*)this + treeOffset; }
	BinaryTree* tree() { return (BinaryTree*)treeBuffer(); }
	BinaryTree* tree() const { return (BinaryTree*)treeBuffer(); }
	ValueTree* valueTree() const { return (ValueTree*)treeBuffer(); }

	bool isLeaf() const { return height == 1; }

	std::string toString(const char* context,
	                     BTreeNodeLinkRef id,
	                     Version ver,
	                     const RedwoodRecordRef& lowerBound,
	                     const RedwoodRecordRef& upperBound) const {
		std::string r;
		r += format("BTreePage op=%s %s @%" PRId64
		            " ptr=%p height=%d count=%d kvBytes=%d\n  lowerBound: %s\n  upperBound: %s\n",
		            context,
		            ::toString(id).c_str(),
		            ver,
		            this,
		            height,
		            (int)tree()->numItems,
		            (int)kvBytes,
		            lowerBound.toString(false).c_str(),
		            upperBound.toString(false).c_str());
		try {
			if (tree()->numItems > 0) {
				// This doesn't use the cached reader for the page because it is only for debugging purposes,
				// a cached reader may not exist
				BinaryTree::Cursor c(makeReference<BinaryTree::DecodeCache>(lowerBound, upperBound), tree());

				c.moveFirst();
				ASSERT(c.valid());

				do {
					r += "  ";
					r += c.get().toString(height == 1);

					// Out of range entries are annotated but can actually be valid, as they can be the result of
					// subtree deletion followed by incremental insertions of records in the deleted range being added
					// to an adjacent subtree which is logically expanded encompass the deleted range but still is using
					// the original subtree boundaries as DeltaTree2 boundaries.
					bool tooLow = c.get().withoutValue() < lowerBound.withoutValue();
					bool tooHigh = c.get().withoutValue() >= upperBound.withoutValue();
					if (tooLow || tooHigh) {
						if (tooLow) {
							r += " (below decode lower bound)";
						}
						if (tooHigh) {
							r += " (at or above decode upper bound)";
						}
					}
					r += "\n";

				} while (c.moveNext());
			}
		} catch (Error& e) {
			debug_printf("BTreePage::toString ERROR: %s\n", e.what());
			debug_printf("BTreePage::toString partial result: %s\n", r.c_str());
			throw;
		}

		// All appends to r end in a linefeed, remove the final one.
		r.resize(r.size() - 1);
		return r;
	}
};

struct BoundaryRefAndPage {
	Standalone<RedwoodRecordRef> lowerBound;
	Reference<ArenaPage> firstPage;
	std::vector<Reference<ArenaPage>> extPages;

	std::string toString() const {
		return format("[%s, %d pages]", lowerBound.toString().c_str(), extPages.size() + (firstPage ? 1 : 0));
	}
};

// DecodeBoundaryVerifier provides simulation-only verification of DeltaTree boundaries between
// reads and writes by using a static structure to track boundaries used during DeltaTree generation
// for all writes and updates across cold starts and virtual process restarts.
class DecodeBoundaryVerifier {
	struct DecodeBoundaries {
		Key lower;
		Key upper;
		unsigned int height;
		bool empty() const { return lower.empty() && upper.empty(); }
	};

	using BoundariesByVersion = std::map<Version, DecodeBoundaries>;
	std::unordered_map<LogicalPageID, BoundariesByVersion> boundariesByPageID;
	int boundarySampleSize = 1000;
	int boundaryPopulation = 0;

public:
	std::vector<Key> boundarySamples;

	// Sample rate of pages to be scanned to verify if all entries in the page meet domain prefix requirement.
	double domainPrefixScanProbability = 0.01;
	uint64_t domainPrefixScanCount = 0;

	static DecodeBoundaryVerifier* getVerifier(std::string name) {
		static std::map<std::string, DecodeBoundaryVerifier> verifiers;
		// Only use verifier in a non-restarted simulation so that all page writes are captured
		if (g_network->isSimulated() && !fdbSimulationPolicyState().restarted) {
			return &verifiers[name];
		}
		return nullptr;
	}

	void sampleBoundary(Key b) {
		if (boundaryPopulation <= boundarySampleSize) {
			boundarySamples.push_back(b);
		} else if (deterministicRandom()->random01() < ((double)boundarySampleSize / boundaryPopulation)) {
			boundarySamples[deterministicRandom()->randomInt(0, boundarySampleSize)] = b;
		}
		++boundaryPopulation;
	}

	Key getSample() const {
		if (boundarySamples.empty()) {
			return Key();
		}
		return deterministicRandom()->randomChoice(boundarySamples);
	}

	bool update(BTreeNodeLinkRef id, Version v, Key lowerBound, Key upperBound, unsigned int height) {
		sampleBoundary(lowerBound);
		sampleBoundary(upperBound);
		debug_printf("decodeBoundariesUpdate %s %s '%s' to '%s', %u\n",
		             ::toString(id).c_str(),
		             ::toString(v).c_str(),
		             lowerBound.printable().c_str(),
		             upperBound.printable().c_str(),
		             height);

		auto& b = boundariesByPageID[id.front()][v];
		ASSERT(b.empty());
		b = { lowerBound, upperBound, height };
		return true;
	}

	bool verify(LogicalPageID id, Version v, Key lowerBound, Key upperBound, BTreePage::BinaryTree::Cursor& cursor) {
		auto i = boundariesByPageID.find(id);
		ASSERT(i != boundariesByPageID.end());
		ASSERT(!i->second.empty());

		auto b = i->second.upper_bound(v);
		--b;
		if (b->second.lower != lowerBound || b->second.upper != upperBound) {
			fprintf(stderr,
			        "Boundary mismatch on %s %s\nUsing:\n\t'%s'\n\t'%s'\nWritten %s:\n\t'%s'\n\t'%s'\n",
			        ::toString(id).c_str(),
			        ::toString(v).c_str(),
			        lowerBound.printable().c_str(),
			        upperBound.printable().c_str(),
			        ::toString(b->first).c_str(),
			        b->second.lower.printable().c_str(),
			        b->second.upper.printable().c_str());
			return false;
		}

		return true;
	}

	void updatePageId(Version v, LogicalPageID oldID, LogicalPageID newID) {
		auto& old = boundariesByPageID[oldID];
		ASSERT(!old.empty());
		auto i = old.end();
		--i;
		boundariesByPageID[newID][v] = i->second;
		debug_printf("decodeBoundariesUpdate copy %s %s to %s '%s' to '%s'\n",
		             ::toString(v).c_str(),
		             ::toString(oldID).c_str(),
		             ::toString(newID).c_str(),
		             i->second.lower.printable().c_str(),
		             i->second.upper.printable().c_str());
	}

	void removeAfterVersion(Version version) {
		auto i = boundariesByPageID.begin();
		while (i != boundariesByPageID.end()) {
			auto v = i->second.upper_bound(version);
			while (v != i->second.end()) {
				debug_printf("decodeBoundariesUpdate remove %s %s '%s' to '%s'\n",
				             ::toString(v->first).c_str(),
				             ::toString(i->first).c_str(),
				             v->second.lower.printable().c_str(),
				             v->second.upper.printable().c_str());
				v = i->second.erase(v);
			}

			if (i->second.empty()) {
				debug_printf("decodeBoundariesUpdate remove empty map for %s\n", ::toString(i->first).c_str());
				i = boundariesByPageID.erase(i);
			} else {
				++i;
			}
		}
	}
};

class VersionedBTree {
public:
	// The first possible internal record possible in the tree
	static RedwoodRecordRef dbBegin;
	// A record which is greater than the last possible record in the tree
	static RedwoodRecordRef dbEnd;

	struct LazyClearQueueEntry {
		uint8_t height;
		Version version;
		BTreeNodeLink pageID;

		bool operator<(const LazyClearQueueEntry& rhs) const { return version < rhs.version; }

		int readFromBytes(const uint8_t* src) {
			height = *(uint8_t*)src;
			ASSERT(height < 0xf0);
			src += sizeof(uint8_t);
			version = *(Version*)src;
			src += sizeof(Version);
			int count = *src++;
			pageID = BTreeNodeLinkRef((LogicalPageID*)src, count);
			return bytesNeeded();
		}

		int bytesNeeded() const {
			return sizeof(uint8_t) + sizeof(Version) + 1 + (pageID.size() * sizeof(LogicalPageID));
		}

		int writeToBytes(uint8_t* dst) const {
			*(uint8_t*)dst = height;
			dst += sizeof(uint8_t);
			*(Version*)dst = version;
			dst += sizeof(Version);
			*dst++ = pageID.size();
			memcpy(dst, pageID.begin(), pageID.size() * sizeof(LogicalPageID));
			return bytesNeeded();
		}

		std::string toString() const { return format("{%s @%" PRId64 "}", ::toString(pageID).c_str(), version); }
	};

	using LazyClearQueueT = FIFOQueue<LazyClearQueueEntry>;

	struct ParentInfo {
		ParentInfo() {
			count = 0;
			bits = 0;
		}
		void clear() {
			count = 0;
			bits = 0;
		}

		static uint32_t mask(LogicalPageID id) { return 1 << (id & 31); }

		void pageUpdated(LogicalPageID child) {
			auto m = mask(child);
			if ((bits & m) == 0) {
				bits |= m;
				++count;
			}
		}

		bool maybeUpdated(LogicalPageID child) const { return (mask(child) & bits) != 0; }

		uint32_t bits;
		int count;
	};

	using ParentInfoMapT = std::unordered_map<LogicalPageID, ParentInfo>;

	struct BTreeCommitHeader {
		constexpr static FileIdentifier file_identifier = 10847329;
		constexpr static unsigned int FORMAT_VERSION = 17;

		// Maximum size of the root pointer
		constexpr static int maxRootPointerSize = 3000 / sizeof(LogicalPageID);

		// This serves as the format version for the entire tree, individual pages will not be versioned
		uint32_t formatVersion;
		EncodingType encodingType;
		uint8_t height;
		LazyClearQueueT::QueueState lazyDeleteQueue;
		BTreeNodeLink root;
		// gglass: assuming we have to write this out or downgrades to older versions will result in
		// old code not being able to read this field.
		EncryptionAtRestModeDeprecated encryptionModeDeprecated = EncryptionAtRestModeDeprecated::DISABLED;

		std::string toString() {
			return format("{formatVersion=%d  height=%d  root=%s  lazyDeleteQueue=%s}",
			              (int)formatVersion,
			              (int)height,
			              ::toString(root).c_str(),
			              lazyDeleteQueue.toString().c_str());
		}

		template <class Ar>
		void serialize(Ar& ar) {
			serializer(ar, formatVersion, encodingType, height, lazyDeleteQueue, root, encryptionModeDeprecated);
		}
	};

	// All async opts on the btree are based on pager reads, writes, and commits, so
	// we can mostly forward these next few functions to the pager
	Future<Void> getError() const { return m_errorPromise.getFuture() || m_pager->getError(); }

	Future<Void> onClosed() const { return m_pager->onClosed(); }

	void close_impl(bool dispose) {
		auto* pager = m_pager;
		delete this;
		if (dispose)
			pager->dispose();
		else
			pager->close();
	}

	void dispose() { return close_impl(true); }

	void close() { return close_impl(false); }

	StorageBytes getStorageBytes() const { return m_pager->getStorageBytes(); }

	// Set key to value as of the next commit
	// The new value is not readable until after the next commit is completed.
	void set(KeyValueRef keyValue) {
		++m_mutationCount;
		++g_redwoodMetrics.metric.opSet;
		g_redwoodMetrics.metric.opSetKeyBytes += keyValue.key.size();
		g_redwoodMetrics.metric.opSetValueBytes += keyValue.value.size();
		m_pBuffer->insert(keyValue.key).mutation().setBoundaryValue(m_pBuffer->copyToArena(keyValue.value));
	}

	void clear(KeyRangeRef clearedRange) {
		++m_mutationCount;
		ASSERT(!clearedRange.empty());
		// Optimization for single key clears to create just one mutation boundary instead of two
		if (clearedRange.singleKeyRange()) {
			++g_redwoodMetrics.metric.opClear;
			++g_redwoodMetrics.metric.opClearKey;
			m_pBuffer->insert(clearedRange.begin).mutation().clearBoundary();
			return;
		}
		++g_redwoodMetrics.metric.opClear;
		MutationBuffer::iterator iBegin = m_pBuffer->insert(clearedRange.begin);
		MutationBuffer::iterator iEnd = m_pBuffer->insert(clearedRange.end);

		iBegin.mutation().clearAll();
		++iBegin;
		m_pBuffer->erase(iBegin, iEnd);
	}

	void setOldestReadableVersion(Version v) { m_newOldestVersion = v; }

	Version getOldestReadableVersion() const { return m_pager->getOldestReadableVersion(); }

	Version getLastCommittedVersion() const { return m_pager->getLastCommittedVersion(); }

	// VersionedBTree takes ownership of pager
	VersionedBTree(IPager2* pager, std::string name, UID logID, Reference<AsyncVar<ServerDBInfo> const> db)
	  : m_pager(pager), m_db(db), m_enforceEncodingType(false), m_pBuffer(nullptr), m_mutationCount(0), m_name(name),
	    m_logID(logID), m_pBoundaryVerifier(DecodeBoundaryVerifier::getVerifier(name)) {
		m_pDecodeCacheMemory = m_pager->getPageCachePenaltySource();
		m_lazyClearActor = 0;
		m_init = init_impl(this);
		m_latestCommit = m_init;
	}

	static Future<Reference<ArenaPage>> makeEmptyRoot(VersionedBTree* self) {
		Reference<ArenaPage> page = self->m_pager->newPageBuffer();
		page->init(self->m_encodingType, PageType::BTreeNode, 1);

		BTreePage* btpage = (BTreePage*)page->mutateData();
		btpage->init(1, 0);
		btpage->tree()->build(page->dataSize() - sizeof(BTreePage), nullptr, nullptr, nullptr, nullptr);
		return page;
	}

	void toTraceEvent(TraceEvent& e) const {
		m_pager->toTraceEvent(e);
		m_lazyClearQueue.toTraceEvent(e, "LazyClearQueue");
	}

	static Future<int> incrementalLazyClear(VersionedBTree* self) {
		ASSERT(self->m_lazyClearActor.isReady());
		self->m_lazyClearStop = false;
		self->m_lazyClearStopSignal = Promise<Void>();

		// TODO: Is it contractually okay to always to read at the latest version?
		Reference<IPagerSnapshot> snapshot = self->m_pager->getReadSnapshot(self->m_pager->getLastCommittedVersion());
		int freedPages = 0;
		TaskPriority const priority = g_network->getCurrentTask();
		int yieldCount = 0;
		int const yieldInterval = SERVER_KNOBS->REDWOOD_LAZY_CLEAR_YIELD_INTERVAL > 0
		                              ? SERVER_KNOBS->REDWOOD_LAZY_CLEAR_YIELD_INTERVAL
		                              : std::numeric_limits<int>::max();
		int const maxPagesPerSecond = SERVER_KNOBS->REDWOOD_LAZY_CLEAR_MAX_PAGES_PER_SECOND;
		double const startTime = now();

		while (true) {
			int toPop = SERVER_KNOBS->REDWOOD_LAZY_CLEAR_BATCH_SIZE_PAGES;
			std::vector<std::pair<LazyClearQueueEntry, Future<Reference<const ArenaPage>>>> entries;
			entries.reserve(toPop);

			// Take up to batchSize pages from front of queue
			while (toPop > 0) {
				Optional<LazyClearQueueEntry> q = co_await self->m_lazyClearQueue.pop();
				debug_printf("LazyClear: popped %s\n", toString(q).c_str());
				if (!q.present()) {
					break;
				}

				// Start reading the page, without caching
				entries.emplace_back(q.get(),
				                     self->readPage(self,
				                                    PagerEventReasons::LazyClear,
				                                    q.get().height,
				                                    snapshot.getPtr(),
				                                    q.get().pageID,
				                                    ioLeafPriority,
				                                    true,
				                                    false));
				--toPop;
			}

			int i{ 0 };
			for (i = 0; i < entries.size(); ++i) {
				Reference<const ArenaPage> p = co_await entries[i].second;
				const LazyClearQueueEntry& entry = entries[i].first;
				const BTreePage& btPage = *(const BTreePage*)p->data();
				ASSERT(btPage.height == entry.height);
				auto& metrics = g_redwoodMetrics.level(entry.height).metrics;

				debug_printf("LazyClear: processing %s\n", toString(entry).c_str());

				// Level 1 (leaf) nodes should never be in the lazy delete queue
				ASSERT(entry.height > 1);

				// Iterate over page entries, skipping key decoding using BTreePage::ValueTree which uses
				// RedwoodRecordRef::DeltaValueOnly as the delta type type to skip key decoding
				BTreePage::ValueTree::Cursor c(makeReference<BTreePage::ValueTree::DecodeCache>(dbBegin, dbEnd),
				                               btPage.valueTree());
				ASSERT(c.moveFirst());
				Version v = entry.version;
				while (1) {
					if (c.get().value.present()) {
						BTreeNodeLinkRef btChildPageID = c.get().getChildPage();
						// If this page is height 2, then the children are leaves so free them directly
						if (entry.height == 2) {
							debug_printf("LazyClear: freeing leaf child %s\n", toString(btChildPageID).c_str());
							self->freeBTreePage(1, btChildPageID, v);
							freedPages += btChildPageID.size();
							metrics.lazyClearFree += 1;
							metrics.lazyClearFreeExt += (btChildPageID.size() - 1);
						} else {
							// Otherwise, queue them for lazy delete.
							debug_printf("LazyClear: queuing child %s\n", toString(btChildPageID).c_str());
							self->m_lazyClearQueue.pushFront(
							    LazyClearQueueEntry{ (uint8_t)(entry.height - 1), v, btChildPageID });
							metrics.lazyClearRequeue += 1;
							metrics.lazyClearRequeueExt += (btChildPageID.size() - 1);
						}
					}
					if (!c.moveNext()) {
						break;
					}
				}

				// Free the page, now that its children have either been freed or queued
				debug_printf("LazyClear: freeing queue entry %s\n", toString(entry.pageID).c_str());
				self->freeBTreePage(entry.height, entry.pageID, v);
				freedPages += entry.pageID.size();
				metrics.lazyClearFree += 1;
				metrics.lazyClearFreeExt += entry.pageID.size() - 1;

				// delay(0) only requeues behind ready tasks, so unpaced lazy clear holds off picking up requests and IO
				// completions; sleep off any lead over the pace, unless a commit is waiting on this batch
				double const ahead = maxPagesPerSecond > 0
				                         ? static_cast<double>(freedPages) / maxPagesPerSecond - (now() - startTime)
				                         : 0;
				if (ahead > 0 && !self->m_lazyClearStop) {
					CODE_PROBE(true, "Redwood lazy clear paced to its max pages per second");
					yieldCount = 0;
					auto const woke = co_await race(delay(ahead, priority), self->m_lazyClearStopSignal.getFuture());
					CODE_PROBE(woke.index() == 1, "Redwood paced lazy clear woken early by a commit");
				} else if (++yieldCount >= yieldInterval) {
					// Freeing or queueing the hundreds of children of each internal page can cause slow tasks if not
					// broken up
					yieldCount = 0;
					co_await delay(0, priority);
				}
			}

			// Stop if
			//   - the poppable items in the queue have already been exhausted
			//   - stop flag is set and we've freed the minimum number of pages required
			//   - maximum number of pages to free met or exceeded
			if (toPop > 0 || (freedPages >= SERVER_KNOBS->REDWOOD_LAZY_CLEAR_MIN_PAGES && self->m_lazyClearStop) ||
			    (freedPages >= SERVER_KNOBS->REDWOOD_LAZY_CLEAR_MAX_PAGES)) {
				break;
			}
		}

		debug_printf("LazyClear: freed %d pages, %s has %" PRId64 " entries\n",
		             freedPages,
		             self->m_lazyClearQueue.name.c_str(),
		             self->m_lazyClearQueue.numEntries);
		co_return freedPages;
	}

	static Future<Void> init_impl(VersionedBTree* self) {
		co_await self->m_pager->init();
		self->m_pBuffer.reset(new MutationBuffer());

		self->m_blockSize = self->m_pager->getLogicalPageSize();
		self->m_newOldestVersion = self->m_pager->getOldestReadableVersion();

		debug_printf("Recovered pager to version %" PRId64 ", oldest version is %" PRId64 "\n",
		             self->getLastCommittedVersion(),
		             self->m_newOldestVersion);

		// Clear any changes that occurred after the latest committed version
		if (self->m_pBoundaryVerifier != nullptr) {
			self->m_pBoundaryVerifier->removeAfterVersion(self->getLastCommittedVersion());
		}

		Value btreeHeader = self->m_pager->getCommitRecord();
		if (btreeHeader.empty()) {
			// Create new BTree
			self->m_header.formatVersion = BTreeCommitHeader::FORMAT_VERSION;
			self->m_header.encodingType = self->m_encodingType;
			self->m_header.height = 1;

			LogicalPageID id = co_await self->m_pager->newPageID();
			self->m_header.root = BTreeNodeLinkRef((LogicalPageID*)&id, 1);
			debug_printf("new root %s\n", toString(self->m_header.root).c_str());

			Reference<ArenaPage> page = co_await makeEmptyRoot(self);

			// Newly allocated page so logical id = physical id and it's a new empty root so no parent
			page->setLogicalPageInfo(self->m_header.root.front(), invalidLogicalPageID);
			self->m_pager->updatePage(PagerEventReasons::MetaData, nonBtreeLevel, self->m_header.root, page);

			LogicalPageID newQueuePage = co_await self->m_pager->newPageID();
			self->m_lazyClearQueue.create(
			    self->m_pager, newQueuePage, "LazyClearQueue", self->m_pager->newLastQueueID(), false);
			self->m_header.lazyDeleteQueue = self->m_lazyClearQueue.getState();

			debug_printf("BTree created (but not committed)\n");
		} else {
			self->m_header = ObjectReader::fromStringRef<BTreeCommitHeader>(btreeHeader, Unversioned());

			if (self->m_header.formatVersion != BTreeCommitHeader::FORMAT_VERSION) {
				Error e = unsupported_format_version();
				TraceEvent(SevWarn, "RedwoodBTreeVersionUnsupported")
				    .error(e)
				    .detail("Version", self->m_header.formatVersion)
				    .detail("ExpectedVersion", BTreeCommitHeader::FORMAT_VERSION);
				throw e;
			}

			if (self->m_encodingType != self->m_header.encodingType) {
				if (g_network->isSimulated() &&
				    self->m_header.encodingType == EncodingType::XOREncryption_TestOnly_DEPRECATED) {
					self->m_encodingType = self->m_header.encodingType;
				} else {
					TraceEvent(SevWarn, "RedwoodBTreeUnexpectedEncodingType")
					    .detail("InstanceName", self->m_pager->getName())
					    .detail("UsingEncodingType", self->m_encodingType)
					    .detail("ExistingEncodingType", self->m_header.encodingType);
					throw unexpected_encoding_type();
				}
			}

			self->m_lazyClearQueue.recover(self->m_pager, self->m_header.lazyDeleteQueue, "LazyClearQueueRecovered");
			debug_printf("BTree recovered.\n");
		}
		self->m_lazyClearActor = 0;

		TraceEvent e(SevInfo, "RedwoodRecoveredBTree");
		e.detail("FileName", self->m_name);
		e.detail("OpenedExisting", !btreeHeader.empty());
		e.detail("LatestVersion", self->m_pager->getLastCommittedVersion());
		self->m_lazyClearQueue.toTraceEvent(e, "LazyClearQueue");
		e.log();

		debug_printf("Recovered btree at version %" PRId64 ": %s\n",
		             self->m_pager->getLastCommittedVersion(),
		             self->m_header.toString().c_str());
	}

	Future<Void> init() { return m_init; }

	// Cursors only wait for page reads, so after this a read that is waiting fails when its page arrives instead of
	// issuing more reads. The owner calls this before waiting for its reads to finish and closing the tree
	void stopReads() { m_readsStopped = true; }

	void checkReadsAllowed() const {
		if (m_readsStopped) {
			throw actor_cancelled();
		}
	}

	virtual ~VersionedBTree() {
		// Every commit uses this tree, and callers may still hold queued commits, so cancel each unfinished commit
		// rather than only the latest. Newest first, so no commit resumes when the one it waits for is cancelled
		std::vector<Future<Void>> pendingCommits = std::move(m_pendingCommits);
		for (auto commit = pendingCommits.rbegin(); commit != pendingCommits.rend(); ++commit) {
			commit->cancel();
		}
		m_latestCommit = Future<Void>();
		m_lazyClearActor.cancel();
		m_init.cancel();
	}

	Future<Void> commit(Version v) {
		std::erase_if(m_pendingCommits, [](const Future<Void>& commit) { return commit.isReady(); });
		// Replace latest commit with a new one which waits on the old one
		m_latestCommit = commit_impl(this, v, m_latestCommit);
		m_pendingCommits.push_back(m_latestCommit);
		return m_latestCommit;
	}

	// Clear all btree data, allow pager remap to fully process its queue, and verify final
	// page counts in pager and queues.
	static Future<Void> clearAllAndCheckSanity_impl(VersionedBTree* self) {
		// Clear and commit
		debug_printf("Clearing tree.\n");
		self->clear(KeyRangeRef(dbBegin.key, dbEnd.key));
		co_await self->commit(self->getLastCommittedVersion() + 1);

		// Loop commits until the the lazy delete queue is completely processed.
		while (true) {
			co_await self->commit(self->getLastCommittedVersion() + 1);

			// If the lazy delete queue is completely processed then the last time the lazy delete actor
			// was started it, after the last commit, it would exist immediately and do no work, so its
			// future would be ready and its value would be 0.
			if (self->m_lazyClearActor.isReady() && self->m_lazyClearActor.get() == 0) {
				break;
			}
		}

		// The lazy delete queue should now be empty and contain only the new page to start writing to
		// on the next commit.
		LazyClearQueueT::QueueState s = self->m_lazyClearQueue.getState();
		ASSERT(s.numEntries == 0);
		ASSERT(s.numPages == 1);

		// The btree should now be a single non-oversized root page.
		ASSERT(self->m_header.height == 1);
		ASSERT(self->m_header.root.size() == 1);

		// Let pager do more commits to finish all cleanup of old pages
		co_await self->m_pager->clearRemapQueue();

		TraceEvent e("RedwoodDestructiveSanityCheck");
		self->toTraceEvent(e);
		e.log();

		// From the pager's perspective the only pages that should be in use are the btree root and
		// the previously mentioned lazy delete queue page.
		int64_t userPageCount = co_await self->m_pager->getUserPageCount();
		debug_printf("clearAllAndCheckSanity: userPageCount: %" PRId64 "\n", userPageCount);
		ASSERT(userPageCount == 2);
	}

	Future<Void> clearAllAndCheckSanity() { return clearAllAndCheckSanity_impl(this); }

private:
	// Represents a change to a single key - set, clear, or atomic op
	struct SingleKeyMutation {
		// Clear
		SingleKeyMutation() : op(MutationRef::ClearRange) {}
		// Set
		explicit SingleKeyMutation(Value val) : op(MutationRef::SetValue), value(val) {}
		// Atomic Op
		SingleKeyMutation(MutationRef::Type op, Value val) : op(op), value(val) {}

		MutationRef::Type op;
		Value value;

		inline bool isClear() const { return op == MutationRef::ClearRange; }
		inline bool isSet() const { return op == MutationRef::SetValue; }
		inline bool isAtomicOp() const { return !isSet() && !isClear(); }

		inline bool equalToSet(ValueRef val) { return isSet() && value == val; }

		inline RedwoodRecordRef toRecord(KeyRef userKey) const {
			// No point in serializing an atomic op, it needs to be coalesced to a real value.
			ASSERT(!isAtomicOp());

			if (isClear())
				return RedwoodRecordRef(userKey);

			return RedwoodRecordRef(userKey, value);
		}

		std::string toString() const { return format("op=%d val='%s'", op, printable(value).c_str()); }
	};

	struct RangeMutation {
		RangeMutation() : boundaryChanged(false), clearAfterBoundary(false) {}

		bool boundaryChanged;
		Optional<ValueRef> boundaryValue; // Not present means cleared
		bool clearAfterBoundary;

		bool boundaryCleared() const { return boundaryChanged && !boundaryValue.present(); }
		bool boundarySet() const { return boundaryChanged && boundaryValue.present(); }

		// Returns true if this RangeMutation doesn't actually mutate anything
		bool noChanges() const { return !boundaryChanged && !clearAfterBoundary; }

		void clearBoundary() {
			boundaryChanged = true;
			boundaryValue.reset();
		}

		void clearAll() {
			clearBoundary();
			clearAfterBoundary = true;
		}

		void setBoundaryValue(ValueRef v) {
			boundaryChanged = true;
			boundaryValue = v;
		}

		std::string toString() const {
			return format("boundaryChanged=%d clearAfterBoundary=%d boundaryValue=%s",
			              boundaryChanged,
			              clearAfterBoundary,
			              ::toString(boundaryValue).c_str());
		}
	};

public:
#include "ArtMutationBuffer.h"
	struct MutationBufferStdMap {
		MutationBufferStdMap() {
			// Create range representing the entire keyspace.  This reduces edge cases to applying mutations
			// because now all existing keys are within some range in the mutation map.
			mutations[dbBegin.key];
			// Setting the dbEnd key to be cleared prevents having to treat a range clear to dbEnd as a special
			// case in order to avoid traversing down the rightmost edge of the tree.
			mutations[dbEnd.key].clearBoundary();
		}

	private:
		using MutationsT = std::map<KeyRef, RangeMutation>;
		Arena arena;
		MutationsT mutations;

	public:
		struct iterator : public MutationsT::iterator {
			using Base = MutationsT::iterator;
			iterator() = default;
			explicit(false) iterator(const MutationsT::iterator& i) : Base(i) {}

			const KeyRef& key() const { return (*this)->first; }

			RangeMutation& mutation() const { return (*this)->second; }
		};

		struct const_iterator : public MutationsT::const_iterator {
			using Base = MutationsT::const_iterator;
			const_iterator() = default;
			explicit(false) const_iterator(const MutationsT::const_iterator& i) : Base(i) {}
			explicit(false) const_iterator(const MutationsT::iterator& i) : Base(i) {}

			const KeyRef& key() const { return (*this)->first; }

			const RangeMutation& mutation() const { return (*this)->second; }
		};

		// Return a T constructed in arena
		template <typename T>
		T copyToArena(const T& object) {
			return T(arena, object);
		}

		const_iterator upper_bound(const KeyRef& k) const { return mutations.upper_bound(k); }

		const_iterator lower_bound(const KeyRef& k) const { return mutations.lower_bound(k); }

		// erase [begin, end) from the mutation map
		void erase(const const_iterator& begin, const const_iterator& end) { mutations.erase(begin, end); }

		// Find or create a mutation buffer boundary for bound and return an iterator to it
		iterator insert(KeyRef boundary) {
			// Find the first split point in buffer that is >= key
			// Since the initial state of the mutation buffer contains the range '' through
			// the maximum possible key, our search had to have found something so we
			// can assume the iterator is valid.
			iterator ib = mutations.lower_bound(boundary);

			// If we found the boundary we are looking for, return its iterator
			if (ib.key() == boundary) {
				return ib;
			}

			// ib is our insert hint.  Copy boundary into arena and insert boundary into buffer
			boundary = KeyRef(arena, boundary);
			ib = mutations.insert(ib, { boundary, RangeMutation() });

			// ib is certainly > begin() because it is guaranteed that the empty string
			// boundary exists and the only way to have found that is to look explicitly
			// for it in which case we would have returned above.
			iterator iPrevious = ib;
			--iPrevious;
			// If the range we just divided was being cleared, then the dividing boundary key and range after it must
			// also be cleared
			if (iPrevious.mutation().clearAfterBoundary) {
				ib.mutation().clearAll();
			}

			return ib;
		}
	};
#define USE_ART_MUTATION_BUFFER 1

#ifdef USE_ART_MUTATION_BUFFER
	using MutationBuffer = MutationBufferART;
#else
	using MutationBuffer = MutationBufferStdMap;
#endif

private:
	/* Mutation Buffer Overview
	 *
	 * This structure's organization is meant to put pending updates for the btree in an order
	 * that makes it efficient to query all pending mutations across all pending versions which are
	 * relevant to a particular subtree of the btree.
	 *
	 * At the top level, it is a map of the start of a range being modified to a RangeMutation.
	 * The end of the range is map key (which is the next range start in the map).
	 *
	 * - The buffer starts out with keys '' and endKVV.key already populated.
	 *
	 * - When a new key is inserted into the buffer map, it is by definition
	 *   splitting an existing range so it should take on the rangeClearVersion of
	 *   the immediately preceding key which is the start of that range
	 *
	 * - Keys are inserted into the buffer map for every individual operation (set/clear/atomic)
	 *   key and for both the start and end of a range clear.
	 *
	 * - To apply a single clear, add it to the individual ops only if the last entry is not also a clear.
	 *
	 * - To apply a range clear, after inserting the new range boundaries do the following to the start
	 *   boundary and all successive boundaries < end
	 *      - set the range clear version if not already set
	 *      - add a clear to the startKeyMutations if the final entry is not a clear.
	 *
	 * - Note that there are actually TWO valid ways to represent
	 *       set c = val1 at version 1
	 *       clear c\x00 to z at version 2
	 *   with this model.  Either
	 *      c =     { rangeClearVersion = 2, startKeyMutations = { 1 => val1 }
	 *      z =     { rangeClearVersion = <not present>, startKeyMutations = {}
	 *   OR
	 *      c =     { rangeClearVersion = <not present>, startKeyMutations = { 1 => val1 }
	 *      c\x00 = { rangeClearVersion = 2, startKeyMutations = { 2 => <not present> }
	 *      z =     { rangeClearVersion = <not present>, startKeyMutations = {}
	 *
	 *   This is because the rangeClearVersion applies to a range beginning with the first
	 *   key AFTER the start key, so that the logic for reading the start key is more simple
	 *   as it only involves consulting startKeyMutations.  When adding a clear range, the
	 *   boundary key insert/split described above is valid, and is what is currently done,
	 *   but it would also be valid to see if the last key before startKey is equal to
	 *   keyBefore(startKey), and if so that mutation buffer boundary key can be used instead
	 *   without adding an additional key to the buffer.

	 * TODO: A possible optimization here could be to only use existing btree leaf page boundaries as keys,
	 * with mutation point keys being stored in an unsorted structure under those boundary map keys,
	 * to be sorted later just before being merged into the existing leaf page.
	 */

	IPager2* m_pager;
	Reference<AsyncVar<ServerDBInfo> const> m_db;

	EncodingType m_encodingType = EncodingType::XXHash64;
	bool m_enforceEncodingType;

	// Counter to update with DecodeCache memory usage
	int64_t* m_pDecodeCacheMemory = nullptr;

	// The mutation buffer currently being written to
	std::unique_ptr<MutationBuffer> m_pBuffer;
	int64_t m_mutationCount;
	DecodeBoundaryVerifier* m_pBoundaryVerifier;

	// When used recursively in commitSubtree, neither node-local or commit-global counters actually succeed at breaking
	// up the run loop reasonably. The only invariant that works is to count operations across the entire recursive
	// execution, and have all subtree roots yield after execution if their recursive call also yielded.
	class CommitYielder {
	private:
		int const interval_;

		int count_{ 0 };
		Future<Void> currentYield_;
		// Yield at the priority the commit started at, not whatever priority a nested read left us running at
		TaskPriority const priority_;

		bool countAndCheck(int const weight) {
			count_ += weight;
			if (count_ >= interval_) {
				count_ = 0;
				if (check_yield()) {
					return true;
				}
			}
			return false;
		}

		// Page and record ops share one counter, so each op type's weight is the interval scaled by its own ops per
		// yield. An ops per yield of 0 disables that op type, which is a weight of 0 so it never adds to the count.
		static int weightFor(int const opsPerYield, int const interval) {
			return opsPerYield > 0 ? interval / opsPerYield : 0;
		}

	public:
		int const pageWeight;
		int const recordWeight;

		CommitYielder()
		  : interval_(std::max(1, SERVER_KNOBS->REDWOOD_COMMIT_SUBTREE_PAGE_OPS_PER_YIELD) *
		              std::max(1, SERVER_KNOBS->REDWOOD_COMMIT_SUBTREE_RECORD_OPS_PER_YIELD)),
		    currentYield_(Void()), priority_(g_network->getCurrentTask()),
		    pageWeight(weightFor(SERVER_KNOBS->REDWOOD_COMMIT_SUBTREE_PAGE_OPS_PER_YIELD, interval_)),
		    recordWeight(weightFor(SERVER_KNOBS->REDWOOD_COMMIT_SUBTREE_RECORD_OPS_PER_YIELD, interval_)) {}

		// We just did some expensive work, check if we should yield
		bool shouldYield(int weight) {
			if (currentYield_.isReady() && countAndCheck(weight)) {
				currentYield_ = delay(0, priority_);
			}
			// A yield in flight was started by this or a nested frame, everything up the recursion waits for it.
			return !currentYield_.isReady();
		}

		Future<Void> waitCurrentYield() const { return currentYield_; }

		// We just did some expensive work, IF the current future is ready (completed synchronously without yielding).
		template <class T>
		inline Future<T> maybeYieldIfReady(Future<T> const& f, int const weight) {
			// An unready future will suspend on its own, and an errored one must keep throwing from the same place.
			if (!f.isReady() || f.isError()) {
				return f;
			}
			if (currentYield_.isReady()) {
				if (countAndCheck(weight)) {
					currentYield_ = delay(0, priority_);
				} else {
					return f;
				}
			}
			if constexpr (std::is_same_v<T, Void>) {
				return currentYield_;
			} else {
				return tag(currentYield_, f.get());
			}
		}
	};

	struct CommitBatch {
		Version readVersion;
		Version writeVersion;
		Version newOldestVersion;
		std::unique_ptr<MutationBuffer> mutations;
		int64_t mutationCount;
		Reference<IPagerSnapshot> snapshot;
		CommitYielder commitYielder;
	};

	Version m_newOldestVersion;
	Future<Void> m_latestCommit;
	// Commits that may not have finished, so the destructor can cancel them all
	std::vector<Future<Void>> m_pendingCommits;
	bool m_readsStopped = false;
	Future<Void> m_init;
	Promise<Void> m_errorPromise;
	std::string m_name;
	UID m_logID;
	int m_blockSize;
	ParentInfoMapT childUpdateTracker;

	BTreeCommitHeader m_header;
	LazyClearQueueT m_lazyClearQueue;
	Future<int> m_lazyClearActor;
	bool m_lazyClearStop;
	// Fired with m_lazyClearStop so a paced lazy clear wakes from its sleep instead of holding up the commit
	Promise<Void> m_lazyClearStopSignal;

	// Describes a range of a vector of records that should be built into a single BTreePage
	struct PageToBuild {
		PageToBuild(int index, int blockSize, EncodingType encodingType, unsigned int height, bool splitByDomain)
		  : startIndex(index), count(0), pageSize(blockSize),
		    largeDeltaTree(pageSize > BTreePage::BinaryTree::SmallSizeLimit), blockSize(blockSize), blockCount(1),
		    kvBytes(0), encodingType(encodingType), height(height), splitByDomain(splitByDomain) {

			// Subtrace Page header overhead, BTreePage overhead, and DeltaTree (BTreePage::BinaryTree) overhead.
			bytesLeft =
			    ArenaPage::getUsableSize(blockSize, encodingType) - sizeof(BTreePage) - sizeof(BTreePage::BinaryTree);
		}

		PageToBuild next() { return PageToBuild(endIndex(), blockSize, encodingType, height, splitByDomain); }

		int startIndex; // Index of the first record
		int count; // Number of records added to the page
		int pageSize; // Page or Multipage size required to hold a BTreePage of the added records, which is a multiple
		              // of blockSize
		int bytesLeft; // Bytes in pageSize that are unused by the BTreePage so far
		bool largeDeltaTree; // Whether or not the tree in the generated page is in the 'large' size range
		int blockSize; // Base block size by which pageSize can be incremented
		int blockCount; // The number of blocks in pageSize
		int kvBytes; // The amount of user key/value bytes added to the page

		EncodingType encodingType;
		unsigned int height;
		bool splitByDomain;

		size_t domainPrefixLength = 0;
		bool canUseDefaultDomain = false;

		// Number of bytes used by the generated/serialized BTreePage, including all headers
		int usedBytes() const { return pageSize - bytesLeft; }

		// Used fraction of pageSize bytes
		double usedFraction() const { return (double)usedBytes() / pageSize; }

		// Unused fraction of pageSize bytes
		double slackFraction() const { return (double)bytesLeft / pageSize; }

		// Fraction of PageSize in use by key or value string bytes, disregarding all overhead including string sizes
		double kvFraction() const { return (double)kvBytes / pageSize; }

		// Index of the last record to be included in this page
		int lastIndex() const { return endIndex() - 1; }

		// Index of the first record NOT included in this page
		int endIndex() const { return startIndex + count; }

		std::string toString() const {
			return format("{start=%d count=%d used %d/%d bytes (%.2f%% slack) kvBytes=%d blocks=%d blockSize=%d "
			              "large=%d}",
			              startIndex,
			              count,
			              usedBytes(),
			              pageSize,
			              slackFraction() * 100,
			              kvBytes,
			              blockCount,
			              blockSize,
			              largeDeltaTree);
		}

		// Move an item from a to b if a has 2 or more items and the item fits in b
		// a and b must be consecutive pages from the same array of records
		static bool shiftItem(PageToBuild& a, PageToBuild& b, int deltaSize, int kvBytes) {
			if (a.count < 2) {
				return false;
			}

			// Size of the nodes in A and B, respectively
			int aNodeSize = deltaSize + BTreePage::BinaryTree::Node::headerSize(a.largeDeltaTree);
			int bNodeSize = deltaSize + BTreePage::BinaryTree::Node::headerSize(b.largeDeltaTree);

			if (b.bytesLeft < bNodeSize) {
				return false;
			}

			--a.count;
			++b.count;
			--b.startIndex;
			a.bytesLeft += aNodeSize;
			b.bytesLeft -= bNodeSize;
			a.kvBytes -= kvBytes;
			b.kvBytes += kvBytes;

			return true;
		}

		// Try to add a record of the given delta size to the page.
		// If force is true, the page will be expanded to make the record fit if needed.
		// Return value is whether or not the record was added to the page.
		bool addRecord(const RedwoodRecordRef& rec, const RedwoodRecordRef& nextRecord, int deltaSize, bool force) {

			int nodeSize = deltaSize + BTreePage::BinaryTree::Node::headerSize(largeDeltaTree);

			// If the record doesn't fit and the page can't be expanded then return false
			if (nodeSize > bytesLeft && !force) {
				return false;
			}

			++count;
			bytesLeft -= nodeSize;
			kvBytes += rec.kvBytes();

			// If needed, expand page so that record fits.
			// This is a loop because the first expansion may increase per-node overhead which could
			// then require a second expansion.
			while (bytesLeft < 0) {
				int newBlocks = (-bytesLeft + blockSize - 1) / blockSize;
				int extraSpace = newBlocks * blockSize;
				blockCount += newBlocks;
				bytesLeft += extraSpace;
				pageSize += extraSpace;

				// If size has moved into the "large" range then every node has gotten bigger so adjust bytesLeft
				if (!largeDeltaTree && pageSize > BTreePage::BinaryTree::SmallSizeLimit) {
					largeDeltaTree = true;
					bytesLeft -= (count * BTreePage::BinaryTree::LargeTreePerNodeExtraOverhead);
				}
			}
			return true;
		}

		void finish() { /* empty, used to do encryption stuff. */ }
	};

	// Scans a vector of records and decides on page split points, returning a vector of 1+ pages to build
	Future<std::vector<PageToBuild>> splitPages(CommitYielder* commitYielder,
	                                            const RedwoodRecordRef* lowerBound,
	                                            const RedwoodRecordRef* upperBound,
	                                            int prefixLen,
	                                            VectorRef<RedwoodRecordRef> records,
	                                            unsigned int height) {

		debug_printf("splitPages height=%d records=%d\n\tlowerBound=%s\n\tupperBound=%s\n",
		             height,
		             records.size(),
		             lowerBound->toString(false).c_str(),
		             upperBound->toString(false).c_str());
		ASSERT(!records.empty());

		// Leaves can have just one record if it's large, but internal pages should have at least 4
		int minRecords = height == 1 ? 1 : 4;
		double maxSlack = SERVER_KNOBS->REDWOOD_PAGE_REBUILD_MAX_SLACK;
		double maxNewSlack = SERVER_KNOBS->REDWOOD_PAGE_REBUILD_SLACK_DISTRIBUTION;
		std::vector<PageToBuild> pages;

		// Whether we may need to split by encryption domain. It is mean to be an optimization to avoid
		// unnecessary domain check and may not be exhaust all cases.
		bool splitByDomain = false;

		// deltaSizes contains pair-wise delta sizes for [lowerBound, records..., upperBound]
		std::vector<int> deltaSizes(records.size() + 1);
		deltaSizes.front() = records.front().deltaSize(*lowerBound, prefixLen, true);
		deltaSizes.back() = records.back().deltaSize(*upperBound, prefixLen, true);
		for (int i = 1; i < records.size(); ++i) {
			deltaSizes[i] = records[i].deltaSize(records[i - 1], prefixLen, true);
			if (commitYielder->shouldYield(commitYielder->recordWeight)) {
				co_await commitYielder->waitCurrentYield();
			}
		}

		PageToBuild p(0, m_blockSize, m_encodingType, height, splitByDomain);

		for (int i = 0; i < records.size();) {
			bool force = p.count < minRecords || p.slackFraction() > maxSlack;
			if (i == 0 || p.count > 0) {
				debug_printf("  before addRecord  i=%d  records=%d  deltaSize=%d  kvSize=%d  force=%d  pageToBuild=%s  "
				             "record=%s",
				             i,
				             records.size(),
				             deltaSizes[i],
				             records[i].kvBytes(),
				             force,
				             p.toString().c_str(),
				             records[i].toString(height == 1).c_str());
			}

			if (!p.addRecord(records[i], i + 1 < records.size() ? records[i + 1] : *upperBound, deltaSizes[i], force)) {
				p.finish();
				pages.push_back(p);
				p = p.next();

				// yield for some complete processed page even across subtrees
				if (commitYielder->shouldYield(commitYielder->pageWeight)) {
					co_await commitYielder->waitCurrentYield();
				}
			} else {
				i++;
			}
		}

		if (p.count > 0) {
			p.finish();
			pages.push_back(p);
		}

		debug_printf("  Before shift: %s\n", ::toString(pages).c_str());

		// If page count is > 1, try to balance slack between last two pages
		// In simulation, disable this balance half the time to create more edge cases
		// of underfilled pages
		if (pages.size() > 1 && !(g_network->isSimulated() && deterministicRandom()->coinflip())) {
			PageToBuild& a = pages[pages.size() - 2];
			PageToBuild& b = pages.back();

			// While the last page page has too much slack and the second to last page
			// has more than the minimum record count, shift a record from the second
			// to last page to the last page.
			while (b.slackFraction() > maxNewSlack && a.count > minRecords) {
				int i = a.lastIndex();
				if (!PageToBuild::shiftItem(a, b, deltaSizes[i], records[i].kvBytes())) {
					break;
				}
				debug_printf("  After shifting i=%d: a=%s b=%s\n", i, a.toString().c_str(), b.toString().c_str());
			}
		}

		co_return pages;
	}

	// Writes entries to 1 or more pages and return a vector of boundary keys with their ArenaPage(s)
	static Future<Standalone<VectorRef<RedwoodRecordRef>>> writePages(VersionedBTree* self,
	                                                                  CommitYielder* commitYielder,
	                                                                  const RedwoodRecordRef* lowerBound,
	                                                                  const RedwoodRecordRef* upperBound,
	                                                                  VectorRef<RedwoodRecordRef> entries,
	                                                                  unsigned int height,
	                                                                  Version v,
	                                                                  BTreeNodeLinkRef previousID,
	                                                                  LogicalPageID parentID) {
		ASSERT(!entries.empty());

		Standalone<VectorRef<RedwoodRecordRef>> records;

		// All records share the prefix shared by the lower and upper boundaries
		int prefixLen = lowerBound->getCommonPrefixLen(*upperBound);

		std::vector<PageToBuild> pagesToBuild =
		    co_await self->splitPages(commitYielder, lowerBound, upperBound, prefixLen, entries, height);
		ASSERT(!pagesToBuild.empty());
		debug_printf("splitPages returning %s\n", toString(pagesToBuild).c_str());

		// Lower bound of the page being added to
		RedwoodRecordRef pageLowerBound = lowerBound->withoutValue();
		RedwoodRecordRef pageUpperBound;

		for (int pageIndex = 0; pageIndex < pagesToBuild.size(); ++pageIndex) {
			PageToBuild* p = &pagesToBuild[pageIndex];
			debug_printf("building page %d of %zu %s\n", pageIndex + 1, pagesToBuild.size(), p->toString().c_str());
			ASSERT(p->count != 0);

			// Use the next entry as the upper bound, or upperBound if there are no more entries beyond this page
			int endIndex = p->endIndex();
			bool lastPage = endIndex == entries.size();
			pageUpperBound = lastPage ? upperBound->withoutValue() : entries[endIndex].withoutValue();

			// If this is a leaf page, and not the last one to be written, shorten the upper boundary)
			if (!lastPage && height == 1) {
				int commonPrefix = pageUpperBound.getCommonPrefixLen(entries[endIndex - 1], prefixLen);
				pageUpperBound.truncate(commonPrefix + 1);
			}

			// For internal pages, skip first entry if child link is null.  Such links only exist
			// to maintain a borrow-able prefix for the previous subtree after a subtree deletion.
			// If the null link falls on a new page post-split, then the pageLowerBound of the page
			// being built now will serve as the previous subtree's upper boundary as it is the same
			// key as entries[p.startIndex] and there is no need to actually store the null link in
			// the new page.
			if (height != 1 && !entries[p->startIndex].value.present()) {
				p->kvBytes -= entries[p->startIndex].key.size();
				++p->startIndex;
				--p->count;
				debug_printf("Skipping first null record, new count=%d\n", p->count);

				// If the page is now empty then it must be
				// the last page in pagesToBuild, otherwise there would be more than 1 item since internal pages
				// need to have multiple children.
				//
				// A record must be added to the output set because the upper boundary of the last
				// page built does not match the upper boundary of the original page that this call to writePages() is
				// replacing.  Put another way, the upper boundary of the rightmost page of the page set that was just
				// built does not match the upper boundary of the original page that the page set is replacing, so
				// adding the extra null link fixes this.
				if (p->count == 0) {
					ASSERT(lastPage);
					records.push_back_deep(records.arena(), pageLowerBound);
					pageLowerBound = pageUpperBound;
					continue;
				}
			}

			// Create and init page here otherwise many variables must become state vars
			Reference<ArenaPage> page = self->m_pager->newPageBuffer(p->blockCount);
			page->init(
			    self->m_encodingType, (p->blockCount == 1) ? PageType::BTreeNode : PageType::BTreeSuperNode, height);

			BTreePage* btPage = (BTreePage*)page->mutateData();
			btPage->init(height, p->kvBytes);
			g_redwoodMetrics.kvSizeWritten->sample(p->kvBytes);

			debug_printf("Building tree for %s\nlower: %s\nupper: %s\n",
			             p->toString().c_str(),
			             pageLowerBound.toString(false).c_str(),
			             pageUpperBound.toString(false).c_str());

			int deltaTreeSpace = page->dataSize() - sizeof(BTreePage);
			debug_printf("Building tree at %p deltaTreeSpace %d p.usedBytes=%d\n",
			             btPage->tree(),
			             deltaTreeSpace,
			             p->usedBytes());
			int written = btPage->tree()->build(
			    deltaTreeSpace, &entries[p->startIndex], &entries[p->endIndex()], &pageLowerBound, &pageUpperBound);

			// Weight by count * recordWeight instead of page weight, since page build is much more expensive for
			// internal pages with lots of records than leaf pages with a couple records.
			if (commitYielder->shouldYield(p->count * commitYielder->recordWeight)) {
				co_await commitYielder->waitCurrentYield();
			}

			if (written > deltaTreeSpace) {
				debug_printf("ERROR:  Wrote %d bytes to page %s deltaTreeSpace=%d\n",
				             written,
				             p->toString().c_str(),
				             deltaTreeSpace);
				TraceEvent(SevError, "RedwoodDeltaTreeOverflow")
				    .detail("PageSize", p->pageSize)
				    .detail("BytesWritten", written);
				ASSERT(false);
			}
			auto& metrics = g_redwoodMetrics.level(height);
			metrics.metrics.pageBuild += 1;
			metrics.metrics.pageBuildExt += p->blockCount - 1;

			metrics.buildFillPctSketch->samplePercentage(p->usedFraction());
			metrics.buildStoredPctSketch->samplePercentage(p->kvFraction());
			metrics.buildItemCountSketch->sampleRecordCounter(p->count);

			// Write this btree page, which is made of 1 or more pager pages.
			BTreeNodeLinkRef childPageID;

			// If we are only writing 1 BTree node and its block count is 1 and the original node also had 1 block
			// then try to update the page atomically so its logical page ID does not change
			if (pagesToBuild.size() == 1 && p->blockCount == 1 && previousID.size() == 1) {
				page->setLogicalPageInfo(previousID.front(), parentID);
				LogicalPageID id = co_await self->m_pager->atomicUpdatePage(
				    PagerEventReasons::Commit, height, previousID.front(), page, v);
				childPageID.push_back(records.arena(), id);
			} else {
				// Either the original node is being split, or only a single node was produced but
				// its size is > 1 block.
				//
				// If the node was split, then the parent must be updated anyways to add
				// any new children so there is no reason to do an atomic update on this node to
				// preserve any page IDs.
				//
				// If the node was not split, then there is still good reason to update the parent
				// node to point to new page IDs rather than use atomic update on this multi block
				// node to preserve its page IDs.  The parent node is almost certainly 1 block, so
				// updating it will be 1 or 2 writes depending on whether or not its second write
				// can be avoided.  Updating this N>=2 block node atomically, however, will be N
				// writes plus possibly another N writes if the second writes cannot be avoided.
				//
				// Therefore, assuming the parent is 1 block which is almost certain, the worst
				// case number of writes for updating the parent is equal to the best case number
				// of writes for doing an atomic update of this multi-block node.
				//
				// Additionally, if we did choose to atomically update this mult-block node here
				// then the "multiple sibling updates -> single parent update" conversion optimization
				// would likely convert the changes to a parent update anyways, skipping the second writes
				// on this multi-block node.  It is more efficient to just take this path directly.

				// Free the old IDs, but only once (before the first output record is added).
				if (records.empty()) {
					self->freeBTreePage(height, previousID, v);
				}

				childPageID.resize(records.arena(), p->blockCount);
				for (int i = 0; i < childPageID.size(); ++i) {
					LogicalPageID id = co_await self->m_pager->newPageID();
					childPageID[i] = id;
				}
				debug_printf("writePages: newPages %s", toString(childPageID).c_str());

				// Newly allocated page so logical id = physical id
				page->setLogicalPageInfo(childPageID.front(), parentID);
				self->m_pager->updatePage(PagerEventReasons::Commit, height, childPageID, page);
			}

			if (self->m_pBoundaryVerifier != nullptr) {
				ASSERT(
				    self->m_pBoundaryVerifier->update(childPageID, v, pageLowerBound.key, pageUpperBound.key, height));
			}

			if (commitYielder->shouldYield(commitYielder->pageWeight)) {
				co_await commitYielder->waitCurrentYield();
			}

			if (REDWOOD_DEBUG) {
				debug_printf("Wrote %s %s original=%s deltaTreeSize=%d for %s\nlower: %s\nupper: %s\n",
				             toString(v).c_str(),
				             toString(childPageID).c_str(),
				             toString(previousID).c_str(),
				             written,
				             p->toString().c_str(),
				             pageLowerBound.toString(false).c_str(),
				             pageUpperBound.toString(false).c_str());
				for (int j = p->startIndex; j < p->endIndex(); ++j) {
					debug_printf(" %3d: %s\n", j, entries[j].toString(height == 1).c_str());
				}
				ASSERT(pageLowerBound.key <= pageUpperBound.key);
			}

			// Push a new record onto the results set, without the child page, copying it into the records arena
			records.push_back_deep(records.arena(), pageLowerBound.withoutValue());
			// Set the child page value of the inserted record to childPageID, which has already been allocated in
			// records.arena() above
			records.back().setChildPage(childPageID);

			pageLowerBound = pageUpperBound;
		}

		co_return records;
	}

	// Takes a list of records commitSubtree() on the root and builds new root pages
	// until there is only 1 root records which is small enough to fit in the BTree commit header.
	static Future<Standalone<VectorRef<RedwoodRecordRef>>> buildNewRootsIfNeeded(
	    VersionedBTree* self,
	    CommitYielder* commitYielder,
	    Version version,
	    Standalone<VectorRef<RedwoodRecordRef>> records,
	    unsigned int height) {
		debug_printf("buildNewRoot start version %" PRId64 ", %d records\n", version, records.size());

		// While there are multiple child records or there is only one but it is too large to fit in the BTree
		// commit record, build a new root page and update records to be a link to that new page.
		// Root pointer size is limited because the pager commit header is limited to smallestPhysicalBlock in
		// size.
		while (records.size() > 1 ||
		       records.front().getChildPage().size() > (buggify() ? 1 : BTreeCommitHeader::maxRootPointerSize) ||
		       records[0].key != dbBegin.key) {
			CODE_PROBE(records.size() == 1, "Writing a new root because the current root pointer would be too large");
			ASSERT(height < 0xf0);
			self->m_header.height = ++height;
			ASSERT(height < std::numeric_limits<int8_t>::max());
			Standalone<VectorRef<RedwoodRecordRef>> newRecords = co_await writePages(self,
			                                                                         commitYielder,
			                                                                         &dbBegin,
			                                                                         &dbEnd,
			                                                                         records,
			                                                                         height,
			                                                                         version,
			                                                                         BTreeNodeLinkRef(),
			                                                                         invalidLogicalPageID);
			debug_printf("Wrote a new root level at version %" PRId64 " height %d size %d pages\n",
			             version,
			             height,
			             newRecords.size());
			records = newRecords;
		}

		co_return records;
	}

	static void recordPageRead(const Reference<const ArenaPage>& page, int pageReadExt) {
		const BTreePage* btPage = (const BTreePage*)page->data();
		auto& metrics = g_redwoodMetrics.level(btPage->height).metrics;
		metrics.pageRead += 1;
		metrics.pageReadExt += pageReadExt;
	}

	static Future<Reference<const ArenaPage>> finishReadPage(Future<Reference<const ArenaPage>> pageFuture,
	                                                         BTreeNodeLink id,
	                                                         Version snapshotVersion) {
		Reference<const ArenaPage> page = co_await pageFuture;
		debug_printf("readPage() op=readComplete %s @%" PRId64 " \n", toString(id).c_str(), snapshotVersion);
		recordPageRead(page, id.size() - 1);
		co_return page;
	}

	static Future<Reference<const ArenaPage>> readPage(VersionedBTree* self,
	                                                   PagerEventReasons reason,
	                                                   unsigned int level,
	                                                   IPagerSnapshot* snapshot,
	                                                   BTreeNodeLinkRef id,
	                                                   int priority,
	                                                   bool forLazyClear,
	                                                   bool cacheable) {

		debug_printf("readPage() op=read%s %s @%" PRId64 "\n",
		             forLazyClear ? "ForDeferredClear" : "",
		             toString(id).c_str(),
		             snapshot->getVersion());

		Future<Reference<const ArenaPage>> pageFuture;
		if (id.size() == 1) {
			pageFuture = snapshot->getPhysicalPage(reason, level, id.front(), priority, cacheable, false);
		} else {
			ASSERT(!id.empty());
			pageFuture = snapshot->getMultiPhysicalPage(reason, level, id, priority, cacheable, false);
		}

		if (pageFuture.isReady()) {
			if (!pageFuture.isError()) {
				debug_printf(
				    "readPage() op=readComplete %s @%" PRId64 " \n", toString(id).c_str(), snapshot->getVersion());
				recordPageRead(pageFuture.get(), id.size() - 1);
			}
			return pageFuture;
		}

		return finishReadPage(std::move(pageFuture), id, snapshot->getVersion());
	}

	// Get cursor into a BTree node, creating decode cache from boundaries if needed
	inline BTreePage::BinaryTree::Cursor getCursor(const ArenaPage* page,
	                                               const RedwoodRecordRef& lowerBound,
	                                               const RedwoodRecordRef& upperBound) {

		Reference<BTreePage::BinaryTree::DecodeCache> cache;

		if (page->extra.valid()) {
			cache = page->extra.getReference<BTreePage::BinaryTree::DecodeCache>();
		} else {
			cache = makeReference<BTreePage::BinaryTree::DecodeCache>(lowerBound, upperBound, m_pDecodeCacheMemory);

			debug_printf("Created DecodeCache for ptr=%p lower=%s upper=%s %s\n",
			             page->data(),
			             lowerBound.toString(false).c_str(),
			             upperBound.toString(false).c_str(),
			             ((BTreePage*)page->data())
			                 ->toString("cursor",
			                            lowerBound.value.present() ? lowerBound.getChildPage() : BTreeNodeLinkRef(),
			                            -1,
			                            lowerBound,
			                            upperBound)
			                 .c_str());

			// Store decode cache into page based on height
			if (((BTreePage*)page->data())->height >= SERVER_KNOBS->REDWOOD_DECODECACHE_REUSE_MIN_HEIGHT) {
				page->extra = cache;
			}
		}

		return BTreePage::BinaryTree::Cursor(cache, ((BTreePage*)page->mutateData())->tree());
	}

	// Get cursor into a BTree node from a child link
	inline BTreePage::BinaryTree::Cursor getCursor(const ArenaPage* page, const BTreePage::BinaryTree::Cursor& link) {
		if (!page->extra.valid()) {
			return getCursor(page, link.get(), link.next().getOrUpperBound());
		}

		return BTreePage::BinaryTree::Cursor(page->extra.getReference<BTreePage::BinaryTree::DecodeCache>(),
		                                     ((BTreePage*)page->mutateData())->tree());
	}

	static void preLoadPage(IPagerSnapshot* snapshot, BTreeNodeLinkRef pageIDs, int priority) {
		g_redwoodMetrics.metric.btreeLeafPreload += 1;
		g_redwoodMetrics.metric.btreeLeafPreloadExt += (pageIDs.size() - 1);
		if (pageIDs.size() == 1) {
			snapshot->getPhysicalPage(
			    PagerEventReasons::RangePrefetch, nonBtreeLevel, pageIDs.front(), priority, true, true);
		} else {
			snapshot->getMultiPhysicalPage(
			    PagerEventReasons::RangePrefetch, nonBtreeLevel, pageIDs, priority, true, true);
		}
	}

	void freeBTreePage(int height, BTreeNodeLinkRef btPageID, Version v) {
		// Free individual pages at v
		for (LogicalPageID id : btPageID) {
			m_pager->freePage(id, v);
		}

		// Stop tracking child updates for deleted internal nodes
		if (height > 1 && !btPageID.empty()) {
			childUpdateTracker.erase(btPageID.front());
		}
	}

	// Write new version of pageID at version v using page as its data.
	// If oldID size is 1, attempts to keep logical page ID via an atomic page update.
	// Returns resulting BTreePageID which might be the same as the input
	// updateBTreePage is only called from commitSubTree function so write reason is always btree commit
	static Future<BTreeNodeLinkRef> updateBTreePage(VersionedBTree* self,
	                                                BTreeNodeLinkRef oldID,
	                                                LogicalPageID parentID,
	                                                Arena* arena,
	                                                Reference<ArenaPage> page,
	                                                Version writeVersion) {
		BTreeNodeLinkRef newID;
		newID.resize(*arena, oldID.size());

		if (REDWOOD_DEBUG) {
			const BTreePage* btPage = (const BTreePage*)page->mutateData();
			auto* cache = page->extra.getPtr<BTreePage::BinaryTree::DecodeCache>();

			debug_printf_always(
			    "updateBTreePage(%s, %s) start, page:\n%s\n",
			    ::toString(oldID).c_str(),
			    ::toString(writeVersion).c_str(),
			    cache == nullptr
			        ? "<noDecodeCache>"
			        : btPage->toString("updateBTreePage", oldID, writeVersion, cache->lowerBound, cache->upperBound)
			              .c_str());
		}

		auto height = (unsigned int)((const BTreePage*)page->data())->height;
		ASSERT(height < 0xf0);
		if (oldID.size() == 1) {
			page->setLogicalPageInfo(oldID.front(), parentID);
			LogicalPageID id = co_await self->m_pager->atomicUpdatePage(
			    PagerEventReasons::Commit, height, oldID.front(), page, writeVersion);
			newID.front() = id;
			co_return newID;
		}

		int i = 0;
		for (i = 0; i < oldID.size(); ++i) {
			LogicalPageID id = co_await self->m_pager->newPageID();
			newID[i] = id;
		}
		debug_printf("updateBTreePage(%s, %s): newPages %s",
		             ::toString(oldID).c_str(),
		             ::toString(writeVersion).c_str(),
		             toString(newID).c_str());

		// Newly allocated page so logical id = physical id
		page->setLogicalPageInfo(newID.front(), parentID);
		self->m_pager->updatePage(PagerEventReasons::Commit, height, newID, page);

		if (self->m_pBoundaryVerifier != nullptr) {
			self->m_pBoundaryVerifier->updatePageId(writeVersion, oldID.front(), newID.front());
		}

		self->freeBTreePage(height, oldID, writeVersion);
		co_return newID;
	}

	// Copy page to a new page which shares the same DecodeCache with the old page
	static Reference<ArenaPage> clonePageForUpdate(Reference<const ArenaPage> page) {
		Reference<ArenaPage> newPage = page->clone();

		if (page->extra.valid()) {
			newPage->extra = page->extra.getReference<BTreePage::BinaryTree::DecodeCache>();
		}

		debug_printf("cloneForUpdate(%p -> %p  size=%d\n", page->data(), newPage->data(), page->dataSize());
		return newPage;
	}

	// Each call to commitSubtree() will pass most of its arguments via a this structure because the caller
	// will need access to these parameters after commitSubtree() is done.
	struct InternalPageSliceUpdate : public FastAllocated<InternalPageSliceUpdate> {
		// The logical range for the subtree's contents.  Due to subtree clears, these boundaries may not match
		// the lower/upper bounds needed to decode the page.
		// Subtree clears can cause the boundaries for decoding the page to be more restrictive than the subtree's
		// logical boundaries.  When a subtree is fully cleared, the link to it is replaced with a null link, but
		// the key boundary remains in tact to support decoding of the previous subtree.
		RedwoodRecordRef subtreeLowerBound;
		RedwoodRecordRef subtreeUpperBound;

		// The lower/upper bound for decoding the root of the subtree
		RedwoodRecordRef decodeLowerBound;
		RedwoodRecordRef decodeUpperBound;

		// Returns true of BTree logical boundaries and DeltaTree decoding boundaries are the same.
		bool boundariesNormal() const {
			// Often these strings will refer to the same memory so same() is used as a faster way of determining
			// equality in thec common case, but if it does not match a string comparison is needed as they can
			// still be the same.  This can happen for the first remaining subtree of an internal page
			// after all prior subtree(s) were cleared.
			return (
			    (decodeUpperBound.key.same(subtreeUpperBound.key) || decodeUpperBound.key == subtreeUpperBound.key) &&
			    (decodeLowerBound.key.same(subtreeLowerBound.key) || decodeLowerBound.key == subtreeLowerBound.key));
		}

		// The record range of the subtree slice is cBegin to cEnd
		// cBegin.get().getChildPage() is guaranteed to be valid
		// cEnd can be
		//   - the next record which also has a child page
		//   - the next-next record which has a child page because the next record does not and
		//     only existed to provide the correct upper bound for decoding cBegin's child page
		//   - a later record with a valid child page, because this slice represents a range of
		//     multiple subtrees that are either all unchanged or all cleared.
		//   - invalid, because cBegin is the last child entry in the page or because the range
		//     being cleared or unchanged extends to the end of the page's entries
		BTreePage::BinaryTree::Cursor cBegin;
		BTreePage::BinaryTree::Cursor cEnd;

		// The prefix length common to the entire logical subtree.  Might be shorter than the length common to all
		// actual items in the page.
		int skipLen;

		// Members below this point are "output" members, set by function calls from commitSubtree() once it decides
		// what is happening with this slice of the tree.

		// If true, present, the contents of newLinks should replace [cBegin, cEnd)
		bool childrenChanged;
		Standalone<VectorRef<RedwoodRecordRef>> newLinks;

		// The upper boundary expected, if any, by the last child in either [cBegin, cEnd) or newLinks
		// If the last record in the range has a null link then this will be null.
		Optional<RedwoodRecordRef> expectedUpperBound;

		bool inPlaceUpdate;

		// CommitSubtree will call one of the following three functions based on its exit path

		// Subtree was cleared.
		void cleared() {
			inPlaceUpdate = false;
			childrenChanged = true;
			expectedUpperBound.reset();
		}

		// Page was updated in-place through edits and written to maybeNewID
		void updatedInPlace(BTreeNodeLinkRef maybeNewID, BTreePage* btPage, int capacity) {
			inPlaceUpdate = true;

			auto& metrics = g_redwoodMetrics.level(btPage->height);
			metrics.metrics.pageModify += 1;
			metrics.metrics.pageModifyExt += (maybeNewID.size() - 1);

			metrics.modifyFillPctSketch->samplePercentage((double)btPage->size() / capacity);
			metrics.modifyStoredPctSketch->samplePercentage((double)btPage->kvBytes / capacity);
			metrics.modifyItemCountSketch->sampleRecordCounter(btPage->tree()->numItems);

			g_redwoodMetrics.kvSizeWritten->sample(btPage->kvBytes);

			// The boundaries can't have changed, but the child page link may have.
			if (maybeNewID != decodeLowerBound.getChildPage()) {
				// Add page's decode lower bound to newLinks set without its child page, initially
				newLinks.push_back_deep(newLinks.arena(), decodeLowerBound.withoutValue());

				// Set the child page ID, which has already been allocated in result.arena()
				newLinks.back().setChildPage(maybeNewID);
				childrenChanged = true;
				expectedUpperBound = decodeUpperBound;
			} else {
				childrenChanged = false;
			}

			// Expected upper bound remains unchanged.
		}

		// writePages() was used to build 1 or more replacement pages.
		void rebuilt(Standalone<VectorRef<RedwoodRecordRef>> newRecords) {
			inPlaceUpdate = false;
			newLinks = newRecords;
			childrenChanged = true;

			// If the replacement records ended on a non-null child page, then the expect upper bound is
			// the subtree upper bound since that is what would have been used for the page(s) rebuild,
			// otherwise it is null.
			expectedUpperBound = newLinks.back().value.present() ? subtreeUpperBound : Optional<RedwoodRecordRef>();
		}

		// Get the first record for this range AFTER applying whatever changes were made
		const RedwoodRecordRef* getFirstBoundary() const {
			if (childrenChanged) {
				if (newLinks.empty()) {
					return nullptr;
				}
				return &newLinks.front();
			}
			return &decodeLowerBound;
		}

		std::string toString() const {
			std::string s;
			s += format("SubtreeSlice: addr=%p skipLen=%d subtreeCleared=%d childrenChanged=%d inPlaceUpdate=%d\n",
			            this,
			            skipLen,
			            childrenChanged && newLinks.empty(),
			            childrenChanged,
			            inPlaceUpdate);
			s += format("SubtreeLower: %s\n", subtreeLowerBound.toString(false).c_str());
			s += format(" DecodeLower: %s\n", decodeLowerBound.toString(false).c_str());
			s += format(" DecodeUpper: %s\n", decodeUpperBound.toString(false).c_str());
			s += format("SubtreeUpper: %s\n", subtreeUpperBound.toString(false).c_str());
			s += format("expectedUpperBound: %s\n",
			            expectedUpperBound.present() ? expectedUpperBound.get().toString(false).c_str() : "(null)");
			s += format("newLinks:\n");
			for (int i = 0; i < newLinks.size(); ++i) {
				s += format("  %i: %s\n", i, newLinks[i].toString(false).c_str());
			}
			s.resize(s.size() - 1);
			return s;
		}
	};

	struct InternalPageModifier {
		InternalPageModifier() = default;
		InternalPageModifier(Reference<const ArenaPage> p,
		                     bool alreadyCloned,
		                     bool updating,
		                     ParentInfo* parentInfo,
		                     int maxHeightAllowed)
		  : updating(updating), page(p), clonedPage(alreadyCloned), changesMade(false), parentInfo(parentInfo),
		    maxHeightAllowed(maxHeightAllowed) {}

		// Whether updating the existing page is allowed
		bool updating;
		Reference<const ArenaPage> page;

		// Whether or not page has been cloned for update
		bool clonedPage;

		Standalone<VectorRef<RedwoodRecordRef>> rebuild;

		// Whether there are any changes to the page, either made in place or staged in rebuild
		bool changesMade;
		ParentInfo* parentInfo;

		int maxHeightAllowed;

		BTreePage* btPage() const { return (BTreePage*)page->mutateData(); }

		bool empty() const {
			if (updating) {
				return btPage()->tree()->numItems == 0;
			} else {
				return rebuild.empty();
			}
		}

		void cloneForUpdate() {
			if (!clonedPage) {
				page = clonePageForUpdate(page);
				clonedPage = true;
			}
		}

		// end is the cursor position of the first record of the unvisited child link range, which
		// is needed if the insert requires switching from update to rebuild mode.
		void insert(BTreePage::BinaryTree::Cursor end, const VectorRef<RedwoodRecordRef>& recs) {
			int i = 0;
			if (updating) {
				cloneForUpdate();
				// Update must be done in the new tree, not the original tree where the end cursor will be from
				end.switchTree(btPage()->tree());

				// TODO: insert recs in a random order to avoid new subtree being entirely right child links
				while (i != recs.size()) {
					const RedwoodRecordRef& rec = recs[i];
					debug_printf("internal page (updating) insert: %s\n", rec.toString(false).c_str());

					bool canInsert = end.insert(rec, 0, maxHeightAllowed);

					if (!canInsert) {
						debug_printf("internal page: failed to insert %s, switching to rebuild\n",
						             rec.toString(false).c_str());

						// Update failed, so populate rebuild vector with everything up to but not including end, which
						// may include items from recs that were already added.
						auto c = end;
						if (c.moveFirst()) {
							rebuild.reserve(rebuild.arena(), c.tree->numItems);
							while (c != end) {
								debug_printf("  internal page rebuild: add %s\n", c.get().toString(false).c_str());
								rebuild.push_back(rebuild.arena(), c.get());
								c.moveNext();
							}
						}
						updating = false;
						break;
					}
					btPage()->kvBytes += rec.kvBytes();
					++i;
				}
			}

			// Not updating existing page so just add recs to rebuild vector
			if (!updating) {
				rebuild.reserve(rebuild.arena(), rebuild.size() + recs.size());
				while (i != recs.size()) {
					const RedwoodRecordRef& rec = recs[i];
					debug_printf("internal page (rebuilding) insert: %s\n", rec.toString(false).c_str());
					rebuild.push_back(rebuild.arena(), rec);
					++i;
				}
			}
		}

		void keep(BTreePage::BinaryTree::Cursor begin, BTreePage::BinaryTree::Cursor end) {
			if (!updating) {
				while (begin != end) {
					debug_printf("internal page (rebuilding) keeping: %s\n", begin.get().toString(false).c_str());
					rebuild.push_back(rebuild.arena(), begin.get());
					begin.moveNext();
				}
			} else if (REDWOOD_DEBUG) {
				while (begin != end) {
					debug_printf("internal page (updating) keeping: %s\n", begin.get().toString(false).c_str());
					begin.moveNext();
				}
			}
		}

		// This must be called for each of the InternalPageSliceUpdates in sorted order.
		void applyUpdate(InternalPageSliceUpdate& u, const RedwoodRecordRef* nextBoundary) {
			debug_printf("applyUpdate nextBoundary=(%p) %s\n",
			             nextBoundary,
			             (nextBoundary != nullptr) ? nextBoundary->toString(false).c_str() : "");
			debug_print(addPrefix("applyUpdate", u.toString()));

			// If the children changed, replace [cBegin, cEnd) with newLinks
			if (u.childrenChanged) {
				cloneForUpdate();
				if (updating) {
					auto c = u.cBegin;
					// must point c to the tree to erase from
					c.switchTree(btPage()->tree());

					while (c != u.cEnd) {
						debug_printf("applyUpdate (updating) erasing: %s\n", c.get().toString(false).c_str());
						btPage()->kvBytes -= c.get().kvBytes();
						c.erase();
					}

					// [cBegin, cEnd) is now erased, and cBegin is invalid, so cEnd represents the end
					// of the range that comes before any part of newLinks that can't be added if there
					// is not enough space.
					insert(u.cEnd, u.newLinks);
				} else {
					// Already in rebuild mode so the cursor parameter is meaningless
					insert({}, u.newLinks);
				}

				// cBegin has been erased so interacting from the first entry forward will never see cBegin to use as an
				// endpoint.
				changesMade = true;
			} else {

				// If this was an in-place update, where the child page IDs do not change, notify the
				// parentInfo that those pages have been updated so it can possibly eliminate their
				// second writes later.
				if (u.inPlaceUpdate) {
					for (auto id : u.decodeLowerBound.getChildPage()) {
						parentInfo->pageUpdated(id);
					}
				}

				keep(u.cBegin, u.cEnd);
			}

			// If there is an expected upper boundary for the next range start after u
			if (u.expectedUpperBound.present()) {
				// Then if it does not match the next boundary then insert a dummy record
				if (nextBoundary == nullptr || (nextBoundary != &u.expectedUpperBound.get() &&
				                                !nextBoundary->sameExceptValue(u.expectedUpperBound.get()))) {
					RedwoodRecordRef rec = u.expectedUpperBound.get().withoutValue();
					debug_printf("applyUpdate adding dummy record %s\n", rec.toString(false).c_str());

					cloneForUpdate();
					insert(u.cEnd, { &rec, 1 });
					changesMade = true;
				}
			}
		}
	};

	static Future<Void> commitSubtree(
	    VersionedBTree* self,
	    CommitBatch* batch,
	    BTreeNodeLinkRef rootID,
	    LogicalPageID parentID,
	    unsigned int height,
	    MutationBuffer::const_iterator mBegin, // greatest mutation boundary <= subtreeLowerBound->key
	    MutationBuffer::const_iterator mEnd, // least boundary >= subtreeUpperBound->key
	    InternalPageSliceUpdate* update) {

		std::string context;
		if (REDWOOD_DEBUG) {
			context = format("CommitSubtree(root=%s+%d %s): ",
			                 toString(rootID.front()).c_str(),
			                 rootID.size() - 1,
			                 ::toString(batch->writeVersion).c_str());
		}
		debug_printf("%s rootID=%s\n", context.c_str(), toString(rootID).c_str());
		debug_print(addPrefix(context, update->toString()));

		if (REDWOOD_DEBUG) {
			[[maybe_unused]] int c = 0;
			auto i = mBegin;
			while (1) {
				debug_printf("%s Mutation %4d '%s':  %s\n",
				             context.c_str(),
				             c,
				             printable(i.key()).c_str(),
				             i.mutation().toString().c_str());
				if (i == mEnd) {
					break;
				}
				++c;
				++i;
			}
		}

		Reference<const ArenaPage> page = co_await batch->commitYielder.maybeYieldIfReady(
		    readPage(self, PagerEventReasons::Commit, height, batch->snapshot.getPtr(), rootID, height, false, true),
		    batch->commitYielder.pageWeight);

		// If the page exists in the cache, it must be copied before modification.
		// That copy will be referenced by pageCopy, as page must stay in scope in case anything references its
		// memory and it gets evicted from the cache.
		// If the page is not in the cache, then no copy is needed so we will initialize pageCopy to page
		Reference<const ArenaPage> pageCopy;

		BTreePage* btPage = (BTreePage*)page->mutateData();
		if (height != btPage->height) {
			fprintf(stderr, "height [%d] != btPage->height [%d]\n", height, btPage->height);
			ASSERT(false);
		}
		ASSERT(height == btPage->height);
		++g_redwoodMetrics.level(height).metrics.pageCommitStart;

		// TODO:  Decide if it is okay to update if the subtree boundaries are expanded.  It can result in
		// records in a DeltaTree being outside its decode boundary range, which isn't actually invalid
		// though it is awkward to reason about.
		// TryToUpdate indicates insert and erase operations should be tried on the existing page first
		bool tryToUpdate = btPage->tree()->numItems > 0 && update->boundariesNormal();

		debug_printf("%s tryToUpdate=%d\n", context.c_str(), tryToUpdate);
		debug_print(addPrefix(context,
		                      btPage->toString("commitSubtreeStart",
		                                       rootID,
		                                       batch->snapshot->getVersion(),
		                                       update->decodeLowerBound,
		                                       update->decodeUpperBound)));

		BTreePage::BinaryTree::Cursor cursor = update->cBegin.valid() ? self->getCursor(page.getPtr(), update->cBegin)
		                                                              : self->getCursor(page.getPtr(), dbBegin, dbEnd);

		if (self->m_pBoundaryVerifier != nullptr) {
			if (update->cBegin.valid()) {
				ASSERT(self->m_pBoundaryVerifier->verify(rootID.front(),
				                                         batch->snapshot->getVersion(),
				                                         update->cBegin.get().key,
				                                         update->cBegin.next().getOrUpperBound().key,
				                                         cursor));
			}
		}

		int maxHeightAllowed = btPage->tree()->initialHeight + SERVER_KNOBS->REDWOOD_NODE_MAX_UNBALANCE;

		// Leaf Page
		if (btPage->isLeaf()) {
			// When true, we are modifying the existing DeltaTree
			// When false, we are accumulating retained and added records in merged vector to build pages from them.
			bool updatingDeltaTree = tryToUpdate;
			bool changesMade = false;

			// Copy page for modification if not already copied
			auto copyForUpdate = [&]() {
				if (!pageCopy.isValid()) {
					pageCopy = clonePageForUpdate(page);
					btPage = (BTreePage*)pageCopy->mutateData();
					cursor.switchTree(btPage->tree());
				}
			};

			Standalone<VectorRef<RedwoodRecordRef>> merged;

			// The first mutation buffer boundary has a key <= the first key in the page.

			cursor.moveFirst();
			debug_printf("%s Leaf page, applying changes.\n", context.c_str());

			// Now, process each mutation range and merge changes with existing data.
			bool firstMutationBoundary = true;

			while (mBegin != mEnd) {
				// Apply the change to the mutation buffer start boundary key only if
				//   - there actually is a change (clear or set to new value)
				//   - either this is not the first boundary or it is but its key matches our lower bound key
				bool applyBoundaryChange = mBegin.mutation().boundaryChanged &&
				                           (!firstMutationBoundary || mBegin.key() == update->subtreeLowerBound.key);
				bool boundaryExists = cursor.valid() && cursor.get().key == mBegin.key();

				debug_printf("%s New mutation boundary: '%s': %s  applyBoundaryChange=%d  boundaryExists=%d "
				             "updatingDeltaTree=%d\n",
				             context.c_str(),
				             printable(mBegin.key()).c_str(),
				             mBegin.mutation().toString().c_str(),
				             applyBoundaryChange,
				             boundaryExists,
				             updatingDeltaTree);

				firstMutationBoundary = false;

				if (applyBoundaryChange) {
					// If the boundary is being set to a value, the new KV record will be inserted
					bool shouldInsertBoundary = mBegin.mutation().boundarySet();

					// Optimization:  In-place value update of new same-sized value
					// If the boundary exists in the page and we're in update mode and the boundary is being set to a
					// new value of the same length as the old value then just update the value bytes.
					if (boundaryExists && updatingDeltaTree && shouldInsertBoundary &&
					    mBegin.mutation().boundaryValue.get().size() == cursor.get().value.get().size()) {
						changesMade = true;
						shouldInsertBoundary = false;

						debug_printf("%s In-place value update for %s [existing, boundary start]\n",
						             context.c_str(),
						             cursor.get().toString().c_str());

						copyForUpdate();
						memcpy((uint8_t*)cursor.get().value.get().begin(),
						       mBegin.mutation().boundaryValue.get().begin(),
						       cursor.get().value.get().size());
						cursor.moveNext();
					} else if (boundaryExists) {
						// An in place update can't be done, so if the boundary exists then erase or skip the record
						changesMade = true;

						// If updating, erase from the page, otherwise do not add to the output set
						if (updatingDeltaTree) {
							debug_printf("%s Erasing %s [existing, boundary start]\n",
							             context.c_str(),
							             cursor.get().toString().c_str());

							copyForUpdate();
							btPage->kvBytes -= cursor.get().kvBytes();
							cursor.erase();
						} else {
							debug_printf("%s Skipped %s [existing, boundary start]\n",
							             context.c_str(),
							             cursor.get().toString().c_str());
							cursor.moveNext();
						}
					}

					// If the boundary value is being set and we must insert it, add it to the page or the output set
					if (shouldInsertBoundary) {
						RedwoodRecordRef rec(mBegin.key(), mBegin.mutation().boundaryValue.get());
						changesMade = true;

						// If updating, first try to add the record to the page
						if (updatingDeltaTree) {
							copyForUpdate();
							bool canInsert = cursor.insert(rec, update->skipLen, maxHeightAllowed);
							if (canInsert) {
								btPage->kvBytes += rec.kvBytes();
								debug_printf("%s Inserted %s [mutation, boundary start]\n",
								             context.c_str(),
								             rec.toString().c_str());
							} else {
								debug_printf("%s Insert failed for %s [mutation, boundary start]\n",
								             context.c_str(),
								             rec.toString().c_str());

								// Since the insert failed we must switch to a linear merge of existing data and
								// mutations, accumulating the new record set in the merge vector and build new pages
								// from it. First, we must populate the merged vector with all the records up to but not
								// including the current mutation boundary key.
								auto c = cursor;
								c.moveFirst();
								while (c != cursor) {
									debug_printf(
									    "%s catch-up adding %s\n", context.c_str(), c.get().toString().c_str());
									merged.push_back(merged.arena(), c.get());
									c.moveNext();
								}
								updatingDeltaTree = false;
							}
						}

						// If not updating, possibly due to insert failure above, then add record to the output set
						if (!updatingDeltaTree) {
							merged.push_back(merged.arena(), rec);
							debug_printf(
							    "%s Added %s [mutation, boundary start]\n", context.c_str(), rec.toString().c_str());
						}
					}
				} else if (boundaryExists) {
					// If the boundary exists in the page but there is no pending change,
					// then if updating move past it, otherwise add it to the output set.
					if (updatingDeltaTree) {
						cursor.moveNext();
					} else {
						merged.push_back(merged.arena(), cursor.get());
						debug_printf("%s Added %s [existing, boundary start]\n",
						             context.c_str(),
						             cursor.get().toString().c_str());
						cursor.moveNext();
					}
				}

				if (batch->commitYielder.shouldYield(batch->commitYielder.recordWeight)) {
					co_await batch->commitYielder.waitCurrentYield();
				}

				// Before advancing the iterator, get whether or not the records in the following range must be removed
				bool remove = mBegin.mutation().clearAfterBoundary;
				// Advance to the next boundary because we need to know the end key for the current range.
				++mBegin;
				if (mBegin == mEnd) {
					update->skipLen = 0;
				}

				debug_printf("%s Mutation range end: '%s'\n", context.c_str(), printable(mBegin.key()).c_str());

				// Now handle the records up through but not including the next mutation boundary key
				RedwoodRecordRef end(mBegin.key());

				// If the records are being removed and we're not doing an in-place update
				// OR if we ARE doing an update but the records are NOT being removed, then just skip them.
				if (remove != updatingDeltaTree) {
					// If not updating, then the records, if any exist, are being removed.  We don't know if there
					// actually are any but we must assume there are.
					if (!updatingDeltaTree) {
						changesMade = true;
					}

					debug_printf("%s Seeking forward to next boundary (remove=%d updating=%d) %s\n",
					             context.c_str(),
					             remove,
					             updatingDeltaTree,
					             mBegin.key().toString().c_str());
					cursor.seekGreaterThanOrEqual(end, update->skipLen);
				} else {
					// Otherwise we must visit the records.  If updating, the visit is to erase them, and if doing a
					// linear merge than the visit is to add them to the output set.
					while (cursor.valid() && cursor.get().compare(end, update->skipLen) < 0) {
						if (updatingDeltaTree) {
							debug_printf("%s Erasing %s [existing, boundary start]\n",
							             context.c_str(),
							             cursor.get().toString().c_str());

							copyForUpdate();
							btPage->kvBytes -= cursor.get().kvBytes();
							cursor.erase();
							changesMade = true;
						} else {
							merged.push_back(merged.arena(), cursor.get());
							debug_printf(
							    "%s Added %s [existing, middle]\n", context.c_str(), merged.back().toString().c_str());
							cursor.moveNext();
						}
					}
				}
			}

			// If there are still more records, they have the same key as the end boundary
			if (cursor.valid()) {
				// If the end boundary is changing, we must remove the remaining records in this page
				bool remove = mEnd.mutation().boundaryChanged;
				if (remove) {
					changesMade = true;
				}

				// If we don't have to remove the records and we are updating, do nothing.
				// If we do have to remove the records and we are not updating, do nothing.
				if (remove != updatingDeltaTree) {
					debug_printf("%s Ignoring remaining records, remove=%d updatingDeltaTree=%d\n",
					             context.c_str(),
					             remove,
					             updatingDeltaTree);
				} else {
					// If updating and the key is changing, we must visit the records to erase them.
					// If not updating and the key is not changing, we must visit the records to add them to the output
					// set.
					while (cursor.valid()) {
						if (updatingDeltaTree) {
							debug_printf(
							    "%s Erasing %s and beyond [existing, matches changed upper mutation boundary]\n",
							    context.c_str(),
							    cursor.get().toString().c_str());

							copyForUpdate();
							btPage->kvBytes -= cursor.get().kvBytes();
							cursor.erase();
						} else {
							merged.push_back(merged.arena(), cursor.get());
							debug_printf(
							    "%s Added %s [existing, tail]\n", context.c_str(), merged.back().toString().c_str());
							cursor.moveNext();
						}
					}
				}
			} else {
				debug_printf("%s No records matching mutation buffer end boundary key\n", context.c_str());
			}

			// No changes were actually made.  This could happen if the only mutations are clear ranges which do not
			// match any records.
			if (!changesMade) {
				debug_printf("%s No changes were made during mutation merge, returning slice:\n", context.c_str());
				debug_print(addPrefix(context, update->toString()));
				co_return;
			} else {
				debug_printf("%s Changes were made, writing, but subtree may still be unchanged from parent's "
				             "perspective.\n",
				             context.c_str());
			}

			if (updatingDeltaTree) {
				// If the tree is now empty, delete the page
				if (cursor.tree->numItems == 0) {
					update->cleared();
					self->freeBTreePage(height, rootID, batch->writeVersion);
					debug_printf("%s Page updates cleared all entries, returning slice:\n", context.c_str());
					debug_print(addPrefix(context, update->toString()));
				} else {
					// Otherwise update it.
					BTreeNodeLinkRef newID = co_await batch->commitYielder.maybeYieldIfReady(
					    self->updateBTreePage(self,
					                          rootID,
					                          parentID,
					                          &update->newLinks.arena(),
					                          pageCopy.castTo<ArenaPage>(),
					                          batch->writeVersion),
					    batch->commitYielder.pageWeight);

					debug_printf("%s Leaf node updated in-place at version %s, new contents:\n",
					             context.c_str(),
					             toString(batch->writeVersion).c_str());
					debug_print(addPrefix(context,
					                      btPage->toString("updateLeafNode",
					                                       newID,
					                                       batch->snapshot->getVersion(),
					                                       update->decodeLowerBound,
					                                       update->decodeUpperBound)));

					update->updatedInPlace(newID, btPage, newID.size() * self->m_blockSize);
					debug_printf("%s Leaf node updated in-place, returning slice:\n", context.c_str());
					debug_print(addPrefix(context, update->toString()));
				}
				co_return;
			}

			// If everything in the page was deleted then this page should be deleted as of the new version
			if (merged.empty()) {
				update->cleared();
				self->freeBTreePage(height, rootID, batch->writeVersion);

				debug_printf("%s All leaf page contents were cleared, returning slice:\n", context.c_str());
				debug_print(addPrefix(context, update->toString()));
				co_return;
			}

			// Rebuild new page(s).
			Standalone<VectorRef<RedwoodRecordRef>> entries = co_await writePages(self,
			                                                                      &batch->commitYielder,
			                                                                      &update->subtreeLowerBound,
			                                                                      &update->subtreeUpperBound,
			                                                                      merged,
			                                                                      height,
			                                                                      batch->writeVersion,
			                                                                      rootID,
			                                                                      parentID);

			// Put new links into update and tell update that pages were rebuilt
			update->rebuilt(entries);

			debug_printf("%s Merge complete, returning slice:\n", context.c_str());
			debug_print(addPrefix(context, update->toString()));
			co_return;
		} else {
			// Internal Page
			std::vector<Future<Void>> recursions;
			std::vector<std::unique_ptr<InternalPageSliceUpdate>> slices;

			cursor.moveFirst();

			bool first = true;

			while (cursor.valid()) {
				slices.emplace_back(new InternalPageSliceUpdate());
				InternalPageSliceUpdate& u = *slices.back();

				// At this point we should never be at a null child page entry because the first entry of a page
				// can't be null and this loop will skip over null entries that come after non-null entries.
				ASSERT(cursor.get().value.present());

				// Subtree lower boundary is this page's subtree lower bound or cursor
				u.cBegin = cursor;
				u.decodeLowerBound = cursor.get();
				if (first) {
					u.subtreeLowerBound = update->subtreeLowerBound;
					first = false;
					// mbegin is already the first mutation that could affect this subtree described by update
				} else {
					u.subtreeLowerBound = u.decodeLowerBound;
					mBegin = mEnd;
					// mBegin is either at or greater than subtreeLowerBound->key, which was the subtreeUpperBound->key
					// for the previous subtree slice.  But we need it to be at or *before* subtreeLowerBound->key
					// so if mBegin.key() is not exactly the subtree lower bound key then decrement it.
					if (mBegin.key() != u.subtreeLowerBound.key) {
						--mBegin;
					}
				}

				BTreeNodeLinkRef pageID = cursor.get().getChildPage();
				ASSERT(!pageID.empty());

				// The decode upper bound is always the next key after the child link, or the decode upper bound for
				// this page
				if (cursor.moveNext()) {
					u.decodeUpperBound = cursor.get();
					// If cursor record has a null child page then it exists only to preserve a previous
					// subtree boundary that is now needed for reading the subtree at cBegin.
					if (!cursor.get().value.present()) {
						// If the upper bound is provided by a dummy record in [cBegin, cEnd) then there is no
						// requirement on the next subtree range or the parent page to have a specific upper boundary
						// for decoding the subtree.  The expected upper bound has not yet been set so it can remain
						// empty.
						cursor.moveNext();
						// If there is another record after the null child record, it must have a child page value
						ASSERT(!cursor.valid() || cursor.get().value.present());
					} else {
						u.expectedUpperBound = u.decodeUpperBound;
					}
				} else {
					u.decodeUpperBound = update->decodeUpperBound;
					u.expectedUpperBound = update->decodeUpperBound;
				}
				u.subtreeUpperBound = cursor.valid() ? cursor.get() : update->subtreeUpperBound;
				u.cEnd = cursor;
				u.skipLen = 0; // TODO: set this

				// Find the mutation buffer range that includes all changes to the range described by u
				mEnd = batch->mutations->lower_bound(u.subtreeUpperBound.key);

				// If the mutation range described by mBegin extends to mEnd, then see if the part of that range
				// that overlaps with u's subtree range is being fully cleared or fully unchanged.
				auto next = mBegin;
				++next;
				if (next == mEnd) {
					// Check for uniform clearedness or unchangedness for the range mutation where it overlaps u's
					// subtree
					const KeyRef& mutationBoundaryKey = mBegin.key();
					const RangeMutation& range = mBegin.mutation();
					bool uniform;
					if (range.clearAfterBoundary) {
						// If the mutation range after the boundary key is cleared, then the mutation boundary key must
						// be cleared or must be different than the subtree lower bound key so that it doesn't matter
						uniform = range.boundaryCleared() || mutationBoundaryKey != u.subtreeLowerBound.key;
					} else {
						// If the mutation range after the boundary key is unchanged, then the mutation boundary key
						// must be also unchanged or must be different than the subtree lower bound key so that it
						// doesn't matter
						uniform = !range.boundaryChanged || mutationBoundaryKey != u.subtreeLowerBound.key;
					}

					// If u's subtree is either all cleared or all unchanged
					if (uniform) {
						// We do not need to recurse to this subtree.  Next, let's see if we can embiggen u's range to
						// include sibling subtrees also covered by (mBegin, mEnd) so we can not recurse to those, too.
						// If the cursor is valid, u.subtreeUpperBound is the cursor's position, which is >= mEnd.key().
						// If equal, no range expansion is possible.
						if (cursor.valid() && mEnd.key() != u.subtreeUpperBound.key) {
							// TODO:  If cursor hints are available, use (cursor, 1)
							cursor.seekLessThanOrEqual(mEnd.key(), update->skipLen);

							// If this seek moved us ahead, to something other than cEnd, then update subtree range
							// boundaries
							if (cursor != u.cEnd) {
								// If the cursor is at a record with a null child, back up one step because it is in the
								// middle of the next logical subtree, as null child records are not subtree boundaries.
								ASSERT(cursor.valid());
								if (!cursor.get().value.present()) {
									cursor.movePrev();
								}

								u.cEnd = cursor;
								u.subtreeUpperBound = cursor.get();
								u.skipLen = 0; // TODO: set this

								// The new decode upper bound is either cEnd or the record before it if it has no child
								// link
								auto c = u.cEnd;
								c.movePrev();
								ASSERT(c.valid());
								if (!c.get().value.present()) {
									u.decodeUpperBound = c.get();
									u.expectedUpperBound.reset();
								} else {
									u.decodeUpperBound = u.subtreeUpperBound;
									u.expectedUpperBound = u.subtreeUpperBound;
								}
							}
						}

						// The subtree range is either fully cleared or unchanged.
						if (range.clearAfterBoundary) {
							// Cleared
							u.cleared();
							auto c = u.cBegin;
							while (c != u.cEnd) {
								RedwoodRecordRef rec = c.get();
								if (rec.value.present()) {
									if (height == 2) {
										debug_printf("%s freeing child page in cleared subtree range: %s\n",
										             context.c_str(),
										             ::toString(rec.getChildPage()).c_str());
										self->freeBTreePage(height, rec.getChildPage(), batch->writeVersion);
									} else {
										debug_printf("%s queuing subtree deletion cleared subtree range: %s\n",
										             context.c_str(),
										             ::toString(rec.getChildPage()).c_str());
										self->m_lazyClearQueue.pushBack(LazyClearQueueEntry{
										    (uint8_t)(height - 1), batch->writeVersion, rec.getChildPage() });
									}
								}
								c.moveNext();
							}
						} else {
							// Subtree range unchanged
						}

						debug_printf("%s Not recursing, one mutation range covers this slice:\n", context.c_str());
						debug_print(addPrefix(context, u.toString()));

						// u has already been initialized with the correct result, no recursion needed, so restart the
						// loop.
						continue;
					}
				}

				// If this page has height of 2 then its children are leaf nodes
				debug_printf("%s Recursing for %s\n", context.c_str(), toString(pageID).c_str());
				debug_print(addPrefix(context, u.toString()));

				recursions.push_back(
				    self->commitSubtree(self, batch, pageID, rootID.front(), height - 1, mBegin, mEnd, &u));

				// This callsite doesn't do any work itself, but we need to join any yields that any of our child
				// commitSubtree's started.
				if (batch->commitYielder.shouldYield(0)) {
					CODE_PROBE(true, "Redwood commitSubtree yield between child subtree commits");
					co_await batch->commitYielder.waitCurrentYield();
				}
			}

			debug_printf("%s Recursions from internal page started. pageSize=%d level=%d children=%d slices=%zu "
			             "recursions=%zu\n",
			             context.c_str(),
			             btPage->size(),
			             btPage->height,
			             btPage->tree()->numItems,
			             slices.size(),
			             recursions.size());

			co_await waitForAll(recursions);
			debug_printf("%s Recursions done, processing slice updates.\n", context.c_str());

			// ParentInfo could be invalid after a wait and must be re-initialized.
			// All uses below occur before waits so no reinitialization is done.
			ParentInfo* parentInfo = &self->childUpdateTracker[rootID.front()];

			// InternalPageModifier takes the results of the recursive commitSubtree() calls in order
			// and makes changes to page as needed, copying as needed, and generating an array from
			// which to build new page(s) if modification is not possible or not allowed.
			// If pageCopy is already set it was initialized to page above so the modifier doesn't need
			// to copy it
			InternalPageModifier modifier(page, pageCopy.isValid(), tryToUpdate, parentInfo, maxHeightAllowed);

			// Apply the possible changes for each subtree range recursed to, except the last one.
			// For each range, the expected next record, if any, is checked against the first boundary
			// of the next range, if any.
			for (int i = 0, iEnd = slices.size() - 1; i < iEnd; ++i) {
				modifier.applyUpdate(*slices[i], slices[i + 1]->getFirstBoundary());
			}

			// The expected next record for the final range is checked against one of the upper boundaries passed to
			// this commitSubtree() instance.  If changes have already been made, then the subtree upper boundary is
			// passed, so in the event a different upper boundary is needed it will be added to the already-modified
			// page.  Otherwise, the decode boundary is used which will prevent this page from being modified for the
			// sole purpose of adding a dummy upper bound record.
			debug_printf("%s Applying final child range update. changesMade=%d\nSubtree Root Update:\n",
			             context.c_str(),
			             modifier.changesMade);
			debug_print(addPrefix(context, update->toString()));

			// TODO(yiwu): check whether we can pass decodeUpperBound as nextBoundary when the last slice
			// have childenChanged=true.
			modifier.applyUpdate(*slices.back(),
			                     modifier.changesMade || slices.back()->childrenChanged ? &update->subtreeUpperBound
			                                                                            : &update->decodeUpperBound);

			bool detachChildren = (parentInfo->count > 2);
			bool forceUpdate = false;

			// If no changes were made, but we should rewrite it to point directly to remapped child pages
			if (!modifier.changesMade && detachChildren) {
				debug_printf(
				    "%s Internal page forced rewrite because at least %d children have been updated in-place.\n",
				    context.c_str(),
				    parentInfo->count);

				forceUpdate = true;
				modifier.updating = true;

				// Make sure the modifier cloned the page so we can update the child links in-place below.
				modifier.cloneForUpdate();
				++g_redwoodMetrics.level(height).metrics.forceUpdate;
			}

			// If the modifier cloned the page for updating, then update our local pageCopy, btPage, and cursor
			if (modifier.clonedPage) {
				pageCopy = modifier.page;
				btPage = modifier.btPage();
				cursor.switchTree(btPage->tree());
			}

			// If page contents have changed
			if (modifier.changesMade || forceUpdate) {
				if (modifier.empty()) {
					update->cleared();
					debug_printf(
					    "%s All internal page children were deleted so deleting this page too.  Returning slice:\n",
					    context.c_str());
					debug_print(addPrefix(context, update->toString()));

					self->freeBTreePage(height, rootID, batch->writeVersion);
				} else {
					if (modifier.updating) {
						// Page was updated in place (or being forced to be updated in place to update child page ids)
						debug_printf(
						    "%s Internal page modified in-place tryToUpdate=%d forceUpdate=%d detachChildren=%d\n",
						    context.c_str(),
						    tryToUpdate,
						    forceUpdate,
						    detachChildren);

						if (detachChildren) {
							int detached = 0;
							cursor.moveFirst();
							auto& stats = g_redwoodMetrics.level(height);
							while (cursor.valid()) {
								if (cursor.get().value.present()) {
									BTreeNodeLinkRef child = cursor.get().getChildPage();
									// Nodes larger than 1 page are never remapped.
									if (child.size() == 1) {
										LogicalPageID& p = child.front();
										if (parentInfo->maybeUpdated(p)) {
											PhysicalPageID newID =
											    self->m_pager->detachRemappedPage(p, batch->writeVersion);
											if (newID != invalidPhysicalPageID) {
												debug_printf("%s Detach updated %u -> %u\n", context.c_str(), p, newID);
												if (self->m_pBoundaryVerifier != nullptr) {
													self->m_pBoundaryVerifier->updatePageId(
													    batch->writeVersion, p, newID);
												}
												p = newID;
												++stats.metrics.detachChild;
												++detached;
											}
										}
									}
								}
								cursor.moveNext();
							}
							parentInfo->clear();
							if (forceUpdate && detached == 0) {
								debug_printf("%s No children detached during forced update, returning slice:\n",
								             context.c_str());
								debug_print(addPrefix(context, update->toString()));

								co_return;
							}
						}

						BTreeNodeLinkRef newID = co_await batch->commitYielder.maybeYieldIfReady(
						    self->updateBTreePage(self,
						                          rootID,
						                          parentID,
						                          &update->newLinks.arena(),
						                          pageCopy.castTo<ArenaPage>(),
						                          batch->writeVersion),
						    batch->commitYielder.pageWeight);
						debug_printf(
						    "%s commitSubtree(): Internal node updated in-place at version %s, new contents:\n",
						    context.c_str(),
						    toString(batch->writeVersion).c_str());
						debug_print(addPrefix(context,
						                      btPage->toString("updateInternalNode",
						                                       newID,
						                                       batch->snapshot->getVersion(),
						                                       update->decodeLowerBound,
						                                       update->decodeUpperBound)));

						update->updatedInPlace(newID, btPage, newID.size() * self->m_blockSize);
						debug_printf("%s Internal node updated in-place, returning slice:\n", context.c_str());
						debug_print(addPrefix(context, update->toString()));
					} else {
						// Page was rebuilt, possibly split.
						debug_printf("%s Internal page could not be modified, rebuilding replacement(s).\n",
						             context.c_str());

						if (detachChildren) {
							auto& stats = g_redwoodMetrics.level(height);
							for (auto& rec : modifier.rebuild) {
								if (rec.value.present()) {
									BTreeNodeLinkRef oldPages = rec.getChildPage();

									// Nodes larger than 1 page are never remapped.
									if (oldPages.size() == 1) {
										LogicalPageID p = oldPages.front();
										if (parentInfo->maybeUpdated(p)) {
											PhysicalPageID newID =
											    self->m_pager->detachRemappedPage(p, batch->writeVersion);
											if (newID != invalidPhysicalPageID) {
												// Records in the rebuild vector reference original page memory so make
												// a new child link in the rebuild arena
												BTreeNodeLinkRef newPages = BTreeNodeLinkRef(
												    modifier.rebuild.arena(), BTreeNodeLinkRef(&newID, 1));
												rec.setChildPage(newPages);
												debug_printf("%s Detach updated %u -> %u\n", context.c_str(), p, newID);
												if (self->m_pBoundaryVerifier != nullptr) {
													self->m_pBoundaryVerifier->updatePageId(
													    batch->writeVersion, p, newID);
												}
												++stats.metrics.detachChild;
											}
										}
									}
								}
							}
							parentInfo->clear();
						}
						Standalone<VectorRef<RedwoodRecordRef>> newChildEntries =
						    co_await writePages(self,
						                        &batch->commitYielder,
						                        &update->subtreeLowerBound,
						                        &update->subtreeUpperBound,
						                        modifier.rebuild,
						                        height,
						                        batch->writeVersion,
						                        rootID,
						                        parentID);
						update->rebuilt(newChildEntries);

						debug_printf("%s Internal page rebuilt, returning slice:\n", context.c_str());
						debug_print(addPrefix(context, update->toString()));
					}
				}
			} else {
				debug_printf("%s Page has no changes, returning slice:\n", context.c_str());
				debug_print(addPrefix(context, update->toString()));
			}
		}
	}

	static Future<Void> commit_impl(VersionedBTree* self,
	                                Version writeVersion,
	                                Future<Void> previousCommit,
	                                NoThrowOnCancel = {}) {
		// Take ownership of the current mutation buffer and make a new one
		struct CommitImplState {
			CommitBatch batch;
			BTreeNodeLink rootNodeLink;
			InternalPageSliceUpdate all;
			RedwoodRecordRef rootLink;
		};
		auto commitState = std::make_shared<CommitImplState>();

		commitState->batch.mutations = std::move(self->m_pBuffer);
		self->m_pBuffer.reset(new MutationBuffer());
		commitState->batch.mutationCount = self->m_mutationCount;
		self->m_mutationCount = 0;

		commitState->batch.writeVersion = writeVersion;
		commitState->batch.newOldestVersion = self->m_newOldestVersion;

		// Wait for the latest commit to be finished.
		co_await previousCommit;

		// If the write version has not advanced then there can be no changes pending.
		// If there are no changes, then the commit is a no-op.
		if (writeVersion == self->m_pager->getLastCommittedVersion()) {
			ASSERT(commitState->batch.mutationCount == 0);
			debug_printf("%s: Empty commit at repeat version %" PRId64 "\n",
			             self->m_name.c_str(),
			             commitState->batch.writeVersion);
			co_return;
		}

		// For this commit, use the latest snapshot that was just committed.
		commitState->batch.readVersion = self->m_pager->getLastCommittedVersion();

		self->m_pager->setOldestReadableVersion(commitState->batch.newOldestVersion);
		debug_printf("%s: Beginning commit of version %" PRId64 ", read version %" PRId64
		             ", new oldest version set to %" PRId64 "\n",
		             self->m_name.c_str(),
		             commitState->batch.writeVersion,
		             commitState->batch.readVersion,
		             commitState->batch.newOldestVersion);

		commitState->batch.snapshot = self->m_pager->getReadSnapshot(commitState->batch.readVersion);

		commitState->rootNodeLink = self->m_header.root;
		commitState->rootLink = dbBegin.withPageID(commitState->rootNodeLink);
		commitState->all.subtreeLowerBound = commitState->rootLink;
		commitState->all.decodeLowerBound = commitState->rootLink;
		commitState->all.subtreeUpperBound = dbEnd;
		commitState->all.decodeUpperBound = dbEnd;
		commitState->all.skipLen = 0;

		MutationBuffer::const_iterator mBegin =
		    commitState->batch.mutations->upper_bound(commitState->all.subtreeLowerBound.key);
		--mBegin;
		MutationBuffer::const_iterator mEnd =
		    commitState->batch.mutations->lower_bound(commitState->all.subtreeUpperBound.key);

		co_await commitSubtree(self,
		                       &commitState->batch,
		                       commitState->rootNodeLink,
		                       invalidLogicalPageID,
		                       self->m_header.height,
		                       mBegin,
		                       mEnd,
		                       &commitState->all);

		// If the old root was deleted, write a new empty tree root node and free the old roots
		if (commitState->all.childrenChanged) {
			if (commitState->all.newLinks.empty()) {
				debug_printf("Writing new empty root.\n");
				LogicalPageID newRootID = co_await self->m_pager->newPageID();
				commitState->rootNodeLink = BTreeNodeLinkRef((LogicalPageID*)&newRootID, 1);
				self->m_header.height = 1;

				Reference<ArenaPage> page = co_await makeEmptyRoot(self);
				// Newly allocated page so logical id = physical id and there is no parent as this is a new root
				page->setLogicalPageInfo(commitState->rootNodeLink.front(), invalidLogicalPageID);
				self->m_pager->updatePage(
				    PagerEventReasons::Commit, self->m_header.height, commitState->rootNodeLink, page);
			} else {
				Standalone<VectorRef<RedwoodRecordRef>> newRootRecords(commitState->all.newLinks,
				                                                       commitState->all.newLinks.arena());
				// Build new root levels if there are multiple new root records or if the root pointer is too large
				Standalone<VectorRef<RedwoodRecordRef>> newRootPage =
				    co_await buildNewRootsIfNeeded(self,
				                                   &commitState->batch.commitYielder,
				                                   commitState->batch.writeVersion,
				                                   newRootRecords,
				                                   self->m_header.height);
				commitState->rootNodeLink = newRootPage.front().getChildPage();
			}
		}

		debug_printf("new root %s\n", toString(commitState->rootNodeLink).c_str());
		self->m_header.root = commitState->rootNodeLink;

		self->m_lazyClearStop = true;
		if (!self->m_lazyClearStopSignal.isSet()) {
			self->m_lazyClearStopSignal.send(Void());
		}
		co_await self->m_lazyClearActor;
		debug_printf("Lazy delete freed %u pages\n", self->m_lazyClearActor.get());

		co_await self->m_lazyClearQueue.flush();
		self->m_header.lazyDeleteQueue = self->m_lazyClearQueue.getState();

		debug_printf("%s: Committing pager %" PRId64 "\n", self->m_name.c_str(), writeVersion);
		co_await self->m_pager->commit(writeVersion, ObjectWriter::toValue(self->m_header, Unversioned()));
		debug_printf("%s: Committed version %" PRId64 "\n", self->m_name.c_str(), writeVersion);

		++g_redwoodMetrics.metric.opCommit;
		self->m_lazyClearActor = forwardError(incrementalLazyClear(self), self->m_errorPromise);
	}

public:
	// Cursor into BTree which enables seeking and iteration in the BTree as a whole, or
	// iteration within a specific page and movement across levels for more efficient access.
	// Cursor record's memory is only guaranteed to be valid until cursor moves to a different page.
	class BTreeCursor {
	public:
		struct PathEntry {
			Reference<const ArenaPage> page;
			BTreePage::BinaryTree::Cursor cursor;
#if REDWOOD_DEBUG
			BTreeNodeLink id;
#endif

			const BTreePage* btPage() const { return (const BTreePage*)page->data(); };
		};

	private:
		PagerEventReasons reason;
		Optional<ReadOptions> options;
		VersionedBTree* btree;
		Reference<IPagerSnapshot> pager;
		bool valid;
		std::vector<PathEntry> path;

	public:
		BTreeCursor() : reason(PagerEventReasons::MAXEVENTREASONS), btree(nullptr), valid(false) {}

		bool initialized() const { return pager.isValid(); }
		bool isValid() const { return valid; }

		// path entries at dumpHeight or below will have their entire pages printed
		std::string toString(int dumpHeight = 0) const {
			std::string r = format("{ptr=%p reason=%s %s ",
			                       this,
			                       PagerEventReasonsStrings[(int)reason],
			                       ::toString(pager->getVersion()).c_str());
			for (int i = 0; i < path.size(); ++i) {
				std::string id = "<debugOnly>";
#if REDWOOD_DEBUG
				id = ::toString(path[i].id);
#endif
				int height = path[i].btPage()->height;
				r += format("\n\t[Level=%d ID=%s ptr=%p Cursor=%s]   ",
				            height,
				            id.c_str(),
				            path[i].page->data(),
				            path[i].cursor.valid() ? path[i].cursor.get().toString(path[i].btPage()->isLeaf()).c_str()
				                                   : "<invalid>");
				if (height <= dumpHeight) {
					BTreePage::BinaryTree::Cursor c = path[i].cursor;
					c.moveFirst();
					int i = 0;
					while (c.valid()) {
						r += format("\n\t\%7d: %s", ++i, c.get().toString(height == 1).c_str());
						c.moveNext();
					}
				}
			}
			r += "\n";
			if (!valid) {
				r += " (invalid) ";
			}
			r += "}";
			return r;
		}

		RedwoodRecordRef get() { return path.back().cursor.get(); }

		bool inRoot() const { return path.size() == 1; }

		// To enable more efficient range scans, caller can read the lowest page
		// of the cursor and pop it.
		PathEntry& back() { return path.back(); }
		void popPath() { path.pop_back(); }

		void appendChildPage(const BTreePage::BinaryTree::Cursor& link, Reference<const ArenaPage> page) {
			BTreePage::BinaryTree::Cursor cursor = btree->getCursor(page.getPtr(), link);
#if REDWOOD_DEBUG
			path.push_back({ std::move(page), cursor, link.get().getChildPage() });
#else
			path.push_back({ std::move(page), cursor });
#endif

			if (btree->m_pBoundaryVerifier != nullptr) {
				ASSERT(btree->m_pBoundaryVerifier->verify(link.get().getChildPage().front(),
				                                          pager->getVersion(),
				                                          link.get().key,
				                                          link.next().getOrUpperBound().key,
				                                          cursor));
			}
		}

		Future<Void> pushChildPageSlow(Future<Reference<const ArenaPage>> pageFuture,
		                               BTreePage::BinaryTree::Cursor link) {
			Reference<const ArenaPage> page = co_await pageFuture;
			btree->checkReadsAllowed();
			appendChildPage(link, std::move(page));
		}

		Future<Void> pushPage(const BTreePage::BinaryTree::Cursor& link) {
			debug_printf("pushPage(link=%s)\n", link.get().toString(false).c_str());
			BTreePage::BinaryTree::Cursor linkCopy = link;
			Future<Reference<const ArenaPage>> pageFuture =
			    readPage(btree,
			             reason,
			             path.back().btPage()->height - 1,
			             pager.getPtr(),
			             linkCopy.get().getChildPage(),
			             ioMaxPriority,
			             false,
			             !options.present() || options.get().cacheResult || path.back().btPage()->height != 2);
			if (!pageFuture.isReady()) {
				return pushChildPageSlow(std::move(pageFuture), linkCopy);
			}
			if (pageFuture.isError()) {
				return pageFuture.getError();
			}
			appendChildPage(linkCopy, pageFuture.get());
			return Void();
		}

		void appendRootPage(Reference<const ArenaPage> page, BTreeNodeLinkRef id) {
#if REDWOOD_DEBUG
			auto cursor = btree->getCursor(page.getPtr(), dbBegin, dbEnd);
			path.push_back({ std::move(page), cursor, id });
#else
			auto cursor = btree->getCursor(page.getPtr(), dbBegin, dbEnd);
			path.push_back({ std::move(page), cursor });
#endif
		}

		Future<Void> pushRootPageSlow(Future<Reference<const ArenaPage>> pageFuture, BTreeNodeLink id) {
			Reference<const ArenaPage> page = co_await pageFuture;
			btree->checkReadsAllowed();
			appendRootPage(std::move(page), id);
		}

		Future<Void> pushPage(BTreeNodeLinkRef id) {
			debug_printf("pushPage(root=%s)\n", ::toString(id).c_str());
			Future<Reference<const ArenaPage>> pageFuture =
			    readPage(btree, reason, btree->m_header.height, pager.getPtr(), id, ioMaxPriority, false, true);
			if (!pageFuture.isReady()) {
				return pushRootPageSlow(std::move(pageFuture), id);
			}
			if (pageFuture.isError()) {
				return pageFuture.getError();
			}
			appendRootPage(pageFuture.get(), id);
			return Void();
		}

		// Initialize or reinitialize cursor
		Future<Void> init(VersionedBTree* btree_in,
		                  PagerEventReasons reason_in,
		                  Optional<ReadOptions> options_in,
		                  Reference<IPagerSnapshot> pager_in,
		                  BTreeNodeLink root) {
			btree = btree_in;
			reason = reason_in;
			options = options_in;
			pager = std::move(pager_in);
			path.clear();
			path.reserve(6);
			valid = false;
			return root.empty() ? Void() : pushPage(root);
		}

		// Seeks cursor to query if it exists, the record before or after it, or an undefined and invalid
		// position between those records
		// If 0 is returned, then
		//   If the cursor is valid then it points to query
		//   If the cursor is not valid then the cursor points to some place in the btree such that
		//     If there is a record in the tree < query then movePrev() will move to it, and
		//     If there is a record in the tree > query then moveNext() will move to it.
		// If non-zero is returned then the cursor is valid and the return value is logically equivalent
		// to query.compare(cursor.get())
		Future<int> seek_impl(RedwoodRecordRef query) {
			RedwoodRecordRef internalPageQuery = query.withMaxPageID();
			this->path.resize(1);
			debug_printf("seek(%s) start cursor = %s\n", query.toString().c_str(), this->toString().c_str());

			while (true) {
				auto& entry = this->path.back();
				if (entry.btPage()->isLeaf()) {
					int cmp = entry.cursor.seek(query);
					this->valid = entry.cursor.valid() && !entry.cursor.isErased();
					debug_printf("seek(%s) loop exit cmp=%d cursor=%s\n",
					             query.toString().c_str(),
					             cmp,
					             this->toString().c_str());
					co_return this->valid ? cmp : 0;
				}

				// Internal page, so seek to the branch where query must be
				// Currently, after a subtree deletion internal page boundaries are still strictly adhered
				// to and will be updated if anything is inserted into the cleared range, so if the seek fails
				// or it finds an entry with a null child page then query does not exist in the BTree.
				if (entry.cursor.seekLessThan(internalPageQuery) && entry.cursor.get().value.present()) {
					debug_printf(
					    "seek(%s) loop seek success cursor=%s\n", query.toString().c_str(), this->toString().c_str());
					Future<Void> f = this->pushPage(entry.cursor);
					co_await f;
				} else {
					this->valid = false;
					debug_printf(
					    "seek(%s) loop exit cmp=0 cursor=%s\n", query.toString().c_str(), this->toString().c_str());
					co_return 0;
				}
			}
		}

		Future<int> seek(RedwoodRecordRef query) { return path.empty() ? 0 : seek_impl(query); }

		Future<Void> seekGTE(RedwoodRecordRef query) {
			debug_printf("seekGTE(%s) start\n", query.toString().c_str());
			int cmp = co_await this->seek(query);
			if (cmp > 0 || (cmp == 0 && !this->isValid())) {
				co_await this->moveNext();
			}
		}

		Future<Void> seekExactKeySlow(Key key, Future<Void> pageFuture) {
			co_await pageFuture;
			co_await seekExactKeyFromCurrent(key);
		}

		Future<Void> seekExactKeyFromCurrent(KeyRef key) {
			RedwoodRecordRef query(key);
			RedwoodRecordRef internalPageQuery = query.withMaxPageID();

			while (true) {
				auto& entry = path.back();
				if (entry.btPage()->isLeaf()) {
					valid = entry.cursor.seekGreaterThanOrEqual(query) && entry.cursor.get().key == query.key;
					return Void();
				}

				if (!entry.cursor.seekLessThan(internalPageQuery) || !entry.cursor.get().value.present()) {
					valid = false;
					return Void();
				}

				Future<Void> pageFuture = pushPage(entry.cursor);
				if (!pageFuture.isReady()) {
					return seekExactKeySlow(Key(key), std::move(pageFuture));
				}
				if (pageFuture.isError()) {
					return pageFuture.getError();
				}
			}
		}

		Future<Void> seekExactKey(KeyRef key) {
			if (path.empty()) {
				return Void();
			}
			path.resize(1);
			return seekExactKeyFromCurrent(key);
		}

		// Start fetching sibling nodes in the forward or backward direction, stopping after recordLimit or byteLimit
		void prefetch(KeyRef rangeEnd, bool directionForward, int recordLimit, int byteLimit) {
			// Prefetch scans level 2 so if there are less than 2 nodes in the path there is no level 2
			if (path.size() < 2) {
				return;
			}

			auto firstLeaf = path.back().btPage();

			// We know the first leaf's record count, so assume they are all relevant to the query,
			// even though some may not be.
			int recordsRead = firstLeaf->tree()->numItems;

			// We can't know for sure how many records are in a node without reading it, so just guess
			// that siblings have about the same record count as the first leaf.
			int estRecordsPerPage = recordsRead;

			// Use actual KVBytes stored for the first leaf, but use node capacity for siblings below
			int bytesRead = firstLeaf->kvBytes;

			// Cursor for moving through siblings.
			// Note that only immediate siblings under the same parent are considered for prefetch so far.
			BTreePage::BinaryTree::Cursor c = path[path.size() - 2].cursor;
			ASSERT(path[path.size() - 2].btPage()->height == 2);

			// The loop conditions are split apart into different if blocks for readability.
			// While query limits are not exceeded
			while (recordsRead < recordLimit && bytesRead < byteLimit) {
				// If prefetching right siblings
				if (directionForward) {
					// If there is no right sibling or its lower boundary is greater
					// or equal to than the range end then stop.
					if (!c.moveNext() || c.get().key >= rangeEnd) {
						break;
					}
				} else {
					// Prefetching left siblings
					// If the current leaf lower boundary is less than or equal to the range end
					// or there is no left sibling then stop
					if (c.get().key <= rangeEnd || !c.movePrev()) {
						break;
					}
				}

				// Prefetch the sibling if the link is not null
				if (c.get().value.present()) {
					BTreeNodeLinkRef childPage = c.get().getChildPage();
					if (!childPage.empty()) {
						preLoadPage(pager.getPtr(), childPage, ioLeafPriority);
					}
					recordsRead += estRecordsPerPage;
					// Use sibling node capacity as an estimate of bytes read.
					bytesRead += childPage.size() * this->btree->m_blockSize;
				}
			}
		}

		Future<Void> seekLT(RedwoodRecordRef query) {
			debug_printf("seekLT(%s) start\n", query.toString().c_str());
			int cmp = co_await this->seek(query);
			if (cmp <= 0) {
				co_await this->movePrev();
			}
		}

		Future<Void> move_impl(bool forward) {
			// Try to the move cursor at the end of the path in the correct direction
			debug_printf("move%s() start cursor=%s\n", forward ? "Next" : "Prev", this->toString().c_str());
			while (1) {
				debug_printf("move%s() first loop cursor=%s\n", forward ? "Next" : "Prev", this->toString().c_str());
				auto& entry = this->path.back();
				bool success;
				if (entry.cursor.valid()) {
					success = forward ? entry.cursor.moveNext() : entry.cursor.movePrev();
				} else {
					success = forward ? entry.cursor.moveFirst() : false;
				}

				// Skip over internal page entries that do not link to child pages.  There should never be two in a row.
				if (success && !entry.btPage()->isLeaf() && !entry.cursor.get().value.present()) {
					success = forward ? entry.cursor.moveNext() : entry.cursor.movePrev();
					ASSERT(!success || entry.cursor.get().value.present());
				}

				// Stop if successful
				if (success) {
					break;
				}

				if (this->path.size() == 1) {
					this->valid = false;
					debug_printf("move%s() exit cursor=%s\n", forward ? "Next" : "Prev", this->toString(1).c_str());
					co_return;
				}

				// Move to parent
				this->path.pop_back();
			}

			// While not on a leaf page, move down to get to one.
			while (1) {
				debug_printf("move%s() second loop cursor=%s\n", forward ? "Next" : "Prev", this->toString().c_str());
				auto& entry = this->path.back();
				if (entry.btPage()->isLeaf()) {
					break;
				}

				// The last entry in an internal page could be a null link, if so move back
				if (!forward && !entry.cursor.get().value.present()) {
					UNSTOPPABLE_ASSERT(entry.cursor.movePrev());
					UNSTOPPABLE_ASSERT(entry.cursor.get().value.present());
				}

				co_await this->pushPage(entry.cursor);
				auto& newEntry = this->path.back();
				UNSTOPPABLE_ASSERT(forward ? newEntry.cursor.moveFirst() : newEntry.cursor.moveLast());
			}

			this->valid = true;

			debug_printf("move%s() exit cursor=%s\n", forward ? "Next" : "Prev", this->toString(1).c_str());
		}

		Future<Void> moveNext() { return path.empty() ? Void() : move_impl(true); }
		Future<Void> movePrev() { return path.empty() ? Void() : move_impl(false); }
	};

	Future<Void> initBTreeCursor(BTreeCursor* cursor,
	                             Version snapshotVersion,
	                             PagerEventReasons reason,
	                             Optional<ReadOptions> options = Optional<ReadOptions>()) {
		Reference<IPagerSnapshot> snapshot = m_pager->getReadSnapshot(snapshotVersion);

		BTreeNodeLinkRef root;
		// Parse the metakey just once to get the root pointer and store it as the extra object
		if (!snapshot->extra.valid()) {
			Key m = snapshot->getMetaKey();
			if (!m.empty()) {
				auto h = ObjectReader::fromStringRef<VersionedBTree::BTreeCommitHeader>(m, Unversioned());
				root = h.root;
				// Copy the BTreeNodeLink but keep the same arena and BTreeNodeLinkRef
				snapshot->extra = new BTreeNodeLink(h.root, h.root.arena());
			}
		} else {
			root = *snapshot->extra.getPtr<BTreeNodeLink>();
		}

		return cursor->init(this, reason, options, std::move(snapshot), root);
	}
};

#include "art_impl.h"

RedwoodRecordRef VersionedBTree::dbBegin(""_sr);
RedwoodRecordRef VersionedBTree::dbEnd("\xff\xff\xff\xff\xff"_sr);

class KeyValueStoreRedwood : public IKeyValueStore {
public:
	KeyValueStoreRedwood(std::string filename,
	                     UID logID,
	                     Reference<AsyncVar<ServerDBInfo> const> db,
	                     EncodingType encodingType = EncodingType::INVALID_ENCODING_TYPE,
	                     int64_t pageCacheBytes = 0)
	  : m_filename(filename), prefetch(SERVER_KNOBS->REDWOOD_KVSTORE_RANGE_PREFETCH) {
		int pageSize =
		    buggify() ? deterministicRandom()->randomInt(1000, 4096 * 4) : SERVER_KNOBS->REDWOOD_DEFAULT_PAGE_SIZE;
		int extentSize = SERVER_KNOBS->REDWOOD_DEFAULT_EXTENT_SIZE;
		if (pageCacheBytes <= 0) {
			pageCacheBytes =
			    g_network->isSimulated()
			        ? (buggify() ? deterministicRandom()->randomInt(pageSize, FLOW_KNOBS->BUGGIFY_SIM_PAGE_CACHE_4K)
			                     : FLOW_KNOBS->SIM_PAGE_CACHE_4K)
			        : FLOW_KNOBS->PAGE_CACHE_4K;
		}
		// Rough size of pages to keep in remap cleanup queue before being cleanup.
		int64_t remapCleanupWindowBytes =
		    g_network->isSimulated()
		        ? (buggify() ? (deterministicRandom()->coinflip()
		                            ? deterministicRandom()->randomInt64(0, 100LL * 1024) // small window
		                            : deterministicRandom()->randomInt64(0, 100LL * 1024 * 1024)) // large window
		                     : 100LL * 1024 * 1024) // 100M
		        : SERVER_KNOBS->REDWOOD_REMAP_CLEANUP_WINDOW_BYTES;

		IPager2* pager = new DWALPager(pageSize,
		                               extentSize,
		                               filename,
		                               pageCacheBytes,
		                               remapCleanupWindowBytes,
		                               SERVER_KNOBS->REDWOOD_EXTENT_CONCURRENT_READS,
		                               false);
		m_tree = new VersionedBTree(pager, filename, logID, db);
		m_init = catchError(init_impl(this));
	}

	Future<Void> init() override { return m_init; }

	Future<Void> init_impl(KeyValueStoreRedwood* self) {
		TraceEvent(SevInfo, "RedwoodInit").detail("FilePrefix", self->m_filename);
		co_await self->m_tree->init();
		TraceEvent(SevInfo, "RedwoodInitComplete")
		    .detail("Filename", self->m_filename)
		    .detail("Version", self->m_tree->getLastCommittedVersion());
		self->m_nextCommitVersion = self->m_tree->getLastCommittedVersion() + 1;
	}

	Future<Void> shutdown(Uncancellable, KeyValueStoreRedwood* self, bool dispose) {
		TraceEvent(SevInfo, "RedwoodShutdown").detail("Filename", self->m_filename).detail("Dispose", dispose);

		// Reads hold cursors into the tree, so stop them at their next page and wait for them to end before closing it
		self->m_tree->stopReads();
		if (self->m_activeReads > 0) {
			self->m_readsFinished = Promise<Void>();
			co_await self->m_readsFinished.getFuture();
			// Continue teardown outside the frame of the last read
			co_await delay(0);
		}

		g_redwoodMetrics.ioLock = nullptr;

		// In simulation, if the instance is being disposed of then sometimes run destructive sanity check.
		if (g_network->isSimulated() && dispose && buggify()) {
			// Only proceed if the last commit is a success, but don't throw if it's not because shutdown
			// should not throw.
			co_await ready(self->m_lastCommit);
			if (!self->getErrorNoDelay().isReady()) {
				// Run the destructive sanity check, but don't throw.
				ErrorOr<Void> err = co_await errorOr(self->m_tree->clearAllAndCheckSanity());
				// If the test threw an error, it must be an injected fault or something has gone wrong.
				ASSERT(!err.isError() || err.getError().isInjectedFault() ||
				       err.getError().code() == error_code_unexpected_encoding_type);
			}
		} else {
			// A storage server can still hold the last commit future while it is shutting down.
			self->m_lastCommit.cancel();
			self->m_lastCommit = Void();
		}

		if (self->m_errorPromise.canBeSet()) {
			self->m_errorPromise.sendError(actor_cancelled()); // Ideally this should be shutdown_in_progress
		}
		self->m_init.cancel();
		Future<Void> closedFuture = self->m_tree->onClosed();
		if (dispose)
			self->m_tree->dispose();
		else
			self->m_tree->close();
		co_await closedFuture;

		Promise<Void> closedPromise = self->m_closed;
		TraceEvent(SevInfo, "RedwoodShutdownComplete").detail("Filename", self->m_filename).detail("Dispose", dispose);
		delete self;
		closedPromise.send(Void());
	}

	void close() override { shutdown(Uncancellable(), this, false); }

	void dispose() override { shutdown(Uncancellable(), this, true); }

	Future<Void> onClosed() const override { return m_closed.getFuture(); }

	Future<Void> commit(bool sequential = false) override {
		m_lastCommit = catchError(m_tree->commit(m_nextCommitVersion));
		// Currently not keeping history
		m_tree->setOldestReadableVersion(m_nextCommitVersion);
		++m_nextCommitVersion;
		return m_lastCommit;
	}

	KeyValueStoreType getType() const override { return KeyValueStoreType::SSD_REDWOOD_V1; }

	StorageBytes getStorageBytes() const override { return m_tree->getStorageBytes(); }

	Future<Void> getError() const override { return delayed(getErrorNoDelay()); }

	Future<Void> getErrorNoDelay() const { return m_errorPromise.getFuture() || m_tree->getError(); };

	void clear(KeyRangeRef range, const Arena* arena = 0) override {
		debug_printf("CLEAR %s\n", printable(range).c_str());
		m_tree->clear(range);
	}

	void set(KeyValueRef keyValue, const Arena* arena = nullptr) override {
		debug_printf("SET %s\n", printable(keyValue).c_str());
		m_tree->set(keyValue);
	}

	Future<RangeResult> readRange(KeyRangeRef keys,
	                              int rowLimit,
	                              int byteLimit,
	                              Optional<ReadOptions> options) override {
		debug_printf("READRANGE %s\n", printable(keys).c_str());
		return catchError(readRange_impl(this, keys, rowLimit, byteLimit, options));
	}

	static Future<RangeResult> readRange_impl(KeyValueStoreRedwood* self,
	                                          KeyRange keys,
	                                          int rowLimit,
	                                          int byteLimit,
	                                          Optional<ReadOptions> options) {
		ActiveRead activeRead(self);
		PagerEventReasons reason = PagerEventReasons::RangeRead;
		VersionedBTree::BTreeCursor cur;
		if (options.present() && options.get().type == ReadType::FETCH) {
			reason = PagerEventReasons::FetchRange;
		}
		co_await self->m_tree->initBTreeCursor(&cur, self->m_tree->getLastCommittedVersion(), reason, options);

		PriorityMultiLock::Lock lock;
		Future<Void> f;
		++g_redwoodMetrics.metric.opGetRange;

		RangeResult result;
		int accumulatedBytes = 0;
		ASSERT(byteLimit > 0);

		if (rowLimit == 0) {
			co_return result;
		}

		if (rowLimit > 0) {
			f = cur.seekGTE(keys.begin);
			if (f.isReady()) {
				CODE_PROBE(true, "Cached forward range read seek");
				f.get();
			} else {
				CODE_PROBE(true, "Uncached forward range read seek");
				co_await f;
			}

			if (self->prefetch) {
				cur.prefetch(keys.end, true, rowLimit, byteLimit);
			}

			while (cur.isValid()) {
				// Read leaf page contents without using waits by using the leaf page cursor directly
				// and advancing it until it is no longer valid
				BTreePage::BinaryTree::Cursor& leafCursor = cur.back().cursor;

				// we can bypass the bounds check for each key in the leaf if the entire leaf is in range
				// > because both query end and page upper bound are exclusive of the query results and page contents,
				// respectively
				bool checkBounds = leafCursor.cache->upperBound > keys.end;
				// Whether or not any results from this page were added to results
				bool usedPage = false;

				while (leafCursor.valid()) {
					KeyValueRef kv = leafCursor.get().toKeyValueRef();
					if (checkBounds && kv.key.compare(keys.end) >= 0) {
						break;
					}
					accumulatedBytes += kv.expectedSize();
					result.push_back(result.arena(), kv);
					usedPage = true;
					if (--rowLimit == 0 || accumulatedBytes >= byteLimit) {
						break;
					}
					leafCursor.moveNext();
				}

				// If the page was used, results must depend on the ArenaPage arena and the Mirror arena.
				// This must be done after visiting all the results in case the Mirror arena changes.
				if (usedPage) {
					result.arena().dependsOn(leafCursor.cache->arena);
					result.arena().dependsOn(cur.back().page->getArena());
				}

				// Stop if the leaf cursor is still valid which means we hit a key or size limit or
				// if the cursor is in the root page, in which case there are no more pages.
				if (leafCursor.valid() || cur.inRoot()) {
					break;
				}
				cur.popPath();
				co_await cur.moveNext();
			}
		} else {
			f = cur.seekLT(keys.end);
			if (f.isReady()) {
				CODE_PROBE(true, "Cached reverse range read seek");
				f.get();
			} else {
				CODE_PROBE(true, "Uncached reverse range read seek");
				co_await f;
			}

			if (self->prefetch) {
				cur.prefetch(keys.begin, false, -rowLimit, byteLimit);
			}

			while (cur.isValid()) {
				// Read leaf page contents without using waits by using the leaf page cursor directly
				// and advancing it until it is no longer valid
				BTreePage::BinaryTree::Cursor& leafCursor = cur.back().cursor;

				// we can bypass the bounds check for each key in the leaf if the entire leaf is in range
				// < because both query begin and page lower bound are inclusive of the query results and page contents,
				// respectively
				bool checkBounds = leafCursor.cache->lowerBound < keys.begin;
				// Whether or not any results from this page were added to results
				bool usedPage = false;

				while (leafCursor.valid()) {
					KeyValueRef kv = leafCursor.get().toKeyValueRef();
					if (checkBounds && kv.key.compare(keys.begin) < 0) {
						break;
					}
					accumulatedBytes += kv.expectedSize();
					result.push_back(result.arena(), kv);
					usedPage = true;
					if (++rowLimit == 0 || accumulatedBytes >= byteLimit) {
						break;
					}
					leafCursor.movePrev();
				}

				// If the page was used, results must depend on the ArenaPage arena and the Mirror arena.
				// This must be done after visiting all the results in case the Mirror arena changes.
				if (usedPage) {
					result.arena().dependsOn(leafCursor.cache->arena);
					result.arena().dependsOn(cur.back().page->getArena());
				}

				// Stop if the leaf cursor is still valid which means we hit a key or size limit or
				// if we started in the root page
				if (leafCursor.valid() || cur.inRoot()) {
					break;
				}
				cur.popPath();
				co_await cur.movePrev();
			}
		}

		result.more = rowLimit == 0 || accumulatedBytes >= byteLimit;
		g_redwoodMetrics.kvSizeReadByGetRange->sample(accumulatedBytes);
		co_return result;
	}

	static Future<Optional<Value>> readValue_impl(KeyValueStoreRedwood* self, Key key, Optional<ReadOptions> options) {
		ActiveRead activeRead(self);
		VersionedBTree::BTreeCursor cur;
		co_await self->m_tree->initBTreeCursor(
		    &cur, self->m_tree->getLastCommittedVersion(), PagerEventReasons::PointRead, options);

		++g_redwoodMetrics.metric.opGet;
		co_await cur.seekExactKey(key);
		if (cur.isValid()) {
			// Return a Value whose arena depends on the source page arena
			Value v;
			v.arena().dependsOn(cur.back().page->getArena());
			v.contents() = cur.get().value.get();
			g_redwoodMetrics.kvSizeReadByGet->sample(cur.get().kvBytes());
			co_return v;
		}

		co_return Optional<Value>();
	}

	Future<Optional<Value>> readValue(KeyRef key, Optional<ReadOptions> options) override {
		return catchError(readValue_impl(this, key, options));
	}

	static Future<Optional<Value>> readValuePrefix_impl(KeyValueStoreRedwood* self,
	                                                    Key key,
	                                                    int maxLength,
	                                                    Optional<ReadOptions> options) {
		Optional<Value> v = co_await readValue_impl(self, key, options);
		if (v.present() && v.get().size() > maxLength) {
			v.get().contents() = v.get().substr(0, maxLength);
		}
		co_return v;
	}

	Future<Optional<Value>> readValuePrefix(KeyRef key, int maxLength, Optional<ReadOptions> options) override {
		return catchError(readValuePrefix_impl(this, key, maxLength, options));
	}

	~KeyValueStoreRedwood() override = default;

private:
	std::string m_filename;
	VersionedBTree* m_tree;
	Future<Void> m_init;
	Promise<Void> m_closed;
	Promise<Void> m_errorPromise;
	bool prefetch;
	Version m_nextCommitVersion;
	Future<Void> m_lastCommit = Void();
	int m_activeReads = 0;
	Promise<Void> m_readsFinished;

	// Counts a read for the lifetime of its coroutine frame, which owns the read's cursor
	class ActiveRead : NonCopyable {
	public:
		explicit ActiveRead(KeyValueStoreRedwood* kvs) : kvs(kvs) { ++kvs->m_activeReads; }
		~ActiveRead() {
			if (--kvs->m_activeReads == 0 && kvs->m_readsFinished.canBeSet()) {
				kvs->m_readsFinished.send(Void());
			}
		}

	private:
		KeyValueStoreRedwood* kvs;
	};

	template <typename T>
	inline Future<T> catchError(Future<T> f) {
		return forwardError(f, m_errorPromise);
	}
};

IKeyValueStore* keyValueStoreRedwoodV1(std::string const& filename,
                                       UID logID,
                                       Reference<AsyncVar<ServerDBInfo> const> db,
                                       int64_t pageCacheBytes) {
	return new KeyValueStoreRedwood(filename, logID, db, EncodingType::INVALID_ENCODING_TYPE, pageCacheBytes);
}

int randomSize(int max) {
	int n = pow(deterministicRandom()->random01(), 3) * max;
	return n;
}

StringRef randomString(Arena& arena, int len, char firstChar = 'a', char lastChar = 'z') {
	++lastChar;
	StringRef s = makeString(len, arena);
	for (int i = 0; i < len; ++i) {
		*(uint8_t*)(s.begin() + i) = (uint8_t)deterministicRandom()->randomInt(firstChar, lastChar);
	}
	return s;
}

Standalone<StringRef> randomString(int len, char firstChar = 'a', char lastChar = 'z') {
	Standalone<StringRef> s;
	(StringRef&)s = randomString(s.arena(), len, firstChar, lastChar);
	return s;
}

KeyValue randomKV(int maxKeySize = 10, int maxValueSize = 5) {
	int kLen = randomSize(1 + maxKeySize);
	int vLen = maxValueSize > 0 ? randomSize(maxValueSize) : 0;

	KeyValue kv;

	kv.key = randomString(kv.arena(), kLen, 'a', 'm');
	for (int i = 0; i < kLen; ++i)
		mutateString(kv.key)[i] = (uint8_t)deterministicRandom()->randomInt('a', 'm');

	if (vLen > 0) {
		kv.value = randomString(kv.arena(), vLen, 'n', 'z');
		for (int i = 0; i < vLen; ++i)
			mutateString(kv.value)[i] = (uint8_t)deterministicRandom()->randomInt('o', 'z');
	}

	return kv;
}

// Verify a range using a BTreeCursor.
// Assumes that the BTree holds a single data version and the version is 0.
Future<Void> verifyRangeBTreeCursor(VersionedBTree* btree,
                                    Key start,
                                    Key end,
                                    Version v,
                                    std::map<std::pair<std::string, Version>, Optional<std::string>>* written,
                                    int64_t* pRecordsRead) {
	if (end <= start)
		end = keyAfter(start);

	auto i = written->lower_bound(std::make_pair(start.toString(), 0));
	auto iEnd = written->upper_bound(std::make_pair(end.toString(), initialVersion));
	std::map<std::pair<std::string, Version>, Optional<std::string>>::const_iterator iLast;

	VersionedBTree::BTreeCursor cur;
	co_await btree->initBTreeCursor(&cur, v, PagerEventReasons::RangeRead);
	debug_printf("VerifyRange(@%" PRId64 ", %s, %s): Start\n", v, start.printable().c_str(), end.printable().c_str());

	// Randomly use the cursor for something else first.
	if (deterministicRandom()->coinflip()) {
		Key randomKey = randomKV().key;
		debug_printf("VerifyRange(@%" PRId64 ", %s, %s): Dummy seek to '%s'\n",
		             v,
		             start.printable().c_str(),
		             end.printable().c_str(),
		             randomKey.toString().c_str());
		co_await cur.seek(randomKey);
	}

	debug_printf(
	    "VerifyRange(@%" PRId64 ", %s, %s): Actual seek\n", v, start.printable().c_str(), end.printable().c_str());

	co_await cur.seekGTE(start);

	Standalone<VectorRef<KeyValueRef>> results;

	while (cur.isValid() && cur.get().key < end) {
		// Find the next written kv pair that would be present at this version
		while (1) {
			// Since the written map grows, range scans become less efficient so count all records written
			// at any version against the records read count
			++*pRecordsRead;
			iLast = i;
			if (i == iEnd)
				break;
			++i;

			if (iLast->first.second <= v && iLast->second.present() &&
			    (i == iEnd || i->first.first != iLast->first.first || i->first.second > v)) {
				debug_printf("VerifyRange(@%" PRId64 ", %s, %s) Found key in written map: %s\n",
				             v,
				             start.printable().c_str(),
				             end.printable().c_str(),
				             iLast->first.first.c_str());
				break;
			}
		}

		if (iLast == iEnd) {
			printf("VerifyRange(@%" PRId64 ", %s, %s) ERROR:BTree key '%s' vs nothing in written map.\n",
			       v,
			       start.printable().c_str(),
			       end.printable().c_str(),
			       cur.get().key.toString().c_str());
			ASSERT(false);
		}

		if (cur.get().key != iLast->first.first) {
			printf("VerifyRange(@%" PRId64 ", %s, %s) ERROR:BTree key '%s' but expected '%s'\n",
			       v,
			       start.printable().c_str(),
			       end.printable().c_str(),
			       cur.get().key.toString().c_str(),
			       iLast->first.first.c_str());
			ASSERT(false);
		}
		if (cur.get().value.get() != iLast->second.get()) {
			printf("VerifyRange(@%" PRId64 ", %s, %s) ERROR:BTree key '%s' has tree value '%s' but expected '%s'\n",
			       v,
			       start.printable().c_str(),
			       end.printable().c_str(),
			       cur.get().key.toString().c_str(),
			       cur.get().value.get().toString().c_str(),
			       iLast->second.get().c_str());
			ASSERT(false);
		}

		results.push_back(results.arena(), cur.get().toKeyValueRef());
		results.arena().dependsOn(cur.back().cursor.cache->arena);
		results.arena().dependsOn(cur.back().page->getArena());

		co_await cur.moveNext();
	}

	// Make sure there are no further written kv pairs that would be present at this version.
	while (1) {
		iLast = i;
		if (i == iEnd)
			break;
		++i;
		if (iLast->first.second <= v && iLast->second.present() &&
		    (i == iEnd || i->first.first != iLast->first.first || i->first.second > v))
			break;
	}

	if (iLast != iEnd) {
		printf("VerifyRange(@%" PRId64 ", %s, %s) ERROR: BTree range ended but written has @%" PRId64 " '%s'\n",
		       v,
		       start.printable().c_str(),
		       end.printable().c_str(),
		       iLast->first.second,
		       iLast->first.first.c_str());
		ASSERT(false);
	}

	debug_printf(
	    "VerifyRangeReverse(@%" PRId64 ", %s, %s): start\n", v, start.printable().c_str(), end.printable().c_str());

	// Randomly use a new cursor at the same version for the reverse range read, if the version is still available for
	// opening new cursors
	if (v >= btree->getOldestReadableVersion() && deterministicRandom()->coinflip()) {
		cur = VersionedBTree::BTreeCursor();
		co_await btree->initBTreeCursor(&cur, v, PagerEventReasons::RangeRead);
	}

	// Now read the range from the tree in reverse order and compare to the saved results
	co_await cur.seekLT(end);

	std::reverse_iterator<const KeyValueRef*> r = results.rbegin();

	while (cur.isValid() && cur.get().key >= start) {
		++*pRecordsRead;
		if (r == results.rend()) {
			printf("VerifyRangeReverse(@%" PRId64 ", %s, %s) ERROR:BTree key '%s' vs nothing in written map.\n",
			       v,
			       start.printable().c_str(),
			       end.printable().c_str(),
			       cur.get().key.toString().c_str());
			ASSERT(false);
		}

		if (cur.get().key != r->key) {
			printf("VerifyRangeReverse(@%" PRId64 ", %s, %s) ERROR:BTree key '%s' but expected '%s'\n",
			       v,
			       start.printable().c_str(),
			       end.printable().c_str(),
			       cur.get().key.toString().c_str(),
			       r->key.toString().c_str());
			ASSERT(false);
		}
		if (cur.get().value.get() != r->value) {
			printf("VerifyRangeReverse(@%" PRId64
			       ", %s, %s) ERROR:BTree key '%s' has tree value '%s' but expected '%s'\n",
			       v,
			       start.printable().c_str(),
			       end.printable().c_str(),
			       cur.get().key.toString().c_str(),
			       cur.get().value.get().toString().c_str(),
			       r->value.toString().c_str());
			ASSERT(false);
		}

		++r;
		co_await cur.movePrev();
	}

	if (r != results.rend()) {
		printf("VerifyRangeReverse(@%" PRId64 ", %s, %s) ERROR: BTree range ended but written has '%s'\n",
		       v,
		       start.printable().c_str(),
		       end.printable().c_str(),
		       r->key.toString().c_str());
		ASSERT(false);
	}
}

// Verify the result of point reads for every set or cleared key change made at exactly v
Future<Void> seekAllBTreeCursor(VersionedBTree* btree,
                                Version v,
                                std::map<std::pair<std::string, Version>, Optional<std::string>>* written,
                                int64_t* pRecordsRead) {
	auto i = written->cbegin();
	auto iEnd = written->cend();
	VersionedBTree::BTreeCursor cur;

	co_await btree->initBTreeCursor(&cur, v, PagerEventReasons::RangeRead);

	while (i != iEnd) {
		// Since the written map gets larger and takes longer to scan each time, count visits to all written recs
		++*pRecordsRead;
		std::string key = i->first.first;
		Version ver = i->first.second;
		if (ver == v) {
			Optional<std::string> val = i->second;
			debug_printf("Verifying @%" PRId64 " '%s'\n", ver, key.c_str());
			Arena arena;
			co_await cur.seekGTE(RedwoodRecordRef(KeyRef(arena, key)));
			bool foundKey = cur.isValid() && cur.get().key == key;
			bool hasValue = foundKey && cur.get().value.present();

			if (val.present()) {
				bool valueMatch = hasValue && cur.get().value.get() == val.get();
				if (!foundKey || !hasValue || !valueMatch) {
					if (!foundKey) {
						printf("Verify ERROR: key_not_found: '%s' -> '%s' @%" PRId64 "\n",
						       key.c_str(),
						       val.get().c_str(),
						       ver);
					} else if (!hasValue) {
						printf("Verify ERROR: value_not_found: '%s' -> '%s' @%" PRId64 "\n",
						       key.c_str(),
						       val.get().c_str(),
						       ver);
					} else if (!valueMatch) {
						printf("Verify ERROR: value_incorrect: for '%s' found '%s' expected '%s' @%" PRId64 "\n",
						       key.c_str(),
						       cur.get().value.get().toString().c_str(),
						       val.get().c_str(),
						       ver);
					}
					ASSERT(false);
				}
			} else if (foundKey && hasValue) {
				printf("Verify ERROR: cleared_key_found: '%s' -> '%s' @%" PRId64 "\n",
				       key.c_str(),
				       cur.get().value.get().toString().c_str(),
				       ver);
				ASSERT(false);
			}
		}
		++i;
	}
}

Future<Void> verify(VersionedBTree* btree,
                    FutureStream<Version> vStream,
                    std::map<std::pair<std::string, Version>, Optional<std::string>>* written,
                    int64_t* pRecordsRead,
                    bool serial) {

	// Queue of committed versions still readable from btree
	std::deque<Version> committedVersions;

	try {
		while (true) {
			Version v = co_await vStream;
			committedVersions.push_back(v);

			// Remove expired versions
			while (!committedVersions.empty() && committedVersions.front() < btree->getOldestReadableVersion()) {
				committedVersions.pop_front();
			}

			// Continue if the versions list is empty, which won't wait until it reaches the oldest readable
			// btree version which will already be in vStream.
			if (committedVersions.empty()) {
				continue;
			}

			// Choose a random committed version.
			v = committedVersions[deterministicRandom()->randomInt(0, committedVersions.size())];

			debug_printf("Using committed version %" PRId64 "\n", v);

			// Get a cursor at v so that v doesn't get expired between the possibly serial steps below.
			VersionedBTree::BTreeCursor cur;
			co_await btree->initBTreeCursor(&cur, v, PagerEventReasons::RangeRead);

			debug_printf("Verifying entire key range at version %" PRId64 "\n", v);
			Future<Void> fRangeAll = verifyRangeBTreeCursor(btree, ""_sr, "\xff\xff"_sr, v, written, pRecordsRead);
			if (serial) {
				co_await fRangeAll;
			}

			Key begin = randomKV().key;
			Key end = randomKV().key;

			debug_printf(
			    "Verifying range (%s, %s) at version %" PRId64 "\n", toString(begin).c_str(), toString(end).c_str(), v);
			Future<Void> fRangeRandom = verifyRangeBTreeCursor(btree, begin, end, v, written, pRecordsRead);
			if (serial) {
				co_await fRangeRandom;
			}

			debug_printf("Verifying seeks to each changed key at version %" PRId64 "\n", v);
			Future<Void> fSeekAll = seekAllBTreeCursor(btree, v, written, pRecordsRead);
			if (serial) {
				co_await fSeekAll;
			}

			co_await (fRangeAll && fRangeRandom && fSeekAll);

			printf("Verified version %" PRId64 "\n", v);
		}
	} catch (Error& e) {
		if (e.code() != error_code_end_of_stream) {
			throw;
		}
	}
}

// Does a random range read, doesn't trap/report errors
Future<Void> randomReader(VersionedBTree* btree, int64_t* pRecordsRead) {
	VersionedBTree::BTreeCursor cur;

	while (true) {
		co_await yield();
		if (!cur.initialized() || deterministicRandom()->random01() > .01) {
			co_await btree->initBTreeCursor(&cur, btree->getLastCommittedVersion(), PagerEventReasons::RangeRead);
		}

		KeyValue kv = randomKV(10, 0);
		co_await cur.seekGTE(kv.key);
		int c = deterministicRandom()->randomInt(0, 100);
		bool direction = deterministicRandom()->coinflip();
		while (cur.isValid() && c-- > 0) {
			++*pRecordsRead;
			if (direction) {
				co_await cur.moveNext();
			} else {
				co_await cur.movePrev();
			}
			co_await yield();
		}
	}
}

struct IntIntPair {
	IntIntPair() = default;
	IntIntPair(int k, int v) : k(k), v(v) {}
	IntIntPair(Arena& arena, const IntIntPair& toCopy) { *this = toCopy; }

	using Partial = IntIntPair;

	void updateCache(Optional<Partial> cache, Arena& arena) const {}
	struct Delta {
		bool prefixSource;
		bool deleted;
		int dk;
		int dv;

		IntIntPair apply(const IntIntPair& base, Arena& arena) { return { base.k + dk, base.v + dv }; }

		IntIntPair apply(const Partial& cache) { return cache; }

		IntIntPair apply(Arena& arena, const IntIntPair& base, Optional<Partial>& cache) {
			cache = IntIntPair(base.k + dk, base.v + dv);
			return cache.get();
		}

		void setPrefixSource(bool val) { prefixSource = val; }

		bool getPrefixSource() const { return prefixSource; }

		void setDeleted(bool val) { deleted = val; }

		bool getDeleted() const { return deleted; }

		int size() const { return sizeof(Delta); }

		std::string toString() const {
			return format(
			    "DELTA{prefixSource=%d deleted=%d dk=%d(0x%x) dv=%d(0x%x)}", prefixSource, deleted, dk, dk, dv, dv);
		}
	};

	// For IntIntPair, skipLen will be in units of fields, not bytes
	int getCommonPrefixLen(const IntIntPair& other, int skip = 0) const {
		if (k == other.k) {
			if (v == other.v) {
				return 2;
			}
			return 1;
		}
		return 0;
	}

	int compare(const IntIntPair& rhs, int skip = 0) const {
		if (skip == 2) {
			return 0;
		}
		int cmp = (skip > 0) ? 0 : (k - rhs.k);

		if (cmp == 0) {
			cmp = v - rhs.v;
		}
		return cmp;
	}

	bool operator==(const IntIntPair& rhs) const { return compare(rhs) == 0; }
	bool operator!=(const IntIntPair& rhs) const { return compare(rhs) != 0; }

	bool operator<(const IntIntPair& rhs) const { return compare(rhs) < 0; }
	bool operator>(const IntIntPair& rhs) const { return compare(rhs) > 0; }
	bool operator<=(const IntIntPair& rhs) const { return compare(rhs) <= 0; }
	bool operator>=(const IntIntPair& rhs) const { return compare(rhs) >= 0; }

	int deltaSize(const IntIntPair& base, int skipLen, bool worstcase) const { return sizeof(Delta); }

	int writeDelta(Delta& d, const IntIntPair& base, int commonPrefix = -1) const {
		d.prefixSource = false;
		d.deleted = false;
		d.dk = k - base.k;
		d.dv = v - base.v;
		return sizeof(Delta);
	}

	int k;
	int v;

	std::string toString() const { return format("{k=%d(0x%x) v=%d(0x%x)}", k, k, v, v); }
};

int deltaTest(RedwoodRecordRef rec, RedwoodRecordRef base) {
	std::vector<uint8_t> buf(rec.key.size() + rec.value.orDefault(StringRef()).size() + 20);
	RedwoodRecordRef::Delta& d = *(RedwoodRecordRef::Delta*)&buf.front();

	Arena mem;
	int expectedSize = rec.deltaSize(base, 0, false);
	int deltaSize = rec.writeDelta(d, base);
	RedwoodRecordRef decoded = d.apply(base, mem);

	if (decoded != rec || expectedSize != deltaSize || d.size() != deltaSize) {
		printf("\n");
		printf("Base:                %s\n", base.toString().c_str());
		printf("Record:              %s\n", rec.toString().c_str());
		printf("Decoded:             %s\n", decoded.toString().c_str());
		printf("deltaSize():         %d\n", expectedSize);
		printf("writeDelta():        %d\n", deltaSize);
		printf("d.size():            %d\n", d.size());
		printf("DeltaToString:       %s\n", d.toString().c_str());
		printf("RedwoodRecordRef::Delta test failure!\n");
		ASSERT(false);
	}

	return deltaSize;
}

RedwoodRecordRef randomRedwoodRecordRef(const std::string& keyBuffer, const std::string& valueBuffer) {
	RedwoodRecordRef rec;
	rec.key = StringRef((uint8_t*)keyBuffer.data(), deterministicRandom()->randomInt(0, keyBuffer.size()));
	if (deterministicRandom()->coinflip()) {
		rec.value = StringRef((uint8_t*)valueBuffer.data(), deterministicRandom()->randomInt(0, valueBuffer.size()));
	}

	return rec;
}

void RedwoodMetrics::getFields(TraceEvent* e, std::string* s, bool skipZeroes) {
	std::pair<const char*, unsigned int> metrics[] = { { "BTreePreload", metric.btreeLeafPreload },
		                                               { "BTreePreloadExt", metric.btreeLeafPreloadExt },
		                                               { "", 0 },
		                                               { "OpSet", metric.opSet },
		                                               { "OpSetKeyBytes", metric.opSetKeyBytes },
		                                               { "OpSetValueBytes", metric.opSetValueBytes },
		                                               { "OpClear", metric.opClear },
		                                               { "OpClearKey", metric.opClearKey },
		                                               { "", 0 },
		                                               { "OpGet", metric.opGet },
		                                               { "OpGetRange", metric.opGetRange },
		                                               { "OpCommit", metric.opCommit },
		                                               { "", 0 },
		                                               { "PagerDiskWrite", metric.pagerDiskWrite },
		                                               { "PagerDiskRead", metric.pagerDiskRead },
		                                               { "PagerCacheHit", metric.pagerCacheHit },
		                                               { "PagerCacheMiss", metric.pagerCacheMiss },
		                                               { "", 0 },
		                                               { "PagerProbeHit", metric.pagerProbeHit },
		                                               { "PagerProbeMiss", metric.pagerProbeMiss },
		                                               { "PagerEvictUnhit", metric.pagerEvictUnhit },
		                                               { "PagerEvictFail", metric.pagerEvictFail },
		                                               { "", 0 },
		                                               { "PagerRemapFree", metric.pagerRemapFree },
		                                               { "PagerRemapCopy", metric.pagerRemapCopy },
		                                               { "PagerRemapSkip", metric.pagerRemapSkip },
		                                               { "", 0 } };

	double elapsed = now() - startTime;
	if (elapsed == 0) {
		return;
	}

	if (e != nullptr) {
		for (auto& m : metrics) {
			char c = m.first[0];
			if (c != 0 && (!skipZeroes || m.second != 0)) {
				e->detail(m.first, m.second);
			}
		}
		levels[0].metrics.events.toTraceEvent(e, 0);
	}

	if (s != nullptr) {
		for (auto& m : metrics) {
			if (*m.first == '\0') {
				*s += "\n";
			} else if (!skipZeroes || m.second != 0) {
				*s += format("%-15s %-8u %8" PRId64 "/s  ", m.first, m.second, int64_t(m.second / elapsed));
			}
		}
		*s += levels[0].metrics.events.toString(0, elapsed);
	}

	auto const& evictor = DWALPager::PageCacheT::Evictor::getEvictor();

	std::pair<const char*, int64_t> cacheMetrics[] = { { "PageCacheCount", evictor->getCountUsed() },
		                                               { "PageCacheMoved", evictor->getCountMoved() },
		                                               { "PageCacheSize", evictor->getSizeUsed() },
		                                               { "DecodeCacheSize", evictor->reservedSize } };

	if (e != nullptr) {
		for (auto& m : cacheMetrics) {
			e->detail(m.first, m.second);
		}
	}

	if (s != nullptr) {
		for (auto& m : cacheMetrics) {
			*s += format("%-15s %-14" PRId64 "       ", m.first, m.second);
		}
		*s += "\n";
	}

	for (int i = 1; i < btreeLevels + 1; ++i) {
		auto& metric = levels[i].metrics;

		std::pair<const char*, unsigned int> metrics[] = {
			{ "PageBuild", metric.pageBuild },
			{ "PageBuildExt", metric.pageBuildExt },
			{ "PageModify", metric.pageModify },
			{ "PageModifyExt", metric.pageModifyExt },
			{ "", 0 },
			{ "PageRead", metric.pageRead },
			{ "PageReadExt", metric.pageReadExt },
			{ "PageCommitStart", metric.pageCommitStart },
			{ "", 0 },
			{ "LazyClearInt", metric.lazyClearRequeue },
			{ "LazyClearIntExt", metric.lazyClearRequeueExt },
			{ "LazyClear", metric.lazyClearFree },
			{ "LazyClearExt", metric.lazyClearFreeExt },
			{ "", 0 },
			{ "ForceUpdate", metric.forceUpdate },
			{ "DetachChild", metric.detachChild },
			{ "", 0 },
		};

		if (e != nullptr) {
			for (auto& m : metrics) {
				char c = m.first[0];
				if (c != 0 && (!skipZeroes || m.second != 0)) {
					e->detail(format("L%d%s", i, m.first + (c == '-' ? 1 : 0)), m.second);
				}
			}
			metric.events.toTraceEvent(e, i);
		}

		if (s != nullptr) {
			*s += format("\nLevel %d\n\t", i);

			for (auto& m : metrics) {
				const char* name = m.first;
				bool rate = elapsed != 0;
				if (*name == '-') {
					++name;
					rate = false;
				}

				if (*name == '\0') {
					*s += "\n\t";
				} else if (!skipZeroes || m.second != 0) {
					*s += format("%-15s %8u %8u/s  ", name, m.second, rate ? int(m.second / elapsed) : 0);
				}
			}
			*s += metric.events.toString(i, elapsed);
		}
	}
}

void RedwoodMetrics::getIOLockFields(TraceEvent* e, std::string* s) {
	if (ioLock == nullptr)
		return;

	int maxPriority = ioLock->maxPriority();

	if (e != nullptr) {
		e->detail("IOActiveTotal", ioLock->getRunnersCount());
		e->detail("IOWaitingTotal", ioLock->getWaitersCount());

		for (int priority = 0; priority <= maxPriority; ++priority) {
			e->detail(format("IOActiveP%d", priority), ioLock->getRunnersCount(priority));
			e->detail(format("IOWaitingP%d", priority), ioLock->getWaitersCount(priority));
		}
	}

	if (s != nullptr) {
		*s += "\n";
		*s += format("%-15s %-8u    ", "IOActiveTotal", ioLock->getRunnersCount());
		for (int priority = 0; priority <= maxPriority; ++priority) {
			*s += format("IOActiveP%-6d %-8u    ", priority, ioLock->getRunnersCount(priority));
		}
		*s += "\n";
		*s += format("%-15s %-8u    ", "IOWaitingTotal", ioLock->getWaitersCount());
		for (int priority = 0; priority <= maxPriority; ++priority) {
			*s += format("IOWaitingP%-5d %-8u    ", priority, ioLock->getWaitersCount(priority));
		}
	}
}

TEST_CASE("/redwood/correctness/unit/RedwoodRecordRef") {
	ASSERT(RedwoodRecordRef::Delta::LengthFormatSizes[0] == 3);
	ASSERT(RedwoodRecordRef::Delta::LengthFormatSizes[1] == 4);
	ASSERT(RedwoodRecordRef::Delta::LengthFormatSizes[2] == 6);
	ASSERT(RedwoodRecordRef::Delta::LengthFormatSizes[3] == 8);

	fmt::print("sizeof(RedwoodRecordRef) = {}\n", sizeof(RedwoodRecordRef));

	// Test pageID stuff.
	{
		LogicalPageID ids[] = { 1, 5 };
		BTreeNodeLinkRef id(ids, 2);
		RedwoodRecordRef r;
		r.setChildPage(id);
		ASSERT(r.getChildPage() == id);
		ASSERT(r.getChildPage().begin() == id.begin());

		Standalone<RedwoodRecordRef> r2 = r;
		ASSERT(r2.getChildPage() == id);
		ASSERT(r2.getChildPage().begin() != id.begin());
	}

	deltaTest(RedwoodRecordRef(""_sr, ""_sr), RedwoodRecordRef(""_sr, ""_sr));

	deltaTest(RedwoodRecordRef("abc"_sr, ""_sr), RedwoodRecordRef("abc"_sr, ""_sr));

	deltaTest(RedwoodRecordRef("abc"_sr, ""_sr), RedwoodRecordRef("abcd"_sr, ""_sr));

	deltaTest(RedwoodRecordRef("abcd"_sr, ""_sr), RedwoodRecordRef("abc"_sr, ""_sr));

	deltaTest(RedwoodRecordRef(std::string(300, 'k'), std::string(1e6, 'v')),
	          RedwoodRecordRef(std::string(300, 'k'), ""_sr));

	deltaTest(RedwoodRecordRef(""_sr, ""_sr), RedwoodRecordRef(""_sr, ""_sr));

	deltaTest(RedwoodRecordRef(""_sr, ""_sr), RedwoodRecordRef(""_sr, ""_sr));

	deltaTest(RedwoodRecordRef(""_sr, ""_sr), RedwoodRecordRef(""_sr, ""_sr));

	deltaTest(RedwoodRecordRef(""_sr, ""_sr), RedwoodRecordRef(""_sr, ""_sr));

	deltaTest(RedwoodRecordRef(""_sr, ""_sr), RedwoodRecordRef(""_sr, ""_sr));

	Arena mem;
	double start;
	uint64_t total;
	uint64_t count;
	uint64_t i;
	int64_t bytes;

	std::string keyBuffer(30000, 'k');
	std::string valueBuffer(70000, 'v');
	start = timer();
	count = 1000;
	bytes = 0;
	for (i = 0; i < count; ++i) {
		RedwoodRecordRef a = randomRedwoodRecordRef(keyBuffer, valueBuffer);
		RedwoodRecordRef b = randomRedwoodRecordRef(keyBuffer, valueBuffer);
		bytes += deltaTest(a, b);
	}
	double elapsed = timer() - start;
	printf("DeltaTest() on random large records %f M/s  %f MB/s\n", count / elapsed / 1e6, bytes / elapsed / 1e6);

	keyBuffer.resize(30);
	valueBuffer.resize(100);
	start = timer();
	count = 1e6;
	bytes = 0;
	for (i = 0; i < count; ++i) {
		RedwoodRecordRef a = randomRedwoodRecordRef(keyBuffer, valueBuffer);
		RedwoodRecordRef b = randomRedwoodRecordRef(keyBuffer, valueBuffer);
		bytes += deltaTest(a, b);
	}
	printf("DeltaTest() on random small records %f M/s  %f MB/s\n", count / elapsed / 1e6, bytes / elapsed / 1e6);

	RedwoodRecordRef rec1;
	RedwoodRecordRef rec2;

	rec1.key = "alksdfjaklsdfjlkasdjflkasdjfklajsdflk;ajsdflkajdsflkjadsf1"_sr;
	rec2.key = "alksdfjaklsdfjlkasdjflkasdjfklajsdflk;ajsdflkajdsflkjadsf234"_sr;

	start = timer();
	total = 0;
	count = 100e6;
	for (i = 0; i < count; ++i) {
		total += rec1.getCommonPrefixLen(rec2, 50);
	}
	printf("%" PRId64 " getCommonPrefixLen(skip=50) %f M/s\n", total, count / (timer() - start) / 1e6);

	start = timer();
	total = 0;
	count = 100e6;
	for (i = 0; i < count; ++i) {
		total += rec1.getCommonPrefixLen(rec2, 0);
	}
	printf("%" PRId64 " getCommonPrefixLen(skip=0) %f M/s\n", total, count / (timer() - start) / 1e6);

	char buf[1000];
	RedwoodRecordRef::Delta& d = *(RedwoodRecordRef::Delta*)buf;

	start = timer();
	total = 0;
	count = 100e6;
	int commonPrefix = rec1.getCommonPrefixLen(rec2, 0);

	for (i = 0; i < count; ++i) {
		total += rec1.writeDelta(d, rec2, commonPrefix);
	}
	printf("%" PRId64 " writeDelta(commonPrefix=%d) %f M/s\n", total, commonPrefix, count / (timer() - start) / 1e6);

	start = timer();
	total = 0;
	count = 10e6;
	for (i = 0; i < count; ++i) {
		total += rec1.writeDelta(d, rec2);
	}
	printf("%" PRId64 " writeDelta() %f M/s\n", total, count / (timer() - start) / 1e6);

	start = timer();
	total = 0;
	count = 10e6;
	for (i = 0; i < count; ++i) {
		total += rec1.compare(rec2, 0);
	}
	printf("%" PRId64 " compare(skip=0) %f M/s\n", total, count / (timer() - start) / 1e6);

	start = timer();
	total = 0;
	count = 10e6;
	for (i = 0; i < count; ++i) {
		total += rec1.compare(rec2, 50);
	}
	printf("%" PRId64 " compare(skip=50) %f M/s\n", total, count / (timer() - start) / 1e6);

	return Void();
}

TEST_CASE("Lredwood/correctness/unit/deltaTree/RedwoodRecordRef") {
	// Sanity check on delta tree node format
	ASSERT(DeltaTree2<RedwoodRecordRef>::Node::headerSize(false) == 4);
	ASSERT(DeltaTree2<RedwoodRecordRef>::Node::headerSize(true) == 8);

	const int N = deterministicRandom()->randomInt(200, 1000);

	RedwoodRecordRef prev;
	RedwoodRecordRef next("\xff\xff\xff\xff"_sr);

	Arena arena;
	std::set<RedwoodRecordRef> uniqueItems;

	// Add random items to uniqueItems until its size is N
	while (uniqueItems.size() < N) {
		std::string k = deterministicRandom()->randomAlphaNumeric(30);
		std::string v = deterministicRandom()->randomAlphaNumeric(30);
		RedwoodRecordRef rec;
		rec.key = StringRef(arena, k);
		if (deterministicRandom()->coinflip()) {
			rec.value = StringRef(arena, v);
		}
		if (!uniqueItems.contains(rec)) {
			uniqueItems.insert(rec);
		}
	}
	std::vector<RedwoodRecordRef> items(uniqueItems.begin(), uniqueItems.end());

	int bufferSize = N * 100;
	bool largeTree = bufferSize > DeltaTree<RedwoodRecordRef>::SmallSizeLimit;
	auto* tree = (DeltaTree<RedwoodRecordRef>*)new uint8_t[bufferSize];

	tree->build(bufferSize, &items[0], &items[items.size()], &prev, &next);

	printf("Count=%d  Size=%d  InitialHeight=%d  largeTree=%d\n",
	       (int)items.size(),
	       (int)tree->size(),
	       (int)tree->initialHeight,
	       largeTree);
	debug_printf("Data(%p): %s\n", tree, StringRef((uint8_t*)tree, tree->size()).toHexString().c_str());

	DeltaTree<RedwoodRecordRef>::Mirror r(tree, &prev, &next);

	// Test delete/insert behavior for each item, making no net changes
	printf("Testing seek/delete/insert for existing keys with random values\n");
	ASSERT(tree->numItems == items.size());
	for (auto rec : items) {
		// Insert existing should fail
		ASSERT(!r.insert(rec));
		ASSERT(tree->numItems == items.size());

		// Erase existing should succeed
		ASSERT(r.erase(rec));
		ASSERT(tree->numItems == items.size() - 1);

		// Erase deleted should fail
		ASSERT(!r.erase(rec));
		ASSERT(tree->numItems == items.size() - 1);

		// Insert deleted should succeed
		ASSERT(r.insert(rec));
		ASSERT(tree->numItems == items.size());

		// Insert existing should fail
		ASSERT(!r.insert(rec));
		ASSERT(tree->numItems == items.size());
	}

	DeltaTree<RedwoodRecordRef>::Cursor fwd = r.getCursor();
	DeltaTree<RedwoodRecordRef>::Cursor rev = r.getCursor();

	DeltaTree<RedwoodRecordRef, RedwoodRecordRef::DeltaValueOnly>::Mirror rValuesOnly(tree, &prev, &next);
	DeltaTree<RedwoodRecordRef, RedwoodRecordRef::DeltaValueOnly>::Cursor fwdValueOnly = rValuesOnly.getCursor();

	printf("Verifying tree contents using forward, reverse, and value-only iterators\n");
	ASSERT(fwd.moveFirst());
	ASSERT(fwdValueOnly.moveFirst());
	ASSERT(rev.moveLast());

	int i = 0;
	while (1) {
		if (fwd.get() != items[i]) {
			printf("forward iterator i=%d\n  %s found\n  %s expected\n",
			       i,
			       fwd.get().toString().c_str(),
			       items[i].toString().c_str());
			printf("Delta: %s\n", fwd.node->raw->delta(largeTree).toString().c_str());
			ASSERT(false);
		}
		if (rev.get() != items[items.size() - 1 - i]) {
			printf("reverse iterator i=%d\n  %s found\n  %s expected\n",
			       i,
			       rev.get().toString().c_str(),
			       items[items.size() - 1 - i].toString().c_str());
			printf("Delta: %s\n", rev.node->raw->delta(largeTree).toString().c_str());
			ASSERT(false);
		}
		if (fwdValueOnly.get().value != items[i].value) {
			printf("forward values-only iterator i=%d\n  %s found\n  %s expected\n",
			       i,
			       fwdValueOnly.get().toString().c_str(),
			       items[i].toString().c_str());
			printf("Delta: %s\n", fwdValueOnly.node->raw->delta(largeTree).toString().c_str());
			ASSERT(false);
		}
		++i;

		bool more = fwd.moveNext();
		ASSERT(fwdValueOnly.moveNext() == more);
		ASSERT(rev.movePrev() == more);

		ASSERT(fwd.valid() == more);
		ASSERT(fwdValueOnly.valid() == more);
		ASSERT(rev.valid() == more);

		if (!fwd.valid()) {
			break;
		}
	}
	ASSERT(i == items.size());

	{
		DeltaTree<RedwoodRecordRef>::Mirror mirror(tree, &prev, &next);
		DeltaTree<RedwoodRecordRef>::Cursor c = mirror.getCursor();

		printf("Doing 20M random seeks using the same cursor from the same mirror.\n");
		double start = timer();

		for (int i = 0; i < 20000000; ++i) {
			const RedwoodRecordRef& query = items[deterministicRandom()->randomInt(0, items.size())];
			if (!c.seekLessThanOrEqual(query)) {
				printf("Not found!  query=%s\n", query.toString().c_str());
				ASSERT(false);
			}
			if (c.get() != query) {
				printf("Found incorrect node!  query=%s  found=%s\n",
				       query.toString().c_str(),
				       c.get().toString().c_str());
				ASSERT(false);
			}
		}
		double elapsed = timer() - start;
		printf("Elapsed %f\n", elapsed);
	}

	{
		printf("Doing 5M random seeks using 10k random cursors, each from a different mirror.\n");
		double start = timer();
		std::vector<DeltaTree<RedwoodRecordRef>::Mirror*> mirrors;
		std::vector<DeltaTree<RedwoodRecordRef>::Cursor> cursors;
		for (int i = 0; i < 10000; ++i) {
			mirrors.push_back(new DeltaTree<RedwoodRecordRef>::Mirror(tree, &prev, &next));
			cursors.push_back(mirrors.back()->getCursor());
		}

		for (int i = 0; i < 5000000; ++i) {
			const RedwoodRecordRef& query = items[deterministicRandom()->randomInt(0, items.size())];
			DeltaTree<RedwoodRecordRef>::Cursor& c = cursors[deterministicRandom()->randomInt(0, cursors.size())];
			if (!c.seekLessThanOrEqual(query)) {
				printf("Not found!  query=%s\n", query.toString().c_str());
				ASSERT(false);
			}
			if (c.get() != query) {
				printf("Found incorrect node!  query=%s  found=%s\n",
				       query.toString().c_str(),
				       c.get().toString().c_str());
				ASSERT(false);
			}
		}
		double elapsed = timer() - start;
		printf("Elapsed %f\n", elapsed);
	}

	return Void();
}

TEST_CASE("Lredwood/correctness/unit/deltaTree/RedwoodRecordRef2") {
	// Sanity check on delta tree node format
	ASSERT(DeltaTree2<RedwoodRecordRef>::Node::headerSize(false) == 4);
	ASSERT(DeltaTree2<RedwoodRecordRef>::Node::headerSize(true) == 8);
	ASSERT(sizeof(DeltaTree2<RedwoodRecordRef>::DecodedNode) == 28);

	const int N = deterministicRandom()->randomInt(200, 1000);

	RedwoodRecordRef prev;
	RedwoodRecordRef next("\xff\xff\xff\xff"_sr);

	Arena arena;
	std::set<RedwoodRecordRef> uniqueItems;

	// Add random items to uniqueItems until its size is N
	while (uniqueItems.size() < N) {
		std::string k = deterministicRandom()->randomAlphaNumeric(30);
		std::string v = deterministicRandom()->randomAlphaNumeric(30);
		RedwoodRecordRef rec;
		rec.key = StringRef(arena, k);
		if (deterministicRandom()->coinflip()) {
			rec.value = StringRef(arena, v);
		}
		if (!uniqueItems.contains(rec)) {
			uniqueItems.insert(rec);
		}
	}
	std::vector<RedwoodRecordRef> items(uniqueItems.begin(), uniqueItems.end());

	int bufferSize = N * 100;
	bool largeTree = bufferSize > DeltaTree2<RedwoodRecordRef>::SmallSizeLimit;
	auto* tree = (DeltaTree2<RedwoodRecordRef>*)new uint8_t[bufferSize];

	tree->build(bufferSize, &items[0], &items[items.size()], &prev, &next);

	printf("Count=%d  Size=%d  InitialHeight=%d  largeTree=%d\n",
	       (int)items.size(),
	       (int)tree->size(),
	       (int)tree->initialHeight,
	       largeTree);
	debug_printf("Data(%p): %s\n", tree, StringRef((uint8_t*)tree, tree->size()).toHexString().c_str());

	DeltaTree2<RedwoodRecordRef>::Cursor c(makeReference<DeltaTree2<RedwoodRecordRef>::DecodeCache>(prev, next), tree);

	// Test delete/insert behavior for each item, making no net changes
	printf("Testing seek/delete/insert for existing keys with random values\n");
	ASSERT(tree->numItems == items.size());
	for (auto rec : items) {
		// Insert existing should fail
		ASSERT(!c.insert(rec));
		ASSERT(tree->numItems == items.size());

		// Erase existing should succeed
		ASSERT(c.erase(rec));
		ASSERT(tree->numItems == items.size() - 1);

		// Erase deleted should fail
		ASSERT(!c.erase(rec));
		ASSERT(tree->numItems == items.size() - 1);

		// Insert deleted should succeed
		ASSERT(c.insert(rec));
		ASSERT(tree->numItems == items.size());

		// Insert existing should fail
		ASSERT(!c.insert(rec));
		ASSERT(tree->numItems == items.size());
	}

	DeltaTree2<RedwoodRecordRef>::Cursor fwd = c;
	DeltaTree2<RedwoodRecordRef>::Cursor rev = c;

	DeltaTree2<RedwoodRecordRef, RedwoodRecordRef::DeltaValueOnly>::Cursor fwdValueOnly(
	    makeReference<DeltaTree2<RedwoodRecordRef, RedwoodRecordRef::DeltaValueOnly>::DecodeCache>(prev, next),
	    (DeltaTree2<RedwoodRecordRef, RedwoodRecordRef::DeltaValueOnly>*)tree);

	printf("Verifying tree contents using forward, reverse, and value-only iterators\n");
	ASSERT(fwd.moveFirst());
	ASSERT(fwdValueOnly.moveFirst());
	ASSERT(rev.moveLast());

	int i = 0;
	while (1) {
		if (fwd.get() != items[i]) {
			printf("forward iterator i=%d\n  %s found\n  %s expected\n",
			       i,
			       fwd.get().toString().c_str(),
			       items[i].toString().c_str());
			printf("Cursor: %s\n", fwd.toString().c_str());
			ASSERT(false);
		}
		if (rev.get() != items[items.size() - 1 - i]) {
			printf("reverse iterator i=%d\n  %s found\n  %s expected\n",
			       i,
			       rev.get().toString().c_str(),
			       items[items.size() - 1 - i].toString().c_str());
			printf("Cursor: %s\n", rev.toString().c_str());
			ASSERT(false);
		}
		if (fwdValueOnly.get().value != items[i].value) {
			printf("forward values-only iterator i=%d\n  %s found\n  %s expected\n",
			       i,
			       fwdValueOnly.get().toString().c_str(),
			       items[i].toString().c_str());
			printf("Cursor: %s\n", fwdValueOnly.toString().c_str());
			ASSERT(false);
		}
		++i;

		bool more = fwd.moveNext();
		ASSERT(fwdValueOnly.moveNext() == more);
		ASSERT(rev.movePrev() == more);

		ASSERT(fwd.valid() == more);
		ASSERT(fwdValueOnly.valid() == more);
		ASSERT(rev.valid() == more);

		if (!fwd.valid()) {
			break;
		}
	}
	ASSERT(i == items.size());

	{
		DeltaTree2<RedwoodRecordRef>::Cursor c(makeReference<DeltaTree2<RedwoodRecordRef>::DecodeCache>(prev, next),
		                                       tree);

		printf("Doing 20M random seeks using the same cursor from the same mirror.\n");
		double start = timer();

		for (int i = 0; i < 20000000; ++i) {
			const RedwoodRecordRef& query = items[deterministicRandom()->randomInt(0, items.size())];
			if (!c.seekLessThanOrEqual(query)) {
				printf("Not found!  query=%s\n", query.toString().c_str());
				ASSERT(false);
			}
			if (c.get() != query) {
				printf("Found incorrect node!  query=%s  found=%s\n",
				       query.toString().c_str(),
				       c.get().toString().c_str());
				ASSERT(false);
			}
		}
		double elapsed = timer() - start;
		printf("Elapsed %f\n", elapsed);
	}

	// {
	// 	printf("Doing 5M random seeks using 10k random cursors, each from a different mirror.\n");
	// 	double start = timer();
	// 	std::vector<DeltaTree2<RedwoodRecordRef>::Mirror*> mirrors;
	// 	std::vector<DeltaTree2<RedwoodRecordRef>::Cursor> cursors;
	// 	for (int i = 0; i < 10000; ++i) {
	// 		mirrors.push_back(new DeltaTree2<RedwoodRecordRef>::Mirror(tree, &prev, &next));
	// 		cursors.push_back(mirrors.back()->getCursor());
	// 	}

	// 	for (int i = 0; i < 5000000; ++i) {
	// 		const RedwoodRecordRef& query = items[deterministicRandom()->randomInt(0, items.size())];
	// 		DeltaTree2<RedwoodRecordRef>::Cursor& c = cursors[deterministicRandom()->randomInt(0, cursors.size())];
	// 		if (!c.seekLessThanOrEqual(query)) {
	// 			printf("Not found!  query=%s\n", query.toString().c_str());
	// 			ASSERT(false);
	// 		}
	// 		if (c.get() != query) {
	// 			printf("Found incorrect node!  query=%s  found=%s\n",
	// 			       query.toString().c_str(),
	// 			       c.get().toString().c_str());
	// 			ASSERT(false);
	// 		}
	// 	}
	// 	double elapsed = timer() - start;
	// 	printf("Elapsed %f\n", elapsed);
	// }

	return Void();
}

TEST_CASE("Lredwood/correctness/unit/deltaTree/IntIntPair") {
	const int N = 200;
	IntIntPair lowerBound = { 0, 0 };
	IntIntPair upperBound = { 1000, 1000 };

	std::function<IntIntPair()> randomPair = [&]() {
		// Generate a pair >= lowerBound and < upperBound
		int k = deterministicRandom()->randomInt(lowerBound.k, upperBound.k + 1);
		int v = deterministicRandom()->randomInt(lowerBound.v, upperBound.v);

		// Only generate even values so the tests below can approach and find each
		// key with a directional seek of the adjacent absent value on either side.
		v -= v % 2;

		return IntIntPair(k, v);
	};

	// Build a set of N unique items, where no consecutive items are in the set, a requirement of the seek behavior
	// tests.
	std::set<IntIntPair> uniqueItems;
	while (uniqueItems.size() < N) {
		IntIntPair p = randomPair();
		auto nextP = p; // also check if next highest/lowest key is not in set
		nextP.v++;
		auto prevP = p;
		prevP.v--;
		if (!uniqueItems.contains(p) && !uniqueItems.contains(nextP) && !uniqueItems.contains(prevP)) {
			uniqueItems.insert(p);
		}
	}

	// Build tree of items
	std::vector<IntIntPair> items(uniqueItems.begin(), uniqueItems.end());
	int bufferSize = N * 2 * 30;

	auto* tree = (DeltaTree<IntIntPair>*)new uint8_t[bufferSize];
	int builtSize = tree->build(bufferSize, &items[0], &items[items.size()], &lowerBound, &upperBound);
	ASSERT(builtSize <= bufferSize);
	DeltaTree<IntIntPair>::Mirror r(tree, &lowerBound, &upperBound);

	auto* tree2 = (DeltaTree2<IntIntPair>*)new uint8_t[bufferSize];
	int builtSize2 = tree2->build(bufferSize, &items[0], &items[0] + items.size(), &lowerBound, &upperBound);
	ASSERT(builtSize2 <= bufferSize);
	auto cache = makeReference<DeltaTree2<IntIntPair>::DecodeCache>(lowerBound, upperBound);
	DeltaTree2<IntIntPair>::Cursor cur2(cache, tree2);

	auto printItems = [&] {
		for (int k = 0; k < items.size(); ++k) {
			debug_printf("%d/%zu %s\n", k + 1, items.size(), items[k].toString().c_str());
		}
	};

	auto printTrees = [&] {
		printf("DeltaTree: Count=%d  Size=%d  InitialHeight=%d  MaxHeight=%d\n",
		       (int)tree->numItems,
		       (int)tree->size(),
		       (int)tree->initialHeight,
		       (int)tree->maxHeight);
		debug_printf("Data(%p): %s\n", tree, StringRef((uint8_t*)tree, tree->size()).toHexString().c_str());

		printf("DeltaTree2: Count=%d  Size=%d  InitialHeight=%d  MaxHeight=%d\n",
		       (int)tree2->numItems,
		       (int)tree2->size(),
		       (int)tree2->initialHeight,
		       (int)tree2->maxHeight);
		debug_printf("Data(%p): %s\n", tree2, StringRef((uint8_t*)tree2, tree2->size()).toHexString().c_str());
	};

	// Iterate through items and tree forward and backward, verifying tree contents.
	auto scanAndVerify = [&]() {
		printf("Verify DeltaTree contents.\n");

		DeltaTree<IntIntPair>::Cursor fwd = r.getCursor();
		DeltaTree<IntIntPair>::Cursor rev = r.getCursor();
		ASSERT(fwd.moveFirst());
		ASSERT(rev.moveLast());

		for (int i = 0; i < items.size(); ++i) {
			if (fwd.get() != items[i]) {
				printItems();
				printf("forward iterator i=%d\n  %s found\n  %s expected\n",
				       i,
				       fwd.get().toString().c_str(),
				       items[i].toString().c_str());
				ASSERT(false);
			}
			if (rev.get() != items[items.size() - 1 - i]) {
				printItems();
				printf("reverse iterator i=%d\n  %s found\n  %s expected\n",
				       i,
				       rev.get().toString().c_str(),
				       items[items.size() - 1 - i].toString().c_str());
				ASSERT(false);
			}

			// Advance iterator, check scanning cursors for correct validity state
			int j = i + 1;
			bool end = j == items.size();

			ASSERT(fwd.moveNext() == !end);
			ASSERT(rev.movePrev() == !end);
			ASSERT(fwd.valid() == !end);
			ASSERT(rev.valid() == !end);

			if (end) {
				break;
			}
		}
	};

	// Iterate through items and tree forward and backward, verifying tree contents.
	auto scanAndVerify2 = [&]() {
		printf("Verify DeltaTree2 contents.\n");

		DeltaTree2<IntIntPair>::Cursor fwd(cache, tree2);
		DeltaTree2<IntIntPair>::Cursor rev(cache, tree2);

		ASSERT(fwd.moveFirst());
		ASSERT(rev.moveLast());

		for (int i = 0; i < items.size(); ++i) {
			if (fwd.get() != items[i]) {
				printItems();
				printf("forward iterator i=%d\n  %s found\n  %s expected\n",
				       i,
				       fwd.get().toString().c_str(),
				       items[i].toString().c_str());
				ASSERT(false);
			}
			if (rev.get() != items[items.size() - 1 - i]) {
				printItems();
				printf("reverse iterator i=%d\n  %s found\n  %s expected\n",
				       i,
				       rev.get().toString().c_str(),
				       items[items.size() - 1 - i].toString().c_str());
				ASSERT(false);
			}

			// Advance iterator, check scanning cursors for correct validity state
			int j = i + 1;
			bool end = j == items.size();

			ASSERT(fwd.moveNext() == !end);
			ASSERT(rev.movePrev() == !end);
			ASSERT(fwd.valid() == !end);
			ASSERT(rev.valid() == !end);

			if (end) {
				break;
			}
		}
	};

	printItems();
	printTrees();

	// Verify tree contents
	scanAndVerify();
	scanAndVerify2();

	// Grow uniqueItems until tree is full, adding half of new items to toDelete
	std::vector<IntIntPair> toDelete;
	int maxInsert = 9999999;
	bool shouldBeFull = false;
	while (maxInsert-- > 0) {
		IntIntPair p = randomPair();
		// Insert record if it, its predecessor, and its successor are not present.
		// Test data is intentionally sparse to test finding each record with a directional
		// seek from each adjacent possible but not present record.
		if (!uniqueItems.contains(p) && !uniqueItems.contains(IntIntPair(p.k, p.v - 1)) &&
		    !uniqueItems.contains(IntIntPair(p.k, p.v + 1))) {
			if (!cur2.insert(p)) {
				shouldBeFull = true;
				break;
			};
			ASSERT(r.insert(p));
			uniqueItems.insert(p);
			if (deterministicRandom()->coinflip()) {
				toDelete.push_back(p);
			}
			// printf("Inserted %s  size=%d\n", items.back().toString().c_str(), tree->size());
		}
	}

	// If the tree refused to insert an item, the count should be at least 2*N
	ASSERT(!shouldBeFull || tree->numItems > 2 * N);
	ASSERT(tree->size() <= bufferSize);

	// Update items vector
	items = std::vector<IntIntPair>(uniqueItems.begin(), uniqueItems.end());

	printItems();
	printTrees();

	// Verify tree contents
	scanAndVerify();
	scanAndVerify2();

	// Create a new mirror, decoding the tree from scratch since insert() modified both the tree and the mirror
	r = DeltaTree<IntIntPair>::Mirror(tree, &lowerBound, &upperBound);
	cache->clear();
	scanAndVerify();
	scanAndVerify2();

	// For each randomly selected new item to be deleted, delete it from the DeltaTree2 and from uniqueItems
	printf("Deleting some items\n");
	for (auto p : toDelete) {
		uniqueItems.erase(p);

		DeltaTree<IntIntPair>::Cursor c = r.getCursor();
		ASSERT(c.seekLessThanOrEqual(p));
		c.erase();

		ASSERT(cur2.seekLessThanOrEqual(p));
		cur2.erase();
	}
	// Update items vector
	items = std::vector<IntIntPair>(uniqueItems.begin(), uniqueItems.end());

	printItems();
	printTrees();

	// Verify tree contents after deletions
	scanAndVerify();
	scanAndVerify2();

	printf("Verifying insert/erase behavior for existing items\n");
	// Test delete/insert behavior for each item, making no net changes
	for (auto p : items) {
		// Insert existing should fail
		ASSERT(!r.insert(p));
		ASSERT(!cur2.insert(p));

		// Erase existing should succeed
		ASSERT(r.erase(p));
		ASSERT(cur2.erase(p));

		// Erase deleted should fail
		ASSERT(!r.erase(p));
		ASSERT(!cur2.erase(p));

		// Insert deleted should succeed
		ASSERT(r.insert(p));
		ASSERT(cur2.insert(p));

		// Insert existing should fail
		ASSERT(!r.insert(p));
		ASSERT(!cur2.insert(p));
	}

	printItems();
	printTrees();

	// Tree contents should still match items vector
	scanAndVerify();
	scanAndVerify2();

	printf("Verifying seek behaviors\n");
	DeltaTree<IntIntPair>::Cursor s = r.getCursor();
	DeltaTree2<IntIntPair>::Cursor s2(cache, tree2);

	// SeekLTE to each element
	for (int i = 0; i < items.size(); ++i) {
		IntIntPair p = items[i];
		IntIntPair q = p;

		ASSERT(s.seekLessThanOrEqual(q));
		if (s.get() != p) {
			printItems();
			printf("seekLessThanOrEqual(%s) found %s expected %s\n",
			       q.toString().c_str(),
			       s.get().toString().c_str(),
			       p.toString().c_str());
			ASSERT(false);
		}

		ASSERT(s2.seekLessThanOrEqual(q));
		if (s2.get() != p) {
			printItems();
			printf("seekLessThanOrEqual(%s) found %s expected %s\n",
			       q.toString().c_str(),
			       s2.get().toString().c_str(),
			       p.toString().c_str());
			ASSERT(false);
		}
	}

	// SeekGTE to each element
	for (int i = 0; i < items.size(); ++i) {
		IntIntPair p = items[i];
		IntIntPair q = p;

		ASSERT(s.seekGreaterThanOrEqual(q));
		if (s.get() != p) {
			printItems();
			printf("seekGreaterThanOrEqual(%s) found %s expected %s\n",
			       q.toString().c_str(),
			       s.get().toString().c_str(),
			       p.toString().c_str());
			ASSERT(false);
		}

		ASSERT(s2.seekGreaterThanOrEqual(q));
		if (s2.get() != p) {
			printItems();
			printf("seekGreaterThanOrEqual(%s) found %s expected %s\n",
			       q.toString().c_str(),
			       s2.get().toString().c_str(),
			       p.toString().c_str());
			ASSERT(false);
		}
	}

	// SeekLTE to the next possible int pair value after each element to make sure the base element is found
	// Assumes no consecutive items are present in the set
	for (int i = 0; i < items.size(); ++i) {
		IntIntPair p = items[i];
		IntIntPair q = p;
		q.v++;

		ASSERT(s.seekLessThanOrEqual(q));
		if (s.get() != p) {
			printItems();
			printf("seekLessThanOrEqual(%s) found %s expected %s\n",
			       q.toString().c_str(),
			       s.get().toString().c_str(),
			       p.toString().c_str());
			ASSERT(false);
		}

		ASSERT(s2.seekLessThanOrEqual(q));
		if (s2.get() != p) {
			printItems();
			printf("seekLessThanOrEqual(%s) found %s expected %s\n",
			       q.toString().c_str(),
			       s2.get().toString().c_str(),
			       p.toString().c_str());
			ASSERT(false);
		}
	}

	// SeekGTE to the previous possible int pair value after each element to make sure the base element is found
	// Assumes no consecutive items are present in the set
	for (int i = 0; i < items.size(); ++i) {
		IntIntPair p = items[i];
		IntIntPair q = p;
		q.v--;

		ASSERT(s.seekGreaterThanOrEqual(q));
		if (s.get() != p) {
			printItems();
			printf("seekGreaterThanOrEqual(%s) found %s expected %s\n",
			       q.toString().c_str(),
			       s.get().toString().c_str(),
			       p.toString().c_str());
			ASSERT(false);
		}

		ASSERT(s2.seekGreaterThanOrEqual(q));
		if (s2.get() != p) {
			printItems();
			printf("seekGreaterThanOrEqual(%s) found %s expected %s\n",
			       q.toString().c_str(),
			       s2.get().toString().c_str(),
			       p.toString().c_str());
			ASSERT(false);
		}
	}

	// SeekLTE to each element N times, using every element as a hint
	for (int i = 0; i < items.size(); ++i) {
		IntIntPair p = items[i];
		IntIntPair q = p;
		for (int j = 0; j < items.size(); ++j) {
			ASSERT(s.seekLessThanOrEqual(items[j]));
			ASSERT(s.seekLessThanOrEqual(q, 0, &s));
			if (s.get() != p) {
				printItems();
				printf("i=%d  j=%d\n", i, j);
				printf("seekLessThanOrEqual(%s) found %s expected %s\n",
				       q.toString().c_str(),
				       s.get().toString().c_str(),
				       p.toString().c_str());
				ASSERT(false);
			}
		}
	}

	// SeekLTE to each element's next possible value, using each element as a hint
	// Assumes no consecutive items are present in the set
	for (int i = 0; i < items.size(); ++i) {
		IntIntPair p = items[i];
		IntIntPair q = p;
		q.v++;
		for (int j = 0; j < items.size(); ++j) {
			ASSERT(s.seekLessThanOrEqual(items[j]));
			ASSERT(s.seekLessThanOrEqual(q, 0, &s));
			if (s.get() != p) {
				printItems();
				printf("i=%d  j=%d\n", i, j);
				ASSERT(false);
			}
		}
	}

	auto skipSeekPerformance = [&](int jumpMax, bool old, bool useHint, int count) {
		// Skip to a series of increasing items, jump by up to jumpMax units forward in the
		// items, wrapping around to 0.
		double start = timer();
		s.moveFirst();
		auto first = s;
		int pos = 0;
		for (int c = 0; c < count; ++c) {
			int jump = deterministicRandom()->randomInt(0, jumpMax);
			int newPos = pos + jump;
			if (newPos >= items.size()) {
				pos = 0;
				newPos = jump;
				s = first;
			}
			IntIntPair q = items[newPos];
			++q.v;
			if (old) {
				if (useHint) {
					s.seekLessThanOrEqualOld(q, 0, &s, newPos - pos);
				} else {
					s.seekLessThanOrEqualOld(q, 0, nullptr, 0);
				}
			} else {
				if (useHint) {
					s.seekLessThanOrEqual(q, 0, &s, newPos - pos);
				} else {
					s.seekLessThanOrEqual(q);
				}
			}
			pos = newPos;
		}
		double elapsed = timer() - start;
		fmt::print("Seek/skip test, count={0} jumpMax={1}, items={2}, oldSeek={3} useHint={4}:  Elapsed {5} seconds "
		           "{6:.2f} M/s\n",
		           count,
		           jumpMax,
		           items.size(),
		           old,
		           useHint,
		           elapsed,
		           double(count) / elapsed / 1e6);
	};

	auto skipSeekPerformance2 = [&](int jumpMax, bool old, bool useHint, int count) {
		// Skip to a series of increasing items, jump by up to jumpMax units forward in the
		// items, wrapping around to 0.
		double start = timer();
		s2.moveFirst();
		auto first = s2;
		int pos = 0;
		for (int c = 0; c < count; ++c) {
			int jump = deterministicRandom()->randomInt(0, jumpMax);
			int newPos = pos + jump;
			if (newPos >= items.size()) {
				pos = 0;
				newPos = jump;
				s2 = first;
			}
			IntIntPair q = items[newPos];
			++q.v;
			if (!old && !useHint) {
				s2.seekLessThanOrEqual(q);
			}
			pos = newPos;
		}
		double elapsed = timer() - start;
		fmt::print("DeltaTree2 Seek/skip test, count={0} jumpMax={1}, items={2}, oldSeek={3} useHint={4}:  Elapsed {5} "
		           "seconds  "
		           "{6:.2f} M/s\n",
		           count,
		           jumpMax,
		           items.size(),
		           old,
		           useHint,
		           elapsed,
		           double(count) / elapsed / 1e6);
	};

	// Compare seeking to nearby elements with and without hints, using the old and new SeekLessThanOrEqual methods.
	// TODO:  Once seekLessThanOrEqual() with a hint is as fast as seekLessThanOrEqualOld, remove it.
	skipSeekPerformance(8, false, false, 80e6);
	skipSeekPerformance2(8, false, false, 80e6);
	skipSeekPerformance(8, true, false, 80e6);
	skipSeekPerformance(8, true, true, 80e6);
	skipSeekPerformance(8, false, true, 80e6);

	// Repeatedly seek for one of a set of pregenerated random pairs and time it.
	std::vector<IntIntPair> randomPairs;
	randomPairs.reserve(10 * static_cast<size_t>(N));
	for (int i = 0; i < 10 * N; ++i) {
		randomPairs.push_back(randomPair());
	}

	// Random seeks
	double start = timer();
	for (int i = 0; i < 20000000; ++i) {
		IntIntPair p = randomPairs[i % randomPairs.size()];
		// Verify the result is less than or equal, and if seek fails then p must be lower than lowest (first) item
		if (!s.seekLessThanOrEqual(p)) {
			if (p >= items.front()) {
				printf("Seek failed!  query=%s  front=%s\n", p.toString().c_str(), items.front().toString().c_str());
				ASSERT(false);
			}
		} else if (s.get() > p) {
			printf("Found incorrect node!  query=%s  found=%s\n", p.toString().c_str(), s.get().toString().c_str());
			ASSERT(false);
		}
	}
	double elapsed = timer() - start;
	printf("Random seek test: Elapsed %f\n", elapsed);

	return Void();
}

struct ReallySimpleCounter {
	ReallySimpleCounter() : x(0), t(timer()), start(t), xt(0) {}
	void operator+=(int n) { x += n; }
	void operator++() { x++; }
	int64_t get() { return x; }
	double rate() {
		double t2 = timer();
		int r = (x - xt) / (t2 - t);
		xt = x;
		t = t2;
		return r;
	}
	double avgRate() { return x / (timer() - start); }
	int64_t x;
	double t;
	double start;
	int64_t xt;
	std::string toString() { return format("%" PRId64 "/%.2f/%.2f", x, rate() / 1e6, avgRate() / 1e6); }
};

TEST_CASE(":/redwood/performance/mutationBuffer") {
	// This test uses pregenerated short random keys
	int count = 10e6;

	printf("Generating %d strings...\n", count);
	Arena arena;
	std::vector<KeyRef> strings;
	while (strings.size() < count) {
		strings.push_back(randomString(arena, 5));
	}

	fmt::print("Inserting {} elements and then finding each string...\n", count);
	double start = timer();
	VersionedBTree::MutationBuffer m;
	for (int i = 0; i < count; ++i) {
		KeyRef key = strings[i];
		auto a = m.insert(key);
		auto b = m.lower_bound(key);
		ASSERT(a == b);
		m.erase(a, b);
	}

	double elapsed = timer() - start;
	printf("count=%d elapsed=%f\n", count, elapsed);

	return Void();
}

// This test is only useful with Arena debug statements which show when aligned buffers are allocated and freed.
TEST_CASE(":/redwood/pager/ArenaPage") {
	Arena x;
	printf("Making p\n");
	auto p = makeReference<ArenaPage>(4096, 4096);
	printf("Made p=%p\n", p->data());
	printf("Clearing p\n");
	p.clear();
	printf("Making p\n");
	p = makeReference<ArenaPage>(4096, 4096);
	printf("Made p=%p\n", p->data());
	printf("Making x depend on p\n");
	x.dependsOn(p->getArena());
	printf("Clearing p\n");
	p.clear();
	printf("Clearing x\n");
	x = Arena();
	printf("Pointer should be freed\n");
	return Void();
}

namespace {

RandomKeyGenerator getDefaultKeyGenerator(int maxKeySize) {
	ASSERT(maxKeySize > 0);
	RandomKeyGenerator keyGen;
	const int maxTuples = 10;
	const int tupleSetNum = deterministicRandom()->randomInt(0, maxTuples);
	for (int i = 0; i < tupleSetNum && maxKeySize > 0; i++) {
		int subStrKeySize = deterministicRandom()->randomInt(1, std::min(maxKeySize, 100) + 1);
		maxKeySize -= subStrKeySize;
		// setSize determines the RandomKeySet cardinality, it is lower at the beginning and higher at the end.
		// Also make sure there's enough key for the test to finish.
		int setSize = deterministicRandom()->randomInt(1, 10) * (maxTuples - tupleSetNum + i);
		keyGen.addKeyGenerator(std::make_unique<RandomKeySetGenerator>(
		    RandomIntGenerator(setSize),
		    RandomStringGenerator(RandomIntGenerator(1, subStrKeySize), RandomIntGenerator(1, 254))));
	}
	if (tupleSetNum == 0 || (deterministicRandom()->coinflip() && maxKeySize > 0)) {
		keyGen.addKeyGenerator(
		    std::make_unique<RandomStringGenerator>(RandomIntGenerator(1, maxKeySize), RandomIntGenerator(1, 254)));
	}

	return keyGen;
}

double getExternalTimeoutThreshold(const UnitTestParameters& params) {
#if defined(USE_SANITIZER)
	double ret = params.getDouble("maxRunTimeSanitizerModeWallTime").orDefault(800);
#else
	double ret = params.getDouble("maxRunTimeWallTime").orDefault(250);
#endif

#if VALGRIND
	ret *= 20;
#endif
	return ret;
}

Future<Void> commitAndReportCorrectnessProgress(
    VersionedBTree* btree,
    Version version,
    int64_t* totalPageOps,
    int64_t maxPageOps,
    std::map<std::pair<std::string, Version>, Optional<std::string>>* written,
    int maxVerificationMapEntries,
    int64_t* totalRecordsRead,
    int64_t maxRecordsRead,
    PromiseStream<Version> committedVersions) {
	co_await btree->commit(version);

	// Update pager ops before clearing metrics
	*totalPageOps += g_redwoodMetrics.pageOps();
	fmt::print("Committed {0} PageOps {1}/{2} ({3:.2f}%)  VerificationMapEntries {4}/{5} ({6:.2f}%)  "
	           "RecordsRead {7}/{8} ({9:.2f}%)\n",
	           toString(version).c_str(),
	           *totalPageOps,
	           maxPageOps,
	           *totalPageOps * 100.0 / maxPageOps,
	           written->size(),
	           maxVerificationMapEntries,
	           written->size() * 100.0 / maxVerificationMapEntries,
	           *totalRecordsRead,
	           maxRecordsRead,
	           *totalRecordsRead * 100.0 / maxRecordsRead);
	printf("Committed:\n%s\n", g_redwoodMetrics.toString(true).c_str());

	// Notify the background verifier that version is committed and therefore readable
	committedVersions.send(version);
}

Future<Void> commitAndReportLoadProgress(VersionedBTree* btree,
                                         Version version,
                                         bool traceMetrics,
                                         int64_t keyValueBytes,
                                         int records,
                                         double* intervalStart) {
	co_await btree->commit(version);
	if (!traceMetrics) {
		printf("%s\n", g_redwoodMetrics.toString(true).c_str());
	}
	double elapsed = timer() - *intervalStart;
	printf("Committed %" PRId64 " keyValueBytes in %d records in %f seconds, %.2f MB/s\n",
	       keyValueBytes,
	       records,
	       elapsed,
	       keyValueBytes / elapsed / 1e6);
	*intervalStart = timer();
}

} // namespace

static Future<Reference<ArenaPage>> neverCompletingPageRead(Reference<ArenaPage> page) {
	co_await Future<Void>(Never());
	co_return page;
}

namespace ObjectCacheTest {

struct CacheItem {
	bool canEvict = true;
	Promise<Void> safeToEvict;

	bool evictable() const { return canEvict; }
	Future<Void> onEvictable() const { return canEvict ? Future<Void>(Void()) : safeToEvict.getFuture(); }
	Future<Void> cancel() const { return Void(); }
};

using Cache = ObjectCache<int, CacheItem>;
using Evictor = Cache::Evictor;
using Policy = Evictor::Policy;

bool cached(Cache& cache, int index) {
	// getIfExists() is the only lookup that leaves the eviction order alone
	return cache.getIfExists(index) != nullptr;
}

// Fills a 4 page cache and hits every page maxFreq times, so each page is at the top of its counter.
void fillAndHitAll(Cache& cache) {
	for (int i = 1; i <= 4; ++i) {
		cache.get(i, 10);
	}
	for (int hit = 0; hit < Evictor::maxFreq; ++hit) {
		for (int i = 1; i <= 4; ++i) {
			cache.get(i, 10);
		}
	}
}

} // namespace ObjectCacheTest

// Hits bump a counter instead of moving the page, and each unit of counter buys one pass of the front of the order.
TEST_CASE("/redwood/correctness/unit/pageCacheClock") {
	using namespace ObjectCacheTest;

	// A page hit twice outlives the pages inserted after it by one more round than a page hit once would.
	{
		Evictor evictor(30);
		evictor.setPolicy(Policy::Clock, 128);
		Cache cache(&evictor);
		cache.get(1, 10);
		cache.get(2, 10);
		cache.get(3, 10);
		cache.get(1, 10);
		cache.get(1, 10);

		cache.get(4, 10); // 1 passes once, then 2 goes
		ASSERT(cached(cache, 1) && !cached(cache, 2) && cached(cache, 3) && cached(cache, 4));
		cache.get(5, 10); // 3 goes
		ASSERT(cached(cache, 1) && !cached(cache, 3) && cached(cache, 4) && cached(cache, 5));
		cache.get(6, 10); // 1 passes a second time, then 4 goes
		ASSERT(cached(cache, 1) && !cached(cache, 4) && cached(cache, 5) && cached(cache, 6));
		cache.get(7, 10); // 5 goes
		cache.get(8, 10); // 1 has no counter left, so it goes
		ASSERT(!cached(cache, 1) && !cached(cache, 5));
		ASSERT(cached(cache, 6) && cached(cache, 7) && cached(cache, 8));
		ASSERT_EQ(evictor.getSizeUsed(), 30);
		co_await cache.clear();
		ASSERT(evictor.empty());
	}

	// The counter saturates at maxFreq, so a page hit many times is not kept forever.
	{
		Evictor evictor(20);
		evictor.setPolicy(Policy::Clock, 128);
		Cache cache(&evictor);
		cache.get(1, 10);
		cache.get(2, 10);
		for (int i = 0; i < 10; ++i) {
			cache.get(1, 10);
		}
		for (int next = 3; next <= 5; ++next) {
			cache.get(next, 10);
			ASSERT(cached(cache, 1));
		}
		cache.get(6, 10);
		ASSERT(!cached(cache, 1));
		co_await cache.clear();
		ASSERT(evictor.empty());
	}

	// Probes and noHit accesses are not hits, so they earn no second chance.
	{
		Evictor evictor(20);
		evictor.setPolicy(Policy::Clock, 128);
		Cache cache(&evictor);
		cache.get(1, 10);
		cache.get(2, 10);
		ASSERT(cache.getIfExists(1) != nullptr);
		cache.get(1, 10, true);
		cache.get(3, 10);
		ASSERT(!cached(cache, 1) && cached(cache, 2) && cached(cache, 3));
		co_await cache.clear();
		ASSERT(evictor.empty());
	}

	// A page the pager asked to evict next goes first even if it was hit, because it comes back with no counter.
	{
		Evictor evictor(30);
		evictor.setPolicy(Policy::Clock, 128);
		Cache cache(&evictor);
		cache.get(1, 10);
		cache.get(2, 10);
		cache.get(3, 10);
		cache.get(2, 10);
		cache.get(2, 10);
		cache.prioritizeEviction(2);
		cache.flushPrioritizedEvictions();
		cache.get(4, 10);
		ASSERT(!cached(cache, 2) && cached(cache, 1) && cached(cache, 3) && cached(cache, 4));
		co_await cache.clear();
		ASSERT(evictor.empty());
	}

	// An unevictable page with no counter rotates to the back and ends the call, as under Lru. One with a counter just
	// passes.
	{
		Evictor evictor(20);
		evictor.setPolicy(Policy::Clock, 128);
		Cache cache(&evictor);
		cache.get(1, 10).canEvict = false;
		cache.get(2, 10);
		evictor.sizeLimit = 10;
		ASSERT_EQ(evictor.trim(0, 1), 0);
		ASSERT_EQ(evictor.trim(0, 1), 1);
		ASSERT(cached(cache, 1) && !cached(cache, 2));

		evictor.sizeLimit = 20;
		cache.get(3, 10); // order is now 1 (pinned), 3
		cache.get(1, 10);
		evictor.sizeLimit = 10;
		ASSERT_EQ(evictor.trim(0, 1), 1);
		ASSERT(cached(cache, 1) && !cached(cache, 3));
		cache.get(1, 10).canEvict = true;
		co_await cache.clear();
		ASSERT(evictor.empty());
	}

	// Switching policy keeps every page and the accounting.
	{
		Evictor evictor(30);
		Cache cache(&evictor);
		cache.get(1, 10);
		cache.get(2, 10);
		cache.get(3, 10);
		cache.get(1, 10); // Lru moves 1 to the back
		evictor.setPolicy(Policy::Clock, 128);
		ASSERT(evictor.getPolicy() == Policy::Clock);
		ASSERT_EQ(evictor.getSizeUsed(), 30);
		ASSERT_EQ(evictor.getCountUsed(), 3);
		cache.get(2, 10); // Clock only counts it
		evictor.setPolicy(Policy::Lru, 0);
		ASSERT(evictor.getPolicy() == Policy::Lru);
		cache.get(4, 10); // order was 2, 3, 1, so 2 goes
		ASSERT(!cached(cache, 2) && cached(cache, 1) && cached(cache, 3) && cached(cache, 4));
		ASSERT_EQ(evictor.getSizeUsed(), 30);
		co_await cache.clear();
		ASSERT(evictor.empty());
	}
}

// With every page at the top of its counter, maxSecondChances decides how much of the order one trim() call walks.
TEST_CASE("/redwood/correctness/unit/pageCacheClockMaxSecondChances") {
	using namespace ObjectCacheTest;

	// Unbounded, the front passes every page maxFreq times and then comes back round to the first.
	{
		Evictor evictor(40);
		evictor.setPolicy(Policy::Clock, std::numeric_limits<uint32_t>::max());
		Cache cache(&evictor);
		fillAndHitAll(cache);
		cache.get(5, 10);
		ASSERT(!cached(cache, 1) && cached(cache, 2) && cached(cache, 3) && cached(cache, 4) && cached(cache, 5));
		co_await cache.clear();
		ASSERT(evictor.empty());
	}

	// After two second chances the front is evicted whatever its counter says, and the next call starts over.
	{
		Evictor evictor(40);
		evictor.setPolicy(Policy::Clock, 2);
		Cache cache(&evictor);
		fillAndHitAll(cache);
		cache.get(5, 10);
		ASSERT(cached(cache, 1) && cached(cache, 2) && !cached(cache, 3) && cached(cache, 4) && cached(cache, 5));
		cache.get(6, 10);
		ASSERT(cached(cache, 1) && !cached(cache, 2) && cached(cache, 4) && cached(cache, 5) && cached(cache, 6));
		co_await cache.clear();
		ASSERT(evictor.empty());
	}

	// With no second chances at all it is FIFO.
	{
		Evictor evictor(40);
		evictor.setPolicy(Policy::Clock, 0);
		Cache cache(&evictor);
		fillAndHitAll(cache);
		cache.get(5, 10);
		ASSERT(!cached(cache, 1) && cached(cache, 2) && cached(cache, 3) && cached(cache, 4) && cached(cache, 5));
		co_await cache.clear();
		ASSERT(evictor.empty());
	}

	// Second chances do not use up attempts, so one attempt is enough to evict after any number of them.
	{
		Evictor evictor(40);
		evictor.setPolicy(Policy::Clock, std::numeric_limits<uint32_t>::max());
		Cache cache(&evictor);
		fillAndHitAll(cache);
		evictor.sizeLimit = 30;
		ASSERT_EQ(evictor.trim(0, 1), 1);
		ASSERT(!cached(cache, 1) && cached(cache, 2) && cached(cache, 3) && cached(cache, 4));
		co_await cache.clear();
		ASSERT(evictor.empty());
	}

	// The bound is per call, not per eviction, so a call that must evict several pages forces the later ones.
	{
		Evictor evictor(40);
		evictor.setPolicy(Policy::Clock, 2);
		Cache cache(&evictor);
		fillAndHitAll(cache);
		evictor.sizeLimit = 10;
		ASSERT_EQ(evictor.trim(0, 10), 3);
		ASSERT(cached(cache, 2) && !cached(cache, 1) && !cached(cache, 3) && !cached(cache, 4));
		ASSERT_EQ(evictor.getSizeUsed(), 10);
		co_await cache.clear();
		ASSERT(evictor.empty());
	}
}

// The policy is read from the knob wherever a pager is constructed, so a store opened directly (as in a tester or
// kvstore benchmark, without a storage server) uses it too. Simulation randomizes the knob, so runs cover both values.
TEST_CASE("/redwood/correctness/unit/pageCacheClockKnob") {
	auto* evictor = DWALPager::PageCacheT::Evictor::getEvictor();
	std::string const file = "unittest_page_cache_clock_knob.redwood-v1";
	auto const knobPolicy = SERVER_KNOBS->REDWOOD_PAGE_CACHE_CLOCK ? DWALPager::PageCacheT::Evictor::Policy::Clock
	                                                               : DWALPager::PageCacheT::Evictor::Policy::Lru;
	auto const otherPolicy = knobPolicy == DWALPager::PageCacheT::Evictor::Policy::Clock
	                             ? DWALPager::PageCacheT::Evictor::Policy::Lru
	                             : DWALPager::PageCacheT::Evictor::Policy::Clock;

	// Start from the other policy so the assert below fails if the pager doesn't apply the knob
	evictor->setPolicy(otherPolicy, SERVER_KNOBS->REDWOOD_PAGE_CACHE_CLOCK_MAX_SECOND_CHANCES);
	deleteFile(file);
	IKeyValueStore* kvStore = keyValueStoreRedwoodV1(file, UID(), {}, FLOW_KNOBS->PAGE_CACHE_4K);
	co_await kvStore->init();
	ASSERT(evictor->getPolicy() == knobPolicy);
	kvStore->set(KeyValueRef("key"_sr, "value"_sr));
	co_await kvStore->commit();
	Optional<Value> const v = co_await kvStore->readValue("key"_sr);
	ASSERT(v.present() && v.get() == "value"_sr);
	Future<Void> closed = kvStore->onClosed();
	kvStore->dispose();
	co_await closed;
}

TEST_CASE("/redwood/correctness/unit/pageCacheResize") {
	constexpr int blockSize = 4096;
	for (bool prioritized : { false, true }) {
		DWALPager::PageCacheT::Evictor evictor(int64_t{ 2 } * blockSize);
		DWALPager::PageCacheT cache(&evictor);
		auto* entry = &cache.get(1, blockSize);
		entry->setReadFuture(makeReference<ArenaPage>(blockSize, blockSize));
		entry->writeFuture = Void();
		if (prioritized) {
			cache.prioritizeEviction(1);
		}

		// Reusing a physical page ID can replace a cached page with a different block count.
		for (int size : { 3 * blockSize, 2 * blockSize }) {
			auto& resized = cache.get(1, size, true);
			ASSERT(&resized == entry);
			resized.setReadFuture(makeReference<ArenaPage>(size, size));
			ASSERT_EQ(evictor.getSizeUsed(), resized.readFuture.get()->rawSize());
		}

		cache.flushPrioritizedEvictions();
		auto& next = cache.get(2, blockSize);
		next.setReadFuture(makeReference<ArenaPage>(blockSize, blockSize));
		next.writeFuture = Void();
		ASSERT(cache.getIfExists(1) == nullptr);
		ASSERT_EQ(evictor.getSizeUsed(), blockSize);
		co_await cache.clear();
		ASSERT(evictor.empty());
	}
}

TEST_CASE("/redwood/correctness/unit/readOnlyPageFuture") {
	const StringRef expectedPageContents = "retained page contents"_sr;
	Future<Reference<const ArenaPage>> survivingRead;
	{
		DWALPager::PageCacheEntry entry;
		auto firstPage = makeReference<ArenaPage>(4096, 4096);
		ArenaPage* firstPagePtr = firstPage.getPtr();
		entry.setReadFuture(firstPage);

		Future<Reference<const ArenaPage>> firstRead = entry.getReadFuture<true>();
		ASSERT(firstRead.isReady() && !firstRead.isError());
		ASSERT(firstRead.get().getPtr() == firstPagePtr);
		ASSERT(firstRead == entry.getReadFuture<true>());
		ASSERT(entry.getReadFuture<false>().get().getPtr() == firstPagePtr);

		auto updatedPage = makeReference<ArenaPage>(4096, 4096);
		updatedPage->init(EncodingType::XXHash64, PageType::BTreeNode, 1);
		memcpy(updatedPage->mutateData(), expectedPageContents.begin(), expectedPageContents.size());
		ArenaPage* updatedPagePtr = updatedPage.getPtr();
		entry.setReadFuture(updatedPage);
		Future<Reference<const ArenaPage>> updatedRead = entry.getReadFuture<true>();
		ASSERT(updatedRead.isReady() && updatedRead.get().getPtr() == updatedPagePtr);
		ASSERT(firstRead.get().getPtr() == firstPagePtr);

		Promise<Reference<ArenaPage>> pendingPromise;
		entry.setReadFuture(pendingPromise.getFuture());
		Future<Reference<const ArenaPage>> pendingRead = entry.getReadFuture<true>();
		Future<Reference<const ArenaPage>> secondPendingRead = entry.getReadFuture<true>();
		ASSERT(!pendingRead.isReady());
		ASSERT(!secondPendingRead.isReady());
		pendingRead.cancel();
		ASSERT(pendingRead.isReady() && pendingRead.isError());
		ASSERT_EQ(pendingRead.getError().code(), error_code_actor_cancelled);
		ASSERT(!secondPendingRead.isReady());
		auto pendingPage = makeReference<ArenaPage>(4096, 4096);
		ArenaPage* pendingPagePtr = pendingPage.getPtr();
		pendingPromise.send(pendingPage);
		ASSERT(secondPendingRead.isReady() && !secondPendingRead.isError());
		ASSERT(secondPendingRead.get().getPtr() == pendingPagePtr);
		Future<Reference<const ArenaPage>> cachedRead = entry.getReadFuture<true>();
		ASSERT(cachedRead.isReady() && !cachedRead.isError());
		ASSERT(cachedRead.get().getPtr() == pendingPagePtr);
		ASSERT(cachedRead == entry.getReadFuture<true>());

		Promise<Reference<ArenaPage>> errorPromise;
		entry.setReadFuture(errorPromise.getFuture());
		Future<Reference<const ArenaPage>> pendingError = entry.getReadFuture<true>();
		ASSERT(!pendingError.isReady());
		errorPromise.sendError(io_error());
		ASSERT(pendingError.isReady() && pendingError.isError());
		ASSERT(pendingError.getError().code() == error_code_io_error);

		entry.setReadFuture(io_error());
		Future<Reference<const ArenaPage>> readyError = entry.getReadFuture<true>();
		ASSERT(readyError.isReady() && readyError.isError());
		ASSERT(readyError.getError().code() == error_code_io_error);
		ASSERT(readyError == entry.getReadFuture<true>());

		entry.setReadFuture(neverCompletingPageRead(makeReference<ArenaPage>(4096, 4096)));
		Future<Reference<const ArenaPage>> cancelledRead = entry.getReadFuture<true>();
		ASSERT(!cancelledRead.isReady());
		entry.cancel();
		ASSERT(cancelledRead.isReady() && cancelledRead.isError());
		ASSERT(cancelledRead.getError().code() == error_code_actor_cancelled);

		entry.setReadFuture(updatedPage);
		survivingRead = entry.getReadFuture<true>();
		updatedPage.clear();
	}
	ASSERT(survivingRead.isReady() && !survivingRead.isError());
	ASSERT_EQ(survivingRead.get()->dataAsStringRef().substr(0, expectedPageContents.size()), expectedPageContents);

	return Void();
}

namespace {
DWALPager* newFIFOQueueTestPager(const std::string& fileName) {
	return new DWALPager(SERVER_KNOBS->REDWOOD_DEFAULT_PAGE_SIZE,
	                     SERVER_KNOBS->REDWOOD_DEFAULT_EXTENT_SIZE,
	                     fileName,
	                     1000000,
	                     1e16,
	                     SERVER_KNOBS->REDWOOD_EXTENT_CONCURRENT_READS,
	                     false);
}

// Closes the pager and recovers the queue from the last commit. A reopened pager starts with an empty page cache, so
// reading the queue back has to wait for IO.
Future<Void> reopenFIFOQueueTestPager(DWALPager** pager, FIFOQueue<LogicalPageID>* q, std::string fileName) {
	q->cancel();
	Future<Void> closed = (*pager)->onClosed();
	(*pager)->close();
	co_await closed;
	*pager = newFIFOQueueTestPager(fileName);
	co_await (*pager)->init();
	q->recover(
	    *pager,
	    ObjectReader::fromStringRef<FIFOQueue<LogicalPageID>::QueueState>((*pager)->getCommitRecord(), Unversioned()),
	    "q");
}
} // namespace

// Operations on a FIFOQueue cursor that wait for IO are serialized by a lock. Cancelling the operation that holds it,
// or one that is still queued for it, must not leave the later operations waiting forever.
TEST_CASE("/redwood/correctness/unit/FIFOQueueCancelledPop") {
	using QueueT = FIFOQueue<LogicalPageID>;
	const std::string fileName = "unittest-fifoqueue-cancelled-pop.redwood-v1";
	const int numEntries = 100000;
	deleteFile(fileName);

	DWALPager* pager = newFIFOQueueTestPager(fileName);
	co_await pager->init();
	QueueT q;
	q.create(pager, pager->newLastPageID(), "CancelledPopQueue", pager->newLastQueueID(), false);
	for (int i = 0; i < numEntries; ++i) {
		q.pushBack(i);
		if (i % 100 == 99) {
			co_await yield();
		}
	}
	co_await q.flush();
	co_await pager->commit(pager->getLastCommittedVersion() + 1, ObjectWriter::toValue(q.getState(), Unversioned()));

	// The first operation takes the lock and waits for the first page. Cancelling it must release the lock.
	co_await reopenFIFOQueueTestPager(&pager, &q, fileName);
	Future<Optional<LogicalPageID>> holder = q.pop();
	holder.cancel();
	Optional<LogicalPageID> x = co_await timeoutError(q.pop(), 30.0);
	ASSERT(x.present() && x.get() == 0);

	// Cancel a pop that is queued behind the lock holder. The pops queued behind it must still complete, in order.
	co_await reopenFIFOQueueTestPager(&pager, &q, fileName);
	Future<Optional<LogicalPageID>> first = q.pop();
	Future<Optional<LogicalPageID>> cancelled = q.pop();
	Future<Void> cancelledNotBusy = q.notBusy();
	Future<Optional<LogicalPageID>> second = q.pop();
	Future<Optional<LogicalPageID>> third = q.pop();
	ASSERT(!first.isReady());
	cancelled.cancel();
	cancelledNotBusy.cancel();
	std::vector<Future<Optional<LogicalPageID>>> pops = { first, second, third };
	co_await timeoutError(waitForAll(pops), 30.0);
	ASSERT(first.get().present() && first.get().get() == 0);
	ASSERT(second.get().present() && second.get().get() == 1);
	ASSERT(third.get().present() && third.get().get() == 2);

	int remaining = 0;
	while ((co_await timeoutError(q.pop(), 30.0)).present()) {
		++remaining;
	}
	ASSERT_EQ(remaining, numEntries - 3);
	ASSERT(!q.isBusy());

	q.cancel();
	Future<Void> closed = pager->onClosed();
	pager->close();
	co_await closed;
	deleteFile(fileName);
}

TEST_CASE("/redwood/correctness/btreeCloseWithQueuedCommits") {
	g_redwoodMetricsActor = Void();
	g_redwoodMetrics.clear();

	std::string file = "unittest_btree-queued-commit.redwood-v1";
	deleteFile(file);

	auto* btree = new VersionedBTree(new DWALPager(4096,
	                                               SERVER_KNOBS->REDWOOD_DEFAULT_EXTENT_SIZE,
	                                               file,
	                                               FLOW_KNOBS->PAGE_CACHE_4K,
	                                               0,
	                                               SERVER_KNOBS->REDWOOD_EXTENT_CONCURRENT_READS,
	                                               false),
	                                 file,
	                                 UID(),
	                                 {});
	co_await btree->init();

	Version version = btree->getLastCommittedVersion();
	btree->set(KeyValueRef("a"_sr, "first"_sr));
	Future<Void> firstCommit = btree->commit(++version);
	ASSERT(!firstCommit.isReady());

	btree->set(KeyValueRef("b"_sr, "second"_sr));
	Future<Void> secondCommit = btree->commit(++version);
	ASSERT(!secondCommit.isReady());

	// A storage server can retain both commit results while its KVS is being removed. Closing frees the tree, so
	// both commits must be cancelled before it returns
	Future<Void> closedFuture = btree->onClosed();
	btree->dispose();
	ASSERT(firstCommit.isReady() && firstCommit.isError() &&
	       firstCommit.getError().code() == error_code_actor_cancelled);
	ASSERT(secondCommit.isReady() && secondCommit.isError() &&
	       secondCommit.getError().code() == error_code_actor_cancelled);
	co_await closedFuture;
	co_await delay(FLOW_KNOBS->NON_DURABLE_MAX_WRITE_DELAY + FLOW_KNOBS->MAX_PRIOR_MODIFICATION_DELAY + 1.0);
	ASSERT(DWALPager::PageCacheT::Evictor::getEvictor()->empty());

	// A replacement pager shares the process-global evictor and must not see entries from the disposed pager.
	btree = new VersionedBTree(new DWALPager(4096,
	                                         SERVER_KNOBS->REDWOOD_DEFAULT_EXTENT_SIZE,
	                                         file,
	                                         FLOW_KNOBS->PAGE_CACHE_4K,
	                                         0,
	                                         SERVER_KNOBS->REDWOOD_EXTENT_CONCURRENT_READS,
	                                         false),
	                           file,
	                           UID(),
	                           {});
	co_await btree->init();
	version = btree->getLastCommittedVersion();
	btree->set(KeyValueRef("c"_sr, "replacement"_sr));
	co_await btree->commit(++version);
	closedFuture = btree->onClosed();
	btree->dispose();
	co_await closedFuture;
	co_await delay(0);
	ASSERT(DWALPager::PageCacheT::Evictor::getEvictor()->empty());
}

TEST_CASE("/redwood/correctness/kvstoreCloseWithInFlightReads") {
	g_redwoodMetricsActor = Void();
	g_redwoodMetrics.clear();

	std::string file = "unittest_kvstore-in-flight-reads.redwood-v1";
	deleteFile(file);
	auto key = [](int i) { return Key(format("key-%04d-%s", i, std::string(64, 'k').c_str())); };
	auto value = [](int i) { return Value(format("value-%04d-%s", i, std::string(512, 'v').c_str())); };
	constexpr int keyCount = 200;

	IKeyValueStore* kvStore = keyValueStoreRedwoodV1(file, UID(), {}, 65536);
	co_await kvStore->init();
	for (int i = 0; i < keyCount; ++i) {
		kvStore->set(KeyValueRef(key(i), value(i)));
	}
	co_await kvStore->commit();
	Future<Void> closed = kvStore->onClosed();
	kvStore->close();
	co_await closed;

	// Reopen with a cold cache so the reads below wait for page I/O when the store is closed
	kvStore = keyValueStoreRedwoodV1(file, UID(), {}, 65536);
	co_await kvStore->init();
	Future<Optional<Value>> pointRead = kvStore->readValue(key(keyCount - 1));
	Future<RangeResult> rangeRead = kvStore->readRange(KeyRangeRef(key(0), key(keyCount)), keyCount, 1 << 30);
	ASSERT(!pointRead.isReady() && !rangeRead.isReady());

	// The store reports an error once it starts tearing down the tree, so the reads must end before that. They stop
	// when their current page arrives rather than finishing
	Future<Void> storeError = kvStore->getError();
	closed = kvStore->onClosed();
	kvStore->dispose();
	ErrorOr<Optional<Value>> pointResult = co_await errorOr(pointRead);
	ErrorOr<RangeResult> rangeResult = co_await errorOr(rangeRead);
	ASSERT(!storeError.isReady());
	ASSERT(pointResult.isError() && pointResult.getError().code() == error_code_actor_cancelled);
	ASSERT(rangeResult.isError() && rangeResult.getError().code() == error_code_actor_cancelled);
	co_await closed;
}

TEST_CASE("Lredwood/correctness/forwardErrorCancellationReleasesInput") {
	Promise<Void> input;
	Promise<Void> target;
	Future<Void> forwarded = forwardError(input.getFuture(), target);
	Future<Void> retained = forwarded;

	ASSERT(input.getFutureReferenceCount() > 0);
	forwarded.cancel();
	ASSERT(retained.isReady() && retained.isError() && retained.getError().code() == error_code_actor_cancelled);
	ASSERT_EQ(input.getFutureReferenceCount(), 0);
	input.send(Void());
	return Void();
}

Future<Void> cancelForwardErrorOnTargetError(Future<Void> error, Future<Void>* forwarded) {
	try {
		co_await error;
	} catch (Error&) {
		forwarded->cancel();
	}
	co_return;
}

TEST_CASE("Lredwood/correctness/forwardErrorReentrantCancellation") {
	Promise<Void> input;
	Promise<Void> target;
	Future<Void> forwarded = forwardError(input.getFuture(), target);
	Future<Void> watcher = cancelForwardErrorOnTargetError(target.getFuture(), &forwarded);

	input.sendError(io_error());
	ASSERT(watcher.isReady() && !watcher.isError());
	ASSERT(forwarded.isReady() && forwarded.isError());
	return Void();
}

Future<Void> checkExactKey(VersionedBTree* btree, std::string key, Optional<std::string> expectedValue) {
	VersionedBTree::BTreeCursor cursor;
	co_await btree->initBTreeCursor(&cursor, btree->getLastCommittedVersion(), PagerEventReasons::PointRead);
	co_await cursor.seekExactKey(StringRef(key));
	ASSERT_EQ(cursor.isValid(), expectedValue.present());
	if (expectedValue.present()) {
		ASSERT_EQ(cursor.get().key, StringRef(key));
		ASSERT(cursor.get().value.present());
		ASSERT_EQ(cursor.get().value.get(), StringRef(expectedValue.get()));
		ASSERT(!cursor.inRoot());
	}
	co_return;
}

Future<Void> checkExactKVStoreKey(IKeyValueStore* kvStore, std::string key, Optional<std::string> expectedValue) {
	Optional<Value> value = co_await kvStore->readValue(StringRef(key));
	ASSERT_EQ(value.present(), expectedValue.present());
	if (expectedValue.present()) {
		ASSERT_EQ(value.get(), StringRef(expectedValue.get()));
	}
	co_return;
}

TEST_CASE("Lredwood/correctness/seekExactKey") {
	g_redwoodMetricsActor = Void();
	g_redwoodMetrics.clear();

	std::string file = "unittest_btree-seek-exact.redwood-v1";
	deleteFile(file);

	auto* btree = new VersionedBTree(new DWALPager(250,
	                                               SERVER_KNOBS->REDWOOD_DEFAULT_EXTENT_SIZE,
	                                               file,
	                                               FLOW_KNOBS->PAGE_CACHE_4K,
	                                               0,
	                                               SERVER_KNOBS->REDWOOD_EXTENT_CONCURRENT_READS,
	                                               false),
	                                 file,
	                                 UID(),
	                                 {});
	co_await btree->init();

	for (int i = 0; i < 80; ++i) {
		std::string key = format("key-%04d-%s", i * 2, std::string(64, 'k').c_str());
		std::string value = i == 30 ? std::string() : format("value-%04d-%s", i, std::string(64, 'v').c_str());
		btree->set(KeyValueRef(StringRef(key), StringRef(value)));
	}
	Version version = btree->getLastCommittedVersion();
	co_await btree->commit(++version);

	int checkIndex = 0;
	for (; checkIndex < 80; ++checkIndex) {
		co_await checkExactKey(btree,
		                       format("key-%04d-%s", checkIndex * 2, std::string(64, 'k').c_str()),
		                       checkIndex == 30 ? std::string()
		                                        : format("value-%04d-%s", checkIndex, std::string(64, 'v').c_str()));
		co_await checkExactKey(
		    btree, format("key-%04d-%s", checkIndex * 2 + 1, std::string(64, 'k').c_str()), Optional<std::string>());
	}
	co_await checkExactKey(btree, "before-all-keys", Optional<std::string>());
	co_await checkExactKey(btree, "z-after-all-keys", Optional<std::string>());

	Key clearedKey = StringRef(format("key-%04d-%s", 80, std::string(64, 'k').c_str()));
	btree->clear(singleKeyRange(clearedKey));
	co_await btree->commit(++version);
	co_await checkExactKey(btree, clearedKey.toString(), Optional<std::string>());

	Future<Void> closed = btree->onClosed();
	btree->dispose();
	co_await closed;
	co_await delay(0);
	ASSERT(DWALPager::PageCacheT::Evictor::getEvictor()->empty());

	std::string kvFile = "unittest_kvstore-seek-exact.redwood-v1";
	deleteFile(kvFile);
	IKeyValueStore* kvStore = keyValueStoreRedwoodV1(kvFile, UID(), {}, 65536);
	co_await kvStore->init();
	for (int i = 0; i < 160; ++i) {
		std::string key = format("present-%04d-%s", i * 2, std::string(64, 'k').c_str());
		std::string value = i == 30 ? std::string() : format("value-%04d-%s", i, std::string(512, 'v').c_str());
		kvStore->set(KeyValueRef(StringRef(key), StringRef(value)));
	}
	Key largeKey = "zz-large-value"_sr;
	Value largeValue = StringRef(std::string(32768, 'v'));
	kvStore->set(KeyValueRef(largeKey, largeValue));
	co_await kvStore->commit();

	int kvIndex = 0;
	for (; kvIndex < 160; ++kvIndex) {
		co_await checkExactKVStoreKey(kvStore,
		                              format("present-%04d-%s", kvIndex * 2, std::string(64, 'k').c_str()),
		                              kvIndex == 30 ? std::string()
		                                            : format("value-%04d-%s", kvIndex, std::string(512, 'v').c_str()));
		co_await checkExactKVStoreKey(
		    kvStore, format("present-%04d-%s", kvIndex * 2 + 1, std::string(64, 'k').c_str()), Optional<std::string>());
	}
	co_await checkExactKVStoreKey(kvStore, "before-all-keys", Optional<std::string>());
	co_await checkExactKVStoreKey(kvStore, "z-after-all-keys", Optional<std::string>());
	co_await checkExactKVStoreKey(kvStore, largeKey.toString(), largeValue.toString());

	Key clearBegin = StringRef(format("present-%04d-%s", 80, std::string(64, 'k').c_str()));
	Key clearEnd = StringRef(format("present-%04d-%s", 240, std::string(64, 'k').c_str()));
	kvStore->clear(KeyRangeRef(clearBegin, clearEnd));
	co_await kvStore->commit();
	int clearedIndex = 40;
	for (; clearedIndex < 120; ++clearedIndex) {
		co_await checkExactKVStoreKey(kvStore,
		                              format("present-%04d-%s", clearedIndex * 2, std::string(64, 'k').c_str()),
		                              Optional<std::string>());
	}
	co_await checkExactKVStoreKey(kvStore,
	                              format("present-%04d-%s", 78, std::string(64, 'k').c_str()),
	                              format("value-%04d-%s", 39, std::string(512, 'v').c_str()));
	co_await checkExactKVStoreKey(kvStore,
	                              format("present-%04d-%s", 240, std::string(64, 'k').c_str()),
	                              format("value-%04d-%s", 120, std::string(512, 'v').c_str()));

	kvStore->set(KeyValueRef(clearBegin, "reinserted"_sr));
	co_await kvStore->commit();
	co_await checkExactKVStoreKey(kvStore, clearBegin.toString(), std::string("reinserted"));

	Key retainedKey = StringRef(format("present-%04d-%s", 20, std::string(64, 'k').c_str()));
	Key retainedTailKey = StringRef(format("present-%04d-%s", 300, std::string(64, 'k').c_str()));
	Key emptyKey = StringRef(format("present-%04d-%s", 60, std::string(64, 'k').c_str()));
	Optional<Value> retainedValue = co_await kvStore->readValue(retainedKey);
	Optional<Value> retainedTailValue = co_await kvStore->readValue(retainedTailKey);
	Optional<Value> emptyValue = co_await kvStore->readValue(emptyKey);
	ASSERT_EQ(retainedValue, Optional<Value>(StringRef(format("value-%04d-%s", 10, std::string(512, 'v').c_str()))));
	ASSERT_EQ(retainedTailValue,
	          Optional<Value>(StringRef(format("value-%04d-%s", 150, std::string(512, 'v').c_str()))));
	ASSERT_EQ(emptyValue, Optional<Value>(""_sr));

	Future<Void> kvClosed = kvStore->onClosed();
	kvStore->close();
	co_await kvClosed;
	ASSERT_EQ(retainedValue, Optional<Value>(StringRef(format("value-%04d-%s", 10, std::string(512, 'v').c_str()))));
	ASSERT_EQ(retainedTailValue,
	          Optional<Value>(StringRef(format("value-%04d-%s", 150, std::string(512, 'v').c_str()))));
	ASSERT_EQ(emptyValue, Optional<Value>(""_sr));

	// Keep the large leaf, its ancestors, and pager metadata cached even with buggified page sizes.
	// The earlier reads exercise eviction with a small cache; this phase requires a cache hit.
	kvStore = keyValueStoreRedwoodV1(kvFile, UID(), {}, FLOW_KNOBS->PAGE_CACHE_4K);
	co_await kvStore->init();
	unsigned int cacheHitsBefore = g_redwoodMetrics.metric.pagerCacheHit;
	co_await checkExactKVStoreKey(kvStore, largeKey.toString(), largeValue.toString());
	co_await checkExactKVStoreKey(kvStore, largeKey.toString(), largeValue.toString());
	ASSERT(g_redwoodMetrics.metric.pagerCacheHit > cacheHitsBefore);

	Future<Void> reopenedClosed = kvStore->onClosed();
	kvStore->dispose();
	co_await reopenedClosed;

	co_return;
}

TEST_CASE("Lredwood/correctness/btree") {
	g_redwoodMetricsActor = Void(); // Prevent trace event metrics from starting
	g_redwoodMetrics.clear();

	std::string file = params.get("file").orDefault("unittest_pageFile.redwood-v1");
	IPager2* pager;

	bool serialTest = params.getInt("serialTest").orDefault(deterministicRandom()->random01() < 0.25);
	bool shortTest = params.getInt("shortTest").orDefault(deterministicRandom()->random01() < 0.25);

	int pageSize =
	    shortTest ? 250 : (deterministicRandom()->coinflip() ? 4096 : deterministicRandom()->randomInt(250, 400));
	int extentSize = params.getInt("extentSize")
	                     .orDefault(deterministicRandom()->coinflip() ? SERVER_KNOBS->REDWOOD_DEFAULT_EXTENT_SIZE
	                                                                  : deterministicRandom()->randomInt(4096, 32768));
	bool pagerMemoryOnly =
	    params.getInt("pagerMemoryOnly").orDefault(shortTest && (deterministicRandom()->random01() < .001));

	double setExistingKeyProbability =
	    params.getDouble("setExistingKeyProbability").orDefault(deterministicRandom()->random01() * .5);
	double clearProbability = params.getDouble("clearProbability").orDefault(deterministicRandom()->random01() * .1);
	double clearExistingBoundaryProbability =
	    params.getDouble("clearExistingBoundaryProbability").orDefault(deterministicRandom()->random01() * .5);
	double clearSingleKeyProbability =
	    params.getDouble("clearSingleKeyProbability").orDefault(deterministicRandom()->random01() * .1);
	double clearKnownNodeBoundaryProbability =
	    params.getDouble("clearKnownNodeBoundaryProbability").orDefault(deterministicRandom()->random01() * .1);
	double clearPostSetProbability =
	    params.getDouble("clearPostSetProbability").orDefault(deterministicRandom()->random01() * .1);
	double coldStartProbability =
	    params.getDouble("coldStartProbability").orDefault(pagerMemoryOnly ? 0 : (deterministicRandom()->random01()));
	double advanceOldVersionProbability =
	    params.getDouble("advanceOldVersionProbability").orDefault(deterministicRandom()->random01());
	int64_t pageCacheBytes =
	    params.getInt("pageCacheBytes")
	        .orDefault(
	            pagerMemoryOnly ? 2e9 : (pageSize * deterministicRandom()->randomInt(1, (buggify() ? 10 : 10000) + 1)));
	Version versionIncrement = params.getInt("versionIncrement").orDefault(deterministicRandom()->randomInt64(1, 1e8));
	int64_t remapCleanupWindowBytes =
	    params.getInt("remapCleanupWindowBytes")
	        .orDefault(buggify() ? 0 : deterministicRandom()->randomInt64(1, 100) * 1024 * 1024);
	int concurrentExtentReads =
	    params.getInt("concurrentExtentReads").orDefault(SERVER_KNOBS->REDWOOD_EXTENT_CONCURRENT_READS);

	// These settings are an attempt to keep the test execution real reasonably short
	int64_t maxPageOps = params.getInt("maxPageOps").orDefault((shortTest || serialTest) ? 50e3 : 1e6);
	int maxVerificationMapEntries = params.getInt("maxVerificationMapEntries").orDefault(300e3);
	int maxColdStarts = params.getInt("maxColdStarts").orDefault(300);
	// Max number of records in the BTree or the versioned written map to visit
	int64_t maxRecordsRead = params.getInt("maxRecordsRead").orDefault(300e6);
	// Max test runtime (in seconds). After the test runs for this amount of time, the next iteration of the test
	// loop will terminate.
	double maxRunTimeWallTime = getExternalTimeoutThreshold(params);

	Optional<std::string> keyGenerator = params.get("keyGenerator");
	RandomKeyGenerator keyGen;
	if (keyGenerator.present()) {
		keyGen.addKeyGenerator(std::make_unique<RandomKeyTupleSetGenerator>(keyGenerator.get()));
	} else {
		keyGen = getDefaultKeyGenerator(2 * pageSize);
	};

	Optional<std::string> valueGenerator = params.get("valueGenerator");
	RandomValueGenerator valGen;
	if (valueGenerator.present()) {
		valGen = RandomValueGenerator(valueGenerator.get());
	} else {
		valGen = RandomValueGenerator(RandomIntGenerator(0, randomSize(pageSize * 25)), "a..z");
	}

	int maxCommitSize =
	    params.getInt("maxCommitSize")
	        .orDefault(shortTest ? 1000
	                             : randomSize((int)std::min<int64_t>(
	                                   (keyGen.getMaxKeyLen() + valGen.getMaxValLen()) * int64_t(20000), 10e6)));

	EncodingType encodingType = EncodingType::XXHash64;

	printf("\n");
	printf("file: %s\n", file.c_str());
	printf("maxPageOps: %" PRId64 "\n", maxPageOps);
	printf("maxVerificationMapEntries: %d\n", maxVerificationMapEntries);
	printf("maxRecordsRead: %" PRId64 "\n", maxRecordsRead);
	printf("pagerMemoryOnly: %d\n", pagerMemoryOnly);
	printf("serialTest: %d\n", serialTest);
	printf("shortTest: %d\n", shortTest);
	printf("encodingType: %d\n", encodingType);
	printf("pageSize: %d\n", pageSize);
	printf("extentSize: %d\n", extentSize);
	printf("keyGenerator: %s\n", keyGen.toString().c_str());
	printf("valueGenerator: %s\n", valGen.toString().c_str());
	printf("maxCommitSize: %d\n", maxCommitSize);
	printf("setExistingKeyProbability: %f\n", setExistingKeyProbability);
	printf("clearProbability: %f\n", clearProbability);
	printf("clearExistingBoundaryProbability: %f\n", clearExistingBoundaryProbability);
	printf("clearKnownNodeBoundaryProbability: %f\n", clearKnownNodeBoundaryProbability);
	printf("clearSingleKeyProbability: %f\n", clearSingleKeyProbability);
	printf("clearPostSetProbability: %f\n", clearPostSetProbability);
	printf("coldStartProbability: %f\n", coldStartProbability);
	printf("maxColdStarts: %d\n", maxColdStarts);
	printf("advanceOldVersionProbability: %f\n", advanceOldVersionProbability);
	printf("pageCacheBytes: %s\n", pageCacheBytes == 0 ? "default" : format("%" PRId64, pageCacheBytes).c_str());
	printf("versionIncrement: %" PRId64 "\n", versionIncrement);
	printf("remapCleanupWindowBytes: %" PRId64 "\n", remapCleanupWindowBytes);
	printf("\n");

	printf("Deleting existing test data...\n");
	deleteFile(file);

	// Run under either page cache policy so the clock sees the pager's real access patterns, not only the ones the knob
	// happens to select in simulation. Pagers set the process-wide policy from the knob, so reapply it after each one.
	bool const clockPageCache = deterministicRandom()->coinflip();
	int const clockMaxSecondChances = deterministicRandom()->randomInt(0, 200);
	auto const applyPageCachePolicy = [=]() {
		DWALPager::PageCacheT::Evictor::getEvictor()->setPolicy(clockPageCache
		                                                            ? DWALPager::PageCacheT::Evictor::Policy::Clock
		                                                            : DWALPager::PageCacheT::Evictor::Policy::Lru,
		                                                        clockMaxSecondChances);
	};
	printf("pageCachePolicy: %s\n", clockPageCache ? "clock" : "lru");

	printf("Initializing...\n");
	pager = new DWALPager(
	    pageSize, extentSize, file, pageCacheBytes, remapCleanupWindowBytes, concurrentExtentReads, pagerMemoryOnly);
	applyPageCachePolicy();

	auto* btree = new VersionedBTree(pager, file, UID(), /*db=*/{});
	co_await btree->init();

	// Null outside of simulation, such as when run with -r unittests
	DecodeBoundaryVerifier* pBoundaries = DecodeBoundaryVerifier::getVerifier(file);
	std::map<std::pair<std::string, Version>, Optional<std::string>> written;
	int64_t totalRecordsRead = 0;
	std::set<Key> keys;
	int coldStarts = 0;

	Version lastVer = btree->getLastCommittedVersion();
	printf("Starting from version: %" PRId64 "\n", lastVer);

	Version version = lastVer + 1;

	ReallySimpleCounter mutationBytes;
	ReallySimpleCounter keyBytesInserted;
	ReallySimpleCounter valueBytesInserted;
	ReallySimpleCounter sets;
	ReallySimpleCounter rangeClears;
	ReallySimpleCounter keyBytesCleared;
	int mutationBytesThisCommit = 0;
	int mutationBytesTargetThisCommit = randomSize(maxCommitSize);

	PromiseStream<Version> committedVersions;
	Future<Void> verifyTask = verify(btree, committedVersions.getFuture(), &written, &totalRecordsRead, serialTest);
	Future<Void> randomTask = serialTest ? Void() : (randomReader(btree, &totalRecordsRead) || btree->getError());
	committedVersions.send(lastVer);

	// Sometimes do zero-change commit at last version
	if (deterministicRandom()->coinflip()) {
		co_await btree->commit(lastVer);
	}

	Future<Void> commit = Void();
	int64_t totalPageOps = 0;

	double testStartWallTime = timer();
	int64_t commitOps = 0;

	// Check test op limits and wall time and commitOps
	std::function<bool()> testFinished = [&]() {
		if (timer() - testStartWallTime >= maxRunTimeWallTime) {
			noUnseed = true;
		}
		return !(totalPageOps < maxPageOps && written.size() < maxVerificationMapEntries &&
		         totalRecordsRead < maxRecordsRead && coldStarts < maxColdStarts && !noUnseed) &&
		       commitOps > 0;
	};

	while (!testFinished()) {
		// Sometimes increment the version
		if (deterministicRandom()->random01() < 0.10) {
			++version;
		}

		// Sometimes do a clear range
		if (deterministicRandom()->random01() < clearProbability) {
			Key start = keyGen.next();
			Key end = (deterministicRandom()->random01() < .01) ? keyAfter(start) : keyGen.next();

			// Sometimes replace start and/or end with a close actual (previously used) value
			if (deterministicRandom()->random01() < clearExistingBoundaryProbability) {
				auto i = keys.upper_bound(start);
				if (i != keys.end())
					start = *i;
			}
			if (deterministicRandom()->random01() < clearExistingBoundaryProbability) {
				auto i = keys.upper_bound(end);
				if (i != keys.end())
					end = *i;
			}

			if (pBoundaries && !pBoundaries->boundarySamples.empty() &&
			    deterministicRandom()->random01() < clearKnownNodeBoundaryProbability) {
				start = pBoundaries->getSample();

				// Can't allow the end boundary to be a start, so just convert to empty string.
				if (start == VersionedBTree::dbEnd.key) {
					start = Key();
				}
			}

			if (pBoundaries && !pBoundaries->boundarySamples.empty() &&
			    deterministicRandom()->random01() < clearKnownNodeBoundaryProbability) {
				end = pBoundaries->getSample();
			}

			// Do a single key clear based on probability or end being randomly chosen to be the same as begin
			// (unlikely)
			if (deterministicRandom()->random01() < clearSingleKeyProbability || end == start) {
				end = keyAfter(start);
			} else if (end < start) {
				std::swap(end, start);
			}

			// Apply clear range to verification map
			++rangeClears;
			KeyRangeRef range(start, end);
			debug_printf("      Mutation:  Clear '%s' to '%s' @%" PRId64 "\n",
			             start.toString().c_str(),
			             end.toString().c_str(),
			             version);
			auto e = written.lower_bound(std::make_pair(start.toString(), 0));
			if (e != written.end()) {
				auto last = e;
				auto eEnd = written.lower_bound(std::make_pair(end.toString(), 0));
				while (e != eEnd) {
					auto w = *e;
					++e;
					// If e key is different from last and last was present then insert clear for last's key at
					// version
					if (last != eEnd &&
					    ((e == eEnd || e->first.first != last->first.first) && last->second.present())) {
						debug_printf(
						    "      Mutation:    Clearing key '%s' @%" PRId64 "\n", last->first.first.c_str(), version);

						keyBytesCleared += last->first.first.size();
						mutationBytes += last->first.first.size();
						mutationBytesThisCommit += last->first.first.size();

						// If the last set was at version then just make it not present
						if (last->first.second == version) {
							last->second.reset();
						} else {
							written[std::make_pair(last->first.first, version)].reset();
						}
					}
					last = e;
				}
			}

			btree->clear(range);

			// Sometimes set the range start after the clear
			if (deterministicRandom()->random01() < clearPostSetProbability) {
				KeyValue kv;
				kv.key = range.begin;
				kv.value = valGen.next();
				btree->set(kv);
				written[std::make_pair(kv.key.toString(), version)] = kv.value.toString();
			}
		} else {
			// Set a key
			KeyValue kv;
			kv.key = keyGen.next();
			kv.value = valGen.next();
			// Sometimes change key to a close previously used key
			if (deterministicRandom()->random01() < setExistingKeyProbability) {
				auto i = keys.upper_bound(kv.key);
				if (i != keys.end())
					kv.key = StringRef(kv.arena(), *i);
			}

			debug_printf("      Mutation:  Set '%s' -> '%s' @%" PRId64 "\n",
			             kv.key.toString().c_str(),
			             kv.value.toString().c_str(),
			             version);

			++sets;
			keyBytesInserted += kv.key.size();
			valueBytesInserted += kv.value.size();
			mutationBytes += (kv.key.size() + kv.value.size());
			mutationBytesThisCommit += (kv.key.size() + kv.value.size());

			btree->set(kv);
			written[std::make_pair(kv.key.toString(), version)] = kv.value.toString();
			keys.insert(kv.key);
		}

		// Commit after any limits for this commit or the total test are reached
		if (mutationBytesThisCommit >= mutationBytesTargetThisCommit || testFinished()) {
			// Wait for previous commit to finish
			co_await commit;
			printf("Commit complete.  Next commit %d bytes, %" PRId64 " bytes committed so far.",
			       mutationBytesThisCommit,
			       mutationBytes.get() - mutationBytesThisCommit);
			printf("  Stats:  Insert %.2f MB/s  ClearedKeys %.2f MB/s  Total %.2f\n",
			       (keyBytesInserted.rate() + valueBytesInserted.rate()) / 1e6,
			       keyBytesCleared.rate() / 1e6,
			       mutationBytes.rate() / 1e6);

			// Sometimes advance the oldest version to close the gap between the oldest and latest versions by a
			// random amount.
			if (deterministicRandom()->random01() < advanceOldVersionProbability) {
				btree->setOldestReadableVersion(
				    btree->getLastCommittedVersion() -
				    deterministicRandom()->randomInt64(
				        0, btree->getLastCommittedVersion() - btree->getOldestReadableVersion() + 1));
			}

			commit = commitAndReportCorrectnessProgress(btree,
			                                            version,
			                                            &totalPageOps,
			                                            maxPageOps,
			                                            &written,
			                                            maxVerificationMapEntries,
			                                            &totalRecordsRead,
			                                            maxRecordsRead,
			                                            committedVersions);
			++commitOps;

			if (serialTest) {
				// Wait for commit, wait for verification, then start new verification
				co_await commit;
				committedVersions.sendError(end_of_stream());
				debug_printf("Waiting for verification to complete.\n");
				co_await verifyTask;
				committedVersions = PromiseStream<Version>();
				verifyTask = verify(btree, committedVersions.getFuture(), &written, &totalRecordsRead, serialTest);
			}

			mutationBytesThisCommit = 0;
			mutationBytesTargetThisCommit = randomSize(maxCommitSize);

			// Recover from disk at random
			if (!pagerMemoryOnly && deterministicRandom()->random01() < coldStartProbability) {
				++coldStarts;
				printf("Recovering from disk after next commit.\n");

				// Wait for outstanding commit
				debug_printf("Waiting for outstanding commit\n");
				co_await commit;

				// Stop and wait for the verifier task
				committedVersions.sendError(end_of_stream());
				debug_printf("Waiting for verification to complete.\n");
				co_await verifyTask;

				debug_printf("Closing btree\n");
				Future<Void> closedFuture = btree->onClosed();
				btree->close();
				co_await closedFuture;

				printf("Reopening btree from disk.\n");
				IPager2* pager = new DWALPager(
				    pageSize, extentSize, file, pageCacheBytes, remapCleanupWindowBytes, concurrentExtentReads, false);
				applyPageCachePolicy();

				btree = new VersionedBTree(pager, file, UID(), /*db=*/{});

				co_await btree->init();

				Version v = btree->getLastCommittedVersion();
				printf("Recovered from disk.  Latest recovered version %" PRId64 " highest written version %" PRId64
				       "\n",
				       v,
				       version);
				ASSERT(v == version);

				// Sometimes do zero-change commit at last version
				if (deterministicRandom()->coinflip()) {
					co_await btree->commit(version);
				}

				// Create new promise stream and start the verifier again
				committedVersions = PromiseStream<Version>();
				verifyTask = verify(btree, committedVersions.getFuture(), &written, &totalRecordsRead, serialTest);
				if (!serialTest) {
					randomTask = randomReader(btree, &totalRecordsRead) || btree->getError();
				}
				committedVersions.send(version);
			}

			version += versionIncrement;
		}
	}

	debug_printf("Waiting for outstanding commit\n");
	co_await commit;
	committedVersions.sendError(end_of_stream());
	randomTask.cancel();
	debug_printf("Waiting for verification to complete.\n");
	co_await verifyTask;

	// Sometimes close and reopen before destructive sanity check
	if (!pagerMemoryOnly && deterministicRandom()->coinflip()) {
		Future<Void> closedFuture = btree->onClosed();
		btree->close();
		co_await closedFuture;
		btree = new VersionedBTree(new DWALPager(pageSize,
		                                         extentSize,
		                                         file,
		                                         pageCacheBytes,
		                                         (buggify() ? 0 : remapCleanupWindowBytes),
		                                         concurrentExtentReads,
		                                         pagerMemoryOnly),
		                           file,
		                           UID(),
		                           /*db=*/{});
		applyPageCachePolicy();

		co_await btree->init();
	}

	co_await btree->clearAllAndCheckSanity();

	Future<Void> closedFuture = btree->onClosed();
	btree->close();
	debug_printf("Closing.\n");
	co_await closedFuture;

	co_await delay(0);
	ASSERT(DWALPager::PageCacheT::Evictor::getEvictor()->empty());
}

Future<Void> randomSeeks(VersionedBTree* btree,
                         Optional<Version> v,
                         bool reInitCursor,
                         int count,
                         char firstChar,
                         char lastChar,
                         int keyLen) {
	int c = 0;
	double readStart = timer();
	VersionedBTree::BTreeCursor cur;
	Version readVer = v.orDefault(btree->getLastCommittedVersion());
	co_await btree->initBTreeCursor(&cur, readVer, PagerEventReasons::PointRead);

	while (c < count) {
		if (!v.present()) {
			readVer = btree->getLastCommittedVersion();
		}
		if (reInitCursor) {
			co_await btree->initBTreeCursor(&cur, readVer, PagerEventReasons::PointRead);
		}

		Key k = randomString(keyLen, firstChar, lastChar);
		co_await cur.seekGTE(k);
		++c;
	}
	double elapsed = timer() - readStart;
	printf("Random seek speed %d/s\n", int(count / elapsed));
}

Future<Void> randomScans(VersionedBTree* btree,
                         int count,
                         int width,
                         int prefetchBytes,
                         char firstChar,
                         char lastChar) {
	Version readVer = btree->getLastCommittedVersion();
	int c = 0;
	double readStart = timer();
	VersionedBTree::BTreeCursor cur;
	co_await btree->initBTreeCursor(&cur, readVer, PagerEventReasons::RangeRead);

	int totalScanBytes = 0;
	while (c++ < count) {
		Key k = randomString(20, firstChar, lastChar);
		co_await cur.seekGTE(k);
		int w = width;
		bool directionFwd = deterministicRandom()->coinflip();

		if (prefetchBytes > 0) {
			cur.prefetch(directionFwd ? VersionedBTree::dbEnd.key : VersionedBTree::dbBegin.key,
			             directionFwd,
			             width,
			             prefetchBytes);
		}

		while (w > 0 && cur.isValid()) {
			totalScanBytes += cur.get().expectedSize();
			if (directionFwd) {
				co_await cur.moveNext();
			} else {
				co_await cur.movePrev();
			}
			--w;
		}
	}
	double elapsed = timer() - readStart;
	fmt::print(
	    "Completed {0} scans: width={1} totalbytesRead={2} prefetchBytes={3} scansRate={4} scans/s  {5:.2f} MB/s\n",
	    count,
	    width,
	    totalScanBytes,
	    prefetchBytes,
	    int(count / elapsed),
	    double(totalScanBytes) / 1e6 / elapsed);
}

template <int size>
struct ExtentQueueEntry {
	uint8_t entry[size];

	bool operator<(const ExtentQueueEntry& rhs) const { return entry < rhs.entry; }

	std::string toString() const {
		return format("{%s}", StringRef((const uint8_t*)entry, size).toHexString().c_str());
	}
};

using ExtentQueueT = FIFOQueue<ExtentQueueEntry<16>>;
TEST_CASE(":/redwood/performance/extentQueue") {
	ExtentQueueT m_extentQueue;
	ExtentQueueT::QueueState extentQueueState;

	DWALPager* pager;
	// If a test file is passed in by environment then don't write new data to it.
	bool reload = getenv("TESTFILE") == nullptr;
	std::string fileName = reload ? "unittest.redwood-v1" : getenv("TESTFILE");

	if (reload) {
		printf("Deleting old test data\n");
		deleteFile(fileName);
	}

	printf("Filename: %s\n", fileName.c_str());
	int pageSize = params.getInt("pageSize").orDefault(SERVER_KNOBS->REDWOOD_DEFAULT_PAGE_SIZE);
	int extentSize = params.getInt("extentSize").orDefault(SERVER_KNOBS->REDWOOD_DEFAULT_EXTENT_SIZE);
	int64_t cacheSizeBytes = params.getInt("cacheSizeBytes").orDefault(FLOW_KNOBS->PAGE_CACHE_4K);
	// Choose a large remapCleanupWindowBytes to avoid popping the queue
	int64_t remapCleanupWindowBytes = params.getInt("remapCleanupWindowBytes").orDefault(1e16);
	int numEntries = params.getInt("numEntries").orDefault(10e6);
	int concurrentExtentReads =
	    params.getInt("concurrentExtentReads").orDefault(SERVER_KNOBS->REDWOOD_EXTENT_CONCURRENT_READS);
	int targetCommitSize = deterministicRandom()->randomInt(2e6, 30e6);
	int currentCommitSize = 0;
	int64_t cumulativeCommitSize = 0;

	printf("pageSize: %d\n", pageSize);
	printf("extentSize: %d\n", extentSize);
	printf("cacheSizeBytes: %" PRId64 "\n", cacheSizeBytes);
	printf("remapCleanupWindowBytes: %" PRId64 "\n", remapCleanupWindowBytes);

	// Do random pushes into the queue and commit periodically
	if (reload) {
		pager = new DWALPager(
		    pageSize, extentSize, fileName, cacheSizeBytes, remapCleanupWindowBytes, concurrentExtentReads, false);
		co_await pager->init();

		LogicalPageID extID = pager->newLastExtentID();
		m_extentQueue.create(pager, extID, "ExtentQueue", pager->newLastQueueID(), true);
		pager->pushExtentUsedList(m_extentQueue.queueID, extID);

		ExtentQueueEntry<16> e;
		deterministicRandom()->randomBytes(e.entry, 16);
		int sinceYield = 0;
		for (int v = 1; v <= numEntries; ++v) {
			// Sometimes do a commit
			if (currentCommitSize >= targetCommitSize) {
				fmt::print("currentCommitSize: {0}, cumulativeCommitSize: {1}, pageCacheCount: {2}\n",
				           currentCommitSize,
				           cumulativeCommitSize,
				           pager->getPageCacheCount());
				co_await m_extentQueue.flush();
				co_await pager->commit(pager->getLastCommittedVersion() + 1,
				                       ObjectWriter::toValue(m_extentQueue.getState(), Unversioned()));
				cumulativeCommitSize += currentCommitSize;
				targetCommitSize = deterministicRandom()->randomInt(2e6, 30e6);
				currentCommitSize = 0;
			}

			// push a random entry into the queue
			m_extentQueue.pushBack(e);
			currentCommitSize += 16;

			// yield periodically to avoid overflowing the stack
			if (++sinceYield >= 100) {
				sinceYield = 0;
				co_await yield();
			}
		}
		cumulativeCommitSize += currentCommitSize;
		fmt::print(
		    "Final cumulativeCommitSize: {0}, pageCacheCount: {1}\n", cumulativeCommitSize, pager->getPageCacheCount());
		co_await m_extentQueue.flush();
		printf("Commit ExtentQueue getState(): %s\n", m_extentQueue.getState().toString().c_str());
		co_await pager->commit(pager->getLastCommittedVersion() + 1,
		                       ObjectWriter::toValue(m_extentQueue.getState(), Unversioned()));

		Future<Void> onClosed = pager->onClosed();
		pager->close();
		co_await onClosed;
	}

	printf("Reopening pager file from disk.\n");
	pager = new DWALPager(
	    pageSize, extentSize, fileName, cacheSizeBytes, remapCleanupWindowBytes, concurrentExtentReads, false);
	co_await pager->init();

	printf("Starting ExtentQueue FastPath Recovery from Disk.\n");

	// reopen the pager from disk
	extentQueueState = ObjectReader::fromStringRef<ExtentQueueT::QueueState>(pager->getCommitRecord(), Unversioned());
	printf("Recovered ExtentQueue getState(): %s\n", extentQueueState.toString().c_str());
	m_extentQueue.recover(pager, extentQueueState, "ExtentQueueRecovered");

	double intervalStart = timer();
	double start = intervalStart;
	Standalone<VectorRef<LogicalPageID>> extentIDs = co_await pager->getUsedExtents(m_extentQueue.queueID);

	// fire read requests for all used extents
	for (int i = 1; i < extentIDs.size() - 1; i++) {
		LogicalPageID extID = extentIDs[i];
		pager->readExtent(extID);
	}

	PromiseStream<Standalone<VectorRef<ExtentQueueEntry<16>>>> resultStream;
	Future<Void> queueRecoverActor;
	queueRecoverActor = m_extentQueue.peekAllExt(resultStream);
	int entriesRead = 0;
	try {
		while (true) {
			auto res = co_await race(resultStream.getFuture(), queueRecoverActor);
			if (res.index() == 0) {
				Standalone<VectorRef<ExtentQueueEntry<16>>> entries = std::get<0>(std::move(res));
				entriesRead += entries.size();
				if (entriesRead == m_extentQueue.numEntries) {
					break;
				}
			} else if (res.index() == 1) {
				queueRecoverActor = Never();
			} else {
				UNREACHABLE();
			}
		}
	} catch (Error& e) {
		if (e.code() != error_code_end_of_stream) {
			throw;
		}
	}

	double elapsed = timer() - start;
	printf("Completed fastpath extent queue recovery: elapsed=%f entriesRead=%d recoveryRate=%f MB/s\n",
	       elapsed,
	       entriesRead,
	       cumulativeCommitSize / elapsed / 1e6);

	fmt::print("pageCacheCount: {0} extentCacheCount: {1}\n", pager->getPageCacheCount(), pager->getExtentCacheCount());

	pager->extentCacheClear();
	m_extentQueue.resetHeadReader();

	printf("Starting ExtentQueue SlowPath Recovery from Disk.\n");
	intervalStart = timer();
	start = intervalStart;
	// peekAll the queue using regular slow path
	Standalone<VectorRef<ExtentQueueEntry<16>>> entries = co_await m_extentQueue.peekAll();

	elapsed = timer() - start;
	printf("Completed slowpath extent queue recovery: elapsed=%f entriesRead=%d recoveryRate=%f MB/s\n",
	       elapsed,
	       entries.size(),
	       cumulativeCommitSize / elapsed / 1e6);
}

TEST_CASE(":/redwood/performance/set") {
	SignalableActorCollection actors;

	std::string file = params.get("file").orDefault("unittest.redwood-v1");
	int pageSize = params.getInt("pageSize").orDefault(SERVER_KNOBS->REDWOOD_DEFAULT_PAGE_SIZE);
	int extentSize = params.getInt("extentSize").orDefault(SERVER_KNOBS->REDWOOD_DEFAULT_EXTENT_SIZE);
	int64_t pageCacheBytes = params.getInt("pageCacheBytes").orDefault(FLOW_KNOBS->PAGE_CACHE_4K);
	int nodeCount = params.getInt("nodeCount").orDefault(1e9);
	int maxRecordsPerCommit = params.getInt("maxRecordsPerCommit").orDefault(20000);
	int maxKVBytesPerCommit = params.getInt("maxKVBytesPerCommit").orDefault(20e6);
	int64_t kvBytesTarget = params.getInt("kvBytesTarget").orDefault(4e9);
	int minKeyPrefixBytes = params.getInt("minKeyPrefixBytes").orDefault(25);
	int maxKeyPrefixBytes = params.getInt("maxKeyPrefixBytes").orDefault(25);
	int minValueSize = params.getInt("minValueSize").orDefault(100);
	int maxValueSize = params.getInt("maxValueSize").orDefault(500);
	int minConsecutiveRun = params.getInt("minConsecutiveRun").orDefault(1);
	int maxConsecutiveRun = params.getInt("maxConsecutiveRun").orDefault(100);
	char firstKeyChar = params.get("firstKeyChar").orDefault("a")[0];
	char lastKeyChar = params.get("lastKeyChar").orDefault("m")[0];
	int64_t remapCleanupWindowBytes = params.getInt("remapCleanupWindowBytes").orDefault(100LL * 1024 * 1024);
	int concurrentExtentReads =
	    params.getInt("concurrentExtentReads").orDefault(SERVER_KNOBS->REDWOOD_EXTENT_CONCURRENT_READS);
	bool openExisting = params.getInt("openExisting").orDefault(0);
	bool insertRecords = !openExisting || params.getInt("insertRecords").orDefault(0);
	int concurrentSeeks = params.getInt("concurrentSeeks").orDefault(64);
	int concurrentScans = params.getInt("concurrentScans").orDefault(64);
	int seeks = params.getInt("seeks").orDefault(1000000);
	int scans = params.getInt("scans").orDefault(20000);
	int scanWidth = params.getInt("scanWidth").orDefault(50);
	int scanPrefetchBytes = params.getInt("scanPrefetchBytes").orDefault(0);
	bool pagerMemoryOnly = params.getInt("pagerMemoryOnly").orDefault(0);
	bool traceMetrics = params.getInt("traceMetrics").orDefault(0);
	bool destructiveSanityCheck = params.getInt("destructiveSanityCheck").orDefault(0);

	printf("file: %s\n", file.c_str());
	printf("openExisting: %d\n", openExisting);
	printf("insertRecords: %d\n", insertRecords);
	printf("destructiveSanityCheck: %d\n", destructiveSanityCheck);
	printf("pagerMemoryOnly: %d\n", pagerMemoryOnly);
	printf("pageSize: %d\n", pageSize);
	printf("extentSize: %d\n", extentSize);
	printf("pageCacheBytes: %" PRId64 "\n", pageCacheBytes);
	printf("trailingIntegerIndexRange: %d\n", nodeCount);
	printf("maxChangesPerCommit: %d\n", maxRecordsPerCommit);
	printf("minKeyPrefixBytes: %d\n", minKeyPrefixBytes);
	printf("maxKeyPrefixBytes: %d\n", maxKeyPrefixBytes);
	printf("minConsecutiveRun: %d\n", minConsecutiveRun);
	printf("maxConsecutiveRun: %d\n", maxConsecutiveRun);
	printf("minValueSize: %d\n", minValueSize);
	printf("maxValueSize: %d\n", maxValueSize);
	printf("maxCommitSize: %d\n", maxKVBytesPerCommit);
	printf("kvBytesTarget: %" PRId64 "\n", kvBytesTarget);
	printf("KeyLexicon '%c' to '%c'\n", firstKeyChar, lastKeyChar);
	printf("remapCleanupWindowBytes: %" PRId64 "\n", remapCleanupWindowBytes);
	printf("concurrentScans: %d\n", concurrentScans);
	printf("concurrentSeeks: %d\n", concurrentSeeks);
	printf("seeks: %d\n", seeks);
	printf("scans: %d\n", scans);
	printf("scanWidth: %d\n", scanWidth);
	printf("scanPrefetchBytes: %d\n", scanPrefetchBytes);

	// If using stdout for metrics, prevent trace event metrics logger from starting
	if (!traceMetrics) {
		g_redwoodMetricsActor = Void();
		g_redwoodMetrics.clear();
	}

	if (!openExisting) {
		printf("Deleting old test data\n");
		deleteFile(file);
	}

	DWALPager* pager = new DWALPager(
	    pageSize, extentSize, file, pageCacheBytes, remapCleanupWindowBytes, concurrentExtentReads, pagerMemoryOnly);
	auto* btree = new VersionedBTree(pager, file, UID(), {});
	co_await btree->init();
	printf("Initialized.  StorageBytes=%s\n", btree->getStorageBytes().toString().c_str());

	int64_t kvBytesThisCommit = 0;
	int64_t kvBytesTotal = 0;
	int recordsThisCommit = 0;
	Future<Void> commit = Void();
	std::string value(maxValueSize, 'v');

	printf("Starting.\n");
	double intervalStart = timer();
	double start = intervalStart;
	int sinceYield = 0;
	Version version = btree->getLastCommittedVersion();

	if (insertRecords) {
		while (kvBytesTotal < kvBytesTarget) {
			int changesThisVersion = deterministicRandom()->randomInt(0, maxRecordsPerCommit - recordsThisCommit + 1);

			while (changesThisVersion > 0 && kvBytesThisCommit < maxKVBytesPerCommit) {
				KeyValue kv;
				kv.key = randomString(kv.arena(),
				                      deterministicRandom()->randomInt(minKeyPrefixBytes + sizeof(uint32_t),
				                                                       maxKeyPrefixBytes + sizeof(uint32_t) + 1),
				                      firstKeyChar,
				                      lastKeyChar);
				int32_t index = deterministicRandom()->randomInt(0, nodeCount);
				int runLength = deterministicRandom()->randomInt(minConsecutiveRun, maxConsecutiveRun + 1);

				while (runLength > 0 && changesThisVersion > 0) {
					*(uint32_t*)(kv.key.end() - sizeof(uint32_t)) = bigEndian32(index++);
					kv.value = StringRef((uint8_t*)value.data(),
					                     deterministicRandom()->randomInt(minValueSize, maxValueSize + 1));

					btree->set(kv);

					--runLength;
					--changesThisVersion;
					kvBytesThisCommit += kv.key.size() + kv.value.size();
					++recordsThisCommit;
				}

				if (++sinceYield >= 100) {
					sinceYield = 0;
					co_await yield();
				}
			}

			if (kvBytesThisCommit >= maxKVBytesPerCommit || recordsThisCommit >= maxRecordsPerCommit) {
				btree->setOldestReadableVersion(btree->getLastCommittedVersion());
				co_await commit;
				TraceEvent e("RedwoodState");
				btree->toTraceEvent(e);
				e.log();

				printf("Cumulative %.2f MB keyValue bytes written at %.2f MB/s\n",
				       kvBytesTotal / 1e6,
				       kvBytesTotal / (timer() - start) / 1e6);

				commit = commitAndReportLoadProgress(
				    btree, ++version, traceMetrics, kvBytesThisCommit, recordsThisCommit, &intervalStart);

				kvBytesTotal += kvBytesThisCommit;
				kvBytesThisCommit = 0;
				recordsThisCommit = 0;
			}
		}

		co_await commit;
		printf("Cumulative %.2f MB keyValue bytes written at %.2f MB/s\n",
		       kvBytesTotal / 1e6,
		       kvBytesTotal / (timer() - start) / 1e6);
		printf("StorageBytes=%s\n", btree->getStorageBytes().toString().c_str());
	}

	Future<Void> stats = traceMetrics ? Void() : recurring(std::bind_front(&printRedwoodStats), 1.0);

	if (scans > 0) {
		printf("Parallel scans, concurrency=%d, scans=%d, scanWidth=%d, scanPreftchBytes=%d ...\n",
		       concurrentScans,
		       scans,
		       scanWidth,
		       scanPrefetchBytes);
		for (int x = 0; x < concurrentScans; ++x) {
			actors.add(
			    randomScans(btree, scans / concurrentScans, scanWidth, scanPrefetchBytes, firstKeyChar, lastKeyChar));
		}
		co_await actors.signalAndReset();
	}

	if (seeks > 0) {
		printf("Parallel seeks, concurrency=%d, seeks=%d ...\n", concurrentSeeks, seeks);
		for (int x = 0; x < concurrentSeeks; ++x) {
			actors.add(
			    randomSeeks(btree, Optional<Version>(), true, seeks / concurrentSeeks, firstKeyChar, lastKeyChar, 4));
		}
		co_await actors.signalAndReset();
	}

	stats.cancel();

	if (destructiveSanityCheck) {
		co_await btree->clearAllAndCheckSanity();
	}

	Future<Void> closedFuture = btree->onClosed();
	btree->close();
	co_await closedFuture;

	co_await delay(0);
	ASSERT(DWALPager::PageCacheT::Evictor::getEvictor()->empty());
}

struct PrefixSegment {
	int length;
	int cardinality;

	std::string toString() const { return format("{%d bytes, %d choices}", length, cardinality); }
};

// Utility class for generating kv pairs under a prefix pattern
// It currently uses std::string in an abstraction breaking way.
struct KVSource {
	KVSource() = default;

	using PrefixRef = VectorRef<uint8_t>;
	using Prefix = Standalone<PrefixRef>;

	std::vector<PrefixSegment> desc;
	std::vector<std::vector<std::string>> segments;
	std::vector<Prefix> prefixes;
	std::vector<Prefix*> prefixesSorted;
	std::string valueData;
	int prefixLen;
	int lastIndex;
	// TODO there is probably a better way to do this
	Prefix extraRangePrefix;

	explicit KVSource(const std::vector<PrefixSegment>& desc, int numPrefixes = 0) : desc(desc) {
		if (numPrefixes == 0) {
			numPrefixes = 1;
			for (auto& p : desc) {
				numPrefixes *= p.cardinality;
			}
		}

		prefixLen = 0;
		for (auto& s : desc) {
			prefixLen += s.length;
			std::vector<std::string> parts;
			while (parts.size() < s.cardinality) {
				parts.push_back(deterministicRandom()->randomAlphaNumeric(s.length));
			}
			segments.push_back(std::move(parts));
		}

		while (prefixes.size() < numPrefixes) {
			std::string p;
			for (auto& s : segments) {
				p.append(s[deterministicRandom()->randomInt(0, s.size())]);
			}
			prefixes.push_back(PrefixRef((uint8_t*)p.data(), p.size()));
		}

		for (auto& p : prefixes) {
			prefixesSorted.push_back(&p);
		}
		std::sort(prefixesSorted.begin(), prefixesSorted.end(), [](const Prefix* a, const Prefix* b) {
			return KeyRef((uint8_t*)a->begin(), a->size()) < KeyRef((uint8_t*)b->begin(), b->size());
		});

		valueData = deterministicRandom()->randomAlphaNumeric(100000);
		lastIndex = 0;
	}

	// Expands the chosen prefix in the prefix list to hold suffix,
	// fills suffix with random bytes, and returns a reference to the string
	KeyRef getKeyRef(int suffixLen) { return makeKey(randomPrefix(), suffixLen); }

	// Like getKeyRef but uses the same prefix as the last randomly chosen prefix
	KeyRef getAnotherKeyRef(int suffixLen, bool sorted = false) {
		Prefix& p = sorted ? *prefixesSorted[lastIndex] : prefixes[lastIndex];
		return makeKey(p, suffixLen);
	}

	// Like getKeyRef but gets a KeyRangeRef. If samePrefix, it returns a range from the same prefix,
	// otherwise it returns a random range from the entire keyspace
	// Can technically return an empty range with low probability
	KeyRangeRef getKeyRangeRef(bool samePrefix, int suffixLen, bool sorted = false) {
		KeyRef a, b;

		a = getKeyRef(suffixLen);
		// Copy a so that b's Prefix Arena allocation doesn't overwrite a if using the same prefix
		extraRangePrefix.reserve(extraRangePrefix.arena(), a.size());
		a.copyTo((uint8_t*)extraRangePrefix.begin());
		a = KeyRef(extraRangePrefix.begin(), a.size());

		if (samePrefix) {
			b = getAnotherKeyRef(suffixLen, sorted);
		} else {
			b = getKeyRef(suffixLen);
		}

		if (a < b) {
			return KeyRangeRef(a, b);
		} else {
			return KeyRangeRef(b, a);
		}
	}

	KeyRef getValue(int len) { return KeyRef(valueData).substr(0, len); }

	// Move lastIndex to the next position, wrapping around to 0
	void nextPrefix() {
		++lastIndex;
		if (lastIndex == prefixes.size()) {
			lastIndex = 0;
		}
	}

	Prefix& randomPrefix() {
		lastIndex = deterministicRandom()->randomInt(0, prefixes.size());
		return prefixes[lastIndex];
	}

	static KeyRef makeKey(Prefix& p, int suffixLen) {
		p.reserve(p.arena(), p.size() + suffixLen);
		uint8_t* wptr = p.end();
		for (int i = 0; i < suffixLen; ++i) {
			*wptr++ = (uint8_t)deterministicRandom()->randomAlphaNumeric();
		}
		return KeyRef(p.begin(), p.size() + suffixLen);
	}

	int numPrefixes() const { return prefixes.size(); };

	std::string toString() const {
		return format("{prefixLen=%d prefixes=%d format=%s}", prefixLen, numPrefixes(), ::toString(desc).c_str());
	}
};

Future<StorageBytes> getStableStorageBytes(IKeyValueStore* kvs) {
	StorageBytes sb = kvs->getStorageBytes();

	// Wait for StorageBytes used metric to stabilize
	while (true) {
		co_await kvs->commit();
		StorageBytes sb2 = kvs->getStorageBytes();
		bool stable = sb2.used == sb.used;
		sb = sb2;
		if (stable) {
			break;
		}
	}

	co_return sb;
}

Future<Void> prefixClusteredInsert(IKeyValueStore* kvs,
                                   int suffixSize,
                                   int valueSize,
                                   KVSource source,
                                   int recordCountTarget,
                                   bool usePrefixesInOrder,
                                   bool clearAfter) {
	int commitTarget = 5e6;

	int recordSize = source.prefixLen + suffixSize + valueSize;
	int64_t kvBytesTarget = (int64_t)recordCountTarget * recordSize;
	int recordsPerPrefix = recordCountTarget / source.numPrefixes();

	fmt::print("\nstoreType: {}\n", static_cast<int>(kvs->getType()));
	fmt::print("commitTarget: {}\n", commitTarget);
	fmt::print("prefixSource: {}\n", source.toString());
	fmt::print("usePrefixesInOrder: {}\n", usePrefixesInOrder);
	fmt::print("suffixSize: {}\n", suffixSize);
	fmt::print("valueSize: {}\n", valueSize);
	fmt::print("recordSize: {}\n", recordSize);
	fmt::print("recordsPerPrefix: {}\n", recordsPerPrefix);
	fmt::print("recordCountTarget: {}\n", recordCountTarget);
	fmt::print("kvBytesTarget: {}\n", kvBytesTarget);

	int64_t kvBytes = 0;
	int64_t kvBytesTotal = 0;
	int records = 0;
	Future<Void> commit = Void();
	{
		// Preserve the benchmark's random sequence and release the string before suspension.
		[[maybe_unused]] const auto value = deterministicRandom()->randomAlphaNumeric(1e6);
	}

	co_await kvs->init();

	double intervalStart = timer();
	double start = intervalStart;

	std::function<void()> stats = [&]() {
		double elapsed = timer() - start;
		printf("Cumulative stats: %.2f seconds  %.2f MB keyValue bytes  %d records  %.2f MB/s  %.2f rec/s\r",
		       elapsed,
		       kvBytesTotal / 1e6,
		       records,
		       kvBytesTotal / elapsed / 1e6,
		       records / elapsed);
		fflush(stdout);
	};

	while (kvBytesTotal < kvBytesTarget) {
		co_await yield();

		for (int i = 0; i < recordsPerPrefix; ++i) {
			KeyValueRef kv(source.getAnotherKeyRef(suffixSize, usePrefixesInOrder), source.getValue(valueSize));
			kvs->set(kv);
			kvBytes += kv.expectedSize();
			++records;

			if (kvBytes >= commitTarget) {
				co_await commit;
				stats();
				commit = kvs->commit();
				kvBytesTotal += kvBytes;
				if (kvBytesTotal >= kvBytesTarget) {
					break;
				}
				kvBytes = 0;
			}
		}

		// Use every prefix, one at a time
		source.nextPrefix();
	}

	co_await commit;
	// TODO is it desired that not all records are committed? This could commit again to ensure any records set()
	// since the last commit are persisted. For the purposes of how this is used currently, I don't think it matters
	// though
	stats();
	printf("\n");

	intervalStart = timer();
	StorageBytes sb = co_await getStableStorageBytes(kvs);
	printf("storageBytes: %s (stable after %.2f seconds)\n", toString(sb).c_str(), timer() - intervalStart);

	if (clearAfter) {
		printf("Clearing all keys\n");
		intervalStart = timer();
		kvs->clear(KeyRangeRef(""_sr, "\xff"_sr));
		StorageBytes sbClear = co_await getStableStorageBytes(kvs);
		printf("Cleared all keys in %.2f seconds, final storageByte: %s\n",
		       timer() - intervalStart,
		       toString(sbClear).c_str());
	}
}

Future<Void> sequentialInsert(IKeyValueStore* kvs, int prefixLen, int valueSize, int recordCountTarget) {
	int commitTarget = 5e6;

	KVSource source({ { prefixLen, 1 } });
	int recordSize = source.prefixLen + sizeof(uint64_t) + valueSize;
	int64_t kvBytesTarget = (int64_t)recordCountTarget * recordSize;

	fmt::print("\nstoreType: {}\n", static_cast<int>(kvs->getType()));
	fmt::print("commitTarget: {}\n", commitTarget);
	fmt::print("valueSize: {}\n", valueSize);
	fmt::print("recordSize: {}\n", recordSize);
	fmt::print("recordCountTarget: {}\n", recordCountTarget);
	fmt::print("kvBytesTarget: {}\n", kvBytesTarget);

	int64_t kvBytes = 0;
	int64_t kvBytesTotal = 0;
	int records = 0;
	Future<Void> commit = Void();
	{
		// Preserve the benchmark's random sequence and release the string before suspension.
		[[maybe_unused]] const auto value = deterministicRandom()->randomAlphaNumeric(1e6);
	}

	co_await kvs->init();

	double intervalStart = timer();
	double start = intervalStart;

	std::function<void()> stats = [&]() {
		double elapsed = timer() - start;
		printf("Cumulative stats: %.2f seconds  %.2f MB keyValue bytes  %d records  %.2f MB/s  %.2f rec/s\r",
		       elapsed,
		       kvBytesTotal / 1e6,
		       records,
		       kvBytesTotal / elapsed / 1e6,
		       records / elapsed);
		fflush(stdout);
	};

	uint64_t c = 0;
	Key key = source.getKeyRef(sizeof(uint64_t));

	while (kvBytesTotal < kvBytesTarget) {
		co_await yield();
		*(uint64_t*)(key.end() - sizeof(uint64_t)) = bigEndian64(c);
		KeyValueRef kv(key, source.getValue(valueSize));
		kvs->set(kv);
		kvBytes += kv.expectedSize();
		++records;

		if (kvBytes >= commitTarget) {
			co_await commit;
			stats();
			commit = kvs->commit();
			kvBytesTotal += kvBytes;
			if (kvBytesTotal >= kvBytesTarget) {
				break;
			}
			kvBytes = 0;
		}
		++c;
	}

	co_await commit;
	stats();
	printf("\n");
}

Future<Void> closeKVS(IKeyValueStore* kvs, bool dispose = false) {
	Future<Void> closed = kvs->onClosed();
	if (dispose) {
		kvs->dispose();
	} else {
		kvs->close();
	}
	return closed;
}

Future<Void> doPrefixInsertComparison(int suffixSize,
                                      int valueSize,
                                      int recordCountTarget,
                                      bool usePrefixesInOrder,
                                      KVSource source) {

	deleteFile("test.redwood-v1");
	co_await delay(5);
	IKeyValueStore* redwood = openKVStore(KeyValueStoreType::SSD_REDWOOD_V1, "test.redwood-v1", UID(), 0);
	co_await prefixClusteredInsert(redwood, suffixSize, valueSize, source, recordCountTarget, usePrefixesInOrder, true);
	co_await closeKVS(redwood);
	printf("\n");

	deleteFile("test.sqlite");
	deleteFile("test.sqlite-wal");
	co_await delay(5);
	IKeyValueStore* sqlite = openKVStore(KeyValueStoreType::SSD_BTREE_V2, "test.sqlite", UID(), 0);
	co_await prefixClusteredInsert(sqlite, suffixSize, valueSize, source, recordCountTarget, usePrefixesInOrder, true);
	co_await closeKVS(sqlite);
	printf("\n");
}

TEST_CASE(":/redwood/performance/prefixSizeComparison") {
	int suffixSize = params.getInt("suffixSize").orDefault(12);
	int valueSize = params.getInt("valueSize").orDefault(100);
	int recordCountTarget = params.getInt("recordCountTarget").orDefault(100e6);
	bool usePrefixesInOrder = params.getInt("usePrefixesInOrder").orDefault(0);

	co_await doPrefixInsertComparison(
	    suffixSize, valueSize, recordCountTarget, usePrefixesInOrder, KVSource({ { 10, 100000 } }));
	co_await doPrefixInsertComparison(
	    suffixSize, valueSize, recordCountTarget, usePrefixesInOrder, KVSource({ { 16, 100000 } }));
	co_await doPrefixInsertComparison(
	    suffixSize, valueSize, recordCountTarget, usePrefixesInOrder, KVSource({ { 32, 100000 } }));
	co_await doPrefixInsertComparison(suffixSize,
	                                  valueSize,
	                                  recordCountTarget,
	                                  usePrefixesInOrder,
	                                  KVSource({ { 4, 5 }, { 12, 1000 }, { 8, 5 }, { 8, 4 } }));
}

TEST_CASE(":/redwood/performance/sequentialInsert") {
	int prefixLen = params.getInt("prefixLen").orDefault(30);
	int valueSize = params.getInt("valueSize").orDefault(100);
	int recordCountTarget = params.getInt("recordCountTarget").orDefault(100e6);

	deleteFile("test.redwood-v1");
	co_await delay(5);
	IKeyValueStore* redwood = openKVStore(KeyValueStoreType::SSD_REDWOOD_V1, "test.redwood-v1", UID(), 0);
	co_await sequentialInsert(redwood, prefixLen, valueSize, recordCountTarget);
	co_await closeKVS(redwood);
	printf("\n");
}

// singlePrefix forces the range read to have the start and end key with the same prefix
Future<Void> randomRangeScans(IKeyValueStore* kvs,
                              int suffixSize,
                              KVSource source,
                              int valueSize,
                              int recordCountTarget,
                              bool singlePrefix,
                              int rowLimit,
                              int byteLimit,
                              Optional<ReadOptions> options = Optional<ReadOptions>()) {
	fmt::print("\nstoreType: {}\n", static_cast<int>(kvs->getType()));
	fmt::print("prefixSource: {}\n", source.toString());
	fmt::print("suffixSize: {}\n", suffixSize);
	fmt::print("recordCountTarget: {}\n", recordCountTarget);
	fmt::print("singlePrefix: {}\n", singlePrefix);
	fmt::print("rowLimit: {}\n", rowLimit);

	int64_t recordSize = source.prefixLen + suffixSize + valueSize;
	int64_t bytesRead = 0;
	int64_t recordsRead = 0;
	int queries = 0;
	int64_t nextPrintRecords = 1e5;

	double start = timer();
	std::function<void()> stats = [&]() {
		double elapsed = timer() - start;
		fmt::print("Cumulative stats: {0:.2f} seconds  {1} queries {2:.2f} MB {3} records  {4:.2f} qps {5:.2f} MB/s  "
		           "{6:.2f} rec/s\r\n",
		           elapsed,
		           queries,
		           bytesRead / 1e6,
		           recordsRead,
		           queries / elapsed,
		           bytesRead / elapsed / 1e6,
		           recordsRead / elapsed);
		fflush(stdout);
	};

	while (recordsRead < recordCountTarget) {
		KeyRangeRef range = source.getKeyRangeRef(singlePrefix, suffixSize);
		int rowLim = (deterministicRandom()->randomInt(0, 2) != 0) ? rowLimit : -rowLimit;

		RangeResult result = co_await kvs->readRange(range, rowLim, byteLimit, options);

		recordsRead += result.size();
		bytesRead += result.size() * recordSize;
		++queries;

		// log stats with exponential backoff
		if (recordsRead >= nextPrintRecords) {
			stats();
			nextPrintRecords *= 2;
		}
	}

	stats();
	printf("\n");
}

TEST_CASE(":/redwood/performance/randomRangeScans") {
	int prefixLen = 30;
	int suffixSize = 12;
	int valueSize = 100;
	int maxByteLimit = std::numeric_limits<int>::max();

	// TODO change to 100e8 after figuring out no-disk redwood mode
	int writeRecordCountTarget = 1e6;
	int queryRecordTarget = 1e7;
	int writePrefixesInOrder = false;

	KVSource source({ { prefixLen, 1000 } });

	deleteFile("test.redwood-v1");
	co_await delay(5);
	IKeyValueStore* redwood = openKVStore(KeyValueStoreType::SSD_REDWOOD_V1, "test.redwood-v1", UID(), 0);
	co_await prefixClusteredInsert(
	    redwood, suffixSize, valueSize, source, writeRecordCountTarget, writePrefixesInOrder, false);

	// divide targets for tiny queries by 10 because they are much slower
	co_await randomRangeScans(redwood, suffixSize, source, valueSize, queryRecordTarget / 10, true, 10, maxByteLimit);
	co_await randomRangeScans(redwood, suffixSize, source, valueSize, queryRecordTarget, true, 1000, maxByteLimit);
	co_await randomRangeScans(redwood, suffixSize, source, valueSize, queryRecordTarget / 10, false, 100, maxByteLimit);
	co_await randomRangeScans(redwood, suffixSize, source, valueSize, queryRecordTarget, false, 10000, maxByteLimit);
	co_await randomRangeScans(redwood, suffixSize, source, valueSize, queryRecordTarget, false, 1000000, maxByteLimit);
	co_await closeKVS(redwood);
	printf("\n");
}

TEST_CASE(":/redwood/performance/histograms") {
	// Time needed to log 33 histograms.
	std::vector<Reference<Histogram>> histograms;
	for (int i = 0; i < 33; i++) {
		std::string levelString = "L" + std::to_string(i);
		histograms.push_back(Histogram::getHistogram("histogramTest"_sr, levelString, Histogram::Unit::bytes));
	}
	for (int i = 0; i < 33; i++) {
		for (int j = 0; j < 32; j++) {
			histograms[i]->sample(std::pow(2, j));
		}
	}
	auto t_start = std::chrono::high_resolution_clock::now();
	for (int i = 0; i < 33; i++) {
		histograms[i]->writeToLog(30.0);
	}
	auto t_end = std::chrono::high_resolution_clock::now();
	double elapsed_time_ms = std::chrono::duration<double, std::milli>(t_end - t_start).count();
	std::cout << "Time needed to log 33 histograms (millisecond): " << elapsed_time_ms << std::endl;

	return Void();
}
