/*
 * RedwoodCompare.cpp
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

#include "fdbclient/KnobValue.h"
#include "fdbserver/core/Knobs.h"
#include "fdbserver/core/WorkerInterface.h"
#include "fdbserver/kvstore/IKeyValueStore.h"
#include "flow/UnitTest.h"
#include "fmt/format.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#ifdef __linux__
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <numeric>
#endif
#include <string>
#include <vector>

namespace {
constexpr int count = 1 << 18;
constexpr int batch = 8192;
constexpr int cacheBytes = 256 << 20;
constexpr int width = 64;
constexpr uint64_t offsetBasis = 14695981039346656037ULL;

using Clock = std::chrono::steady_clock;
void report(const char* name, Clock::time_point start, int ops, uint64_t check) {
	double seconds = std::chrono::duration<double>(Clock::now() - start).count();
	fmt::print("COMPARE,{},{},{:.9f},{}\n", name, ops, seconds, check);
}

uint32_t next(uint32_t& state) {
	state ^= state << 13;
	state ^= state >> 17;
	state ^= state << 5;
	return state;
}

uint64_t mix(uint64_t hash, uint8_t byte) {
	return (hash ^ byte) * 1099511628211ULL;
}

template <size_t N>
StringRef refBytes(const std::array<uint8_t, N>& bytes) {
	return StringRef(bytes.data(), N);
}

void writeNumber(uint8_t* dest, uint32_t n) {
	for (int j = 0; j < 4; ++j)
		dest[j] = n >> (24 - 8 * j);
}

Future<Void> closeStore(IKeyValueStore* store) {
	Future<Void> closed = store->onClosed();
	store->close();
	return closed;
}
} // namespace

// Keep this workload in sync with examples/compare.rs. The driver checks every result line.
TEST_CASE(":/redwood/performance/compare") {
	struct Restore {
		int size = SERVER_KNOBS->REDWOOD_DEFAULT_PAGE_SIZE;
		~Restore() { setServerKnob("redwood_default_page_size", KnobValueRef::create(size)); }
	} restore;
	const char* size = std::getenv("REDWOOD_COMPARE_PAGE_SIZE");
	int pageSize = size ? std::stoi(size) : 4096;
	ASSERT(pageSize == 4096 || pageSize == 8192);
	setServerKnob("redwood_default_page_size", KnobValueRef::create(pageSize));
	ASSERT(SERVER_KNOBS->REDWOOD_DEFAULT_PAGE_SIZE == pageSize);
	std::string path = params.getDataDir() + "/compare.redwood-v1";
	auto* store = keyValueStoreRedwoodV1(path, UID(), {}, cacheBytes);
	co_await store->init();

	std::vector<std::array<uint8_t, 32>> keys(count + 1);
	std::vector<std::array<uint8_t, 100>> values(count);
	for (int i = 0; i <= count; ++i) {
		keys[i].fill('/');
		writeNumber(keys[i].data() + 8, i / 256);
		writeNumber(keys[i].data() + 28, i);
		if (i != count) {
			values[i].fill('v');
			writeNumber(values[i].data(), i);
		}
	}

	uint32_t state = 42;
	auto start = Clock::now();
	for (int i = 0; i < count; ++i) {
		store->set(KeyValueRef(refBytes(keys[i]), refBytes(values[i])));
		if ((i + 1) % batch == 0)
			co_await store->commit();
	}
	report("insert", start, count, 0);

	// Visit all pages before timing point and range reads.
	for (int i = 0; i < count; i += batch) {
		auto rows = co_await store->readRange(KeyRangeRef(refBytes(keys[i]), refBytes(keys[i + batch])));
		ASSERT(rows.size() == batch);
		for (int j = 0; j < batch; ++j) {
			ASSERT(rows[j].key == refBytes(keys[i + j]));
			ASSERT(rows[j].value == refBytes(values[i + j]));
		}
	}

	uint64_t hash = offsetBasis;
	start = Clock::now();
	for (int i = 0; i < count; ++i) {
		int index = next(state) % count;
		auto value = co_await store->readValue(refBytes(keys[index]));
		ASSERT(value.present());
		hash = mix(hash, value.get()[3]);
	}
	report("point", start, count, hash);

	for (int direction = 1; direction >= -1; direction -= 2) {
		hash = offsetBasis;
		start = Clock::now();
		for (int i = 0; i < count / 8; ++i) {
			int first = next(state) % (count - width + 1);
			auto rows = co_await store->readRange(KeyRangeRef(refBytes(keys[first]), refBytes(keys[first + width])),
			                                      direction * width);
			ASSERT(rows.size() == width && rows.more);
			for (const auto& kv : rows)
				hash = mix(mix(hash, kv.key[31]), kv.value[3]);
		}
		report(direction > 0 ? "forward" : "reverse", start, count / 8, hash);
	}

	for (int mixed = 0; mixed <= 1; ++mixed) {
		int ops = mixed ? count / 4 : count / 2;
		start = Clock::now();
		for (int i = 0; i < ops; ++i) {
			int index = next(state) % count;
			if (mixed && i % 4 == 0) {
				store->clear(KeyRangeRef(refBytes(keys[index]), refBytes(keys[std::min(count, index + 8)])));
			} else {
				store->set(KeyValueRef(refBytes(keys[index]), refBytes(values[i])));
			}
			if ((i + 1) % batch == 0)
				co_await store->commit();
		}
		report(mixed ? "mixed" : "overwrite", start, ops, 0);
		// Validate every surviving byte. Reopen after the final commit.
		if (mixed) {
			co_await closeStore(store);
			store = keyValueStoreRedwoodV1(path, UID(), {}, cacheBytes);
			co_await store->init();
		}
		hash = offsetBasis;
		int size = 0;
		for (int i = 0; i < count; i += batch) {
			auto rows = co_await store->readRange(KeyRangeRef(refBytes(keys[i]), refBytes(keys[i + batch])));
			ASSERT(!rows.more);
			size += rows.size();
			for (const auto& kv : rows) {
				ASSERT(kv.key.size() == 32 && kv.value.size() == 100);
				for (auto byte : kv.key)
					hash = mix(hash, byte);
				for (auto byte : kv.value)
					hash = mix(hash, byte);
			}
		}
		fmt::print("COMPARE,{},{},0,{}\n", mixed ? "reopen" : "updated", size, hash);
	}
	// Exercise holes, short prefixes and soft byte limits after reopening.
	hash = offsetBasis;
	for (int i = 0; i < 1024; ++i) {
		int j = next(state) % (count - 16);
		auto prefix = co_await store->readValuePrefix(refBytes(keys[j]), i % 5);
		hash = mix(hash, prefix.present());
		if (prefix.present()) {
			for (auto b : prefix.get())
				hash = mix(hash, b);
		}
		auto rows = co_await store->readRange(
		    KeyRangeRef(refBytes(keys[j]), refBytes(keys[j + 16])), i % 11 - 5, 131 + i % 267);
		hash = mix(mix(hash, rows.size()), rows.more);
		for (const auto& kv : rows)
			hash = mix(mix(hash, kv.key[31]), kv.value[3]);
	}
	fmt::print("COMPARE,limits,1024,0,{}\n", hash);
	co_await closeStore(store);
}

#ifdef __linux__
namespace {
constexpr int coldCount = 1 << 20;
constexpr int coldCache = 8 << 20;

std::array<uint8_t, 32> coldKey(uint32_t i) {
	std::array<uint8_t, 32> key;
	key.fill('/');
	writeNumber(key.data() + 8, i / 256);
	writeNumber(key.data() + 28, i);
	return key;
}

std::array<uint8_t, 100> coldValue(uint32_t i) {
	std::array<uint8_t, 100> value;
	value.fill('v');
	writeNumber(value.data(), i);
	return value;
}

uint64_t readBytes() {
	std::ifstream io("/proc/self/io");
	std::string field;
	uint64_t bytes;
	while (io >> field >> bytes) {
		if (field == "read_bytes:")
			return bytes;
	}
	throw operation_failed();
}

void checkDirect(const std::string& path) {
	bool found = false;
	for (auto const& entry : std::filesystem::directory_iterator("/proc/self/fd")) {
		std::error_code ec;
		if (std::filesystem::equivalent(entry.path(), path, ec)) {
			int fd = std::stoi(entry.path().filename().string());
			int flags = fcntl(fd, F_GETFL);
			ASSERT(flags >= 0 && (flags & O_DIRECT));
			found = true;
		}
	}
	ASSERT(found);
}

struct ColdPhase {
	const char* name;
	int queries;
	int rows; // Negative for reverse.
	int stride;
	int jitter;
};

std::vector<int> probes(ColdPhase phase) {
	std::vector<int> starts(phase.queries);
	std::iota(starts.begin(), starts.end(), 0);
	uint32_t state = 42;
	if (phase.stride && phase.jitter) {
		for (int i = phase.queries - 1; i > 0; --i)
			std::swap(starts[i], starts[next(state) % (i + 1)]);
	}
	for (auto& i : starts)
		i = i * phase.stride + (phase.jitter ? next(state) % phase.jitter : 0);
	return starts;
}

uint64_t checkValue(uint64_t hash, StringRef value, int i) {
	auto expected = coldValue(i);
	ASSERT(value == refBytes(expected));
	for (int j = 0; j < 4; ++j)
		hash = mix(hash, value[j]);
	return hash;
}

double elapsed(Clock::time_point start) {
	return std::chrono::duration<double>(Clock::now() - start).count();
}
} // namespace

// Mirrors examples/cold.rs. Close and reopen before every timed phase.
TEST_CASE(":/redwood/performance/cold") {
	struct Restore {
		int size = SERVER_KNOBS->REDWOOD_DEFAULT_PAGE_SIZE;
		~Restore() { setServerKnob("redwood_default_page_size", KnobValueRef::create(size)); }
	} restore;
	const char* size = std::getenv("REDWOOD_COMPARE_PAGE_SIZE");
	int pageSize = size ? std::stoi(size) : restore.size;
	ASSERT(pageSize == 4096 || pageSize == 8192);
	setServerKnob("redwood_default_page_size", KnobValueRef::create(pageSize));
	ASSERT(SERVER_KNOBS->REDWOOD_DEFAULT_PAGE_SIZE == pageSize);
	ASSERT(SERVER_KNOBS->REDWOOD_KVSTORE_RANGE_PREFETCH);
	std::string path = params.getDataDir() + "/cold.redwood-v1";
	ASSERT(!std::filesystem::exists(path));
	auto* store = keyValueStoreRedwoodV1(path, UID(), {}, coldCache);
	co_await store->init();
	for (int i = 0; i < coldCount; ++i) {
		store->set(KeyValueRef(refBytes(coldKey(i)), refBytes(coldValue(i))));
		if ((i + 1) % batch == 0)
			co_await store->commit();
	}
	// Atomic creation publishes the filename on the first sync.
	checkDirect(path);
	co_await closeStore(store);

	static constexpr ColdPhase phases[] = {
		{ "point", 8192, 1, 128, 32 },
		{ "forward", 4096, 64, 256, 96 },
		{ "reverse", 4096, -64, 256, 96 },
		{ "sweep", 1024, 1024, 1024, 0 },
		{ "random", 16384, 1, 0, coldCount },
	};
	for (auto phase : phases) {
		auto starts = probes(phase);
		auto before = readBytes();
		auto start = Clock::now();
		store = keyValueStoreRedwoodV1(path, UID(), {}, coldCache);
		co_await store->init();
		double reopenSeconds = elapsed(start);
		auto reopenBytes = readBytes() - before;
		checkDirect(path);

		uint64_t hash = offsetBasis;
		int length = std::abs(phase.rows);
		before = readBytes();
		start = Clock::now();
		for (int i : starts) {
			auto lo = coldKey(i);
			if (length == 1) {
				auto value = co_await store->readValue(refBytes(lo));
				ASSERT(value.present());
				hash = checkValue(hash, value.get(), i);
			} else {
				auto hi = coldKey(i + length);
				auto rows = co_await store->readRange(KeyRangeRef(refBytes(lo), refBytes(hi)), phase.rows);
				ASSERT(rows.size() == length && rows.more);
				for (int j = 0; j < length; ++j) {
					int n = i + (phase.rows > 0 ? j : length - 1 - j);
					ASSERT(rows[j].key == refBytes(coldKey(n)));
					hash = checkValue(hash, rows[j].value, n);
				}
			}
		}
		double seconds = elapsed(start);
		auto bytes = readBytes() - before;
		fmt::print("COLD,{},{},{},{:.9f},{},{},{:.9f},{}\n",
		           phase.name,
		           phase.queries,
		           phase.queries * length,
		           seconds,
		           bytes,
		           hash,
		           reopenSeconds,
		           reopenBytes);
		co_await closeStore(store);
	}
}
#endif
