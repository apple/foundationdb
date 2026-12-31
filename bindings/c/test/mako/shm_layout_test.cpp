/*
 * shm_layout_test.cpp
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

// Checks that every slot in mako's shared statistics region fits inside the size mako maps for it.

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>

// doctest comes first because flow/Platform.h, which shm.hpp includes, redefines exit
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include "doctest.h"

#include "shm.hpp"

using namespace mako;

namespace {

constexpr size_t GUARD_BYTES = 4096;
constexpr unsigned char SENTINEL = 0xA5;

struct Layout {
	int num_processes;
	int num_threads;
	int num_workers;
};

// Build mode uses one worker per thread; async run mode uses one per in-flight transaction
constexpr Layout LAYOUTS[] = { { 1, 1, 1 }, { 3, 1, 1 },  { 4, 1, 1 },   { 8, 1, 1 }, { 1, 4, 4 },
	                           { 2, 3, 3 }, { 4, 2, 64 }, { 7, 4, 128 }, { 16, 8, 8 } };

uintptr_t address(const void* p) {
	return reinterpret_cast<uintptr_t>(p);
}

using Buffer = std::unique_ptr<unsigned char, decltype(&std::free)>;

// Allocates the region mako maps plus a guard area filled with SENTINEL
Buffer allocateWithGuard(size_t size, size_t& total) {
	total = (size + GUARD_BYTES + 63) / 64 * 64;
	auto buffer = Buffer(static_cast<unsigned char*>(std::aligned_alloc(64, total)), &std::free);
	if (buffer) {
		std::memset(buffer.get(), SENTINEL, total);
	}
	return buffer;
}

} // namespace

TEST_CASE("slots lie inside storageSize and do not overlap") {
	for (const auto& layout : LAYOUTS) {
		CAPTURE(layout.num_processes);
		CAPTURE(layout.num_threads);
		CAPTURE(layout.num_workers);
		const auto size = shared_memory::storageSize(layout.num_processes, layout.num_threads, layout.num_workers);
		auto total = size_t{};
		auto buffer = allocateWithGuard(size, total);
		REQUIRE(buffer);
		const auto base = address(buffer.get());
		auto shm = shared_memory::Access(buffer.get(), layout.num_processes, layout.num_threads, layout.num_workers);

		const auto last_process = layout.num_processes - 1;
		const auto workers_end =
		    address(&shm.workerStatsSlot(last_process, layout.num_workers - 1)) + sizeof(WorkflowStatistics);
		const auto threads_begin = address(&shm.threadStatsSlot(0, 0));
		const auto threads_end =
		    address(&shm.threadStatsSlot(last_process, layout.num_threads - 1)) + sizeof(ThreadStatistics);
		const auto processes_begin = address(&shm.processStatsSlot(0));
		const auto processes_end = address(&shm.processStatsSlot(last_process)) + sizeof(ProcessStatistics);

		CHECK(workers_end <= threads_begin);
		CHECK(threads_end <= processes_begin);
		CHECK(processes_end == base + size);
		CHECK(shm.size() == size);
	}
}

TEST_CASE("initMemory writes nothing past storageSize") {
	for (const auto& layout : LAYOUTS) {
		CAPTURE(layout.num_processes);
		CAPTURE(layout.num_threads);
		CAPTURE(layout.num_workers);
		const auto size = shared_memory::storageSize(layout.num_processes, layout.num_threads, layout.num_workers);
		auto total = size_t{};
		auto buffer = allocateWithGuard(size, total);
		REQUIRE(buffer);

		auto shm = shared_memory::Access(buffer.get(), layout.num_processes, layout.num_threads, layout.num_workers);
		shm.initMemory();

		auto guard_intact = true;
		for (auto i = size; i < total; i++) {
			guard_intact = guard_intact && buffer.get()[i] == SENTINEL;
		}
		CHECK(guard_intact);

		// WorkflowStatistics owns heap memory, so destroy what initMemory constructed
		for (auto p = 0; p < layout.num_processes; p++) {
			for (auto w = 0; w < layout.num_workers; w++) {
				shm.workerStatsSlot(p, w).~WorkflowStatistics();
			}
		}
	}
}
