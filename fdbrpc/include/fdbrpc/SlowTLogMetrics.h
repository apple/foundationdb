/*
 * SlowTLogMetrics.h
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

#pragma once

#include <cmath>
#include <cstdint>
#include <map>
#include <string>
#include <utility>

#include "flow/IRandom.h"
#include "flow/Knobs.h"
#include "flow/Trace.h"
#include "flow/network.h"
#include "fdbrpc/DDSketch.h"

namespace slow_tlog {

inline constexpr char const* EVENT_NAME = "SlowTLogMetrics";
inline constexpr double RELATIVE_ERROR = 0.005;
inline std::string durableKey(UID id) {
	return "Durable" + id.toString();
}
inline std::string pushKey(UID id) {
	return "Push" + id.toString();
}
inline int64_t currentMinute() {
	return static_cast<int64_t>(std::floor(g_network->timer() / 60.0));
}

enum class Metric { Durable, Push, Write, Sync };

// One sampler per worker, accessed only on the network thread. Use the TLog ID for
// role-specific samples. Write and sync cover all KAIO files in the process.
class Sampler {
	using Sketches = std::map<std::pair<Metric, UID>, DDSketch<double>>;
	int64_t minute = -1;
	Sketches current;
	Sketches previous;

	void advance(int64_t nowMinute);

public:
	void add(int64_t nowMinute, Metric metric, double seconds, UID logId = {});
	TraceEventFields completedMinute(int64_t nowMinute);
};

inline Sampler* sampler() {
	return FLOW_KNOBS->ENABLE_SLOW_TLOG_DETECTION
	           ? static_cast<Sampler*>(g_network->global(INetwork::enSlowTLogMetrics))
	           : nullptr;
}

inline void record(Metric metric, double seconds, UID logId = {}) {
	if (auto* samples = sampler()) {
		samples->add(currentMinute(), metric, seconds, logId);
	}
}

} // namespace slow_tlog
