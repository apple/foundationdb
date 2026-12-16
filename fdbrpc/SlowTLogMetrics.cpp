/*
 * SlowTLogMetrics.cpp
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

#include "fdbrpc/SlowTLogMetrics.h"
#include "flow/UnitTest.h"

#include <limits>
#include <fmt/format.h>

namespace slow_tlog {

void Sampler::advance(int64_t nowMinute) {
	if (nowMinute == minute) {
		return;
	}
	previous.clear();
	if (nowMinute == minute + 1) {
		previous.swap(current);
	} else {
		// A clock step or an idle gap invalidates both windows.
		current.clear();
	}
	minute = nowMinute;
}

void Sampler::add(int64_t nowMinute, Metric metric, double seconds, UID logId) {
	if (!std::isfinite(seconds) || seconds < 0) {
		return;
	}
	advance(nowMinute);
	auto it = current.try_emplace(std::make_pair(metric, logId), RELATIVE_ERROR).first;
	it->second.addSample(seconds);
}

TraceEventFields Sampler::completedMinute(int64_t nowMinute) {
	advance(nowMinute);
	TraceEventFields result;
	result.addField("Minute", std::to_string(minute - 1));
	for (auto& [key, sketch] : previous) {
		std::string name;
		switch (key.first) {
		case Metric::Durable:
			name = durableKey(key.second);
			break;
		case Metric::Push:
			name = pushKey(key.second);
			break;
		case Metric::Write:
			name = "Write";
			break;
		case Metric::Sync:
			name = "Sync";
			break;
		}
		result.addField(std::move(name), fmt::format("{}", sketch.percentile(0.999)));
	}
	return result;
}

TEST_CASE("/fdbrpc/SlowTLogMetrics/CompletedMinute") {
	Sampler samples;
	const UID a(1, 2), b(3, 4);
	// The 99.9th percentile is the second largest of these 1001 observations.
	for (int i = 0; i < 999; ++i) {
		samples.add(10, Metric::Push, 0.001, a);
	}
	samples.add(10, Metric::Push, 0.100, a);
	samples.add(10, Metric::Push, 1.000, a);
	samples.add(10, Metric::Push, 0.002, b);
	samples.add(10, Metric::Durable, 0.080, a);
	samples.add(10, Metric::Write, 0.075);
	ASSERT(samples.completedMinute(10).size() == 1);

	samples.add(11, Metric::Sync, 0.005);
	const auto result = samples.completedMinute(11);
	ASSERT(result.getInt64("Minute") == 10);
	ASSERT(result.size() == 5);
	ASSERT(std::abs(result.getDouble(pushKey(a)) - 0.100) < 0.001);
	ASSERT(std::abs(result.getDouble(pushKey(b)) - 0.002) < 0.00002);
	ASSERT(std::abs(result.getDouble(durableKey(a)) - 0.080) < 0.0008);
	ASSERT(std::abs(result.getDouble("Write") - 0.075) < 0.00075);
	ASSERT(samples.completedMinute(11).size() == 5);

	const auto next = samples.completedMinute(12);
	ASSERT(next.getInt64("Minute") == 11);
	ASSERT(next.size() == 2);
	ASSERT(std::abs(next.getDouble("Sync") - 0.005) < 0.00005);
	return Void();
}

TEST_CASE("/fdbrpc/SlowTLogMetrics/MissingData") {
	Sampler samples;
	samples.add(10, Metric::Write, -1);
	samples.add(10, Metric::Sync, std::numeric_limits<double>::quiet_NaN());
	ASSERT(samples.completedMinute(11).size() == 1);
	samples.add(11, Metric::Write, 0.5);
	const auto gap = samples.completedMinute(14);
	ASSERT(gap.getInt64("Minute") == 13);
	ASSERT(gap.size() == 1);
	samples.add(14, Metric::Sync, 0.5);
	ASSERT(samples.completedMinute(12).size() == 1);
	ASSERT(samples.completedMinute(15).size() == 1);
	return Void();
}

} // namespace slow_tlog
