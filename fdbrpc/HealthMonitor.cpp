/*
 * HealthMonitor.cpp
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

#include "HealthMonitor.h"
#include "flow/UnitTest.h"

void HealthMonitor::reportPeerClosed(const NetworkAddress& peerAddress) {
	purgeOutdatedHistory();
	peerClosedHistory.emplace_back(now(), peerAddress);
	peerClosedNum[peerAddress] += 1;
}

void HealthMonitor::purgeOutdatedHistory() {
	while (!peerClosedHistory.empty()) {
		auto const& p = peerClosedHistory.front();
		if (p.first < now() - FLOW_KNOBS->HEALTH_MONITOR_CLIENT_REQUEST_INTERVAL_SECS) {
			auto& count = peerClosedNum[p.second];
			--count;
			ASSERT_GE(count, 0);
			if (count == 0) {
				peerClosedNum.erase(p.second);
			}
			peerClosedHistory.pop_front();
		} else {
			break;
		}
	}
}

bool HealthMonitor::tooManyConnectionsClosed(const NetworkAddress& peerAddress) {
	purgeOutdatedHistory();
	if (peerClosedNum.find(peerAddress) == peerClosedNum.end()) {
		return false;
	}
	return peerClosedNum[peerAddress] > FLOW_KNOBS->HEALTH_MONITOR_CONNECTION_MAX_CLOSED;
}

int HealthMonitor::closedConnectionsCount(const NetworkAddress& peerAddress) {
	purgeOutdatedHistory();
	if (peerClosedNum.find(peerAddress) == peerClosedNum.end()) {
		return 0;
	}
	return peerClosedNum[peerAddress];
}

std::unordered_set<NetworkAddress> HealthMonitor::getRecentClosedPeers(double since) {
	purgeOutdatedHistory();
	std::unordered_set<NetworkAddress> closedPeers;
	for (auto it = peerClosedHistory.rbegin(); it != peerClosedHistory.rend() && it->first > since; ++it) {
		closedPeers.insert(it->second);
	}
	return closedPeers;
}

TEST_CASE("/fdbrpc/HealthMonitor/recentClosedPeerFreshness") {
	HealthMonitor monitor;
	NetworkAddress peer(IPAddress(0x01010101), 1);
	monitor.reportPeerClosed(peer);
	const double checkedAt = now();
	ASSERT(monitor.getRecentClosedPeers(checkedAt - 1).contains(peer));
	ASSERT(monitor.getRecentClosedPeers(checkedAt).empty());
	ASSERT_EQ(monitor.closedConnectionsCount(peer), 1);

	co_await delay(0.01);
	monitor.reportPeerClosed(peer);
	ASSERT(monitor.getRecentClosedPeers(checkedAt).contains(peer));
	ASSERT(monitor.getRecentClosedPeers(now()).empty());
	co_return;
}
