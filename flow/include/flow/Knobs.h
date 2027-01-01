/*
 * Knobs.h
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

#ifndef __FLOW_KNOBS_H__
#define __FLOW_KNOBS_H__

#pragma once

#include "flow/Platform.h"

#include <map>
#include <set>
#include <string>
#include <stdint.h>
#include <variant>
#include <optional>

#define INIT_KNOB(knob, value) initKnob(knob, value, #knob)

// NOTE: Directly using KnobValueRef as the return type for Knobs::parseKnobValue would result
// in a cyclic dependency, so we use this intermediate ParsedKnobValue type
struct NoKnobFound {};
using ParsedKnobValue = std::variant<NoKnobFound, int, double, int64_t, bool, std::string>;

class Knobs {
protected:
	template <class T>
	struct KnobValue {
		T* value;
	};

	Knobs() = default;
	Knobs(Knobs const&) = delete;
	Knobs& operator=(Knobs const&) = delete;
	void initKnob(double& knob, double value, std::string const& name);
	void initKnob(int64_t& knob, int64_t value, std::string const& name);
	void initKnob(int& knob, int value, std::string const& name);
	void initKnob(std::string& knob, const std::string& value, const std::string& name);
	void initKnob(bool& knob, bool value, std::string const& name);

	std::map<std::string, KnobValue<double>> double_knobs;
	std::map<std::string, KnobValue<int64_t>> int64_knobs;
	std::map<std::string, KnobValue<int>> int_knobs;
	std::map<std::string, KnobValue<std::string>> string_knobs;
	std::map<std::string, KnobValue<bool>> bool_knobs;
	std::set<std::string> explicitlySetKnobs;

public:
	// Sets an integer value to an integer knob, returns false if the knob does not exist or type mismatch
	bool setKnob(std::string const& name, int value);

	// Sets a boolean value to a bool knob, returns false if the knob does not exist or type mismatch
	bool setKnob(std::string const& name, bool value);

	// Sets an int64_t value to an int64_t knob, returns false if the knob does not exist or type mismatch
	bool setKnob(std::string const& name, int64_t value);

	// Sets a double value to a double knob, returns false if the knob does not exist or type mismatch
	bool setKnob(std::string const& name, double value);

	// Sets a string value to a string knob, returns false if the knob does not exist or type mismatch
	bool setKnob(std::string const& name, std::string const& value);

	// Gets the value of knob
	ParsedKnobValue getKnob(const std::string& name) const;

	ParsedKnobValue parseKnobValue(std::string const& name, std::string const& value) const;
	void trace() const;
};

template <class T>
class KnobsImpl : public Knobs {
public:
	template <class... Args>
	void reset(Args&&... args) {
		explicitlySetKnobs.clear();
		static_cast<T*>(this)->initialize(std::forward<Args>(args)...);
	}
};

class FlowKnobs : public KnobsImpl<FlowKnobs> {
public:
	int AUTOMATIC_TRACE_DUMP;
	double PREVENT_FAST_SPIN_DELAY;
	double HOSTNAME_RESOLVE_INIT_INTERVAL;
	double HOSTNAME_RESOLVE_MAX_INTERVAL;
	double HOSTNAME_RECONNECT_INIT_INTERVAL;
	double HOSTNAME_RECONNECT_MAX_INTERVAL;
	bool ENABLE_COORDINATOR_DNS_CACHE;
	double COORDINATOR_DNS_CACHE_REFRESH_INTERVAL;
	double COORDINATOR_DNS_CACHE_TTL;
	double CACHE_REFRESH_INTERVAL_WHEN_ALL_ALTERNATIVES_FAILED;

	// When true, enables tracing to debug stale peer issues (see StalePeerTest.toml).
	// Not recommended for production due to potential performance overhead.
	//
	// Debugging workflow: if a simulation test fails with a dangling peer reference
	// error, re-run the same seed with stale_peer_observability=true. This causes
	// interfaceTracker to emit trace events recording creation and destruction at
	// different layers of the RPC stack: interface, request stream, flow receiver.
	// See InterfaceTracker-related traces in FlowTransport.cpp. These traces include
	// backtraces that can be used to identify where the leak originated. From there,
	// reason about what the code is doing, why it runs into the stale peer issue,
	// and what can be done to prune the stale peers. The fix will vary case by case.
	bool STALE_PEER_OBSERVABILITY;

	// Used for two purposes off the same value: (1) eviction age -- an address is
	// pruned from TransportData::persistentConnectFailedCount once it has had no
	// connect failure for this many seconds; and (2) sweep cadence -- the prune
	// scan runs at most once per this interval (and only when triggered by a
	// connect failure). Bounds that map and the locationCachePeerEvictor
	// snapshot/streak maps it feeds. 0 disables pruning. Coupling both onto one
	// knob is a deliberate simplification: sweep about as often as the eviction
	// horizon.
	//
	// NOTE: this value should be set to a multiple of LOCATION_CACHE_PEER_EVICTOR_DELAY
	// so that a dead address is not pruned from this map before the evictor has a
	// chance to observe its failure delta and evict the corresponding location cache entries.
	// It should also be a multiple of the reconnect interval, so that an address that is
	// still being targeted by RPCs re-fails and refreshes its timestamp before the TTL,
	// and is never pruned while actively dead.
	double PERSISTENT_CONNECT_FAILED_COUNT_TTL;
	double DELAY_JITTER_OFFSET;
	double DELAY_JITTER_RANGE;
	double BUSY_WAIT_THRESHOLD;
	double CLIENT_REQUEST_INTERVAL;
	double SERVER_REQUEST_INTERVAL;
	// If true, a client does not probe a peer it considers available after losing the connection to it, including
	// closing it as idle; it reconnects when it next has something to send. Otherwise every client probes every peer
	// it holds an interface for FAILURE_DETECTION_DELAY after a cluster restart, all at the same moment. Trade-off: a
	// peer that died is marked failed only when the client next sends to it, after one failed connection attempt.
	bool CLIENT_SKIP_AVAILABLE_PEER_PROBE;
	// Seconds. A client probes a peer it considers failed every SERVER_REQUEST_INTERVAL plus a random delay of up to
	// this much, so that clients do not probe the same restarted servers in lockstep. 0 disables.
	double CLIENT_FAILED_PEER_PROBE_JITTER;

	int DISABLE_ASSERTS;
	double QUEUE_MODEL_SMOOTHING_AMOUNT;

	double FAST_ALLOC_LOGGING_BYTES;
	bool FAST_ALLOC_ALLOW_GUARD_PAGES;
	double HUGE_ARENA_LOGGING_BYTES;
	double HUGE_ARENA_LOGGING_INTERVAL;
	// This setting allows to let the fdbserver abort instead of exit to generate coredumps
	// in case of a failure.
	bool ABORT_ON_FAILURE;

	double MEMORY_USAGE_CHECK_INTERVAL;

	// Per-call-site sampled memory tracker. See design/memory-tracker.md and flow/MemoryTracker.h.
	// All of these are startup-only: they are read once and not meant to change at runtime
	// (dynamic enable/disable is a Non-requirement -- edit the config and restart).
	int MEMORY_TRACKING_SAMPLE_INVERSE; // 0=off, N=1-in-N
	int64_t MEMORY_TRACKING_FORCE_SAMPLE_BYTES; // always sample allocations >= this many bytes; -1 disables
	bool MEMORY_TRACKING_LIVE_TRACKING; // when false, skip the pointer-keyed live-block table
	double MEMORY_TRACKING_REPORT_INTERVAL; // seconds between dumps; 0 disables reporting
	int64_t MEMORY_TRACKING_REPORT_BYTES_THRESHOLD; // sites with live bytes >= this are reported each dump (~1% of an 8
	                                                // GB target RSS)
	int MEMORY_TRACKING_FRAMES; // captured stack depth (1..MEMORY_TRACKER_MAX_FRAMES)

	// Chaos testing
	bool ENABLE_CHAOS_FEATURES;
	double CHAOS_LOGGING_INTERVAL;

	bool WRITE_TRACING_ENABLED;
	double TRACING_SAMPLE_RATE;
	std::string TRACING_UDP_LISTENER_ADDR;
	int TRACING_UDP_LISTENER_PORT;

	// Metrics
	std::string METRICS_DATA_MODEL;
	double METRICS_EMISSION_INTERVAL;
	std::string STATSD_UDP_EMISSION_ADDR;
	std::string OTEL_UDP_EMISSION_ADDR;
	int STATSD_UDP_EMISSION_PORT;
	int OTEL_UDP_EMISSION_PORT;
	bool METRICS_EMIT_DDSKETCH;

	// run loop profiling
	double RUN_LOOP_PROFILING_INTERVAL;
	double SLOWTASK_PROFILING_LOG_INTERVAL;
	double SLOWTASK_PROFILING_MAX_LOG_INTERVAL;
	double SLOWTASK_PROFILING_LOG_BACKOFF;
	double SLOWTASK_BLOCKED_INTERVAL;
	double SATURATION_PROFILING_LOG_INTERVAL;
	double SATURATION_PROFILING_MAX_LOG_INTERVAL;
	double SATURATION_PROFILING_LOG_BACKOFF;

	// connectionMonitor
	double CONNECTION_MONITOR_LOOP_TIME;
	double CONNECTION_MONITOR_TIMEOUT;
	double CONNECTION_MONITOR_IDLE_TIMEOUT;
	double CONNECTION_MONITOR_INCOMING_IDLE_MULTIPLIER;
	double CONNECTION_MONITOR_UNREFERENCED_CLOSE_DELAY;

	// FlowTransport
	double CONNECTION_EVENT_SUPPRESS_FOR;
	double CONNECTION_REJECTED_MESSAGE_DELAY;
	double CONNECTION_ID_TIMEOUT;
	double CONNECTION_CLEANUP_DELAY;
	double INITIAL_RECONNECTION_TIME;
	double MAX_RECONNECTION_TIME;
	double RECONNECTION_TIME_GROWTH_RATE;
	double RECONNECTION_RESET_TIME;
	double ALWAYS_ACCEPT_DELAY;
	int ACCEPT_BATCH_SIZE;
	double INCOMPATIBLE_PEER_DELAY_BEFORE_LOGGING;
	double PING_LOGGING_INTERVAL;
	double PING_SKETCH_ACCURACY;
	bool LOG_CONNECTION_ATTEMPTS_ENABLED;
	int LOG_CONNECTION_INTERVAL_SECS;
	std::string CONNECTION_LOG_DIRECTORY;

	int TLS_CERT_REFRESH_DELAY_SECONDS;
	double TLS_SERVER_CONNECTION_THROTTLE_TIMEOUT;
	double TLS_CLIENT_CONNECTION_THROTTLE_TIMEOUT;
	int TLS_SERVER_CONNECTION_THROTTLE_ATTEMPTS;
	int TLS_CLIENT_CONNECTION_THROTTLE_ATTEMPTS;
	// If true, TLS handshakes that time out or whose connection closes do not count toward per-address TLS connection
	// throttling.
	bool TLS_THROTTLE_IGNORE_TIMEOUTS_AND_DISCONNECTS;
	// If true, an outgoing TLS connection whose handshake timed out or whose connection closed during the handshake
	// does not count as a connect failure toward peer health.
	bool TLS_HANDSHAKE_TIMEOUT_IS_NOT_CONNECT_FAILURE;
	// If true, an outgoing connection attempt that this process cancelled does not count as a connect failure toward
	// peer health.
	bool CANCELLED_CONNECT_IS_NOT_CONNECT_FAILURE;
	int TLS_CLIENT_HANDSHAKE_THREADS;
	int TLS_SERVER_HANDSHAKE_THREADS;
	int TLS_HANDSHAKE_THREAD_STACKSIZE;
	int TLS_MALLOC_ARENA_MAX;
	int TLS_HANDSHAKE_LIMIT;
	bool DISABLE_MAINTHREAD_TLS_HANDSHAKE;
	// If true, each TLS handshake thread drives many handshakes concurrently on non-blocking sockets, with a
	// per-handshake deadline, and handshakes never run on the network thread while handshake threads exist;
	// DISABLE_MAINTHREAD_TLS_HANDSHAKE then has no effect. Because each thread then serves many handshakes, fewer
	// TLS_SERVER_HANDSHAKE_THREADS may suffice; every busy one competes with the network thread for CPU.
	bool TLS_HANDSHAKE_NONBLOCKING_WORKERS;
	int TLS_HANDSHAKE_FLOWLOCK_PRIORITY;

	int NETWORK_TEST_CLIENT_COUNT;
	int NETWORK_TEST_REPLY_SIZE;
	int NETWORK_TEST_REQUEST_COUNT;
	int NETWORK_TEST_REQUEST_SIZE;
	bool NETWORK_TEST_SCRIPT_MODE;

	// Authorization
	bool ALLOW_TOKENLESS_TENANT_ACCESS;
	bool AUDIT_LOGGING_ENABLED;
	int PUBLIC_KEY_FILE_MAX_SIZE;
	int PUBLIC_KEY_FILE_REFRESH_INTERVAL_SECONDS;
	double AUDIT_TIME_WINDOW;
	int TOKEN_CACHE_SIZE;
	bool WIPE_SENSITIVE_DATA_FROM_PACKET_BUFFER;

	// AsyncFileCached
	int64_t PAGE_CACHE_4K;
	int64_t PAGE_CACHE_64K;
	int64_t SIM_PAGE_CACHE_4K;
	int64_t SIM_PAGE_CACHE_64K;
	int64_t BUGGIFY_SIM_PAGE_CACHE_4K;
	int64_t BUGGIFY_SIM_PAGE_CACHE_64K;
	std::string CACHE_EVICTION_POLICY; // for now, "random", "lru", are supported
	int MAX_EVICT_ATTEMPTS;
	double PAGE_CACHE_TRUNCATE_LOOKUP_FRACTION;
	double TOO_MANY_CONNECTIONS_CLOSED_RESET_DELAY;
	int TOO_MANY_CONNECTIONS_CLOSED_TIMEOUT;
	int PEER_UNAVAILABLE_FOR_LONG_TIME_TIMEOUT;
	int FLOW_CACHEDFILE_WRITE_IO_SIZE;

	// AsyncFileEIO
	int EIO_MAX_PARALLELISM;
	int EIO_USE_ODIRECT;

	// AsyncFileKAIO
	int MAX_OUTSTANDING;
	int MIN_SUBMIT;
	double SQLITE_DISK_METRIC_LOGGING_INTERVAL;
	double KAIO_LATENCY_LOGGING_INTERVAL;
	double KAIO_LATENCY_SKETCH_ACCURACY;

	int PAGE_WRITE_CHECKSUM_HISTORY;
	int DISABLE_POSIX_KERNEL_AIO;

	// AsyncFileNonDurable
	double NON_DURABLE_MAX_WRITE_DELAY;
	double MAX_PRIOR_MODIFICATION_DELAY;
	// Simulation only. 1 reports a file read or write that its caller stopped waiting for before it finished; 2 also
	// copies the late read into the caller's buffer as real files do, for sanitizer runs. 0 disables
	int SIM_FILE_CANCEL_CHECK;

	// AsyncFileWriteChecker
	double ASYNC_FILE_WRITE_CHEKCER_LOGGING_INTERVAL;
	double ASYNC_FILE_WRITE_CHEKCER_CHECKING_DELAY;

	// GenericActors
	double BUGGIFY_FLOW_LOCK_RELEASE_DELAY;
	int LOW_PRIORITY_DELAY_COUNT;
	double LOW_PRIORITY_MAX_DELAY;

	// HTTP
	int HTTP_READ_SIZE;
	int HTTP_SEND_SIZE;
	int HTTP_VERBOSE_LEVEL;
	std::string HTTP_REQUEST_ID_HEADER;
	bool HTTP_RESPONSE_SKIP_VERIFY_CHECKSUM_FOR_PARTIAL_CONTENT; // skip verify md5 checksum for 206 response

	// IAsyncFile
	int64_t INCREMENTAL_DELETE_TRUNCATE_AMOUNT;
	double INCREMENTAL_DELETE_INTERVAL;

	// Net2
	double MIN_COALESCE_DELAY;
	double MAX_COALESCE_DELAY;
	double SLOW_LOOP_CUTOFF;
	double SLOW_LOOP_SAMPLING_RATE;
	int64_t TSC_YIELD_TIME;
	int64_t REACTOR_FLAGS;
	double MIN_LOGGED_PRIORITY_BUSY_FRACTION;
	int CERT_FILE_MAX_SIZE;
	int READY_QUEUE_RESERVED_SIZE;
	int TASKS_PER_REACTOR_CHECK;

	// Network
	int64_t PACKET_LIMIT;
	int64_t PACKET_WARNING; // 2MB packet warning quietly allows for 1MB system messages
	double TIME_OFFSET_LOGGING_INTERVAL;
	int MAX_PACKET_SEND_BYTES;
	int MIN_PACKET_BUFFER_BYTES;
	int MIN_PACKET_BUFFER_FREE_BYTES;
	int FLOW_TCP_NODELAY;
	int FLOW_TCP_QUICKACK;
	bool RESOLVE_PREFER_IPV4_ADDR;

	// Sim2
	// FIMXE: more parameters could be factored out
	double MIN_OPEN_TIME;
	double MAX_OPEN_TIME;
	int64_t SIM_DISK_IOPS;
	int64_t SIM_DISK_BANDWIDTH;
	double MIN_NETWORK_LATENCY;
	double FAST_NETWORK_LATENCY;
	double SLOW_NETWORK_LATENCY;
	double MAX_CLOGGING_LATENCY;
	double MAX_BUGGIFIED_DELAY;
	double MAX_RUNLOOP_SLEEP_DELAY;
	int SIM_CONNECT_ERROR_MODE;
	double SIM_DNS_REMOVAL_MAX_DELAY;
	double SIM_SPEEDUP_AFTER_SECONDS;
	int MAX_TRACE_LINES;

	// Tracefiles
	int ZERO_LENGTH_FILE_PAD;
	double TRACE_FLUSH_INTERVAL;
	double TRACE_RETRY_OPEN_INTERVAL;
	int MIN_TRACE_SEVERITY;
	int MAX_TRACE_SUPPRESSIONS;
	bool TRACE_DATETIME_ENABLED;
	int TRACE_SYNC_ENABLED;
	int TRACE_EVENT_METRIC_UNITS_PER_SAMPLE;
	int TRACE_EVENT_THROTTLER_SAMPLE_EXPIRY;
	int TRACE_EVENT_THROTTLER_MSG_LIMIT;
	int MAX_TRACE_FIELD_LENGTH;
	int MAX_TRACE_EVENT_LENGTH;
	bool ALLOCATION_TRACING_ENABLED;
	int CODE_COV_TRACE_EVENT_SEVERITY;

	// TDMetrics
	int64_t MAX_METRIC_SIZE;
	int64_t MAX_METRIC_LEVEL;
	double METRIC_LEVEL_DIVISOR;
	int METRIC_LIMIT_START_QUEUE_SIZE;
	int METRIC_LIMIT_RESPONSE_FACTOR;
	int MAX_METRICS;

	// Load Balancing
	int LOAD_BALANCE_ZONE_ID_LOCALITY_ENABLED;
	int LOAD_BALANCE_DC_ID_LOCALITY_ENABLED;
	double LOAD_BALANCE_MAX_BACKOFF;
	double LOAD_BALANCE_START_BACKOFF;
	double LOAD_BALANCE_BACKOFF_RATE;
	int64_t MAX_LAGGING_REQUESTS_OUTSTANDING;
	double INSTANT_SECOND_REQUEST_MULTIPLIER;
	double BASE_SECOND_REQUEST_TIME;
	double SECOND_REQUEST_MULTIPLIER_GROWTH;
	double SECOND_REQUEST_MULTIPLIER_DECAY;
	double SECOND_REQUEST_BUDGET_GROWTH;
	double SECOND_REQUEST_MAX_BUDGET;
	double ALTERNATIVES_FAILURE_RESET_TIME;
	double ALTERNATIVES_FAILURE_MIN_DELAY;
	double ALTERNATIVES_FAILURE_DELAY_RATIO;
	double ALTERNATIVES_FAILURE_MAX_DELAY;
	double ALTERNATIVES_FAILURE_SLOW_DELAY_RATIO;
	double ALTERNATIVES_FAILURE_SLOW_MAX_DELAY;
	double ALTERNATIVES_FAILURE_SKIP_DELAY;
	double FUTURE_VERSION_INITIAL_BACKOFF;
	double FUTURE_VERSION_MAX_BACKOFF;
	double FUTURE_VERSION_BACKOFF_GROWTH;
	int LOAD_BALANCE_MAX_BAD_OPTIONS;
	bool LOAD_BALANCE_PENALTY_IS_BAD;
	double BASIC_LOAD_BALANCE_UPDATE_RATE;
	double BASIC_LOAD_BALANCE_MAX_CHANGE;
	double BASIC_LOAD_BALANCE_MAX_PROB;
	int BASIC_LOAD_BALANCE_BUCKETS;
	int BASIC_LOAD_BALANCE_COMPUTE_PRECISION;
	double BASIC_LOAD_BALANCE_MIN_REQUESTS;
	double BASIC_LOAD_BALANCE_MIN_CPU;
	double LOAD_BALANCE_TSS_TIMEOUT;
	bool LOAD_BALANCE_TSS_MISMATCH_VERIFY_SS;
	bool LOAD_BALANCE_TSS_MISMATCH_TRACE_FULL;
	int TSS_LARGE_TRACE_SIZE;
	double LOAD_BALANCE_FETCH_REPLICA_TIMEOUT;
	bool ENABLE_REPLICA_CONSISTENCY_CHECK_ON_READS;
	int READ_CONSISTENCY_CHECK_REQUIRED_REPLICAS;
	bool ENABLE_WARNING_READ_CONSISTENCY_CHECK_NOT_ENOUGH_REPLICA;

	// Health Monitor
	int FAILURE_DETECTION_DELAY;
	bool HEALTH_MONITOR_MARK_FAILED_UNSTABLE_CONNECTIONS;
	int HEALTH_MONITOR_CLIENT_REQUEST_INTERVAL_SECS;
	int HEALTH_MONITOR_CONNECTION_MAX_CLOSED;

	// Encryption
	int64_t ENCRYPT_CIPHER_KEY_CACHE_TTL;
	int64_t ENCRYPT_KEY_REFRESH_INTERVAL;
	int64_t ENCRYPT_KEY_HEALTH_CHECK_INTERVAL;
	double EKP_HEALTH_CHECK_REQUEST_TIMEOUT;
	bool ENCRYPT_KEY_CACHE_ENABLE_DETAIL_LOGGING;
	double ENCRYPT_KEY_CACHE_LOGGING_INTERVAL;
	double ENCRYPT_KEY_CACHE_LOGGING_SKETCH_ACCURACY;
	bool ENCRYPT_HEADER_AUTH_TOKEN_ENABLED;
	int ENCRYPT_HEADER_AUTH_TOKEN_ALGO;

	// RESTClient
	int RESTCLIENT_MAX_CONNECTIONPOOL_SIZE;
	int RESTCLIENT_CONNECT_TRIES;
	int RESTCLIENT_CONNECT_TIMEOUT;
	int RESTCLIENT_MAX_CONNECTION_LIFE; // Not implemented yet.
	int RESTCLIENT_REQUEST_TRIES;
	int RESTCLIENT_REQUEST_TIMEOUT_SEC;
	int REST_LOG_LEVEL;

	// Serialization
	bool FLATBUFFERS_BOUNDS_CHECKS_ENABLED;

	FlowKnobs(class Randomize, class IsSimulated);
	void initialize(class Randomize, class IsSimulated);
};

// Flow knobs are needed before the knob collections are available, so a global FlowKnobs object is used to bootstrap
extern FlowKnobs bootstrapGlobalFlowKnobs;
extern FlowKnobs const* FLOW_KNOBS;
void resetFlowKnobs(class Randomize randomize, class IsSimulated isSimulated);

#endif
