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

#pragma once

#include <vector>

#include "fdbclient/KnobValue.h"
#include "flow/BooleanParam.h"
#include "flow/Knobs.h"
#include "flow/flow.h"

FDB_BOOLEAN_PARAM(Randomize);
FDB_BOOLEAN_PARAM(IsSimulated);

// Returns a deterministically random transaction timeout value for simulation testing.
// More weight is given to the famous 5s timeout, but [1, 10] range is returned with lower weight.
// This is only be used in simulation.
int getSimulatedTxnTimeoutSeconds();

class SWIFT_CXX_IMMORTAL_SINGLETON_TYPE ClientKnobs : public KnobsImpl<ClientKnobs> {
public:
	int TOO_MANY; // FIXME: this should really be split up so we can control these more specifically

	double SYSTEM_MONITOR_INTERVAL;
	double NETWORK_BUSYNESS_MONITOR_INTERVAL; // The interval in which we should update the network busyness metric
	double TSS_METRICS_LOGGING_INTERVAL;

	double FAILURE_MAX_DELAY;
	double FAILURE_MIN_DELAY;
	double RECOVERY_DELAY_START_GENERATION;
	double RECOVERY_DELAY_SECONDS_PER_GENERATION;
	double MAX_GENERATIONS;
	double MAX_GENERATIONS_OVERRIDE;
	double MAX_GENERATIONS_SIM;

	double COORDINATOR_RECONNECTION_DELAY;
	int CLIENT_EXAMPLE_AMOUNT;
	double MAX_CLIENT_STATUS_AGE;
	int MAX_COMMIT_PROXY_CONNECTIONS;
	int MAX_GRV_PROXY_CONNECTIONS;
	// MonitorLeader::shrinkProxyList clears its cached sampled-subset (lastCommitProxies /
	// lastGrvProxies) on iterations where the recruited count is below MAX_*_PROXY_CONNECTIONS,
	// so the cache stops pinning a killed proxy's RequestStream (peer) refs after the recruited
	// count drops back under the cap. Off by default (opt-in mitigation); randomized in
	// simulation; StalePeerTest forces it on.
	bool SHRINK_PROXY_LIST_CLEAR_CACHE_BELOW_THRESHOLD;
	// When true, monitorClientDBInfoChange calls DatabaseContext::updateProxies() the instant
	// clientInfo's proxy list changes, rebuilding cx->commitProxies/grvProxies immediately so a
	// killed proxy's RequestStream is dropped on rotation rather than on the next transaction's
	// lazy getCommitProxies()/getGrvProxies(). Off by default; randomized in simulation;
	// StalePeerTest forces it on.
	bool DBCONTEXT_EAGER_PROXY_UPDATE;
	double STATUS_IDLE_TIMEOUT;
	double STATUS_TIMEOUT;
	double GRPC_SERVICE_DEFAULT_TIMEOUT; // Default timeout for gRPC fdbgrpc service requests
	bool SEND_ENTIRE_VERSION_VECTOR;

	// wrong_shard_server sometimes comes from the only nonfailed server, so we need to avoid a fast spin
	double WRONG_SHARD_SERVER_DELAY; // SOMEDAY: This delay can limit performance of retrieving data when the cache is
	                                 // mostly wrong (e.g. dumping the database after a test)
	double FUTURE_VERSION_RETRY_DELAY;
	double GRV_ERROR_RETRY_DELAY;
	int REPLY_BYTE_LIMIT;
	double DEFAULT_BACKOFF;
	double DEFAULT_MAX_BACKOFF;
	double BACKOFF_GROWTH_RATE;
	double RESOURCE_CONSTRAINED_MAX_BACKOFF;
	int PROXY_COMMIT_OVERHEAD_BYTES;
	double SHARD_STAT_SMOOTH_AMOUNT;
	int INIT_MID_SHARD_BYTES;

	int TRANSACTION_SIZE_LIMIT;
	int64_t KEY_SIZE_LIMIT;
	int64_t SYSTEM_KEY_SIZE_LIMIT;
	int64_t VALUE_SIZE_LIMIT;
	int64_t SPLIT_KEY_SIZE_LIMIT;
	int METADATA_VERSION_CACHE_SIZE;
	int64_t CHANGE_FEED_LOCATION_LIMIT;
	int64_t CHANGE_FEED_CACHE_SIZE;
	double CHANGE_FEED_POP_TIMEOUT;
	int64_t CHANGE_FEED_STREAM_MIN_BYTES;
	double CHANGE_FEED_START_INTERVAL;
	bool CHANGE_FEED_COALESCE_LOCATIONS;
	int64_t CHANGE_FEED_CACHE_FLUSH_BYTES;
	double CHANGE_FEED_CACHE_EXPIRE_TIME;
	int64_t CHANGE_FEED_CACHE_LIMIT_BYTES;
	bool ENABLE_NATIVE_CDC;
	int NATIVE_CDC_TAG_COUNT;
	double NATIVE_CDC_STATUS_TIMEOUT;
	int64_t NATIVE_CDC_ORDERED_BUFFER_BYTES;
	int64_t NATIVE_CDC_ORDERED_REPLY_BYTES;

	int MAX_BATCH_SIZE;
	double GRV_BATCH_TIMEOUT;
	int BROADCAST_BATCH_SIZE;
	double TRANSACTION_TIMEOUT_DELAY_INTERVAL;

	// When locationCache in DatabaseContext gets to be this size, items will be evicted
	int LOCATION_CACHE_EVICTION_SIZE;
	int LOCATION_CACHE_EVICTION_SIZE_SIM;
	double LOCATION_CACHE_ENDPOINT_FAILURE_GRACE_PERIOD;
	double LOCATION_CACHE_FAILED_ENDPOINT_RETRY_INTERVAL;

	// Main switch for the stale-peer location-cache evictor: proactively evicts a storage
	// server address from the location cache when its persistent connect-failed count advances,
	// releasing the dead SS's stream refs. Off by default (opt-in mitigation); randomized in
	// simulation; StalePeerTest forces it on.
	bool LOCATION_CACHE_PEER_EVICTOR_ENABLED;
	// Base interval, in seconds, between locationCachePeerEvictor sweeps.
	// Value must be > 0, evictor will assert otherwise.
	double LOCATION_CACHE_PEER_EVICTOR_DELAY;
	// In the locationCachePeerEvictor sweep, evict an address whose persistent connect-failed
	// count advanced by more than this since the previous sweep.
	// 0 = any new connect failure counts.
	// Value must be >= 0, evictor will assert otherwise.
	//
	// NOTE: this threshold must be less than the expected number of connect failures
	// a dead endpoint generates in one evictor interval, otherwise eviction never triggers.
	// Expected failures per interval ~ LOCATION_CACHE_PEER_EVICTOR_DELAY /
	//                                   (SERVER_REQUEST_INTERVAL + CONNECTION_MONITOR_TIMEOUT)
	int LOCATION_CACHE_PEER_EVICTOR_FAILED_THRESHOLD;
	// Number of location cache ranges the address-based invalidation scan processes
	// before yielding to the main event loop.
	// Value must be >= 1 (evictor will assert otherwise).
	// If this value is > LOCATION_CACHE_EVICTION_SIZE, then this will boil down to blocking
	// invalidation without any yields in between.
	int LOCATION_CACHE_PEER_EVICTOR_SCAN_CHUNK;

	int GET_RANGE_SHARD_LIMIT;
	int WARM_RANGE_SHARD_LIMIT;
	int STORAGE_METRICS_SHARD_LIMIT;
	int STORAGE_METRICS_LARGE_RANGE_SHARD_LIMIT;
	int SHARD_COUNT_LIMIT;
	double STORAGE_METRICS_UNFAIR_SPLIT_LIMIT;
	double STORAGE_METRICS_TOO_MANY_SHARDS_DELAY;
	double AGGREGATE_HEALTH_METRICS_MAX_STALENESS;
	double DETAILED_HEALTH_METRICS_MAX_STALENESS;
	double MID_SHARD_SIZE_MAX_STALENESS;
	bool TAG_ENCODE_KEY_SERVERS;
	bool QUARANTINE_TSS_ON_MISMATCH;
	double CHANGE_FEED_EMPTY_BATCH_TIME;

	// KeyRangeMap
	int KRM_GET_RANGE_LIMIT;
	int KRM_GET_RANGE_LIMIT_BYTES; // This must be sufficiently larger than KEY_SIZE_LIMIT to ensure that at least two
	                               // entries will be returned from an attempt to read a key range map

	int DEFAULT_MAX_OUTSTANDING_WATCHES;
	int ABSOLUTE_MAX_WATCHES; // The client cannot set the max outstanding watches higher than this
	double WATCH_POLLING_TIME;
	double NO_RECENT_UPDATES_DURATION;
	double FAST_WATCH_TIMEOUT;
	double WATCH_TIMEOUT;

	double IS_ACCEPTABLE_DELAY;

	// Versions -- knobs that control 5s timeout
	int64_t VERSIONS_PER_SECOND; // Copy of SERVER_KNOBS, as we can't link with it.
	int64_t MAX_WRITE_TRANSACTION_LIFE_VERSIONS; // Copy of SERVER_KNOBS, as we can't link with it.

	// Core
	int64_t CORE_VERSIONSPERSECOND; // This is defined within the server but used for knobs based on server value
	int LOG_RANGE_BLOCK_SIZE;
	int MUTATION_BLOCK_SIZE;
	double MAX_VERSION_CACHE_LAG; // The upper bound in seconds for OK amount of staleness when using a cached RV
	double MAX_PROXY_CONTACT_LAG; // The upper bound in seconds for how often we want a response from the GRV proxies
	double DEBUG_USE_GRV_CACHE_CHANCE; // Debug setting to change the chance for a regular GRV request to use the cache
	bool FORCE_GRV_CACHE_OFF; // Panic button to turn off cache. Holds priority over other options.
	double GRV_CACHE_RK_COOLDOWN; // Required number of seconds to pass after throttling to re-allow cache use
	double GRV_SUSTAINED_THROTTLING_THRESHOLD; // If ALL GRV requests have been throttled in the last number of seconds
	                                           // specified here, ratekeeper is throttling and not a false positive

	// Taskbucket
	double TASKBUCKET_LOGGING_DELAY;
	int TASKBUCKET_MAX_PRIORITY;
	double TASKBUCKET_CHECK_TIMEOUT_CHANCE;
	double TASKBUCKET_TIMEOUT_JITTER_OFFSET;
	double TASKBUCKET_TIMEOUT_JITTER_RANGE;
	double TASKBUCKET_CHECK_ACTIVE_DELAY;
	int TASKBUCKET_CHECK_ACTIVE_AMOUNT;
	int TASKBUCKET_TIMEOUT_VERSIONS;
	int TASKBUCKET_MAX_TASK_KEYS;

	// Backup
	int BACKUP_LOCAL_FILE_WRITE_BLOCK;
	// Opt file:// backup writes into EIO path preparation and atomic finalization on Unix.
	bool BACKUP_LOCAL_FILE_ASYNC_METADATA;
	int BACKUP_MANIFEST_CHUNK_SIZE;
	int BACKUP_CONCURRENT_DELETES;
	int BACKUP_SIMULATED_LIMIT_BYTES;
	int BACKUP_GET_RANGE_LIMIT_BYTES;
	int BACKUP_LOCK_BYTES;
	double BACKUP_RANGE_TIMEOUT;
	double BACKUP_RANGE_MINWAIT;
	double BULKDUMP_JOB_TIMEOUT;
	double BULKLOAD_JOB_TIMEOUT;
	bool BULKLOAD_RESTORE_SIM_INCOMPLETE_DATASET;
	int BACKUP_SNAPSHOT_DISPATCH_INTERVAL_SEC;
	int BACKUP_DEFAULT_SNAPSHOT_INTERVAL_SEC;
	int BACKUP_SHARD_TASK_LIMIT;
	double BACKUP_AGGREGATE_POLL_RATE;
	double BACKUP_AGGREGATE_POLL_RATE_UPDATE_INTERVAL;
	int BACKUP_LOG_WRITE_BATCH_MAX_SIZE;
	int BACKUP_MAX_LOG_RANGES;
	int BACKUP_SIM_COPY_LOG_RANGES;
	int BACKUP_VERSION_DELAY;
	int BACKUP_MAP_KEY_LOWER_LIMIT;
	int BACKUP_MAP_KEY_UPPER_LIMIT;
	int BACKUP_COPY_TASKS;
	int BACKUP_BLOCK_SIZE;
	int COPY_LOG_BLOCK_SIZE;
	int COPY_LOG_BLOCKS_PER_TASK;
	int COPY_LOG_PREFETCH_BLOCKS;
	int COPY_LOG_READ_AHEAD_BYTES;
	double COPY_LOG_TASK_DURATION_SECONDS;
	int BACKUP_TASKS_PER_AGENT;
	int BACKUP_POLL_PROGRESS_SECONDS;
	int SIM_BACKUP_TASKS_PER_AGENT;
	int BACKUP_RANGEFILE_BLOCK_SIZE;
	int BACKUP_LOGFILE_BLOCK_SIZE;
	int BACKUP_DISPATCH_ADDTASK_SIZE;
	bool BACKUP_ALLOW_DRYRUN;
	int RESTORE_DISPATCH_ADDTASK_SIZE;
	int RESTORE_DISPATCH_TX_SIZE; // Target bytes for partitioned restore range-task dispatch.
	int RESTORE_DISPATCH_BATCH_SIZE;
	int RESTORE_WRITE_TX_SIZE;
	bool RESTORE_RANGE_READ_BEFORE_CLEAR; // clear a range-file restore span only if it holds keys
	bool RESTORE_RANGE_DISABLE_RYW; // disable read-your-writes in the range-file restore write transactions
	int RESTORE_PARTITIONED_BATCH_VERSION_SIZE;
	int RESTORE_PARTITIONED_LOG_FILE_PAGE_SIZE; // Log files read per getRange while selecting a window's log files.
	int APPLY_MAX_LOCK_BYTES;
	int APPLY_MIN_LOCK_BYTES;
	int APPLY_BLOCK_SIZE;
	double APPLY_MAX_DECAY_RATE;
	double APPLY_MAX_INCREASE_FACTOR;
	double BACKUP_ERROR_DELAY;
	double BACKUP_STATUS_DELAY;
	double BACKUP_STATUS_JITTER;
	double MIN_CLEANUP_SECONDS;
	int RESTORE_RANGES_READ_BATCH;

	// interval for version directory bucketing in range-partitioned backup.
	int64_t RANGE_PARTITIONED_BACKUP_VDIR_INTERVAL;
	// Number of contiguous user keyspace partitions for range-partitioned backup.
	int BACKUP_NUM_OF_PARTITIONS;
	bool BACKUP_CONTAINER_LOCAL_ALLOW_RELATIVE_PATH;
	bool ENABLE_REPLICA_CONSISTENCY_CHECK_ON_BACKUP_READS;
	int BACKUP_CONSISTENCY_CHECK_REQUIRED_REPLICAS;
	bool BACKUP_READS_USE_LOW_PRIORITY;
	int BULKLOAD_JOB_HISTORY_COUNT_MAX; // the max number of bulk load job history to keep. The oldest job history will
	                                    // be removed when the count exceeds this value. Set to 0 to disable history.
	                                    // Do not set the value to a large number, e.g. <= 10.
	int BULKLOAD_VERBOSE_LEVEL; // Set to 1 to minimize the verbosity. Set to 5 to turn on all events for performance
	                            // insights. Set to 10 to turn on all events.
	int S3CLIENT_VERBOSE_LEVEL; // Similar to BULKLOAD_VERBOSE_LEVEL

	// Configuration
	int32_t DEFAULT_AUTO_COMMIT_PROXIES;
	int32_t DEFAULT_AUTO_GRV_PROXIES;
	int32_t DEFAULT_COMMIT_GRV_PROXIES_RATIO;
	int32_t DEFAULT_MAX_GRV_PROXIES;
	int32_t DEFAULT_AUTO_RESOLVERS;
	int32_t DEFAULT_AUTO_LOGS;

	double GLOBAL_CONFIG_REFRESH_BACKOFF;
	double GLOBAL_CONFIG_REFRESH_MAX_BACKOFF;
	double GLOBAL_CONFIG_REFRESH_TIMEOUT;

	// Dynamic Knobs
	double COMMIT_QUORUM_TIMEOUT;
	double GET_GENERATION_QUORUM_TIMEOUT;
	double GET_KNOB_TIMEOUT;
	double TIMEOUT_RETRY_UPPER_BOUND;

	// Client Status Info
	double CSI_SAMPLING_PROBABILITY;
	int64_t CSI_SIZE_LIMIT;
	double CSI_STATUS_DELAY;

	bool HTTP_REQUEST_AWS_V4_HEADER; // setting this knob to true will enable AWS V4 style header.
	std::string BLOBSTORE_ENCRYPTION_TYPE;
	int BLOBSTORE_CONNECT_TRIES;
	int BLOBSTORE_CONNECT_TIMEOUT;
	int BLOBSTORE_MAX_CONNECTION_LIFE;
	int BLOBSTORE_REQUEST_TRIES;
	int BLOBSTORE_REQUEST_TIMEOUT_MIN;
	int BLOBSTORE_REQUESTS_PER_SECOND;
	int BLOBSTORE_LIST_REQUESTS_PER_SECOND;
	int BLOBSTORE_WRITE_REQUESTS_PER_SECOND;
	int BLOBSTORE_READ_REQUESTS_PER_SECOND;
	int BLOBSTORE_DELETE_REQUESTS_PER_SECOND;
	int BLOBSTORE_CONCURRENT_REQUESTS;
	int BLOBSTORE_MULTIPART_MAX_PART_SIZE;
	int BLOBSTORE_MULTIPART_MIN_PART_SIZE;
	int BLOBSTORE_MULTIPART_RETRY_DELAY_MS;
	int BLOBSTORE_CONCURRENT_UPLOADS;
	int BLOBSTORE_CONCURRENT_LISTS;
	int BLOBSTORE_CONCURRENT_WRITES_PER_FILE;
	int BLOBSTORE_CONCURRENT_READS_PER_FILE;
	int BLOBSTORE_ENABLE_READ_CACHE;
	int BLOBSTORE_READ_BLOCK_SIZE;
	int BLOBSTORE_READ_AHEAD_BLOCKS;
	int BLOBSTORE_READ_CACHE_BLOCKS_PER_FILE;
	int BLOBSTORE_MAX_SEND_BYTES_PER_SECOND;
	int BLOBSTORE_MAX_RECV_BYTES_PER_SECOND;
	int BLOBSTORE_LIST_MAX_KEYS_PER_PAGE;
	bool BLOBSTORE_GLOBAL_CONNECTION_POOL;
	bool BLOBSTORE_ENABLE_LOGGING;
	double BLOBSTORE_STATS_LOGGING_INTERVAL;
	double BLOBSTORE_LATENCY_LOGGING_INTERVAL;
	double BLOBSTORE_LATENCY_LOGGING_ACCURACY;
	int BLOBSTORE_MAX_DELAY_RETRYABLE_ERROR;
	int BLOBSTORE_MAX_DELAY_CONNECTION_FAILED;
	bool
	    BLOBSTORE_ENABLE_OBJECT_INTEGRITY_CHECK; // Enable integrity check of download. When not set, on upload, we
	                                             // we volunteer an md5 of the content and upload will fail if our
	                                             // md5 doesn't match that calculated by the server. When this flag
	                                             // is set, we hash the content using sha256 and have the server store
	                                             // the hash in the object metadata. On download, if this flag is set
	                                             // we will check the serverside proffered hash against that we
	                                             // calculate on the received content.  If no match, throw an error. See
	                                             // https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html
	                                             // This download check only works for small files. For large files,
	                                             // we run a separate checksum. See design/s3-checksumming.md
	                                             //
	int CONSISTENCY_CHECK_RATE_LIMIT_MAX; // Available in both normal and urgent mode
	int CONSISTENCY_CHECK_ONE_ROUND_TARGET_COMPLETION_TIME; // Available in normal mode
	int CONSISTENCY_CHECK_URGENT_NEXT_WAIT_TIME; // Available in urgent mode
	int CONSISTENCY_CHECK_URGENT_BATCH_SHARD_COUNT; // Available in urgent mode
	int CONSISTENCY_CHECK_URGENT_RETRY_DEPTH_MAX; // Available in urgent mode
	std::string CONSISTENCY_CHECK_URGENT_RANGE_BEGIN_0; // Available in urgent mode
	std::string CONSISTENCY_CHECK_URGENT_RANGE_END_0; // Available in urgent mode
	std::string CONSISTENCY_CHECK_URGENT_RANGE_BEGIN_1; // Available in urgent mode
	std::string CONSISTENCY_CHECK_URGENT_RANGE_END_1; // Available in urgent mode
	std::string CONSISTENCY_CHECK_URGENT_RANGE_BEGIN_2;
	std::string CONSISTENCY_CHECK_URGENT_RANGE_END_2;
	std::string CONSISTENCY_CHECK_URGENT_RANGE_BEGIN_3;
	std::string CONSISTENCY_CHECK_URGENT_RANGE_END_3;

	// fdbcli
	int CLI_CONNECT_PARALLELISM;
	double CLI_CONNECT_TIMEOUT;
	bool CLI_PRINT_INVALID_CONFIGURATION;

	// trace
	int TRACE_LOG_FILE_IDENTIFIER_MAX_LENGTH;

	// transaction tags
	int MAX_TRANSACTION_TAG_LENGTH;
	int MAX_TAGS_PER_TRANSACTION;
	int COMMIT_SAMPLE_COST; // The expectation of sampling is every COMMIT_SAMPLE_COST sample once
	int INCOMPLETE_SHARD_PLUS; // The size of (possible) incomplete shard when estimate clear range
	double READ_TAG_SAMPLE_RATE; // Communicated to clients from cluster
	double TAG_THROTTLE_SMOOTHING_WINDOW;
	double TAG_THROTTLE_RECHECK_INTERVAL;
	double TAG_THROTTLE_EXPIRATION_INTERVAL;
	int64_t TAG_THROTTLING_PAGE_SIZE; // Used to round up the cost of operations
	// Cost multiplier for writes (because write operations are more expensive than reads):
	double TAG_THROTTLING_RW_FUNGIBILITY_RATIO;

	// Enable to automatically retry transactions in the presence of transaction_lock_rejection error
	// Set to false only for the rangeLocking simulation test
	bool TRANSACTION_LOCK_REJECTION_RETRIABLE;

	// busyness reporting
	double BUSYNESS_SPIKE_START_THRESHOLD;
	double BUSYNESS_SPIKE_SATURATED_THRESHOLD;

	// The coordinator key/value in storage server might be inconsistent to the value stored in the cluster file.
	// This might happen when a recovery is happening together with a cluster controller coordinator key change.
	// During this process the database will be marked as "bad state" in changeQuorumChecker while later it will be
	// available again. Using a backoffed retry when it happens.
	int CHANGE_QUORUM_BAD_STATE_RETRY_TIMES;
	double CHANGE_QUORUM_BAD_STATE_RETRY_DELAY;

	bool ENABLE_MUTATION_CHECKSUM;
	// Enable to start accumulative checksum population and validation
	bool ENABLE_ACCUMULATIVE_CHECKSUM;
	// Enable to logging verbose trace events related to the accumulative checksum
	bool ENABLE_ACCUMULATIVE_CHECKSUM_LOGGING;

	ClientKnobs(Randomize randomize, IsSimulated isSimulated);
	void initialize(Randomize randomize, IsSimulated isSimulated);
};

extern ClientKnobs const* CLIENT_KNOBS;

inline const ClientKnobs& getClientKnobs() {
	return *CLIENT_KNOBS;
}

void resetClientKnobs(Randomize randomize, IsSimulated isSimulated);
void initializeClientKnobs(Randomize randomize, IsSimulated isSimulated);
Optional<KnobValue> tryParseClientKnobValue(std::string const& knobName, std::string const& knobValue);
KnobValue parseClientKnobValue(std::string const& knobName, std::string const& knobValue);
bool trySetClientKnob(std::string const& knobName, KnobValueRef const& knobValue);
void setClientKnob(std::string const& knobName, KnobValueRef const& knobValue);
void setupClientKnobs(std::vector<std::pair<std::string, std::string>> const& knobs);
