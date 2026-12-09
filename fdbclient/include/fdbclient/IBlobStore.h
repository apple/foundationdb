/*
 * IBlobStore.h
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

#include <functional>
#include <map>
#include <queue>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

#include "fdbclient/Knobs.h"
#include "fdbclient/JSONDoc.h"
#include "fdbrpc/HTTP.h"
#include "fdbrpc/Stats.h"
#include "flow/IRandom.h"
#include "flow/IRateControl.h"
#include "flow/IConnection.h"
#include "flow/Net2Packet.h"
#include "flow/flow.h"

#include <boost/functional/hash.hpp>

// Blob store endpoint configuration knobs, shared across all implementations.
struct BlobKnobs {
	BlobKnobs();
	int secure_connection, connect_tries, connect_timeout, max_connection_life, request_tries, request_timeout_min,
	    requests_per_second, list_requests_per_second, write_requests_per_second, read_requests_per_second,
	    delete_requests_per_second, multipart_max_part_size, multipart_min_part_size, concurrent_requests,
	    concurrent_uploads, concurrent_lists, concurrent_reads_per_file, concurrent_writes_per_file, enable_read_cache,
	    read_block_size, read_ahead_blocks, read_cache_blocks_per_file, max_send_bytes_per_second,
	    max_recv_bytes_per_second, sdk_auth, enable_object_integrity_check, global_connection_pool,
	    max_delay_retryable_error, max_delay_connection_failed, multipart_retry_delay_ms, aws_v4_header,
	    overwrite_via_delete, round_robin_connect;

	bool set(StringRef name, int value);
	std::string getURLParameters() const;
	static std::vector<std::string> getKnobDescriptions() {
		return {
			"secure_connection (or sc)             Set 1 for secure connection and 0 for insecure connection.",
			"connect_tries (or ct)                 Number of times to try to connect for each request.",
			"connect_timeout (or cto)              Number of seconds to wait for a connect request to succeed.",
			"max_connection_life (or mcl)          Maximum number of seconds to use a single TCP connection.",
			"request_tries (or rt)                 Number of times to try each request until a parsable HTTP "
			"response other than 429 is received.",
			"request_timeout_min (or rtom)         Number of seconds to wait for a request to succeed after a "
			"connection is established.",
			"requests_per_second (or rps)          Max number of requests to start per second.",
			"list_requests_per_second (or lrps)    Max number of list requests to start per second.",
			"write_requests_per_second (or wrps)   Max number of write requests to start per second.",
			"read_requests_per_second (or rrps)    Max number of read requests to start per second.",
			"delete_requests_per_second (or drps)  Max number of delete requests to start per second.",
			"multipart_max_part_size (or maxps)    Max part size for multipart uploads.",
			"multipart_min_part_size (or minps)    Min part size for multipart uploads.",
			"multipart_retry_delay_ms (or mrd)     Delay in milliseconds between retries for multipart uploads.",
			"concurrent_requests (or cr)           Max number of total requests in progress at once, regardless of "
			"operation-specific concurrency limits.",
			"concurrent_uploads (or cu)            Max concurrent uploads (part or whole) that can be in progress "
			"at once.",
			"concurrent_lists (or cl)              Max concurrent list operations that can be in progress at once.",
			"concurrent_reads_per_file (or crps)   Max concurrent reads in progress for any one file.",
			"concurrent_writes_per_file (or cwps)  Max concurrent uploads in progress for any one file.",
			"enable_read_cache (or erc)            Whether read block caching is enabled.",
			"read_block_size (or rbs)              Block size in bytes to be used for reads.",
			"read_ahead_blocks (or rab)            Number of blocks to read ahead of requested offset.",
			"read_cache_blocks_per_file (or rcb)   Size of the read cache for a file in blocks.",
			"max_send_bytes_per_second (or sbps)   Max send bytes per second for all requests combined.",
			"max_recv_bytes_per_second (or rbps)   Max receive bytes per second for all requests combined (NOT YET "
			"USED).",
			"max_delay_retryable_error (or dre)    Max seconds to delay before retry when see a retryable error.",
			"max_delay_connection_failed (or dcf)  Max seconds to delay before retry when see a connection "
			"failure.",
			"sdk_auth (or sa)                      Use AWS SDK to resolve credentials. Only valid if "
			"BUILD_AWS_BACKUP is enabled.",
			"enable_object_integrity_check (or eoic) Enable integrity check on GET requests (Default: false).",
			"global_connection_pool (or gcp)       Enable shared connection pool between all blobstore instances.",
			"aws_v4_header (or v4)                 Set 1 to sign requests with AWS V4 or 0 for V2. Defaults to the "
			"HTTP_REQUEST_AWS_V4_HEADER knob.",
			"overwrite_via_delete (or ovd)         Set 1 to delete an object and write it again when the "
			"blobstore rejects replacing it with an HTTP 412. Defaults to 0.",
			"round_robin_connect (or rrc)          Set 1 to make new connections cycle through the resolved "
			"addresses instead of picking one at random (Default: 0).",
			"provider (or p)                       Blob store provider: s3 (default), gcs or azure."
		};
	}

	bool isTLS() const { return secure_connection == 1; }
};

// Endpoint settings shared by all blob store providers, as parsed from a blobstore URL.
struct BlobStoreEndpointParams {
	std::string host;
	std::string service;
	Optional<std::string> proxyHost;
	Optional<std::string> proxyPort;
	BlobKnobs knobs;
	HTTP::Headers extraHeaders;
	// From the URL's server_side_encryption (or sse) parameter. Overrides the BLOBSTORE_ENCRYPTION_TYPE knob when
	// present.
	Optional<std::string> serverSideEncryption;
	// The URL's proxy parameter, kept so getResourceURL can write it back. proxyHost and proxyPort already apply it.
	Optional<std::string> proxyParameter;
};

// Unique key that identifies interchangeable connections for the same settings and destination.
// FIXME: can we define std::hash as a struct member of IBlobStoreEndpoint?
struct BlobStoreConnectionPoolKey {
	std::string host;
	std::string service;
	std::string region;
	bool isTLS;

	BlobStoreConnectionPoolKey(const std::string& host,
	                           const std::string& service,
	                           const std::string& region,
	                           bool isTLS)
	  : host(host), service(service), region(region), isTLS(isTLS) {}

	bool operator==(const BlobStoreConnectionPoolKey& other) const {
		return isTLS == other.isTLS && host == other.host && service == other.service && region == other.region;
	}
};

namespace std {
template <>
struct hash<BlobStoreConnectionPoolKey> {
	std::size_t operator()(const BlobStoreConnectionPoolKey& key) const {
		std::size_t seed = 0;
		boost::hash_combine(seed, std::hash<std::string>{}(key.host));
		boost::hash_combine(seed, std::hash<std::string>{}(key.service));
		boost::hash_combine(seed, std::hash<std::string>{}(key.region));
		boost::hash_combine(seed, std::hash<bool>{}(key.isTLS));
		return seed;
	}
};
} // namespace std

// Representation of all the things you need to connect to a blob store instance.
// Reference counted because a very large number of them could be needed.
class IBlobStoreEndpoint {
public:
	struct Stats {
		Stats() : requests_successful(0), requests_failed(0), bytes_sent(0) {}
		Stats operator-(const Stats& rhs);
		void clear() { memset(this, 0, sizeof(*this)); }
		json_spirit::mObject getJSON();

		int64_t requests_successful;
		int64_t requests_failed;
		int64_t bytes_sent;
	};

	static Stats s_stats;

	struct BlobStats {
		UID id;
		CounterCollection cc;
		Counter requestsSuccessful;
		Counter requestsFailed;
		Counter newConnections;
		Counter expiredConnections;
		Counter reusedConnections;
		Counter fastRetries;

		LatencySample requestLatency;

		// init not in static codepath, to avoid initialization race issues and so no blob connections means no
		// unnecessary blob stats traces
		BlobStats()
		  : id(deterministicRandom()->randomUniqueID()), cc("BlobStoreStats", id.toString()),
		    requestsSuccessful("RequestsSuccessful", cc), requestsFailed("RequestsFailed", cc),
		    newConnections("NewConnections", cc), expiredConnections("ExpiredConnections", cc),
		    reusedConnections("ReusedConnections", cc), fastRetries("FastRetries", cc),
		    requestLatency("BlobStoreRequestLatency",
		                   id,
		                   CLIENT_KNOBS->BLOBSTORE_LATENCY_LOGGING_INTERVAL,
		                   CLIENT_KNOBS->BLOBSTORE_LATENCY_LOGGING_ACCURACY) {}
	};

	struct ReusableConnection {
		Reference<IConnection> conn;
		double expirationTime;
		// CROSS_PROCESS_FIX: Track which process created this connection
		NetworkAddress creatingProcess;
		ReusableConnection() : expirationTime(0) {
			if (g_network && g_network->isSimulated()) {
				creatingProcess = g_network->getLocalAddress();
			}
		}
		ReusableConnection(Reference<IConnection> c, double exp) : conn(c), expirationTime(exp) {
			if (g_network && g_network->isSimulated()) {
				creatingProcess = g_network->getLocalAddress();
			}
		}

		// CROSS_PROCESS_FIX: Copy constructor with cross-process detection
		ReusableConnection(const ReusableConnection& other)
		  : conn(other.conn), expirationTime(other.expirationTime), creatingProcess(other.creatingProcess) {
			if (g_network && g_network->isSimulated() && creatingProcess.isValid() &&
			    creatingProcess != g_network->getLocalAddress()) {
				// Cross-process copy detected - invalidate the connection to prevent sharing
				conn = Reference<IConnection>();
				expirationTime = 0; // Mark as expired
			}
		}

		// CROSS_PROCESS_FIX: Assignment operator with cross-process detection
		ReusableConnection& operator=(const ReusableConnection& other) {
			if (this != &other) {
				conn = other.conn;
				expirationTime = other.expirationTime;
				creatingProcess = other.creatingProcess;
				if (g_network && g_network->isSimulated() && creatingProcess.isValid() &&
				    creatingProcess != g_network->getLocalAddress()) {
					// Cross-process assignment detected - invalidate the connection to prevent sharing
					conn = Reference<IConnection>();
					expirationTime = 0; // Mark as expired
				}
			}
			return *this;
		}
	};

	// Reference counted connection pool queue
	struct ConnectionPoolData : NonCopyable, ReferenceCounted<ConnectionPoolData> {
		std::queue<ReusableConnection> pool;

		ConnectionPoolData() = default;

		// Destructor implementation in BlobStoreCommon.cpp
		// In simulation, explicitly closes all pooled connections before destruction
		~ConnectionPoolData();
	};

	struct ObjectInfo {
		std::string name;
		int64_t size;
	};

	struct ListResult {
		std::vector<std::string> commonPrefixes;
		std::vector<ObjectInfo> objects;
	};

	struct PartInfo {
		std::string etag;
		std::string checksum; // MD5 or SHA256 depending on integrity check setting
		PartInfo() = default;
		explicit PartInfo(std::string e, std::string c = "") : etag(e), checksum(c) {}
	};

	using ParametersT = std::map<std::string, std::string>;
	using MultiPartSetT = std::map<int, PartInfo>;

	// Global connection pool for multiple blobstore endpoints with same connection settings and request destination.
	// NOTE: This is disabled by default (BLOBSTORE_GLOBAL_CONNECTION_POOL=false), so each endpoint gets its own pool
	static std::unordered_map<BlobStoreConnectionPoolKey, Reference<ConnectionPoolData>>& getGlobalConnectionPool() {
		// Use process address as key to separate connection pools per simulated process
		static std::map<NetworkAddress, std::unordered_map<BlobStoreConnectionPoolKey, Reference<ConnectionPoolData>>>
		    processConnectionPools;

		NetworkAddress currentProcess;
		if (g_network && g_network->isSimulated()) {
			currentProcess = g_network->getLocalAddress();
		}
		return processConnectionPools[currentProcess];
	}

protected:
	IBlobStoreEndpoint(BlobStoreEndpointParams const& params, std::string const& region)
	  : knobs(params.knobs), extraHeaders(params.extraHeaders), serverSideEncryption(params.serverSideEncryption),
	    proxyParameter(params.proxyParameter), host(params.host), service(params.service), region(region),
	    proxyHost(params.proxyHost), proxyPort(params.proxyPort),
	    useProxy(params.proxyHost.present() && params.proxyPort.present()),
	    requestRate(new SpeedLimit(knobs.requests_per_second, 1)),
	    requestRateList(new SpeedLimit(knobs.list_requests_per_second, 1)),
	    requestRateWrite(new SpeedLimit(knobs.write_requests_per_second, 1)),
	    requestRateRead(new SpeedLimit(knobs.read_requests_per_second, 1)),
	    requestRateDelete(new SpeedLimit(knobs.delete_requests_per_second, 1)),
	    sendRate(new SpeedLimit(knobs.max_send_bytes_per_second, 1)),
	    recvRate(new SpeedLimit(knobs.max_recv_bytes_per_second, 1)), concurrentRequests(knobs.concurrent_requests),
	    concurrentUploads(knobs.concurrent_uploads), concurrentLists(knobs.concurrent_lists) {

		if (host.empty() || (proxyHost.present() != proxyPort.present()))
			throw connection_string_invalid();

		// set connection pool instance
		if (useProxy || !knobs.global_connection_pool) {
			// don't use global connection pool if there's a proxy, as it complicates the logic
			// FIXME: handle proxies?
			connectionPool = makeReference<ConnectionPoolData>();
		} else {
			BlobStoreConnectionPoolKey key(host, service, region, knobs.isTLS());
			auto it = getGlobalConnectionPool().find(key);
			if (it != getGlobalConnectionPool().end()) {
				connectionPool = it->second;
			} else {
				connectionPool = makeReference<ConnectionPoolData>();
				getGlobalConnectionPool().insert({ key, connectionPool });
			}
		}
		ASSERT(connectionPool.isValid());

		maybeStartStatsLogger();
	}

public:
	virtual ~IBlobStoreEndpoint() = default;
	virtual void addref() = 0;
	virtual void delref() = 0;

	static std::string getURLFormat(bool withResource = false) {
		const char* resource = "";
		if (withResource)
			resource = "<name>";
		return format("blobstore://<credentials>@<host>[:<port>]/"
		              "%s[?<param>=<value>[&<param>=<value>]...]",
		              resource);
	}

	// Parse url and return an IBlobStoreEndpoint.
	// If the url has parameters that cannot be consumed then an error will be thrown unless
	// ignored_parameters is given in which case the unconsumed parameters will be added to it.
	static Reference<IBlobStoreEndpoint> fromString(const std::string& url,
	                                                const Optional<std::string>& proxy,
	                                                std::string* resourceFromURL,
	                                                std::string* error,
	                                                ParametersT* ignored_parameters);

	std::string getHost() const { return host; }

	// The service used to connect when the URL has no port.
	std::string defaultService() const { return knobs.secure_connection ? "https" : "http"; }
	std::string getRegion() const { return region; }

	// Get a normalized version of this URL with the given resource and any non-default BlobKnob values as URL
	// parameters in addition to the passed params string
	virtual std::string getResourceURL(std::string resource, std::string params) const;

	// The bulk file transfer client requires an S3-compatible endpoint.
	virtual bool supportsBulkOperations() const { return false; }

	// Upload checksums are selected independently of download verification on some providers.
	virtual bool useSHA256() const { return knobs.enable_object_integrity_check; }

	// Check if an object exists in a bucket
	virtual Future<bool> objectExists(std::string const& bucket, std::string const& object) = 0;

	// Get the size of an object in a bucket
	virtual Future<int64_t> objectSize(std::string const& bucket, std::string const& object) = 0;

	// Read an arbitrary segment of an object
	virtual Future<int> readObject(std::string const& bucket,
	                               std::string const& object,
	                               void* data,
	                               int length,
	                               int64_t offset) = 0;

	// Delete an object in a bucket
	virtual Future<Void> deleteObject(std::string const& bucket, std::string const& object) = 0;

	// Delete all objects in a bucket under a prefix.  Note this is not atomic as blob store does not
	// support this operation directly. This method is just a convenience method that lists and deletes
	// all of the objects in the bucket under the given prefix.
	// Since it can take a while, if a pNumDeleted and/or pBytesDeleted are provided they will be incremented every time
	// a deletion of an object completes.
	Future<Void> deleteRecursively(std::string const& bucket,
	                               std::string prefix = "",
	                               int* pNumDeleted = nullptr,
	                               int64_t* pBytesDeleted = nullptr);

	Future<Void> writeEntireFile(std::string const& bucket, std::string const& object, std::string const& content);
	virtual Future<Void> writeEntireFileFromBuffer(std::string const& bucket,
	                                               std::string const& object,
	                                               UnsentPacketQueue* pContent,
	                                               int contentLen,
	                                               std::string const& contentHash) = 0;

	// MultiPart upload methods
	// Returns UploadID
	virtual Future<std::string> beginMultiPartUpload(std::string const& bucket, std::string const& object) = 0;
	// Returns eTag
	virtual Future<std::string> uploadPart(std::string const& bucket,
	                                       std::string const& object,
	                                       std::string const& uploadID,
	                                       unsigned int partNumber,
	                                       UnsentPacketQueue* pContent,
	                                       int contentLen,
	                                       std::string const& contentHash) = 0;
	virtual Future<Optional<std::string>> finishMultiPartUpload(std::string const& bucket,
	                                                            std::string const& object,
	                                                            std::string const& uploadID,
	                                                            MultiPartSetT const& parts,
	                                                            int64_t totalSize = 0) = 0;

	// Get bucket contents via a stream, since listing large buckets will take many serial blob requests.
	// If a delimiter is passed then common prefixes will be read in parallel, recursively, depending on recurseFilter.
	// recurseFilter must be a function that takes a string and returns true if it passes.  The default behavior is
	// to assume true.
	virtual Future<Void> listObjectsStream(std::string const& bucket,
	                                       PromiseStream<ListResult> results,
	                                       Optional<std::string> prefix = {},
	                                       Optional<char> delimiter = {},
	                                       int maxDepth = 0,
	                                       std::function<bool(std::string const&)> recurseFilter = nullptr) = 0;

	// Get a list of the files in a bucket, see listObjectsStream for more argument detail.
	AsyncResult<ListResult> listObjects(std::string const& bucket,
	                                    Optional<std::string> prefix = {},
	                                    Optional<char> delimiter = {},
	                                    int maxDepth = 0,
	                                    std::function<bool(std::string const&)> recurseFilter = nullptr);

	// Create a bucket if it does not already exist.
	virtual Future<Void> createBucket(std::string const& bucket) = 0;

	// Check if a bucket exists
	virtual Future<bool> bucketExists(std::string const& bucket) = 0;

	// Get a list of all buckets
	virtual AsyncResult<std::vector<std::string>> listBuckets() = 0;

	// Read an entire small file and return its contents
	virtual AsyncResult<std::string> readEntireFile(std::string const& bucket, std::string const& object) = 0;

	// Provider-specific credential refresh from files or SDK.
	// Default implementation reads credential files and calls extractCredentialFields.
	virtual Future<Void> updateSecret();

	// Extract credential fields from a JSON account object.
	// Returns true if credentials were successfully extracted, false to continue searching.
	virtual bool extractCredentialFields(JSONDoc& account) = 0;

	virtual std::string credentialFileKey() const { return "@" + host; }

	virtual bool lookupSecretOnEachRequest() { return true; }

	// Called for each attempt, including pooled connections. Only opt in to one 401 retry
	// when the provider can reload credentials before replaying the request.
	virtual Future<Void> prepareRequest() { return Void(); }
	virtual bool invalidateCredentials() { return false; }

	virtual void setRequestHeaders(std::string const& verb, std::string const& resource, HTTP::Headers& headers) = 0;

	// Transform resource URI for the actual HTTP request (e.g., URI encoding, proxy absolute-form).
	virtual std::string normalizeResourceForRequest(std::string const& resource) { return resource; }

	// In simulation, optionally mutate a successful response to inject provider-specific errors.
	// Called after receiving the response, before success/failure handling.
	virtual void simulateRequestFailure(std::string const& verb,
	                                    std::string const& resource,
	                                    Reference<HTTP::IncomingResponse>& r) {}

	// Called on non-success responses during doRequest retry loop.
	// Set retryExtended=true to extend retries beyond maxTries.
	virtual void processRequestFailure(Reference<HTTP::IncomingResponse> const& r,
	                                   TraceEvent& event,
	                                   bool& retryExtended) {}

	// Called before sending the main request when retryExtended is true.
	// Returns true to proceed with the request, false to skip this iteration.
	virtual Future<bool> preRetryCheck(std::string const& verb,
	                                   std::string const& resource,
	                                   ReusableConnection& rconn,
	                                   int requestTimeout,
	                                   bool& retryExtended) {
		co_return true;
	}

	// Do an HTTP request to the blob store, read the response. Handles connection, retry, and authentication.
	Future<Reference<HTTP::IncomingResponse>> doRequest(std::string const& verb,
	                                                    std::string const& resource,
	                                                    const HTTP::Headers& headers,
	                                                    UnsentPacketQueue* pContent,
	                                                    int contentLen,
	                                                    std::set<unsigned int> successCodes);

	// Shared connection management
	Future<ReusableConnection> connect(bool* reusingConn);
	void returnConnection(ReusableConnection& rconn);

	// Set once at construction from BlobStoreEndpointParams.
	const BlobKnobs knobs;
	const HTTP::Headers extraHeaders;
	const Optional<std::string> serverSideEncryption;
	const Optional<std::string> proxyParameter;
	const std::string host;
	const std::string service;
	const std::string region;
	const Optional<std::string> proxyHost;
	const Optional<std::string> proxyPort;
	const bool useProxy;

	// FIXME: add periodic connection reaper to pool
	Reference<ConnectionPoolData> connectionPool;

	// Speed and concurrency limits
	Reference<IRateControl> requestRate;
	Reference<IRateControl> requestRateList;
	Reference<IRateControl> requestRateWrite;
	Reference<IRateControl> requestRateRead;
	Reference<IRateControl> requestRateDelete;
	Reference<IRateControl> sendRate;
	Reference<IRateControl> recvRate;
	FlowLock concurrentRequests;
	FlowLock concurrentUploads;
	FlowLock concurrentLists;

	// null when initialized, so no blob stats until a blob connection is used
	std::unique_ptr<BlobStats> blobStats;
	Future<Void> statsLogger;

	void maybeStartStatsLogger() {
		if (!blobStats && CLIENT_KNOBS->BLOBSTORE_ENABLE_LOGGING) {
			blobStats = std::make_unique<BlobStats>();
			specialCounter(blobStats->cc, "GlobalConnectionPoolCount", [this]() {
				return this->getGlobalConnectionPool().size();
			});
			specialCounter(blobStats->cc, "GlobalConnectionPoolSize", [this]() {
				// FIXME: could track this explicitly via an int variable with extra logic, but this should be small and
				// infrequent
				int totalConnections = 0;
				for (auto& it : this->getGlobalConnectionPool()) {
					totalConnections += it.second->pool.size();
				}
				return totalConnections;
			});

			statsLogger = blobStats->cc.traceCounters(
			    "BlobStoreMetrics", blobStats->id, CLIENT_KNOBS->BLOBSTORE_STATS_LOGGING_INTERVAL, "BlobStoreMetrics");
		}
	}
	// Try to read a file, parse it as JSON, and return the resulting document.
	// It will NOT throw if any errors are encountered, it will just return an empty
	// JSON object and will log trace events for the errors encountered.
	static Future<Optional<json_spirit::mObject>> tryReadJSONFile(std::string path);
};