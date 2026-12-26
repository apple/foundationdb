/*
 * S3BlobStore.actor.cpp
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

#include "fdbclient/S3BlobStore.h"

#include "fdbclient/ClientKnobs.h"
#include "fdbclient/Knobs.h"
#include "flow/FastRef.h"
#include "flow/IConnection.h"
#include "flow/Trace.h"
#include "flow/flow.h"
#include "flow/genericactors.actor.h"
#include "md5/md5.h"
#include "libb64/encode.h"
#include "fdbclient/sha1/SHA1.h"
#include <climits>
#include <iostream>
#include <time.h>
#include <iomanip>
#include <openssl/sha.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string.hpp>
#include <boost/algorithm/string.hpp>
#include <boost/algorithm/hex.hpp>
#include <algorithm>
#include "flow/IAsyncFile.h"
#include "flow/Hostname.h"
#include "flow/UnitTest.h"
#include "rapidxml/rapidxml.hpp"
#ifdef WITH_AWS_BACKUP
#include "fdbclient/FDBAWSCredentialsProvider.h"
#endif

#include "flow/actorcompiler.h" // has to be last include

using namespace rapidxml;

static constexpr const char* multipartUploadTokenHeader = "x-amz-meta-fdb-multipart-upload-token";

void S3BlobStoreEndpoint::rememberMultipartUploadToken(std::string const& uploadID, std::string const& token) {
	if (!multipartUploadTokens.contains(uploadID) && multipartUploadTokens.size() == maxTrackedMultipartUploads) {
		auto oldest =
		    std::min_element(multipartUploadTokens.begin(),
		                     multipartUploadTokens.end(),
		                     [](auto const& a, auto const& b) { return a.second.sequence < b.second.sequence; });
		multipartUploadTokens.erase(oldest);
	}
	multipartUploadTokens[uploadID] = { token, nextMultipartUploadSequence++ };
}

Optional<std::string> S3BlobStoreEndpoint::multipartUploadToken(std::string const& uploadID) const {
	auto it = multipartUploadTokens.find(uploadID);
	return it == multipartUploadTokens.end() ? Optional<std::string>() : Optional<std::string>(it->second.token);
}

void S3BlobStoreEndpoint::forgetMultipartUploadToken(std::string const& uploadID) {
	multipartUploadTokens.erase(uploadID);
}

json_spirit::mObject S3BlobStoreEndpoint::Stats::getJSON() {
	json_spirit::mObject o;

	o["requests_failed"] = requests_failed;
	o["requests_successful"] = requests_successful;
	o["bytes_sent"] = bytes_sent;

	return o;
}

S3BlobStoreEndpoint::Stats S3BlobStoreEndpoint::Stats::operator-(const Stats& rhs) {
	Stats r;
	r.requests_failed = requests_failed - rhs.requests_failed;
	r.requests_successful = requests_successful - rhs.requests_successful;
	r.bytes_sent = bytes_sent - rhs.bytes_sent;
	return r;
}

S3BlobStoreEndpoint::Stats S3BlobStoreEndpoint::s_stats;

std::unordered_map<BlobStoreConnectionPoolKey, Reference<S3BlobStoreEndpoint::ConnectionPoolData>>
    S3BlobStoreEndpoint::globalConnectionPool;

S3BlobStoreEndpoint::BlobKnobs::BlobKnobs() {
	secure_connection = 1;
	connect_tries = CLIENT_KNOBS->BLOBSTORE_CONNECT_TRIES;
	connect_timeout = CLIENT_KNOBS->BLOBSTORE_CONNECT_TIMEOUT;
	max_connection_life = CLIENT_KNOBS->BLOBSTORE_MAX_CONNECTION_LIFE;
	request_tries = CLIENT_KNOBS->BLOBSTORE_REQUEST_TRIES;
	request_timeout_min = CLIENT_KNOBS->BLOBSTORE_REQUEST_TIMEOUT_MIN;
	requests_per_second = CLIENT_KNOBS->BLOBSTORE_REQUESTS_PER_SECOND;
	concurrent_requests = CLIENT_KNOBS->BLOBSTORE_CONCURRENT_REQUESTS;
	list_requests_per_second = CLIENT_KNOBS->BLOBSTORE_LIST_REQUESTS_PER_SECOND;
	write_requests_per_second = CLIENT_KNOBS->BLOBSTORE_WRITE_REQUESTS_PER_SECOND;
	read_requests_per_second = CLIENT_KNOBS->BLOBSTORE_READ_REQUESTS_PER_SECOND;
	delete_requests_per_second = CLIENT_KNOBS->BLOBSTORE_DELETE_REQUESTS_PER_SECOND;
	multipart_max_part_size = CLIENT_KNOBS->BLOBSTORE_MULTIPART_MAX_PART_SIZE;
	multipart_min_part_size = CLIENT_KNOBS->BLOBSTORE_MULTIPART_MIN_PART_SIZE;
	concurrent_uploads = CLIENT_KNOBS->BLOBSTORE_CONCURRENT_UPLOADS;
	concurrent_lists = CLIENT_KNOBS->BLOBSTORE_CONCURRENT_LISTS;
	concurrent_reads_per_file = CLIENT_KNOBS->BLOBSTORE_CONCURRENT_READS_PER_FILE;
	concurrent_writes_per_file = CLIENT_KNOBS->BLOBSTORE_CONCURRENT_WRITES_PER_FILE;
	enable_read_cache = CLIENT_KNOBS->BLOBSTORE_ENABLE_READ_CACHE;
	read_block_size = CLIENT_KNOBS->BLOBSTORE_READ_BLOCK_SIZE;
	read_ahead_blocks = CLIENT_KNOBS->BLOBSTORE_READ_AHEAD_BLOCKS;
	read_cache_blocks_per_file = CLIENT_KNOBS->BLOBSTORE_READ_CACHE_BLOCKS_PER_FILE;
	max_send_bytes_per_second = CLIENT_KNOBS->BLOBSTORE_MAX_SEND_BYTES_PER_SECOND;
	max_recv_bytes_per_second = CLIENT_KNOBS->BLOBSTORE_MAX_RECV_BYTES_PER_SECOND;
	max_delay_retryable_error = CLIENT_KNOBS->BLOBSTORE_MAX_DELAY_RETRYABLE_ERROR;
	max_delay_connection_failed = CLIENT_KNOBS->BLOBSTORE_MAX_DELAY_CONNECTION_FAILED;
	sdk_auth = false;
	enable_object_integrity_check = CLIENT_KNOBS->BLOBSTORE_ENABLE_OBJECT_INTEGRITY_CHECK;
	global_connection_pool = CLIENT_KNOBS->BLOBSTORE_GLOBAL_CONNECTION_POOL;
	aws_v4_header = CLIENT_KNOBS->HTTP_REQUEST_AWS_V4_HEADER;
	overwrite_via_delete = 0;
	round_robin_connect = 0;
}

bool S3BlobStoreEndpoint::BlobKnobs::set(StringRef name, int value) {
#define TRY_PARAM(n, sn)                                                                                               \
	if (name == #n || name == #sn) {                                                                                   \
		n = value;                                                                                                     \
		return true;                                                                                                   \
	}
	TRY_PARAM(secure_connection, sc)
	TRY_PARAM(connect_tries, ct);
	TRY_PARAM(connect_timeout, cto);
	TRY_PARAM(max_connection_life, mcl);
	TRY_PARAM(request_tries, rt);
	TRY_PARAM(request_timeout_min, rtom);
	// TODO: For backward compatibility because request_timeout was renamed to request_timeout_min
	if (name == "request_timeout"_sr || name == "rto"_sr) {
		request_timeout_min = value;
		return true;
	}
	TRY_PARAM(requests_per_second, rps);
	TRY_PARAM(list_requests_per_second, lrps);
	TRY_PARAM(write_requests_per_second, wrps);
	TRY_PARAM(read_requests_per_second, rrps);
	TRY_PARAM(delete_requests_per_second, drps);
	TRY_PARAM(concurrent_requests, cr);
	TRY_PARAM(multipart_max_part_size, maxps);
	TRY_PARAM(multipart_min_part_size, minps);
	TRY_PARAM(multipart_retry_delay_ms, mrd);
	TRY_PARAM(concurrent_uploads, cu);
	TRY_PARAM(concurrent_lists, cl);
	TRY_PARAM(concurrent_reads_per_file, crpf);
	TRY_PARAM(concurrent_writes_per_file, cwpf);
	TRY_PARAM(enable_read_cache, erc);
	TRY_PARAM(read_block_size, rbs);
	TRY_PARAM(read_ahead_blocks, rab);
	TRY_PARAM(read_cache_blocks_per_file, rcb);
	TRY_PARAM(max_send_bytes_per_second, sbps);
	TRY_PARAM(max_recv_bytes_per_second, rbps);
	TRY_PARAM(max_delay_retryable_error, dre);
	TRY_PARAM(max_delay_connection_failed, dcf);
	TRY_PARAM(sdk_auth, sa);
	TRY_PARAM(enable_object_integrity_check, eoic);
	TRY_PARAM(global_connection_pool, gcp);
	TRY_PARAM(aws_v4_header, v4);
	TRY_PARAM(overwrite_via_delete, ovd);
	TRY_PARAM(round_robin_connect, rrc);
#undef TRY_PARAM
	return false;
}

// Returns an S3 Blob URL parameter string that specifies all of the non-default options for the endpoint using option
// short names.
std::string S3BlobStoreEndpoint::BlobKnobs::getURLParameters() const {
	static BlobKnobs defaults;
	std::string r;
#define _CHECK_PARAM(n, sn)                                                                                            \
	if (n != defaults.n) {                                                                                             \
		r += format("%s%s=%d", r.empty() ? "" : "&", #sn, n);                                                          \
	}
	_CHECK_PARAM(secure_connection, sc);
	_CHECK_PARAM(connect_tries, ct);
	_CHECK_PARAM(connect_timeout, cto);
	_CHECK_PARAM(max_connection_life, mcl);
	_CHECK_PARAM(request_tries, rt);
	_CHECK_PARAM(request_timeout_min, rto);
	_CHECK_PARAM(requests_per_second, rps);
	_CHECK_PARAM(list_requests_per_second, lrps);
	_CHECK_PARAM(write_requests_per_second, wrps);
	_CHECK_PARAM(read_requests_per_second, rrps);
	_CHECK_PARAM(delete_requests_per_second, drps);
	_CHECK_PARAM(concurrent_requests, cr);
	_CHECK_PARAM(multipart_max_part_size, maxps);
	_CHECK_PARAM(multipart_min_part_size, minps);
	_CHECK_PARAM(concurrent_uploads, cu);
	_CHECK_PARAM(concurrent_lists, cl);
	_CHECK_PARAM(concurrent_reads_per_file, crpf);
	_CHECK_PARAM(concurrent_writes_per_file, cwpf);
	_CHECK_PARAM(enable_read_cache, erc);
	_CHECK_PARAM(read_block_size, rbs);
	_CHECK_PARAM(read_ahead_blocks, rab);
	_CHECK_PARAM(read_cache_blocks_per_file, rcb);
	_CHECK_PARAM(max_send_bytes_per_second, sbps);
	_CHECK_PARAM(max_recv_bytes_per_second, rbps);
	_CHECK_PARAM(sdk_auth, sa);
	_CHECK_PARAM(enable_object_integrity_check, eoic);
	_CHECK_PARAM(global_connection_pool, gcp);
	_CHECK_PARAM(max_delay_retryable_error, dre);
	_CHECK_PARAM(max_delay_connection_failed, dcf);
	_CHECK_PARAM(aws_v4_header, v4);
	_CHECK_PARAM(overwrite_via_delete, ovd);
	_CHECK_PARAM(round_robin_connect, rrc);
#undef _CHECK_PARAM
	return r;
}

std::string guessRegionFromDomain(std::string domain) {
	static const std::vector<const char*> knownServices = { "s3.", "cos.", "oss-", "obs." };
	boost::algorithm::to_lower(domain);

	for (int i = 0; i < knownServices.size(); ++i) {
		const char* service = knownServices[i];

		std::size_t p = domain.find(service);
		if (p == std::string::npos || (p >= 1 && domain[p - 1] != '.')) {
			// eg. 127.0.0.1, example.com, s3-service.example.com, mys3.example.com
			continue;
		}

		StringRef h = StringRef(domain).substr(p);

		if (!h.startsWith("oss-"_sr)) {
			h.eat(service); // ignore s3 service
		}

		return h.eat(".").toString();
	}

	return "";
}

// Parses a proxy given as host:port, IP:port, or either with an http:// prefix. Throws a std::string if invalid.
static void parseProxy(const std::string& proxy, Optional<std::string>& proxyHost, Optional<std::string>& proxyPort) {
	StringRef proxyRef(proxy);
	if (proxy.find("://") != std::string::npos) {
		StringRef proxyPrefix = proxyRef.eat("://");
		if (proxyPrefix != "http"_sr) {
			throw format("Invalid proxy URL prefix '%s'. Either don't use a prefix, or use http://",
			             proxyPrefix.toString().c_str());
		}
	}
	std::string proxyBody = proxyRef.eat().toString();
	if (!Hostname::isHostname(proxyBody) && !NetworkAddress::parseOptional(proxyBody).present()) {
		throw format("'%s' is not a valid value for proxy. Format should be either IP:port or host:port.",
		             proxyBody.c_str());
	}
	StringRef p(proxyBody);
	proxyHost = p.eat(":").toString();
	proxyPort = p.eat().toString();
}

Reference<S3BlobStoreEndpoint> S3BlobStoreEndpoint::fromString(const std::string& url,
                                                               const Optional<std::string>& proxy,
                                                               std::string* resourceFromURL,
                                                               std::string* error,
                                                               ParametersT* ignored_parameters) {
	if (resourceFromURL)
		resourceFromURL->clear();

	try {
		// Replace HTML-encoded ampersands with raw ampersands
		std::string decoded_url = url;
		size_t pos = 0;
		while ((pos = decoded_url.find("&amp;", pos)) != std::string::npos) {
			decoded_url.replace(pos, 5, "&");
			pos += 1;
		}

		// Also handle double-encoded ampersands
		pos = 0;
		while ((pos = decoded_url.find("&amp;amp;", pos)) != std::string::npos) {
			decoded_url.replace(pos, 9, "&");
			pos += 1;
		}

		StringRef t(decoded_url);
		StringRef prefix = t.eat("://");
		if (prefix != "blobstore"_sr)
			throw format("Invalid blobstore URL prefix '%s'", prefix.toString().c_str());

		Optional<std::string> proxyHost, proxyPort;
		if (proxy.present()) {
			parseProxy(proxy.get(), proxyHost, proxyPort);
		}

		Optional<StringRef> cred;
		if (url.find("@") != std::string::npos) {
			cred = t.eat("@");
		}
		uint8_t foundSeparator = 0;
		StringRef hostPort = t.eatAny("/?", &foundSeparator);
		StringRef resource;
		if (foundSeparator == '/') {
			resource = t.eat("?");
		}

		// hostPort is at least a host or IP address, optionally followed by :portNumber or :serviceName
		StringRef h(hostPort);
		StringRef host = h.eat(":");
		if (host.size() == 0)
			throw std::string("host cannot be empty");

		StringRef service = h.eat();

		std::string region = guessRegionFromDomain(host.toString());

		BlobKnobs knobs;
		HTTP::Headers extraHeaders;
		Optional<std::string> serverSideEncryption;
		Optional<std::string> proxyParameter;
		while (1) {
			StringRef name = t.eat("=");
			if (name.size() == 0)
				break;
			StringRef value = t.eat("&");

			// Special case for header
			if (name == "header"_sr) {
				StringRef originalValue = value;
				StringRef headerFieldName = value.eat(":");
				StringRef headerFieldValue = value;
				if (headerFieldName.size() == 0 || headerFieldValue.size() == 0) {
					throw format("'%s' is not a valid value for '%s' parameter.  Format is <FieldName>:<FieldValue> "
					             "where strings are not empty.",
					             originalValue.toString().c_str(),
					             name.toString().c_str());
				}
				std::string& fieldValue = extraHeaders[headerFieldName.toString()];
				// RFC 2616 section 4.2 says header field names can repeat but only if it is valid to concatenate their
				// values with comma separation
				if (!fieldValue.empty()) {
					fieldValue.append(",");
				}
				fieldValue.append(headerFieldValue.toString());
				continue;
			}

			// overwrite s3 region from parameter
			if (name == "region"_sr) {
				region = value.toString();
				continue;
			}

			// Server-side encryption type for this URL, overriding the BLOBSTORE_ENCRYPTION_TYPE knob
			if (name == "server_side_encryption"_sr || name == "sse"_sr) {
				if (value.size() == 0) {
					throw std::string("'server_side_encryption' (or 'sse') parameter cannot be empty.  Use sse=none to "
					                  "send no server-side encryption header.");
				}
				serverSideEncryption = value.toString();
				continue;
			}

			// Proxy for this URL, overriding the proxy passed in (such as the agent's --proxy). "none" connects
			// directly.
			if (name == "proxy"_sr) {
				if (value.size() == 0) {
					throw std::string("'proxy' parameter cannot be empty.  Use proxy=none to connect directly.");
				}
				proxyParameter = value.toString();
				if (proxyParameter.get() == "none") {
					proxyHost.reset();
					proxyPort.reset();
				} else {
					parseProxy(proxyParameter.get(), proxyHost, proxyPort);
				}
				continue;
			}

			// See if the parameter is a knob
			// First try setting a dummy value (all knobs are currently numeric) just to see if this parameter is known
			// to S3BlobStoreEndpoint. If it is, then we will set it to a good value or throw below, so the dummy set
			// has no bad side effects.
			bool known = knobs.set(name, 0);

			// If the parameter is not known to S3BlobStoreEndpoint then throw unless there is an ignored_parameters set
			// to add it to
			if (!known) {
				if (ignored_parameters == nullptr) {
					throw format("%s is not a valid parameter name", name.toString().c_str());
				}
				(*ignored_parameters)[name.toString()] = value.toString();
				continue;
			}

			// The parameter is known to S3BlobStoreEndpoint so it must be numeric and valid.
			char* valueEnd = nullptr;
			std::string s = value.toString();
			long int ivalue = strtol(s.c_str(), &valueEnd, 10);
			if (*valueEnd || (ivalue == 0 && s != "0") ||
			    (((ivalue == LONG_MAX) || (ivalue == LONG_MIN)) && errno == ERANGE))
				throw format("%s is not a valid value for %s", s.c_str(), name.toString().c_str());

			// It should not be possible for this set to fail now since the dummy set above had to have worked.
			ASSERT(knobs.set(name, ivalue));
		}

		if (resourceFromURL != nullptr)
			*resourceFromURL = resource.toString();

		Optional<S3BlobStoreEndpoint::Credentials> creds;
		if (cred.present()) {
			StringRef c(cred.get());
			StringRef key = c.eat(":");
			StringRef secret = c.eat(":");
			StringRef securityToken = c.eat();
			creds = S3BlobStoreEndpoint::Credentials{ key.toString(), secret.toString(), securityToken.toString() };
		}

		if (region.empty() && knobs.aws_v4_header) {
			throw std::string(
			    "Failed to get region from host or parameter in url, region is required for aws v4 signature");
		}

		return makeReference<S3BlobStoreEndpoint>(host.toString(),
		                                          service.toString(),
		                                          region,
		                                          proxyHost,
		                                          proxyPort,
		                                          creds,
		                                          knobs,
		                                          extraHeaders,
		                                          serverSideEncryption,
		                                          proxyParameter);

	} catch (std::string& err) {
		if (error != nullptr)
			*error = err;
		TraceEvent(SevWarnAlways, "S3BlobStoreEndpointBadURL")
		    .suppressFor(60)
		    .detail("Description", err)
		    .detail("Format", getURLFormat())
		    .detail("URL", url);
		throw backup_invalid_url();
	}
}

std::string S3BlobStoreEndpoint::getResourceURL(std::string resource, std::string params) const {
	std::string hostPort = host;
	if (!service.empty()) {
		hostPort.append(":");
		hostPort.append(service);
	}

	// If secret isn't being looked up from credentials files then it was passed explicitly in the URL so show it here.
	std::string credsString;
	if (credentials.present()) {
		if (!lookupKey) {
			credsString = credentials.get().key;
		}
		if (!lookupSecret) {
			credsString += ":" + credentials.get().secret;
		}
		if (!lookupSecret) {
			credsString +=
			    credentials.get().securityToken.empty()
			        ? std::string(":") + credentials.get().secret
			        : std::string(":") + credentials.get().secret + std::string(":") + credentials.get().securityToken;
		}
		credsString += "@";
	}

	std::string r = format("blobstore://%s%s/%s", credsString.c_str(), hostPort.c_str(), resource.c_str());

	// Get params that are deviations from knob defaults
	std::string knobParams = knobs.getURLParameters();
	if (!knobParams.empty()) {
		if (!params.empty()) {
			params.append("&");
		}
		params.append(knobParams);
	}

	for (const auto& [k, v] : extraHeaders) {
		if (!params.empty()) {
			params.append("&");
		}
		params.append("header=");
		params.append(k);
		params.append(":");
		params.append(v);
	}

	if (serverSideEncryption.present()) {
		if (!params.empty()) {
			params.append("&");
		}
		params.append("sse=");
		params.append(serverSideEncryption.get());
	}

	if (proxyParameter.present()) {
		if (!params.empty()) {
			params.append("&");
		}
		params.append("proxy=");
		params.append(proxyParameter.get());
	}

	if (!params.empty()) {
		r.append("?").append(params);
	}

	return r;
}

std::string S3BlobStoreEndpoint::constructResourcePath(const std::string& bucket, const std::string& object) const {
	std::string resource;

	if (host.find(bucket + ".") != 0) {
		resource += std::string("/") + bucket; // not virtual hosting mode
	}

	if (!object.empty()) {
		// Don't add a slash if the object starts with one
		if (!object.starts_with("/")) {
			resource += "/";
		}
		resource += object;
	}

	return resource;
}

ACTOR Future<bool> bucketExists_impl(Reference<S3BlobStoreEndpoint> b, std::string bucket) {
	wait(b->requestRateRead->getAllowance(1));

	state std::string resource = b->constructResourcePath(bucket, "");
	state HTTP::Headers headers;

	try {
		Reference<HTTP::IncomingResponse> r = wait(b->doRequest("HEAD", resource, headers, nullptr, 0, { 200, 404 }));
		return r->code == 200;
	} catch (Error& e) {
		TraceEvent(SevError, "S3ClientBucketExistsError")
		    .detail("Bucket", bucket)
		    .detail("Host", b->host)
		    .errorUnsuppressed(e);
		throw;
	}
}

Future<bool> S3BlobStoreEndpoint::bucketExists(std::string const& bucket) {
	return bucketExists_impl(Reference<S3BlobStoreEndpoint>::addRef(this), bucket);
}

ACTOR Future<bool> objectExists_impl(Reference<S3BlobStoreEndpoint> b, std::string bucket, std::string object) {
	wait(b->requestRateRead->getAllowance(1));

	state std::string resource = b->constructResourcePath(bucket, object);
	state HTTP::Headers headers;

	Reference<HTTP::IncomingResponse> r = wait(b->doRequest("HEAD", resource, headers, nullptr, 0, { 200, 404 }));
	return r->code == 200;
}

Future<bool> S3BlobStoreEndpoint::objectExists(std::string const& bucket, std::string const& object) {
	return objectExists_impl(Reference<S3BlobStoreEndpoint>::addRef(this), bucket, object);
}

ACTOR Future<Void> deleteObject_impl(Reference<S3BlobStoreEndpoint> b, std::string bucket, std::string object) {
	wait(b->requestRateDelete->getAllowance(1));

	state std::string resource = b->constructResourcePath(bucket, object);
	state HTTP::Headers headers;
	// 200 or 204 means object successfully deleted, 404 means it already doesn't exist, so any of those are considered
	// successful
	Reference<HTTP::IncomingResponse> r =
	    wait(b->doRequest("DELETE", resource, headers, nullptr, 0, { 200, 204, 404 }));

	// But if the object already did not exist then the 'delete' is assumed to be successful but a warning is logged.
	if (r->code == 404) {
		TraceEvent(SevWarnAlways, "S3BlobStoreEndpointDeleteObjectMissing")
		    .detail("Host", b->host)
		    .detail("Bucket", bucket)
		    .detail("Object", object);
	}

	return Void();
}

Future<Void> S3BlobStoreEndpoint::deleteObject(std::string const& bucket, std::string const& object) {
	return deleteObject_impl(Reference<S3BlobStoreEndpoint>::addRef(this), bucket, object);
}

ACTOR Future<Void> deleteRecursively_impl(Reference<S3BlobStoreEndpoint> b,
                                          std::string bucket,
                                          std::string prefix,
                                          int* pNumDeleted,
                                          int64_t* pBytesDeleted) {
	state PromiseStream<S3BlobStoreEndpoint::ListResult> resultStream;
	// Start a recursive parallel listing which will send results to resultStream as they are received
	state Future<Void> done = b->listObjectsStream(bucket, resultStream, prefix, '/', std::numeric_limits<int>::max());
	// Wrap done in an actor which will send end_of_stream since listObjectsStream() does not (so that many calls can
	// write to the same stream)
	done = map(done, [=](Void) mutable {
		resultStream.sendError(end_of_stream());
		return Void();
	});

	state std::list<Future<Void>> deleteFutures;
	try {
		loop {
			choose {
				// Throw if done throws, otherwise don't stop until end_of_stream
				when(wait(done)) {
					done = Never();
				}

				when(S3BlobStoreEndpoint::ListResult list = waitNext(resultStream.getFuture())) {
					for (auto& object : list.objects) {
						deleteFutures.push_back(map(b->deleteObject(bucket, object.name), [=](Void) -> Void {
							if (pNumDeleted != nullptr) {
								++*pNumDeleted;
							}
							if (pBytesDeleted != nullptr) {
								*pBytesDeleted += object.size;
							}
							return Void();
						}));
					}
				}
			}

			// This is just a precaution to avoid having too many outstanding delete actors waiting to run
			while (deleteFutures.size() > CLIENT_KNOBS->BLOBSTORE_CONCURRENT_REQUESTS) {
				wait(deleteFutures.front());
				deleteFutures.pop_front();
			}
		}
	} catch (Error& e) {
		if (e.code() != error_code_end_of_stream)
			throw;
	}

	while (deleteFutures.size() > 0) {
		wait(deleteFutures.front());
		deleteFutures.pop_front();
	}

	return Void();
}

Future<Void> S3BlobStoreEndpoint::deleteRecursively(std::string const& bucket,
                                                    std::string prefix,
                                                    int* pNumDeleted,
                                                    int64_t* pBytesDeleted) {
	return deleteRecursively_impl(
	    Reference<S3BlobStoreEndpoint>::addRef(this), bucket, prefix, pNumDeleted, pBytesDeleted);
}

ACTOR Future<Void> createBucket_impl(Reference<S3BlobStoreEndpoint> b, std::string bucket) {
	state UnsentPacketQueue packets;
	wait(b->requestRateWrite->getAllowance(1));

	bool exists = wait(b->bucketExists(bucket));
	if (!exists) {
		state std::string resource = b->constructResourcePath(bucket, "");
		state HTTP::Headers headers;

		std::string region = b->getRegion();
		if (region.empty()) {
			Reference<HTTP::IncomingResponse> r =
			    wait(b->doRequest("PUT", resource, headers, nullptr, 0, { 200, 409 }));
		} else {
			Standalone<StringRef> body(
			    format("<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
			           "  <LocationConstraint>%s</LocationConstraint>"
			           "</CreateBucketConfiguration>",
			           region.c_str()));
			PacketWriter pw(packets.getWriteBuffer(), nullptr, Unversioned());
			pw.serializeBytes(body);

			Reference<HTTP::IncomingResponse> r =
			    wait(b->doRequest("PUT", resource, headers, &packets, body.size(), { 200, 409 }));
		}
	}
	return Void();
}

Future<Void> S3BlobStoreEndpoint::createBucket(std::string const& bucket) {
	return createBucket_impl(Reference<S3BlobStoreEndpoint>::addRef(this), bucket);
}

ACTOR Future<int64_t> objectSize_impl(Reference<S3BlobStoreEndpoint> b, std::string bucket, std::string object) {
	wait(b->requestRateRead->getAllowance(1));

	state std::string resource = b->constructResourcePath(bucket, object);
	state HTTP::Headers headers;

	Reference<HTTP::IncomingResponse> r = wait(b->doRequest("HEAD", resource, headers, nullptr, 0, { 200, 404 }));
	if (r->code == 404)
		throw file_not_found();
	return r->data.contentLen;
}

Future<int64_t> S3BlobStoreEndpoint::objectSize(std::string const& bucket, std::string const& object) {
	return objectSize_impl(Reference<S3BlobStoreEndpoint>::addRef(this), bucket, object);
}

// Try to read a file, parse it as JSON, and return the resulting document.
// It will NOT throw if any errors are encountered, it will just return an empty
// JSON object and will log trace events for the errors encountered.
ACTOR Future<Optional<json_spirit::mObject>> tryReadJSONFile(std::string path) {
	state std::string content;

	// Event type to be logged in the event of an exception
	state const char* errorEventType = "BlobCredentialFileError";

	try {
		state Reference<IAsyncFile> f = wait(IAsyncFileSystem::filesystem()->open(
		    path, IAsyncFile::OPEN_NO_AIO | IAsyncFile::OPEN_READONLY | IAsyncFile::OPEN_UNCACHED, 0));
		state int64_t size = wait(f->size());
		state Standalone<StringRef> buf = makeString(size);
		// A cancelled read can still be writing into the buffer, so keep the buffer and file alive until it finishes.
		int r = wait(uncancellable(holdWhile(buf, holdWhile(f, f->read(mutateString(buf), size, 0)))));
		ASSERT(r == size);
		content = buf.toString();

		// Any exceptions from hehre forward are parse failures
		errorEventType = "BlobCredentialFileParseFailed";
		json_spirit::mValue json;
		json_spirit::read_string(content, json);
		if (json.type() == json_spirit::obj_type)
			return json.get_obj();
		else
			TraceEvent(SevWarn, "BlobCredentialFileNotJSONObject").suppressFor(60).detail("File", path);

	} catch (Error& e) {
		if (e.code() == error_code_actor_cancelled)
			throw;
		TraceEvent(SevWarn, errorEventType).errorUnsuppressed(e).suppressFor(60).detail("File", path);
	}

	return Optional<json_spirit::mObject>();
}

// If the credentials expire, the connection will eventually fail and be discarded from the pool, and then a new
// connection will be constructed, which will call this again to get updated credentials
static S3BlobStoreEndpoint::Credentials getSecretSdk() {
#ifdef WITH_AWS_BACKUP
	double elapsed = -timer_monotonic();
	Aws::Auth::AWSCredentials awsCreds = FDBAWSCredentialsProvider::getAwsCredentials();
	elapsed += timer_monotonic();

	if (awsCreds.IsEmpty()) {
		TraceEvent(SevWarn, "S3BlobStoreAWSCredsEmpty");
		throw backup_auth_missing();
	}

	S3BlobStoreEndpoint::Credentials fdbCreds;
	fdbCreds.key = awsCreds.GetAWSAccessKeyId();
	fdbCreds.secret = awsCreds.GetAWSSecretKey();
	fdbCreds.securityToken = awsCreds.GetSessionToken();

	TraceEvent("S3BlobStoreGotSdkCredentials").suppressFor(60).detail("Duration", elapsed);

	return fdbCreds;
#else
	TraceEvent(SevError, "S3BlobStoreNoSDK");
	throw backup_auth_missing();
#endif
}

ACTOR Future<Void> updateSecret_impl(Reference<S3BlobStoreEndpoint> b) {
	if (b->knobs.sdk_auth) {
		b->credentials = getSecretSdk();
		return Void();
	}
	std::vector<std::string>* pFiles = (std::vector<std::string>*)g_network->global(INetwork::enBlobCredentialFiles);
	if (pFiles == nullptr)
		return Void();

	if (!b->credentials.present()) {
		return Void();
	}

	state std::vector<Future<Optional<json_spirit::mObject>>> reads;
	for (auto& f : *pFiles)
		reads.push_back(tryReadJSONFile(f));

	wait(waitForAll(reads));

	std::string accessKey = b->lookupKey ? "" : b->credentials.get().key;
	std::string credentialsFileKey = accessKey + "@" + b->host;

	int invalid = 0;

	for (auto& f : reads) {
		// If value not present then the credentials file wasn't readable or valid.  Continue to check other results.
		if (!f.get().present()) {
			TraceEvent(SevWarn, "S3BlobStoreAuthMissingNotPresent")
			    .detail("Endpoint", b->host)
			    .detail("Service", b->service);
			++invalid;
			continue;
		}

		JSONDoc doc(f.get().get());
		if (doc.has("accounts") && doc.last().type() == json_spirit::obj_type) {
			JSONDoc accounts(doc.last().get_obj());
			if (accounts.has(credentialsFileKey, false) && accounts.last().type() == json_spirit::obj_type) {
				JSONDoc account(accounts.last());
				S3BlobStoreEndpoint::Credentials creds = b->credentials.get();
				if (b->lookupKey) {
					std::string apiKey;
					if (account.tryGet("api_key", apiKey))
						creds.key = apiKey;
					else
						continue;
				}
				if (b->lookupSecret) {
					std::string secret;
					if (account.tryGet("secret", secret))
						creds.secret = secret;
					else
						continue;
				}
				std::string token;
				if (account.tryGet("token", token))
					creds.securityToken = token;
				b->credentials = creds;
				return Void();
			} else {
				TraceEvent(SevWarn, "S3BlobStoreAuthFoundAccountFAILED")
				    .detail("CredentialFileKey", credentialsFileKey);
			}
		}
	}

	// If any sources were invalid
	if (invalid > 0) {
		TraceEvent(SevWarn, "S3BlobStoreInvalidCredentials")
		    .detail("Endpoint", b->host)
		    .detail("Service", b->service)
		    .detail("Invalid", invalid);
		throw backup_auth_unreadable();
	}

	// All sources were valid but didn't contain the desired info
	TraceEvent(SevWarn, "S3BlobStoreAuthMissing")
	    .detail("Endpoint", b->host)
	    .detail("Service", b->service)
	    .detail("Reason", "No valid credentials found");
	throw backup_auth_missing();
}

Future<Void> S3BlobStoreEndpoint::updateSecret() {
	return updateSecret_impl(Reference<S3BlobStoreEndpoint>::addRef(this));
}

// Picks the next of the resolved addresses for host:service in rotation, as an alternative to
// INetworkConnections::pickOneAddress, which picks uniformly at random. With few long-lived connections to a name that
// resolves to one address per backend, random choice can leave a backend with no connection at all.
//
// Uses the same address family preference as pickOneAddress. Addresses are sorted because a resolver may return the
// same records in a different order each time, which would otherwise break the rotation. The counter is kept per
// host:service and starts at a random offset so separate processes don't all begin on the same backend.
//
// Precondition: resolved is not empty. Runs on the network thread, which serializes access to the counters.
static NetworkAddress pickRoundRobinAddress(const std::string& host,
                                            const std::string& service,
                                            const std::vector<NetworkAddress>& resolved) {
	ASSERT(!resolved.empty());
	std::vector<NetworkAddress> v4, v6;
	for (const NetworkAddress& a : resolved) {
		(a.isV6() ? v6 : v4).push_back(a);
	}
	std::vector<NetworkAddress>& candidates =
	    (!v4.empty() && FLOW_KNOBS->RESOLVE_PREFER_IPV4_ADDR) ? v4 : (!v6.empty() ? v6 : v4);
	std::sort(candidates.begin(), candidates.end());

	// The position of the next pick. It is reduced modulo the candidate count on use because the count can change
	// between resolutions.
	static std::unordered_map<std::string, size_t> nextIndex;
	const std::string key = host + ":" + service;
	auto it = nextIndex.find(key);
	if (it == nextIndex.end()) {
		it = nextIndex.emplace(key, deterministicRandom()->randomInt(0, (int)candidates.size())).first;
	}
	const size_t index = it->second % candidates.size();
	it->second = (index + 1) % candidates.size();
	return candidates[index];
}

// Opens a connection to host:service using pickRoundRobinAddress. DNS is still resolved for every new connection, so
// backends that come and go are picked up.
ACTOR static Future<Reference<IConnection>> connectRoundRobin(std::string host, std::string service, bool isTLS) {
	state std::vector<NetworkAddress> resolved = wait(INetworkConnections::net()->resolveTCPEndpoint(host, service));
	state NetworkAddress addr = pickRoundRobinAddress(host, service, resolved);
	addr.fromHostname = true;
	if (isTLS) {
		addr.flags = NetworkAddress::FLAG_TLS;
	}
	TraceEvent("BlobStoreRoundRobinConnect")
	    .suppressFor(60)
	    .detail("Host", host)
	    .detail("Address", addr)
	    .detail("Resolved", resolved.size());

	// Send the hostname for SNI on TLS, as INetworkConnections::connect does.
	if (addr.isTLS()) {
		Reference<IConnection> tlsConn = wait(INetworkConnections::net()->connectExternalWithHostname(addr, host));
		return tlsConn;
	}
	Reference<IConnection> plainConn = wait(INetworkConnections::net()->connectExternal(addr));
	return plainConn;
}

ACTOR Future<S3BlobStoreEndpoint::ReusableConnection> connect_impl(Reference<S3BlobStoreEndpoint> b,
                                                                   bool* reusingConn) {
	// First try to get a connection from the pool
	*reusingConn = false;
	while (!b->connectionPool->pool.empty()) {
		S3BlobStoreEndpoint::ReusableConnection rconn = b->connectionPool->pool.front();
		b->connectionPool->pool.pop();

		// If the connection expires in the future then return it
		if (rconn.expirationTime > now()) {
			*reusingConn = true;
			++b->blobStats->reusedConnections;
			TraceEvent("S3BlobStoreEndpointReusingConnected")
			    .suppressFor(60)
			    .detail("RemoteEndpoint", rconn.conn->getPeerAddress())
			    .detail("ExpiresIn", rconn.expirationTime - now())
			    .detail("Proxy", b->proxyHost.orDefault(""));
			return rconn;
		}
		++b->blobStats->expiredConnections;
	}
	++b->blobStats->newConnections;
	std::string host = b->host, service = b->service;
	TraceEvent(SevDebug, "S3BlobStoreEndpointBuildingNewConnection")
	    .detail("UseProxy", b->useProxy)
	    .detail("TLS", b->knobs.secure_connection == 1)
	    .detail("Host", host)
	    .detail("Service", service)
	    .log();
	if (service.empty()) {
		if (b->useProxy) {
			fprintf(stderr, "ERROR: Port can't be empty when using HTTP proxy.\n");
			throw connection_failed();
		}
		service = b->knobs.secure_connection ? "https" : "http";
	}
	bool isTLS = b->knobs.isTLS();
	state Reference<IConnection> conn;
	if (b->useProxy) {
		if (isTLS) {
			Reference<IConnection> _conn =
			    wait(HTTP::proxyConnect(host, service, b->proxyHost.get(), b->proxyPort.get()));
			conn = _conn;
		} else {
			host = b->proxyHost.get();
			service = b->proxyPort.get();
			Reference<IConnection> _conn = wait(INetworkConnections::net()->connect(host, service, false));
			conn = _conn;
		}
	} else if (b->knobs.round_robin_connect) {
		wait(store(conn, connectRoundRobin(host, service, isTLS)));
	} else {
		wait(store(conn, INetworkConnections::net()->connect(host, service, isTLS)));
	}
	wait(conn->connectHandshake());

	TraceEvent("S3BlobStoreEndpointNewConnectionSuccess")
	    .suppressFor(60)
	    .detail("RemoteEndpoint", conn->getPeerAddress())
	    .detail("ExpiresIn", b->knobs.max_connection_life)
	    .detail("Proxy", b->proxyHost.orDefault(""));

	if (b->lookupKey || b->lookupSecret || b->knobs.sdk_auth)
		wait(b->updateSecret());

	return S3BlobStoreEndpoint::ReusableConnection({ conn, now() + b->knobs.max_connection_life });
}

Future<S3BlobStoreEndpoint::ReusableConnection> S3BlobStoreEndpoint::connect(bool* reusing) {
	return connect_impl(Reference<S3BlobStoreEndpoint>::addRef(this), reusing);
}

void S3BlobStoreEndpoint::returnConnection(ReusableConnection& rconn) {
	// If it expires in the future then add it to the pool in the front
	if (rconn.expirationTime > now()) {
		connectionPool->pool.push(rconn);
	} else {
		++blobStats->expiredConnections;
	}
	rconn.conn = Reference<IConnection>();
}

std::string awsCanonicalURI(const std::string& resource, std::vector<std::string>& queryParameters, bool isV4) {
	StringRef resourceRef(resource);
	resourceRef.eat("/");
	std::string canonicalURI("/" + resourceRef.toString());
	size_t q = canonicalURI.find_last_of('?');
	if (q != canonicalURI.npos)
		canonicalURI.resize(q);
	if (isV4) {
		canonicalURI = HTTP::awsV4URIEncode(canonicalURI, false);
	} else {
		canonicalURI = HTTP::urlEncode(canonicalURI);
	}

	// Create the canonical query string
	std::string queryString;
	q = resource.find_last_of('?');
	if (q != queryString.npos)
		queryString = resource.substr(q + 1);

	StringRef qStr(queryString);
	StringRef queryParameter;
	while ((queryParameter = qStr.eat("&")) != StringRef()) {
		StringRef param = queryParameter.eat("=");
		StringRef value = queryParameter.eat();

		if (isV4) {
			queryParameters.push_back(HTTP::awsV4URIEncode(param.toString(), true) + "=" +
			                          HTTP::awsV4URIEncode(value.toString(), true));
		} else {
			queryParameters.push_back(HTTP::urlEncode(param.toString()) + "=" + HTTP::urlEncode(value.toString()));
		}
	}

	return canonicalURI;
}

// ref: https://docs.aws.amazon.com/AmazonS3/latest/API/ErrorResponses.html
// Returns the S3 error code string from an XML error response, or "" if the response
// cannot be parsed. This is best-effort for logging/diagnostics only — many HTTP error
// responses (502/503 from load balancers, empty bodies, HTML responses) are not XML.
std::string parseErrorCodeFromS3(const std::string& response) {
	if (response.empty()) {
		return "";
	}
	try {
		std::vector<char> xmlBuffer(response.begin(), response.end());
		xmlBuffer.push_back('\0');
		xml_document<> doc;
		doc.parse<0>(&xmlBuffer[0]);
		xml_node<>* root = doc.first_node("Error");
		if (!root) {
			return "";
		}
		xml_node<>* codeNode = root->first_node("Code");
		if (!codeNode) {
			return "";
		}
		return std::string(codeNode->value());
	} catch (...) {
		// Parse failures are expected for non-XML responses (HTML error pages, empty bodies, etc.)
		TraceEvent("ParseS3ErrorCodeNonXML")
		    .suppressFor(60)
		    .detail("ResponseSize", response.size())
		    .detail("ResponseHead", response.substr(0, 200));
		return "";
	}
}

bool isS3TokenError(const std::string& s3Error) {
	return s3Error == "InvalidToken" || s3Error == "ExpiredToken";
}

void setHeaders(Reference<S3BlobStoreEndpoint> bstore, Reference<HTTP::OutgoingRequest> req) {
	// Finish/update the request headers (which includes Date header)
	// This must be done AFTER the connection is ready because if credentials are coming from disk they are
	// refreshed when a new connection is established and setAuthHeaders() would need the updated secret.
	if (bstore->credentials.present() && !bstore->credentials.get().securityToken.empty())
		req->data.headers["x-amz-security-token"] = bstore->credentials.get().securityToken;
	if (bstore->knobs.aws_v4_header) {
		bstore->setV4AuthHeaders(req->verb, req->resource, req->data.headers);
	} else {
		bstore->setAuthHeaders(req->verb, req->resource, req->data.headers);
	}
}

std::string getCanonicalURI(Reference<S3BlobStoreEndpoint> bstore, Reference<HTTP::OutgoingRequest> req) {
	std::vector<std::string> queryParameters;
	std::string canonicalURI = awsCanonicalURI(req->resource, queryParameters, bstore->knobs.aws_v4_header);
	if (!queryParameters.empty()) {
		canonicalURI += "?";
		// Use raw ampersands when joining query parameters
		for (size_t i = 0; i < queryParameters.size(); ++i) {
			if (i > 0) {
				canonicalURI += "&";
			}
			canonicalURI += queryParameters[i];
		}
	}

	if (bstore->useProxy && bstore->knobs.secure_connection == 0) {
		// Has to be in absolute-form.
		canonicalURI = "http://" + bstore->host + ":" + bstore->service + canonicalURI;
	}
	return canonicalURI;
}

void populateDryrunRequest(Reference<HTTP::OutgoingRequest> dryrunRequest,
                           Reference<S3BlobStoreEndpoint> bstore,
                           std::string bucket) {
	// dryrun with a check bucket exist request, to avoid sending duplicate data
	HTTP::Headers headers;
	dryrunRequest->verb = "GET";
	dryrunRequest->data.contentLen = 0;
	dryrunRequest->data.headers = headers;
	dryrunRequest->data.headers["Host"] = bstore->host;
	dryrunRequest->data.headers["Accept"] = "application/xml";

	dryrunRequest->resource = bstore->constructResourcePath(bucket, "");
}

bool isWriteRequest(std::string verb) {
	return verb == "POST" || verb == "PUT";
}

std::string parseBucketFromURI(std::string uri) {
	if (uri.size() <= 1 || uri[0] != '/') {
		// there is no bucket in the uri
		return "";
	}
	uri = uri.substr(1);
	size_t secondSlash = uri.find('/');
	if (secondSlash == std::string::npos) {
		return uri;
	}
	return uri.substr(0, secondSlash);
}

// Do a request, get a Response.
// Request content is provided as UnsentPacketQueue *pContent which will be depleted as bytes are sent but the queue
// itself must live for the life of this actor and be destroyed by the caller
ACTOR Future<Reference<HTTP::IncomingResponse>> doRequest_impl(Reference<S3BlobStoreEndpoint> bstore,
                                                               std::string verb,
                                                               std::string resource,
                                                               HTTP::Headers headers,
                                                               UnsentPacketQueue* pContent,
                                                               int contentLen,
                                                               std::set<unsigned int> successCodes) {
	state UnsentPacketQueue contentCopy;
	state UnsentPacketQueue dryrunContentCopy; // NonCopyable state var so must be declared at top of actor
	state Reference<HTTP::OutgoingRequest> req = makeReference<HTTP::OutgoingRequest>();
	state Reference<HTTP::OutgoingRequest> dryrunRequest = makeReference<HTTP::OutgoingRequest>();
	req->verb = verb;
	req->data.content = &contentCopy;
	req->data.contentLen = contentLen;

	req->data.headers = headers;
	req->data.headers["Host"] = bstore->host;
	req->data.headers["Accept"] = "application/xml";

	// Avoid to send request with an empty resource.
	if (resource.empty()) {
		resource = "/";
	}

	// Merge extraHeaders into headers
	for (const auto& [k, v] : bstore->extraHeaders) {
		std::string& fieldValue = req->data.headers[k];
		if (!fieldValue.empty()) {
			fieldValue.append(",");
		}
		fieldValue.append(v);
	}

	// For requests with content to upload, the request timeout should be at least twice the amount of time
	// it would take to upload the content given the upload bandwidth and concurrency limits.
	int bandwidthThisRequest = 1 + bstore->knobs.max_send_bytes_per_second / bstore->knobs.concurrent_uploads;
	int contentUploadSeconds = contentLen / bandwidthThisRequest;
	state int requestTimeout = std::max(bstore->knobs.request_timeout_min, 3 * contentUploadSeconds);

	wait(bstore->concurrentRequests.take());
	state FlowLock::Releaser globalReleaser(bstore->concurrentRequests, 1);

	state int maxTries = std::min(bstore->knobs.request_tries, bstore->knobs.connect_tries);
	state int thisTry = 1;
	state int badRequestCode = 400;
	state bool s3TokenError = false;
	state double nextRetryDelay = 2.0;

	loop {
		state Optional<Error> err;
		state Optional<NetworkAddress> remoteAddress;
		state bool connectionEstablished = false;
		state Reference<HTTP::IncomingResponse> r;
		state Reference<HTTP::IncomingResponse> dryrunR;
		state std::string canonicalURI = resource;
		// Set the resource on each loop so we don't double-encode when we set it to `getCanonicalURI` below.
		req->resource = resource;
		state UID connID = UID();
		state double reqStartTimer;
		state double connectStartTimer = g_network->timer();
		state bool reusingConn = false;
		state bool fastRetry = false;
		state bool simulateS3TokenError = false;

		try {
			// Start connecting
			Future<S3BlobStoreEndpoint::ReusableConnection> frconn = bstore->connect(&reusingConn);

			// Make a shallow copy of the queue by calling addref() on each buffer in the chain and then prepending that
			// chain to contentCopy
			req->data.content->discardAll();
			if (pContent != nullptr) {
				PacketBuffer* pFirst = pContent->getUnsent();
				PacketBuffer* pLast = nullptr;
				for (PacketBuffer* p = pFirst; p != nullptr; p = p->nextPacketBuffer()) {
					p->addref();
					// Also reset the sent count on each buffer
					p->bytes_sent = 0;
					pLast = p;
				}
				req->data.content->prependWriteBuffer(pFirst, pLast);
			}

			// Finish connecting, do request
			state S3BlobStoreEndpoint::ReusableConnection rconn =
			    wait(timeoutError(frconn, bstore->knobs.connect_timeout));
			connectionEstablished = true;
			connID = rconn.conn->getDebugID();
			reqStartTimer = g_network->timer();
			TraceEvent(SevDebug, "S3BlobStoreEndpointConnected")
			    .suppressFor(60)
			    .detail("RemoteEndpoint", rconn.conn->getPeerAddress())
			    .detail("Reusing", reusingConn)
			    .detail("ConnID", connID)
			    .detail("Verb", req->verb)
			    .detail("Resource", resource)
			    .detail("Proxy", bstore->proxyHost.orDefault(""));

			try {
				if (s3TokenError && isWriteRequest(req->verb) && CLIENT_KNOBS->BACKUP_ALLOW_DRYRUN) {
					// if it is a write request with s3TokenError, retry with a HEAD dryrun request
					// to avoid sending duplicate data indefinitly to save network bandwidth
					// because it might due to expired or invalid S3 token from the disk
					state std::string bucket = parseBucketFromURI(resource);
					if (bucket.empty()) {
						TraceEvent(SevError, "EmptyBucketRequest")
						    .detail("S3TokenError", s3TokenError)
						    .detail("Verb", req->verb)
						    .detail("Resource", resource)
						    .log();
						throw bucket_not_in_url();
					}
					dryrunRequest->data.content = &dryrunContentCopy;
					dryrunRequest->data.content->discardAll(); // this should always be empty
					populateDryrunRequest(dryrunRequest, bstore, bucket);
					setHeaders(bstore, dryrunRequest);
					dryrunRequest->resource = getCanonicalURI(bstore, dryrunRequest);
					TraceEvent("RetryS3RequestDueToTokenIssue")
					    .detail("S3TokenError", s3TokenError)
					    .detail("OriginalResource", resource)
					    .detail("DryrunResource", dryrunRequest->resource)
					    .detail("Bucket", bucket)
					    .detail("V4", bstore->knobs.aws_v4_header)
					    .log();
					wait(bstore->requestRate->getAllowance(1));
					Future<Reference<HTTP::IncomingResponse>> dryrunResponse = HTTP::doRequest(
					    rconn.conn, dryrunRequest, bstore->sendRate, &bstore->s_stats.bytes_sent, bstore->recvRate);
					Reference<HTTP::IncomingResponse> _dryrunR = wait(timeoutError(dryrunResponse, requestTimeout));
					dryrunR = _dryrunR;
					std::string s3Error = parseErrorCodeFromS3(dryrunR->data.content);
					if (dryrunR->code == badRequestCode && isS3TokenError(s3Error)) {
						// authentication fails and s3 token error persists, retry with a HEAD dryrun request
						// to avoid sending duplicate data indefinitly to save network bandwidth
						// because it might be due to expired or invalid S3 token from the disk
						wait(delay(bstore->knobs.max_delay_retryable_error));
					} else if (dryrunR->code == 200 || dryrunR->code == 404) {
						// authentication has passed, and bucket existence has been verified(200 or 404)
						// it might work now(or it might be another error) thus reset s3TokenError.
						TraceEvent("S3TokenIssueResolved")
						    .detail("HttpCode", dryrunR->code)
						    .detail("HttpResponseContent", dryrunR->data.content)
						    .detail("S3Error", s3Error)
						    .detail("URI", dryrunRequest->resource)
						    .log();
						s3TokenError = false;
					} else {
						TraceEvent(SevError, "S3UnexpectedError")
						    .detail("HttpCode", dryrunR->code)
						    .detail("HttpResponseContent", dryrunR->data.content)
						    .detail("S3Error", s3Error)
						    .detail("URI", dryrunRequest->resource)
						    .log();
						throw http_bad_response();
					}
					continue;
				}
			} catch (Error& e) {
				// retry with GET failed, but continue to do original request anyway
				TraceEvent(SevError, "ErrorDuringRetryS3TokenIssue").errorUnsuppressed(e);
			}
			setHeaders(bstore, req);
			req->resource = getCanonicalURI(bstore, req);

			remoteAddress = rconn.conn->getPeerAddress();
			wait(bstore->requestRate->getAllowance(1));

			Future<Reference<HTTP::IncomingResponse>> reqF =
			    HTTP::doRequest(rconn.conn, req, bstore->sendRate, &bstore->s_stats.bytes_sent, bstore->recvRate);
			// if we reused a connection from the pool, and immediately got an error, retry immediately discarding
			// the connection
			if (reqF.isReady() && reusingConn) {
				fastRetry = true;
			}

			Reference<HTTP::IncomingResponse> _r = wait(timeoutError(reqF, requestTimeout));
			if (g_network->isSimulated() && deterministicRandom()->random01() < 0.1) {
				// simulate an error from s3
				_r->code = badRequestCode;
				simulateS3TokenError = true;
			}
			r = _r;
			// Since the response was parsed successfully (which is why we are here) reuse the connection unless we
			// received the "Connection: close" header.
			if (r->data.headers["Connection"] != "close") {
				bstore->returnConnection(rconn);
			} else {
				++bstore->blobStats->expiredConnections;
			}
			rconn.conn.clear();
		} catch (Error& e) {
			TraceEvent(SevWarn, "S3BlobStoreDoRequestError")
			    .errorUnsuppressed(e)
			    .detail("Verb", verb)
			    .detail("Resource", resource);
			if (e.code() == error_code_actor_cancelled)
				throw;
			// TODO: should this also do rconn.conn.clear()? (would need to extend lifetime outside of try block)
			err = e;
		}

		double end = g_network->timer();
		double connectDuration = reqStartTimer - connectStartTimer;
		double reqDuration = end - reqStartTimer;
		bstore->blobStats->requestLatency.addMeasurement(reqDuration);

		// If err is not present then r is valid.
		// If r->code is in successCodes then record the successful request and return r.
		if (!err.present()) {
			ASSERT(r);
			if (successCodes.count(r->code) != 0) {
				TraceEvent(SevDebug, "S3BlobStoreDoRequestSuccessful")
				    .detail("Verb", verb)
				    .detail("Error", err.present())
				    .detail("ErrorString", err.present() ? err.get().name() : "")
				    .detail("Resource", resource)
				    .detail("ResponseCode", r->code)
				    .detail("ResponseContentSize", r->data.content.size())
				    .log();
				bstore->s_stats.requests_successful++;
				++bstore->blobStats->requestsSuccessful;
				return r;
			}
		}

		// This request is considered failed.  Update failure count.
		bstore->s_stats.requests_failed++;
		++bstore->blobStats->requestsFailed;

		// All errors in err are potentially retryable as well as certain HTTP response codes...
		bool retryable = err.present() || r->code == 500 || r->code == 502 || r->code == 503 || r->code == 429;
		// But only if our previous attempt was not the last allowable try.
		retryable = retryable && (thisTry < maxTries);

		if (!retryable || !err.present()) {
			fastRetry = false;
		}

		TraceEvent event(SevWarn,
		                 retryable ? (fastRetry ? "S3BlobStoreEndpointRequestFailedFastRetryable"
		                                        : "S3BlobStoreEndpointRequestFailedRetryable")
		                           : "S3BlobStoreEndpointRequestFailed");
		event.suppressFor(1);

		bool connectionFailed = false;

		if (err.present()) {
			event.errorUnsuppressed(err.get());
			if (err.get().code() == error_code_connection_failed) {
				connectionFailed = true;
			}
		}

		event.detail("ConnectionEstablished", connectionEstablished);
		event.detail("ReusingConn", reusingConn);
		if (connectionEstablished) {
			event.detail("ConnID", connID);
			event.detail("ConnectDuration", connectDuration);
			event.detail("ReqDuration", reqDuration);
		}

		if (remoteAddress.present())
			event.detail("RemoteEndpoint", remoteAddress.get());
		else
			event.detail("RemoteHost", bstore->host);

		if (r) {
			event.detail("ResponseCode", r->code);
			event.detail("HttpResponseContent", r->data.content);
			std::string s3Error = parseErrorCodeFromS3(r->data.content);
			event.detail("S3ErrorCode", s3Error);
			if (r->code == badRequestCode && (isS3TokenError(s3Error) || simulateS3TokenError)) {
				s3TokenError = true;
			}
		}

		event.detail("Verb", verb)
		    .detail("Resource", resource)
		    .detail("ThisTry", thisTry)
		    .detail("URI", canonicalURI)
		    .detail("Proxy", bstore->proxyHost.orDefault(""));

		// If r is not valid or not code 429 then increment the try count.  429's will not count against the attempt
		// limit. Also skip incrementing the retry count for fast retries
		if (!fastRetry && (!r || r->code != 429))
			++thisTry;

		if (fastRetry) {
			++bstore->blobStats->fastRetries;
			wait(delay(0));
		} else if (retryable || s3TokenError) {
			// We will wait delay seconds before the next retry, start with nextRetryDelay.
			double delay = nextRetryDelay;
			// conenctionFailed is treated specially as we know proxy to AWS can only serve 1 request per connection
			// so there is no point of waiting too long, instead retry more aggressively
			double limit =
			    connectionFailed ? bstore->knobs.max_delay_connection_failed : bstore->knobs.max_delay_retryable_error;
			// Double but limit the *next* nextRetryDelay.
			nextRetryDelay = std::min(nextRetryDelay * 2, limit);
			// If r is valid then obey the Retry-After response header if present.
			if (r) {
				auto iRetryAfter = r->data.headers.find("Retry-After");
				if (iRetryAfter != r->data.headers.end()) {
					event.detail("RetryAfterHeader", iRetryAfter->second);
					char* pEnd;
					double retryAfter = strtod(iRetryAfter->second.c_str(), &pEnd);
					if (*pEnd) // If there were other characters then don't trust the parsed value, use a probably safe
					           // value of 5 minutes.
						retryAfter = 300;
					// Update delay
					delay = std::max(delay, retryAfter);
				}
			}
			// Log the delay then wait.

			event.detail("RetryDelay", delay);
			wait(::delay(delay));
		} else {
			// We can't retry, so throw something.

			// This error code means the authentication header was not accepted, likely the account or key is wrong.
			if (r && r->code == 406)
				throw http_not_accepted();

			if (r && r->code == 401)
				throw http_auth_failed();

			// A 412 Precondition Failed gets its own error only for URLs that set overwrite_via_delete, so other URLs
			// keep reporting a generic HTTP failure.
			if (r && r->code == 412 && bstore->knobs.overwrite_via_delete)
				throw http_precondition_failed();

			// Recognize and throw specific errors
			if (err.present()) {
				int code = err.get().code();

				// If we get a timed_out error during the the connect() phase, we'll call that connection_failed despite
				// the fact that there was technically never a 'connection' to begin with.  It differentiates between an
				// active connection timing out vs a connection timing out, though not between an active connection
				// failing vs connection attempt failing.
				// TODO:  Add more error types?
				if (code == error_code_timed_out && !connectionEstablished) {
					TraceEvent(SevWarn, "S3BlobStoreEndpointConnectTimeout")
					    .suppressFor(60)
					    .detail("Timeout", requestTimeout);
					throw connection_failed();
				}

				if (code == error_code_timed_out || code == error_code_connection_failed ||
				    code == error_code_lookup_failed)
					throw err.get();
			}

			throw http_request_failed();
		}
	}
}

Future<Reference<HTTP::IncomingResponse>> S3BlobStoreEndpoint::doRequest(std::string const& verb,
                                                                         std::string const& resource,
                                                                         const HTTP::Headers& headers,
                                                                         UnsentPacketQueue* pContent,
                                                                         int contentLen,
                                                                         std::set<unsigned int> successCodes) {
	return doRequest_impl(
	    Reference<S3BlobStoreEndpoint>::addRef(this), verb, resource, headers, pContent, contentLen, successCodes);
}

ACTOR Future<Void> listObjectsStream_impl(Reference<S3BlobStoreEndpoint> bstore,
                                          std::string bucket,
                                          PromiseStream<S3BlobStoreEndpoint::ListResult> results,
                                          Optional<std::string> prefix,
                                          Optional<char> delimiter,
                                          int maxDepth,
                                          std::function<bool(std::string const&)> recurseFilter) {
	// Request 1000 keys at a time, the maximum allowed
	state std::string resource = bstore->constructResourcePath(bucket, "");

	resource.append("/?max-keys=1000");
	if (prefix.present())
		resource.append("&prefix=").append(prefix.get());
	if (delimiter.present())
		resource.append("&delimiter=").append(std::string(1, delimiter.get()));
	resource.append("&marker=");
	state std::string lastFile;
	state bool more = true;

	state std::vector<Future<Void>> subLists;

	while (more) {
		wait(bstore->concurrentLists.take());
		state FlowLock::Releaser listReleaser(bstore->concurrentLists, 1);

		state HTTP::Headers headers;
		state std::string fullResource = resource + lastFile;
		lastFile.clear();
		Reference<HTTP::IncomingResponse> r =
		    wait(bstore->doRequest("GET", fullResource, headers, nullptr, 0, { 200, 404 }));
		listReleaser.release();

		try {
			S3BlobStoreEndpoint::ListResult listResult;

			// If we got a 404, throw an error to indicate the resource doesn't exist
			if (r->code == 404) {
				TraceEvent(SevError, "S3BlobStoreResourceNotFound")
				    .detail("Bucket", bucket)
				    .detail("Prefix", prefix.present() ? prefix.get() : "")
				    .detail("Resource", fullResource);
				throw resource_not_found();
			}

			xml_document<> doc;

			// Copy content because rapidxml will modify it during parse
			std::string content = r->data.content;
			doc.parse<0>((char*)content.c_str());

			// There should be exactly one node
			xml_node<>* result = doc.first_node();
			if (result == nullptr || strcmp(result->name(), "ListBucketResult") != 0) {
				throw http_bad_response();
			}

			xml_node<>* n = result->first_node();
			while (n != nullptr) {
				const char* name = n->name();
				if (strcmp(name, "IsTruncated") == 0) {
					const char* val = n->value();
					if (strcmp(val, "true") == 0) {
						more = true;
					} else if (strcmp(val, "false") == 0) {
						more = false;
					} else {
						throw http_bad_response();
					}
				} else if (strcmp(name, "Contents") == 0) {
					S3BlobStoreEndpoint::ObjectInfo object;

					xml_node<>* key = n->first_node("Key");
					if (key == nullptr) {
						throw http_bad_response();
					}
					object.name = key->value();

					xml_node<>* size = n->first_node("Size");
					if (size == nullptr) {
						throw http_bad_response();
					}
					object.size = strtoull(size->value(), nullptr, 10);

					listResult.objects.push_back(object);
				} else if (strcmp(name, "CommonPrefixes") == 0) {
					xml_node<>* prefixNode = n->first_node("Prefix");
					while (prefixNode != nullptr) {
						const char* prefix = prefixNode->value();
						// If recursing, queue a sub-request, otherwise add the common prefix to the result.
						if (maxDepth > 0) {
							// If there is no recurse filter or the filter returns true then start listing the subfolder
							if (!recurseFilter || recurseFilter(prefix)) {
								subLists.push_back(bstore->listObjectsStream(
								    bucket, results, prefix, delimiter, maxDepth - 1, recurseFilter));
							}
							// Since prefix will not be in the final listResult below we have to set lastFile here in
							// case it's greater than the last object
							lastFile = prefix;
						} else {
							listResult.commonPrefixes.push_back(prefix);
						}

						prefixNode = prefixNode->next_sibling("Prefix");
					}
				}

				n = n->next_sibling();
			}

			results.send(listResult);

			if (more) {
				// lastFile will be the last commonprefix for which a sublist was started, if any.
				// If there are any objects and the last one is greater than lastFile then make it the new lastFile.
				if (!listResult.objects.empty() && lastFile < listResult.objects.back().name) {
					lastFile = listResult.objects.back().name;
				}
				// If there are any common prefixes and the last one is greater than lastFile then make it the new
				// lastFile.
				if (!listResult.commonPrefixes.empty() && lastFile < listResult.commonPrefixes.back()) {
					lastFile = listResult.commonPrefixes.back();
				}

				// If lastFile is empty at this point, something has gone wrong.
				if (lastFile.empty()) {
					TraceEvent(SevWarn, "S3BlobStoreEndpointListNoNextMarker")
					    .suppressFor(60)
					    .detail("Resource", fullResource);
					throw http_bad_response();
				}
			}
		} catch (Error& e) {
			if (e.code() != error_code_actor_cancelled)
				TraceEvent(SevWarn, "S3BlobStoreEndpointListResultParseError")
				    .errorUnsuppressed(e)
				    .suppressFor(60)
				    .detail("Resource", fullResource);
			throw http_bad_response();
		}
	}

	wait(waitForAll(subLists));

	return Void();
}

Future<Void> S3BlobStoreEndpoint::listObjectsStream(std::string const& bucket,
                                                    PromiseStream<ListResult> results,
                                                    Optional<std::string> prefix,
                                                    Optional<char> delimiter,
                                                    int maxDepth,
                                                    std::function<bool(std::string const&)> recurseFilter) {
	return listObjectsStream_impl(
	    Reference<S3BlobStoreEndpoint>::addRef(this), bucket, results, prefix, delimiter, maxDepth, recurseFilter);
}

ACTOR Future<S3BlobStoreEndpoint::ListResult> listObjects_impl(Reference<S3BlobStoreEndpoint> bstore,
                                                               std::string bucket,
                                                               Optional<std::string> prefix,
                                                               Optional<char> delimiter,
                                                               int maxDepth,
                                                               std::function<bool(std::string const&)> recurseFilter) {
	state S3BlobStoreEndpoint::ListResult results;
	state PromiseStream<S3BlobStoreEndpoint::ListResult> resultStream;
	state Future<Void> done =
	    bstore->listObjectsStream(bucket, resultStream, prefix, delimiter, maxDepth, recurseFilter);
	// Wrap done in an actor which sends end_of_stream because list does not so that many lists can write to the same
	// stream
	done = map(done, [=](Void) mutable {
		resultStream.sendError(end_of_stream());
		return Void();
	});

	try {
		loop {
			choose {
				// Throw if done throws, otherwise don't stop until end_of_stream
				when(wait(done)) {
					done = Never();
				}

				when(S3BlobStoreEndpoint::ListResult info = waitNext(resultStream.getFuture())) {
					results.commonPrefixes.insert(
					    results.commonPrefixes.end(), info.commonPrefixes.begin(), info.commonPrefixes.end());
					results.objects.insert(results.objects.end(), info.objects.begin(), info.objects.end());
				}
			}
		}
	} catch (Error& e) {
		if (e.code() != error_code_end_of_stream)
			throw;
	}

	return results;
}

Future<S3BlobStoreEndpoint::ListResult> S3BlobStoreEndpoint::listObjects(
    std::string const& bucket,
    Optional<std::string> prefix,
    Optional<char> delimiter,
    int maxDepth,
    std::function<bool(std::string const&)> recurseFilter) {
	return listObjects_impl(
	    Reference<S3BlobStoreEndpoint>::addRef(this), bucket, prefix, delimiter, maxDepth, recurseFilter);
}

ACTOR Future<std::vector<std::string>> listBuckets_impl(Reference<S3BlobStoreEndpoint> bstore) {
	state std::string resource = "/?marker=";
	state std::string lastName;
	state bool more = true;
	state std::vector<std::string> buckets;

	while (more) {
		wait(bstore->concurrentLists.take());
		state FlowLock::Releaser listReleaser(bstore->concurrentLists, 1);

		state HTTP::Headers headers;
		state std::string fullResource = resource + lastName;
		Reference<HTTP::IncomingResponse> r =
		    wait(bstore->doRequest("GET", fullResource, headers, nullptr, 0, { 200 }));
		listReleaser.release();

		try {
			xml_document<> doc;

			// Copy content because rapidxml will modify it during parse
			std::string content = r->data.content;
			doc.parse<0>((char*)content.c_str());

			// There should be exactly one node
			xml_node<>* result = doc.first_node();
			if (result == nullptr || strcmp(result->name(), "ListAllMyBucketsResult") != 0) {
				throw http_bad_response();
			}

			more = false;
			xml_node<>* truncated = result->first_node("IsTruncated");
			if (truncated != nullptr && strcmp(truncated->value(), "true") == 0) {
				more = true;
			}

			xml_node<>* bucketsNode = result->first_node("Buckets");
			if (bucketsNode != nullptr) {
				xml_node<>* bucketNode = bucketsNode->first_node("Bucket");
				while (bucketNode != nullptr) {
					xml_node<>* nameNode = bucketNode->first_node("Name");
					if (nameNode == nullptr) {
						throw http_bad_response();
					}
					const char* name = nameNode->value();
					buckets.push_back(name);

					bucketNode = bucketNode->next_sibling("Bucket");
				}
			}

			if (more) {
				lastName = buckets.back();
			}

		} catch (Error& e) {
			if (e.code() != error_code_actor_cancelled)
				TraceEvent(SevWarn, "S3BlobStoreEndpointListBucketResultParseError")
				    .errorUnsuppressed(e)
				    .suppressFor(60)
				    .detail("Resource", fullResource);
			throw http_bad_response();
		}
	}

	return buckets;
}

Future<std::vector<std::string>> S3BlobStoreEndpoint::listBuckets() {
	return listBuckets_impl(Reference<S3BlobStoreEndpoint>::addRef(this));
}

std::string S3BlobStoreEndpoint::hmac_sha1(Credentials const& creds, std::string const& msg) {
	std::string key = creds.secret;

	// Hash key to shorten it if it is longer than SHA1 block size
	if (key.size() > 64) {
		key = SHA1::from_string(key);
	}

	// Pad key up to SHA1 block size if needed
	key.append(64 - key.size(), '\0');

	std::string kipad = key;
	for (int i = 0; i < 64; ++i)
		kipad[i] ^= '\x36';

	std::string kopad = key;
	for (int i = 0; i < 64; ++i)
		kopad[i] ^= '\x5c';

	kipad.append(msg);
	std::string hkipad = SHA1::from_string(kipad);
	kopad.append(hkipad);
	return SHA1::from_string(kopad);
}

static void sha256(const unsigned char* data, const size_t len, unsigned char* hash) {
	SHA256_CTX sha256;
	SHA256_Init(&sha256);
	SHA256_Update(&sha256, data, len);
	SHA256_Final(hash, &sha256);
}

std::string sha256_hex(std::string str) {
	unsigned char hash[SHA256_DIGEST_LENGTH];
	sha256((const unsigned char*)str.c_str(), str.size(), hash);
	std::stringstream ss;
	for (int i = 0; i < SHA256_DIGEST_LENGTH; i++) {
		ss << std::hex << std::setw(2) << std::setfill('0') << (int)hash[i];
	}
	return ss.str();
}

// Return base64'd SHA256 hash of input string.
std::string sha256_base64(std::string str) {
	unsigned char hash[SHA256_DIGEST_LENGTH];
	sha256((const unsigned char*)str.c_str(), str.size(), hash);
	std::string hashAsStr = std::string((char*)hash, SHA256_DIGEST_LENGTH);
	std::string sig = base64::encoder::from_string(hashAsStr);
	// base64 encoded blocks end in \n so remove last character.
	sig.resize(sig.size() - 1);
	return sig;
}

std::string hmac_sha256_hex(std::string key, std::string msg) {
	unsigned char hash[32];

	HMAC_CTX* hmac = HMAC_CTX_new();
	HMAC_Init_ex(hmac, &key[0], key.length(), EVP_sha256(), NULL);
	HMAC_Update(hmac, (unsigned char*)&msg[0], msg.length());
	unsigned int len = 32;
	HMAC_Final(hmac, hash, &len);
	HMAC_CTX_free(hmac);

	std::stringstream ss;
	ss << std::hex << std::setfill('0');
	for (int i = 0; i < len; i++) {
		ss << std::hex << std::setw(2) << (unsigned int)hash[i];
	}
	return (ss.str());
}

std::string hmac_sha256(std::string key, std::string msg) {
	unsigned char hash[32];

	HMAC_CTX* hmac = HMAC_CTX_new();
	HMAC_Init_ex(hmac, &key[0], key.length(), EVP_sha256(), NULL);
	HMAC_Update(hmac, (unsigned char*)&msg[0], msg.length());
	unsigned int len = 32;
	HMAC_Final(hmac, hash, &len);
	HMAC_CTX_free(hmac);

	std::stringstream ss;
	ss << std::setfill('0');
	for (int i = 0; i < len; i++) {
		ss << hash[i];
	}
	return (ss.str());
}

// Date and Time parameters are used for unit testing
void S3BlobStoreEndpoint::setV4AuthHeaders(std::string const& verb,
                                           std::string const& resource,
                                           HTTP::Headers& headers,
                                           std::string date,
                                           std::string datestamp) {
	if (!credentials.present()) {
		return;
	}
	Credentials creds = credentials.get();
	// std::cout << "========== Starting===========" << std::endl;
	std::string accessKey = creds.key;
	std::string secretKey = creds.secret;
	// Create a date for headers and the credential string
	std::string amzDate;
	std::string dateStamp;
	if (date.empty() || datestamp.empty()) {
		time_t ts;
		time(&ts);
		char dateBuf[20];
		// ISO 8601 format YYYYMMDD'T'HHMMSS'Z'
		strftime(dateBuf, 20, "%Y%m%dT%H%M%SZ", gmtime(&ts));
		amzDate = dateBuf;
		strftime(dateBuf, 20, "%Y%m%d", gmtime(&ts));
		dateStamp = dateBuf;
	} else {
		amzDate = date;
		dateStamp = datestamp;
	}

	// ************* TASK 1: CREATE A CANONICAL REQUEST *************
	// Create Create canonical URI--the part of the URI from domain to query string (use '/' if no path)
	std::vector<std::string> queryParameters;
	std::string canonicalURI = awsCanonicalURI(resource, queryParameters, true);

	std::string canonicalQueryString;
	if (!queryParameters.empty()) {
		std::sort(queryParameters.begin(), queryParameters.end());
		canonicalQueryString = boost::algorithm::join(queryParameters, "&");
	}

	using namespace boost::algorithm;
	// Create the canonical headers and signed headers
	ASSERT(!headers["Host"].empty());
	// Be careful. There is x-amz-content-sha256 for auth and then
	// x-amz-checksum-sha256 for object integrity check.
	headers["x-amz-content-sha256"] = "UNSIGNED-PAYLOAD";
	headers["x-amz-date"] = amzDate;
	std::vector<std::pair<std::string, std::string>> headersList;
	headersList.push_back({ "host", trim_copy(headers["Host"]) + "\n" });
	if (headers.find("Content-Type") != headers.end())
		headersList.push_back({ "content-type", trim_copy(headers["Content-Type"]) + "\n" });
	if (headers.find("Content-MD5") != headers.end())
		headersList.push_back({ "content-md5", trim_copy(headers["Content-MD5"]) + "\n" });
	for (auto h : headers) {
		if (StringRef(h.first).startsWith("x-amz"_sr))
			headersList.push_back({ to_lower_copy(h.first), trim_copy(h.second) + "\n" });
	}
	std::sort(headersList.begin(), headersList.end());
	std::string canonicalHeaders;
	std::string signedHeaders;
	for (auto& i : headersList) {
		canonicalHeaders += i.first + ":" + i.second;
		signedHeaders += i.first + ";";
	}
	signedHeaders.pop_back();
	std::string canonicalRequest = verb + "\n" + canonicalURI + "\n" + canonicalQueryString + "\n" + canonicalHeaders +
	                               "\n" + signedHeaders + "\n" + headers["x-amz-content-sha256"];

	// ************* TASK 2: CREATE THE STRING TO SIGN*************
	std::string algorithm = "AWS4-HMAC-SHA256";
	std::string credentialScope = dateStamp + "/" + region + "/s3/" + "aws4_request";
	std::string stringToSign =
	    algorithm + "\n" + amzDate + "\n" + credentialScope + "\n" + sha256_hex(canonicalRequest);

	// ************* TASK 3: CALCULATE THE SIGNATURE *************
	// Create the signing key using the function defined above.
	std::string signingKey =
	    hmac_sha256(hmac_sha256(hmac_sha256(hmac_sha256("AWS4" + secretKey, dateStamp), region), "s3"), "aws4_request");
	// Sign the string_to_sign using the signing_key
	std::string signature = hmac_sha256_hex(signingKey, stringToSign);
	// ************* TASK 4: ADD SIGNING INFORMATION TO THE Header *************
	std::string authorizationHeader = algorithm + " " + "Credential=" + accessKey + "/" + credentialScope + ", " +
	                                  "SignedHeaders=" + signedHeaders + ", " + "Signature=" + signature;
	headers["Authorization"] = authorizationHeader;
}

void S3BlobStoreEndpoint::setServerSideEncryptionHeader(HTTP::Headers& headers) const {
	// The URL's sse parameter wins over the knob, so any backup can turn the header off with sse=none.
	const std::string& type =
	    serverSideEncryption.present() ? serverSideEncryption.get() : CLIENT_KNOBS->BLOBSTORE_ENCRYPTION_TYPE;
	if (!type.empty() && type != "none") {
		headers["x-amz-server-side-encryption"] = type;
	}
}

void S3BlobStoreEndpoint::setAuthHeaders(std::string const& verb, std::string const& resource, HTTP::Headers& headers) {
	if (!credentials.present()) {
		return;
	}
	Credentials creds = credentials.get();

	std::string& date = headers["Date"];

	char dateBuf[64];
	time_t ts;
	time(&ts);
	strftime(dateBuf, 64, "%a, %d %b %Y %H:%M:%S GMT", gmtime(&ts));
	date = dateBuf;

	std::string msg;
	msg.append(verb);
	msg.append("\n");
	auto contentMD5 = headers.find("Content-MD5");
	if (contentMD5 != headers.end())
		msg.append(contentMD5->second);
	msg.append("\n");
	auto contentType = headers.find("Content-Type");
	if (contentType != headers.end())
		msg.append(contentType->second);
	msg.append("\n");
	msg.append(date);
	msg.append("\n");
	for (auto h : headers) {
		StringRef name = h.first;
		if (name.startsWith("x-amz"_sr) || name.startsWith("x-icloud"_sr)) {
			msg.append(h.first);
			msg.append(":");
			msg.append(h.second);
			msg.append("\n");
		}
	}

	msg.append(resource);
	if (verb == "GET") {
		size_t q = resource.find_last_of('?');
		if (q != resource.npos)
			msg.resize(msg.size() - (resource.size() - q));
	}

	std::string sig = base64::encoder::from_string(hmac_sha1(creds, msg));
	// base64 encoded blocks end in \n so remove it.
	sig.resize(sig.size() - 1);
	std::string auth = "AWS ";
	auth.append(creds.key);
	auth.append(":");
	auth.append(sig);
	headers["Authorization"] = auth;
}

ACTOR Future<std::string> readEntireFile_impl(Reference<S3BlobStoreEndpoint> bstore,
                                              std::string bucket,
                                              std::string object) {
	wait(bstore->requestRateRead->getAllowance(1));

	state std::string resource = bstore->constructResourcePath(bucket, object);
	state HTTP::Headers headers;
	// Set this header on the GET for it to volunteer saved checksum in the response headers.
	// See https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html#API_GetObject_RequestSyntax
	headers["x-amz-checksum-mode"] = "ENABLED";
	Reference<HTTP::IncomingResponse> r = wait(bstore->doRequest("GET", resource, headers, nullptr, 0, { 200, 404 }));
	if (r->code == 404)
		throw file_not_found();
	if (bstore->knobs.enable_object_integrity_check) {
		// Verify the content. We set 'x-amz-checksum-mode' on the GET request above so
		// the server will return the sha256 checksum we set when we uploaded the object in the
		// GET response headers. See
		// https://stackoverflow.com/questions/36540234/what-is-the-difference-getcontentmd5-and-getetag-of-aws-s3-putobjectresult
		std::string checksumSHA256 = r->data.headers["x-amz-checksum-sha256"];
		if (checksumSHA256.empty()) {
			// This is what is thrown elsewhere when no expected etag.
			throw http_bad_response();
		}
		// Calculate the sha256 checksum of the content and compare it to the checksum returned by the server.
		std::string contentSHA256 = sha256_base64(r->data.content);
		if (checksumSHA256 != contentSHA256) {
			throw checksum_failed();
		}
	}
	return r->data.content;
}

Future<std::string> S3BlobStoreEndpoint::readEntireFile(std::string const& bucket, std::string const& object) {
	return readEntireFile_impl(Reference<S3BlobStoreEndpoint>::addRef(this), bucket, object);
}

ACTOR Future<Void> writeEntireFileFromBuffer_impl(Reference<S3BlobStoreEndpoint> bstore,
                                                  std::string bucket,
                                                  std::string object,
                                                  UnsentPacketQueue* pContent,
                                                  int contentLen,
                                                  std::string contentHash) {
	if (contentLen > bstore->knobs.multipart_max_part_size)
		throw file_too_large();

	wait(bstore->requestRateWrite->getAllowance(1));
	wait(bstore->concurrentUploads.take());
	state FlowLock::Releaser uploadReleaser(bstore->concurrentUploads, 1);

	state std::string resource = bstore->constructResourcePath(bucket, object);
	state HTTP::Headers headers;
	// contentHash is calculated by the caller. It is md5 or sha256 dependent on
	// enable_object_integrity_check setting. If the hash (md5 or sha256) we
	// volunteer doesn't match that calculated serverside, the upload fails with:
	// InvalidDigest</Code><Message>The Content-MD5 you specified was invalid.</Message>
	if (bstore->knobs.enable_object_integrity_check) {
		headers["x-amz-checksum-sha256"] = contentHash;
		headers["x-amz-checksum-algorithm"] = "SHA256";
	} else {
		headers["Content-MD5"] = contentHash;
	}
	bstore->setServerSideEncryptionHeader(headers);
	Reference<HTTP::IncomingResponse> r =
	    wait(bstore->doRequest("PUT", resource, headers, pContent, contentLen, { 200 }));
	return Void();
}

ACTOR Future<Void> writeEntireFile_impl(Reference<S3BlobStoreEndpoint> bstore,
                                        std::string bucket,
                                        std::string object,
                                        std::string content) {
	state UnsentPacketQueue packets;
	if (content.size() > bstore->knobs.multipart_max_part_size)
		throw file_too_large();

	PacketWriter pw(packets.getWriteBuffer(content.size()), nullptr, Unversioned());
	pw.serializeBytes(content);

	// Yield because we may have just had to copy several MB's into packet buffer chain and next we have to calculate an
	// MD5 sum of it.
	// TODO:  If this actor is used to send large files then combine the summing and packetization into a loop with a
	// yield() every 20k or so.
	wait(yield());

	// If enable_object_integrity_check is true, calculate the sha256 sum of the content.
	// Otherwise, do md5. Save the calculated hash to contentHash. Whichever, when we
	// upload to the server, it will check the hash -- md5 or sha256 -- and if a mismatch,
	// the upload will fail. The difference is that sha256 is a better hash than md5 and
	// when enable_object_integrity_check is set, we will verify the sha256 hash of the
	// content when we download it too; we do not do this latter when
	// enable_object_integrity_check is false (the etag returned in the GET response is an
	// md5 most of the time but NOT always so it can't be relied upon. See
	// https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html
	std::string contentHash;
	if (CLIENT_KNOBS->BLOBSTORE_ENABLE_OBJECT_INTEGRITY_CHECK) {
		// If the content is small enough to fit in a single packet then we can calculate the sha256 sum now.
		contentHash = sha256_base64(content);
	} else {
		MD5_CTX sum;
		::MD5_Init(&sum);
		::MD5_Update(&sum, content.data(), content.size());
		std::string sumBytes;
		sumBytes.resize(16);
		::MD5_Final((unsigned char*)sumBytes.data(), &sum);
		contentHash = base64::encoder::from_string(sumBytes);
		contentHash.resize(contentHash.size() - 1);
	}

	wait(writeEntireFileFromBuffer_impl(bstore, bucket, object, &packets, content.size(), contentHash));
	return Void();
}

Future<Void> S3BlobStoreEndpoint::writeEntireFile(std::string const& bucket,
                                                  std::string const& object,
                                                  std::string const& content) {
	return writeEntireFile_impl(Reference<S3BlobStoreEndpoint>::addRef(this), bucket, object, content);
}

Future<Void> S3BlobStoreEndpoint::writeEntireFileFromBuffer(std::string const& bucket,
                                                            std::string const& object,
                                                            UnsentPacketQueue* pContent,
                                                            int contentLen,
                                                            std::string const& contentHash) {
	return writeEntireFileFromBuffer_impl(
	    Reference<S3BlobStoreEndpoint>::addRef(this), bucket, object, pContent, contentLen, contentHash);
}

ACTOR Future<int> readObject_impl(Reference<S3BlobStoreEndpoint> bstore,
                                  std::string bucket,
                                  std::string object,
                                  void* data,
                                  int length,
                                  int64_t offset) {
	try {
		if (length <= 0) {
			TraceEvent(SevWarn, "S3BlobStoreReadObjectEmptyRead").detail("Length", length);
			return 0;
		}

		// Log rate limiter state
		wait(bstore->requestRateRead->getAllowance(1));

		state std::string resource = bstore->constructResourcePath(bucket, object);
		state HTTP::Headers headers;
		headers["Range"] = format("bytes=%lld-%lld", offset, offset + length - 1);

		// Attempt the request
		state Reference<HTTP::IncomingResponse> r;
		Reference<HTTP::IncomingResponse> _r =
		    wait(bstore->doRequest("GET", resource, headers, nullptr, 0, { 200, 206, 404 }));
		r = _r;

		if (r->code == 404) {
			throw file_not_found();
		}

		// Verify response has content
		if (r->data.contentLen != r->data.content.size()) {
			TraceEvent(SevWarn, "S3BlobStoreReadObjectContentLengthMismatch")
			    .detail("Expected", r->data.contentLen)
			    .detail("Actual", r->data.content.size());
			throw io_error();
		}

		try {
			// Copy the output bytes, server could have sent more or less bytes than requested so copy at most length
			// bytes
			memcpy(data, r->data.content.data(), std::min<int64_t>(r->data.contentLen, length));
			return r->data.contentLen;
		} catch (Error& e) {
			TraceEvent(SevWarn, "S3BlobStoreReadObjectMemcpyError").detail("Error", e.what());
			throw io_error();
		}
	} catch (Error& e) {
		TraceEvent(SevWarn, "S3BlobStoreEndpoint_ReadError")
		    .error(e)
		    .detail("Bucket", bucket)
		    .detail("Object", object)
		    .detail("Length", length)
		    .detail("Offset", offset);
		throw;
	}
}

Future<int> S3BlobStoreEndpoint::readObject(std::string const& bucket,
                                            std::string const& object,
                                            void* data,
                                            int length,
                                            int64_t offset) {
	return readObject_impl(Reference<S3BlobStoreEndpoint>::addRef(this), bucket, object, data, length, offset);
}

ACTOR static Future<std::string> beginMultiPartUpload_impl(Reference<S3BlobStoreEndpoint> bstore,
                                                           std::string bucket,
                                                           std::string object) {
	wait(bstore->requestRateWrite->getAllowance(1));

	state std::string resource = bstore->constructResourcePath(bucket, object);
	resource += "?uploads";
	state HTTP::Headers headers;
	state std::string token =
	    (g_network->isSimulated() ? debugRandom() : nondeterministicRandom())->randomUniqueID().toString();
	headers[multipartUploadTokenHeader] = token;
	bstore->setServerSideEncryptionHeader(headers);
	Reference<HTTP::IncomingResponse> r = wait(bstore->doRequest("POST", resource, headers, nullptr, 0, { 200 }));

	try {
		xml_document<> doc;
		// Copy content because rapidxml will modify it during parse
		std::string content = r->data.content;

		doc.parse<0>((char*)content.c_str());

		// There should be exactly one node
		xml_node<>* result = doc.first_node();
		if (result != nullptr && strcmp(result->name(), "InitiateMultipartUploadResult") == 0) {
			xml_node<>* id = result->first_node("UploadId");
			if (id != nullptr) {
				bstore->rememberMultipartUploadToken(id->value(), token);
				return id->value();
			}
		}
	} catch (...) {
	}
	throw http_bad_response();
}

Future<std::string> S3BlobStoreEndpoint::beginMultiPartUpload(std::string const& bucket, std::string const& object) {
	return beginMultiPartUpload_impl(Reference<S3BlobStoreEndpoint>::addRef(this), bucket, object);
}

ACTOR Future<std::string> uploadPart_impl(Reference<S3BlobStoreEndpoint> bstore,
                                          std::string bucket,
                                          std::string object,
                                          std::string uploadID,
                                          unsigned int partNumber,
                                          UnsentPacketQueue* pContent,
                                          int contentLen,
                                          std::string contentMD5) {
	wait(bstore->requestRateWrite->getAllowance(1));
	wait(bstore->concurrentUploads.take());
	state FlowLock::Releaser uploadReleaser(bstore->concurrentUploads, 1);

	state std::string resource = bstore->constructResourcePath(bucket, object);
	resource += format("?partNumber=%d&uploadId=%s", partNumber, uploadID.c_str());
	state HTTP::Headers headers;
	// Send MD5 sum for content so blobstore can verify it
	headers["Content-MD5"] = contentMD5;
	state Reference<HTTP::IncomingResponse> r =
	    wait(bstore->doRequest("PUT", resource, headers, pContent, contentLen, { 200 }));
	// TODO:  In the event that the client times out just before the request completes (so the client is unaware) then
	// the next retry will see error 400.  That could be detected and handled gracefully by retrieving the etag for the
	// successful request.

	// For uploads, Blobstore returns an MD5 sum of uploaded content so check it.
	if (!HTTP::verifyMD5(&r->data, false, contentMD5))
		throw checksum_failed();

	// No etag -> bad response.
	std::string etag = r->data.headers["ETag"];
	if (etag.empty())
		throw http_bad_response();

	return etag;
}

Future<std::string> S3BlobStoreEndpoint::uploadPart(std::string const& bucket,
                                                    std::string const& object,
                                                    std::string const& uploadID,
                                                    unsigned int partNumber,
                                                    UnsentPacketQueue* pContent,
                                                    int contentLen,
                                                    std::string const& contentMD5) {
	return uploadPart_impl(Reference<S3BlobStoreEndpoint>::addRef(this),
	                       bucket,
	                       object,
	                       uploadID,
	                       partNumber,
	                       pContent,
	                       contentLen,
	                       contentMD5);
}

enum class MultipartCompletionStatus { Success, NoSuchUpload, Failure };

static MultipartCompletionStatus parseMultipartCompletionResponse(int code, std::string const& body) {
	if (code == 404) {
		return parseErrorCodeFromS3(body) == "NoSuchUpload" ? MultipartCompletionStatus::NoSuchUpload
		                                                    : MultipartCompletionStatus::Failure;
	}
	if (code != 200) {
		return MultipartCompletionStatus::Failure;
	}

	try {
		std::string content = body; // rapidxml modifies its input
		xml_document<> doc;
		doc.parse<0>(content.data());
		xml_node<>* result = doc.first_node();
		if (result != nullptr && strcmp(result->name(), "CompleteMultipartUploadResult") == 0 &&
		    result->first_node("ETag") != nullptr && result->first_node("ETag")->value_size() > 0) {
			return MultipartCompletionStatus::Success;
		}
	} catch (const rapidxml::parse_error&) {
	}
	return parseErrorCodeFromS3(body) == "NoSuchUpload" ? MultipartCompletionStatus::NoSuchUpload
	                                                    : MultipartCompletionStatus::Failure;
}

static bool multipartObjectMatches(HTTP::IncomingResponse const& response,
                                   std::string const& token,
                                   int64_t totalSize) {
	if (response.code != 200) {
		return false;
	}
	auto it = response.data.headers.find(multipartUploadTokenHeader);
	return it != response.data.headers.end() && it->second == token &&
	       (totalSize <= 0 || response.data.contentLen == totalSize);
}

ACTOR static Future<bool> completedMultipartObjectMatches(Reference<S3BlobStoreEndpoint> bstore,
                                                          std::string bucket,
                                                          std::string object,
                                                          std::string token,
                                                          int64_t totalSize) {
	wait(bstore->requestRateRead->getAllowance(1));
	state HTTP::Headers headers;
	state std::string resource = bstore->constructResourcePath(bucket, object);
	Reference<HTTP::IncomingResponse> r = wait(bstore->doRequest("HEAD", resource, headers, nullptr, 0, { 200, 404 }));
	return multipartObjectMatches(*r, token, totalSize);
}

ACTOR Future<Void> finishMultiPartUpload_impl(Reference<S3BlobStoreEndpoint> bstore,
                                              std::string bucket,
                                              std::string object,
                                              std::string uploadID,
                                              S3BlobStoreEndpoint::MultiPartSetT parts,
                                              int64_t totalSize) {
	state UnsentPacketQueue part_list; // NonCopyable state var so must be declared at top of actor
	wait(bstore->requestRateWrite->getAllowance(1));

	std::string manifest = "<CompleteMultipartUpload>";
	for (auto& p : parts)
		manifest += format("<Part><PartNumber>%d</PartNumber><ETag>%s</ETag></Part>\n", p.first, p.second.c_str());
	manifest += "</CompleteMultipartUpload>";

	state std::string resource = bstore->constructResourcePath(bucket, object);
	resource += format("?uploadId=%s", uploadID.c_str());
	state HTTP::Headers headers;
	PacketWriter pw(part_list.getWriteBuffer(manifest.size()), nullptr, Unversioned());
	pw.serializeBytes(manifest);
	state Optional<std::string> token = bstore->multipartUploadToken(uploadID);
	state Optional<Error> completionError;
	state MultipartCompletionStatus status = MultipartCompletionStatus::Failure;
	state Reference<HTTP::IncomingResponse> r;
	try {
		wait(store(r, bstore->doRequest("POST", resource, headers, &part_list, manifest.size(), { 200, 404 })));
		status = parseMultipartCompletionResponse(r->code, r->data.content);
		if (r->code == 200 && status != MultipartCompletionStatus::Success) {
			// S3 returns 200 as soon as it begins processing CompleteMultipartUpload rather than when it
			// succeeds, and reports the real outcome in the body.
			TraceEvent("S3MultipartCompletionFalseSuccess")
			    .setMaxEventLength(12000)
			    .detail("Bucket", bucket)
			    .detail("Object", object)
			    .detail("UploadID", uploadID)
			    .detail("ResponseCode", r->code)
			    .detail("S3ErrorCode", parseErrorCodeFromS3(r->data.content))
			    .setMaxFieldLength(10000)
			    .detail("HttpResponseContent", r->data.content);
		}
	} catch (Error& e) {
		if (e.code() == error_code_actor_cancelled || e.code() == error_code_broken_promise) {
			throw;
		}
		completionError = e;
	}

	if (status == MultipartCompletionStatus::Success) {
		bstore->forgetMultipartUploadToken(uploadID);
		return Void();
	}

	if (token.present() && (status == MultipartCompletionStatus::NoSuchUpload || completionError.present())) {
		try {
			bool matches = wait(completedMultipartObjectMatches(bstore, bucket, object, token.get(), totalSize));
			if (matches) {
				bstore->forgetMultipartUploadToken(uploadID);
				TraceEvent("S3MultipartCompletionReconciled")
				    .detail("Bucket", bucket)
				    .detail("Object", object)
				    .detail("UploadID", uploadID)
				    .detail("ResponseCode", r.isValid() ? r->code : 0)
				    .detail("S3ErrorCode", r.isValid() ? parseErrorCodeFromS3(r->data.content) : "")
				    .detail("MultipartCompletionStatus", status)
				    .detail("CompletionError", completionError.present() ? completionError.get().name() : "");
				return Void();
			}
		} catch (Error& e) {
			if (e.code() == error_code_actor_cancelled || e.code() == error_code_broken_promise) {
				throw;
			}
			// A failed HEAD cannot establish that the object belongs to this upload.
		}
	}

	if (completionError.present()) {
		throw completionError.get();
	}
	throw http_request_failed();
}

Future<Void> S3BlobStoreEndpoint::finishMultiPartUpload(std::string const& bucket,
                                                        std::string const& object,
                                                        std::string const& uploadID,
                                                        MultiPartSetT const& parts,
                                                        int64_t totalSize) {
	return finishMultiPartUpload_impl(
	    Reference<S3BlobStoreEndpoint>::addRef(this), bucket, object, uploadID, parts, totalSize);
}

ACTOR Future<Void> abortMultiPartUpload_impl(Reference<S3BlobStoreEndpoint> bstore,
                                             std::string bucket,
                                             std::string object,
                                             std::string uploadID) {
	bstore->forgetMultipartUploadToken(uploadID);
	wait(bstore->requestRateWrite->getAllowance(1));

	std::string resource = bstore->constructResourcePath(bucket, object);
	resource += format("?uploadId=%s", uploadID.c_str());

	HTTP::Headers headers;
	Reference<HTTP::IncomingResponse> r =
	    wait(bstore->doRequest("DELETE", resource, headers, nullptr, 0, { 200, 204 }));
	return Void();
}

Future<Void> S3BlobStoreEndpoint::abortMultiPartUpload(std::string const& bucket,
                                                       std::string const& object,
                                                       std::string const& uploadID) {
	return abortMultiPartUpload_impl(Reference<S3BlobStoreEndpoint>::addRef(this), bucket, object, uploadID);
}

// Forward declarations
ACTOR Future<std::map<std::string, std::string>> getObjectTags_impl(Reference<S3BlobStoreEndpoint> bstore,
                                                                    std::string bucket,
                                                                    std::string object);

ACTOR Future<Void> putObjectTags_impl(Reference<S3BlobStoreEndpoint> bstore,
                                      std::string bucket,
                                      std::string object,
                                      std::map<std::string, std::string> tags) {
	state UnsentPacketQueue packets;
	wait(bstore->requestRateWrite->getAllowance(1));
	state std::string resource = bstore->constructResourcePath(bucket, object);
	resource += "?tagging";
	state int maxRetries = 5;
	state int retryCount = 0;
	state double backoff = 1.0;
	state double maxBackoff = 8.0;

	loop {
		try {
			std::string manifest = "<Tagging xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><TagSet>";
			for (auto itr = tags.begin(); itr != tags.end(); ++itr) {
				manifest += "<Tag><Key>" + itr->first + "</Key><Value>" + itr->second + "</Value></Tag>";
			}
			manifest += "</TagSet></Tagging>";

			PacketWriter pw(packets.getWriteBuffer(manifest.size()), nullptr, Unversioned());
			pw.serializeBytes(manifest);

			HTTP::Headers headers;
			headers["Content-Type"] = "application/xml";
			headers["Content-Length"] = format("%d", manifest.size());

			Reference<HTTP::IncomingResponse> r =
			    wait(bstore->doRequest("PUT", resource, headers, &packets, manifest.size(), { 200 }));

			// Verify tags were written correctly
			std::map<std::string, std::string> verifyTags = wait(getObjectTags_impl(bstore, bucket, object));
			if (verifyTags == tags) {
				return Void();
			}

			if (++retryCount >= maxRetries) {
				TraceEvent(SevWarn, "S3BlobStorePutTagsMaxRetriesExceeded")
				    .detail("Bucket", bucket)
				    .detail("Object", object);
				throw operation_failed();
			}

			// Implement exponential backoff with jitter
			wait(delay(backoff * (0.9 + 0.2 * deterministicRandom()->random01())));
			backoff = std::min(backoff * 2, maxBackoff);

		} catch (Error& e) {
			if (e.code() == error_code_actor_cancelled) {
				throw;
			}

			TraceEvent(SevWarn, "S3BlobStorePutTagsError")
			    .error(e)
			    .detail("Bucket", bucket)
			    .detail("Object", object)
			    .detail("RetryCount", retryCount);

			if (++retryCount >= maxRetries) {
				throw;
			}

			// Implement exponential backoff with jitter for errors
			wait(delay(backoff * (0.9 + 0.2 * deterministicRandom()->random01())));
			backoff = std::min(backoff * 2, maxBackoff);
		}
	}
}

Future<Void> S3BlobStoreEndpoint::putObjectTags(std::string const& bucket,
                                                std::string const& object,
                                                std::map<std::string, std::string> const& tags) {
	return putObjectTags_impl(Reference<S3BlobStoreEndpoint>::addRef(this), bucket, object, tags);
}

ACTOR Future<std::map<std::string, std::string>> getObjectTags_impl(Reference<S3BlobStoreEndpoint> bstore,
                                                                    std::string bucket,
                                                                    std::string object) {
	wait(bstore->requestRateRead->getAllowance(1));

	state std::string resource = bstore->constructResourcePath(bucket, object);
	resource += "?tagging";
	state HTTP::Headers headers;

	Reference<HTTP::IncomingResponse> r = wait(bstore->doRequest("GET", resource, headers, nullptr, 0, { 200 }));

	rapidxml::xml_document<> doc;
	doc.parse<rapidxml::parse_default>((char*)r->data.content.c_str());

	std::map<std::string, std::string> tags;

	// Find the Tagging node (with or without namespace)
	rapidxml::xml_node<>* tagging = doc.first_node();
	while (tagging && strcmp(tagging->name(), "Tagging") != 0) {
		tagging = tagging->next_sibling();
	}

	if (tagging) {
		// Find TagSet node
		rapidxml::xml_node<>* tagSet = tagging->first_node();
		while (tagSet && strcmp(tagSet->name(), "TagSet") != 0) {
			tagSet = tagSet->next_sibling();
		}

		if (tagSet) {
			// Iterate through Tag nodes
			for (rapidxml::xml_node<>* tag = tagSet->first_node(); tag; tag = tag->next_sibling()) {
				if (strcmp(tag->name(), "Tag") == 0) {
					std::string key, value;
					// Find Key and Value nodes
					for (rapidxml::xml_node<>* node = tag->first_node(); node; node = node->next_sibling()) {
						if (strcmp(node->name(), "Key") == 0) {
							key = node->value();
						} else if (strcmp(node->name(), "Value") == 0) {
							value = node->value();
						}
					}
					if (!key.empty()) {
						tags[key] = value;
					}
				}
			}
		}
	}

	return tags;
}

Future<std::map<std::string, std::string>> S3BlobStoreEndpoint::getObjectTags(std::string const& bucket,
                                                                              std::string const& object) {
	return getObjectTags_impl(Reference<S3BlobStoreEndpoint>::addRef(this), bucket, object);
}

TEST_CASE("/backup/s3/cancelledCredentialFileRead") {
	state std::string path = joinPath(params.getDataDir(), format("blob_credentials_%llx.json", timer_int()));
	state std::string json = "{\"accounts\":{\"key@host\":{\"secret\":\"secret\"}}}";
	state std::string untouched(json.size(), 'Z');
	state std::vector<Standalone<StringRef>> probes;
	state int i = 0;
	state Future<Optional<json_spirit::mObject>> read;
	writeFile(path, json);
	for (; i < 100; ++i) {
		read = tryReadJSONFile(path);
		wait(success(read) || delay(deterministicRandom()->random01() * 0.02));
		if (read.isReady()) {
			ASSERT(read.get().present());
			continue;
		}
		read.cancel();
		ASSERT(read.isError() && read.getError().code() == error_code_actor_cancelled);
		// Use the same arena allocation as the read buffer to catch a late write if its storage is reused
		probes.emplace_back(StringRef(untouched));
		wait(delay(0.5));
		ASSERT(probes.back() == StringRef(untouched));
	}
	wait(IAsyncFileSystem::filesystem()->deleteFile(path, false));
	return Void();
}

TEST_CASE("/backup/s3/v4headers") {
	S3BlobStoreEndpoint::Credentials creds{ "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "" };
	// GET without query parameters
	{
		S3BlobStoreEndpoint s3("s3.amazonaws.com", "443", "amazonaws", "proxy", "port", creds);
		std::string verb("GET");
		std::string resource("/test.txt");
		HTTP::Headers headers;
		headers["Host"] = "s3.amazonaws.com";
		s3.setV4AuthHeaders(verb, resource, headers, "20130524T000000Z", "20130524");
		ASSERT(headers["Authorization"] ==
		       "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/amazonaws/s3/aws4_request, "
		       "SignedHeaders=host;x-amz-content-sha256;x-amz-date, "
		       "Signature=c6037f4b174f2019d02d7085a611cef8adfe1efe583e220954dc85d59cd31ba3");
		ASSERT(headers["x-amz-date"] == "20130524T000000Z");
	}

	// GET with query parameters
	{
		S3BlobStoreEndpoint s3("s3.amazonaws.com", "443", "amazonaws", "proxy", "port", creds);
		std::string verb("GET");
		std::string resource("/test/examplebucket?Action=DescribeRegions&Version=2013-10-15");
		HTTP::Headers headers;
		headers["Host"] = "s3.amazonaws.com";
		s3.setV4AuthHeaders(verb, resource, headers, "20130524T000000Z", "20130524");
		ASSERT(headers["Authorization"] ==
		       "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/amazonaws/s3/aws4_request, "
		       "SignedHeaders=host;x-amz-content-sha256;x-amz-date, "
		       "Signature=426f04e71e191fbc30096c306fe1b11ce8f026a7be374541862bbee320cce71c");
		ASSERT(headers["x-amz-date"] == "20130524T000000Z");
	}

	// POST
	{
		S3BlobStoreEndpoint s3("s3.us-west-2.amazonaws.com", "443", "us-west-2", "proxy", "port", creds);
		std::string verb("POST");
		std::string resource("/simple.json");
		HTTP::Headers headers;
		headers["Host"] = "s3.us-west-2.amazonaws.com";
		headers["Content-Type"] = "Application/x-amz-json-1.0";
		s3.setV4AuthHeaders(verb, resource, headers, "20130524T000000Z", "20130524");
		ASSERT(headers["Authorization"] ==
		       "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-west-2/s3/aws4_request, "
		       "SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date, "
		       "Signature=cf095e36bed9cd3139c2e8b3e20c296a79d8540987711bf3a0d816b19ae00314");
		ASSERT(headers["x-amz-date"] == "20130524T000000Z");
		ASSERT(headers["Host"] == "s3.us-west-2.amazonaws.com");
		ASSERT(headers["Content-Type"] == "Application/x-amz-json-1.0");
	}

	return Void();
}

TEST_CASE("/backup/s3/guess_region") {
	std::string url = "blobstore://s3.us-west-2.amazonaws.com/resource_name?bucket=bucket_name&sa=1";

	std::string resource;
	std::string error;
	S3BlobStoreEndpoint::ParametersT parameters;
	Reference<S3BlobStoreEndpoint> s3 = S3BlobStoreEndpoint::fromString(url, {}, &resource, &error, &parameters);
	ASSERT(s3->getRegion() == "us-west-2");

	url = "blobstore://s3.us-west-2.amazonaws.com/resource_name?bucket=bucket_name&sc=922337203685477580700";
	try {
		s3 = S3BlobStoreEndpoint::fromString(url, {}, &resource, &error, &parameters);
		ASSERT(false); // not reached
	} catch (Error& e) {
		// conversion of 922337203685477580700 to long int will overflow
		ASSERT_EQ(e.code(), error_code_backup_invalid_url);
	}
	return Void();
}

TEST_CASE("/backup/s3/parseErrorCodeFromS3") {
	// Valid S3 error XML — should extract the error code
	{
		std::string xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
		                  "<Error><Code>AccessDenied</Code>"
		                  "<Message>Access Denied</Message></Error>";
		ASSERT(parseErrorCodeFromS3(xml) == "AccessDenied");
	}

	// InvalidToken error
	{
		std::string xml = "<Error><Code>InvalidToken</Code>"
		                  "<Message>The provided token is malformed or otherwise invalid.</Message></Error>";
		ASSERT(parseErrorCodeFromS3(xml) == "InvalidToken");
	}

	// ExpiredToken error
	{
		std::string xml = "<Error><Code>ExpiredToken</Code><Message>Token expired</Message></Error>";
		ASSERT(parseErrorCodeFromS3(xml) == "ExpiredToken");
	}

	// Missing <Code> node — should return ""
	{
		std::string xml = "<Error><Message>Something went wrong</Message></Error>";
		ASSERT(parseErrorCodeFromS3(xml) == "");
	}

	// No <Error> root — should return ""
	{
		std::string xml = "<ListBucketResult><Name>bucket</Name></ListBucketResult>";
		ASSERT(parseErrorCodeFromS3(xml) == "");
	}

	// Empty response — should return ""
	{
		ASSERT(parseErrorCodeFromS3("") == "");
	}

	// HTML error page from load balancer (502/503) — should return "", not throw
	{
		std::string html = "<html><body><h1>502 Bad Gateway</h1></body></html>";
		ASSERT(parseErrorCodeFromS3(html) == "");
	}

	// Completely invalid / garbage — should return "", not throw
	{
		ASSERT(parseErrorCodeFromS3("not xml at all {{{") == "");
	}

	// Partial XML — should return "", not throw
	{
		ASSERT(parseErrorCodeFromS3("<Error><Code>Incomple") == "");
	}

	// Plain text error — should return "", not throw
	{
		ASSERT(parseErrorCodeFromS3("Internal Server Error") == "");
	}

	return Void();
}

TEST_CASE("/backup/s3/multipartCompletionResponse") {
	const std::string success = "<CompleteMultipartUploadResult><ETag>\"etag\"</ETag>"
	                            "</CompleteMultipartUploadResult>";
	const std::string noSuchUpload = "<Error><Code>NoSuchUpload</Code></Error>";
	const std::string invalidPart = "<Error><Code>InvalidPart</Code></Error>";
	const std::string internalError = "<Error><Code>InternalError</Code></Error>";

	ASSERT(parseMultipartCompletionResponse(200, success) == MultipartCompletionStatus::Success);
	ASSERT(parseMultipartCompletionResponse(200, noSuchUpload) == MultipartCompletionStatus::NoSuchUpload);
	ASSERT(parseMultipartCompletionResponse(200, invalidPart) == MultipartCompletionStatus::Failure);
	ASSERT(parseMultipartCompletionResponse(200, internalError) == MultipartCompletionStatus::Failure);
	ASSERT(parseMultipartCompletionResponse(404, noSuchUpload) == MultipartCompletionStatus::NoSuchUpload);
	ASSERT(parseMultipartCompletionResponse(404, invalidPart) == MultipartCompletionStatus::Failure);
	ASSERT(parseMultipartCompletionResponse(200, "<CompleteMultipartUploadResult/>") ==
	       MultipartCompletionStatus::Failure);
	ASSERT(parseMultipartCompletionResponse(200,
	                                        "<CompleteMultipartUploadResult><ETag/></CompleteMultipartUploadResult>") ==
	       MultipartCompletionStatus::Failure);
	ASSERT(parseMultipartCompletionResponse(200, "<CompleteMultipartUploadResult") ==
	       MultipartCompletionStatus::Failure);
	return Void();
}

TEST_CASE("/backup/s3/multipartCompletionIdentity") {
	HTTP::IncomingResponse response;
	response.code = 404;
	response.data.contentLen = 10;
	response.data.headers[multipartUploadTokenHeader] = "our-upload";
	ASSERT(!multipartObjectMatches(response, "our-upload", 10));

	response.code = 200;
	ASSERT(multipartObjectMatches(response, "our-upload", 10));
	ASSERT(!multipartObjectMatches(response, "other-upload", 10));
	ASSERT(!multipartObjectMatches(response, "our-upload", 11));
	response.data.headers.erase(multipartUploadTokenHeader);
	ASSERT(!multipartObjectMatches(response, "our-upload", 10));
	return Void();
}

// passedProxy stands in for the proxy given to openContainer, such as the agent's --proxy.
static Reference<S3BlobStoreEndpoint> openTestEndpoint(const std::string& extraParams,
                                                       Optional<std::string> passedProxy = {}) {
	std::string resource;
	std::string error;
	S3BlobStoreEndpoint::ParametersT parameters;
	return S3BlobStoreEndpoint::fromString(
	    "blobstore://127.0.0.1:9000/resource_name?bucket=bucket_name&region=test_region" + extraParams,
	    passedProxy,
	    &resource,
	    &error,
	    &parameters);
}

TEST_CASE("/backup/s3/roundRobinConnect/defaultsOff") {
	Reference<S3BlobStoreEndpoint> s3 = openTestEndpoint("");
	ASSERT_EQ(s3->knobs.round_robin_connect, 0);
	// A default value is not written back into the resource URL.
	ASSERT(s3->knobs.getURLParameters().find("rrc") == std::string::npos);
	return Void();
}

TEST_CASE("/backup/s3/roundRobinConnect/urlParameter") {
	Reference<S3BlobStoreEndpoint> s3 = openTestEndpoint("&rrc=1");
	ASSERT_EQ(s3->knobs.round_robin_connect, 1);
	ASSERT(s3->knobs.getURLParameters().find("rrc=1") != std::string::npos);

	// The long name is accepted too, and the setting survives a round trip through the resource URL.
	s3 = openTestEndpoint("&round_robin_connect=1");
	ASSERT_EQ(s3->knobs.round_robin_connect, 1);
	std::string url = s3->getResourceURL("resource_name", "bucket=bucket_name");
	ASSERT(url.find("rrc=1") != std::string::npos);
	return Void();
}

// Consecutive picks visit every address once per round and then repeat the same sequence.
TEST_CASE("/backup/s3/roundRobinConnect/cyclesThroughAllAddresses") {
	std::vector<NetworkAddress> resolved;
	for (int i = 1; i <= 3; ++i) {
		resolved.push_back(NetworkAddress::parse("10.0.0." + std::to_string(i) + ":443"));
	}
	const std::string host = "cycles.test.invalid";

	std::vector<NetworkAddress> firstRound;
	firstRound.reserve(resolved.size());
	for (size_t i = 0; i < resolved.size(); ++i) {
		firstRound.push_back(pickRoundRobinAddress(host, "443", resolved));
	}
	// Each address was chosen exactly once, whatever the random starting offset was.
	std::vector<NetworkAddress> sorted = firstRound;
	std::sort(sorted.begin(), sorted.end());
	ASSERT(sorted == resolved);

	for (int round = 0; round < 3; ++round) {
		for (size_t i = 0; i < resolved.size(); ++i) {
			ASSERT(pickRoundRobinAddress(host, "443", resolved) == firstRound[i]);
		}
	}
	return Void();
}

// The resolver may return the records in any order. The rotation must not depend on it.
TEST_CASE("/backup/s3/roundRobinConnect/independentOfResolutionOrder") {
	std::vector<NetworkAddress> resolved;
	for (int i = 1; i <= 4; ++i) {
		resolved.push_back(NetworkAddress::parse("10.0.1." + std::to_string(i) + ":443"));
	}
	const std::string host = "order.test.invalid";

	std::vector<NetworkAddress> expected;
	expected.reserve(resolved.size());
	for (size_t i = 0; i < resolved.size(); ++i) {
		expected.push_back(pickRoundRobinAddress(host, "443", resolved));
	}
	for (int round = 0; round < 10; ++round) {
		std::vector<NetworkAddress> shuffled = resolved;
		deterministicRandom()->randomShuffle(shuffled);
		for (size_t i = 0; i < shuffled.size(); ++i) {
			ASSERT(pickRoundRobinAddress(host, "443", shuffled) == expected[i]);
		}
	}
	return Void();
}

// A single address is always chosen, and picking for one name doesn't advance the rotation of another.
TEST_CASE("/backup/s3/roundRobinConnect/singleAddressAndIndependentCounters") {
	const NetworkAddress only = NetworkAddress::parse("10.0.2.1:443");
	for (int i = 0; i < 5; ++i) {
		ASSERT(pickRoundRobinAddress("single.test.invalid", "443", { only }) == only);
	}

	std::vector<NetworkAddress> resolved = { NetworkAddress::parse("10.0.3.1:443"),
		                                     NetworkAddress::parse("10.0.3.2:443") };
	NetworkAddress first = pickRoundRobinAddress("a.test.invalid", "443", resolved);
	for (int i = 0; i < 7; ++i) {
		pickRoundRobinAddress("b.test.invalid", "443", resolved);
	}
	ASSERT(pickRoundRobinAddress("a.test.invalid", "443", resolved) != first);
	return Void();
}

// Same family preference as pickOneAddress: IPv6 unless RESOLVE_PREFER_IPV4_ADDR, and never a mix.
TEST_CASE("/backup/s3/roundRobinConnect/addressFamilyPreference") {
	std::vector<NetworkAddress> mixed = { NetworkAddress::parse("10.0.4.1:443"),
		                                  NetworkAddress::parse("10.0.4.2:443"),
		                                  NetworkAddress::parse("[2001:db8::1]:443"),
		                                  NetworkAddress::parse("[2001:db8::2]:443") };
	for (int i = 0; i < 8; ++i) {
		ASSERT_EQ(pickRoundRobinAddress("family.test.invalid", "443", mixed).isV6(),
		          !FLOW_KNOBS->RESOLVE_PREFER_IPV4_ADDR);
	}

	// Without an address of the preferred family, the other family is used.
	std::vector<NetworkAddress> onlyV4 = { NetworkAddress::parse("10.0.5.1:443"),
		                                   NetworkAddress::parse("10.0.5.2:443") };
	std::vector<NetworkAddress> onlyV6 = { NetworkAddress::parse("[2001:db8::3]:443"),
		                                   NetworkAddress::parse("[2001:db8::4]:443") };
	ASSERT(!pickRoundRobinAddress("familyv4.test.invalid", "443", onlyV4).isV6());
	ASSERT(pickRoundRobinAddress("familyv6.test.invalid", "443", onlyV6).isV6());
	return Void();
}

// Returns the x-amz-server-side-encryption header an upload would send, with the knob set to knobValue.
static std::string sseHeaderForUpload(const std::string& knobValue, const std::string& extraParams) {
	auto& g_knobs = IKnobCollection::getMutableGlobalKnobCollection();
	const std::string originalKnobValue = CLIENT_KNOBS->BLOBSTORE_ENCRYPTION_TYPE;
	g_knobs.setKnob("blobstore_encryption_type", KnobValueRef::create(knobValue));
	HTTP::Headers headers;
	openTestEndpoint(extraParams)->setServerSideEncryptionHeader(headers);
	g_knobs.setKnob("blobstore_encryption_type", KnobValueRef::create(originalKnobValue));
	auto it = headers.find("x-amz-server-side-encryption");
	return it == headers.end() ? "<not sent>" : it->second;
}

TEST_CASE("/backup/s3/sse/defaultsToKnob") {
	ASSERT_EQ(sseHeaderForUpload("aws:kms", ""), std::string("aws:kms"));
	return Void();
}

TEST_CASE("/backup/s3/sse/urlOverridesKnob") {
	ASSERT_EQ(sseHeaderForUpload("AES256", "&sse=aws:kms"), std::string("aws:kms"));
	return Void();
}

TEST_CASE("/backup/s3/sse/noneSendsNoHeader") {
	ASSERT_EQ(sseHeaderForUpload("aws:kms", "&sse=none"), std::string("<not sent>"));
	return Void();
}

TEST_CASE("/backup/s3/sse/longNameAccepted") {
	ASSERT_EQ(sseHeaderForUpload("", "&server_side_encryption=aws:kms"), std::string("aws:kms"));
	return Void();
}

TEST_CASE("/backup/s3/sse/keptInResourceURL") {
	std::string url = openTestEndpoint("&sse=none")->getResourceURL("resource_name", "bucket=bucket_name");
	ASSERT(url.find("sse=none") != std::string::npos);
	return Void();
}

TEST_CASE("/backup/s3/sse/emptyValueRejected") {
	try {
		openTestEndpoint("&sse=");
		ASSERT(false); // not reached
	} catch (Error& e) {
		ASSERT_EQ(e.code(), error_code_backup_invalid_url);
	}
	return Void();
}

TEST_CASE("/backup/s3/overwriteViaDelete/offByDefault") {
	ASSERT_EQ(openTestEndpoint("")->knobs.overwrite_via_delete, 0);
	return Void();
}

TEST_CASE("/backup/s3/overwriteViaDelete/setByURL") {
	ASSERT_EQ(openTestEndpoint("&overwrite_via_delete=1")->knobs.overwrite_via_delete, 1);
	return Void();
}

TEST_CASE("/backup/s3/overwriteViaDelete/setByShortName") {
	ASSERT_EQ(openTestEndpoint("&ovd=1")->knobs.overwrite_via_delete, 1);
	return Void();
}

TEST_CASE("/backup/s3/overwriteViaDelete/keptInResourceURL") {
	std::string url =
	    openTestEndpoint("&overwrite_via_delete=1")->getResourceURL("resource_name", "bucket=bucket_name");
	ASSERT(url.find("ovd=1") != std::string::npos);
	return Void();
}

TEST_CASE("/backup/s3/proxy/defaultsToPassedProxy") {
	Reference<S3BlobStoreEndpoint> s3 = openTestEndpoint("", std::string("agent-proxy.example.com:3128"));
	ASSERT_EQ(s3->proxyHost.orDefault(""), std::string("agent-proxy.example.com"));
	return Void();
}

TEST_CASE("/backup/s3/proxy/urlOverridesPassedProxy") {
	Reference<S3BlobStoreEndpoint> s3 =
	    openTestEndpoint("&proxy=url-proxy.example.com:3128", std::string("agent-proxy.example.com:3128"));
	ASSERT_EQ(s3->proxyHost.orDefault(""), std::string("url-proxy.example.com"));
	return Void();
}

TEST_CASE("/backup/s3/proxy/noneConnectsDirectly") {
	Reference<S3BlobStoreEndpoint> s3 = openTestEndpoint("&proxy=none", std::string("agent-proxy.example.com:3128"));
	ASSERT(!s3->useProxy);
	return Void();
}

TEST_CASE("/backup/s3/proxy/keptInResourceURL") {
	std::string url =
	    openTestEndpoint("&proxy=url-proxy.example.com:3128")->getResourceURL("resource_name", "bucket=bucket_name");
	ASSERT(url.find("proxy=url-proxy.example.com:3128") != std::string::npos);
	return Void();
}

TEST_CASE("/backup/s3/proxy/emptyValueRejected") {
	try {
		openTestEndpoint("&proxy=");
		ASSERT(false); // not reached
	} catch (Error& e) {
		ASSERT_EQ(e.code(), error_code_backup_invalid_url);
	}
	return Void();
}

TEST_CASE("/backup/s3/proxy/invalidValueRejected") {
	try {
		openTestEndpoint("&proxy=no_port");
		ASSERT(false); // not reached
	} catch (Error& e) {
		ASSERT_EQ(e.code(), error_code_backup_invalid_url);
	}
	return Void();
}

// The URL's v4 parameter, not the HTTP_REQUEST_AWS_V4_HEADER knob, decides how requests are signed.
TEST_CASE("/backup/s3/v4/urlOverridesKnob") {
	const bool v4 = !CLIENT_KNOBS->HTTP_REQUEST_AWS_V4_HEADER;
	std::string resource;
	std::string error;
	S3BlobStoreEndpoint::ParametersT parameters;
	Reference<S3BlobStoreEndpoint> s3 = S3BlobStoreEndpoint::fromString(
	    format("blobstore://key:secret@127.0.0.1:9000/resource_name?bucket=bucket_name&region=test_region&v4=%d", v4),
	    {},
	    &resource,
	    &error,
	    &parameters);
	Reference<HTTP::OutgoingRequest> req = makeReference<HTTP::OutgoingRequest>();
	req->verb = "GET";
	req->resource = "/bucket_name/object";
	req->data.headers["Host"] = "127.0.0.1";
	setHeaders(s3, req);
	ASSERT(req->data.headers["Authorization"].starts_with(v4 ? "AWS4-HMAC-SHA256 " : "AWS key:"));
	return Void();
}
