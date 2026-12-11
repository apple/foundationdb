/*
 * AzureBlobStore.cpp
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

#include "AzureBlobStore.h"

#include "flow/CoroUtils.h"
#include "flow/Knobs.h"
#include "flow/UnitTest.h"
#include <boost/url/encode.hpp>
#include <boost/url/rfc/unreserved_chars.hpp>
#include <charconv>
#include <ctime>
#include <limits>

void AzureBlobStoreEndpoint::validate(const BlobStoreEndpointParams& params,
                                      const std::string& bucket,
                                      const std::string& name) {
	if (!params.knobs.isTLS() || params.knobs.sdk_auth || params.knobs.overwrite_via_delete ||
	    !params.extraHeaders.empty() || params.serverSideEncryption.present()) {
		throw std::string(
		    "Azure requires TLS and does not support SDK auth, custom headers, SSE or overwrite_via_delete");
	}
	if (params.host.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-") !=
	        std::string::npos ||
	    (!params.service.empty() && params.service.find_first_not_of("0123456789") != std::string::npos)) {
		throw std::string("Expected an Azure Blob hostname and optional numeric port");
	}
	if (bucket.size() < 3 || bucket.size() > 63 || bucket.front() == '-' || bucket.back() == '-' ||
	    bucket.find("--") != std::string::npos ||
	    bucket.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789-") != std::string::npos) {
		throw std::string("Invalid Azure container name");
	}
	const auto& knobs = params.knobs;
	if (knobs.concurrent_requests <= 0 || knobs.concurrent_uploads <= 0 || knobs.concurrent_lists <= 0 ||
	    knobs.concurrent_reads_per_file <= 0 || knobs.concurrent_writes_per_file <= 0 || knobs.read_block_size <= 0 ||
	    knobs.requests_per_second <= 0 || knobs.read_requests_per_second <= 0 || knobs.write_requests_per_second <= 0 ||
	    knobs.list_requests_per_second <= 0 || knobs.delete_requests_per_second <= 0 ||
	    knobs.max_send_bytes_per_second <= 0 || knobs.max_recv_bytes_per_second <= 0) {
		throw std::string("Azure request limits, block size and concurrency must be positive");
	}
	if (knobs.multipart_min_part_size <= 0 || knobs.multipart_min_part_size > knobs.multipart_max_part_size) {
		throw std::string("Invalid Azure block size");
	}
	// An empty resource is used by listContainers. Prevent URL path normalization from changing a backup's scope.
	if (!name.empty() &&
	    (name.front() == '/' || name.back() == '/' || name.find("//") != std::string::npos ||
	     ("/" + name + "/").find("/./") != std::string::npos || ("/" + name + "/").find("/../") != std::string::npos)) {
		throw std::string("Invalid Azure backup path");
	}
}

std::string AzureBlobStoreEndpoint::objectPath(const std::string& bucket, const std::string& object) {
	// Preserve the virtual directory separators but never interpret an object name as a query.
	const std::string path = "/" + object + "/";
	if (path.find("/../") != std::string::npos || path.find("/./") != std::string::npos)
		throw backup_invalid_url();
	return "/" + bucket + "/" + boost::urls::encode(object, boost::urls::unreserved_chars + '/');
}

std::string AzureBlobStoreEndpoint::getResourceURL(std::string resource, std::string params) const {
	// A listed index entry is remote data. Never allow it to inject URL parameters or credentials.
	if (resource.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-/") !=
	    std::string::npos)
		throw backup_invalid_url();
	if (!params.empty())
		params += "&";
	return IBlobStoreEndpoint::getResourceURL(resource, params + "provider=azure");
}

bool AzureBlobStoreEndpoint::extractCredentialFields(JSONDoc& account) {
	std::string value;
	if (!account.tryGet("token", value) || value.empty() ||
	    value.find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~+/=") !=
	        std::string::npos)
		return false;
	token = std::move(value);
	refreshAt = now() + 60;
	return true;
}

Future<Void> AzureBlobStoreEndpoint::prepareRequest() {
	// All connections share the same rotating token. A failed read must not pin a failed future.
	if (!token.empty() && now() < refreshAt)
		return Void();
	if (!refresh.isValid() || refresh.isReady())
		refresh = updateSecret();
	return refresh;
}

bool AzureBlobStoreEndpoint::invalidateCredentials() {
	refreshAt = 0;
	return true;
}

void AzureBlobStoreEndpoint::setRequestHeaders(const std::string& verb,
                                               const std::string& resource,
                                               HTTP::Headers& headers) {
	if (token.empty())
		throw backup_auth_missing();
	std::time_t ts = std::time(nullptr);
	char date[64];
	std::strftime(date, sizeof(date), "%a, %d %b %Y %H:%M:%S GMT", std::gmtime(&ts));
	headers["x-ms-date"] = date;
	headers["x-ms-version"] = "2021-12-02";
	headers["Authorization"] = "Bearer " + token;
}

namespace {
Future<Optional<int64_t>> head(Reference<AzureBlobStoreEndpoint> store, std::string path) {
	co_await store->requestRateRead->getAllowance(1);
	auto response = co_await store->doRequest("HEAD", path, {}, nullptr, 0, { 200, 404 });
	if (response->code == 404)
		co_return Optional<int64_t>();
	co_return response->data.contentLen;
}

int64_t checkRange(HTTP::IncomingResponse& response,
                   int64_t offset,
                   int length,
                   bool verify,
                   Optional<int64_t> expectedSize = {}) {
	const auto& body = response.data.content;
	auto& headers = response.data.headers;
	const auto& range = headers["Content-Range"];
	if (body.empty() || body.size() > static_cast<size_t>(length) ||
	    response.data.contentLen != static_cast<int64_t>(body.size()))
		throw http_bad_response();
	const auto end = offset + response.data.contentLen;
	auto prefix = "bytes " + std::to_string(offset) + "-" + std::to_string(end - 1) + "/";
	if (!range.starts_with(prefix))
		throw http_bad_response();
	int64_t total;
	auto last = range.data() + range.size();
	auto parsed = std::from_chars(range.data() + prefix.size(), last, total);
	if (parsed.ec != std::errc() || parsed.ptr != last || total < end ||
	    (expectedSize.present() && total != expectedSize.get()) || (response.data.contentLen < length && end != total))
		throw http_bad_response();
	// HTTP normally verifies Content-MD5 if present, but may skip partial responses.
	if (verify &&
	    (!headers.contains("Content-MD5") || (FLOW_KNOBS->HTTP_RESPONSE_SKIP_VERIFY_CHECKSUM_FOR_PARTIAL_CONTENT &&
	                                          !HTTP::verifyMD5(&response.data, true))))
		throw checksum_failed();
	return total;
}
} // namespace

Future<bool> AzureBlobStoreEndpoint::bucketExists(const std::string& bucket) {
	auto size = co_await head(Reference<AzureBlobStoreEndpoint>::addRef(this), "/" + bucket + "?restype=container");
	co_return size.present();
}

Future<Void> AzureBlobStoreEndpoint::createBucket(const std::string& bucket) {
	// Provisioning belongs to the operator. Backups should work with container-scoped permissions.
	if (!(co_await bucketExists(bucket)))
		throw resource_not_found();
}

Future<bool> AzureBlobStoreEndpoint::objectExists(const std::string& bucket, const std::string& object) {
	auto size = co_await head(Reference<AzureBlobStoreEndpoint>::addRef(this), objectPath(bucket, object));
	co_return size.present();
}

Future<int64_t> AzureBlobStoreEndpoint::objectSize(const std::string& bucket, const std::string& object) {
	auto size = co_await head(Reference<AzureBlobStoreEndpoint>::addRef(this), objectPath(bucket, object));
	if (!size.present())
		throw file_not_found();
	if (size.get() < 0)
		throw http_bad_response();
	co_return size.get();
}

Future<Void> AzureBlobStoreEndpoint::deleteObject(const std::string& bucket, const std::string& object) {
	auto self = Reference<AzureBlobStoreEndpoint>::addRef(this);
	const auto path = objectPath(bucket, object);
	co_await requestRateDelete->getAllowance(1);
	co_await self->doRequest("DELETE", path, {}, nullptr, 0, { 202, 404 });
}

static Future<int> readRanges(Reference<AzureBlobStoreEndpoint> self,
                              std::string path,
                              void* data,
                              int length,
                              int64_t offset,
                              Optional<int64_t> expectedSize = {}) {
	if (offset < 0 || length < 0 || offset > std::numeric_limits<int64_t>::max() - length)
		throw io_error();
	HTTP::Headers headers;
	int copied = 0;
	while (copied < length) {
		// Azure returns transactional MD5 only for ranges up to 4 MiB.
		const int count = std::min(length - copied, 4 * 1024 * 1024);
		headers["Range"] = "bytes=" + std::to_string(offset) + "-" + std::to_string(offset + count - 1);
		if (self->knobs.enable_object_integrity_check)
			headers["x-ms-range-get-content-md5"] = "true";
		co_await self->requestRateRead->getAllowance(1);
		auto response = co_await self->doRequest("GET", path, headers, nullptr, 0, { 206, 404, 416 });
		if (response->code == 404)
			throw file_not_found();
		if (response->code == 416 && !copied)
			co_return 0;
		if (response->code != 206)
			throw http_bad_response();
		auto total = checkRange(*response, offset, count, self->knobs.enable_object_integrity_check, expectedSize);
		const auto& body = response->data.content;
		memcpy(static_cast<char*>(data) + copied, body.data(), body.size());
		copied += body.size();
		offset += body.size();
		if (offset == total)
			break;
		if (copied < length) {
			const auto& etag = response->data.headers["ETag"];
			if (etag.empty())
				throw http_bad_response();
			headers["If-Match"] = etag;
		}
	}
	co_return copied;
}

Future<int> AzureBlobStoreEndpoint::readObject(const std::string& bucket,
                                               const std::string& object,
                                               void* data,
                                               int length,
                                               int64_t offset) {
	return readRanges(
	    Reference<AzureBlobStoreEndpoint>::addRef(this), objectPath(bucket, object), data, length, offset);
}

AsyncResult<std::string> AzureBlobStoreEndpoint::readEntireFile(const std::string& bucket, const std::string& object) {
	auto self = Reference<AzureBlobStoreEndpoint>::addRef(this);
	const std::string container = bucket;
	const std::string key = object;
	const int64_t size = co_await self->objectSize(container, key);
	if (size > std::numeric_limits<int>::max())
		throw file_too_large();
	std::string body(size, '\0');
	// Block-list commits need not have a whole-blob MD5. Use the same verified ranges as streaming reads.
	if (co_await readRanges(self, objectPath(container, key), body.data(), static_cast<int>(size), 0, size) != size)
		throw io_error();
	co_return body;
}

TEST_CASE("/backup/azure/urlAndCredentials") {
	std::string name;
	IBlobStoreEndpoint::ParametersT options;
	auto endpoint = IBlobStoreEndpoint::fromString(
	    "blobstore://example.test/team/db?p=azure&bucket=test-1&prefix=prod", {}, &name, nullptr, &options);
	ASSERT(name == "team/db");
	ASSERT(endpoint->credentialFileKey() == "azure@example.test");
	ASSERT(!endpoint->useSHA256());
	json_spirit::mObject account;
	JSONDoc doc(account);
	account["token"] = "bad\r\nvalue";
	ASSERT(!endpoint->extractCredentialFields(doc));
	account["token"] = "test-token";
	ASSERT(endpoint->extractCredentialFields(doc));
	HTTP::Headers headers;
	endpoint->setRequestHeaders("GET", "/", headers);
	ASSERT(headers["Authorization"] == "Bearer test-token");
	ASSERT(headers.contains("x-ms-version"));
	auto url = endpoint->getResourceURL(name, "bucket=test-1&prefix=prod");
	ASSERT(url.find("test-token") == std::string::npos);
	options.clear();
	auto reopened = IBlobStoreEndpoint::fromString(url, {}, &name, nullptr, &options);
	ASSERT(reopened->credentialFileKey() == "azure@example.test");
	ASSERT(options["bucket"] == "test-1" && options["prefix"] == "prod");
	ASSERT(AzureBlobStoreEndpoint::objectPath("test-1", "a/b?+#") == "/test-1/a/b%3F%2B%23");
	return Void();
}

TEST_CASE("/backup/azure/invalidURL") {
	for (auto url : { "blobstore://example.test/db?provider=azuer&bucket=test",
	                  "blobstore://example.test/db?provider=azure&p=s3&bucket=test",
	                  "blobstore://example.test/db?provider=azure",
	                  "blobstore://example.test/db?provider=azure&bucket=Bad_name",
	                  "blobstore://example.test/db?provider=azure&bucket=test&sc=0",
	                  "blobstore://example.test/db?provider=azure&bucket=test&ovd=1",
	                  "blobstore://example.test/db?provider=azure&bucket=test&cu=0",
	                  "blobstore://example.test/db?provider=azure&bucket=test&header=x:test",
	                  "blobstore://example.test/../db?provider=azure&bucket=test",
	                  "blobstore://inline@example.test/db?provider=azure&bucket=test" }) {
		IBlobStoreEndpoint::ParametersT options;
		try {
			IBlobStoreEndpoint::fromString(url, {}, nullptr, nullptr, &options);
			ASSERT(false);
		} catch (Error& e) {
			ASSERT(e.code() == error_code_backup_invalid_url);
		}
	}
	return Void();
}

TEST_CASE("/backup/azure/ranges") {
	auto response = makeReference<HTTP::IncomingResponse>();
	auto& data = response->data;
	data.content = "abc";
	data.contentLen = 3;
	data.headers["Content-MD5"] = HTTP::computeMD5Sum(data.content);
	data.headers["Content-Range"] = "bytes 20-22/23";
	ASSERT(checkRange(*response, 20, 4, true) == 23);
	// A concurrent overwrite increased the size after HEAD. A valid prefix is not a complete file.
	try {
		checkRange(*response, 20, 3, true, 22);
		ASSERT(false);
	} catch (Error& e) {
		ASSERT(e.code() == error_code_http_bad_response);
	}
	for (auto range : { "bytes 0-2/23", "bytes 20-22/24", "bytes 20-22/23x", "" }) {
		data.headers["Content-Range"] = range;
		try {
			checkRange(*response, 20, 4, true);
			ASSERT(false);
		} catch (Error& e) {
			ASSERT(e.code() == error_code_http_bad_response);
		}
	}
	return Void();
}
