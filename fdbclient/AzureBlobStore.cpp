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
#include "fdbclient/JSONDoc.h"
#include "fdbrpc/HTTP.h"
#include "flow/CoroUtils.h"
#include "flow/Error.h"
#include "flow/Trace.h"
#include "flow/UnitTest.h"
#include "flow/network.h"
#include "libb64/decode.h"
#include "libb64/encode.h"
#include "rapidxml/rapidxml.hpp"
#include <algorithm>
#include <boost/algorithm/string.hpp>
#include <boost/url/encode.hpp>
#include <boost/url/parse_query.hpp>
#include <boost/url/rfc/unreserved_chars.hpp>
#include <charconv>
#include <openssl/hmac.h>
#include <openssl/sha.h>
#include <string>
#include <tuple>
#include <vector>

constexpr const char* AZURE_API_VERSION = "2021-08-06";

static std::string encodeBase64(std::string data) {
	std::string encoded = base64::encoder::from_string(std::move(data));
	encoded.pop_back();
	return encoded;
}

static std::string encodeQueryValue(std::string const& value) {
	return boost::urls::encode(value, boost::urls::unreserved_chars);
}

static std::string blobPath(std::string const& bucket, std::string const& object) {
	return "/" + bucket + "/" + boost::urls::encode(object, boost::urls::unreserved_chars + '/');
}

static void addAzureEncryptionHeaders(HTTP::Headers& headers, bool isWriteRequest) {
	if (!CLIENT_KNOBS->BLOBSTORE_MS_CPK_KEY.empty()) {
		std::string rawKey = base64::decoder::from_string(CLIENT_KNOBS->BLOBSTORE_MS_CPK_KEY);
		unsigned char hash[SHA256_DIGEST_LENGTH];
		SHA256(reinterpret_cast<const unsigned char*>(rawKey.data()), rawKey.size(), hash);

		headers["x-ms-encryption-key"] = CLIENT_KNOBS->BLOBSTORE_MS_CPK_KEY;
		headers["x-ms-encryption-key-sha256"] = encodeBase64(std::string(reinterpret_cast<char*>(hash), sizeof(hash)));
		std::string algorithm =
		    CLIENT_KNOBS->BLOBSTORE_ENCRYPTION_TYPE.empty() ? "AES256" : CLIENT_KNOBS->BLOBSTORE_ENCRYPTION_TYPE;
		headers["x-ms-encryption-algorithm"] = algorithm;
		return;
	}

	if (isWriteRequest && !CLIENT_KNOBS->BLOBSTORE_MS_ENCRYPTION_SCOPE.empty()) {
		headers["x-ms-encryption-scope"] = CLIENT_KNOBS->BLOBSTORE_MS_ENCRYPTION_SCOPE;
	}
}

static std::string normalizeAzureHeaderValue(std::string const& value) {
	std::string normalized;
	normalized.reserve(value.size());
	bool pendingSpace = false;
	for (char character : value) {
		if (character == ' ' || character == '\t' || character == '\r' || character == '\n') {
			pendingSpace = !normalized.empty();
		} else {
			if (pendingSpace) {
				normalized += ' ';
				pendingSpace = false;
			}
			normalized += character;
		}
	}
	return normalized;
}

AzureBlobStoreEndpoint::AzureBlobStoreEndpoint(BlobStoreEndpointParams const& params, Optional<StringRef> const& creds)
  : IBlobStoreEndpoint(params, "") {
	if (creds.present()) {
		StringRef credentialString = creds.get();
		credentials.accountName = credentialString.eat(":").toString();
		credentials.secret = credentialString.eat().toString();
	}
	if (credentials.accountName.empty()) {
		credentials.accountName = boost::to_lower_copy(host.substr(0, host.find('.')));
	}
	lookupSecret = credentials.secret.empty();
}

std::string AzureBlobStoreEndpoint::getResourceURL(std::string resource, std::string params) const {
	if (!params.empty())
		params.append("&");
	params.append("p=azure");
	std::string url = IBlobStoreEndpoint::getResourceURL(std::move(resource), std::move(params));
	std::string userInfo = credentials.accountName;
	if (!lookupSecret) {
		userInfo.append(":").append(credentials.secret);
	}
	url.insert(url.find('@'), userInfo);
	return url;
}

bool AzureBlobStoreEndpoint::extractCredentialFields(JSONDoc& account) {
	std::string secret;
	if (knobs.ms_sk_auth) {
		if (!account.tryGet("secret", secret) && !account.tryGet("api_key", secret)) {
			return false;
		}
	} else if (!account.tryGet("token", secret)) {
		return false;
	}
	if (secret.empty()) {
		return false;
	}
	credentials.secret = std::move(secret);
	return true;
}

bool AzureBlobStoreEndpoint::lookupSecretOnEachRequest() {
	return lookupSecret;
}

static std::string getSharedKeyAuthorization(AzureBlobStoreEndpoint::Credentials const& creds,
                                             std::string const& verb,
                                             std::string const& resource,
                                             HTTP::Headers const& headers) {
	const std::string& accountName = creds.accountName;

	size_t queryPos = resource.find('?');
	std::string canonicalResource = "/" + accountName + resource.substr(0, queryPos);
	if (queryPos != std::string::npos) {
		auto query = boost::urls::parse_query(std::string_view(resource).substr(queryPos + 1));
		if (!query) {
			throw backup_invalid_url();
		}
		std::vector<std::pair<std::string, std::string>> params;
		for (const auto& param : query.value()) {
			params.emplace_back(boost::to_lower_copy(param.key.decode()), param.value.decode());
		}
		std::sort(params.begin(), params.end());
		for (const auto& [key, value] : params) {
			canonicalResource += "\n" + key + ":" + value;
		}
	}

	std::vector<std::pair<std::string, std::string>> azureHeaders;
	for (const auto& [key, value] : headers) {
		std::string normalizedKey = boost::to_lower_copy(key);
		if (normalizedKey.starts_with("x-ms-")) {
			azureHeaders.emplace_back(normalizedKey, normalizeAzureHeaderValue(value));
		}
	}
	std::sort(azureHeaders.begin(), azureHeaders.end());

	std::string canonicalizedHeaders;
	for (const auto& [key, value] : azureHeaders) {
		canonicalizedHeaders += key + ":" + value + "\n";
	}
	auto getHeaderOrEmpty = [&headers](const std::string& key) -> std::string {
		auto it = headers.find(key);
		return (it != headers.end()) ? it->second : "";
	};
	std::string contentLengthForSig = getHeaderOrEmpty("Content-Length");
	if (contentLengthForSig == "0")
		contentLengthForSig = "";

	std::string stringToSign =
	    verb + "\n" + getHeaderOrEmpty("Content-Encoding") + "\n" + getHeaderOrEmpty("Content-Language") + "\n" +
	    contentLengthForSig + "\n" + getHeaderOrEmpty("Content-MD5") + "\n" + getHeaderOrEmpty("Content-Type") + "\n" +
	    getHeaderOrEmpty("Date") + "\n" + getHeaderOrEmpty("If-Modified-Since") + "\n" + getHeaderOrEmpty("If-Match") +
	    "\n" + getHeaderOrEmpty("If-None-Match") + "\n" + getHeaderOrEmpty("If-Unmodified-Since") + "\n" +
	    getHeaderOrEmpty("Range") + "\n" + canonicalizedHeaders + canonicalResource;

	std::string decodedKey = base64::decoder::from_string(creds.secret);
	unsigned char hash[SHA256_DIGEST_LENGTH];
	if (decodedKey.empty() || !HMAC(EVP_sha256(),
	                                decodedKey.data(),
	                                decodedKey.size(),
	                                reinterpret_cast<const unsigned char*>(stringToSign.data()),
	                                stringToSign.size(),
	                                hash,
	                                nullptr)) {
		throw backup_auth_unreadable();
	}
	std::string signature = encodeBase64(std::string(reinterpret_cast<char*>(hash), sizeof(hash)));

	return "SharedKey " + accountName + ":" + signature;
}

void AzureBlobStoreEndpoint::setRequestHeaders(std::string const& verb,
                                               std::string const& resource,
                                               HTTP::Headers& headers) {
	setRequestHeaders(verb, resource, headers, "");
}

void AzureBlobStoreEndpoint::setRequestHeaders(std::string const& verb,
                                               std::string const& resource,
                                               HTTP::Headers& headers,
                                               std::string date) {
	if (date.empty()) {
		time_t nowTime = time(nullptr);
		struct tm* gmt = gmtime(&nowTime);
		char dateBuf[128];
		strftime(dateBuf, sizeof(dateBuf), "%a, %d %b %Y %H:%M:%S GMT", gmt);
		date = dateBuf;
	}

	headers["x-ms-date"] = date;
	headers["x-ms-version"] = AZURE_API_VERSION;

	if (!credentials.secret.empty()) {
		if (knobs.ms_sk_auth) {
			headers["Authorization"] = getSharedKeyAuthorization(credentials, verb, resource, headers);
		} else {
			headers["Authorization"] = "Bearer " + credentials.secret;
		}
	}
}

static Future<bool> bucketExists_impl(Reference<AzureBlobStoreEndpoint> endpoint, std::string bucket) {
	co_await endpoint->requestRateRead->getAllowance(1);

	std::string resource = "/" + bucket + "?restype=container";
	HTTP::Headers headers;
	Reference<HTTP::IncomingResponse> response =
	    co_await endpoint->doRequest("HEAD", resource, headers, nullptr, 0, { 200, 404 });
	co_return response->code == 200;
}

Future<bool> AzureBlobStoreEndpoint::bucketExists(std::string const& bucket) {
	return bucketExists_impl(Reference<AzureBlobStoreEndpoint>::addRef(this), bucket);
}

static Future<bool> objectExists_impl(Reference<AzureBlobStoreEndpoint> endpoint,
                                      std::string bucket,
                                      std::string object) {
	co_await endpoint->requestRateRead->getAllowance(1);

	std::string resource = blobPath(bucket, object);
	HTTP::Headers headers;
	addAzureEncryptionHeaders(headers, false /* isWriteRequest */);

	Reference<HTTP::IncomingResponse> response =
	    co_await endpoint->doRequest("HEAD", resource, headers, nullptr, 0, { 200, 404 });
	co_return response->code == 200;
}

Future<bool> AzureBlobStoreEndpoint::objectExists(std::string const& bucket, std::string const& object) {
	return objectExists_impl(Reference<AzureBlobStoreEndpoint>::addRef(this), bucket, object);
}

static Future<int64_t> objectSize_impl(Reference<AzureBlobStoreEndpoint> endpoint,
                                       std::string bucket,
                                       std::string object) {
	co_await endpoint->requestRateRead->getAllowance(1);

	std::string resource = blobPath(bucket, object);
	HTTP::Headers headers;
	addAzureEncryptionHeaders(headers, false /* isWriteRequest */);

	Reference<HTTP::IncomingResponse> response =
	    co_await endpoint->doRequest("HEAD", resource, headers, nullptr, 0, { 200, 404 });
	if (response->code == 404)
		throw file_not_found();

	co_return response->data.contentLen;
}

Future<int64_t> AzureBlobStoreEndpoint::objectSize(std::string const& bucket, std::string const& object) {
	return objectSize_impl(Reference<AzureBlobStoreEndpoint>::addRef(this), bucket, object);
}

static Future<int> readObject_impl(Reference<AzureBlobStoreEndpoint> endpoint,
                                   std::string bucket,
                                   std::string object,
                                   void* data,
                                   int length,
                                   int64_t offset) {
	if (length <= 0)
		co_return 0;

	co_await endpoint->requestRateRead->getAllowance(1);

	std::string resource = blobPath(bucket, object);
	HTTP::Headers headers;
	headers["Range"] = fmt::format("bytes={}-{}", offset, offset + length - 1);
	if (length <= 4 * 1024 * 1024) {
		headers["x-ms-range-get-content-md5"] = "true";
	}
	addAzureEncryptionHeaders(headers, false /* isWriteRequest */);

	Reference<HTTP::IncomingResponse> response =
	    co_await endpoint->doRequest("GET", resource, headers, nullptr, 0, { 200, 206, 404 });

	if (response->code == 404)
		throw file_not_found();

	if (response->data.contentLen != response->data.content.size() || (response->code == 200 && offset != 0))
		throw io_error();
	if (response->code == 206 && (response->data.contentLen > length ||
	                              !response->data.headers["Content-Range"].starts_with(
	                                  fmt::format("bytes {}-{}/", offset, offset + response->data.contentLen - 1)))) {
		throw http_bad_response();
	}

	int bytesToCopy = std::min<int64_t>(response->data.contentLen, length);
	memcpy(data, response->data.content.data(), bytesToCopy);
	co_return bytesToCopy;
}

Future<int> AzureBlobStoreEndpoint::readObject(std::string const& bucket,
                                               std::string const& object,
                                               void* data,
                                               int length,
                                               int64_t offset) {
	return readObject_impl(Reference<AzureBlobStoreEndpoint>::addRef(this), bucket, object, data, length, offset);
}

static Future<Void> deleteObject_impl(Reference<AzureBlobStoreEndpoint> endpoint,
                                      std::string bucket,
                                      std::string object) {
	co_await endpoint->requestRateDelete->getAllowance(1);

	std::string resource = blobPath(bucket, object);
	HTTP::Headers headers;

	Reference<HTTP::IncomingResponse> response =
	    co_await endpoint->doRequest("DELETE", resource, headers, nullptr, 0, { 202, 404 });

	if (response->code == 404) {
		TraceEvent(SevWarnAlways, "AzureBlobStoreDeleteObjectMissing")
		    .detail("Host", endpoint->host)
		    .detail("Bucket", bucket)
		    .detail("Object", object);
	}
}

Future<Void> AzureBlobStoreEndpoint::deleteObject(std::string const& bucket, std::string const& object) {
	return deleteObject_impl(Reference<AzureBlobStoreEndpoint>::addRef(this), bucket, object);
}

static AsyncResult<std::string> readEntireFile_impl(Reference<AzureBlobStoreEndpoint> endpoint,
                                                    std::string bucket,
                                                    std::string object) {
	co_await endpoint->requestRateRead->getAllowance(1);

	std::string resource = blobPath(bucket, object);
	HTTP::Headers headers;
	addAzureEncryptionHeaders(headers, false /* isWriteRequest */);

	Reference<HTTP::IncomingResponse> response =
	    co_await endpoint->doRequest("GET", resource, headers, nullptr, 0, { 200, 404 });
	if (response->code == 404)
		throw file_not_found();

	co_return response->data.content;
}

AsyncResult<std::string> AzureBlobStoreEndpoint::readEntireFile(std::string const& bucket, std::string const& object) {
	return readEntireFile_impl(Reference<AzureBlobStoreEndpoint>::addRef(this), bucket, object);
}

static Future<Void> writeEntireFileFromBuffer_impl(Reference<AzureBlobStoreEndpoint> endpoint,
                                                   std::string bucket,
                                                   std::string object,
                                                   UnsentPacketQueue* pContent,
                                                   int contentLen,
                                                   std::string contentHash) {
	if (contentLen > endpoint->knobs.multipart_max_part_size)
		throw file_too_large();
	if (endpoint->knobs.enable_object_integrity_check) {
		TraceEvent(SevWarn, "AzureBlobStoreSHA256IntegrityUnsupported");
		throw unsupported_operation();
	}

	co_await endpoint->requestRateWrite->getAllowance(1);
	co_await endpoint->concurrentUploads.take();
	FlowLock::Releaser uploadReleaser(endpoint->concurrentUploads, 1);

	std::string resource = blobPath(bucket, object);
	HTTP::Headers headers;
	headers["Content-Length"] = std::to_string(contentLen);
	headers["Content-MD5"] = contentHash;
	headers["x-ms-blob-type"] = "BlockBlob";
	addAzureEncryptionHeaders(headers, true /* isWriteRequest */);

	co_await endpoint->doRequest("PUT", resource, headers, pContent, contentLen, { 201 });
}

Future<Void> AzureBlobStoreEndpoint::writeEntireFileFromBuffer(std::string const& bucket,
                                                               std::string const& object,
                                                               UnsentPacketQueue* pContent,
                                                               int contentLen,
                                                               std::string const& contentHash) {
	return writeEntireFileFromBuffer_impl(
	    Reference<AzureBlobStoreEndpoint>::addRef(this), bucket, object, pContent, contentLen, contentHash);
}

Future<std::string> AzureBlobStoreEndpoint::beginMultiPartUpload(std::string const& bucket, std::string const& object) {
	if (knobs.enable_object_integrity_check) {
		TraceEvent(SevWarn, "AzureBlobStoreSHA256IntegrityUnsupported");
		throw unsupported_operation();
	}
	std::string uploadID = deterministicRandom()->randomUniqueID().toString();
	TraceEvent("BlobStoreBeginMultiPartUpload")
	    .detail("Bucket", bucket)
	    .detail("Object", object)
	    .detail("UploadID", uploadID);
	co_return uploadID;
}

static std::string makeBlockID(std::string const& uploadID, unsigned int partNumber) {
	return encodeBase64(uploadID + format("%08u", partNumber));
}

static Future<std::string> uploadPart_impl(Reference<AzureBlobStoreEndpoint> endpoint,
                                           std::string bucket,
                                           std::string object,
                                           std::string uploadID,
                                           unsigned int partNumber,
                                           UnsentPacketQueue* pContent,
                                           int contentLen,
                                           std::string contentHash) {
	if (endpoint->knobs.enable_object_integrity_check) {
		throw unsupported_operation();
	}
	co_await endpoint->requestRateWrite->getAllowance(1);
	co_await endpoint->concurrentUploads.take();
	FlowLock::Releaser uploadReleaser(endpoint->concurrentUploads, 1);

	std::string blockId = makeBlockID(uploadID, partNumber);
	std::string resource = blobPath(bucket, object) + "?comp=block&blockid=" + encodeQueryValue(blockId);

	HTTP::Headers headers;
	headers["Content-Length"] = std::to_string(contentLen);
	headers["Content-MD5"] = contentHash;
	addAzureEncryptionHeaders(headers, true /* isWriteRequest */);

	co_await endpoint->doRequest("PUT", resource, headers, pContent, contentLen, { 201 });

	co_return blockId;
}

Future<std::string> AzureBlobStoreEndpoint::uploadPart(std::string const& bucket,
                                                       std::string const& object,
                                                       std::string const& uploadID,
                                                       unsigned int partNumber,
                                                       UnsentPacketQueue* pContent,
                                                       int contentLen,
                                                       std::string const& contentHash) {
	return uploadPart_impl(Reference<AzureBlobStoreEndpoint>::addRef(this),
	                       bucket,
	                       object,
	                       uploadID,
	                       partNumber,
	                       pContent,
	                       contentLen,
	                       contentHash);
}

static Future<Optional<std::string>> finishMultiPartUpload_impl(Reference<AzureBlobStoreEndpoint> endpoint,
                                                                std::string bucket,
                                                                std::string object,
                                                                std::string uploadID,
                                                                IBlobStoreEndpoint::MultiPartSetT parts) {
	UnsentPacketQueue blockListContent;
	co_await endpoint->requestRateWrite->getAllowance(1);

	std::string blockListXml = "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n<BlockList>\n";
	for (const auto& [partNumber, part] : parts) {
		blockListXml += "  <Latest>" + part.etag + "</Latest>\n";
	}
	blockListXml += "</BlockList>";

	std::string resource = blobPath(bucket, object) + "?comp=blocklist";
	HTTP::Headers headers;
	headers["Content-Length"] = std::to_string(blockListXml.size());
	headers["Content-MD5"] = HTTP::computeMD5Sum(blockListXml);
	headers["x-ms-blob-content-type"] = "application/octet-stream";
	addAzureEncryptionHeaders(headers, true /* isWriteRequest */);

	PacketWriter pw(blockListContent.getWriteBuffer(blockListXml.size()), nullptr, Unversioned());
	pw.serializeBytes(blockListXml);

	co_await endpoint->doRequest("PUT", resource, headers, &blockListContent, blockListXml.size(), { 201 });

	TraceEvent("BlobStoreFinishMultiPartUpload")
	    .detail("Bucket", bucket)
	    .detail("Object", object)
	    .detail("UploadID", uploadID)
	    .detail("NumParts", parts.size());
	co_return Optional<std::string>();
}

Future<Optional<std::string>> AzureBlobStoreEndpoint::finishMultiPartUpload(std::string const& bucket,
                                                                            std::string const& object,
                                                                            std::string const& uploadID,
                                                                            MultiPartSetT const& parts,
                                                                            int64_t /* totalSize */) {
	return finishMultiPartUpload_impl(Reference<AzureBlobStoreEndpoint>::addRef(this), bucket, object, uploadID, parts);
}

static rapidxml::xml_node<>* parseEnumeration(rapidxml::xml_document<>& document,
                                              std::string& content,
                                              const char* element,
                                              std::string& marker) {
	try {
		document.parse<rapidxml::parse_validate_closing_tags>(content.data());
	} catch (const rapidxml::parse_error&) {
		throw http_bad_response();
	}
	auto* root = document.first_node("EnumerationResults");
	auto* entries = root ? root->first_node(element) : nullptr;
	if (!entries) {
		throw http_bad_response();
	}
	auto* next = root->first_node("NextMarker");
	if (next && !marker.empty() && marker == next->value()) {
		throw http_bad_response();
	}
	marker = next ? next->value() : "";
	return entries;
}

static std::string entryName(rapidxml::xml_node<>* entry) {
	auto* name = entry->first_node("Name");
	if (!name || !name->value_size()) {
		throw http_bad_response();
	}
	auto* encoded = name->first_attribute("Encoded");
	if (encoded && std::string_view(encoded->value()) == "true") {
		auto value = boost::urls::make_pct_string_view(name->value());
		if (!value) {
			throw http_bad_response();
		}
		return value->decode();
	}
	return name->value();
}

static IBlobStoreEndpoint::ListResult parseBlobList(std::string& content, std::string& marker) {
	rapidxml::xml_document<> document;
	auto* blobs = parseEnumeration(document, content, "Blobs", marker);
	IBlobStoreEndpoint::ListResult result;
	for (auto* blob = blobs->first_node("Blob"); blob; blob = blob->next_sibling("Blob")) {
		auto* properties = blob->first_node("Properties");
		auto* sizeNode = properties ? properties->first_node("Content-Length") : nullptr;
		if (!sizeNode) {
			throw http_bad_response();
		}
		int64_t size;
		auto* end = sizeNode->value() + sizeNode->value_size();
		auto parsed = std::from_chars(sizeNode->value(), end, size);
		if (parsed.ec != std::errc() || parsed.ptr != end || size < 0) {
			throw http_bad_response();
		}
		result.objects.push_back({ entryName(blob), size });
	}
	for (auto* prefix = blobs->first_node("BlobPrefix"); prefix; prefix = prefix->next_sibling("BlobPrefix")) {
		result.commonPrefixes.push_back(entryName(prefix));
	}
	return result;
}

static Future<Void> listObjectsStream_impl(Reference<AzureBlobStoreEndpoint> endpoint,
                                           std::string bucket,
                                           PromiseStream<IBlobStoreEndpoint::ListResult> results,
                                           Optional<std::string> prefix,
                                           Optional<char> delimiter,
                                           int maxDepth,
                                           std::function<bool(std::string const&)> recurseFilter) {
	std::string resource = "/" + bucket + "?restype=container&comp=list&maxresults=1000";
	if (prefix.present() && !prefix.get().empty()) {
		resource.append("&prefix=").append(encodeQueryValue(prefix.get()));
	}
	if (delimiter.present()) {
		resource.append("&delimiter=").append(encodeQueryValue(std::string(1, delimiter.get())));
	}

	std::string marker;
	std::vector<Future<Void>> subLists;
	do {
		co_await endpoint->requestRateList->getAllowance(1);
		co_await endpoint->concurrentLists.take();
		FlowLock::Releaser listReleaser(endpoint->concurrentLists, 1);
		std::string page = resource;
		if (!marker.empty()) {
			page.append("&marker=").append(encodeQueryValue(marker));
		}
		auto response = co_await endpoint->doRequest("GET", page, {}, nullptr, 0, { 200 });
		listReleaser.release();
		auto result = parseBlobList(response->data.content, marker);
		if (maxDepth > 0) {
			for (const auto& child : result.commonPrefixes) {
				if (!recurseFilter || recurseFilter(child)) {
					subLists.push_back(
					    endpoint->listObjectsStream(bucket, results, child, {}, maxDepth - 1, recurseFilter));
				}
			}
			result.commonPrefixes.clear();
		}
		results.send(result);
	} while (!marker.empty());
	co_await waitForAll(subLists);
}

Future<Void> AzureBlobStoreEndpoint::listObjectsStream(std::string const& bucket,
                                                       PromiseStream<ListResult> results,
                                                       Optional<std::string> prefix,
                                                       Optional<char> delimiter,
                                                       int maxDepth,
                                                       std::function<bool(std::string const&)> recurseFilter) {
	return listObjectsStream_impl(
	    Reference<AzureBlobStoreEndpoint>::addRef(this), bucket, results, prefix, delimiter, maxDepth, recurseFilter);
}

static AsyncResult<std::vector<std::string>> listBuckets_impl(Reference<AzureBlobStoreEndpoint> endpoint) {
	std::vector<std::string> buckets;
	std::string marker;
	do {
		co_await endpoint->requestRateList->getAllowance(1);
		std::string resource = "/?comp=list";
		if (!marker.empty()) {
			resource.append("&marker=").append(encodeQueryValue(marker));
		}
		auto response = co_await endpoint->doRequest("GET", resource, {}, nullptr, 0, { 200 });
		rapidxml::xml_document<> document;
		auto* containers = parseEnumeration(document, response->data.content, "Containers", marker);
		for (auto* container = containers->first_node("Container"); container;
		     container = container->next_sibling("Container")) {
			buckets.push_back(entryName(container));
		}
	} while (!marker.empty());
	co_return buckets;
}

AsyncResult<std::vector<std::string>> AzureBlobStoreEndpoint::listBuckets() {
	return listBuckets_impl(Reference<AzureBlobStoreEndpoint>::addRef(this));
}

static Future<Void> createBucket_impl(Reference<AzureBlobStoreEndpoint> endpoint, std::string bucket) {
	co_await endpoint->requestRateWrite->getAllowance(1);

	bool exists = co_await endpoint->bucketExists(bucket);
	if (!exists) {
		std::string resource = "/" + bucket + "?restype=container";
		HTTP::Headers headers;

		Reference<HTTP::IncomingResponse> response =
		    co_await endpoint->doRequest("PUT", resource, headers, nullptr, 0, { 201, 409 });

		if (response->code == 409) {
			TraceEvent(SevInfo, "AzureBlobStoreCreateBucketAlreadyExists")
			    .detail("Host", endpoint->host)
			    .detail("Bucket", bucket);
		}
	}
}

Future<Void> AzureBlobStoreEndpoint::createBucket(std::string const& bucket) {
	return createBucket_impl(Reference<AzureBlobStoreEndpoint>::addRef(this), bucket);
}

TEST_CASE("/backup/azure/fromString") {
	{
		std::string resource;
		std::string error;
		IBlobStoreEndpoint::ParametersT params;
		Reference<IBlobStoreEndpoint> endpoint = IBlobStoreEndpoint::fromString(
		    "blobstore://testaccount:token@testaccount.blob.core.windows.net/resource?bucket=test&p=azure",
		    {},
		    &resource,
		    &error,
		    &params);

		ASSERT(endpoint.isValid());
		ASSERT(resource == "resource");
		auto* azure = dynamic_cast<AzureBlobStoreEndpoint*>(endpoint.getPtr());
		ASSERT(azure != nullptr);
		ASSERT(!azure->knobs.enable_object_integrity_check);
		ASSERT(azure->credentials.accountName == "testaccount");
		ASSERT(azure->credentials.secret == "token");
	}

	{
		std::string resource;
		std::string error;
		IBlobStoreEndpoint::ParametersT params;
		Reference<IBlobStoreEndpoint> endpoint = IBlobStoreEndpoint::fromString(
		    "blobstore://@testaccount.blob.core.windows.net/resource?bucket=test", {}, &resource, &error, &params);

		ASSERT(endpoint.isValid());
		auto* azure = dynamic_cast<AzureBlobStoreEndpoint*>(endpoint.getPtr());
		ASSERT(azure != nullptr);
		ASSERT(azure->credentials.accountName == "testaccount");
		ASSERT(azure->credentialFileKey() == "@testaccount.blob.core.windows.net");
		ASSERT(azure->lookupSecretOnEachRequest());
	}

	{
		std::string resource;
		std::string error;
		IBlobStoreEndpoint::ParametersT params;
		Reference<IBlobStoreEndpoint> endpoint = IBlobStoreEndpoint::fromString(
		    "blobstore://@testaccount.blob.core.windows.net/resource?bucket=test&p=s3&region=us-east-1",
		    {},
		    &resource,
		    &error,
		    &params);

		ASSERT(endpoint.isValid());
		ASSERT(dynamic_cast<AzureBlobStoreEndpoint*>(endpoint.getPtr()) == nullptr);
		ASSERT(endpoint->getResourceURL("resource", "bucket=test").find("p=s3") != std::string::npos);
		ASSERT(endpoint->knobs.enable_object_integrity_check == CLIENT_KNOBS->BLOBSTORE_ENABLE_OBJECT_INTEGRITY_CHECK);
	}

	auto nonAzure = IBlobStoreEndpoint::fromString(
	    "blobstore://@account.blob.core.windows.net.example.org/resource?region=us-east-1",
	    {},
	    nullptr,
	    nullptr,
	    nullptr);
	ASSERT(dynamic_cast<AzureBlobStoreEndpoint*>(nonAzure.getPtr()) == nullptr);
	auto custom = IBlobStoreEndpoint::fromString(
	    "blobstore://account@custom.example.org/resource?provider=azure&eoic=1", {}, nullptr, nullptr, nullptr);
	ASSERT(dynamic_cast<AzureBlobStoreEndpoint*>(custom.getPtr()) != nullptr);
	ASSERT(custom->knobs.enable_object_integrity_check);
	auto upload = custom->beginMultiPartUpload("container", "blob");
	ASSERT(upload.isError() && upload.getError().code() == error_code_unsupported_operation);

	return Void();
}

TEST_CASE("/backup/azure/getResourceURL/inlineCredentials") {
	for (const auto& [credentialsString, authParams, expectedSecret] :
	     std::vector<std::tuple<std::string, std::string, std::string>>{
	         { "account:c2VjcmV0LXRlc3Q=", "p=azure&ms_sk_auth=1", "c2VjcmV0LXRlc3Q=" },
	         { "account:bearer.token", "p=azure", "bearer.token" },
	     }) {
		std::string resource;
		std::string error;
		IBlobStoreEndpoint::ParametersT parameters;
		Reference<IBlobStoreEndpoint> endpoint = IBlobStoreEndpoint::fromString(
		    "blobstore://" + credentialsString + "@account.blob.core.windows.net/original?bucket=b&" + authParams +
		        "&proxy=url-proxy.example.com:3128&sse=none&header=x-ms-client-request-id:example",
		    {},
		    &resource,
		    &error,
		    &parameters);
		auto* azure = dynamic_cast<AzureBlobStoreEndpoint*>(endpoint.getPtr());
		ASSERT(azure != nullptr);
		ASSERT(!azure->lookupSecretOnEachRequest());

		std::string serialized = azure->getResourceURL("next", "bucket=b");
		ASSERT(serialized.starts_with("blobstore://" + credentialsString + "@account.blob.core.windows.net/next?"));

		std::string reparsedResource;
		std::string reparseError;
		IBlobStoreEndpoint::ParametersT reparsedParameters;
		Reference<IBlobStoreEndpoint> reparsed =
		    IBlobStoreEndpoint::fromString(serialized, {}, &reparsedResource, &reparseError, &reparsedParameters);
		auto* reparsedAzure = dynamic_cast<AzureBlobStoreEndpoint*>(reparsed.getPtr());
		ASSERT(reparsedAzure != nullptr);
		ASSERT(reparsedAzure->knobs.ms_sk_auth == azure->knobs.ms_sk_auth);
		ASSERT(reparsedAzure->extraHeaders.at("x-ms-client-request-id") == "example");
		ASSERT(reparsedAzure->credentials.accountName == "account");
		ASSERT(reparsedAzure->credentials.secret == expectedSecret);
		ASSERT(!reparsedAzure->lookupSecretOnEachRequest());
		ASSERT(reparsedAzure->useProxy);
		ASSERT(reparsedAzure->proxyHost == std::string("url-proxy.example.com"));
		ASSERT(reparsedAzure->proxyPort == std::string("3128"));
		ASSERT(reparsedAzure->serverSideEncryption == std::string("none"));
	}

	return Void();
}

TEST_CASE("/backup/azure/getResourceURL/fileCredentialsRemainExternal") {
	std::string resource;
	std::string error;
	IBlobStoreEndpoint::ParametersT parameters;
	Reference<IBlobStoreEndpoint> endpoint = IBlobStoreEndpoint::fromString(
	    "blobstore://account@account.blob.core.windows.net/original?bucket=b&p=azure&ms_sk_auth=1",
	    {},
	    &resource,
	    &error,
	    &parameters);
	auto* azure = dynamic_cast<AzureBlobStoreEndpoint*>(endpoint.getPtr());
	ASSERT(azure != nullptr);
	ASSERT(azure->lookupSecretOnEachRequest());

	json_spirit::mObject fields;
	JSONDoc account(fields);
	fields["token"] = "bearer-token";
	ASSERT(!azure->extractCredentialFields(account));
	fields["api_key"] = "initial-secret";
	ASSERT(azure->extractCredentialFields(account));
	ASSERT(azure->credentials.secret == "initial-secret");
	fields["secret"] = "refreshed-secret";
	ASSERT(azure->extractCredentialFields(account));
	ASSERT(azure->credentials.secret == "refreshed-secret");
	std::string serialized = azure->getResourceURL("next", "bucket=b");
	ASSERT(serialized.starts_with("blobstore://account@account.blob.core.windows.net/next?"));
	ASSERT(serialized.find("refreshed-secret") == std::string::npos);

	std::string reparsedResource;
	std::string reparseError;
	IBlobStoreEndpoint::ParametersT reparsedParameters;
	Reference<IBlobStoreEndpoint> reparsed =
	    IBlobStoreEndpoint::fromString(serialized, {}, &reparsedResource, &reparseError, &reparsedParameters);
	auto* reparsedAzure = dynamic_cast<AzureBlobStoreEndpoint*>(reparsed.getPtr());
	ASSERT(reparsedAzure != nullptr);
	ASSERT(reparsedAzure->knobs.ms_sk_auth);
	ASSERT(reparsedAzure->credentials.accountName == "account");
	ASSERT(reparsedAzure->credentials.secret.empty());
	ASSERT(reparsedAzure->lookupSecretOnEachRequest());

	return Void();
}

TEST_CASE("/backup/azure/setRequestHeaders") {
	BlobStoreEndpointParams endpointParams;
	endpointParams.host = "testaccount.blob.core.windows.net";
	endpointParams.service = "443";
	{
		AzureBlobStoreEndpoint azure(endpointParams, "testaccount:bearer-token"_sr);
		HTTP::Headers headers;
		azure.setRequestHeaders("GET", "/container/blob", headers);

		ASSERT(headers["Authorization"] == "Bearer bearer-token");
		ASSERT(headers["x-ms-version"] == AZURE_API_VERSION);
		ASSERT(headers.contains("x-ms-date"));
	}

	{
		endpointParams.knobs.ms_sk_auth = true;
		AzureBlobStoreEndpoint azure(endpointParams, "testaccount:c2VjcmV0"_sr);
		HTTP::Headers headers;
		headers["X-Ms-Client-Request-Id"] = " request\t \t id ";
		azure.setRequestHeaders(
		    "GET", "/container/blob?z=two%20words&comp=metadata", headers, "Tue, 01 Sep 2026 00:00:00 GMT");

		ASSERT(headers["Authorization"] == "SharedKey testaccount:cBBaWLauudvVyW0SR2TbVFOJP7PGC/gtdR/+r17cu4k=");
	}

	return Void();
}

TEST_CASE("/backup/azure/encryptionHeaders") {
	const std::string originalKey = CLIENT_KNOBS->BLOBSTORE_MS_CPK_KEY;
	const std::string originalScope = CLIENT_KNOBS->BLOBSTORE_MS_ENCRYPTION_SCOPE;
	const std::string key = encodeBase64("0123456789abcdef0123456789abcdef");
	setClientKnob("blobstore_ms_encryption_scope", KnobValueRef::create(std::string("test-scope")));
	setClientKnob("blobstore_ms_cpk_key", KnobValueRef::create(std::string()));
	HTTP::Headers readHeaders;
	HTTP::Headers writeHeaders;
	addAzureEncryptionHeaders(readHeaders, false);
	addAzureEncryptionHeaders(writeHeaders, true);
	setClientKnob("blobstore_ms_cpk_key", KnobValueRef::create(key));
	HTTP::Headers encryptedRead;
	HTTP::Headers encryptedWrite;
	addAzureEncryptionHeaders(encryptedRead, false);
	addAzureEncryptionHeaders(encryptedWrite, true);
	setClientKnob("blobstore_ms_cpk_key", KnobValueRef::create(originalKey));
	setClientKnob("blobstore_ms_encryption_scope", KnobValueRef::create(originalScope));
	ASSERT(readHeaders.empty());
	ASSERT(writeHeaders["x-ms-encryption-scope"] == "test-scope");
	ASSERT(encryptedRead == encryptedWrite);
	ASSERT(!encryptedRead.contains("x-ms-encryption-scope"));
	ASSERT(encryptedRead["x-ms-encryption-key"] == key);
	ASSERT(encryptedRead["x-ms-encryption-key-sha256"] == "PrG9Q5lH63YpmOVmzMLgmceREYsvQFecxPfaK1Bht/k=");
	ASSERT(encryptedRead["x-ms-encryption-algorithm"] == "AES256");
	return Void();
}

TEST_CASE("/backup/azure/blockID") {
	auto endpoint = IBlobStoreEndpoint::fromString(
	    "blobstore://@account.blob.core.windows.net/file?p=azure", {}, nullptr, nullptr, nullptr);
	std::string first = endpoint->beginMultiPartUpload("container", "file").get();
	std::string second = endpoint->beginMultiPartUpload("container", "file").get();
	ASSERT(makeBlockID(first, 1) != makeBlockID(second, 1));
	ASSERT(makeBlockID(first, 1).size() == makeBlockID(first, 42).size());
	ASSERT(base64::decoder::from_string(makeBlockID(first, 42)) == first + "00000042");
	ASSERT(HTTP::urlDecode(encodeQueryValue(makeBlockID(first, 1))) == makeBlockID(first, 1));
	return Void();
}

TEST_CASE("/backup/azure/listObjects") {
	std::string marker;
	std::string page =
	    "<EnumerationResults><Blobs>"
	    "<Blob><Name>dir/a &amp; b</Name><Properties><Content-Length>123</Content-Length></Properties></Blob>"
	    "<BlobPrefix><Name>dir/sub/</Name></BlobPrefix></Blobs>"
	    "<NextMarker>+a/b=&amp;c</NextMarker></EnumerationResults>";
	auto result = parseBlobList(page, marker);
	ASSERT(result.objects.size() == 1);
	ASSERT(result.objects[0].name == "dir/a & b");
	ASSERT(result.objects[0].size == 123);
	ASSERT(blobPath("container", result.objects[0].name) == "/container/dir/a%20%26%20b");
	ASSERT(result.commonPrefixes.size() == 1 && result.commonPrefixes[0] == "dir/sub/");
	ASSERT(encodeQueryValue(marker) == "%2Ba%2Fb%3D%26c");
	page = "<EnumerationResults><Blobs/><NextMarker/></EnumerationResults>";
	ASSERT(parseBlobList(page, marker).objects.empty());
	ASSERT(marker.empty());
	for (std::string invalid :
	     { "<Error/>",
	       "<EnumerationResults><Blobs>",
	       "<EnumerationResults><Blobs><Blob><Name>x</Name></Blob></Blobs></EnumerationResults>" }) {
		try {
			parseBlobList(invalid, marker);
			ASSERT(false);
		} catch (Error& error) {
			ASSERT(error.code() == error_code_http_bad_response);
		}
	}
	return Void();
}
