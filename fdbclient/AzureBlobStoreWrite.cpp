/*
 * AzureBlobStoreWrite.cpp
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
#include "flow/UnitTest.h"

#include <openssl/evp.h>

namespace {

constexpr unsigned int maxAzureBlocks = 50000;

// Azure scopes staged blocks to a blob, not to an upload session. Use a distinct namespace for each writer
// and a fixed width for all block IDs, including those from abandoned uploads of the same blob.
std::string blockID(std::string const& uploadID, unsigned int partNumber) {
	if (partNumber > maxAzureBlocks) {
		throw file_too_large();
	}
	if (partNumber == 0 || uploadID.size() != 32) {
		throw backup_error();
	}
	const std::string raw = uploadID + format(":%06u", partNumber);
	std::string encoded(4 * ((raw.size() + 2) / 3) + 1, '\0');
	encoded.resize(EVP_EncodeBlock(reinterpret_cast<unsigned char*>(encoded.data()),
	                               reinterpret_cast<unsigned char const*>(raw.data()),
	                               raw.size()));
	return encoded;
}

std::string blockList(std::string const& uploadID, IBlobStoreEndpoint::MultiPartSetT const& parts) {
	if (parts.empty()) {
		throw backup_error();
	}
	std::string manifest = "<BlockList>";
	int expected = 1;
	for (auto const& [number, part] : parts) {
		if (number != expected || part.etag != blockID(uploadID, number)) {
			throw backup_error();
		}
		// Latest accepts both staged and committed blocks, so replaying a commit after a lost response works.
		manifest += "<Latest>" + part.etag + "</Latest>";
		++expected;
	}
	manifest += "</BlockList>";
	return manifest;
}

Future<Void> put(Reference<AzureBlobStoreEndpoint> endpoint,
                 std::string resource,
                 HTTP::Headers headers,
                 UnsentPacketQueue* content,
                 int length) {
	co_await endpoint->requestRateWrite->getAllowance(1);
	co_await endpoint->concurrentUploads.take();
	FlowLock::Releaser releaser(endpoint->concurrentUploads, 1);
	auto response = co_await endpoint->doRequest("PUT", resource, headers, content, length, { 201 });
	if (!HTTP::verifyMD5(&response->data, false, headers.at("Content-MD5"))) {
		throw checksum_failed();
	}
}

} // namespace

Future<Void> AzureBlobStoreEndpoint::writeEntireFileFromBuffer(std::string const& bucket,
                                                               std::string const& object,
                                                               UnsentPacketQueue* pContent,
                                                               int contentLen,
                                                               std::string const& contentHash) {
	if (contentLen > knobs.multipart_max_part_size) {
		throw file_too_large();
	}
	HTTP::Headers headers{ { "x-ms-blob-type", "BlockBlob" }, { "Content-MD5", contentHash } };
	co_await put(Reference<AzureBlobStoreEndpoint>::addRef(this),
	             objectPath(bucket, object),
	             std::move(headers),
	             pContent,
	             contentLen);
}

Future<std::string> AzureBlobStoreEndpoint::beginMultiPartUpload(std::string const& bucket, std::string const& object) {
	return (g_network->isSimulated() ? debugRandom() : nondeterministicRandom())->randomUniqueID().toString();
}

Future<std::string> AzureBlobStoreEndpoint::uploadPart(std::string const& bucket,
                                                       std::string const& object,
                                                       std::string const& uploadID,
                                                       unsigned int partNumber,
                                                       UnsentPacketQueue* pContent,
                                                       int contentLen,
                                                       std::string const& contentHash) {
	if (contentLen > knobs.multipart_max_part_size) {
		throw file_too_large();
	}
	std::string id = blockID(uploadID, partNumber);
	std::string resource = objectPath(bucket, object) + "?comp=block&blockid=" + HTTP::urlEncode(id);
	HTTP::Headers headers{ { "Content-MD5", contentHash } };
	co_await put(
	    Reference<AzureBlobStoreEndpoint>::addRef(this), std::move(resource), std::move(headers), pContent, contentLen);
	co_return id;
}

Future<Optional<std::string>> AzureBlobStoreEndpoint::finishMultiPartUpload(std::string const& bucket,
                                                                            std::string const& object,
                                                                            std::string const& uploadID,
                                                                            MultiPartSetT const& parts,
                                                                            int64_t totalSize) {
	const std::string manifest = blockList(uploadID, parts);
	UnsentPacketQueue content;
	PacketWriter writer(content.getWriteBuffer(manifest.size()), nullptr, Unversioned());
	writer.serializeBytes(manifest);
	HTTP::Headers headers{ { "Content-Type", "application/xml" }, { "Content-MD5", HTTP::computeMD5Sum(manifest) } };
	co_await put(Reference<AzureBlobStoreEndpoint>::addRef(this),
	             objectPath(bucket, object) + "?comp=blocklist",
	             std::move(headers),
	             &content,
	             manifest.size());
	co_return Optional<std::string>();
}

TEST_CASE("/backup/azure/blockList") {
	const std::string upload = UID(0, 0).toString();
	const std::string first = blockID(upload, 1);
	const std::string second = blockID(upload, 2);
	ASSERT(first == "MDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDA6MDAwMDAx");
	ASSERT(first != second);
	ASSERT(first.size() == blockID(upload, maxAzureBlocks).size());
	IBlobStoreEndpoint::MultiPartSetT parts;
	parts.emplace(2, IBlobStoreEndpoint::PartInfo(second));
	parts.emplace(1, IBlobStoreEndpoint::PartInfo(first));
	const std::string manifest = blockList(upload, parts);
	ASSERT(manifest == "<BlockList><Latest>" + first + "</Latest><Latest>" + second + "</Latest></BlockList>");
	ASSERT(blockList(upload, parts) == manifest);

	parts[1].etag = blockID(UID(0, 1).toString(), 1);
	try {
		blockList(upload, parts);
		ASSERT(false);
	} catch (Error& e) {
		ASSERT(e.code() == error_code_backup_error);
	}
	parts.erase(1);
	try {
		blockList(upload, parts);
		ASSERT(false);
	} catch (Error& e) {
		ASSERT(e.code() == error_code_backup_error);
	}
	try {
		blockID(upload, maxAzureBlocks + 1);
		ASSERT(false);
	} catch (Error& e) {
		ASSERT(e.code() == error_code_file_too_large);
	}
	return Void();
}
