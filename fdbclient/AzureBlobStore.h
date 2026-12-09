/*
 * AzureBlobStore.h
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

#include "fdbclient/IBlobStore.h"

class AzureBlobStoreEndpoint final : public IBlobStoreEndpoint, ReferenceCounted<AzureBlobStoreEndpoint> {
	std::string token;
	double refreshAt = 0;
	Future<Void> refresh;

public:
	explicit AzureBlobStoreEndpoint(const BlobStoreEndpointParams& params) : IBlobStoreEndpoint(params, "") {}
	void addref() override { ReferenceCounted<AzureBlobStoreEndpoint>::addref(); }
	void delref() override { ReferenceCounted<AzureBlobStoreEndpoint>::delref(); }

	static void validate(const BlobStoreEndpointParams& params, const std::string& bucket, const std::string& name);
	static std::string objectPath(const std::string& bucket, const std::string& object);
	std::string getResourceURL(std::string resource, std::string params) const override;
	std::string credentialFileKey() const override { return "azure@" + host; }
	bool lookupSecretOnEachRequest() override { return false; }
	bool useSHA256() const override { return false; }
	bool extractCredentialFields(JSONDoc& account) override;
	Future<Void> prepareRequest() override;
	bool invalidateCredentials() override;
	void setRequestHeaders(const std::string& verb, const std::string& resource, HTTP::Headers& headers) override;

	Future<Void> listObjectsStream(std::string const& bucket,
	                               PromiseStream<ListResult> results,
	                               Optional<std::string> prefix = {},
	                               Optional<char> delimiter = {},
	                               int maxDepth = 0,
	                               std::function<bool(std::string const&)> recurseFilter = nullptr) override;

	AsyncResult<std::vector<std::string>> listBuckets() override;

	Future<bool> bucketExists(std::string const& bucket) override;

	Future<bool> objectExists(std::string const& bucket, std::string const& object) override;

	Future<int64_t> objectSize(std::string const& bucket, std::string const& object) override;

	Future<int> readObject(std::string const& bucket,
	                       std::string const& object,
	                       void* data,
	                       int length,
	                       int64_t offset) override;

	Future<Void> deleteObject(std::string const& bucket, std::string const& object) override;

	Future<Void> createBucket(std::string const& bucket) override;

	AsyncResult<std::string> readEntireFile(std::string const& bucket, std::string const& object) override;
	Future<Void> writeEntireFileFromBuffer(std::string const& bucket,
	                                       std::string const& object,
	                                       UnsentPacketQueue* pContent,
	                                       int contentLen,
	                                       std::string const& contentHash) override;

	Future<std::string> beginMultiPartUpload(std::string const& bucket, std::string const& object) override;
	Future<std::string> uploadPart(std::string const& bucket,
	                               std::string const& object,
	                               std::string const& uploadID,
	                               unsigned int partNumber,
	                               UnsentPacketQueue* pContent,
	                               int contentLen,
	                               std::string const& contentHash) override;
	Future<Optional<std::string>> finishMultiPartUpload(std::string const& bucket,
	                                                    std::string const& object,
	                                                    std::string const& uploadID,
	                                                    MultiPartSetT const& parts,
	                                                    int64_t totalSize = 0) override;
};
