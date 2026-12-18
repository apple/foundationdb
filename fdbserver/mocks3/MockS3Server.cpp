/*
 * MockS3Server.cpp
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2013-2025 Apple Inc. and the FoundationDB project authors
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

#include "fdbserver/mocks3/MockS3Server.h"

#include "fdbrpc/HTTP.h"
#include "fdbrpc/simulator.h"
#include "flow/Trace.h"
#include "flow/IRandom.h"
#include "flow/serialize.h"

#include <string>
#include <map>
#include <sstream>
#include <regex>
#include <utility>
#include <iostream>
#include <algorithm>

#include "flow/IAsyncFile.h" // For IAsyncFileSystem
#include "flow/Platform.h" // For platform::createDirectory

#include "rapidjson/document.h"
#include "rapidjson/writer.h"
#include "rapidjson/stringbuffer.h"
#include "rapidjson/prettywriter.h"

// MockS3 persistence file extensions and constants
namespace {
constexpr const char* DEFAULT_MOCKS3_PERSISTENCE_DIR = "simfdb/mocks3";
constexpr const char* OBJECT_DATA_SUFFIX = ".data";
constexpr const char* OBJECT_META_SUFFIX = ".meta.json";
constexpr const char* MULTIPART_STATE_SUFFIX = ".state.json";
constexpr size_t OBJECT_META_SUFFIX_LEN = 10; // strlen(".meta.json")
constexpr size_t MULTIPART_STATE_SUFFIX_LEN = 11; // strlen(".state.json")
} // namespace

// Global storage for MockS3 (shared across all simulated processes)
struct MockS3GlobalStorage {
	struct ObjectData {
		std::string content;
		HTTP::Headers headers;
		std::map<std::string, std::string> tags;
		std::string etag;
		double lastModified;

		ObjectData() : lastModified(now()) {}
		explicit ObjectData(const std::string& data) : content(data), lastModified(now()) { etag = generateETag(data); }

		static std::string generateETag(const std::string& content) {
			return "\"" + HTTP::computeMD5Sum(content) + "\"";
		}
	};

	struct MultipartUpload {
		std::string uploadId;
		std::string bucket;
		std::string object;
		std::map<int, std::pair<std::string, std::string>> parts; // partNum -> {etag, content}
		HTTP::Headers metadata;
		double initiated;

		MultipartUpload() = default;
		MultipartUpload(const std::string& b, const std::string& o) : bucket(b), object(o), initiated(now()) {
			uploadId = deterministicRandom()->randomUniqueID().toString();
		}
	};

	std::map<std::string, std::map<std::string, ObjectData>> buckets;
	std::map<std::string, MultipartUpload> multipartUploads;

	// Persistence configuration
	std::string persistenceDir;
	bool persistenceEnabled = false;
	bool persistenceLoaded = false;

	// When set, a write that would replace an existing object with different content is rejected with a 412, as a
	// proxy in front of S3 might do. Writing identical content is accepted.
	bool rejectOverwrites = false;

	bool wouldRejectOverwrite(const std::string& bucket, const std::string& object, const std::string& content) const {
		if (!rejectOverwrites) {
			return false;
		}
		auto bucketIter = buckets.find(bucket);
		if (bucketIter == buckets.end()) {
			return false;
		}
		auto objectIter = bucketIter->second.find(object);
		return objectIter != bucketIter->second.end() && objectIter->second.content != content;
	}

	// Returns the HTTP status S3 gives a failed If-None-Match or If-Match condition, or 0 when the write may proceed.
	int checkWritePreconditions(const std::string& bucket,
	                            const std::string& object,
	                            const HTTP::Headers& headers) const {
		const ObjectData* existing = nullptr;
		auto bucketIter = buckets.find(bucket);
		if (bucketIter != buckets.end()) {
			auto objectIter = bucketIter->second.find(object);
			if (objectIter != bucketIter->second.end()) {
				existing = &objectIter->second;
			}
		}
		auto ifNoneMatch = headers.find("If-None-Match");
		if (ifNoneMatch != headers.end() && ifNoneMatch->second == "*" && existing != nullptr) {
			return HTTP::HTTP_STATUS_CODE_PRECONDITION_FAILED;
		}
		auto ifMatch = headers.find("If-Match");
		if (ifMatch != headers.end()) {
			if (existing == nullptr) {
				return HTTP::HTTP_STATUS_CODE_NOT_FOUND;
			}
			auto unquoted = [](const std::string& etag) {
				return etag.size() >= 2 && etag.front() == '"' && etag.back() == '"' ? etag.substr(1, etag.size() - 2)
				                                                                     : etag;
			};
			if (unquoted(ifMatch->second) != unquoted(existing->etag)) {
				return HTTP::HTTP_STATUS_CODE_PRECONDITION_FAILED;
			}
		}
		return 0;
	}

	// Note: In FDB simulation, function-local statics are SHARED across all simulated processes
	// because they all run on the same OS thread. This is exactly what we want for MockS3 storage.
	MockS3GlobalStorage() = default;

	// Clear all stored data - called at the start of each simulation test to prevent
	// data accumulation across multiple tests
	void clearStorage() {
		buckets.clear();
		multipartUploads.clear();
		rejectOverwrites = false;
		TraceEvent("MockS3GlobalStorageCleared").detail("Address", format("%p", this));
	}

	// Enable persistence to specified directory
	// Note: When using simulation filesystem, directories are created automatically by file open()
	// and each simulated machine has its own isolated directory structure
	void enablePersistence(const std::string& dir) {
		persistenceDir = dir;
		persistenceEnabled = true;
		persistenceLoaded = false;

		// Note: Don't use TraceEvent here - may be called before GlobalConfig is initialized
		// TraceEvent during explicit registration (initializeMockS3Persistence) is safe
	}

	// Get paths for persistence files
	// Note: Object names with slashes map directly to filesystem directory structure
	std::string getObjectDataPath(const std::string& bucket, const std::string& object) const {
		return persistenceDir + "/objects/" + bucket + "/" + object + OBJECT_DATA_SUFFIX;
	}

	std::string getObjectMetaPath(const std::string& bucket, const std::string& object) const {
		return persistenceDir + "/objects/" + bucket + "/" + object + OBJECT_META_SUFFIX;
	}

	std::string getMultipartStatePath(const std::string& uploadId) const {
		return persistenceDir + "/multipart/" + uploadId + MULTIPART_STATE_SUFFIX;
	}

	std::string getMultipartPartPath(const std::string& uploadId, int partNum) const {
		return persistenceDir + "/multipart/" + uploadId + ".part." + std::to_string(partNum);
	}

	std::string getMultipartPartMetaPath(const std::string& uploadId, int partNum) const {
		return persistenceDir + "/multipart/" + uploadId + ".part." + std::to_string(partNum) + OBJECT_META_SUFFIX;
	}
};

// Accessor function - uses function-local static for lazy initialization
// In simulation, this static is shared across all simulated processes (same OS thread)
static MockS3GlobalStorage& getGlobalStorage() {
	static MockS3GlobalStorage storage;
	return storage;
}

// Helper: Create all parent directories for a file path
// Uses platform::createDirectory which handles recursive creation and EEXIST errors
static void createParentDirectories(const std::string& filePath) {
	size_t lastSlash = filePath.find_last_of('/');
	if (lastSlash != std::string::npos && lastSlash > 0) {
		std::string parentDir = filePath.substr(0, lastSlash);
		platform::createDirectory(parentDir); // Handles recursive creation and EEXIST
	}
}

// ACTOR: Atomic file write using simulation filesystem without chaos injection
// Chaos-free because AsyncFileChaos only affects files with "storage-" in the name
// (see AsyncFileChaos.h:40). OPEN_NO_AIO controls AsyncFileNonDurable behavior.
// Uses unique temp filename per caller to avoid race conditions when multiple
// MockS3 servers write to the same path simultaneously (last writer wins).
static Future<Void> atomicWriteFile(std::string path, std::string content) {
	// Generate unique temp filename to avoid collision with other MockS3 servers
	// writing to the same path. Each server gets its own temp file, and the
	// last rename wins (correct S3 semantics).
	// IMPORTANT: Use nondeterministicRandom() here, NOT deterministicRandom()!
	// atomicWriteFile can be called in non-deterministic order across platforms
	// (due to concurrent file operations), and using deterministicRandom() would
	// cause the simulation's random state to diverge between platforms.
	// We use OPEN_ATOMIC_WRITE_AND_CREATE which creates a .part file internally,
	// so the full chain is: path.{uuid}.tmp.part -> path.{uuid}.tmp -> path
	std::string tempPath = path + "." + nondeterministicRandom()->randomUniqueID().toString() + ".tmp";

	try {
		// Create all parent directories
		createParentDirectories(path);

		// Write to unique temp file using atomic write (simulation requires this flag with OPEN_CREATE)
		Reference<IAsyncFile> file = co_await IAsyncFileSystem::filesystem()->open(
		    tempPath,
		    IAsyncFile::OPEN_ATOMIC_WRITE_AND_CREATE | IAsyncFile::OPEN_CREATE | IAsyncFile::OPEN_READWRITE |
		        IAsyncFile::OPEN_UNCACHED | IAsyncFile::OPEN_NO_AIO,
		    0644);

		co_await file->write(content.data(), content.size(), 0);
		co_await file->sync(); // Renames .part -> tempPath
		file = Reference<IAsyncFile>();

		// Rename unique temp file to final path (last writer wins)
		renameFile(tempPath, path);

		TraceEvent("MockS3PersistenceWriteSuccess").detail("Path", path).detail("Size", content.size());
	} catch (Error& e) {
		TraceEvent(SevWarn, "MockS3PersistenceWriteException").error(e).detail("Path", path);
		// Clean up temp file on failure
		try {
			deleteFile(tempPath);
		} catch (Error&) {
			// Ignore cleanup errors
		}
	}
}

// ACTOR: Read file content using simulation filesystem without chaos
// Chaos-free because AsyncFileChaos only affects files with "storage-" in the name
static Future<std::string> readFileContent(std::string path) {
	bool exists = fileExists(path); // State variable before any early returns

	try {
		if (!exists) {
			co_return std::string();
		}

		Reference<IAsyncFile> file = co_await IAsyncFileSystem::filesystem()->open(
		    path, IAsyncFile::OPEN_READONLY | IAsyncFile::OPEN_UNCACHED | IAsyncFile::OPEN_NO_AIO, 0644);
		int64_t fileSize = co_await file->size();

		std::string content;
		content.resize(fileSize);
		int bytesRead = co_await file->read((uint8_t*)content.data(), fileSize, 0);
		file = Reference<IAsyncFile>();

		if (bytesRead != fileSize) {
			TraceEvent(SevWarn, "MockS3PersistenceReadShort")
			    .detail("Path", path)
			    .detail("Expected", fileSize)
			    .detail("Actual", bytesRead);
		}

		co_return content;
	} catch (Error& e) {
		TraceEvent(SevWarn, "MockS3PersistenceReadException").error(e).detail("Path", path);
		co_return std::string();
	}
}

// ACTOR: Delete file using simulation filesystem
// Wraps deleteFile with trace events and error handling for MockS3 persistence cleanup
static Future<Void> deletePersistedFile(std::string path) {
	try {
		co_await IAsyncFileSystem::filesystem()->deleteFile(path, true); // Durable delete
		TraceEvent("MockS3PersistenceDelete").detail("Path", path);
	} catch (Error& e) {
		TraceEvent(SevWarn, "MockS3PersistenceDeleteException").error(e).detail("Path", path);
	}
}

// JSON Serialization using rapidjson
static std::string serializeObjectMeta(const MockS3GlobalStorage::ObjectData& obj) {
	using namespace rapidjson;
	Document doc;
	doc.SetObject();
	auto& allocator = doc.GetAllocator();

	doc.AddMember("etag", Value(obj.etag.c_str(), allocator), allocator);
	doc.AddMember("lastModified", obj.lastModified, allocator);
	Value headersObj(kObjectType);
	for (const auto& header : obj.headers) {
		headersObj.AddMember(
		    Value(header.first.c_str(), allocator), Value(header.second.c_str(), allocator), allocator);
	}
	doc.AddMember("headers", headersObj, allocator);

	Value tagsObj(kObjectType);
	for (const auto& tag : obj.tags) {
		tagsObj.AddMember(Value(tag.first.c_str(), allocator), Value(tag.second.c_str(), allocator), allocator);
	}
	doc.AddMember("tags", tagsObj, allocator);

	StringBuffer buffer;
	PrettyWriter<StringBuffer> writer(buffer);
	doc.Accept(writer);
	return buffer.GetString();
}

// JSON Deserialization using rapidjson
static void deserializeObjectMeta(const std::string& jsonStr, MockS3GlobalStorage::ObjectData& obj) {
	using namespace rapidjson;
	Document doc;
	doc.Parse(jsonStr.c_str());

	if (doc.HasMember("etag") && doc["etag"].IsString())
		obj.etag = doc["etag"].GetString();
	if (doc.HasMember("lastModified") && doc["lastModified"].IsNumber())
		obj.lastModified = doc["lastModified"].GetDouble();
	if (doc.HasMember("headers") && doc["headers"].IsObject()) {
		for (auto& h : doc["headers"].GetObject()) {
			if (h.value.IsString())
				obj.headers[h.name.GetString()] = h.value.GetString();
		}
	}
	if (doc.HasMember("tags") && doc["tags"].IsObject()) {
		for (auto& m : doc["tags"].GetObject()) {
			if (m.value.IsString())
				obj.tags[m.name.GetString()] = m.value.GetString();
		}
	}
}

static std::string serializeMultipartState(const MockS3GlobalStorage::MultipartUpload& upload) {
	using namespace rapidjson;
	Document doc;
	doc.SetObject();
	auto& allocator = doc.GetAllocator();

	doc.AddMember("uploadId", Value(upload.uploadId.c_str(), allocator), allocator);
	doc.AddMember("bucket", Value(upload.bucket.c_str(), allocator), allocator);
	doc.AddMember("object", Value(upload.object.c_str(), allocator), allocator);
	doc.AddMember("initiated", upload.initiated, allocator);
	Value metadataObj(kObjectType);
	for (const auto& header : upload.metadata) {
		metadataObj.AddMember(
		    Value(header.first.c_str(), allocator), Value(header.second.c_str(), allocator), allocator);
	}
	doc.AddMember("metadata", metadataObj, allocator);

	Value partsArray(kArrayType);
	for (const auto& part : upload.parts) {
		Value partObj(kObjectType);
		partObj.AddMember("partNum", part.first, allocator);
		partObj.AddMember("etag", Value(part.second.first.c_str(), allocator), allocator);
		partsArray.PushBack(partObj, allocator);
	}
	doc.AddMember("parts", partsArray, allocator);

	StringBuffer buffer;
	PrettyWriter<StringBuffer> writer(buffer);
	doc.Accept(writer);
	return buffer.GetString();
}

static void deserializeMultipartState(const std::string& jsonStr, MockS3GlobalStorage::MultipartUpload& upload) {
	using namespace rapidjson;
	Document doc;
	doc.Parse(jsonStr.c_str());

	if (doc.HasMember("uploadId") && doc["uploadId"].IsString())
		upload.uploadId = doc["uploadId"].GetString();
	if (doc.HasMember("bucket") && doc["bucket"].IsString())
		upload.bucket = doc["bucket"].GetString();
	if (doc.HasMember("object") && doc["object"].IsString())
		upload.object = doc["object"].GetString();
	if (doc.HasMember("initiated") && doc["initiated"].IsNumber())
		upload.initiated = doc["initiated"].GetDouble();
	if (doc.HasMember("metadata") && doc["metadata"].IsObject()) {
		for (auto& h : doc["metadata"].GetObject()) {
			if (h.value.IsString())
				upload.metadata[h.name.GetString()] = h.value.GetString();
		}
	}
	if (doc.HasMember("parts") && doc["parts"].IsArray()) {
		for (auto& partVal : doc["parts"].GetArray()) {
			if (partVal.HasMember("partNum") && partVal["partNum"].IsInt() && partVal.HasMember("etag") &&
			    partVal["etag"].IsString()) {
				int partNum = partVal["partNum"].GetInt();
				std::string etag = partVal["etag"].GetString();
				upload.parts[partNum] = { etag, "" }; // Content loaded separately from .part.N files
			}
		}
	}
}

// Forward declarations for state loading functions
static Future<Void> loadPersistedObjects(std::string persistenceDir);
static Future<Void> loadPersistedMultipartUploads(std::string persistenceDir);
static Future<Void> loadMockS3PersistedStateImpl();
Future<Void> loadMockS3PersistedStateFuture();

static std::string serializePartMeta(const std::string& etag) {
	using namespace rapidjson;
	Document doc;
	doc.SetObject();
	auto& allocator = doc.GetAllocator();
	doc.AddMember("etag", Value(etag.c_str(), allocator), allocator);

	StringBuffer buffer;
	Writer<StringBuffer> writer(buffer); // Use Writer instead of PrettyWriter for compact output
	doc.Accept(writer);
	return buffer.GetString();
}

// ACTOR: Persist object data and metadata
static Future<Void> persistObject(std::string bucket, std::string object) {
	auto& storage = getGlobalStorage();

	// In simulation, automatically enable persistence on first access (process-local storage)
	if (!storage.persistenceEnabled && g_network->isSimulated()) {
		storage.enablePersistence(DEFAULT_MOCKS3_PERSISTENCE_DIR);
		// Note: Don't use TraceEvent here - may be called before GlobalConfig is initialized
	}

	if (!storage.persistenceEnabled) {
		co_return; // Persistence not enabled, skip
	}

	auto bucketIter = storage.buckets.find(bucket);
	if (bucketIter == storage.buckets.end()) {
		co_return;
	}

	auto objectIter = bucketIter->second.find(object);
	if (objectIter == bucketIter->second.end()) {
		co_return;
	}

	// Copy data to state variables (needed across wait() boundaries)
	std::string content = objectIter->second.content;
	std::string metaJson = serializeObjectMeta(objectIter->second);

	try {

		// Compute paths before wait() calls
		std::string dataPath = storage.getObjectDataPath(bucket, object);
		std::string metaPath = storage.getObjectMetaPath(bucket, object);

		// Skip if already persisted (race condition: multiple processes may try to persist same object)
		// Check both final file and .part file to close race window
		if (fileExists(dataPath) || fileExists(dataPath + ".part")) {
			TraceEvent("MockS3ObjectAlreadyPersisted")
			    .detail("Bucket", bucket)
			    .detail("Object", object)
			    .detail("DataPath", dataPath);
			co_return;
		}

		TraceEvent("MockS3PersistingObject")
		    .detail("Bucket", bucket)
		    .detail("Object", object)
		    .detail("DataPath", dataPath)
		    .detail("Size", content.size());

		// Persist object content
		co_await atomicWriteFile(dataPath, content);

		// Persist object metadata
		co_await atomicWriteFile(metaPath, metaJson);

		TraceEvent("MockS3ObjectPersisted")
		    .detail("Bucket", bucket)
		    .detail("Object", object)
		    .detail("Size", content.size());
	} catch (Error& e) {
		TraceEvent(SevError, "MockS3PersistObjectFailed").error(e).detail("Bucket", bucket).detail("Object", object);
	}
}

// ACTOR: Persist multipart upload state
static Future<Void> persistMultipartState(std::string uploadId) {
	std::string persistenceDir; // Declare state before any early returns
	std::map<int, std::pair<std::string, std::string>> parts;

	auto& storage = getGlobalStorage();

	// In simulation, automatically enable persistence on first access (process-local storage)
	if (!storage.persistenceEnabled && g_network->isSimulated()) {
		storage.enablePersistence(DEFAULT_MOCKS3_PERSISTENCE_DIR);
		// Note: Don't use TraceEvent here - may be called before GlobalConfig is initialized
	}

	if (!storage.persistenceEnabled) {
		co_return; // Persistence not enabled, skip
	}

	auto uploadIter = storage.multipartUploads.find(uploadId);
	if (uploadIter == storage.multipartUploads.end()) {
		co_return;
	}

	const auto& upload = uploadIter->second;
	persistenceDir = storage.persistenceDir;
	parts = upload.parts;

	try {

		// Persist multipart state
		std::string statePath = persistenceDir + "/multipart/" + uploadId + ".state.json";

		// Skip if already persisted (race condition: multiple processes may try to persist same upload)
		// Check both final file and .part file to close race window
		if (fileExists(statePath) || fileExists(statePath + ".part")) {
			TraceEvent("MockS3MultipartAlreadyPersisted").detail("UploadId", uploadId).detail("StatePath", statePath);
			co_return;
		}

		std::string stateJson = serializeMultipartState(upload);
		co_await atomicWriteFile(statePath, stateJson);

		// Persist each part
		auto partIter = parts.begin();
		while (partIter != parts.end()) {
			int partNum = partIter->first;
			std::string etag = partIter->second.first;
			std::string partData = partIter->second.second;

			std::string partPath = persistenceDir + "/multipart/" + uploadId + ".part." + std::to_string(partNum);
			co_await atomicWriteFile(partPath, partData);

			std::string partMetaPath = partPath + ".meta.json";
			std::string partMetaJson = serializePartMeta(etag);
			co_await atomicWriteFile(partMetaPath, partMetaJson);

			partIter++;
		}

		TraceEvent("MockS3MultipartPersisted").detail("UploadId", uploadId).detail("PartsCount", parts.size());
	} catch (Error& e) {
		TraceEvent(SevWarn, "MockS3PersistMultipartFailed").error(e).detail("UploadId", uploadId);
	}
}

// ACTOR: Delete persisted object
static Future<Void> deletePersistedObject(std::string bucket, std::string object) {
	std::string dataPath; // Declare state before any early returns
	std::string metaPath;

	auto& storage = getGlobalStorage();
	ASSERT(storage.persistenceEnabled); // Caller should check before calling

	dataPath = storage.getObjectDataPath(bucket, object);
	metaPath = storage.getObjectMetaPath(bucket, object);

	try {
		co_await deletePersistedFile(dataPath);
		co_await deletePersistedFile(metaPath);

		TraceEvent("MockS3ObjectDeleted").detail("Bucket", bucket).detail("Object", object);
	} catch (Error& e) {
		TraceEvent(SevWarn, "MockS3DeletePersistedObjectFailed")
		    .error(e)
		    .detail("Bucket", bucket)
		    .detail("Object", object);
	}
}

// ACTOR: Delete persisted multipart upload
static Future<Void> deletePersistedMultipart(std::string uploadId) {
	int maxPart{ 0 }; // Declare state before any early returns
	std::string persistenceDir;
	int partNum{ 0 };
	std::string partPath;
	std::string partMetaPath;

	auto& storage = getGlobalStorage();
	ASSERT(storage.persistenceEnabled); // Caller should check before calling

	try {
		// Get parts count before we delete
		auto uploadIter = storage.multipartUploads.find(uploadId);
		maxPart = 100; // Conservative estimate
		if (uploadIter != storage.multipartUploads.end()) {
			for (const auto& part : uploadIter->second.parts) {
				maxPart = std::max(maxPart, part.first);
			}
		}

		// Store persistence dir in state variable (needed for path construction after wait())
		persistenceDir = storage.persistenceDir;

		// Delete state file
		std::string statePath = persistenceDir + "/multipart/" + uploadId + ".state.json";
		co_await deletePersistedFile(statePath);

		// Delete all part files (try all possible part numbers)
		// Yield very frequently with delays to prevent blocking other MockS3 requests
		partNum = 1;
		while (partNum <= maxPart + 10) {
			partPath = persistenceDir + "/multipart/" + uploadId + ".part." + std::to_string(partNum);
			partMetaPath = partPath + ".meta.json";
			co_await deletePersistedFile(partPath);
			co_await deletePersistedFile(partMetaPath);
			partNum++;

			// Yield every 2 parts with 20ms delay to allow HTTP requests to be processed
			// For 110 parts: ~55 yields = ~1.1s total delay time
			if (partNum % 2 == 0) {
				co_await delay(0.02);
			}
		}

		TraceEvent("MockS3MultipartDeleted").detail("UploadId", uploadId);
	} catch (Error& e) {
		TraceEvent(SevWarn, "MockS3DeletePersistedMultipartFailed").error(e).detail("UploadId", uploadId);
	}
}

// Mock S3 Server Implementation for deterministic testing
class MockS3ServerImpl {
public:
	using ObjectData = MockS3GlobalStorage::ObjectData;
	using MultipartUpload = MockS3GlobalStorage::MultipartUpload;

	// Note: No TraceEvent here - constructor called before GlobalConfig is initialized
	MockS3ServerImpl() = default;

	~MockS3ServerImpl() = default;

	// S3 Operation Handlers
	static Future<Void> handleRequest(MockS3ServerImpl* self,
	                                  Reference<HTTP::IncomingRequest> req,
	                                  Reference<HTTP::OutgoingResponse> response) {

		TraceEvent("MockS3Request")
		    .detail("Method", req->verb)
		    .detail("Resource", req->resource)
		    .detail("ContentLength", req->data.contentLen)
		    .detail("Headers", req->data.headers.size())
		    .detail("UserAgent",
		            req->data.headers.find("User-Agent") != req->data.headers.end() ? req->data.headers.at("User-Agent")
		                                                                            : "N/A")
		    .detail("Host",
		            req->data.headers.find("Host") != req->data.headers.end() ? req->data.headers.at("Host") : "N/A");

		try {
			// Parse S3 request components
			std::string bucket, object;
			std::map<std::string, std::string> queryParams;
			self->parseS3Request(req->resource, bucket, object, queryParams);

			TraceEvent("MockS3ParsedRequest")
			    .detail("Bucket", bucket)
			    .detail("Object", object)
			    .detail("QueryParamCount", queryParams.size());

			// Route to appropriate handler based on operation type
			if (queryParams.contains("uploads")) {
				co_await self->handleMultipartStart(self, req, response, bucket, object);
			} else if (queryParams.contains("uploadId")) {
				if (queryParams.contains("partNumber")) {
					co_await self->handleUploadPart(self, req, response, bucket, object, queryParams);
				} else if (req->verb == "POST") {
					co_await self->handleMultipartComplete(self, req, response, bucket, object, queryParams);
				} else if (req->verb == "DELETE") {
					co_await self->handleMultipartAbort(self, req, response, bucket, object, queryParams);
				} else {
					self->sendError(
					    response, HTTP::HTTP_STATUS_CODE_BAD_GATEWAY, "InvalidRequest", "Unknown multipart operation");
				}
			} else if (queryParams.contains("tagging")) {
				if (req->verb == "PUT") {
					co_await self->handlePutObjectTags(self, req, response, bucket, object);
				} else if (req->verb == "GET") {
					co_await self->handleGetObjectTags(self, req, response, bucket, object);
				} else {
					self->sendError(response,
					                HTTP::HTTP_STATUS_CODE_BAD_GATEWAY,
					                "MethodNotAllowed",
					                "Method not allowed for tagging");
				}
			} else if (queryParams.contains("list-type") || (req->verb == "GET" && object.empty())) {
				// ListObjects operation (when GET request to bucket)
				co_await self->handleListObjects(self, req, response, bucket, queryParams);
			} else if (object.empty()) {
				// Bucket-level operations
				if (req->verb == "HEAD") {
					co_await self->handleHeadBucket(self, req, response, bucket);
				} else if (req->verb == "PUT") {
					co_await self->handlePutBucket(self, req, response, bucket);
				} else {
					self->sendError(response,
					                HTTP::HTTP_STATUS_CODE_BAD_GATEWAY,
					                "MethodNotAllowed",
					                "Bucket operation not supported");
				}
			} else {
				// Basic object operations
				if (req->verb == "PUT") {
					co_await self->handlePutObject(self, req, response, bucket, object);
				} else if (req->verb == "GET") {
					co_await self->handleGetObject(self, req, response, bucket, object);
				} else if (req->verb == "DELETE") {
					co_await self->handleDeleteObject(self, req, response, bucket, object);
				} else if (req->verb == "HEAD") {
					co_await self->handleHeadObject(self, req, response, bucket, object);
				} else {
					self->sendError(
					    response, HTTP::HTTP_STATUS_CODE_BAD_GATEWAY, "MethodNotAllowed", "Method not supported");
				}
			}

		} catch (Error& e) {
			TraceEvent(SevError, "MockS3RequestError").error(e).detail("Resource", req->resource);
			self->sendError(response, 500, "InternalError", "Internal server error");
		}
	}

	void parseS3Request(const std::string& resource,
	                    std::string& bucket,
	                    std::string& object,
	                    std::map<std::string, std::string>& queryParams) {

		// Split resource into path and query string
		size_t queryPos = resource.find('?');
		std::string path = (queryPos != std::string::npos) ? resource.substr(0, queryPos) : resource;
		std::string query = (queryPos != std::string::npos) ? resource.substr(queryPos + 1) : "";

		// Parse path: /bucket/object (like real S3)
		if (path.size() > 1) {
			path = path.substr(1); // Remove leading /
			size_t slashPos = path.find('/');
			if (slashPos != std::string::npos) {
				bucket = path.substr(0, slashPos);
				object = path.substr(slashPos + 1);
			} else {
				bucket = path;
				object = "";
			}
		}

		// Parse query parameters
		if (!query.empty()) {
			std::regex paramRegex("([^&=]+)=?([^&]*)");
			std::sregex_iterator iter(query.begin(), query.end(), paramRegex);
			std::sregex_iterator end;

			for (; iter != end; ++iter) {
				std::string key = iter->str(1);
				std::string value = iter->str(2);
				// URL decode the parameter value
				queryParams[key] = HTTP::urlDecode(value);
			}
		}

		// MockS3Server handles S3 HTTP requests where bucket is always the first path component
		// For bucket operations: HEAD /bucket_name
		// For object operations: HEAD /bucket_name/object_path
		if (bucket.empty()) {
			TraceEvent(SevWarn, "MockS3MissingBucketInPath").detail("Resource", resource).detail("QueryString", query);
			throw backup_invalid_url();
		}
		// bucket and object become paths under persistenceDir; don't let either escape it.
		// A leading slash in object is harmless (it's appended after a '/'), so skip it.
		const std::string objectPath = object.starts_with('/') ? object.substr(1) : object;
		if (bucket == "." || bucket == ".." || !relativePathIsContained(objectPath)) {
			TraceEvent(SevWarn, "MockS3InvalidPath").detail("Resource", resource);
			throw backup_invalid_url();
		}

		TraceEvent("MockS3ParsedPath")
		    .detail("OriginalResource", resource)
		    .detail("Bucket", bucket)
		    .detail("Object", object)
		    .detail("QueryString", query);
	}

	// Parse HTTP Range header: "bytes=start-end"
	// Returns true if parsing succeeded, false otherwise
	// Sets rangeStart and rangeEnd to the parsed values
	static bool parseRangeHeader(const std::string& rangeHeader, int64_t& rangeStart, int64_t& rangeEnd) {
		if (rangeHeader.empty()) {
			return false;
		}

		// Check for "bytes=" prefix
		if (rangeHeader.substr(0, 6) != "bytes=") {
			return false;
		}

		std::string range = rangeHeader.substr(6);
		size_t dashPos = range.find('-');
		if (dashPos == std::string::npos) {
			return false;
		}

		try {
			rangeStart = std::stoll(range.substr(0, dashPos));
			std::string endStr = range.substr(dashPos + 1);
			if (endStr.empty()) {
				// Open-ended range (e.g., "bytes=100-")
				rangeEnd = -1; // Indicates open-ended
			} else {
				rangeEnd = std::stoll(endStr);
			}
			return true;
		} catch (...) {
			return false;
		}
	}

	// Multipart Upload Operations
	static Future<Void> handleMultipartStart(MockS3ServerImpl* self,
	                                         Reference<HTTP::IncomingRequest> req,
	                                         Reference<HTTP::OutgoingResponse> response,
	                                         std::string bucket,
	                                         std::string object) {

		TraceEvent("MockS3MultipartStart").detail("Bucket", bucket).detail("Object", object);

		// A retry of the same initiation can reuse its upload ID. A different token must
		// create a separate upload, even when the object key is the same.
		auto token = req->data.headers.find("x-amz-meta-fdb-multipart-upload-token");
		std::string existingUploadId;
		for (const auto& pair : getGlobalStorage().multipartUploads) {
			if (pair.second.bucket == bucket && pair.second.object == object &&
			    (token == req->data.headers.end() || (pair.second.metadata.contains(token->first) &&
			                                          pair.second.metadata.at(token->first) == token->second))) {
				existingUploadId = pair.first;
				TraceEvent("MockS3MultipartStartIdempotent")
				    .detail("Bucket", bucket)
				    .detail("Object", object)
				    .detail("ExistingUploadId", existingUploadId);
				break;
			}
		}

		std::string uploadId;
		if (!existingUploadId.empty()) {
			uploadId = existingUploadId;
			// No need to persist - already exists and was persisted on first creation
		} else {
			MultipartUpload upload(bucket, object);
			if (token != req->data.headers.end()) {
				upload.metadata[token->first] = token->second;
			}
			uploadId = upload.uploadId;
			getGlobalStorage().multipartUploads[uploadId] = std::move(upload);
			TraceEvent("MockS3MultipartStarted").detail("UploadId", uploadId);

			// Persist only the newly created upload
			if (getGlobalStorage().persistenceEnabled) {
				co_await persistMultipartState(uploadId);
			}
		}

		// Generate XML response
		std::string xml = format("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
		                         "<InitiateMultipartUploadResult>\n"
		                         "  <Bucket>%s</Bucket>\n"
		                         "  <Key>%s</Key>\n"
		                         "  <UploadId>%s</UploadId>\n"
		                         "</InitiateMultipartUploadResult>",
		                         bucket.c_str(),
		                         object.c_str(),
		                         uploadId.c_str());

		self->sendXMLResponse(response, 200, xml);
	}

	static Future<Void> handleUploadPart(MockS3ServerImpl* self,
	                                     Reference<HTTP::IncomingRequest> req,
	                                     Reference<HTTP::OutgoingResponse> response,
	                                     std::string bucket,
	                                     std::string object,
	                                     std::map<std::string, std::string> queryParams) {

		std::string uploadId = queryParams.at("uploadId");
		int partNumber = std::stoi(queryParams.at("partNumber"));

		TraceEvent("MockS3UploadPart")
		    .detail("UploadId", uploadId)
		    .detail("PartNumber", partNumber)
		    .detail("ContentLength", req->data.contentLen)
		    .detail("ActualContentSize", req->data.content.size())
		    .detail("ContentPreview",
		            !req->data.content.empty()
		                ? req->data.content.substr(0, std::min((size_t)20, req->data.content.size()))
		                : "EMPTY");

		auto uploadIter = getGlobalStorage().multipartUploads.find(uploadId);
		if (uploadIter == getGlobalStorage().multipartUploads.end()) {
			self->sendError(response, HTTP::HTTP_STATUS_CODE_NOT_FOUND, "NoSuchUpload", "Upload not found");
			co_return;
		}

		// Store part data
		std::string etag = ObjectData::generateETag(req->data.content);
		uploadIter->second.parts[partNumber] = { etag, req->data.content };

		// Persist multipart state (includes all parts)
		if (getGlobalStorage().persistenceEnabled) {
			co_await persistMultipartState(uploadId);
		}

		// Return ETag in response
		response->code = 200;
		response->data.headers["ETag"] = etag;
		response->data.contentLen = 0;
		response->data.content->discardAll(); // Clear existing content

		TraceEvent("MockS3PartUploaded")
		    .detail("UploadId", uploadId)
		    .detail("PartNumber", partNumber)
		    .detail("ETag", etag);
	}

	static Future<Void> handleMultipartComplete(MockS3ServerImpl* self,
	                                            Reference<HTTP::IncomingRequest> req,
	                                            Reference<HTTP::OutgoingResponse> response,
	                                            std::string bucket,
	                                            std::string object,
	                                            std::map<std::string, std::string> queryParams) {

		std::string uploadId = queryParams.at("uploadId");

		TraceEvent("MockS3MultipartComplete").detail("UploadId", uploadId);

		auto uploadIter = getGlobalStorage().multipartUploads.find(uploadId);
		if (uploadIter == getGlobalStorage().multipartUploads.end()) {
			self->sendError(response, HTTP::HTTP_STATUS_CODE_NOT_FOUND, "NoSuchUpload", "Upload not found");
			co_return;
		}

		// Combine all parts in order
		std::string combinedContent;
		for (auto& part : uploadIter->second.parts) {
			combinedContent += part.second.second;
		}

		TraceEvent("MockS3MultipartDebug")
		    .detail("UploadId", uploadId)
		    .detail("PartsCount", uploadIter->second.parts.size())
		    .detail("CombinedSize", combinedContent.size())
		    .detail("CombinedPreview",
		            !combinedContent.empty() ? combinedContent.substr(0, std::min((size_t)20, combinedContent.size()))
		                                     : "EMPTY");

		// Create final object. A rejected completion leaves the upload in place. No co_await between the
		// preconditions check and the store, so the compare-and-swap is atomic.
		int precondition = getGlobalStorage().checkWritePreconditions(bucket, object, req->data.headers);
		if (precondition == HTTP::HTTP_STATUS_CODE_NOT_FOUND) {
			self->sendError(response, HTTP::HTTP_STATUS_CODE_NOT_FOUND, "NoSuchKey", "Object not found");
			co_return;
		}
		if (precondition != 0) {
			self->sendError(response,
			                HTTP::HTTP_STATUS_CODE_PRECONDITION_FAILED,
			                "PreconditionFailed",
			                "At least one of the pre-conditions you specified did not hold");
			co_return;
		}
		if (getGlobalStorage().wouldRejectOverwrite(bucket, object, combinedContent)) {
			self->sendError(response,
			                HTTP::HTTP_STATUS_CODE_PRECONDITION_FAILED,
			                "PreconditionFailed",
			                "Object already exists with different content");
			co_return;
		}
		ObjectData obj(combinedContent);
		obj.headers = uploadIter->second.metadata;
		getGlobalStorage().buckets[bucket][object] = std::move(obj);

		TraceEvent("MockS3MultipartFinalObject")
		    .detail("UploadId", uploadId)
		    .detail("StoredSize", getGlobalStorage().buckets[bucket][object].content.size())
		    .detail("StoredPreview",
		            !getGlobalStorage().buckets[bucket][object].content.empty()
		                ? getGlobalStorage().buckets[bucket][object].content.substr(
		                      0, std::min((size_t)20, getGlobalStorage().buckets[bucket][object].content.size()))
		                : "EMPTY");

		// Persist final object
		if (getGlobalStorage().persistenceEnabled) {
			co_await persistObject(bucket, object);
		}

		// Clean up multipart upload (in-memory and persisted)
		getGlobalStorage().multipartUploads.erase(uploadId);
		if (getGlobalStorage().persistenceEnabled) {
			co_await deletePersistedMultipart(uploadId);
		}

		// Generate completion XML response
		std::string xml = format("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
		                         "<CompleteMultipartUploadResult>\n"
		                         "  <Bucket>%s</Bucket>\n"
		                         "  <Key>%s</Key>\n"
		                         "  <ETag>%s</ETag>\n"
		                         "</CompleteMultipartUploadResult>",
		                         bucket.c_str(),
		                         object.c_str(),
		                         getGlobalStorage().buckets[bucket][object].etag.c_str());

		self->sendXMLResponse(response, 200, xml);

		TraceEvent("MockS3MultipartCompleted").detail("UploadId", uploadId).detail("FinalSize", combinedContent.size());
	}

	static Future<Void> handleMultipartAbort(MockS3ServerImpl* self,
	                                         Reference<HTTP::IncomingRequest> req,
	                                         Reference<HTTP::OutgoingResponse> response,
	                                         std::string bucket,
	                                         std::string object,
	                                         std::map<std::string, std::string> queryParams) {

		std::string uploadId = queryParams.at("uploadId");

		TraceEvent("MockS3MultipartAbort").detail("UploadId", uploadId);

		auto uploadIter = getGlobalStorage().multipartUploads.find(uploadId);
		if (uploadIter == getGlobalStorage().multipartUploads.end()) {
			self->sendError(response, HTTP::HTTP_STATUS_CODE_NOT_FOUND, "NoSuchUpload", "Upload not found");
			co_return;
		}

		// Remove multipart upload (in-memory and persisted)
		getGlobalStorage().multipartUploads.erase(uploadId);
		if (getGlobalStorage().persistenceEnabled) {
			co_await deletePersistedMultipart(uploadId);
		}

		response->code = 204; // No Content
		response->data.contentLen = 0;
		response->data.content->discardAll(); // Clear existing content

		TraceEvent("MockS3MultipartAborted").detail("UploadId", uploadId);
	}

	// Object Tagging Operations
	static Future<Void> handlePutObjectTags(MockS3ServerImpl* self,
	                                        Reference<HTTP::IncomingRequest> req,
	                                        Reference<HTTP::OutgoingResponse> response,
	                                        std::string bucket,
	                                        std::string object) {

		TraceEvent("MockS3PutObjectTags")
		    .detail("Bucket", bucket)
		    .detail("Object", object)
		    .detail("TagsXML", req->data.content);

		auto bucketIter = getGlobalStorage().buckets.find(bucket);
		if (bucketIter == getGlobalStorage().buckets.end()) {
			self->sendError(response, HTTP::HTTP_STATUS_CODE_NOT_FOUND, "NoSuchBucket", "Bucket not found");
			return Void();
		}

		auto objectIter = bucketIter->second.find(object);
		if (objectIter == bucketIter->second.end()) {
			self->sendError(response, HTTP::HTTP_STATUS_CODE_NOT_FOUND, "NoSuchKey", "Object not found");
			return Void();
		}

		// Parse tags XML (simplified parser)
		std::map<std::string, std::string> tags = self->parseTagsXML(req->data.content);
		objectIter->second.tags = tags;

		response->code = 200;
		response->data.contentLen = 0;
		response->data.content->discardAll(); // Clear existing content

		TraceEvent("MockS3ObjectTagsSet")
		    .detail("Bucket", bucket)
		    .detail("Object", object)
		    .detail("TagCount", tags.size());

		return Void();
	}

	static Future<Void> handleGetObjectTags(MockS3ServerImpl* self,
	                                        Reference<HTTP::IncomingRequest> req,
	                                        Reference<HTTP::OutgoingResponse> response,
	                                        std::string bucket,
	                                        std::string object) {

		TraceEvent("MockS3GetObjectTags").detail("Bucket", bucket).detail("Object", object);

		auto bucketIter = getGlobalStorage().buckets.find(bucket);
		if (bucketIter == getGlobalStorage().buckets.end()) {
			self->sendError(response, HTTP::HTTP_STATUS_CODE_NOT_FOUND, "NoSuchBucket", "Bucket not found");
			return Void();
		}

		auto objectIter = bucketIter->second.find(object);
		if (objectIter == bucketIter->second.end()) {
			self->sendError(response, HTTP::HTTP_STATUS_CODE_NOT_FOUND, "NoSuchKey", "Object not found");
			return Void();
		}

		// Generate tags XML response
		std::string xml = self->generateTagsXML(objectIter->second.tags);
		self->sendXMLResponse(response, 200, xml);

		TraceEvent("MockS3ObjectTagsRetrieved")
		    .detail("Bucket", bucket)
		    .detail("Object", object)
		    .detail("TagCount", objectIter->second.tags.size());

		return Void();
	}

	// Basic Object Operations
	static Future<Void> handlePutObject(MockS3ServerImpl* self,
	                                    Reference<HTTP::IncomingRequest> req,
	                                    Reference<HTTP::OutgoingResponse> response,
	                                    std::string bucket,
	                                    std::string object) {

		TraceEvent("MockS3PutObject_Debug")
		    .detail("Bucket", bucket)
		    .detail("Object", object)
		    .detail("ContentLength", req->data.contentLen)
		    .detail("ContentSize", req->data.content.size())
		    .detail("ContentPreview", req->data.content.substr(0, std::min(100, (int)req->data.content.size())));

		ObjectData obj(req->data.content);
		// No co_await between this check and the store below, so the compare-and-swap is atomic.
		int precondition = getGlobalStorage().checkWritePreconditions(bucket, object, req->data.headers);
		if (precondition == HTTP::HTTP_STATUS_CODE_NOT_FOUND) {
			self->sendError(response, HTTP::HTTP_STATUS_CODE_NOT_FOUND, "NoSuchKey", "Object not found");
			co_return;
		}
		if (precondition != 0) {
			self->sendError(response,
			                HTTP::HTTP_STATUS_CODE_PRECONDITION_FAILED,
			                "PreconditionFailed",
			                "At least one of the pre-conditions you specified did not hold");
			co_return;
		}
		if (getGlobalStorage().wouldRejectOverwrite(bucket, object, obj.content)) {
			self->sendError(response,
			                HTTP::HTTP_STATUS_CODE_PRECONDITION_FAILED,
			                "PreconditionFailed",
			                "Object already exists with different content");
			co_return;
		}
		std::string etag = obj.etag;
		getGlobalStorage().buckets[bucket][object] = std::move(obj);

		TraceEvent("MockS3PutObject_Stored")
		    .detail("Bucket", bucket)
		    .detail("Object", object)
		    .detail("ETag", etag)
		    .detail("StoredSize", getGlobalStorage().buckets[bucket][object].content.size());

		// Persist object to disk
		if (getGlobalStorage().persistenceEnabled) {
			co_await persistObject(bucket, object);
		}

		response->code = 200;
		response->data.headers["ETag"] = etag;
		response->data.contentLen = 0;
		// Don't create UnsentPacketQueue for empty responses - let HTTP server handle it

		TraceEvent("MockS3PutObject_Response")
		    .detail("Bucket", bucket)
		    .detail("Object", object)
		    .detail("ResponseCode", response->code)
		    .detail("ContentLen", response->data.contentLen)
		    .detail("HasContent", response->data.content != nullptr);
	}

	static Future<Void> handleGetObject(MockS3ServerImpl* self,
	                                    Reference<HTTP::IncomingRequest> req,
	                                    Reference<HTTP::OutgoingResponse> response,
	                                    std::string bucket,
	                                    std::string object) {

		auto bucketIter = getGlobalStorage().buckets.find(bucket);
		if (bucketIter == getGlobalStorage().buckets.end()) {
			self->sendError(response, HTTP::HTTP_STATUS_CODE_NOT_FOUND, "NoSuchBucket", "Bucket not found");
			return Void();
		}

		auto objectIter = bucketIter->second.find(object);
		if (objectIter == bucketIter->second.end()) {
			self->sendError(response, HTTP::HTTP_STATUS_CODE_NOT_FOUND, "NoSuchKey", "Object not found");
			return Void();
		}

		std::string content = objectIter->second.content;
		std::string etag = objectIter->second.etag;
		std::string contentMD5 = HTTP::computeMD5Sum(content);

		// Handle HTTP Range header for partial content requests
		// This is essential for AsyncFileEncrypted to read encrypted blocks correctly
		int64_t rangeStart = 0;
		int64_t rangeEnd = static_cast<int64_t>(content.size() - 1);
		bool isRangeRequest = false;

		auto rangeHeader = req->data.headers.find("Range");
		if (rangeHeader != req->data.headers.end()) {
			int64_t parsedStart, parsedEnd;
			if (parseRangeHeader(rangeHeader->second, parsedStart, parsedEnd)) {
				rangeStart = parsedStart;
				if (parsedEnd == -1) {
					// Open-ended range (e.g., "bytes=100-")
					rangeEnd = static_cast<int64_t>(content.size() - 1);
				} else {
					rangeEnd = parsedEnd;
				}
				// Clamp range to actual content size
				int64_t contentSize = static_cast<int64_t>(content.size() - 1);
				rangeEnd = std::min(rangeEnd, contentSize);
				rangeStart = std::min(rangeStart, contentSize);
				if (rangeStart <= rangeEnd) {
					isRangeRequest = true;
				}
			}
		}

		// Extract the requested range
		std::string responseContent;
		if (isRangeRequest && rangeStart <= rangeEnd) {
			responseContent =
			    content.substr(static_cast<size_t>(rangeStart), static_cast<size_t>(rangeEnd - rangeStart + 1));
			response->code = 206; // Partial Content
			response->data.headers["Content-Range"] =
			    format("bytes %lld-%lld/%zu", rangeStart, rangeEnd, content.size());
			// For range requests, calculate MD5 of the partial content, not full content
			contentMD5 = HTTP::computeMD5Sum(responseContent);
		} else {
			responseContent = content;
			response->code = 200;
		}

		response->data.headers["ETag"] = etag;
		response->data.headers["Content-Type"] = "binary/octet-stream";
		response->data.headers["Content-MD5"] = contentMD5;

		// Write content to response
		response->data.contentLen = responseContent.size();
		response->data.headers["Content-Length"] = std::to_string(responseContent.size());
		response->data.content->discardAll(); // Clear existing content

		if (!responseContent.empty()) {
			// Use the correct approach: getWriteBuffer from the UnsentPacketQueue
			PacketBuffer* buffer = response->data.content->getWriteBuffer(responseContent.size());
			PacketWriter pw(buffer, nullptr, Unversioned());
			pw.serializeBytes(responseContent);
			pw.finish();
		}

		TraceEvent("MockS3GetObjectComplete")
		    .detail("Bucket", bucket)
		    .detail("Object", object)
		    .detail("ResponseCode", response->code)
		    .detail("ResponseSize", responseContent.size());

		return Void();
	}

	static Future<Void> handleDeleteObject(MockS3ServerImpl* self,
	                                       Reference<HTTP::IncomingRequest> req,
	                                       Reference<HTTP::OutgoingResponse> response,
	                                       std::string bucket,
	                                       std::string object) {

		TraceEvent("MockS3DeleteObject").detail("Bucket", bucket).detail("Object", object);

		auto bucketIter = getGlobalStorage().buckets.find(bucket);
		if (bucketIter != getGlobalStorage().buckets.end()) {
			bucketIter->second.erase(object);
		}

		// Delete persisted object
		if (getGlobalStorage().persistenceEnabled) {
			co_await deletePersistedObject(bucket, object);
		}

		response->code = 204; // No Content
		response->data.contentLen = 0;
		response->data.content->discardAll(); // Clear existing content

		TraceEvent("MockS3ObjectDeleted").detail("Bucket", bucket).detail("Object", object);
	}

	static Future<Void> handleHeadObject(MockS3ServerImpl* self,
	                                     Reference<HTTP::IncomingRequest> req,
	                                     Reference<HTTP::OutgoingResponse> response,
	                                     std::string bucket,
	                                     std::string object) {

		auto bucketIter = getGlobalStorage().buckets.find(bucket);
		if (bucketIter == getGlobalStorage().buckets.end()) {
			TraceEvent("MockS3HeadObjectNoBucket")
			    .detail("Bucket", bucket)
			    .detail("Object", object)
			    .detail("AvailableBuckets", getGlobalStorage().buckets.size());
			self->sendError(response, HTTP::HTTP_STATUS_CODE_NOT_FOUND, "NoSuchBucket", "Bucket not found");
			return Void();
		}

		auto objectIter = bucketIter->second.find(object);
		if (objectIter == bucketIter->second.end()) {
			TraceEvent("MockS3HeadObjectNoObject")
			    .detail("Bucket", bucket)
			    .detail("Object", object)
			    .detail("ObjectsInBucket", bucketIter->second.size());
			self->sendError(response, HTTP::HTTP_STATUS_CODE_NOT_FOUND, "NoSuchKey", "Object not found");
			return Void();
		}

		const ObjectData& obj = objectIter->second;
		std::string etag = obj.etag;
		size_t contentSize = obj.content.size();
		std::string preview = contentSize > 0 ? obj.content.substr(0, std::min((size_t)20, contentSize)) : "EMPTY";

		TraceEvent("MockS3HeadObjectFound")
		    .detail("Bucket", bucket)
		    .detail("Object", object)
		    .detail("Size", contentSize)
		    .detail("Preview", preview);

		response->code = 200;
		response->data.headers["ETag"] = etag;
		response->data.headers["Content-Length"] = std::to_string(contentSize);
		response->data.headers["Content-Type"] = "binary/octet-stream";
		for (const auto& header : obj.headers) {
			response->data.headers[header.first] = header.second;
		}
		// HEAD requests need contentLen set to actual size for headers
		response->data.contentLen = contentSize; // This controls ResponseContentSize in HTTP logs

		return Void();
	}

	// S3 ListObjects Operation
	static Future<Void> handleListObjects(MockS3ServerImpl* self,
	                                      Reference<HTTP::IncomingRequest> req,
	                                      Reference<HTTP::OutgoingResponse> response,
	                                      std::string bucket,
	                                      std::map<std::string, std::string> queryParams) {

		TraceEvent("MockS3ListObjects").detail("Bucket", bucket).detail("QueryParamCount", queryParams.size());

		// Get query parameters for listing
		std::string prefix = queryParams.contains("prefix") ? queryParams.at("prefix") : "";
		std::string delimiter = queryParams.contains("delimiter") ? queryParams.at("delimiter") : "";
		std::string marker = queryParams.contains("marker") ? queryParams.at("marker") : "";
		std::string continuationToken =
		    queryParams.contains("continuation-token") ? queryParams.at("continuation-token") : "";
		int maxKeys = queryParams.contains("max-keys") ? std::stoi(queryParams.at("max-keys")) : 1000;

		TraceEvent("MockS3ListObjectsDebug")
		    .detail("Bucket", bucket)
		    .detail("Prefix", prefix)
		    .detail("Delimiter", delimiter)
		    .detail("Marker", marker)
		    .detail("ContinuationToken", continuationToken)
		    .detail("MaxKeys", maxKeys);

		// Find bucket
		auto bucketIter = getGlobalStorage().buckets.find(bucket);
		if (bucketIter == getGlobalStorage().buckets.end()) {
			self->sendError(response, HTTP::HTTP_STATUS_CODE_NOT_FOUND, "NoSuchBucket", "Bucket not found");
			return Void();
		}

		// Collect all matching objects first
		std::vector<std::pair<std::string, const ObjectData*>> matchingObjects;
		for (const auto& objectPair : bucketIter->second) {
			const std::string& objectName = objectPair.first;
			const ObjectData& objectData = objectPair.second;

			// Apply prefix filter
			if (!prefix.empty() && objectName.find(prefix) != 0) {
				continue;
			}

			matchingObjects.push_back({ objectName, &objectData });
		}

		// Sort objects by name for consistent pagination
		std::sort(matchingObjects.begin(), matchingObjects.end());

		// Find starting point for pagination
		size_t startIndex = 0;
		if (!marker.empty()) {
			for (size_t i = 0; i < matchingObjects.size(); i++) {
				if (matchingObjects[i].first > marker) {
					startIndex = i;
					break;
				}
			}
		} else if (!continuationToken.empty()) {
			// Simple continuation token implementation (just use the last object name)
			for (size_t i = 0; i < matchingObjects.size(); i++) {
				if (matchingObjects[i].first > continuationToken) {
					startIndex = i;
					break;
				}
			}
		}

		// Build list of objects for this page
		std::string xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListBucketResult>\n";
		xml += "<Name>" + bucket + "</Name>\n";
		xml += "<Prefix>" + prefix + "</Prefix>\n";
		xml += "<MaxKeys>" + std::to_string(maxKeys) + "</MaxKeys>\n";

		if (!marker.empty()) {
			xml += "<Marker>" + marker + "</Marker>\n";
		}

		int count = 0;
		std::string lastKey;
		size_t totalMatching = matchingObjects.size();

		for (size_t i = startIndex; i < matchingObjects.size() && count < maxKeys; i++) {
			const std::string& objectName = matchingObjects[i].first;
			const ObjectData* objectData = matchingObjects[i].second;

			xml += "<Contents>\n";
			xml += "<Key>" + objectName + "</Key>\n";
			xml += "<LastModified>" + std::to_string((int64_t)objectData->lastModified) + "</LastModified>\n";
			xml += "<ETag>" + objectData->etag + "</ETag>\n";
			xml += "<Size>" + std::to_string(objectData->content.size()) + "</Size>\n";
			xml += "<StorageClass>STANDARD</StorageClass>\n";
			xml += "</Contents>\n";

			lastKey = objectName;
			count++;
		}

		// Determine if there are more results
		bool isTruncated = (startIndex + count) < totalMatching;
		xml += "<IsTruncated>" + std::string(isTruncated ? "true" : "false") + "</IsTruncated>\n";

		if (isTruncated && !lastKey.empty()) {
			xml += "<NextMarker>" + lastKey + "</NextMarker>\n";
		}

		xml += "</ListBucketResult>";

		self->sendXMLResponse(response, 200, xml);

		TraceEvent("MockS3ListObjectsCompleted")
		    .detail("Bucket", bucket)
		    .detail("Prefix", prefix)
		    .detail("ObjectCount", count)
		    .detail("StartIndex", startIndex)
		    .detail("TotalMatching", totalMatching)
		    .detail("IsTruncated", isTruncated)
		    .detail("NextMarker", isTruncated ? lastKey : "");

		return Void();
	}

	// S3 Bucket Operations
	static Future<Void> handleHeadBucket(MockS3ServerImpl* self,
	                                     Reference<HTTP::IncomingRequest> req,
	                                     Reference<HTTP::OutgoingResponse> response,
	                                     std::string bucket) {

		TraceEvent("MockS3HeadBucket").detail("Bucket", bucket);

		// Ensure bucket exists in our storage (implicit creation like real S3)
		if (getGlobalStorage().buckets.find(bucket) == getGlobalStorage().buckets.end()) {
			getGlobalStorage().buckets[bucket] = std::map<std::string, ObjectData>();
		}

		response->code = 200;
		response->data.headers["Content-Type"] = "application/xml";
		response->data.contentLen = 0;
		response->data.content->discardAll(); // Clear existing content

		TraceEvent("MockS3BucketHead").detail("Bucket", bucket);

		return Void();
	}

	static Future<Void> handlePutBucket(MockS3ServerImpl* self,
	                                    Reference<HTTP::IncomingRequest> req,
	                                    Reference<HTTP::OutgoingResponse> response,
	                                    std::string bucket) {

		TraceEvent("MockS3PutBucket").detail("Bucket", bucket);

		// Ensure bucket exists in our storage (implicit creation)
		if (getGlobalStorage().buckets.find(bucket) == getGlobalStorage().buckets.end()) {
			getGlobalStorage().buckets[bucket] = std::map<std::string, ObjectData>();
		}

		response->code = 200;
		response->data.headers["Content-Type"] = "application/xml";
		response->data.contentLen = 0;
		response->data.content->discardAll(); // Clear existing content

		TraceEvent("MockS3BucketCreated").detail("Bucket", bucket);

		return Void();
	}

	// Utility Methods

	void sendError(Reference<HTTP::OutgoingResponse> response,
	               int code,
	               const std::string& errorCode,
	               const std::string& message) {

		TraceEvent("MockS3Error").detail("Code", code).detail("ErrorCode", errorCode).detail("Message", message);

		std::string xml = format("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
		                         "<Error>\n"
		                         "  <Code>%s</Code>\n"
		                         "  <Message>%s</Message>\n"
		                         "</Error>",
		                         errorCode.c_str(),
		                         message.c_str());

		sendXMLResponse(response, code, xml);
	}

	void sendXMLResponse(Reference<HTTP::OutgoingResponse> response, int code, const std::string& xml) {
		TraceEvent("MockS3SendXMLResponse_Start")
		    .detail("Code", code)
		    .detail("XMLSize", xml.size())
		    .detail("XMLPreview", !xml.empty() ? xml.substr(0, std::min((size_t)50, xml.size())) : "EMPTY");

		response->code = code;
		response->data.headers["Content-Type"] = "application/xml";
		response->data.headers["Content-Length"] = std::to_string(xml.size());
		response->data.headers["Content-MD5"] = HTTP::computeMD5Sum(xml);

		// Actually put the XML content into the response
		if (xml.empty()) {
			response->data.contentLen = 0;
			TraceEvent("MockS3SendXMLResponse_Empty").detail("ResponseCode", response->code);
		} else {
			// Use the existing content queue instead of creating a new one
			// This prevents memory management issues and potential canBeSet() failures
			size_t contentSize = xml.size();
			response->data.contentLen = contentSize;

			// Clear any existing content and write the XML
			response->data.content->discardAll();
			PacketBuffer* buffer = response->data.content->getWriteBuffer(contentSize);
			PacketWriter pw(buffer, nullptr, Unversioned());
			pw.serializeBytes(xml);
			pw.finish();
		}

		TraceEvent("MockS3SendXMLResponse_Complete")
		    .detail("FinalCode", response->code)
		    .detail("FinalContentLen", response->data.contentLen)
		    .detail("XMLSize", xml.size());
	}

	std::map<std::string, std::string> parseTagsXML(const std::string& xml) {
		std::map<std::string, std::string> tags;

		// Simplified XML parsing for tags - this would need a proper XML parser in production
		std::regex tagRegex("<Tag><Key>([^<]+)</Key><Value>([^<]*)</Value></Tag>");
		std::sregex_iterator iter(xml.begin(), xml.end(), tagRegex);
		std::sregex_iterator end;

		for (; iter != end; ++iter) {
			std::string key = iter->str(1);
			std::string value = iter->str(2);
			tags[key] = value;

			TraceEvent("MockS3ParsedTag").detail("Key", key).detail("Value", value);
		}

		return tags;
	}

	std::string generateTagsXML(const std::map<std::string, std::string>& tags) {
		std::string xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Tagging><TagSet>";

		for (const auto& tag : tags) {
			xml += "<Tag><Key>" + tag.first + "</Key><Value>" + tag.second + "</Value></Tag>";
		}

		xml += "</TagSet></Tagging>";
		return xml;
	}
};

// Global registry to track registered servers and avoid conflicts
static std::map<std::string, bool> registeredServers;

// Process a Mock S3 request directly (for wrapping/chaos injection)
Future<Void> processMockS3Request(Reference<HTTP::IncomingRequest> req, Reference<HTTP::OutgoingResponse> response) {
	static MockS3ServerImpl serverInstance;
	return MockS3ServerImpl::handleRequest(&serverInstance, req, response);
}

// Request Handler Implementation - Each handler instance works with global storage
Future<Void> MockS3RequestHandler::handleRequest(Reference<HTTP::IncomingRequest> req,
                                                 Reference<HTTP::OutgoingResponse> response) {
	// Guard against calling virtual functions during destruction
	if (destructing.load()) {
		TraceEvent(SevWarn, "MockS3RequestHandler_DestructingGuard")
		    .detail("Method", "handleRequest")
		    .detail("Resource", req->resource);
		return Void();
	}

	return processMockS3Request(req, response);
}

Reference<HTTP::IRequestHandler> MockS3RequestHandler::clone() {
	// Guard against calling virtual functions during destruction
	if (destructing.load()) {
		TraceEvent(SevWarn, "MockS3RequestHandler_DestructingGuard").detail("Method", "clone");
		// Return nullptr - caller must handle this gracefully
		return Reference<HTTP::IRequestHandler>();
	}
	return makeReference<MockS3RequestHandler>();
}

// Safe server registration that prevents conflicts (internal implementation)
Future<Void> registerMockS3Server_impl(std::string ip, std::string port) {
	std::string serverKey = ip + ":" + port; // State variable before any early returns

	// DIAGNOSTIC: Enhanced registration logging
	TraceEvent("MockS3ServerDiagnostic")
	    .detail("Phase", "Registration Start")
	    .detail("IP", ip)
	    .detail("Port", port)
	    .detail("ServerKey", serverKey)
	    .detail("IsSimulated", g_network->isSimulated())
	    .detail("AlreadyRegistered", registeredServers.contains(serverKey));

	// Check if server is already registered
	if (registeredServers.contains(serverKey)) {
		TraceEvent(SevWarn, "MockS3ServerAlreadyRegistered").detail("Address", serverKey);
		co_return;
	}

	try {
		// Enable persistence BEFORE registering the server to prevent race conditions
		// where requests arrive before persistence is configured
		if (!getGlobalStorage().persistenceEnabled) {
			std::string persistenceDir = "simfdb/mocks3";
			enableMockS3Persistence(persistenceDir);
			TraceEvent("MockS3ServerPersistenceEnabled")
			    .detail("Address", serverKey)
			    .detail("PersistenceDir", persistenceDir);

			// Load any previously persisted state (for crash recovery in simulation)
			co_await loadMockS3PersistedStateFuture();
		}

		TraceEvent("MockS3ServerDiagnostic")
		    .detail("Phase", "Calling registerSimHTTPServer")
		    .detail("Address", serverKey);

		co_await g_simulator->registerSimHTTPServer(ip, port, makeReference<MockS3RequestHandler>());
		registeredServers[serverKey] = true;

		TraceEvent("MockS3ServerRegistered").detail("Address", serverKey).detail("Success", true);

		TraceEvent("MockS3ServerDiagnostic")
		    .detail("Phase", "Registration Complete")
		    .detail("Address", serverKey)
		    .detail("TotalRegistered", registeredServers.size());
	} catch (Error& e) {
		TraceEvent(SevError, "MockS3ServerRegistrationFailed").error(e).detail("Address", serverKey);
		throw;
	}
}

// Public Interface Implementation
Future<Void> startMockS3Server(NetworkAddress listenAddress) {
	TraceEvent("MockS3ServerStarting").detail("ListenAddress", listenAddress.toString());

	try {
		TraceEvent("MockS3ServerRegistering")
		    .detail("IP", listenAddress.ip.toString())
		    .detail("Port", std::to_string(listenAddress.port))
		    .detail("IsSimulated", g_network->isSimulated());

		// Persistence is automatically enabled in registerMockS3Server_impl()
		co_await registerMockS3Server_impl(listenAddress.ip.toString(), std::to_string(listenAddress.port));

		TraceEvent("MockS3ServerStarted")
		    .detail("ListenAddress", listenAddress.toString())
		    .detail("HandlerCreated", true);

	} catch (Error& e) {
		TraceEvent(SevError, "MockS3ServerStartError").error(e).detail("ListenAddress", listenAddress.toString());
		throw;
	}
}

TEST_CASE("/MockS3Server/multipartCompletionMetadata") {
	auto& storage = getGlobalStorage();
	storage.clearStorage();
	bool persistenceEnabled = storage.persistenceEnabled;
	storage.persistenceEnabled = false;
	MockS3ServerImpl server;
	const std::string header = "x-amz-meta-fdb-multipart-upload-token";
	storage.buckets["bucket"]["object"] = MockS3GlobalStorage::ObjectData("old object");
	ASSERT(!storage.buckets.at("bucket").at("object").headers.contains(header));

	auto start = makeReference<HTTP::IncomingRequest>();
	start->data.headers[header] = "first-token";
	UnsentPacketQueue startBody;
	auto startResponse = makeReference<HTTP::OutgoingResponse>();
	startResponse->data.content = &startBody;
	co_await MockS3ServerImpl::handleMultipartStart(&server, start, startResponse, "bucket", "object");
	ASSERT_EQ(storage.multipartUploads.size(), 1);
	std::string firstID = storage.multipartUploads.begin()->first;

	// A lost initiation response returns the same upload, but an independent upload
	// for the same key must retain a different identity.
	co_await MockS3ServerImpl::handleMultipartStart(&server, start, startResponse, "bucket", "object");
	ASSERT_EQ(storage.multipartUploads.size(), 1);
	start->data.headers[header] = "second-token";
	co_await MockS3ServerImpl::handleMultipartStart(&server, start, startResponse, "bucket", "object");
	ASSERT_EQ(storage.multipartUploads.size(), 2);
	std::string secondID;
	for (const auto& upload : storage.multipartUploads) {
		if (upload.first != firstID) {
			secondID = upload.first;
		}
	}
	ASSERT(!secondID.empty());

	MockS3GlobalStorage::MultipartUpload restored;
	deserializeMultipartState(serializeMultipartState(storage.multipartUploads.at(firstID)), restored);
	ASSERT_EQ(restored.metadata.at(header), "first-token");
	restored.parts[1] = { "etag", "new object" };
	storage.multipartUploads[firstID] = std::move(restored);

	auto complete = makeReference<HTTP::IncomingRequest>();
	UnsentPacketQueue completeBody;
	auto completeResponse = makeReference<HTTP::OutgoingResponse>();
	completeResponse->data.content = &completeBody;
	std::map<std::string, std::string> firstQueryParams;
	firstQueryParams["uploadId"] = firstID;
	co_await MockS3ServerImpl::handleMultipartComplete(
	    &server, complete, completeResponse, "bucket", "object", firstQueryParams);
	ASSERT_EQ(completeResponse->code, 200);
	ASSERT(storage.multipartUploads.find(firstID) == storage.multipartUploads.end());

	MockS3GlobalStorage::ObjectData restoredObject("new object");
	deserializeObjectMeta(serializeObjectMeta(storage.buckets.at("bucket").at("object")), restoredObject);
	ASSERT_EQ(restoredObject.headers.at(header), "first-token");
	storage.buckets["bucket"]["object"] = std::move(restoredObject);

	auto head = makeReference<HTTP::IncomingRequest>();
	UnsentPacketQueue headBody;
	auto headResponse = makeReference<HTTP::OutgoingResponse>();
	headResponse->data.content = &headBody;
	co_await MockS3ServerImpl::handleHeadObject(&server, head, headResponse, "bucket", "object");
	ASSERT_EQ(headResponse->code, 200);
	ASSERT_EQ(headResponse->data.headers.at(header), "first-token");
	ASSERT_EQ(headResponse->data.contentLen, 10);

	// A later same-key completion must not be attributed to the first upload.
	storage.multipartUploads[secondID].parts[1] = { "etag", "other data" };
	std::map<std::string, std::string> secondQueryParams;
	secondQueryParams["uploadId"] = secondID;
	co_await MockS3ServerImpl::handleMultipartComplete(
	    &server, complete, completeResponse, "bucket", "object", secondQueryParams);
	UnsentPacketQueue secondHeadBody;
	auto secondHeadResponse = makeReference<HTTP::OutgoingResponse>();
	secondHeadResponse->data.content = &secondHeadBody;
	co_await MockS3ServerImpl::handleHeadObject(&server, head, secondHeadResponse, "bucket", "object");
	ASSERT_EQ(secondHeadResponse->data.headers.at(header), "second-token");
	ASSERT_EQ(secondHeadResponse->data.contentLen, 10);
	storage.clearStorage();
	storage.persistenceEnabled = persistenceEnabled;
	co_return;
}

static Future<int> putObjectForTest(MockS3ServerImpl* server,
                                    std::string object,
                                    std::string content,
                                    HTTP::Headers headers = HTTP::Headers()) {
	auto request = makeReference<HTTP::IncomingRequest>();
	request->data.content = content;
	request->data.headers = headers;
	UnsentPacketQueue body;
	auto response = makeReference<HTTP::OutgoingResponse>();
	response->data.content = &body;
	co_await MockS3ServerImpl::handlePutObject(server, request, response, "bucket", object);
	co_return response->code;
}

static Future<int> deleteObjectForTest(MockS3ServerImpl* server, std::string object) {
	auto request = makeReference<HTTP::IncomingRequest>();
	UnsentPacketQueue body;
	auto response = makeReference<HTTP::OutgoingResponse>();
	response->data.content = &body;
	co_await MockS3ServerImpl::handleDeleteObject(server, request, response, "bucket", object);
	co_return response->code;
}

static Future<int> completeMultipartForTest(MockS3ServerImpl* server,
                                            std::string object,
                                            std::string uploadId,
                                            HTTP::Headers headers = HTTP::Headers()) {
	auto request = makeReference<HTTP::IncomingRequest>();
	request->data.headers = headers;
	UnsentPacketQueue body;
	auto response = makeReference<HTTP::OutgoingResponse>();
	response->data.content = &body;
	std::map<std::string, std::string> queryParams;
	queryParams["uploadId"] = uploadId;
	co_await MockS3ServerImpl::handleMultipartComplete(server, request, response, "bucket", object, queryParams);
	co_return response->code;
}

TEST_CASE("/MockS3Server/conditionalPut") {
	auto& storage = getGlobalStorage();
	storage.clearStorage();
	bool persistenceEnabled = storage.persistenceEnabled;
	storage.persistenceEnabled = false;
	MockS3ServerImpl server;
	int code = 0;
	HTTP::Headers ifNoneMatch{ { "If-None-Match", "*" } };

	// If-None-Match: * creates the object once and then refuses to replace it.
	code = co_await putObjectForTest(&server, "object", "a", ifNoneMatch);
	ASSERT_EQ(code, 200);
	code = co_await putObjectForTest(&server, "object", "b", ifNoneMatch);
	ASSERT_EQ(code, 412);
	ASSERT_EQ(storage.buckets.at("bucket").at("object").content, "a");

	// If-Match replaces the object only while the caller holds its current ETag, quoted or not.
	std::string etagA = storage.buckets.at("bucket").at("object").etag;
	code = co_await putObjectForTest(&server, "object", "b", HTTP::Headers{ { "If-Match", etagA } });
	ASSERT_EQ(code, 200);
	ASSERT_EQ(storage.buckets.at("bucket").at("object").content, "b");
	code = co_await putObjectForTest(&server, "object", "c", HTTP::Headers{ { "If-Match", etagA } });
	ASSERT_EQ(code, 412);
	ASSERT_EQ(storage.buckets.at("bucket").at("object").content, "b");
	std::string etagB = storage.buckets.at("bucket").at("object").etag;
	code = co_await putObjectForTest(
	    &server, "object", "c", HTTP::Headers{ { "If-Match", etagB.substr(1, etagB.size() - 2) } });
	ASSERT_EQ(code, 200);
	ASSERT_EQ(storage.buckets.at("bucket").at("object").content, "c");

	// If-Match on a missing object is a 404 and creates nothing.
	code = co_await putObjectForTest(&server, "missing", "x", HTTP::Headers{ { "If-Match", etagA } });
	ASSERT_EQ(code, 404);
	ASSERT(!storage.buckets.at("bucket").contains("missing"));

	// CompleteMultipartUpload honors the same preconditions, and a rejected completion leaves the upload in place.
	std::string etagC = storage.buckets.at("bucket").at("object").etag;
	storage.multipartUploads["upload1"].parts[1] = { "etag", "multipart" };
	code = co_await completeMultipartForTest(&server, "object", "upload1", ifNoneMatch);
	ASSERT_EQ(code, 412);
	code = co_await completeMultipartForTest(&server, "object", "upload1", HTTP::Headers{ { "If-Match", etagA } });
	ASSERT_EQ(code, 412);
	code = co_await completeMultipartForTest(&server, "missing", "upload1", HTTP::Headers{ { "If-Match", etagC } });
	ASSERT_EQ(code, 404);
	ASSERT_EQ(storage.buckets.at("bucket").at("object").content, "c");
	ASSERT(storage.multipartUploads.contains("upload1"));
	code = co_await completeMultipartForTest(&server, "object", "upload1", HTTP::Headers{ { "If-Match", etagC } });
	ASSERT_EQ(code, 200);
	ASSERT_EQ(storage.buckets.at("bucket").at("object").content, "multipart");
	ASSERT(!storage.multipartUploads.contains("upload1"));
	storage.multipartUploads["upload2"].parts[1] = { "etag", "created" };
	code = co_await completeMultipartForTest(&server, "fresh", "upload2", ifNoneMatch);
	ASSERT_EQ(code, 200);
	ASSERT_EQ(storage.buckets.at("bucket").at("fresh").content, "created");

	// Unconditional writes are unaffected.
	code = co_await putObjectForTest(&server, "object", "d");
	ASSERT_EQ(code, 200);

	storage.clearStorage();
	storage.persistenceEnabled = persistenceEnabled;
	co_return;
}

TEST_CASE("/MockS3Server/rejectOverwrites") {
	auto& storage = getGlobalStorage();
	storage.clearStorage();
	bool persistenceEnabled = storage.persistenceEnabled;
	storage.persistenceEnabled = false;
	MockS3ServerImpl server;
	int code = 0;

	// Overwriting is accepted until the mode is turned on.
	code = co_await putObjectForTest(&server, "object", "a");
	ASSERT_EQ(code, 200);
	code = co_await putObjectForTest(&server, "object", "b");
	ASSERT_EQ(code, 200);
	ASSERT_EQ(storage.buckets.at("bucket").at("object").content, "b");

	storage.rejectOverwrites = true;

	// A new key, and an identical rewrite of an existing key, are accepted.
	code = co_await putObjectForTest(&server, "other", "x");
	ASSERT_EQ(code, 200);
	code = co_await putObjectForTest(&server, "object", "b");
	ASSERT_EQ(code, 200);

	// Different content is rejected and the stored object is unchanged.
	code = co_await putObjectForTest(&server, "object", "c");
	ASSERT_EQ(code, 412);
	ASSERT_EQ(storage.buckets.at("bucket").at("object").content, "b");

	// The write is accepted after the object is deleted.
	code = co_await deleteObjectForTest(&server, "object");
	ASSERT_EQ(code, 204);
	code = co_await putObjectForTest(&server, "object", "c");
	ASSERT_EQ(code, 200);
	ASSERT_EQ(storage.buckets.at("bucket").at("object").content, "c");

	// Completing a multipart upload with different content is rejected and leaves the upload in place.
	MockS3GlobalStorage::MultipartUpload different("bucket", "object");
	different.parts[1] = { "etag", "d" };
	std::string differentID = different.uploadId;
	storage.multipartUploads[differentID] = std::move(different);
	code = co_await completeMultipartForTest(&server, "object", differentID);
	ASSERT_EQ(code, 412);
	ASSERT_EQ(storage.buckets.at("bucket").at("object").content, "c");
	ASSERT(storage.multipartUploads.contains(differentID));

	// Completing it with identical content is accepted.
	MockS3GlobalStorage::MultipartUpload identical("bucket", "object");
	identical.parts[1] = { "etag", "c" };
	std::string identicalID = identical.uploadId;
	storage.multipartUploads[identicalID] = std::move(identical);
	code = co_await completeMultipartForTest(&server, "object", identicalID);
	ASSERT_EQ(code, 200);
	ASSERT(!storage.multipartUploads.contains(identicalID));

	// Clearing the storage turns the mode off.
	storage.clearStorage();
	ASSERT(!storage.rejectOverwrites);
	storage.persistenceEnabled = persistenceEnabled;
	co_return;
}

// Clear all MockS3 global storage - called at the start of each simulation test
void clearMockS3Storage() {
	getGlobalStorage().clearStorage();
	// Note: Do NOT clear chaos server registry here - it must persist across tests
	// like the simulator's httpHandlers map, to prevent duplicate registration attempts
}

void setMockS3RejectOverwrites(bool reject) {
	getGlobalStorage().rejectOverwrites = reject;
}

// Enable persistence for MockS3 storage
void enableMockS3Persistence(const std::string& persistenceDir) {
	getGlobalStorage().enablePersistence(persistenceDir);
	TraceEvent("MockS3PersistenceConfigured").detail("Directory", persistenceDir);
}

// Check if MockS3 persistence is currently enabled
bool isMockS3PersistenceEnabled() {
	return getGlobalStorage().persistenceEnabled;
}

// ACTOR: Load persisted objects from disk
static Future<Void> loadPersistedObjects(std::string persistenceDir) {
	std::string objectsDir = persistenceDir + "/objects"; // State variable before any early returns

	if (!fileExists(objectsDir)) {
		TraceEvent("MockS3LoadObjects").detail("Status", "NoObjectsDir");
		co_return;
	}

	try {
		// Get list of bucket directories
		std::vector<std::string> buckets = platform::listFiles(objectsDir, "");
		// Sort for deterministic load order (platform::listFiles returns OS-dependent order)
		std::sort(buckets.begin(), buckets.end());
		int bucketIdx = 0;

		for (bucketIdx = 0; bucketIdx < buckets.size(); bucketIdx++) {
			std::string bucket = buckets[bucketIdx];
			if (bucket == "." || bucket == "..")
				continue;

			std::string bucketDir = objectsDir + "/" + bucket;
			if (!directoryExists(bucketDir))
				continue;

			// Get all files in the bucket directory (including nested paths)
			std::vector<std::string> files = platform::listFiles(bucketDir, "");
			std::sort(files.begin(), files.end()); // Deterministic order
			int fileIdx = 0;

			for (fileIdx = 0; fileIdx < files.size(); fileIdx++) {
				std::string fileName = files[fileIdx];

				// Look for .meta.json files to identify objects
				if (fileName.size() > OBJECT_META_SUFFIX_LEN &&
				    fileName.substr(fileName.size() - OBJECT_META_SUFFIX_LEN) == OBJECT_META_SUFFIX) {
					// Extract object name by removing .meta.json suffix
					std::string objectName = fileName.substr(0, fileName.size() - OBJECT_META_SUFFIX_LEN);
					std::string dataPath = bucketDir + "/" + objectName + OBJECT_DATA_SUFFIX;
					std::string metaPath = bucketDir + "/" + fileName;

					if (!fileExists(dataPath)) {
						TraceEvent(SevWarn, "MockS3LoadObjectSkipped")
						    .detail("Bucket", bucket)
						    .detail("Object", objectName)
						    .detail("Reason", "NoDataFile");
						continue;
					}

					// Read object content and metadata
					std::string content = co_await readFileContent(dataPath);
					std::string metaJson = co_await readFileContent(metaPath);

					// Parse metadata using rapidjson
					MockS3GlobalStorage::ObjectData obj(content);
					deserializeObjectMeta(metaJson, obj);
					getGlobalStorage().buckets[bucket][objectName] = std::move(obj);

					TraceEvent("MockS3ObjectRestored")
					    .detail("Bucket", bucket)
					    .detail("Object", objectName)
					    .detail("Size", content.size());
				}
			}
		}

		TraceEvent("MockS3ObjectsLoaded").detail("BucketsCount", getGlobalStorage().buckets.size());
	} catch (Error& e) {
		TraceEvent(SevWarn, "MockS3LoadObjectsFailed").error(e);
	}
}

// ACTOR: Load persisted multipart uploads from disk
static Future<Void> loadPersistedMultipartUploads(std::string persistenceDir) {
	std::string multipartDir = persistenceDir + "/multipart"; // State variable before any early returns

	if (!fileExists(multipartDir)) {
		TraceEvent("MockS3LoadMultipart").detail("Status", "NoMultipartDir");
		co_return;
	}

	try {
		// Get all files in multipart directory
		std::vector<std::string> files = platform::listFiles(multipartDir, "");
		std::sort(files.begin(), files.end()); // Deterministic order
		int fileIdx = 0;

		for (fileIdx = 0; fileIdx < files.size(); fileIdx++) {
			std::string fileName = files[fileIdx];

			// Look for .state.json files
			if (fileName.size() > MULTIPART_STATE_SUFFIX_LEN &&
			    fileName.substr(fileName.size() - MULTIPART_STATE_SUFFIX_LEN) == MULTIPART_STATE_SUFFIX) {
				std::string uploadId = fileName.substr(0, fileName.size() - MULTIPART_STATE_SUFFIX_LEN);
				std::string statePath = multipartDir + "/" + fileName;

				// Read state file
				std::string stateJson = co_await readFileContent(statePath);
				if (stateJson.empty()) {
					TraceEvent(SevWarn, "MockS3LoadMultipartSkipped")
					    .detail("UploadId", uploadId)
					    .detail("Reason", "EmptyStateFile");
					continue;
				}

				// Parse multipart upload state using rapidjson
				MockS3GlobalStorage::MultipartUpload upload("", "");
				upload.uploadId = uploadId;
				deserializeMultipartState(stateJson, upload);

				// Load all parts for this upload
				int partNum = 1;
				int maxAttempts = 10000; // Reasonable limit
				for (partNum = 1; partNum <= maxAttempts; partNum++) {
					std::string partPath = multipartDir + "/" + uploadId + ".part." + std::to_string(partNum);
					std::string partMetaPath = partPath + ".meta.json";

					if (!fileExists(partPath) || !fileExists(partMetaPath))
						break; // No more parts

					// Read part data and metadata
					std::string partData = co_await readFileContent(partPath);
					std::string partMetaJson = co_await readFileContent(partMetaPath);

					// Parse part metadata using rapidjson
					using namespace rapidjson;
					Document doc;
					doc.Parse(partMetaJson.c_str());
					std::string etag = doc.HasMember("etag") && doc["etag"].IsString() ? doc["etag"].GetString() : "";
					upload.parts[partNum] = { etag, partData };

					TraceEvent("MockS3MultipartPartRestored")
					    .detail("UploadId", uploadId)
					    .detail("PartNumber", partNum)
					    .detail("Size", partData.size());
				}

				// Store the restored upload
				TraceEvent("MockS3MultipartUploadRestored")
				    .detail("UploadId", uploadId)
				    .detail("Bucket", upload.bucket)
				    .detail("Object", upload.object)
				    .detail("PartsCount", upload.parts.size());

				getGlobalStorage().multipartUploads[uploadId] = std::move(upload);
			}
		}

		TraceEvent("MockS3MultipartUploadsLoaded").detail("UploadsCount", getGlobalStorage().multipartUploads.size());
	} catch (Error& e) {
		TraceEvent(SevWarn, "MockS3LoadMultipartFailed").error(e);
	}
}

// ACTOR: Load all persisted state from disk
static Future<Void> loadMockS3PersistedStateImpl() {
	std::string persistenceDir; // Declare state before any early returns

	if (!getGlobalStorage().persistenceEnabled || getGlobalStorage().persistenceLoaded) {
		co_return;
	}

	persistenceDir = getGlobalStorage().persistenceDir;
	TraceEvent("MockS3LoadPersistedStateStart").detail("PersistenceDir", persistenceDir);

	try {
		// Load objects
		co_await loadPersistedObjects(persistenceDir);

		// Load multipart uploads
		co_await loadPersistedMultipartUploads(persistenceDir);

		getGlobalStorage().persistenceLoaded = true;

		TraceEvent("MockS3LoadPersistedStateComplete")
		    .detail("ObjectsCount", getGlobalStorage().buckets.size())
		    .detail("MultipartUploadsCount", getGlobalStorage().multipartUploads.size());
	} catch (Error& e) {
		TraceEvent(SevError, "MockS3LoadPersistedStateFailed").error(e);
		throw;
	}
}

// Load persisted state from disk (called at server startup) - returns Future for use in ACTOR context
Future<Void> loadMockS3PersistedStateFuture() {
	if (getGlobalStorage().persistenceEnabled && !getGlobalStorage().persistenceLoaded) {
		return loadMockS3PersistedStateImpl();
	}
	return Void();
}

// Initialize MockS3 persistence for simulation tests (exported for MockS3ServerChaos)
Future<Void> initializeMockS3Persistence(std::string serverKey) {
	if (!getGlobalStorage().persistenceEnabled) {
		enableMockS3Persistence(DEFAULT_MOCKS3_PERSISTENCE_DIR);
		TraceEvent("MockS3ServerPersistenceEnabled")
		    .detail("Address", serverKey)
		    .detail("PersistenceDir", DEFAULT_MOCKS3_PERSISTENCE_DIR);

		// Load any previously persisted state (for crash recovery in simulation)
		co_await loadMockS3PersistedStateFuture();
	}
}

// Unit Tests for MockS3Server
TEST_CASE("/MockS3Server/parseS3Request/ValidBucketParameter") {

	MockS3ServerImpl server;
	std::string resource = "/testbucket?region=us-east-1";
	std::string bucket, object;
	std::map<std::string, std::string> queryParams;

	server.parseS3Request(resource, bucket, object, queryParams);

	ASSERT(bucket == "testbucket");
	ASSERT(object.empty());
	ASSERT(queryParams["region"] == "us-east-1");

	return Void();
}

TEST_CASE("/MockS3Server/parseS3Request/MissingBucketParameter") {

	MockS3ServerImpl server;
	std::string resource = "/?region=us-east-1"; // Empty path - no bucket
	std::string bucket, object;
	std::map<std::string, std::string> queryParams;

	try {
		server.parseS3Request(resource, bucket, object, queryParams);
		ASSERT(false); // Should not reach here
	} catch (Error& e) {
		ASSERT(e.code() == error_code_backup_invalid_url);
	}

	return Void();
}

TEST_CASE("/MockS3Server/parseS3Request/EmptyQueryString") {

	MockS3ServerImpl server;
	std::string resource = "/"; // Empty path - no bucket
	std::string bucket, object;
	std::map<std::string, std::string> queryParams;

	try {
		server.parseS3Request(resource, bucket, object, queryParams);
		ASSERT(false); // Should not reach here
	} catch (Error& e) {
		ASSERT(e.code() == error_code_backup_invalid_url);
	}

	return Void();
}

TEST_CASE("/MockS3Server/parseS3Request/BucketParameterOverride") {

	MockS3ServerImpl server;
	std::string resource = "/testbucket/testobject?region=us-east-1";
	std::string bucket, object;
	std::map<std::string, std::string> queryParams;

	server.parseS3Request(resource, bucket, object, queryParams);

	ASSERT(bucket == "testbucket"); // Should use path (like real S3)
	ASSERT(object == "testobject");
	ASSERT(queryParams["region"] == "us-east-1");

	return Void();
}

TEST_CASE("/MockS3Server/parseS3Request/ComplexPath") {

	MockS3ServerImpl server;
	std::string resource = "/testbucket/folder/subfolder/file.txt?region=us-east-1";
	std::string bucket, object;
	std::map<std::string, std::string> queryParams;

	server.parseS3Request(resource, bucket, object, queryParams);

	ASSERT(bucket == "testbucket"); // Should use path (like real S3)
	ASSERT(object == "folder/subfolder/file.txt");
	ASSERT(queryParams["region"] == "us-east-1");

	return Void();
}

TEST_CASE("/MockS3Server/parseS3Request/URLEncodedParameters") {

	MockS3ServerImpl server;
	std::string resource = "/testbucket?region=us-east-1&param=value%3Dtest";
	std::string bucket, object;
	std::map<std::string, std::string> queryParams;

	server.parseS3Request(resource, bucket, object, queryParams);

	ASSERT(bucket == "testbucket"); // Path components are not URL decoded (as per S3 spec)
	ASSERT(queryParams["region"] == "us-east-1");
	ASSERT(queryParams["param"] == "value=test"); // Query parameters ARE URL decoded

	return Void();
}

TEST_CASE("/MockS3Server/parseS3Request/EmptyPath") {

	MockS3ServerImpl server;
	std::string resource = "/testbucket?region=us-east-1";
	std::string bucket, object;
	std::map<std::string, std::string> queryParams;

	server.parseS3Request(resource, bucket, object, queryParams);

	ASSERT(bucket == "testbucket");
	ASSERT(object.empty());
	ASSERT(queryParams["region"] == "us-east-1");

	return Void();
}

TEST_CASE("/MockS3Server/parseS3Request/OnlyBucketInPath") {

	MockS3ServerImpl server;
	std::string resource = "/testbucket?region=us-east-1";
	std::string bucket, object;
	std::map<std::string, std::string> queryParams;

	server.parseS3Request(resource, bucket, object, queryParams);

	ASSERT(bucket == "testbucket"); // Should use path (like real S3)
	ASSERT(object.empty());
	ASSERT(queryParams["region"] == "us-east-1");

	return Void();
}

TEST_CASE("/MockS3Server/parseS3Request/MultipleParameters") {

	MockS3ServerImpl server;
	std::string resource = "/testbucket?region=us-east-1&version=1&encoding=utf8";
	std::string bucket, object;
	std::map<std::string, std::string> queryParams;

	server.parseS3Request(resource, bucket, object, queryParams);

	ASSERT(bucket == "testbucket");
	ASSERT(queryParams["region"] == "us-east-1");
	ASSERT(queryParams["version"] == "1");
	ASSERT(queryParams["encoding"] == "utf8");
	ASSERT(queryParams.size() == 3);

	return Void();
}

TEST_CASE("/MockS3Server/parseS3Request/ParametersWithoutValues") {

	MockS3ServerImpl server;
	std::string resource = "/testbucket?flag&region=us-east-1";
	std::string bucket, object;
	std::map<std::string, std::string> queryParams;

	server.parseS3Request(resource, bucket, object, queryParams);

	ASSERT(bucket == "testbucket");
	ASSERT(queryParams["flag"].empty()); // Parameter without value should be empty string
	ASSERT(queryParams["region"] == "us-east-1");

	return Void();
}

TEST_CASE("/MockS3Server/parseS3Request/ContainedObjectPaths") {

	MockS3ServerImpl server;
	// Object names in the layouts backup and bulkload write, and names that only contain dots.
	const std::vector<std::string> objects = {
		"data/backup_container/kvranges/snapshot.000000000000000100/0/"
		"range,123,0123456789abcdef0123456789abcdef,1048576",
		"data/backup_container/plogs/0000/0000/log,100,200,0123456789abcdef0123456789abcdef,1-of-3,1048576",
		"backups/backup_container",
		"5676202155931feac1bbd501d491170b/ca5d8fe85737a30b59da5f2c67343fad/0/50705947-manifest.txt",
		"a..b/.hidden/...",
	};
	for (const std::string& expected : objects) {
		std::string bucket, object;
		std::map<std::string, std::string> queryParams;
		server.parseS3Request("/backup_bucket/" + expected, bucket, object, queryParams);
		ASSERT_EQ(bucket, std::string("backup_bucket"));
		ASSERT_EQ(object, expected);
	}

	// Leading slashes in the object are kept as is.
	std::string bucket, object;
	std::map<std::string, std::string> queryParams;
	server.parseS3Request("/backup_bucket//data/x", bucket, object, queryParams);
	ASSERT_EQ(bucket, std::string("backup_bucket"));
	ASSERT_EQ(object, std::string("/data/x"));

	// The query string is not part of the path.
	server.parseS3Request("/backup_bucket?list-type=2&prefix=../x", bucket, object, queryParams);
	ASSERT_EQ(bucket, std::string("backup_bucket"));
	ASSERT_EQ(queryParams["prefix"], std::string("../x"));

	return Void();
}

TEST_CASE("/MockS3Server/parseS3Request/EscapingPaths") {

	MockS3ServerImpl server;
	// Bucket "." or "..", or an object with a ".." component, even after leading slashes.
	const std::vector<std::string> resources = {
		"/../x",
		"/./x",
		"/..",
		"/bucket/../x",
		"/bucket/a/../../x",
		"/bucket/..",
		"/bucket//../x",
		"/bucket/../x?partNumber=1&uploadId=u",
	};
	for (const std::string& resource : resources) {
		std::string bucket, object;
		std::map<std::string, std::string> queryParams;
		try {
			server.parseS3Request(resource, bucket, object, queryParams);
			ASSERT(false); // Should not reach here
		} catch (Error& e) {
			ASSERT(e.code() == error_code_backup_invalid_url);
		}
	}

	return Void();
}

TEST_CASE("/MockS3Server/RangeHeader/SimpleByteRange") {
	std::string rangeHeader = "bytes=0-99";
	int64_t rangeStart, rangeEnd;

	bool result = MockS3ServerImpl::parseRangeHeader(rangeHeader, rangeStart, rangeEnd);

	ASSERT(result == true);
	ASSERT(rangeStart == 0);
	ASSERT(rangeEnd == 99);

	return Void();
}

TEST_CASE("/MockS3Server/RangeHeader/MiddleRange") {
	std::string rangeHeader = "bytes=100-199";
	int64_t rangeStart, rangeEnd;

	bool result = MockS3ServerImpl::parseRangeHeader(rangeHeader, rangeStart, rangeEnd);

	ASSERT(result == true);
	ASSERT(rangeStart == 100);
	ASSERT(rangeEnd == 199);

	return Void();
}

TEST_CASE("/MockS3Server/RangeHeader/LargeOffsets") {
	std::string rangeHeader = "bytes=1000000-1999999";
	int64_t rangeStart, rangeEnd;

	bool result = MockS3ServerImpl::parseRangeHeader(rangeHeader, rangeStart, rangeEnd);

	ASSERT(result == true);
	ASSERT(rangeStart == 1000000);
	ASSERT(rangeEnd == 1999999);

	return Void();
}

TEST_CASE("/MockS3Server/RangeHeader/InvalidFormat") {
	std::string rangeHeader = "invalid-range";
	int64_t rangeStart, rangeEnd;

	bool result = MockS3ServerImpl::parseRangeHeader(rangeHeader, rangeStart, rangeEnd);

	ASSERT(result == false);

	return Void();
}

TEST_CASE("/MockS3Server/RangeHeader/MissingBytesPrefix") {
	std::string rangeHeader = "0-99";
	int64_t rangeStart, rangeEnd;

	bool result = MockS3ServerImpl::parseRangeHeader(rangeHeader, rangeStart, rangeEnd);

	ASSERT(result == false);

	return Void();
}

TEST_CASE("/MockS3Server/RangeHeader/MissingDash") {
	std::string rangeHeader = "bytes=0";
	int64_t rangeStart, rangeEnd;

	bool result = MockS3ServerImpl::parseRangeHeader(rangeHeader, rangeStart, rangeEnd);

	ASSERT(result == false);

	return Void();
}

TEST_CASE("/MockS3Server/RangeHeader/EmptyString") {
	std::string rangeHeader = "";
	int64_t rangeStart, rangeEnd;

	bool result = MockS3ServerImpl::parseRangeHeader(rangeHeader, rangeStart, rangeEnd);

	ASSERT(result == false);

	return Void();
}

TEST_CASE("/MockS3Server/RangeHeader/NegativeStart") {
	std::string rangeHeader = "bytes=-100-200";
	int64_t rangeStart, rangeEnd;

	bool result = MockS3ServerImpl::parseRangeHeader(rangeHeader, rangeStart, rangeEnd);

	// Suffix-byte-range-spec (last N bytes) is not currently supported
	ASSERT(result == false);

	return Void();
}

TEST_CASE("/MockS3Server/RangeHeader/StartGreaterThanEnd") {
	std::string rangeHeader = "bytes=200-100";
	int64_t rangeStart, rangeEnd;

	bool result = MockS3ServerImpl::parseRangeHeader(rangeHeader, rangeStart, rangeEnd);

	// Parser accepts this, but semantic validation happens in handleGetObject
	ASSERT(result == true);
	ASSERT(rangeStart == 200);
	ASSERT(rangeEnd == 100);

	return Void();
}

// Real HTTP Server Implementation for ctests
Future<Void> startMockS3ServerReal_impl(NetworkAddress listenAddress, std::string persistenceDir) {
	TraceEvent("MockS3ServerRealStarting").detail("ListenAddress", listenAddress.toString());

	// Enable persistence for standalone MockS3Server
	if (!getGlobalStorage().persistenceEnabled) {
		// Use provided persistence directory or default
		if (persistenceDir.empty()) {
			persistenceDir = DEFAULT_MOCKS3_PERSISTENCE_DIR;
		}
		enableMockS3Persistence(persistenceDir);
		TraceEvent("MockS3ServerRealPersistenceEnabled")
		    .detail("ListenAddress", listenAddress.toString())
		    .detail("PersistenceDir", persistenceDir);

		// Load any previously persisted state (for crash recovery)
		co_await loadMockS3PersistedStateFuture();
	}

	auto server = makeReference<HTTP::SimServerContext>();
	server->registerNewServer(listenAddress, makeReference<MockS3RequestHandler>());

	TraceEvent("MockS3ServerRealStarted")
	    .detail("ListenAddress", listenAddress.toString())
	    .detail("ServerPtr", format("%p", server.getPtr()));

	// Keep the server running indefinitely
	co_await Future<Void>(Never());
}

Future<Void> startMockS3ServerReal(const NetworkAddress& listenAddress, const std::string& persistenceDir) {
	return startMockS3ServerReal_impl(listenAddress, persistenceDir);
}

// Wrapper for registerMockS3Server (calls the ACTOR implementation)
Future<Void> registerMockS3Server(std::string ip, std::string port) {
	return registerMockS3Server_impl(ip, port);
}

void forceLinkMockS3ServerTests() {}
