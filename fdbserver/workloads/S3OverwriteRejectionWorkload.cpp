/*
 * S3OverwriteRejectionWorkload.cpp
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

#include "fdbclient/BackupContainer.h"
#include "fdbclient/BackupContainerFileSystem.h"
#include "fdbserver/mocks3/MockS3Server.h"
#include "fdbserver/tester/workloads.h"
#include "flow/Trace.h"

#include <string>
#include <vector>

// Checks how a blob store backup container writes files when the store rejects replacing an existing object with
// different content, as a proxy in front of S3 might. The metadata under properties/ is rewritten by deleting the
// object first. Any other file is not expected to be rewritten with different content, so that write fails.
struct S3OverwriteRejectionWorkload : TestWorkload {
	static constexpr auto NAME = "S3OverwriteRejection";

	explicit S3OverwriteRejectionWorkload(WorkloadContext const& wcx) : TestWorkload(wcx) {}

	Future<Void> setup(Database const& cx) override {
		if (clientId != 0) {
			return Void();
		}
		return registerMockS3Server("127.0.0.1", "8080");
	}

	Future<Void> start(Database const& cx) override {
		if (clientId != 0) {
			return Void();
		}
		return run();
	}

	Future<bool> check(Database const& cx) override { return true; }

	void getMetrics(std::vector<PerfMetric>& m) override {}

private:
	static std::string containerURL(const std::string& name,
	                                const std::string& extraParams = "",
	                                bool overwriteViaDelete = true) {
		return "blobstore://mocks3:mocksecret:mocktoken@127.0.0.1:8080/" + name +
		       "?bucket=overwrite_bucket&region=us-east-1&secure_connection=0&cwpf=1&cu=1" +
		       (overwriteViaDelete ? "&overwrite_via_delete=1" : "") + extraParams;
	}

	static Future<Reference<BackupContainerFileSystem>> openContainer(std::string url) {
		Reference<IBackupContainer> container =
		    IBackupContainer::openContainer(url, Optional<std::string>(), Optional<std::string>(), 0);
		co_await container->create();
		co_return Reference<BackupContainerFileSystem>::addRef(
		    static_cast<BackupContainerFileSystem*>(container.getPtr()));
	}

	static Future<Void> writeContent(Reference<BackupContainerFileSystem> container,
	                                 std::string path,
	                                 std::string content) {
		Reference<IBackupFile> file = co_await container->writeFile(path);
		co_await file->append(content.data(), content.size());
		co_await file->finish();
	}

	// Returns the error code of the write, or 0 if it succeeded.
	static Future<int> writeResult(Reference<BackupContainerFileSystem> container,
	                               std::string path,
	                               std::string content) {
		int code = 0;
		try {
			co_await writeContent(container, path, content);
		} catch (Error& e) {
			if (e.code() == error_code_actor_cancelled) {
				throw;
			}
			code = e.code();
		}
		co_return code;
	}

	static Future<std::string> readContent(Reference<BackupContainerFileSystem> container, std::string path) {
		Reference<IAsyncFile> file = co_await container->readFile(path);
		int64_t size = co_await file->size();
		std::string content(size, '\0');
		int bytesRead = co_await file->read(content.data(), size, 0);
		ASSERT_EQ((int64_t)bytesRead, size);
		co_return content;
	}

	static Future<Void> run() {
		setMockS3RejectOverwrites(true);
		Reference<BackupContainerFileSystem> container = co_await openContainer(containerURL("overwrite_container"));
		int code = 0;
		std::string content;

		// A file under properties/ rewritten with different content is deleted and written again.
		code = co_await writeResult(container, "properties/rewritten", "100");
		ASSERT_EQ(code, 0);
		code = co_await writeResult(container, "properties/rewritten", "200");
		ASSERT_EQ(code, 0);
		content = co_await readContent(container, "properties/rewritten");
		ASSERT_EQ(content, "200");

		// Rewriting identical content is accepted.
		code = co_await writeResult(container, "properties/rewritten", "200");
		ASSERT_EQ(code, 0);

		// Any other file rewritten with different content fails and leaves the stored file unchanged.
		code = co_await writeResult(container, "logs/data", "AAAA");
		ASSERT_EQ(code, 0);
		code = co_await writeResult(container, "logs/data", "BBBB");
		ASSERT_EQ(code, error_code_http_precondition_failed);
		content = co_await readContent(container, "logs/data");
		ASSERT_EQ(content, "AAAA");
		code = co_await writeResult(container, "logs/data", "AAAA");
		ASSERT_EQ(code, 0);

		// The same holds for a file large enough to be uploaded in several parts.
		Reference<BackupContainerFileSystem> multipartContainer =
		    co_await openContainer(containerURL("multipart_container", "&minps=1024"));
		std::string partsA(3000, 'A');
		std::string partsB(3000, 'B');
		code = co_await writeResult(multipartContainer, "logs/big", partsA);
		ASSERT_EQ(code, 0);
		code = co_await writeResult(multipartContainer, "logs/big", partsB);
		ASSERT_EQ(code, error_code_http_precondition_failed);
		content = co_await readContent(multipartContainer, "logs/big");
		ASSERT(content == partsA);
		code = co_await writeResult(multipartContainer, "logs/big", partsA);
		ASSERT_EQ(code, 0);

		// A file under properties/ uploaded in several parts is deleted and completed again like a single-part one.
		code = co_await writeResult(multipartContainer, "properties/big", partsA);
		ASSERT_EQ(code, 0);
		code = co_await writeResult(multipartContainer, "properties/big", partsB);
		ASSERT_EQ(code, 0);
		content = co_await readContent(multipartContainer, "properties/big");
		ASSERT(content == partsB);

		// Two writers rewriting the same property at once. Each deletes the object and writes it again, so the second
		// write can find the first one's content and be rejected. At least one of them must succeed.
		code = co_await writeResult(container, "properties/raced", "0");
		ASSERT_EQ(code, 0);
		Future<int> writerA = writeResult(container, "properties/raced", "300");
		Future<int> writerB = writeResult(container, "properties/raced", "400");
		int codeA = co_await writerA;
		int codeB = co_await writerB;
		ASSERT(codeA == 0 || codeA == error_code_http_precondition_failed);
		ASSERT(codeB == 0 || codeB == error_code_http_precondition_failed);
		ASSERT(codeA == 0 || codeB == 0);
		content = co_await readContent(container, "properties/raced");
		if (codeA != 0) {
			ASSERT_EQ(content, "400");
		} else if (codeB != 0) {
			ASSERT_EQ(content, "300");
		} else {
			ASSERT(content == "300" || content == "400");
		}

		// Without overwrite_via_delete, a rejected rewrite is an ordinary HTTP failure and the file is unchanged.
		Reference<BackupContainerFileSystem> plainContainer =
		    co_await openContainer(containerURL("plain_container", "", /*overwriteViaDelete=*/false));
		code = co_await writeResult(plainContainer, "properties/rewritten", "100");
		ASSERT_EQ(code, 0);
		code = co_await writeResult(plainContainer, "properties/rewritten", "200");
		ASSERT_EQ(code, error_code_http_request_failed);
		content = co_await readContent(plainContainer, "properties/rewritten");
		ASSERT_EQ(content, "100");

		// Without the strict mode, a property is overwritten in place as before.
		setMockS3RejectOverwrites(false);
		code = co_await writeResult(container, "properties/rewritten", "300");
		ASSERT_EQ(code, 0);
		content = co_await readContent(container, "properties/rewritten");
		ASSERT_EQ(content, "300");

		TraceEvent("S3OverwriteRejectionDone");
	}
};

WorkloadFactory<S3OverwriteRejectionWorkload> S3OverwriteRejectionWorkloadFactory;
