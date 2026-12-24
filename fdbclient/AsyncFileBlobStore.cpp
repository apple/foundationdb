/*
 * AsyncFileBlobStore.cpp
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

#include "AsyncFileBlobStore.h"
#include "fdbclient/S3BlobStore.h"
#include "flow/UnitTest.h"

Future<int64_t> AsyncFileBlobStoreRead::size() const {
	if (!m_size.isValid())
		m_size = m_bstore->objectSize(m_bucket, m_object);
	return m_size;
}

Future<int> AsyncFileBlobStoreRead::read(void* data, int length, int64_t offset) {
	return m_bstore->readObject(m_bucket, m_object, data, length, offset);
}

Future<Void> sendStuff(int id, Reference<IRateControl> t, int bytes) {
	printf("Starting fake sender %d which will send send %d bytes.\n", id, bytes);
	double ts = now();
	int total = 0;
	while (total < bytes) {
		int r = std::min<int>(deterministicRandom()->randomInt(0, 1000), bytes - total);
		co_await t->getAllowance(r);
		total += r;
	}
	double dur = now() - ts;
	printf("Sender %d: Sent %d in %fs, %f/s\n", id, total, dur, total / dur);
}

TEST_CASE("/backup/throttling") {
	// Test will not work in simulation.
	if (g_network->isSimulated())
		co_return;

	int limit = 100000;
	Reference<IRateControl> t(new SpeedLimit(limit, 1));

	int id = 1;
	std::vector<Future<Void>> f;
	// use the same monotonic timer the Net2 reactor uses
	double ts = now();
	int total = 0;
	int s = 500000;
	f.push_back(sendStuff(id++, t, s));
	total += s;
	f.push_back(sendStuff(id++, t, s));
	total += s;
	s = 50000;
	f.push_back(sendStuff(id++, t, s));
	total += s;
	f.push_back(sendStuff(id++, t, s));
	total += s;
	s = 5000;
	f.push_back(sendStuff(id++, t, s));
	total += s;

	co_await waitForAll(f);
	double dur = now() - ts;
	int speed = int(total / dur);
	printf("Speed limit was %d, measured speed was %d\n", limit, speed);
	// Host scheduling can delay completions; only exceeding the rate limit is an error.
	ASSERT(speed <= limit * 1.01);
}

namespace {

// The upload of a part ends when the test sends the reply.
class ManualReplyBlobStoreEndpoint final : public S3BlobStoreEndpoint {
public:
	UnsentPacketQueue* content = nullptr;
	Promise<std::string> reply;

	explicit ManualReplyBlobStoreEndpoint(BlobStoreEndpointParams const& params)
	  : S3BlobStoreEndpoint(params, "us-east-1", "key:secret"_sr) {}

	Future<std::string> beginMultiPartUpload(std::string const&, std::string const&) override {
		return std::string("uploadID");
	}
	Future<std::string> uploadPart(std::string const&,
	                               std::string const&,
	                               std::string const&,
	                               unsigned int,
	                               UnsentPacketQueue* pContent,
	                               int,
	                               std::string const&) override {
		content = pContent;
		return reply.getFuture();
	}
};

} // namespace

TEST_CASE("/backup/blobstore/freesUploadedPart") {
	BlobStoreEndpointParams endpointParams;
	endpointParams.host = "host";
	endpointParams.knobs.multipart_min_part_size = 1000;
	auto endpoint = makeReference<ManualReplyBlobStoreEndpoint>(endpointParams);
	auto file = makeReference<AsyncFileBlobStoreWrite>(endpoint, "bucket", "object");

	const std::string data(1000, 'x');
	co_await file->write(data.data(), data.size(), 0);
	ASSERT(!endpoint->content->empty());
	endpoint->reply.send("etag");
	ASSERT(endpoint->content->empty());
}
