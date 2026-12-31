/*
 * CRC32CTests.cpp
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

#include "crc32/crc32c.h"
#include "flow/UnitTest.h"

#include <algorithm>
#include <array>
#include <numeric>

void forceLinkCRC32CTests() {}

TEST_CASE("/flow/CRC32C/RFC3720") {
	// RFC 3720, Appendix B.4 lists the CRC bytes least significant first.
	std::array<uint8_t, 32> bytes{};
	ASSERT(crc32c_append(0, bytes.data(), bytes.size()) == 0x8a9136aa);
	bytes.fill(0xff);
	ASSERT(crc32c_append(0, bytes.data(), bytes.size()) == 0x62a8ab43);
	std::iota(bytes.begin(), bytes.end(), 0);
	ASSERT(crc32c_append(0, bytes.data(), bytes.size()) == 0x46dd794e);
	std::reverse(bytes.begin(), bytes.end());
	ASSERT(crc32c_append(0, bytes.data(), bytes.size()) == 0x113fdb5c);

	constexpr uint8_t pdu[] = {
		0x01, 0xc0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
		0x14, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00, 0x00, 0x14, 0x00, 0x00, 0x00, 0x18,
		0x28, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
	};
	ASSERT(crc32c_append(0, pdu, sizeof(pdu)) == 0xd9963a56);
	return Void();
}

TEST_CASE("/flow/CRC32C/UnalignedBuffers") {
	// Exercise both three-way loops in append_hw with leading and trailing bytes.
	alignas(8) uint8_t buffer[3 + 32769];
	auto checksum = [&](size_t offset, size_t length) {
		uint8_t* data = buffer + offset;
		for (size_t i = 0; i < length; ++i) {
			data[i] = static_cast<uint8_t>(i * 31 + (i >> 8));
		}
		return crc32c_append(0, data, length);
	};

	// Expected CRCs computed independently using the bitwise Castagnoli polynomial 0x82f63b78.
	ASSERT(checksum(1, 1025) == 0x3ed54894);
	ASSERT(checksum(3, 32769) == 0xb0038224);
	return Void();
}
