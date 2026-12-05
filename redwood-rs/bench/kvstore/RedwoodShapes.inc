// SPDX-License-Identifier: Apache-2.0
// Shares the Linux direct I/O, timing and probe helpers in RedwoodCompare.cpp.

#include <sys/stat.h>

namespace shapes {
constexpr int cache = 2 << 20;
constexpr int queries = 512;
constexpr int width = 8;
constexpr int limit = 4096;

struct Record {
	std::array<uint8_t, 128> key;
	std::vector<uint8_t> bytes;

	Record(int i, bool low, bool overflow) {
		key.fill('/');
		writeNumber(key.data() + (low ? 0 : 124), i);
		static constexpr int normal[] = { 64, 96, 128, 224 };
		static constexpr int large[] = { 0, 31, 128, 4000, 4080, 5000, 8200, 65536 };
		bytes.assign(overflow ? large[i % 8] : normal[i % 4], i & 255);
		if (!bytes.empty())
			writeNumber(bytes.data(), i);
	}

	StringRef value() const { return StringRef(bytes.data(), bytes.size()); }
};

uint64_t fold(uint64_t hash, int index, int size) {
	return (hash ^ (static_cast<uint64_t>(index) << 32) ^ size) * 1099511628211ULL;
}

Future<Void> run(std::string path, std::string profile) {
	const int n = profile == "overflow" ? 2048 : 65536;
	std::vector<Record> records;
	records.reserve(n);
	for (int i = 0; i < n; ++i)
		records.emplace_back(i, profile == "low", profile == "overflow");
	auto indices = probes({ "shapes", queries, 1, 0, n - width });
	ASSERT(!std::filesystem::exists(path));
	auto* store = keyValueStoreRedwoodV1(path, UID(), {}, cache);
	co_await store->init();
	auto before = readBytes();
	auto start = Clock::now();
	for (int i = 0; i < n; ++i) {
		store->set(KeyValueRef(refBytes(records[i].key), records[i].value()));
		if ((i + 1) % (n / 8) == 0)
			co_await store->commit();
	}
	double seconds = elapsed(start);
	fmt::print("SHAPE,{},insert,{},{},{:.9f},0,{},0\n", profile, n, n, seconds, readBytes() - before);
	checkDirect(path);
	auto layout = co_await redwoodLeafLayout(store);
	co_await closeStore(store);
	struct stat file;
	ASSERT(stat(path.c_str(), &file) == 0);
	fmt::print("SIZE,{},{},{},{},{},{},{}\n",
	           profile,
	           file.st_size,
	           file.st_blocks * 512,
	           layout.leaves,
	           layout.blocks,
	           layout.runs,
	           layout.remapped);

	for (int phase = 0; phase < 3; ++phase) {
		start = Clock::now();
		store = keyValueStoreRedwoodV1(path, UID(), {}, cache);
		co_await store->init();
		double reopen = elapsed(start);
		checkDirect(path);
		int count = 0;
		uint64_t hash = offsetBasis;
		before = readBytes();
		start = Clock::now();
		for (int i : indices) {
			auto key = refBytes(records[i].key);
			if (phase < 2) {
				Future<Optional<Value>> read =
				    phase == 0 ? store->readValue(key) : store->readValuePrefix(key, 16);
				auto value = co_await read;
				auto expected = records[i].value();
				if (phase == 1)
					expected = expected.substr(0, std::min(expected.size(), 16));
				ASSERT(value.present() && value.get() == expected);
				hash = fold(hash, i, expected.size());
				++count;
			} else {
				auto rows = co_await store->readRange(
				    KeyRangeRef(key, refBytes(records[i + width].key)), width, limit);
				ASSERT(rows.more && rows.size() <= width);
				int bytes = 0;
				for (int j = 0; j < rows.size(); ++j) {
					const auto& expected = records[i + j];
					ASSERT(bytes < limit);
					ASSERT(rows[j].key == refBytes(expected.key) && rows[j].value == expected.value());
					bytes += 128 + rows[j].value.size();
					hash = fold(hash, i + j, rows[j].value.size());
					++count;
				}
				ASSERT(bytes >= limit || rows.size() == width);
			}
		}
		seconds = elapsed(start);
		fmt::print("SHAPE,{},{},{},{},{:.9f},{},{},{:.9f}\n",
		           profile,
		           phase == 0 ? "point" : (phase == 1 ? "prefix" : "range"),
		           queries,
		           count,
		           seconds,
		           hash,
		           readBytes() - before,
		           reopen);
		co_await closeStore(store);
	}
}
} // namespace shapes

TEST_CASE(":/redwood/performance/shapes") {
	struct Restore {
		int size = SERVER_KNOBS->REDWOOD_DEFAULT_PAGE_SIZE;
		~Restore() { setServerKnob("redwood_default_page_size", KnobValueRef::create(size)); }
	} restore;
	const char* size = std::getenv("REDWOOD_COMPARE_PAGE_SIZE");
	int pageSize = size ? std::stoi(size) : restore.size;
	ASSERT(pageSize == 4096 || pageSize == 8192);
	setServerKnob("redwood_default_page_size", KnobValueRef::create(pageSize));
	ASSERT(SERVER_KNOBS->REDWOOD_DEFAULT_PAGE_SIZE == pageSize);
	ASSERT(SERVER_KNOBS->REDWOOD_KVSTORE_RANGE_PREFETCH);
	static constexpr const char* profiles[] = { "low", "high", "overflow" };
	for (auto profile : profiles)
		co_await shapes::run(params.getDataDir() + "/" + profile + ".redwood-v1", profile);
}
