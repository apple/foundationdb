# Compare Redwood on one CPU

The [driver](compare.py) runs a [C++ test](kvstore/RedwoodCompare.cpp) and a
[Rust example](../examples/compare.rs) on the same Linux CPU. It checks their
results and measures elapsed time for each phase. The C++ test uses
`IKeyValueStore` and the existing Redwood implementation. It is off by default.
The Rust binary only depends on this crate.

## Run

Start at the FoundationDB source root with the normal Linux build dependencies,
CMake 3.31 or later, Clang, Ninja, Rust 1.89 or later, Python 3 and `taskset`.
Choose one allowed CPU and a directory on a persistent filesystem. The driver
creates a fresh temporary directory for each process and removes it on exit.

```sh
CC=clang CXX=clang++ cmake -S . -B build -G Ninja \
  -DCMAKE_BUILD_TYPE=Release -DREDWOOD_COMPARE=ON -DUSE_LD=BFD \
  -DUSE_LIBCXX=OFF -DUSE_JEMALLOC=OFF -DWITH_ROCKSDB=OFF -DWITH_GRPC=OFF
cmake --build build --target fdbserver_kvstore_test -j 8
cargo build --manifest-path redwood-rs/Cargo.toml --offline --release --example compare
taskset -pc $$
CPU=26
DISK=/path/to/disk
python3 redwood-rs/bench/compare.py build/bin/fdbserver_kvstore_test \
  redwood-rs/target/release/examples/compare "$DISK" --cpu "$CPU" > comparison.csv
```

Both engines use 4 KiB pages and a 256 MiB page cache budget. Add
`--cpp-page-size 8192` to test the
[default C++ page size](https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/core/ServerKnobs.cpp#L1390).
The budget excludes other allocations and the OS cache. On Linux, C++ normally
[opens an unbuffered file](https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L2196-L2203)
with [kernel asynchronous I/O](https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbrpc/Net2FileSystem.cpp#L322-L336).
[Rust](../src/pager.rs) uses buffered file I/O by default. Both wait for durable commits.
The ratio therefore includes the effects of two storage designs, runtimes and
file formats. It does not isolate the effect of the programming language.

### Require direct I/O for both engines

On a filesystem that supports direct I/O, use the same build and add
`--direct`. Each binary checks the database descriptor for `O_DIRECT`
after loading the data and after reopening the file. These checks run
outside the timers. The driver requires confirmation from both programs
and adds a `direct` column with value 1 to the CSV.

```sh
python3 redwood-rs/bench/compare.py build/bin/fdbserver_kvstore_test \
  redwood-rs/target/release/examples/compare "$DISK" --cpu "$CPU" \
  --direct --pairs 3 --cpp-page-size 4096 > warm-direct-4096.csv
```

Repeat with `--cpp-page-size 8192` and a separate CSV. The engine caches
still hold the data. Use the [cold](cold.md) and [fragmented](fragmented.md)
workloads for direct reads with a smaller cache.

## Workload

The two programs prepare 262,144 ordered, 32-byte binary keys. Groups of 256
keys share a prefix. Each 100-byte value starts with a four-byte integer.
Both programs use xorshift32 with seed 42 to choose identical random indices.
They wait for every 8,192-mutation batch to commit before starting the next one.
All reads use the latest committed version. Each range result owns references
to the pages that contain the returned rows.

| Phase | Timed operations per run |
| --- | --- |
| insert | Insert all 262,144 keys in ascending order |
| point | Read 262,144 random keys |
| forward | Read 32,768 random ranges of 64 keys, ascending |
| reverse | Read 32,768 random ranges of 64 keys, descending |
| overwrite | Set 131,072 random keys, with replacement |
| mixed | Clear 16,384 random ranges of up to 8 keys and set 49,152 random keys |

An untimed full scan checks each initial key and value and warms both caches.
Timed reads hash selected bytes to check traversal order. After overwrites and
again after mixed writes and reopening, each engine hashes every surviving byte
in key order with FNV-1a. Then it checks 1,024 value prefixes and range reads
with varying row and byte limits. The driver compares counts and hashes for
every phase across engines and repetitions. The checks detect divergence but
do not prove correctness for all inputs.

## Decision rule

The driver runs six pairs by default and alternates which engine runs first.
It writes all elapsed times, counts and hashes to CSV. Untimed checks have zero
seconds. For each timed phase it divides the C++ median elapsed time by the
Rust median elapsed time. A ratio of 1.0 means equal throughput. Exit code 0
requires matching checks and a ratio of at least 1.0 in **every** phase. A
slower Rust phase gives exit code 2. A mismatch or failed process stops the run.

This test covers a working set that fits in memory and one outstanding request.
It does not measure cold reads, concurrent workloads, tail latency, long-term
space use, or storage-server performance. See the [recorded results](../results/performance.md).
