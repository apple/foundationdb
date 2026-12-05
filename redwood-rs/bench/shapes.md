# Compare prefix sharing and value sizes on one CPU

Use this test when you want to know if a longer shared key prefix saves space or if values that span pages slow down reads. The [C++](kvstore/RedwoodShapes.inc) and [Rust](../examples/shapes.rs) programs run the same workload. The [driver](shapes.py) checks their results against an independent model.

## Run

On x86-64 or AArch64 Linux, [configure a C++ Release build](README.md#run) with `-DREDWOOD_COMPARE=ON`. Run from the repository root. Set `CPU` to an allowed logical CPU and `DISK` to an existing directory on a block device that supports direct I/O.

```sh
cmake --build build --target fdbserver_kvstore_test -j 8
cargo build --manifest-path redwood-rs/Cargo.toml --offline --release --example shapes
python3 -B -m unittest discover -s redwood-rs/bench -p test_shapes.py
taskset -pc $$
CPU=26
DISK=/path/to/disk
python3 redwood-rs/bench/shapes.py --cpp build/bin/fdbserver_kvstore_test \
  --rust redwood-rs/target/release/examples/shapes --disk "$DISK" --cpu "$CPU" \
  --pairs 3 --cpp-page-size 8192 > shapes-8192.csv
```

Repeat with `--cpp-page-size 4096` and a separate CSV. Each pair runs both engines on the selected CPU. The first pair starts with C++. The order alternates after each pair.

## Records

A key has 128 bytes. Four bytes hold the record number in big-endian order. The other 124 bytes are all `/`. Two consecutive keys typically share 3 bytes in the low profile and 127 bytes in the high profile. The overflow profile includes an empty value and values that cross the 4 KiB and 8 KiB page boundaries.

| Profile | Records | Number position in key | Repeating value sizes in bytes | Total key and value bytes |
| --- | ---: | --- | --- | ---: |
| Low | 65,536 | First 4 bytes | 64, 96, 128, 224 | 16,777,216 |
| High | 65,536 | Last 4 bytes | 64, 96, 128, 224 | 16,777,216 |
| Overflow | 2,048 | Last 4 bytes | 0, 31, 128, 4,000, 4,080, 5,000, 8,200, 65,536 | 22,527,744 |

All nonempty values start with the record number and repeat its low byte. Both programs build the expected records and probe indices before timing. Each store gets a 2 MiB page cache budget. The program checks `O_DIRECT` on the file descriptor. A cold phase starts after close and reopen. Device and host caches are outside the test's control.

## What the driver checks

- Insert all records in ascending key order. Wait for eight durable commits. The timer includes the sets and commits.
- Measure [leaf layout](../src/layout.rs) outside the timer. Count 4 KiB file blocks in ascending key order. A gap or backward step starts a new run. The [C++ probe](kvstore/RedwoodLayout.inc) resolves single-page logical IDs at the selected commit version. Multi-page links already contain physical IDs. These counts describe file offsets. They do not reveal placement on the device.
- Close the file and record its apparent length and allocated size (`st_blocks × 512`). These include space for metadata, old pages and any reserved capacity.
- Reopen separately for point, prefix and range reads. Each phase uses the same 512 random starting positions, sampled with replacement with seed 42. Point reads check the whole value. Prefix reads check up to the first 16 bytes. Ranges request up to 8 rows and stop when the key and value bytes reach or exceed 4,096. The row that crosses the limit belongs in the result.
- Check each returned value or prefix, every range key, the row count and the limit flag. The driver checks a digest of the result indices and lengths. Probes sample the inserted records. This test does not scan every key.
- Require at least 1 MiB of `read_bytes` from `/proc/self/io` during each read phase. Reopen and descriptor checks are outside the query timer. Result checking and digest calculation are inside it.

The driver writes all measurements to standard output and median ratios to standard error. A ratio of 1 means equal time. A higher ratio favors Rust. Exit code 2 from a completed comparison means at least one median fell below 1, with or without reopen time. The shape-specific ratios can vary with storage latency and the number of pairs.
