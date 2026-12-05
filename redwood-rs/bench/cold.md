# Compare Redwood reads after reopen on one CPU

Use this test to measure reads when the data exceeds the engine cache. The
[driver](cold.py) compares the [C++ storage interface](kvstore/RedwoodCompare.cpp)
with the [standalone Rust store](../examples/cold.rs). Each binary checks that
Linux opened the database with `O_DIRECT`. The driver also requires evidence
that the timed queries caused storage reads.

## Run

Use a Linux host and a block-backed filesystem that supports direct I/O. From
the repository root, [configure the C++ Release build](README.md#run) with
`-DREDWOOD_COMPARE=ON`. Run the following commands. Set `CPU` to an allowed
logical CPU and `DISK` to an existing directory on the target device.

```sh
cmake --build build --target fdbserver_kvstore_test -j 8
cargo build --manifest-path redwood-rs/Cargo.toml --offline --release --example cold
python3 -B -m unittest discover -s redwood-rs/bench -p test_cold.py
taskset -pc $$
CPU=26
DISK=/path/to/disk
python3 redwood-rs/bench/cold.py build/bin/fdbserver_kvstore_test \
  redwood-rs/target/release/examples/cold "$DISK" --cpu "$CPU" \
  --pairs 6 --cpp-page-size 4096 > cold-4096.csv
```

Repeat with `--cpp-page-size 8192` and a separate CSV to test the
[default C++ page size](https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/core/ServerKnobs.cpp#L1390).
Rust uses 4 KiB blocks. Record the CPU model, storage device, filesystem,
compiler versions, build flags, and tested revision with the results.

## Workload

Each process creates a fresh store, writes 1,048,576 ordered keys, and waits
for a durable commit every 8,192 sets. Each key has 32 bytes and each value
has 100 bytes. The logical data totals 132 MiB. Each engine has an 8 MiB
shared page cache budget. Other allocations, pinned pages, and device caches
are outside that budget.

The process closes and reopens the store before **each phase**. It checks the
database descriptor flags and measures the change in `read_bytes` from
`/proc/self/io` for reopen and for the queries separately. It runs one query at
a time. Probe selection, initial writes, open, and close are outside query
time. Query time includes key construction, result validation, and hashing.

| Phase | Queries | Rows per query | Access order | Minimum query read bytes |
| --- | ---: | ---: | --- | ---: |
| point | 8,192 | 1 | One key per group of 128, shuffled groups | 33,554,432 |
| forward | 4,096 | 64 | One ascending range per group of 256, shuffled groups | 26,214,400 |
| reverse | 4,096 | 64 | Same ranges and group order, descending within each range | 26,214,400 |
| sweep | 1,024 | 1,024 | Adjacent ascending ranges covering the whole store | 104,857,600 |
| random | 16,384 | 1 | Pseudorandom keys across the store, with replacement | 53,687,092 |

Each phase starts xorshift32 at seed 42. The first three phases shuffle the
groups with Fisher–Yates. The starting offset within a group is below 32 for
points and below 96 for ranges. Each binary checks the full value, and each
range also checks the keys, row count, and `more` flag. The driver independently
computes the expected FNV-1a hash of the four-byte big-endian record indices
in result order.

## Read the results

The driver checks the allowed CPU set and uses [taskset](https://man7.org/linux/man-pages/man1/taskset.1.html)
to start each engine on the same logical CPU. It alternates which engine runs
first. Six pairs produce 60 CSV rows. Each row includes the query and row
counts, elapsed seconds, storage bytes, checksum, reopen seconds, and reopen
bytes. A failed process, missing phase, checksum or count mismatch, invalid
time, or insufficient I/O stops the run. Discard incomplete CSV files.

For each phase, divide the C++ median query time by the Rust median query
time. A ratio of 1.0 means equal throughput. For a completed run, exit code 0
means Rust met or exceeded the C++ median in all five phases. Exit code 2
means at least one Rust median was slower. The summary also shows the ratio
using each run’s reopen time plus query time. This second ratio does not
affect the exit code. Check both when startup cost matters.

## Check the recorded comparison

To check the [final CSV](../results/cold.csv) without running the engines,
run this command from the repository root. It checks all 24 runs against
the driver's expected counts, independent checksums and minimum storage
reads, then recomputes both tables.

```sh
PYTHONPATH=redwood-rs/bench python3 -B - <<'CHECK'
import csv
import cold

expected = {p: cold.checksum(p) for p in cold.PHASES}
with open("redwood-rs/results/cold.csv") as f:
    rows = list(csv.DictReader(f))
assert len(rows) == 24 * len(expected)
assert len({r["cpu"] for r in rows}) == 1
for size in ("4096", "8192"):
    runs = {"cpp": [], "rust": []}
    for pair in range(1, 7):
        for engine in runs:
            lines = []
            for r in rows:
                if (r["cpp_page_size"], r["pair"], r["engine"]) == (size, str(pair), engine):
                    values = [r[field] for field in cold.Sample._fields]
                    lines.append(",".join(["COLD", r["phase"], *values]))
            runs[engine].append(cold.parse("\n".join(lines), expected))
    print(f"C++ page size {size}", flush=True)
    assert cold.summarize(runs) == 0
CHECK
```

## Limits

The minimum for point reads averages 4 KiB per query. The random phase
requires 80% of that amount because keys can repeat. Range phases require
at least the total value bytes. These are aggregate checks for both C++ page
sizes. Index reads and prefetch can contribute to the total.
[Linux counts bytes requested from the storage layer](https://docs.kernel.org/filesystems/proc.html#read-bytes)
for the process. This counter cannot establish a miss for every query or
separate device cache hits from media reads.

Reopening resets engine state. Direct I/O bypasses the usual file data cache.
Neither step clears device caches or reserves the CPU against other tasks.
Each engine may fetch several pages for one query. The results include
differences in disk layout, decoding, and I/O scheduling. They say nothing
about cold writes, concurrent requests, or performance on another device.
