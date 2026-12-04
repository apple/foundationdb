# Durable writes and cold reads on a fragmented Redwood file

The [original cold test](cold.md) builds most leaves in key order. This
[driver](fragmented.py) also measures scattered updates. It checks how often
a scan must jump to a different part of the file after those updates.

## Run

Use a Linux block-backed filesystem that supports direct I/O.
[Configure the C++ Release build](README.md#run) with `-DREDWOOD_COMPARE=ON`.
Run from the repository root. Choose an allowed logical CPU and an existing
directory on the target device.

```sh
cmake --build build --target fdbserver_kvstore_test -j 8
cargo build --manifest-path redwood-rs/Cargo.toml --offline --release --example fragmented
python3 -B -m unittest discover -s redwood-rs/bench -p test_fragmented.py
taskset -pc $$
CPU=26
DISK=/path/to/disk
python3 redwood-rs/bench/fragmented.py build/bin/fdbserver_kvstore_test \
  redwood-rs/target/release/examples/fragmented "$DISK" --cpu "$CPU" \
  --pairs 6 --cpp-page-size 4096 > fragmented-4096.csv
```

Also run with `--cpp-page-size 8192` and a separate CSV for the C++ default.
Each process uses a fresh temporary directory. Six valid pairs yield 156 CSV
rows. The driver alternates which engine runs first on the same logical CPU.

## Change the file

The [C++ test](kvstore/RedwoodCompare.cpp) and the
[Rust example](../examples/fragmented.rs) use 262,144 ordered keys. Each key
has 32 bytes. A full value has 100 bytes. Both engines have a 2 MiB shared
page cache budget and check `O_DIRECT` on the database descriptor. Pinned
pages and other memory are outside the budget.

The first phase uses 32 durable commits. Each later write phase uses one.
Timing includes building the mutations and waiting for the final commit.
The two engines visit groups in the same shuffled order after the initial load.

| Phase | Mutations | Change |
| --- | ---: | --- |
| insert | 261,120 | Insert keys in order. Leave one gap at offset 16 per group of 256. |
| fill | 1,024 | Insert the missing keys in random group order. |
| overwrite | 1,024 | Replace one other value per group. |
| clear | 1,952 | Clear 960 ranges of 8 keys and 16 ranges of 1,024 keys. Reinsert the first key of each range with an empty value. |
| after_reopen | 960 | Reopen, then replace one key in each group with a short clear. Time this first durable write separately. |

For example, group zero loses keys 128 through 135. Key 128 comes back
with an empty value. Keys 129 through 135 remain absent. Keys 64 and 224
have different update markers. The first four bytes of a full value
identify the row and its last update.

## Measure the layout

The [C++ walker](kvstore/RedwoodLayout.inc) and [Rust walker](../src/layout.rs)
visit leaf addresses in key order. A **run** is a sequence of consecutive
4 KiB blocks in increasing file-offset order. Addresses 40, 41, 82, 43
form three runs. The C++ walker resolves remapped pages at the current
version. The measurements describe file offsets. They do not reveal which
sectors the device used.

The `insert` CSV row records the initial layout. The `after_reopen` row
records the final layout from an additional isolated reopen. Both inspections
occur outside the timers. The driver requires at least one break in continuity
per ten leaf boundaries in the final layout. Compare `leaves`, `blocks`,
`runs`, and `remapped` across both stages. A shared workload can produce
different layouts in the two file formats.

## Check the reads

Reopen before each phase. The [probe generator](../examples/common/mod.rs)
starts xorshift32 with seed 42. The [read checks](../examples/common/fragmented.rs)
distinguish missing keys, empty values, and all update markers. The store
contains 239,056 live keys, including 976 empty values.

| Phase | Queries | Rows returned | Work |
| --- | ---: | ---: | --- |
| point | 2,048 | 1,689 | One point per shuffled group of 128 |
| forward | 1,024 | 59,495 | One 64-key interval per shuffled group of 256 |
| reverse | 1,024 | 59,495 | The same intervals in reverse key order |
| sweep | 256 | 239,056 | Read the whole store in ascending order, 1,024 key positions at a time |
| reverse_sweep | 256 | 239,056 | Reverse the entire sweep |
| random | 4,096 | 3,730 | Select points with replacement from all 262,144 positions |
| prefix | 16,384 | 15,936 | Probe the first group repeatedly with value-length limits of 0, 4, and 128 |
| limited | 1,024 | 1,920 | Alternate scan direction. Stop after reaching 133 bytes or exhausting a 64-key interval. |

The hot prefix phase repeatedly reads the same small working set. Other
phases cover the larger file. Each engine checks every returned byte and
each range's `more` flag. Timings include these checks. A separate Python
model computes expected row counts and a 64-bit FNV-1a hash over the result
order. The hash includes markers for empty values and missing points.
The two full sweeps check the final durable state. They do not verify every
intermediate write that a later clear or overwrite removed.

## Interpret a run

For each phase the driver reports the C++ median time divided by the Rust
median time. On a completed run, exit code 0 means Rust reached at least
equal throughput in every phase. Exit code 2 means at least one phase fell
short. A second ratio adds the separate reopen time to each sample before
taking the median. It does not affect the exit code. The write timers
include any work deferred until the first commit after reopen. They exclude
initial store creation, reopen, layout inspection, and shutdown.

The driver rejects incomplete measurements and checks the changes in
[Linux storage I/O counters](https://docs.kernel.org/filesystems/proc.html).
It requires at least 4 KiB written in every write phase. For point, random,
and limited queries, the minimum total read is 80% of 4 KiB times the query
count. For the hot prefix phase, it is 4 KiB. For the other scans, it is
the total value payload returned. Reopen reads count separately. These
aggregate checks include index and prefetch traffic. They cannot measure
individual cache misses or exclude device caching.

There is one outstanding application request. The engines may issue several
I/O requests for it. The results include scheduling, file layout, and
recovery costs on this filesystem. They do not measure background cleanup
over a long production workload.

## Submit 64 reads together on one CPU

Use `--grouped` with the same builds to measure a batch of independent
requests. This matches the [default number of concurrent scans and seeks](https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L11016-L11017)
in Redwood’s C++ set test. That test [runs separate loops](https://github.com/apple/foundationdb/blob/25d8e2c080fd4403e99638bad7ae538f2c0f6023/fdbserver/kvstore/VersionedBTree.cpp#L11144-L11163).
Here the next group starts only after both the reads and the checks for the
previous group finish.

```sh
python3 redwood-rs/bench/fragmented.py build/bin/fdbserver_kvstore_test \
  redwood-rs/target/release/examples/fragmented "$DISK" --cpu "$CPU" \
  --grouped --pairs 6 --cpp-page-size 4096 > grouped-4096.csv
```

The three measured phases are `forward`, `reverse`, and `random`. They
use the same file preparation, probes, result checks, I/O thresholds, and
checksums as the default mode. C++ submits 64 requests before it waits for
any result. Rust passes the 64 requests to `Snapshot::prefetch_ranges`
and then reads the results. Both programs check results in submission
order. The timer includes all prefetch work and waits. The test limits
application requests per group. The device queue depth can differ.

The driver adds `group_size` to the CSV. Six pairs yield 96 rows. It
records the five setup phases and layout for each run. Only the three read
phases count toward the pass rule in this mode. The full forward and reverse
sweeps run in the default mode. Run both modes to check the whole file and
measure each durable write phase.

## Read a file with fragmented filesystem extents

A scan can jump between leaf offsets even if the filesystem stores the
entire file in one region. Use `--extents` to test the effect of splitting
the file itself across many regions. This mode needs
[`filefrag`](https://man7.org/linux/man-pages/man8/filefrag.8.html) on
`PATH` and a filesystem such as ext4 that supports
[`FALLOC_FL_COLLAPSE_RANGE`](https://man7.org/linux/man-pages/man2/fallocate.2.html).

```sh
python3 redwood-rs/bench/fragmented.py build/bin/fdbserver_kvstore_test \
  redwood-rs/target/release/examples/fragmented "$DISK" --cpu "$CPU" \
  --extents --pairs 6 --cpp-page-size 4096 > extents-4096.csv
```

Each engine prepares and closes its own database. Within the temporary
directory, the driver makes a separate copy. It writes 256 KiB chunks
with 64 KiB of padding between chunks. It syncs the file, removes the
padding from last to first, and syncs again. It requires the same byte
length and SHA-256 as the original, and at least 32 filesystem extents in
the copy. It only accepts input files up to 1 GiB. Free space must cover
both files and the temporary padding.

The driver starts a fresh process to read the copy. It records
`extents_before`, `extents_after`, `file_bytes`, and the common `sha256`
on the `after_reopen` CSV row. These fields compare two files **within**
one engine run. C++ and Rust have different file layouts. File sizes
and extent counts can differ. The count covers the entire file, including
metadata and free space. It cannot identify which device sectors served
an individual query.

All eight serial read phases count toward the pass rule. The five write
phases prepared the original file and appear in the CSV for context.
The copy and its checks are outside the timers. Direct I/O and the minimum
read-byte checks still apply. Device caches may remain warm. Run
`--grouped` separately.
