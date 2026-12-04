# SPDX-License-Identifier: Apache-2.0
"""Compare Linux direct writes and cold reads after fragmented updates."""

import argparse
import csv
import math
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from statistics import median
from typing import NamedTuple

GROUPED = ("forward", "reverse", "random")
COUNT = 1 << 18
GROUPS = COUNT // 256
WRITES = {
    "insert": COUNT - GROUPS,
    "fill": GROUPS,
    "overwrite": GROUPS,
    "clear": 1952,
    "after_reopen": 960,
}
# Queries, signed width, stride, jitter.
READS = {
    "point": (2048, 1, 128, 32),
    "forward": (1024, 64, 256, 96),
    "reverse": (1024, -64, 256, 96),
    "sweep": (256, 1024, 1024, 0),
    "reverse_sweep": (256, -1024, 1024, 0),
    "random": (4096, 1, 0, COUNT),
    "prefix": (16384, 1, 0, 256),
    "limited": (1024, 64, 256, 96),
}


def model():
    # Integer value prefixes. None means absent and -1 means present/empty.
    # The first two write phases together insert all keys.
    data = list(range(COUNT))
    for group in range(GROUPS):
        i = group * 256 + 64 + group % 32
        data[i] |= 1 << 31
    for stripe in range(0, COUNT, 64 * 256):
        for base in range(stripe, stripe + 60 * 256, 256):
            data[base + 128 : base + 136] = [-1] + [None] * 7
            data[base + 224] |= 1 << 30
        data[stripe + 60 * 256 : stripe + 64 * 256] = [-1] + [None] * 1023
    return data


def probes(name):
    queries, width, stride, jitter = READS[name]
    state = 42

    def draw(limit):
        nonlocal state
        state ^= (state << 13) & 0xFFFFFFFF
        state ^= state >> 17
        state ^= (state << 5) & 0xFFFFFFFF
        return state % limit

    order = list(range(queries))
    if stride and jitter:
        for i in range(queries - 1, 0, -1):
            j = draw(i + 1)
            order[i], order[j] = order[j], order[i]
    elif name == "reverse_sweep":
        order.reverse()
    for q, group in enumerate(order):
        start = group * stride + (draw(jitter) if jitter else 0)
        rows = range(start, start + abs(width))
        yield reversed(rows) if width < 0 or (name == "limited" and q % 2) else rows


def expected_results(grouped=False):
    """Expected counts, checksum, and minimum storage reads/writes per phase."""
    expected = {p: (n, 0, 0, 0, 4096) for p, n in WRITES.items()}
    data = model()
    for name, (queries, width, _, _) in READS.items():
        if grouped and name not in GROUPED:
            continue
        count = payload = 0
        h = 14695981039346656037
        for query in probes(name):
            used = 0
            for i in query:
                value = data[i]
                if value is None:
                    if width != 1:
                        continue
                    encoded = i | (1 << 28)
                else:
                    count += 1
                    size = 0 if value == -1 else 100
                    payload += size
                    used += size + 32
                    encoded = i | (1 << 29) if value == -1 else value
                for b in encoded.to_bytes(4, "big"):
                    h = ((h ^ b) * 1099511628211) & 0xFFFFFFFFFFFFFFFF
                if name == "limited" and used >= 133:
                    break
        if name == "prefix":
            minimum = 4096
        elif name in ("point", "random", "limited"):
            minimum = (queries * 4096 * 4 + 4) // 5
        else:
            minimum = payload
        expected[name] = (queries, count, h, minimum, 0)
    return expected


class Sample(NamedTuple):
    ops: int
    rows: int
    seconds: float
    read_bytes: int
    write_bytes: int
    checksum: int
    reopen_seconds: float
    reopen_bytes: int


def positive_time(field):
    seconds = float(field)
    if not math.isfinite(seconds) or seconds <= 0:
        raise ValueError(f"Invalid time: {field}")
    return seconds


def parse(output, expected, grouped=False):
    markers = [line for line in output.splitlines() if line.startswith("GROUP,")]
    if markers != (["GROUP,64"] if grouped else []):
        raise ValueError(f"Unexpected request group size: {markers}")
    samples, opens, layouts = {}, {}, {}
    for line in output.splitlines():
        if line.startswith("LAYOUT,"):
            _, stage, *fields = line.split(",")
            leaves, blocks, runs, remapped = map(int, fields)
            if stage in layouts or not (
                1 < leaves <= blocks and 1 <= runs <= blocks and 0 <= remapped <= leaves
            ):
                raise ValueError(f"Invalid layout: {line}")
            layouts[stage] = leaves, blocks, runs, remapped
        elif line.startswith("REOPEN,"):
            _, phase, time, read = line.split(",")
            if phase in opens or phase in samples or int(read) < 0:
                raise ValueError(f"Invalid reopen: {line}")
            opens[phase] = positive_time(time), int(read)
        elif line.startswith("FRAG,"):
            _, phase, ops, rows, time, read, written, check = line.split(",")
            if phase not in expected or phase in samples:
                raise ValueError(f"Unknown or duplicate phase: {line}")
            s = Sample(
                int(ops),
                int(rows),
                positive_time(time),
                int(read),
                int(written),
                int(check),
                *opens.get(phase, (0.0, 0)),
            )
            n, r, h, min_read, min_write = expected[phase]
            if (s.ops, s.rows, s.checksum) != (n, r, h):
                raise ValueError(
                    f"Expected {n} operations, {r} rows and checksum {h}: {line}"
                )
            if s.read_bytes < min_read or s.write_bytes < min_write:
                raise ValueError(
                    f"Expected at least {min_read} read and {min_write} write bytes: {line}"
                )
            samples[phase] = s
    if (
        set(samples) != set(expected)
        or set(opens) != set(GROUPED if grouped else READS) | {"after_reopen"}
        or set(layouts) != {"before", "after"}
    ):
        raise ValueError("Missing or unexpected measurement")
    leaves, _, runs, _ = layouts["after"]
    if 10 * (runs - 1) < leaves - 1:
        raise ValueError(f"Insufficient fragmentation: {runs} runs for {leaves} leaves")
    return samples, {"insert": layouts["before"], "after_reopen": layouts["after"]}


def summarize(samples, phases):
    passed = True
    print(
        "Phase             C++ s     Rust s   Rust/C++ throughput   With reopen",
        file=sys.stderr,
    )
    for phase in phases:
        cpp, rust = ([s[phase] for s in samples[e]] for e in ("cpp", "rust"))
        c, r = (median(s.seconds for s in rows) for rows in (cpp, rust))
        c_total, r_total = (
            median(s.seconds + s.reopen_seconds for s in rows) for rows in (cpp, rust)
        )
        print(
            f"{phase:14} {c:9.6f}  {r:9.6f}   {c/r:19.3f}   {c_total/r_total:11.3f}",
            file=sys.stderr,
        )
        passed &= r <= c
    return 0 if passed else 2


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cpp", type=Path, help="path to fdbserver_kvstore_test")
    parser.add_argument("rust", type=Path, help="path to release/examples/fragmented")
    parser.add_argument(
        "disk", type=Path, help="directory on a block-backed filesystem"
    )
    parser.add_argument("--cpu", type=int, required=True)
    parser.add_argument("--pairs", type=int, default=6)
    parser.add_argument("--cpp-page-size", type=int, choices=(4096, 8192), default=4096)
    parser.add_argument(
        "--grouped",
        action="store_true",
        help="measure batches of 64 independent cold reads",
    )
    args = parser.parse_args()
    if (
        sys.platform != "linux"
        or args.cpu not in os.sched_getaffinity(0)
        or args.pairs < 1
    ):
        parser.error("Select Linux, an allowed CPU and a positive number of pairs")

    expected = expected_results(args.grouped)
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(
        [
            "cpp_page_size",
            "cpu",
            "pair",
            "engine",
            "phase",
            *Sample._fields,
            "leaves",
            "blocks",
            "runs",
            "remapped",
        ]
        + (["group_size"] if args.grouped else [])
    )
    samples = {"cpp": [], "rust": []}
    for pair in range(args.pairs):
        order = ("cpp", "rust") if pair % 2 == 0 else ("rust", "cpp")
        for engine in order:
            with tempfile.TemporaryDirectory(dir=args.disk.resolve()) as d:
                options = (
                    [
                        "--seed",
                        "42",
                        "--data-dir",
                        str(Path(d) / "data"),
                        "--filter",
                        (
                            ":/redwood/performance/grouped"
                            if args.grouped
                            else ":/redwood/performance/fragmented"
                        ),
                    ]
                    if engine == "cpp"
                    else [str(Path(d) / "store")]
                    + (["--grouped"] if args.grouped else [])
                )
                result = subprocess.run(
                    [
                        "taskset",
                        "-c",
                        str(args.cpu),
                        getattr(args, engine).resolve(),
                        *options,
                    ],
                    cwd=d,
                    env=dict(
                        os.environ, REDWOOD_COMPARE_PAGE_SIZE=str(args.cpp_page_size)
                    ),
                    text=True,
                    capture_output=True,
                    check=False,
                )
                if result.returncode:
                    sys.stderr.write(result.stdout + result.stderr)
                    result.check_returncode()
                data, layouts = parse(result.stdout, expected, args.grouped)
            samples[engine].append(data)
            for phase, sample in data.items():
                writer.writerow(
                    [
                        args.cpp_page_size,
                        args.cpu,
                        pair + 1,
                        engine,
                        phase,
                        *sample,
                        *layouts.get(phase, ("",) * 4),
                    ]
                    + ([64 if phase in GROUPED else 1] if args.grouped else [])
                )
            sys.stdout.flush()
    return summarize(samples, GROUPED if args.grouped else expected)


if __name__ == "__main__":
    sys.exit(main())
