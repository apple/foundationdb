# SPDX-License-Identifier: Apache-2.0
"""Run the Linux direct I/O comparison and write per-phase CSV to stdout."""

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

COUNT = 1 << 20
# Queries, rows per query, minimum aggregate read_bytes (excluding reopen).
PHASES = {
    "point": (8192, 1, 8192 * 4096),
    "forward": (4096, 64, 4096 * 64 * 100),
    "reverse": (4096, 64, 4096 * 64 * 100),
    "sweep": (1024, 1024, COUNT * 100),
    "random": (16384, 1, (16384 * 4096 * 4 + 4) // 5),
}


def indices(phase):
    state = 42

    def draw(limit):
        nonlocal state
        state ^= (state << 13) & 0xFFFFFFFF
        state ^= state >> 17
        state ^= (state << 5) & 0xFFFFFFFF
        return state % limit

    queries, width, _ = PHASES[phase]
    if phase == "sweep":
        yield from range(COUNT)
    elif phase == "random":
        for _ in range(queries):
            yield draw(COUNT)
    else:
        blocks = list(range(queries))
        for i in range(queries - 1, 0, -1):
            j = draw(i + 1)
            blocks[i], blocks[j] = blocks[j], blocks[i]
        for block in blocks:
            start = block * (COUNT // queries) + draw(32 if phase == "point" else 96)
            rows = range(start, start + width)
            yield from reversed(rows) if phase == "reverse" else rows


def checksum(phase):
    """FNV-1a over the expected sequence of big-endian record indices."""
    h = 14695981039346656037
    for index in indices(phase):
        for byte in index.to_bytes(4, "big"):
            h = ((h ^ byte) * 1099511628211) & 0xFFFFFFFFFFFFFFFF
    return h


class Sample(NamedTuple):
    queries: int
    rows: int
    seconds: float
    read_bytes: int
    checksum: int
    reopen_seconds: float
    reopen_bytes: int


def parse(output, expected):
    phases = {}
    for line in output.splitlines():
        if not line.startswith("COLD,"):
            continue
        _, phase, queries, rows, seconds, reads, check, reopen, startup = line.split(
            ","
        )
        if phase not in PHASES or phase in phases:
            raise ValueError(f"Unknown or duplicate phase: {line}")
        s = Sample(
            int(queries),
            int(rows),
            float(seconds),
            int(reads),
            int(check),
            float(reopen),
            int(startup),
        )
        q, width, minimum = PHASES[phase]
        if (s.queries, s.rows, s.checksum) != (q, q * width, expected[phase]):
            raise ValueError(f"Wrong query count, row count, or checksum: {line}")
        if not all(math.isfinite(t) and t > 0 for t in (s.seconds, s.reopen_seconds)):
            raise ValueError(f"Invalid elapsed time: {line}")
        if s.reopen_bytes < 0:
            raise ValueError(f"Negative read bytes during reopen: {line}")
        if s.read_bytes < minimum:
            raise ValueError(f"Expected at least {minimum} query read bytes: {line}")
        phases[phase] = s
    if set(phases) != set(PHASES):
        raise ValueError(f"Missing phases: {set(PHASES) - set(phases)}")
    return phases


def run(engine, args, directory, expected):
    options = (
        [
            "--seed",
            "42",
            "--data-dir",
            str(directory / "data"),
            "--filter",
            ":/redwood/performance/cold",
        ]
        if engine == "cpp"
        else [str(directory / "store")]
    )
    result = subprocess.run(
        ["taskset", "-c", str(args.cpu), getattr(args, engine).resolve(), *options],
        cwd=directory,
        env=dict(os.environ, REDWOOD_COMPARE_PAGE_SIZE=str(args.cpp_page_size)),
        text=True,
        capture_output=True,
        check=False,
    )
    if result.returncode:
        sys.stderr.write(result.stdout + result.stderr)
        result.check_returncode()
    return parse(result.stdout, expected)


def metrics(samples, phase):
    rows = [s[phase] for s in samples]
    return (
        median(s.seconds for s in rows),
        median(s.reopen_seconds for s in rows),
        median(s.reopen_seconds + s.seconds for s in rows),
    )


def summarize(samples):
    passed = True
    print(
        "              Query seconds       Reopen seconds      Rust/C++ throughput",
        file=sys.stderr,
    )
    print(
        "Phase          C++      Rust         C++      Rust     Query   With reopen",
        file=sys.stderr,
    )
    for phase in PHASES:
        cpp, cpp_open, cpp_total = metrics(samples["cpp"], phase)
        rust, rust_open, rust_total = metrics(samples["rust"], phase)
        print(
            f"{phase:8} {cpp:9.6f} {rust:9.6f}   {cpp_open:9.6f} {rust_open:9.6f}"
            f"   {cpp / rust:7.3f}   {cpp_total / rust_total:10.3f}",
            file=sys.stderr,
        )
        passed &= rust <= cpp
    return 0 if passed else 2


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cpp", type=Path, help="path to fdbserver_kvstore_test")
    parser.add_argument("rust", type=Path, help="path to release/examples/cold")
    parser.add_argument(
        "disk", type=Path, help="directory on a block-backed filesystem"
    )
    parser.add_argument("--cpu", type=int, required=True)
    parser.add_argument("--pairs", type=int, default=6)
    parser.add_argument("--cpp-page-size", type=int, choices=(4096, 8192), default=4096)
    args = parser.parse_args()
    if (
        sys.platform != "linux"
        or args.cpu not in os.sched_getaffinity(0)
        or args.pairs < 1
    ):
        parser.error("Select Linux, an allowed CPU and a positive number of pairs")

    expected = {phase: checksum(phase) for phase in PHASES}
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(
        ["cpp_page_size", "cpu", "pair", "engine", "phase", *Sample._fields]
    )
    samples = {"cpp": [], "rust": []}
    for pair in range(args.pairs):
        order = ("cpp", "rust") if pair % 2 == 0 else ("rust", "cpp")
        for engine in order:
            with tempfile.TemporaryDirectory(dir=args.disk.resolve()) as d:
                phases = run(engine, args, Path(d), expected)
            samples[engine].append(phases)
            for phase, sample in phases.items():
                writer.writerow(
                    [args.cpp_page_size, args.cpu, pair + 1, engine, phase, *sample]
                )
            sys.stdout.flush()

    return summarize(samples)


if __name__ == "__main__":
    sys.exit(main())
