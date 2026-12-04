# SPDX-License-Identifier: Apache-2.0
"""Compare record shapes with Linux direct I/O. Write measurements to stdout."""

import argparse
import csv
import math
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from statistics import median

PROFILES = {"low": 65536, "high": 65536, "overflow": 2048}
PHASES = ("insert", "point", "prefix", "range")
SIZES = ("file_bytes", "allocated_bytes", "leaves", "blocks", "runs", "remapped")


def expected(profile, phase):
    n = PROFILES[profile]
    if phase == "insert":
        return n, n, 0
    lengths = (
        [0, 31, 128, 4000, 4080, 5000, 8200, 65536]
        if profile == "overflow"
        else [64, 96, 128, 224]
    )
    state, rows, digest = 42, 0, 14695981039346656037
    for _ in range(512):
        state ^= (state << 13) & 0xFFFFFFFF
        state ^= state >> 17
        state ^= (state << 5) & 0xFFFFFFFF
        start = state % (n - 8)
        total = 0
        for i in range(start, start + (8 if phase == "range" else 1)):
            size = lengths[i % len(lengths)]
            if phase == "prefix":
                size = min(16, size)
            rows += 1
            digest = ((digest ^ (i << 32) ^ size) * 1099511628211) & 0xFFFFFFFFFFFFFFFF
            total += 128 + size
            if total >= 4096:
                break
    return 512, rows, digest


def parse(log):
    sizes, samples = {}, {}
    for line in log.splitlines():
        if line.startswith("SIZE,"):
            _, profile, *values = line.split(",")
            length, allocated, leaves, blocks, runs, remapped = map(int, values)
            if not (
                profile in PROFILES
                and profile not in sizes
                and 0 < leaves <= blocks <= length // 4096
                and allocated > 0
                and 0 < runs <= blocks
                and 0 <= remapped <= leaves
            ):
                raise ValueError(line)
            sizes[profile] = values
        if line.startswith("SHAPE,"):
            _, profile, phase, queries, rows, seconds, digest, read, reopen = (
                line.split(",")
            )
            if not (
                profile in PROFILES
                and phase in PHASES
                and (profile, phase) not in samples
                and (int(queries), int(rows), int(digest)) == expected(profile, phase)
                and math.isfinite(float(seconds))
                and float(seconds) > 0
                and math.isfinite(float(reopen))
                and (float(reopen) == 0 if phase == "insert" else float(reopen) > 0)
                and int(read) >= (0 if phase == "insert" else 1 << 20)
            ):
                raise ValueError(line)
            samples[profile, phase] = (queries, rows, seconds, digest, read, reopen)
    if len(samples) != len(PROFILES) * len(PHASES) or sizes.keys() != PROFILES.keys():
        raise ValueError("missing result or layout")
    return sizes, samples


def run(engine, args, directory):
    options = (
        [
            "--seed",
            "42",
            "--data-dir",
            str(directory / "data"),
            "--filter",
            ":/redwood/performance/shapes",
        ]
        if engine == "cpp"
        else [str(directory)]
    )
    result = subprocess.run(
        ["taskset", "-c", str(args.cpu), getattr(args, engine).resolve(), *options],
        cwd=directory,
        check=False,
        env=dict(os.environ, REDWOOD_COMPARE_PAGE_SIZE=str(args.cpp_page_size)),
        text=True,
        capture_output=True,
    )
    if result.returncode:
        sys.stderr.write(result.stdout + result.stderr)
        result.check_returncode()
    return parse(result.stdout)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("cpp", "rust", "disk"):
        parser.add_argument("--" + option, type=Path, required=True)
    parser.add_argument("--cpu", type=int, required=True)
    parser.add_argument("--pairs", type=int, default=3)
    parser.add_argument("--cpp-page-size", type=int, choices=(4096, 8192), default=8192)
    args = parser.parse_args()
    if (
        sys.platform != "linux"
        or args.cpu not in os.sched_getaffinity(0)
        or args.pairs < 1
    ):
        parser.error("Select Linux, an allowed CPU and a positive number of pairs")
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(
        [
            "cpp_page_size",
            "cpu",
            "pair",
            "engine",
            "profile",
            "phase",
            "queries",
            "rows",
            "seconds",
            "checksum",
            "read_bytes",
            "reopen",
            *SIZES,
        ]
    )
    times = {}
    for pair in range(args.pairs):
        for engine in ("cpp", "rust") if pair % 2 == 0 else ("rust", "cpp"):
            with tempfile.TemporaryDirectory(dir=args.disk.resolve()) as d:
                sizes, samples = run(engine, args, Path(d))
            for (profile, phase), sample in samples.items():
                writer.writerow(
                    [
                        args.cpp_page_size,
                        args.cpu,
                        pair + 1,
                        engine,
                        profile,
                        phase,
                        *sample,
                        *sizes[profile],
                    ]
                )
                seconds, reopened = float(sample[2]), float(sample[5])
                times.setdefault((engine, profile, phase), []).append(
                    (seconds, seconds + reopened)
                )
            sys.stdout.flush()
    ok = True
    for profile in PROFILES:
        for phase in PHASES:
            ratios = [
                median(s[i] for s in times["cpp", profile, phase])
                / median(s[i] for s in times["rust", profile, phase])
                for i in (0, 1)
            ]
            ok &= min(ratios) >= 1
            print(
                f"{profile} {phase} C++/Rust {ratios[0]:.3f}x, with reopen {ratios[1]:.3f}x",
                file=sys.stderr,
            )
    return 0 if ok else 2


if __name__ == "__main__":
    sys.exit(main())
