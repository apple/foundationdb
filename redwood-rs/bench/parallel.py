# SPDX-License-Identifier: Apache-2.0
"""Measure scaling of Rust readers on a single prepared Redwood file."""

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

from fragmented import GROUPED, expected_results, model, probes

MASK = (1 << 64) - 1
WORKERS = (1, 2, 4, 8)


def expected():
    values = model()
    serial = expected_results()
    output = {}
    for name in (
        "warm_point",
        "warm_forward",
        "warm_reverse",
        *GROUPED,
        "sweep",
        "reverse_sweep",
    ):
        warm = name.startswith("warm_")
        point = name in ("warm_point", "random")
        repeats = 256 if warm else 1
        if warm:
            width = 1 if point else 64
            order = []
            for lane in range(8):
                for q in range(1024 // width):
                    start = lane * 1024 + (q * 167 * width) % 1024
                    indices = range(start, start + width)
                    order.append(
                        reversed(indices) if name == "warm_reverse" else indices
                    )
        else:
            order = list(probes(name))
        count = digest = 0
        per_lane = len(order) // 8
        for offset in range(0, len(order), per_lane):
            markers = bytearray()
            for query in order[offset : offset + per_lane]:
                for i in query:
                    value = values[i]
                    if value is None:
                        if not point:
                            continue
                        code = i | 1 << 28
                    else:
                        count += repeats
                        code = i | 1 << 29 if value == -1 else value
                    markers.extend(code.to_bytes(4, "big"))
            h = 14695981039346656037
            for byte in markers * repeats:
                h = ((h ^ byte) * 1099511628211) & MASK
            digest = (((digest << 7) & MASK) | (digest >> 57)) ^ h
        minimum = 0 if warm else serial[name][3]
        output[name] = len(order) * repeats, count, digest, minimum
        if name in GROUPED:
            output["grouped_" + name] = output[name]
    return output


class Sample(NamedTuple):
    ops: int
    rows: int
    seconds: float
    total_seconds: float
    read_bytes: int
    checksum: int


def parse(output, workers, checks):
    phases = {}
    for line in output.splitlines():
        if not line.startswith("PAR,"):
            continue
        _, n, phase, ops, rows, sec, total, reads, digest = line.split(",")
        if int(n) != workers or phase in phases or phase not in checks:
            raise ValueError(f"Unexpected measurement: {line}")
        s = Sample(
            int(ops), int(rows), float(sec), float(total), int(reads), int(digest)
        )
        if not (0 < s.seconds <= s.total_seconds < math.inf):
            raise ValueError(f"Invalid timing: {line}")
        q, count, h, minimum = checks[phase]
        if (s.ops, s.rows, s.checksum) != (q, count, h):
            raise ValueError(f"Wrong counts or hash: {line}")
        if s.read_bytes < minimum or (minimum == 0 and s.read_bytes != 0):
            raise ValueError(f"Unexpected query read bytes: {line}")
        phases[phase] = s
    if phases.keys() != checks.keys():
        raise ValueError("Incomplete measurements")
    return phases


def check_cpus(cpus):
    if len(cpus) != 8 or not set(cpus) <= os.sched_getaffinity(0):
        raise ValueError("Pass eight allowed CPU IDs")
    cores = set()
    for cpu in cpus:
        root = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
        core = tuple(
            int((root / k).read_text()) for k in ("physical_package_id", "core_id")
        )
        if min(core) < 0 or core in cores:
            raise ValueError("Each CPU must be on a distinct known core")
        cores.add(core)


def summarize(samples, phases):
    print(
        "Phase             Workers  Query (s)  Full (s)   Query speedup   Full speedup",
        file=sys.stderr,
    )
    for p in phases:
        for size in WORKERS:
            query = median(run[p].seconds for run in samples[size])
            total = median(run[p].total_seconds for run in samples[size])
            if size == 1:
                base, full = query, total
            print(
                f"{p:19} {size:5}   {query:.6f}  {total:.6f}     {base/query:7.3f}        {full/total:7.3f}",
                file=sys.stderr,
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "prepare", type=Path, help="path to release/examples/fragmented"
    )
    parser.add_argument("reader", type=Path, help="path to release/examples/parallel")
    parser.add_argument(
        "disk", type=Path, help="existing directory on a Linux block device"
    )
    parser.add_argument(
        "--cpus", required=True, help="comma-separated IDs of eight distinct cores"
    )
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args()
    if sys.platform != "linux" or args.rounds < 1:
        parser.error("Select Linux and a positive number of rounds")
    cpus = [int(n) for n in args.cpus.split(",")]
    check_cpus(cpus)
    checks = expected()
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(["round", "cpus", "workers", "phase", *Sample._fields])
    samples = {n: [] for n in WORKERS}
    with tempfile.TemporaryDirectory(dir=args.disk.resolve()) as d:
        path = Path(d) / "store"
        setup = subprocess.check_output(
            ["taskset", "-c", str(cpus[0]), args.prepare.resolve(), path],
            env=dict(os.environ, REDWOOD_FRAGMENT_STAGE="prepare"),
            text=True,
        )
        print(setup, file=sys.stderr)
        (line,) = [l for l in setup.splitlines() if l.startswith("LAYOUT,after,")]
        leaves, blocks, runs, remapped = map(int, line.split(",")[2:])
        if not (
            1 < leaves <= blocks
            and 1 < runs <= blocks
            and remapped == 0
            and 10 * (runs - 1) >= leaves - 1
        ):
            raise ValueError(f"Insufficient fragmentation: {line}")
        for r in range(args.rounds):
            first = r % len(WORKERS)
            for n in WORKERS[first:] + WORKERS[:first]:
                selected = ",".join(str(x) for x in cpus[:n])
                output = subprocess.check_output(
                    ["taskset", "-c", selected, args.reader.resolve(), path, selected],
                    text=True,
                )
                run = parse(output, n, checks)
                samples[n].append(run)
                for phase, row in run.items():
                    writer.writerow([r + 1, selected, n, phase, *row])
                sys.stdout.flush()
    summarize(samples, checks)


if __name__ == "__main__":
    main()
