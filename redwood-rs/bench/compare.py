"""Run isolated pairs on Linux. Write the per-phase CSV to stdout."""

import argparse
import csv
import math
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from statistics import median

TIMED = ("insert", "point", "forward", "reverse", "overwrite", "mixed")
VERIFIED = ("updated", "reopen", "limits")


def run(engine, binary, directory, cpu, direct=False):
    args = (
        [
            "--seed",
            "42",
            "--data-dir",
            str(Path(directory) / "data"),
            "--filter",
            ":/redwood/performance/compare",
        ]
        if engine == "cpp"
        else ["store"]
    )
    result = subprocess.run(
        ["taskset", "-c", str(cpu), binary, *args],
        cwd=directory,
        env=dict(os.environ, REDWOOD_COMPARE_DIRECT="1" if direct else "0"),
        capture_output=True,
        check=False,
        text=True,
    )
    if result.returncode:
        sys.stderr.write(result.stdout + result.stderr)
        result.check_returncode()

    if direct and result.stdout.splitlines().count("DIRECT,verified") != 1:
        raise ValueError(f"{engine} did not confirm direct I/O")
    phases = {}
    for line in result.stdout.splitlines():
        if not line.startswith("COMPARE,"):
            continue
        _, phase, count, seconds, checksum = line.split(",")
        seconds = float(seconds)
        if phase in phases or int(count) <= 0 or not math.isfinite(seconds):
            raise ValueError(line)
        if (phase in TIMED and seconds <= 0) or (phase in VERIFIED and seconds != 0):
            raise ValueError(line)
        phases[phase] = (int(count), seconds, int(checksum))
    if set(phases) != set(TIMED + VERIFIED):
        raise ValueError(f"Unexpected phases in {engine} output: {phases}")
    return phases


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cpp", type=Path, help="path to fdbserver_kvstore_test")
    parser.add_argument("rust", type=Path, help="path to release/examples/compare")
    parser.add_argument("disk", type=Path, help="directory on a persistent filesystem")
    parser.add_argument("--cpu", type=int, required=True)
    parser.add_argument("--pairs", type=int, default=6)
    parser.add_argument("--cpp-page-size", type=int, choices=(4096, 8192), default=4096)
    parser.add_argument(
        "--direct", action="store_true", help="require O_DIRECT for both engines"
    )
    args = parser.parse_args()
    os.environ["REDWOOD_COMPARE_PAGE_SIZE"] = str(args.cpp_page_size)
    if args.cpu not in os.sched_getaffinity(0) or args.pairs < 1:
        parser.error("Select an allowed CPU and a positive number of pairs")

    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(
        ["cpp_page_size", "pair", "engine", "phase", "count", "seconds", "checksum"]
        + (["direct"] if args.direct else [])
    )
    expected = {}
    elapsed = {name: {phase: [] for phase in TIMED} for name in ("cpp", "rust")}
    for pair in range(args.pairs):
        order = ("cpp", "rust") if pair % 2 == 0 else ("rust", "cpp")
        for engine in order:
            with tempfile.TemporaryDirectory(dir=args.disk.resolve()) as directory:
                phases = run(
                    engine,
                    getattr(args, engine).resolve(),
                    directory,
                    args.cpu,
                    args.direct,
                )
            for phase, (count, seconds, checksum) in phases.items():
                writer.writerow(
                    [
                        args.cpp_page_size,
                        pair + 1,
                        engine,
                        phase,
                        count,
                        f"{seconds:.9f}",
                        checksum,
                    ]
                    + ([1] if args.direct else [])
                )
                sys.stdout.flush()
                observed = (count, checksum)
                if observed != expected.setdefault(phase, observed):
                    raise ValueError(
                        f"{engine} {phase}: {observed} != {expected[phase]}"
                    )
                if phase in TIMED:
                    elapsed[engine][phase].append(seconds)

    passed = True
    print(
        "Phase       C++ median s   Rust median s   Rust/C++ throughput",
        file=sys.stderr,
    )
    for phase in TIMED:
        cpp = median(elapsed["cpp"][phase])
        rust = median(elapsed["rust"][phase])
        print(
            f"{phase:10} {cpp:12.6f} {rust:15.6f} {cpp / rust:14.3f}", file=sys.stderr
        )
        passed &= rust <= cpp
    return 0 if passed else 2


if __name__ == "__main__":
    sys.exit(main())
