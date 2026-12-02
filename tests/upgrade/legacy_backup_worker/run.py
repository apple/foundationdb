"""Check two 7.4.3 restarts that discarded logs before the first snapshot."""

import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path


def replay(old, candidate, seed, expected_tags):
    tests = (
        Path(__file__).resolve().parents[2] / "restarting" / "from_7.4.0_until_7.4.7"
    )
    with tempfile.TemporaryDirectory() as directory:
        for phase, binary in enumerate((old, candidate), start=1):
            spec = tests / f"LegacyBackupWorkerRecovery-{phase}.toml"
            args = [
                binary,
                "-r",
                "simulation",
                "-f",
                spec,
                "-s",
                str(seed + phase - 1),
                "-b",
                "on",
                "--crash",
            ]
            if phase == 2:
                args.append("--restarting")
            subprocess.run(args, cwd=directory, check=True)

        warned = set()
        passed = False
        for trace in Path(directory).glob("trace*.xml"):
            for _, event in ET.iterparse(trace):
                if event.get("Severity") == "40":
                    raise RuntimeError(event.attrib)
                if (
                    event.get("Type") == "BackupWorkerLegacyIdlePop"
                    and event.get("Severity") == "30"
                ):
                    warned.add(event.get("Tag"))
                if (
                    event.get("Type") == "TestResults"
                    and event.get("Workload") == "RecoverPartitionedBackupWorkers"
                ):
                    passed = event.get("Passed") == "1"
                event.clear()
        if not passed or not expected_tags.issubset(warned):
            raise RuntimeError(
                f"Seed {seed} did not exercise recovery. Passed={passed}, warnings={warned}"
            )


def run(old, candidate):
    if "(v7.4.3)" not in subprocess.check_output([old, "--version"], text=True):
        print("Set OLD_FDBSERVER_BINARY to a 7.4.3 simulator for this upgrade test.")
        return 77

    # The first replay can finish the snapshot before the worker checks it.
    # The second exercises an in-progress first snapshot.
    replay(old, candidate, 1717503087, {"-2:0", "-2:3"})
    replay(old, candidate, 1131503324, {"-2:2"})
    return 0


if __name__ == "__main__":
    sys.exit(run(*(Path(arg).resolve() for arg in sys.argv[1:])))
