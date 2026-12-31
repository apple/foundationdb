"""Replay an established 7.4.3 partitioned backup with the candidate server."""

import json
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path


def run(old, candidate):
    if "(v7.4.3)" not in subprocess.check_output([old, "--version"], text=True):
        print("Set OLD_FDBSERVER_BINARY to a 7.4.3 simulator for this upgrade test.")
        return 77

    here = Path(__file__).resolve().parent
    # SaveAndKill chooses a random shutdown time. This seed finishes the first
    # snapshot before shutdown. Verify that precondition on the old binary.
    with tempfile.TemporaryDirectory() as directory:
        common = ["-r", "simulation", "-b", "off", "--crash"]
        output = subprocess.check_output(
            [old, *common, "-s", "107", "-f", here / "start.toml"],
            cwd=directory,
            text=True,
        )
        statuses = [
            json.loads(line)
            for line in output.splitlines()
            if line.startswith('{"SchemaVersion"')
        ]
        if not statuses or not statuses[-1].get("Restorable"):
            raise RuntimeError(
                "7.4.3 did not establish a restorable backup before restart"
            )
        # Only the candidate's traces are checked: the old binary's are not under test.
        old_traces = set(Path(directory).glob("trace*.xml"))
        subprocess.run(
            [
                candidate,
                *common,
                "--restarting",
                "-s",
                "108",
                "-f",
                here / "check.toml",
            ],
            cwd=directory,
            check=True,
        )
        passed = set()
        checked = []
        for trace in set(Path(directory).glob("trace*.xml")) - old_traces:
            for _, event in ET.iterparse(trace):
                if event.get("Severity") == "40":
                    raise RuntimeError(event.attrib)
                if event.get("Type") == "PartitionedUpgradeStatus":
                    checked.append(event.get("UID"))
                if event.get("Type") == "TestResults" and event.get("Passed") == "1":
                    passed.add(event.get("Workload"))
                event.clear()
        if checked != [statuses[-1]["UID"]] * 2:
            raise RuntimeError(
                f"Expected both checks on the original backup, got {checked}"
            )
        if (
            not {"CheckPartitionedBackupAfterUpgrade", "CheckManuallyRepairedBackup"}
            <= passed
        ):
            raise RuntimeError(f"Incomplete upgrade checks: {passed}")
    return 0


if __name__ == "__main__":
    sys.exit(run(*(Path(arg).resolve() for arg in sys.argv[1:])))
