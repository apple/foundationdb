#!/usr/bin/env python3
#
# async_latency_samples_test.py
#
# This source file is part of the FoundationDB open source project
#
# Copyright 2013-2026 Apple Inc. and the FoundationDB project authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Checks that mako's async mode reports latencies from every concurrent transaction.

The run samples every transaction, so the merged TRANSACTION sketch must hold one sample
per completed transaction, the same count the shared-memory counters report.
"""

import argparse
import json
import os
import subprocess
import sys
import tempfile

ROWS = 1000
ITERATIONS = 400
ASYNC_XACTS = 8


def run_mako(args, *mako_args):
    env = dict(os.environ)
    path = "DYLD_LIBRARY_PATH" if sys.platform == "darwin" else "LD_LIBRARY_PATH"
    env[path] = os.pathsep.join(filter(None, (args.library_dir, env.get(path))))
    command = [args.mako, "--cluster", args.cluster_file, "--rows", str(ROWS), "-p", "1", *mako_args]
    result = subprocess.run(command, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=300)
    if result.returncode != 0:
        print(result.stdout)
        sys.exit(f"{' '.join(command)} exited with {result.returncode}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mako", required=True)
    parser.add_argument("--cluster-file", required=True)
    parser.add_argument("--library-dir", required=True)
    args = parser.parse_args()

    with tempfile.TemporaryDirectory() as tmp:
        report_path = os.path.join(tmp, "report.json")
        export_path = os.path.join(tmp, "sketches.json")
        run_mako(args, "--mode", "build")
        run_mako(
            args,
            "--mode",
            "run",
            "-x",
            "g1",
            "--async_xacts",
            str(ASYNC_XACTS),
            "--iteration",
            str(ITERATIONS),
            "--sampling",
            "1",
            "--json_report=" + report_path,
            "--stats_export_path=" + export_path,
        )
        with open(report_path) as f:
            counted = json.load(f)["results"]["numSamples"]["TRANSACTION"]
        with open(export_path) as f:
            sketched = json.load(f)["TRANSACTION"]["populationSize"]

    print(f"transactions sampled: {counted}, in latency sketch: {sketched}")
    if counted != ITERATIONS or sketched != counted:
        sys.exit(f"expected {ITERATIONS} samples in both the counters and the latency sketch")


if __name__ == "__main__":
    main()
