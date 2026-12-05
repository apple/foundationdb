# SPDX-License-Identifier: Apache-2.0
"""Check the warm driver's direct I/O handshake with synthetic results."""

import subprocess
import unittest
from unittest.mock import patch

import compare


class DirectTest(unittest.TestCase):
    def test_direct_requires_verification(self):
        lines = [f"COMPARE,{p},1,0.5,0" for p in compare.TIMED]
        lines.extend(f"COMPARE,{p},1,0,0" for p in compare.VERIFIED)
        for engine in ("cpp", "rust"):
            result = subprocess.CompletedProcess([], 0, "\n".join(lines), "")
            with patch("subprocess.run", return_value=result) as launch:
                baseline = compare.run(engine, engine, "/", 1)
                self.assertEqual(
                    launch.call_args.kwargs["env"]["REDWOOD_COMPARE_DIRECT"], "0"
                )
                with self.assertRaises(ValueError):
                    compare.run(engine, engine, "/", 1, direct=True)
                result.stdout += "\nDIRECT,verified\n"
                self.assertEqual(
                    compare.run(engine, engine, "/", 1, direct=True), baseline
                )
                self.assertEqual(
                    launch.call_args.kwargs["env"]["REDWOOD_COMPARE_DIRECT"], "1"
                )
