# SPDX-License-Identifier: Apache-2.0
"""Driver checks using synthetic engine output. No disk timing here."""

import csv
import io
import subprocess
import tempfile
import unittest
from contextlib import ExitStack, redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

import cold


class ColdTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.checks = {phase: cold.checksum(phase) for phase in cold.PHASES}
        cls.lines = [
            f"COLD,{p},{q},{q * width},1.5,{minimum},{cls.checks[p]},0.01,4096"
            for p, (q, width, minimum) in cold.PHASES.items()
        ]

    def test_sequence(self):
        self.assertEqual(
            self.checks,
            {
                "point": 16828621228640189094,
                "forward": 1810453781619342693,
                "reverse": 14088957965540335333,
                "sweep": 9247126418410257189,
                "random": 9574672893582066166,
            },
        )

    def test_reject_incomplete_or_incorrect_output(self):
        for lines in (self.lines[:-1], self.lines + self.lines[:1]):
            with self.assertRaises(ValueError):
                cold.parse("\n".join(lines), self.checks)
        for column, value in [
            (1, "unknown"),
            (2, "1"),
            (3, "2"),
            (4, "nan"),
            (4, "0"),
            (6, "123"),
            (7, "inf"),
            (8, "-1"),
        ]:
            fields = self.lines[0].split(",")
            fields[column] = value
            with self.subTest(column=column, value=value), self.assertRaises(
                ValueError
            ):
                cold.parse("\n".join([",".join(fields)] + self.lines[1:]), self.checks)

    def test_reopen_reads_cannot_count_toward_query_minimum(self):
        for n, line in enumerate(self.lines):
            fields = line.split(",")
            fields[5] = str(int(fields[5]) - 1)
            fields[8] = str(1 << 30)
            lines = self.lines.copy()
            lines[n] = ",".join(fields)
            with self.subTest(phase=fields[1]), self.assertRaises(ValueError):
                cold.parse("\n".join(lines), self.checks)

    def test_decision_uses_query_median_for_each_phase(self):
        normal = cold.parse("test runner\n" + "\n".join(self.lines), self.checks)
        slow = dict(normal, sweep=normal["sweep"]._replace(seconds=1.500001))
        samples = {"cpp": [normal] * 3, "rust": [slow, normal, normal]}
        with redirect_stderr(io.StringIO()):
            self.assertEqual(cold.summarize(samples), 0)
            samples["rust"][1] = slow
            self.assertEqual(cold.summarize(samples), 2)

    def test_launch(self):
        out = io.StringIO()
        result = subprocess.CompletedProcess([], 0, "\n".join(self.lines), "")
        with ExitStack() as stack:
            disk = stack.enter_context(tempfile.TemporaryDirectory())
            argv = [
                "cold.py",
                "cpp",
                "rust",
                disk,
                "--pairs",
                "2",
                "--cpp-page-size",
                "8192",
                "--cpu",
                "1",
            ]
            stack.enter_context(patch("sys.argv", argv))
            stack.enter_context(patch("sys.platform", "linux"))
            stack.enter_context(
                patch("os.sched_getaffinity", return_value={0}, create=True)
            )
            stack.enter_context(redirect_stderr(io.StringIO()))
            stack.enter_context(redirect_stdout(out))
            launch = stack.enter_context(patch("subprocess.run", return_value=result))
            with self.assertRaises(SystemExit):
                cold.main()
            launch.assert_not_called()

            argv[-1] = "0"
            self.assertEqual(cold.main(), 0)
            engines = []
            dirs = set()
            for args, kwargs in launch.call_args_list:
                cmd = args[0]
                self.assertEqual(cmd[:3], ["taskset", "-c", "0"])
                self.assertEqual(kwargs["env"]["REDWOOD_COMPARE_PAGE_SIZE"], "8192")
                engines.append(Path(cmd[3]).name)
                dirs.add(kwargs["cwd"])
            self.assertEqual(engines, ["cpp", "rust", "rust", "cpp"])
            self.assertEqual(len(dirs), 4)
            self.assertFalse(any(d.exists() for d in dirs))
        rows = list(csv.DictReader(out.getvalue().splitlines()))
        self.assertEqual(len(rows), 20)
        self.assertEqual(rows[-1]["pair"], "2")
