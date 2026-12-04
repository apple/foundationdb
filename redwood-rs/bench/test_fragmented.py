# SPDX-License-Identifier: Apache-2.0
"""Independent model and parser checks. Synthetic timings only."""

import hashlib
import io
import os
import tempfile
import unittest
from contextlib import ExitStack, redirect_stderr
from pathlib import Path
from unittest.mock import patch

import fragmented as f


class FragmentedTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.expected = f.expected_results()
        lines = []
        for phase, (n, rows, check, reads, writes) in cls.expected.items():
            if phase in f.READS or phase == "after_reopen":
                lines.append(f"REOPEN,{phase},0.02,8192")
            lines.append(f"FRAG,{phase},{n},{rows},1.0,{reads},{writes},{check}")
            if phase == "insert":
                lines.append("LAYOUT,before,101,101,1,0")
            if phase == "after_reopen":
                lines.append("LAYOUT,after,101,101,11,10")
        cls.output = "\n".join(lines)

    def test_model(self):
        data = f.model()
        self.assertEqual(data[16], 16)
        self.assertEqual(data[64], 64 | (1 << 31))
        self.assertEqual(data[224], 224 | (1 << 30))
        self.assertEqual(data[128:137], [-1] + [None] * 7 + [136])
        self.assertEqual(data[-1024:], [-1] + [None] * 1023)
        self.assertEqual(data.count(-1), 976)
        for phase, rows, check in [
            ("point", 1689, 13884821322553073623),
            ("forward", 59495, 17738335408121694467),
            ("reverse", 59495, 2334199194188334987),
            ("sweep", 239056, 7937316075673148373),
            ("reverse_sweep", 239056, 901833780336055445),
            ("random", 3730, 5332493542195836559),
            ("prefix", 15936, 7020850159898644550),
            ("limited", 1920, 5670793856614281833),
        ]:
            self.assertEqual(self.expected[phase][1:3], (rows, check))

    def test_rejects_invalid_runs(self):
        for field, replacement in [
            ("FRAG,fill", "FRAG,insert"),
            ("REOPEN,point,0.02,8192", ""),
            ("REOPEN,point,0.02,8192", "REOPEN,point,nan,8192"),
            ("LAYOUT,after,101,101,11,10", "LAYOUT,after,101,101,10,10"),
            ("LAYOUT,after,101,101,11,10", "LAYOUT,after,101,100,11,10"),
            (",0,4096,0", ",0,4095,0"),
            (",23808000,", ",23807999,"),
            (",239056,", ",239057,"),
            ("901833780336055445", "0"),
        ]:
            with self.subTest(field=field), self.assertRaises(ValueError):
                f.parse(self.output.replace(field, replacement), self.expected)

    def test_slower_first_commit_fails(self):
        samples, layouts = f.parse(self.output, self.expected)
        self.assertEqual(layouts["after_reopen"], (101, 101, 11, 10))
        self.assertEqual(samples["after_reopen"].reopen_bytes, 8192)
        comparison = {"cpp": [samples], "rust": [samples.copy()]}
        with redirect_stderr(io.StringIO()):
            self.assertEqual(f.summarize(comparison, self.expected), 0)
            comparison["rust"][0]["after_reopen"] = samples["after_reopen"]._replace(
                seconds=1.01
            )
            self.assertEqual(f.summarize(comparison, self.expected), 2)

    def test_groups_of_64_preserve_the_original_read_results(self):
        expected = f.expected_results(grouped=True)
        for phase in f.GROUPED:
            self.assertEqual(expected[phase], self.expected[phase])
            self.assertEqual(expected[phase][0] % 64, 0)
        output = "\n".join(
            line
            for line in self.output.splitlines()
            if line.startswith("LAYOUT,") or line.split(",")[1] in expected
        )
        for marker in ("", "GROUP,32\n", "GROUP,64\nGROUP,64\n"):
            with self.assertRaises(ValueError):
                f.parse(marker + output, expected, grouped=True)
        samples, _ = f.parse("GROUP,64\n" + output, expected, grouped=True)
        comparison = {"cpp": [samples], "rust": [samples.copy()]}
        comparison["rust"][0]["insert"] = samples["insert"]._replace(seconds=3)
        with redirect_stderr(io.StringIO()):
            self.assertEqual(f.summarize(comparison, f.GROUPED), 0)
            comparison["rust"][0]["random"] = samples["random"]._replace(seconds=2)
            self.assertEqual(f.summarize(comparison, f.GROUPED), 2)

    def test_closed_file_copy(self):
        # Simulate collapse_range and filefrag on hosts without ext4.
        with ExitStack() as stack:
            root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
            src, dst = root / "source", root / "copy"
            data = b"A" * (256 << 10) + b"B" * (256 << 10) + b"C"
            src.write_bytes(data)

            def collapse(fd, offset, length):
                before = dst.read_bytes()
                self.assertEqual(before[offset : offset + length], bytes(length))
                os.pwrite(fd, before[offset + length :], offset)
                os.ftruncate(fd, len(before) - length)

            stack.enter_context(patch("os.fdatasync", os.fsync, create=True))
            remove = stack.enter_context(
                patch.object(f, "collapse", side_effect=collapse)
            )
            counts = stack.enter_context(
                patch.object(f, "extent_count", side_effect=(1, 32))
            )
            self.assertEqual(
                f.fragment(src, dst),
                (1, 32, len(data), hashlib.sha256(data).hexdigest()),
            )
            self.assertEqual(dst.read_bytes(), data)
            counts.side_effect = None
            counts.return_value = 1
            with self.assertRaises(FileExistsError):
                f.fragment(src, dst)
            dst.unlink()
            with self.assertRaisesRegex(ValueError, "extents"):
                f.fragment(src, dst)
            dst.unlink()

            def corrupt_copy(fd, offset, length):
                collapse(fd, offset, length)
                os.pwrite(fd, b"Z", 0)

            remove.side_effect = corrupt_copy
            with self.assertRaisesRegex(ValueError, "differs"):
                f.fragment(src, dst)
            self.assertEqual(src.read_bytes(), data)
