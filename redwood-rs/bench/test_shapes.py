# SPDX-License-Identifier: Apache-2.0

import unittest

import shapes


class ShapeTests(unittest.TestCase):
    def test_expected_counts(self):
        self.assertEqual(shapes.expected("low", "insert"), (65536, 65536, 0))
        for phase in shapes.PHASES:
            self.assertEqual(
                shapes.expected("high", phase), shapes.expected("low", phase)
            )
        self.assertEqual(
            shapes.expected("high", "range"), (512, 4096, 829454389578199973)
        )
        self.assertEqual(
            shapes.expected("overflow", "range"), (512, 893, 17713268519293561380)
        )
        self.assertEqual(
            shapes.expected("overflow", "prefix"), (512, 512, 7597508980738879093)
        )

    def test_invalid_measurements(self):
        lines = []
        for profile in shapes.PROFILES:
            lines.append(f"SIZE,{profile},16384,16384,2,3,1,0")
            for phase in shapes.PHASES:
                n, rows, digest = shapes.expected(profile, phase)
                reopen = 0 if phase == "insert" else 1
                lines.append(
                    f"SHAPE,{profile},{phase},{n},{rows},1,{digest},1048576,{reopen}"
                )
        expected = "\n".join(lines)
        sizes, samples = shapes.parse(expected)
        self.assertEqual(len(sizes), 3)
        self.assertEqual(len(samples), 12)
        for bad in [
            expected + "\n" + lines[0],
            "\n".join(lines[1:]),
            expected.replace(",16384,16384,2,3", ",16384,16384,2,5"),
            expected.replace(",1048576,1", ",1048575,1"),
            expected.replace(",893,1,", ",892,1,"),
            expected.replace(",893,1,", ",893,nan,"),
            expected.replace("17713268519293561380", "0"),
        ]:
            with self.assertRaises(ValueError):
                shapes.parse(bad)
