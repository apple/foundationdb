# SPDX-License-Identifier: Apache-2.0
"""Check the parallel benchmark's model, timing bounds, and CPU selection."""

import unittest
from unittest.mock import patch

import parallel as p


class ParallelTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.checks = p.expected()

    def test_expected_work(self):
        self.assertEqual(len(self.checks), 11)
        self.assertEqual(
            self.checks["warm_point"], (2097152, 2039808, 11034421265864183868, 0)
        )
        self.assertEqual(
            self.checks["sweep"], (256, 239056, 6876714773266249403, 23808000)
        )
        for name in p.GROUPED:
            self.assertEqual(self.checks[name], self.checks["grouped_" + name])
        for workers in p.WORKERS:
            report = "\n".join(
                f"PAR,{workers},{phase},{ops},{rows},1,1.5,{reads},{h}"
                for phase, (ops, rows, h, reads) in self.checks.items()
            )
            samples = p.parse(report, workers, self.checks)
            self.assertEqual(samples["reverse_sweep"].rows, 239056)

    def test_reject_bad_measurements(self):
        checks = {"a": (8, 4, 77, 0), "b": (8, 4, 88, 4096)}
        a = "PAR,4,a,8,4,1,1.5,0,77"
        b = "PAR,4,b,8,4,1,1.5,4096,88"
        for bad in (
            a,
            b,
            a + "\n" + a + "\n" + b,
            a + "\n" + b.replace("4096", "4095"),
        ):
            with self.assertRaises(ValueError):
                p.parse(bad, 4, checks)
        for field, value in [
            (1, "2"),
            (3, "9"),
            (4, "5"),
            (5, "nan"),
            (5, "0"),
            (6, "0.9"),
            (7, "4096"),
            (8, "78"),
        ]:
            fields = a.split(",")
            fields[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                p.parse(",".join(fields) + "\n" + b, 4, checks)

    def test_distinct_cores_required(self):
        with patch("os.sched_getaffinity", create=True, return_value=set(range(8))):
            with self.assertRaises(ValueError):
                p.check_cpus(range(1, 9))
            with patch.object(p.Path, "read_text", return_value="0"), self.assertRaises(
                ValueError
            ):
                p.check_cpus(range(8))
            topology = [str(x) for i in range(8) for x in (0, i)]
            with patch.object(p.Path, "read_text", side_effect=topology):
                p.check_cpus(range(8))
