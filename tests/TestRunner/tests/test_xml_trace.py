#!/usr/bin/env python3
"""Exercise TestRunner's XML trace reader without a server binary."""

import io
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from fdb_test_runner import TestRunner


class XMLTraceTest(unittest.TestCase):
    def parse_trace(self, events, out=None):
        with TemporaryDirectory() as directory:
            trace = Path(directory) / "trace.test.xml"
            trace.write_bytes(
                b'<?xml version="1.0"?>\r\n<Trace>\r\n' + events + b"</Trace>\r\n"
            )
            return TestRunner.process_traces(
                basedir=directory,
                testname="test",
                path=directory,
                out=out,
                aggregation_policy="NONE" if out is None else "ALL",
                symbolicate_backtraces=False,
                log_format="xml",
                return_codes={"fdbserver": 0},
                cmake_seed=1,
            )

    def test_first_event_can_fail_a_successful_process(self):
        self.assertFalse(self.parse_trace(b'<Event Type="First" Severity="40" />\n'))

    def test_blank_line_before_first_event(self):
        out = io.StringIO()
        self.assertTrue(
            self.parse_trace(b'\n<Event Type="First" Severity="10" />\n', out)
        )
        self.assertIn('Type="First"', out.getvalue())

    def test_first_injected_error_is_recorded_without_failing(self):
        out = io.StringIO()
        result = self.parse_trace(
            b'<Event Type="First" Severity="40" ErrorIsInjectedFault="1" />\n'
            b'<Event Type="Second" Severity="10" />\n',
            out,
        )
        self.assertTrue(result)
        self.assertIn('Type="First"', out.getvalue())
        self.assertIn('Type="Second"', out.getvalue())


if __name__ == "__main__":
    unittest.main()
