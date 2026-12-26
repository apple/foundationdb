import unittest
from io import StringIO
from pathlib import Path

from test_harness.summarize import Summary, XmlParser


class NegativeTest(unittest.TestCase):
    failure = '<Event Type="TestFailure" Severity="40"/>'
    end = '<Event Type="ElapsedTime" RandomUnseed="1" SimTime="2" RealTime="3"/>'

    def summarize(self, events, **kwargs):
        summary = Summary(Path("fdbserver"), is_negative_test=True, **kwargs)
        XmlParser().parse(StringIO(f"<Trace>{events}</Trace>"), summary.handler)
        summary.done()
        return summary

    def test_crash(self):
        summary = self.summarize('<Event Type="Crash" Severity="40" Signal="11"/>')
        self.assertEqual(summary.out.attributes["Ok"], "0")

    def test_incomplete_elapsed_time(self):
        summary = self.summarize(self.failure + '<Event Type="ElapsedTime"/>')
        self.assertEqual(summary.out.attributes["Ok"], "0")

    def test_external_timeout(self):
        summary = self.summarize(self.failure + self.end, was_killed=True)
        self.assertEqual(summary.out.attributes["Ok"], "0")

    def test_stderr_alone(self):
        summary = self.summarize(self.end, error_out="unexpected error")
        self.assertEqual(summary.out.attributes["Ok"], "0")

    def test_detected_failure(self):
        marker = '<Event Type="NegativeTestSuccess" Severity="10"/>'
        summary = self.summarize(self.failure + marker + self.end)
        self.assertEqual(summary.out.attributes["NegativeTest"], "1")
        self.assertEqual(summary.out.attributes["Ok"], "1")
        self.assertIn("NegativeTestSuccess", [child.name for child in summary.out.children])
