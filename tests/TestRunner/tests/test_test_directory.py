#!/usr/bin/env python3
from datetime import datetime
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from fdb_test_runner import TestDirectory as test_directory


class TestDirectoryTest(unittest.TestCase):
    """Check the directory layout shared by CTest and TestRunner."""

    def test_create_new_test_dir(self) -> None:
        """Both str and Path inputs yield strings with a zero-padded timestamp."""
        for path_type in (str, Path):
            with self.subTest(path_type=path_type), TemporaryDirectory() as builddir:
                directory = test_directory.TestDirectory(path_type(builddir))
                root = Path(builddir) / "test_runs"
                run = root / "2026_01_02__03_04_05_000006"

                with patch.object(test_directory, "datetime") as clock:
                    clock.now.return_value = datetime(2026, 1, 2, 3, 4, 5, 6)
                    self.assertEqual(directory.create_new_test_dir(), str(run))

                self.assertTrue(run.is_dir())
                self.assertEqual(directory.get_test_root(), str(root))
                self.assertEqual(directory.get_current_test_dir(), str(run))

    def test_current_test_dir_uses_last_directory_name(self) -> None:
        """Check lexicographic selection when a file sorts after all directories."""
        with TemporaryDirectory() as builddir:
            directory = test_directory.TestDirectory(builddir)
            root = Path(directory.get_test_root())
            (root / "run-2").mkdir()
            (root / "run-10").mkdir()
            (root / "summary.log").touch()

            entries = ["run-2", "run-10", "summary.log"]
            with patch("os.listdir", return_value=entries):
                self.assertEqual(directory.get_current_test_dir(), str(root / "run-2"))

    def test_current_test_dir_without_runs(self) -> None:
        """Looking up a run in an empty test root raises IndexError."""
        with TemporaryDirectory() as builddir:
            directory = test_directory.TestDirectory(builddir)
            with self.assertRaises(IndexError):
                directory.get_current_test_dir()


if __name__ == "__main__":
    unittest.main()
