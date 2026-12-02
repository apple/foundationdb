"""Exercise the wrapper and direct script paths before C API setup."""

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

TOOLS = Path(__file__).resolve().parents[1]


class BindingSelectionTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        for name in ("flag", "environment"):
            package = self.root / name / "fdb"
            package.mkdir(parents=True)
            (package / "__init__.py").write_text(
                f"print('{name}')\nraise SystemExit(0)\n"
            )
        for lib in ("libfdb_c.so", "libfdb_c.dylib"):
            (self.root / lib).touch()
        self.env = dict(
            os.environ,
            PYTHONDONTWRITEBYTECODE="1",
            PYTHONPATH=str(TOOLS),
            FDB_PYTHON_PATH="environment",
        )

    def invoke(self, *args, check=True):
        return subprocess.run(
            [str(arg) for arg in args],
            cwd=str(self.root),
            env=self.env,
            check=check,
            universal_newlines=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

    def test_wrapper_precedence(self):
        self.env.pop("PYTHONPATH")
        self.env["PYTHONSAFEPATH"] = "1"
        wrapper = [TOOLS / "metadata-audit.sh", "--fdb-lib", self.root]
        command = ["check", "-C", "unused"]
        self.assertEqual(self.invoke(*wrapper, *command).stdout.strip(), "environment")
        self.assertEqual(
            self.invoke(*wrapper, "--fdb-python", "flag", *command).stdout.strip(),
            "flag",
        )

    def test_direct_script(self):
        for script in (
            "check_krm_corruption",
            "repair_coalesce",
            "backup_metadata",
            "restore_metadata",
        ):
            with self.subTest(script=script):
                result = self.invoke(sys.executable, TOOLS / (script + ".py"))
                self.assertEqual(result.stdout.strip(), "environment")

    def test_default_offline_bundle(self):
        self.env.pop("FDB_PYTHON_PATH")
        self.env["PYTHONPATH"] += os.pathsep + str(self.root / "flag")
        result = self.invoke(
            sys.executable,
            "-S",
            "-c",
            "from metadata_bindings import fdb; print(fdb.__file__)",
        )
        self.assertEqual(
            Path(result.stdout.strip()), TOOLS / "vendor" / "fdb" / "__init__.py"
        )

    def test_invalid_explicit_package(self):
        self.env["FDB_PYTHON_PATH"] = "missing"
        result = self.invoke(
            sys.executable, TOOLS / "check_krm_corruption.py", check=False
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("missing/fdb/__init__.py", result.stderr)
