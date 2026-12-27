"""Select the FoundationDB Python package for metadata tools."""

import os
import sys
from pathlib import Path


def _load_binding():
    override = os.environ.get("FDB_PYTHON_PATH")
    root = Path(override) if override else Path(__file__).resolve().parent / "vendor"
    package = root / "fdb" / "__init__.py"
    if not package.is_file():
        raise ImportError(f"Expected FoundationDB Python bindings at {package}")

    sys.path.insert(0, str(root.resolve()))
    try:
        import fdb
    finally:
        sys.path.pop(0)

    if Path(fdb.__file__).resolve() != package.resolve():
        raise ImportError(f"Expected {package} but already loaded {fdb.__file__}")
    return fdb


fdb = _load_binding()
