#!/usr/bin/env python3
import os
from datetime import datetime
from argparse import ArgumentParser
from typing import Union


class TestDirectory:
    """Manage timestamped test runs under a build directory."""

    def __init__(self, builddir: Union[str, os.PathLike[str]]) -> None:
        """Store the build path without creating any directories yet."""
        self.builddir = builddir

    def get_test_root(self) -> str:
        """Return the path to test_runs, creating the directory if needed."""
        root = os.path.join(self.builddir, "test_runs")
        if not os.path.exists(root):
            os.mkdir(root)
        return root

    def create_new_test_dir(self) -> str:
        """Create a run directory with a microsecond timestamp and return its path."""
        t = self.get_test_root()
        ts = datetime.now().strftime("%Y_%m_%d__%H_%M_%S_%f")
        r = os.path.join(t, ts)
        os.mkdir(r)
        return r

    def get_current_test_dir(self) -> str:
        """Return the last subdirectory by name or raise IndexError if none exist."""
        r = self.get_test_root()
        dirs = list(filter(lambda x: os.path.isdir(os.path.join(r, x)), os.listdir(r)))
        dirs.sort()
        return os.path.join(r, dirs[-1])


def main() -> None:
    """Create a run directory for the build path supplied on the command line."""
    parser = ArgumentParser()
    parser.add_argument("builddir")
    args = parser.parse_args()
    td = TestDirectory(args.builddir)
    td.create_new_test_dir()


if __name__ == "__main__":
    main()
