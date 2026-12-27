"""Exercise the audit and repair tools with in-memory metadata."""

import contextlib
import io
import os
import struct
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch


class Transaction:
    def __init__(self, values):
        self.values = dict(values)
        self.options = Mock()

    def __getitem__(self, key):
        return SimpleNamespace(value=self.values.get(key))

    def __setitem__(self, key, value):
        self.values[key] = value

    def clear(self, key):
        self.values.pop(key, None)

    def get_range(self, start, end, limit=0, reverse=False):
        keys = sorted((k for k in self.values if start <= k < end), reverse=reverse)
        return [(key, self.values[key]) for key in keys[: limit or None]]


class Database:
    def __init__(self):
        self.values = {}
        self.conflict = None
        self.unknown_result = False

    def transact(self, callback):
        tr = Transaction(self.values)
        result = callback(tr)
        if self.conflict:
            self.conflict(self.values)
            self.conflict = None
            return self.transact(callback)
        self.values = tr.values
        if self.unknown_result:
            self.unknown_result = False
            return self.transact(callback)
        return result


tools = Path(__file__).resolve().parents[1]
bindings = next(tools.rglob("fdb/__init__.py"))
stub = SimpleNamespace(
    __file__=str(bindings),
    FDBError=RuntimeError,
    api_version=lambda _: None,
    transactional=lambda fn: lambda db: db.transact(fn),
)
with patch.object(sys, "path", [str(tools)] + sys.path), patch.dict(
    sys.modules, fdb=stub
), patch.dict(os.environ, FDB_PYTHON_PATH=str(bindings.parents[1])):
    import check_krm_corruption as audit
    import fdb_metadata_utils as metadata
    import repair_coalesce as repair


def tags(first):
    servers = b"".join(struct.pack("<bH", 0, i) for i in range(first, first + 3))
    return struct.pack("<Qi", 0x0FDB00B063010000, 3) + servers + struct.pack("<i", 0)


def shard(identifier):
    servers = b"".join(struct.pack("<QQ", i, 1) for i in (1, 2, 3))
    return (
        struct.pack("<Qi", 0x0FDB00B072000000, 3)
        + servers
        + struct.pack("<iQQ", 0, identifier, 0x11100)
    )


class AuditTest(unittest.TestCase):
    def check(self, db, *args):
        argv = [
            "check",
            "--skip-check-serverlist",
            "--skip-wrong-shard",
            "--skip-analyze-orphans",
            "--skip-discover-ss",
            "--skip-probe-ss",
            *args,
        ]
        out = io.StringIO()
        with patch.object(stub, "open", return_value=db, create=True), patch.object(
            audit, "get_cluster_status", return_value=None
        ), patch.object(sys, "argv", argv):
            with contextlib.redirect_stdout(out), self.assertRaises(
                SystemExit
            ) as status:
                audit.main()
        return status.exception.code, out.getvalue()

    def test_no_matching_boundaries(self):
        db = Database()
        for suffix in (b"a", b"d"):
            db.values[metadata.KEY_SERVERS_PREFIX + suffix] = shard(1)
        for args in (("--key-prefix", "62"), ("--check-blog",)):
            with self.subTest(args=args):
                status, output = self.check(db, *args)
                self.assertEqual(status, 0)
                self.assertIn("No keyServers boundaries matched", output)
                self.assertNotIn("keyServers is completely empty", output)

    def test_empty_map_is_critical(self):
        for args in ((), ("--key-prefix", "62"), ("--check-blog",)):
            with self.subTest(args=args):
                status, output = self.check(Database(), *args)
                self.assertEqual(status, 1)
                self.assertIn("CRITICAL: keyServers is completely empty", output)


class RepairTest(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        self.prefix = metadata.server_keys_prefix(b"s" * 16)
        self.end = self.prefix + metadata.ALL_KEYS_END
        self.db.values = {self.prefix: b"", self.end: b""}
        self.out = io.StringIO()
        context = contextlib.redirect_stdout(self.out)
        context.__enter__()
        self.addCleanup(context.__exit__, None, None, None)

    def command(self, *args):
        with patch.object(
            stub, "open", return_value=self.db, create=True
        ), patch.object(sys, "argv", ["repair", *args]):
            return repair.main()

    def scan(self, owner=None):
        return repair.scan_map(
            self.db, self.prefix, self.prefix, self.end, owner, batch_size=2
        )

    def test_wire_values_and_sentinels(self):
        for left, right in (
            (tags(10), tags(20)),
            (shard(101), shard(102)),
            (b"A", b"B"),
        ):
            prefix = metadata.KEY_SERVERS_PREFIX
            entries = [
                (prefix, left),
                (prefix + b"m", right),
                (prefix + b"\xff\xff", b""),
            ]
            self.assertEqual(repair.find_redundant_entries(entries, prefix), [])
        self.assertEqual(
            repair.find_redundant_entries(self.db.values.items(), self.prefix), []
        )

    def test_server_scan_pages(self):
        self.assertEqual(self.scan(), 0)
        self.assertTrue(self.prefix.endswith(b"/"))
        expected = dict(self.db.values)
        expected.update(
            {
                self.prefix + b"a": b"1",
                self.prefix + b"e": b"",
                self.prefix[:-1] + b"0": b"",
            }
        )
        self.db.values.update(expected)
        for suffix in (b"b", b"c", b"d", b"f"):
            self.db.values[self.prefix + suffix] = b"1" if suffix < b"e" else b""
        before = dict(self.db.values)
        self.assertEqual(self.scan(), 4)
        self.assertEqual(self.db.values, before)
        owner, _ = metadata.take_movekeys_lock(self.db)
        self.assertEqual(self.scan(owner), 4)
        self.assertEqual(
            {
                k: v
                for k, v in self.db.values.items()
                if k.startswith(metadata.SERVER_KEYS_PREFIX)
            },
            expected,
        )
        self.assertEqual(self.scan(owner), 0)
        with self.assertRaises(ValueError):
            metadata.server_keys_prefix(b"short")

    def test_key_prefix_reports_only_matching_candidates(self):
        prefix = metadata.KEY_SERVERS_PREFIX
        for suffix in (b"", b"a1", b"a2", b"b"):
            self.db.values[prefix + suffix] = shard(1)
        before = dict(self.db.values)
        self.assertEqual(
            self.command(
                "--type", "keyServers", "--key-prefix", "61", "--yes-i-am-sure"
            ),
            1,
        )
        self.assertIn("Found 2 equal", self.out.getvalue())
        self.assertEqual(self.db.values, before)

    def test_shard_range(self):
        prefix = metadata.KEY_SERVERS_PREFIX
        args = ("--type", "keyServers", "--shard-range", "61", "64", "--yes-i-am-sure")
        for suffix in (b"", b"a", b"b", b"c"):
            self.db.values[prefix + suffix] = shard(1)
        with self.assertRaisesRegex(ValueError, "bounds"):
            self.command(*args)
        self.db.values[prefix + b"d"] = shard(1)
        self.db.values[prefix + b"c"] = shard(2)
        with self.assertRaisesRegex(ValueError, "differ"):
            self.command(*args)
        self.assertEqual(self.db.values[prefix + b"b"], shard(1))
        self.db.values[prefix + b"c"] = shard(1)
        self.assertEqual(self.command(*args), 0)
        self.assertEqual(
            [k[len(prefix) :] for k in self.db.values if k.startswith(prefix)],
            [b"", b"a", b"d"],
        )

    def test_handoff_during_write_or_release(self):
        owner, prior = metadata.take_movekeys_lock(self.db)
        key = self.prefix + b"a"
        self.db.values[key] = b""
        self.db.conflict = lambda state: state.update(
            {metadata.MOVEKEYS_LOCK_OWNER_KEY: b"new"}
        )
        with self.assertRaisesRegex(RuntimeError, "ownership"):
            self.scan(owner)
        self.assertIn(key, self.db.values)
        before = dict(self.db.values)
        with self.assertRaisesRegex(RuntimeError, "ownership"):
            metadata.release_movekeys_lock(self.db, prior, owner)
        self.assertEqual(self.db.values, before)

    def test_conflict_rechecks_assignment(self):
        key = self.prefix + b"a"
        self.db.values[key] = b""
        owner, _ = metadata.take_movekeys_lock(self.db)
        self.db.conflict = lambda state: state.update({self.prefix: b"1"})
        self.assertEqual(self.scan(owner), 0)
        self.assertIn(key, self.db.values)

    def test_unknown_commit_retries(self):
        self.db.unknown_result = True
        owner, prior = metadata.take_movekeys_lock(self.db)
        self.assertIsNone(prior)
        key = self.prefix + b"a"
        self.db.values[key] = b""
        self.db.unknown_result = True
        self.assertEqual(self.scan(owner), 1)
        self.assertNotIn(key, self.db.values)
        self.db.unknown_result = True
        metadata.release_movekeys_lock(self.db, prior, owner)
        self.assertNotIn(metadata.DD_MODE_KEY, self.db.values)

    def test_server_command_keep_disabled(self):
        uid = b"s" * 16
        self.db.values[metadata.SERVER_LIST_PREFIX + uid] = b"present"
        key = self.prefix + b"m"
        self.db.values[key] = b""
        self.assertEqual(
            self.command(
                "--type", "serverKeys", "--yes-i-am-sure", "--keep-dd-disabled"
            ),
            0,
        )
        self.assertNotIn(key, self.db.values)
        self.assertEqual(self.db.values[metadata.DD_MODE_KEY], struct.pack("<i", 0))
