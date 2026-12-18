#!/usr/bin/env python3
"""Repair duplicate interior serverKeys entries and inspect keyServers boundaries.

A keyServers boundary marks a logical shard, even when both teams match.
Repair within a shard requires its independently established bounds.
"""

import fdb
import argparse
import sys

from fdb_metadata_utils import (
    ALL_KEYS_END,
    KEY_SERVERS_PREFIX,
    MOVEKEYS_LOCK_WRITE_KEY,
    SERVER_LIST_END,
    SERVER_LIST_PREFIX,
    check_movekeys_lock,
    is_equal_interior_boundary,
    key_servers_bounds,
    new_lock_uid,
    release_movekeys_lock,
    server_keys_prefix,
    set_read_transaction_options,
    set_write_transaction_options,
    take_movekeys_lock,
)


@fdb.transactional
def get_live_server_uids(tr):
    set_read_transaction_options(tr)
    return {
        k[len(SERVER_LIST_PREFIX) :]
        for k, _ in tr.get_range(SERVER_LIST_PREFIX, SERVER_LIST_END)
    }


def find_redundant_entries(entries, prefix, previous=None):
    """Keep the first boundary of each run of identical stored values."""
    duplicates = []
    for key, value in entries:
        if is_equal_interior_boundary(key[len(prefix) :], previous, value):
            duplicates.append(key)
        previous = value
    return duplicates


def scan_page(db, prefix, begin, end, owner, limit, single_shard):
    if owner is not None and prefix == KEY_SERVERS_PREFIX and not single_shard:
        raise ValueError("A keyServers repair requires known shard bounds")

    write_uid = new_lock_uid() if owner is not None else None
    result = None

    @fdb.transactional
    def scan(tr):
        nonlocal result
        if owner is None:
            set_read_transaction_options(tr)
        else:
            set_write_transaction_options(tr, timeout_ms=30000)
            check_movekeys_lock(tr, owner)
            # The write UID identifies this page on a retry after an ambiguous commit.
            if result is not None and tr[MOVEKEYS_LOCK_WRITE_KEY].value == write_uid:
                return result

        entries = [(k, v) for k, v in tr.get_range(begin, end, limit=limit)]
        previous = None
        if single_shard:
            if (
                not entries
                or entries[0][0] != begin
                or not entries[0][1]
                or tr[end].value is None
            ):
                raise ValueError(
                    "Expected existing shard bounds and a nonempty assignment"
                )
            if any(value != entries[0][1] for _, value in entries):
                raise ValueError("Assignments differ inside the supplied shard")
        elif entries and begin != prefix:
            # Include the last surviving boundary before this page in the read conflicts.
            for _, value in tr.get_range(prefix, begin, limit=1, reverse=True):
                previous = value

        candidates = find_redundant_entries(entries, prefix, previous)
        if owner is not None and candidates:
            tr[MOVEKEYS_LOCK_WRITE_KEY] = write_uid
            for key in candidates:
                tr.clear(key)

        next_begin = (
            entries[-1][0] + b"\x00" if limit and len(entries) == limit else end
        )
        result = next_begin, candidates
        return result

    return scan(db)


def scan_map(db, prefix, start, end, owner=None, single_shard=False, batch_size=100):
    if not prefix <= start < end <= prefix + ALL_KEYS_END:
        raise ValueError("Invalid metadata scan bounds")
    count = 0
    limit = 0 if single_shard else batch_size
    while start < end:
        start, candidates = scan_page(
            db, prefix, start, end, owner, limit, single_shard
        )
        for key in candidates:
            action = "Cleared" if owner is not None else "Candidate"
            print(f"{action} {key[len(prefix):].hex()}")
        count += len(candidates)
    return count


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--type", "-t", required=True, choices=["serverKeys", "keyServers"]
    )
    parser.add_argument("--cluster-file", "-C", help="Path to fdb.cluster file")
    parser.add_argument("--dry-run", action="store_true", help="Inspect boundaries")
    parser.add_argument("--yes-i-am-sure", action="store_true", help="Confirm changes")
    parser.add_argument(
        "--server", type=bytes.fromhex, help="Specific serverKeys UID (hex)"
    )
    keyservers = parser.add_mutually_exclusive_group()
    keyservers.add_argument(
        "--key-prefix",
        type=bytes.fromhex,
        help="Inspect keyServers under this prefix (hex)",
    )
    keyservers.add_argument(
        "--shard-range",
        type=bytes.fromhex,
        nargs=2,
        metavar=("BEGIN", "END"),
        help="One independently established logical shard to repair in keyServers (hex)",
    )
    parser.add_argument(
        "--keep-dd-disabled", action="store_true", help="Keep DD disabled after repair"
    )
    args = parser.parse_args()
    if not args.dry_run and not args.yes_i_am_sure:
        parser.error("Specify --dry-run or --yes-i-am-sure")
    if args.server is not None and (
        args.type != "serverKeys" or len(args.server) != 16
    ):
        parser.error("--server requires --type serverKeys and a 16-byte UID")
    if args.type != "keyServers" and (args.key_prefix is not None or args.shard_range):
        parser.error("--key-prefix and --shard-range require --type keyServers")
    if args.key_prefix and args.key_prefix >= ALL_KEYS_END:
        parser.error("--key-prefix is outside the keyspace")
    if (
        args.shard_range
        and not args.shard_range[0] < args.shard_range[1] <= ALL_KEYS_END
    ):
        parser.error("Expected shard bounds in ascending order within the keyspace")
    return args


def run(db, args, owner):
    if args.type == "keyServers":
        if args.shard_range:
            start, end = [KEY_SERVERS_PREFIX + k for k in args.shard_range]
            return scan_map(
                db, KEY_SERVERS_PREFIX, start, end, owner, single_shard=True
            )
        start, end = key_servers_bounds(args.key_prefix)
        return scan_map(
            db, KEY_SERVERS_PREFIX, start, min(end, KEY_SERVERS_PREFIX + ALL_KEYS_END)
        )

    servers = get_live_server_uids(db)
    if args.server is not None:
        if args.server not in servers:
            print(f"Warning: server {args.server.hex()} is absent from serverList")
        servers = {args.server}

    total = 0
    for server in sorted(servers):
        print(f"Scanning server {server.hex()}")
        prefix = server_keys_prefix(server)
        total += scan_map(db, prefix, prefix, prefix + ALL_KEYS_END, owner)
    return total


def main():
    args = parse_args()
    db = fdb.open(args.cluster_file) if args.cluster_file else fdb.open()
    report_only = args.type == "keyServers" and not args.shard_range
    if report_only:
        print(
            "Reporting candidates. Equal assignments can belong to distinct logical shards."
        )
    if args.dry_run or report_only:
        total = run(db, args, None)
        print(f"Found {total} equal interior {args.type} boundaries (read-only)")
        if report_only and args.yes_i_am_sure and not args.dry_run and total:
            print(
                "Supply --shard-range BEGIN END from a known logical shard to repair its interior."
            )
            return 1
        return 0

    owner, prev_mode = take_movekeys_lock(db)
    try:
        mode = "default (enabled)" if prev_mode is None else prev_mode.hex()
        print(f"Acquired MoveKeysLock {owner.hex()} (previous DD mode {mode})", flush=True)
        total = run(db, args, owner)
    finally:
        if args.keep_dd_disabled:
            print("Leaving DD mode in place (--keep-dd-disabled)")
        else:
            release_movekeys_lock(db, prev_mode, owner)
            print("Released MoveKeysLock and restored the previous DD mode")

    print(f"Deleted {total} redundant {args.type} boundaries")
    return 0


if __name__ == "__main__":
    sys.exit(main())
