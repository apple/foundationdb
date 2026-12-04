#!/usr/bin/env python3
"""
Shared utilities for FDB metadata manipulation scripts.

Provides:
- MoveKeysLock management (required for writing to serverKeys/keyServers)
- Common key prefixes
- Helper functions
"""

from metadata_bindings import fdb
import struct
import uuid

# Try API versions from newest to oldest
_api_version_set = False
for _api_version in [740, 730, 720, 710, 700]:
    try:
        fdb.api_version(_api_version)
        _api_version_set = True
        break
    except:
        continue

if not _api_version_set:
    raise RuntimeError("Could not set any FDB API version")

# Key prefixes
SERVER_KEYS_PREFIX = b'\xff/serverKeys/'
SERVER_LIST_PREFIX = b'\xff/serverList/'
KEY_SERVERS_PREFIX = b'\xff/keyServers/'

# MoveKeysLock keys - required for writing to serverKeys/keyServers
DD_MODE_KEY = b'\xff/dataDistributionMode'
MOVEKEYS_LOCK_OWNER_KEY = b'\xff/moveKeysLock/Owner'
MOVEKEYS_LOCK_WRITE_KEY = b'\xff/moveKeysLock/Write'

# serverKeys values
SERVER_KEYS_TRUE = b'\x01'
SERVER_KEYS_FALSE = b'\x00'


def _encode_dd_mode(mode):
    """Encode DD mode as little-endian int32 (matches BinaryWriter<int>(Unversioned()))."""
    return struct.pack('<i', mode)


def _decode_dd_mode(value):
    """Decode DD mode from little-endian int32."""
    if value is None or len(value) == 0:
        return 1  # default mode
    return struct.unpack('<i', value)[0]


def _encode_uid():
    """Generate a random UID encoded as two little-endian uint64s (matches FDB UID serialization)."""
    return struct.pack('<QQ', *struct.unpack('>QQ', uuid.uuid4().bytes))


def strinc(key):
    """Return the first key greater than the given key that doesn't have key as a prefix.

    Note: duplicates fdb.impl.strinc() but is needed here because this runs
    at module load time before fdb.api_version() has been called.
    """
    if not key:
        return b'\x00'
    for i in range(len(key) - 1, -1, -1):
        if key[i] != 0xff:
            return key[:i] + bytes([key[i] + 1])
    return key + b'\x00'


# Precomputed end keys
SERVER_KEYS_END = strinc(SERVER_KEYS_PREFIX)
SERVER_LIST_END = strinc(SERVER_LIST_PREFIX)
KEY_SERVERS_END = strinc(KEY_SERVERS_PREFIX)


def take_movekeys_lock(db):
    """
    Disable DD and take ownership of MoveKeysLock.

    Required before writing to serverKeys/keyServers. This is exactly what
    FDB's internal code does (see fdbserver/core/MoveKeys.cpp).

    Returns (our_owner_uid_bytes, previous_dd_mode_value) so the caller can
    restore the prior mode on release.
    """
    our_owner_uid = _encode_uid()
    prev_mode = [None]

    @fdb.transactional
    def do_take_lock(tr):
        tr.options.set_access_system_keys()
        tr.options.set_lock_aware()
        tr.options.set_timeout(30000)
        tr.options.set_priority_system_immediate()
        # Read current DD mode so we can restore it later
        prev_mode[0] = tr[DD_MODE_KEY].wait()
        # Disable DD (mode=0)
        tr[DD_MODE_KEY] = _encode_dd_mode(0)
        # Take ownership of MoveKeysLock
        tr[MOVEKEYS_LOCK_OWNER_KEY] = our_owner_uid
        # Set initial write key
        tr[MOVEKEYS_LOCK_WRITE_KEY] = _encode_uid()

    do_take_lock(db)
    return our_owner_uid, prev_mode[0]


def release_movekeys_lock(db, prev_dd_mode_value=None):
    """
    Restore DD mode and release MoveKeysLock.

    Call this after finishing writes to serverKeys/keyServers.
    If prev_dd_mode_value is provided, restores that exact value.
    Otherwise defaults to mode=1 (enabled).
    """
    if prev_dd_mode_value is None:
        restore_value = _encode_dd_mode(1)
    else:
        restore_value = bytes(prev_dd_mode_value)

    @fdb.transactional
    def do_release_lock(tr):
        tr.options.set_access_system_keys()
        tr.options.set_lock_aware()
        tr.options.set_timeout(30000)
        tr.options.set_priority_system_immediate()
        # Release lock by setting new random owner (DD will reclaim)
        tr[MOVEKEYS_LOCK_OWNER_KEY] = _encode_uid()
        tr[MOVEKEYS_LOCK_WRITE_KEY] = _encode_uid()
        # Restore DD mode
        tr[DD_MODE_KEY] = restore_value

    do_release_lock(db)


def update_movekeys_lock_write(tr):
    """
    Update the MoveKeysLock write key within a transaction.

    Call this in each transaction that writes to serverKeys/keyServers
    to prevent conflicts with DD.
    """
    tr[MOVEKEYS_LOCK_WRITE_KEY] = _encode_uid()


def set_write_transaction_options(tr, timeout_ms=60000):
    """
    Set standard options for a transaction that writes to system keys.
    """
    tr.options.set_access_system_keys()
    tr.options.set_lock_aware()
    tr.options.set_timeout(timeout_ms)
    tr.options.set_priority_system_immediate()


def set_read_transaction_options(tr, timeout_ms=60000):
    """
    Set standard options for a transaction that reads system keys.
    """
    tr.options.set_read_system_keys()
    tr.options.set_lock_aware()
    tr.options.set_timeout(timeout_ms)
