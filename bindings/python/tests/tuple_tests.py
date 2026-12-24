#!/usr/bin/python
#
# tuple_tests.py
#
# This source file is part of the FoundationDB open source project
#
# Copyright 2013-2026 Apple Inc. and the FoundationDB project authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#


import ctypes
import functools
import random
import struct
import unicodedata
import unittest
import uuid
from types import SimpleNamespace
from unittest import mock

import fdb.tuple
from fdb.subspace_impl import Subspace
from fdb.tuple import pack, unpack, compare, int2byte, SingleFloat


def randomUnicode():
    while True:
        c = random.randint(0, 0xFFFF)
        if unicodedata.category(chr(c))[0] in "LMNPSZ":
            return chr(c)


def randomElement():
    r = random.randint(0, 9)
    if r == 0:
        if random.random() < 0.5:
            chars = [b"\x00", b"\x01", b"a", b"7", b"\xfe", b"\ff"]
            return b"".join([random.choice(chars) for c in range(random.randint(0, 5))])
        else:
            return b"".join(
                [int2byte(random.randint(0, 255)) for _ in range(random.randint(0, 10))]
            )
    elif r == 1:
        if random.random() < 0.5:
            chars = [
                "\x00",
                "\x01",
                "a",
                "7",
                "\xfe",
                "\ff",
                "\u0000",
                "\u0001",
                "\uffff",
                "\uff00",
                "\U0001f4a9",
            ]
            return "".join([random.choice(chars) for c in range(random.randint(0, 10))])
        else:
            return "".join([randomUnicode() for _ in range(random.randint(0, 10))])
    elif r == 2:
        return random.choice([-1, 1]) * min(
            2 ** random.randint(0, 2040) + random.randint(-10, 10), 2**2040 - 1
        )
    elif r == 3:
        return random.choice([-1, 1]) * 2 ** random.randint(0, 64) + random.randint(
            -10, 10
        )
    elif r == 4:
        return None
    elif r == 5:
        ret = random.choice(
            [float("-nan"), float("-inf"), -0.0, 0.0, float("inf"), float("nan")]
        )
        if random.random() < 0.5:
            return SingleFloat(ret)
        else:
            return ret
    elif r == 6:
        is_double = random.random() < 0.5
        byte_str = b"".join(
            [int2byte(random.randint(0, 255)) for _ in range(8 if is_double else 4)]
        )
        if is_double:
            return struct.unpack(">d", byte_str)[0]
        else:
            return SingleFloat(struct.unpack(">f", byte_str)[0])
    elif r == 7:
        return random.random() < 0.5
    elif r == 8:
        return uuid.uuid4()
    elif r == 9:
        return [randomElement() for _ in range(random.randint(0, 5))]


def randomTuple():
    return tuple(randomElement() for x in range(random.randint(0, 4)))


def isprefix(a, b):
    return compare(a, b[: len(a)]) == 0


def find_bad_sort(a, b):
    for x1 in a:
        for x2 in b:
            if compare(x1, x2) < 0 and pack(x1) >= pack(x2):
                return (x1, x2)
    return None


def equalEnough(t1, t2):
    if len(t1) != len(t2):
        return False

    for i in range(len(t1)):
        e1 = t1[i]
        e2 = t2[i]

        if isinstance(e1, SingleFloat):
            if not isinstance(e2, SingleFloat):
                return False
            return ctypes.c_float(e1.value).value == ctypes.c_float(e2.value).value
        elif isinstance(e1, list) or isinstance(e2, tuple):
            if not (isinstance(e2, list) or isinstance(e2, tuple)):
                return False
            if not equalEnough(e1, e2):
                return False
        else:
            if e1 != e2:
                return False

    return True


def tupleTest(N=10000):
    someTuples = [randomTuple() for i in range(N)]
    a = sorted(someTuples, key=functools.cmp_to_key(compare))
    b = sorted(someTuples, key=pack)

    if not a == b:
        problem = find_bad_sort(a, b)
        if problem:
            print("Bad sort:\n    %s\n    %s" % (problem[0], problem[1]))
            print(
                "Bytes:\n    %s\n    %s"
                % (repr(pack(problem[0])), repr(pack(problem[1])))
            )
            # print("Tuple order:\n    %s\n    %s" % (tupleorder(problem[0]), tupleorder(problem[1])))
            return False
        else:
            print("Sorts unequal but every pair correct")
            return False

    print("Sort %d OK" % N)

    for i in range(N):
        t = randomTuple()
        t2 = t + (randomElement(),)
        t3 = randomTuple()

        if not compare(unpack(pack(t)), t) == 0:
            print(
                "unpack . pack /= identity:\n    Orig:  %s\n    Bytes: %s\n    New:   %s"
                % (t, repr(pack(t)), unpack(pack(t)))
            )
            return False

        r = fdb.tuple.range(t)
        if r.start <= pack(t) < r.stop:
            print(
                "element within own range:\n    Tuple: %s\n    Bytes: %s\n    Start: %s\n    Stop:  %s"
                % (t, repr(pack(t)), repr(r.start), repr(r.stop))
            )
        if not r.start <= pack(t2) < r.stop:
            print(
                "prefixed element not in range:\n    Tuple:    %s\n    Bytes:    %s\n    Prefixed: %s\n    Bytes:   %s"
                % (t, repr(pack(t)), t2, repr(pack(t2)))
            )
            return False

        if not isprefix(t, t3):
            if r.start <= pack(t3) <= r.stop:
                print(
                    "non-prefixed element in range:\n    Tuple: %s\n    Bytes: %s\n    Other: %s\n    Bytes: %s"
                    % (t, repr(pack(t)), t3, repr(pack(t3)))
                )
                return False

        if (compare(t, t3) < 0) != (pack(t) < pack(t3)):
            print(
                "Bad comparison:\n    Tuple: %s\n    Bytes: %s\n    Other: %s\n    Bytes: %s"
                % (t, repr(pack(t)), t3, repr(pack(t3)))
            )
            return False
        if not pack(t) < pack(t2):
            print(
                "Prefix not before prefixed:\n    Tuple: %s\n    Bytes: %s\n    Other: %s\n    Bytes: %s"
                % (t, repr(pack(t)), t2, repr(pack(t2)))
            )
            return False

    print("Tuple check %d OK" % N)
    return True


class TupleTypeTests(unittest.TestCase):
    class Adapted:
        def __init__(self, value):
            self.value = value

        def as_tuple_type(self):
            return self.value

    def test_pack_and_unpack(self):
        for value in (None, b"a\x00b", "text", -42, False, 1.25, ["nested", 7]):
            with self.subTest(value=value):
                adapted = (self.Adapted(value),)
                expected = (value,)
                self.assertEqual(pack(adapted), pack(expected))
                self.assertEqual(unpack(pack(adapted)), unpack(pack(expected)))
                self.assertEqual(compare(adapted, expected), 0)

    def test_nested_and_subspace(self):
        wrapped = (self.Adapted(("category", self.Adapted(None))),)
        expected = (("category", None),)
        self.assertEqual(pack(wrapped), pack(expected))
        self.assertEqual(compare(wrapped, expected), 0)
        self.assertEqual(fdb.tuple.range(wrapped), fdb.tuple.range(expected))
        self.assertEqual(
            Subspace(("root",))[wrapped[0]].key(),
            Subspace(("root",))[expected[0]].key(),
        )

    def test_ordering(self):
        self.assertEqual(compare((self.Adapted(1),), (2,)), -1)
        self.assertEqual(compare((2,), (self.Adapted(1),)), 1)
        self.assertEqual(compare((self.Adapted(b"a"),), ("a",)), -1)

    def test_versionstamp(self):
        stamp = fdb.tuple.Versionstamp.incomplete(7)
        wrapped = (self.Adapted(("a", self.Adapted(stamp))),)
        expected = (("a", stamp),)
        self.assertTrue(fdb.tuple.has_incomplete_versionstamp(wrapped))
        self.assertFalse(fdb.tuple.has_incomplete_versionstamp((self.Adapted(1),)))
        # Encoding only checks whether a transaction version is an FDB Value.
        # Provide that type without loading the native client in this tuple test.
        with mock.patch.object(
            fdb, "impl", SimpleNamespace(Value=type("Value", (), {})), create=True
        ):
            self.assertEqual(
                fdb.tuple.pack_with_versionstamp(wrapped, prefix=b"prefix"),
                fdb.tuple.pack_with_versionstamp(expected, prefix=b"prefix"),
            )
            with self.assertRaises(ValueError):
                pack(wrapped)
            with self.assertRaises(ValueError):
                fdb.tuple.pack_with_versionstamp(wrapped + wrapped)

    def test_invalid_return_type(self):
        self_returning = self.Adapted(None)
        self_returning.value = self_returning
        for value in (object(), self.Adapted(1), self_returning):
            with self.subTest(value=value):
                wrapped = (self.Adapted(value),)
                with self.assertRaises(ValueError):
                    pack(wrapped)
                with self.assertRaises(ValueError):
                    compare(wrapped, (1,))
                with self.assertRaises(ValueError):
                    fdb.tuple.has_incomplete_versionstamp(wrapped)

    def test_existing_unsupported_type(self):
        with self.assertRaisesRegex(ValueError, "Unsupported data type"):
            pack((object(),))


# test:
# a = ('\x00a', -2, 'b\x01', 12345, '')
# assert(a==fdbtuple.unpack(fdbtuple.pack(a)))


if __name__ == "__main__":
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(TupleTypeTests)
    result = unittest.TextTestRunner().run(suite)
    assert result.wasSuccessful()
    assert tupleTest(10000)
