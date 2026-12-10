#!/usr/bin/env python3
"""Bloom filter tests. Run from anywhere:  python3 tests/test_bloom.py"""
import os
import random
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.bloom import BloomFilter  # noqa: E402

N, P = 200_000, 0.01


def random_ids(count, rng, avoid=frozenset()):
    ids = set()
    while len(ids) < count:
        x = f"{rng.getrandbits(64):016x}"
        if x not in avoid:
            ids.add(x)
    return list(ids)


class BloomTest(unittest.TestCase):
    def test_sizing(self):
        bf = BloomFilter(N, P)
        self.assertEqual((bf.m, bf.k), (1917012, 7))   # m = -n ln p / (ln 2)^2, k = m/n ln 2
        self.assertEqual(len(bf.bits), (1917012 + 7) // 8)

    def test_false_positive_rate(self):
        rng = random.Random(1)
        inserted = random_ids(N, rng)
        fresh = random_ids(N, rng, avoid=set(inserted))
        bf = BloomFilter(N, P)
        for x in inserted:
            bf.add(x)
        missing = sum(1 for x in inserted if x not in bf)
        false_pos = sum(1 for x in fresh if x in bf)
        s = bf.stats()
        observed = false_pos / N
        print(f"\ninserted {s['n_inserted']}, checked {N} new ids: {false_pos} false positives")
        print(f"observed FP rate    {observed:.5f}")
        print(f"theoretical FP rate {s['theoretical_fp_rate']:.5f}   (target {P})")
        print(f"m={s['m']} bits, k={s['k']}, memory={s['memory_bytes']} bytes, fill={s['fill_ratio']:.3f}")
        self.assertEqual(missing, 0, "a Bloom filter must never have false negatives")
        self.assertAlmostEqual(observed, s["theoretical_fp_rate"], delta=0.2 * s["theoretical_fp_rate"])

    def test_check_and_add(self):
        bf = BloomFilter(1000, 0.01)
        self.assertFalse(bf.check_and_add("a"))
        self.assertTrue(bf.check_and_add("a"))
        self.assertFalse(bf.check_and_add("b"))
        self.assertEqual(bf.stats()["n_inserted"], 2)   # the repeat of "a" is not counted
        self.assertTrue("a" in bf and "b" in bf)
        self.assertTrue(bf.contains(b"a"))              # bytes and str hash the same

    def test_save_load_roundtrip(self):
        rng = random.Random(2)
        ids = random_ids(5000, rng)
        bf = BloomFilter(10_000, 0.01, seed=7)
        for x in ids:
            bf.add(x)
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "bloom.bin")
            bf.save(path)
            again = BloomFilter.load(path)
            self.assertEqual(again.stats(), bf.stats())
            self.assertTrue(all(x in again for x in ids))
            self.assertFalse(os.path.exists(path + ".tmp"))
            with open(path, "r+b") as f:                # a truncated file must be rejected
                f.truncate(os.path.getsize(path) - 10)
            with self.assertRaises(ValueError):
                BloomFilter.load(path)


if __name__ == "__main__":
    unittest.main(verbosity=2)
