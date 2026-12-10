#!/usr/bin/env python3
"""DGIM tests against a brute-force deque. Run from anywhere:  python3 tests/test_dgim.py

While DGIM._merge is still a TODO: test_expiry and test_query_range pass, test_accuracy prints a table (the
estimates are near exact because nothing is merged, and the bucket counts are huge), and the two tests that
check the merge rules (test_bucket_count_is_logarithmic, test_invariants) FAIL. They pass once _merge is right.
"""
import math
import random
import sys
import unittest
from collections import deque
from itertools import islice
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.dgim import DGIM  # noqa: E402

WINDOW = 10_000                 # dgim_max_window
KS = (1000, 5000, 10000)
RS = (2, 3)
DENSITIES = (0.30, 0.05)        # share of 1s in the random bit stream
STREAM_LEN = 60_000
CHECK_EVERY = 5_000             # compare with the brute force this often once the window has filled


class BruteForce:
    """The exact answer: keeps the last `window` bits."""

    def __init__(self, window):
        self.bits = deque(maxlen=window)

    def add(self, bit):
        self.bits.append(bit)

    def count(self, k):
        return sum(islice(reversed(self.bits), k))


def run(density, r, seed=1):
    """Feed a random stream to DGIM and the brute force; return one dict of stats per k."""
    rng = random.Random(seed)
    d, exact = DGIM(WINDOW, r), BruteForce(WINDOW)
    stats = {k: {"abs": [], "pct": [], "buckets": [], "last": None} for k in KS}
    for t in range(1, STREAM_LEN + 1):
        bit = 1 if rng.random() < density else 0
        d.add(bit)
        exact.add(bit)
        if t >= WINDOW and t % CHECK_EVERY == 0:
            for k in KS:
                truth, est = exact.count(k), d.query(k)
                err = abs(est - truth)
                s = stats[k]
                s["abs"].append(err)
                s["pct"].append(100 * err / truth if truth else 0.0)
                s["buckets"].append(d.num_buckets())
                s["last"] = (truth, est, err, s["pct"][-1], d.num_buckets())
    return stats


class DgimTest(unittest.TestCase):
    def test_accuracy(self):
        print(f"\nrandom bits, window {WINDOW}, {STREAM_LEN} bits, compared with a brute-force deque every {CHECK_EVERY} bits "
              f"once the window is full ({(STREAM_LEN - WINDOW) // CHECK_EVERY + 1} checks)")
        print(f"{'p(1)':>5}{'r':>3}{'k':>7} | {'exact':>6}{'estimate':>10}{'abs err':>9}{'% err':>8}{'buckets':>9} |"
              f"{'avg % err':>10}{'max % err':>10}{'max buckets':>12}   (left: last check, right: all checks)")
        for density in DENSITIES:
            for r in RS:
                stats = run(density, r)
                for k in KS:
                    s = stats[k]
                    truth, est, err, pct, nb = s["last"]
                    print(f"{density:>5.2f}{r:>3}{k:>7} | {truth:>6}{est:>10.1f}{err:>9.1f}{pct:>7.2f}%{nb:>9} |"
                          f"{sum(s['pct']) / len(s['pct']):>9.2f}%{max(s['pct']):>9.2f}%{max(s['buckets']):>12}")
                    # DGIM guarantee: the only error is half of the oldest bucket counted, at most about
                    # 1/(2(r-1)) of the true count. A little slack for the +-0.5 of a size-1 bucket.
                    self.assertLessEqual(max(s["pct"]), 100 / (2 * (r - 1)) + 2.0,
                                         f"p={density} r={r} k={k}: error above the DGIM bound")

    def test_bucket_count_is_logarithmic(self):
        # With r buckets per size and sizes 1, 2, 4, ... there are about r * log2(window) buckets in total.
        allowed = {r: r * (math.ceil(math.log2(WINDOW)) + 2) for r in RS}
        for r in RS:
            d, rng, worst = DGIM(WINDOW, r), random.Random(5), 0
            for _ in range(STREAM_LEN):
                d.add(1 if rng.random() < 0.3 else 0)
                worst = max(worst, d.num_buckets())
            print(f"\nr={r}: most buckets held at once {worst}, allowed {allowed[r]}", end="")
            self.assertLessEqual(worst, allowed[r], "too many buckets: is _merge written?")

    def test_invariants(self):
        for r in RS:
            d, rng = DGIM(500, r), random.Random(9)
            for i in range(4000):
                d.add(1 if rng.random() < 0.4 else 0)
                problems = d.check_invariants()
                self.assertEqual(problems, [], f"r={r}, after bit {i + 1}: {problems[:3]}")

    def test_expiry(self):
        d = DGIM(100, 2)
        for _ in range(30):
            d.add(1)
        self.assertGreater(d.num_buckets(), 0)
        for _ in range(100):                      # 100 zeros push every 1 out of a 100-bit window
            d.add(0)
        self.assertEqual(d.num_buckets(), 0)
        self.assertEqual(d.query(100), 0)
        d.add(1)
        self.assertEqual(d.num_buckets(), 1)      # one 1 inside the window: a single bucket

    def test_query_range(self):
        d = DGIM(50, 2)
        for bit in (1, 0, 1, 1, 0):
            d.add(bit)
        with self.assertRaises(ValueError):
            d.query(0)
        with self.assertRaises(ValueError):
            d.query(51)
        with self.assertRaises(ValueError):
            d.add(2)
        with self.assertRaises(ValueError):
            DGIM(10, r=1)
        self.assertEqual(DGIM(10).query(5), 0)    # empty structure


if __name__ == "__main__":
    unittest.main(verbosity=2)
