#!/usr/bin/env python3
"""HyperLogLog tests. Run from anywhere:  python3 tests/test_hll.py"""
import random
import statistics
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.hll import HyperLogLog  # noqa: E402

N, STREAMS = 10_000, 40
TRANSITION = (2.0, 4.0)       # N/m range where the original HLL is at its weakest (raw estimate is biased high)


def distinct_items(n, rng):
    items = set()
    while len(items) < n:
        items.add(f"{rng.getrandbits(64):016x}")
    return list(items)


class HllTest(unittest.TestCase):
    def test_error_vs_theory(self):
        print(f"\n{STREAMS} random streams of {N} distinct items; error = (estimate - {N}) / {N}")
        print(f"{'p':>3}{'m':>7}{'N/m':>7}{'regime':>16}{'mean bias':>11}{'std dev':>9}{'1.04/sqrt(m)':>14}{'ratio':>7}{'memory':>9}")
        for p in (10, 12, 14):
            errors, linear = [], 0
            for s in range(STREAMS):
                h = HyperLogLog(p)
                h.update(distinct_items(N, random.Random(1000 * p + s)))
                errors.append((h.estimate() - N) / N)
                linear += h.uses_linear_counting()
            bias, sd, theory = statistics.mean(errors), statistics.stdev(errors), h.std_error
            regime = "linear counting" if linear == STREAMS else "raw HLL" if linear == 0 else "mixed"
            print(f"{p:>3}{h.m:>7}{N / h.m:>7.2f}{regime:>16}{bias * 100:>+10.2f}%{sd * 100:>8.2f}%{theory * 100:>13.2f}%"
                  f"{sd / theory:>7.2f}{h.memory_bytes():>8}B")
            if TRANSITION[0] <= N / h.m <= TRANSITION[1]:
                # Near N = 2.5 m the original algorithm is at its weakest: the raw estimate is biased high there
                # and streams split between linear counting and the raw formula (see test_error_across_cardinalities).
                self.assertLess(abs(bias), 0.03)
                self.assertLess(sd, 2.5 * theory)
            else:
                # mean of 40 errors has standard error sd/sqrt(40); allow 4 of them plus a little slack
                self.assertLess(abs(bias), 4 * sd / STREAMS ** 0.5 + 0.002, f"p={p}: estimate looks biased")
                self.assertLess(sd, 1.5 * theory, f"p={p}: error spread larger than theory")
                self.assertGreater(sd, 0.4 * theory, f"p={p}: error spread suspiciously small")

    def test_error_across_cardinalities(self):
        # p = 12 (the assignment's value) at different N: accurate away from N = 2.5 m, worse around it.
        p, rows = 12, []
        print(f"\np = {p} (m = 4096, theory {104 / 64:.2f}%), {STREAMS} streams per N")
        print(f"{'N':>7}{'N/m':>6}{'linear counting used':>22}{'mean bias':>11}{'std dev':>9}")
        for n in (2000, 10000, 40000):
            errors, linear = [], 0
            for s in range(STREAMS):
                h = HyperLogLog(p)
                h.update(distinct_items(n, random.Random(7 * n + s)))
                errors.append((h.estimate() - n) / n)
                linear += h.uses_linear_counting()
            rows.append((n, statistics.mean(errors), statistics.stdev(errors), linear))
            print(f"{n:>7}{n / h.m:>6.2f}{linear:>19}/{STREAMS}{rows[-1][1] * 100:>+10.2f}%{rows[-1][2] * 100:>8.2f}%")
        (_, b_lo, s_lo, _), (_, b_mid, s_mid, l_mid), (_, b_hi, s_hi, _) = rows
        theory = h.std_error
        for b, sd in ((b_lo, s_lo), (b_hi, s_hi)):                  # far from the seam: theory holds
            self.assertLess(abs(b), 0.005)
            self.assertLess(sd, 1.5 * theory)
        self.assertGreater(s_mid, s_hi)                              # the seam is the noisiest point
        self.assertTrue(0 < l_mid < STREAMS, "at N = 2.44 m both estimators should be in use")

    def test_small_counts(self):
        h = HyperLogLog(12)
        self.assertEqual(h.estimate(), 0.0)
        h.add("a")
        self.assertAlmostEqual(h.estimate(), 1, delta=0.01)
        h.update(f"item{i}" for i in range(99))
        self.assertAlmostEqual(h.estimate(), 100, delta=3)              # linear counting is near exact here

    def test_duplicates_do_not_change_the_sketch(self):
        h = HyperLogLog(10)
        items = [f"x{i}" for i in range(2000)]
        h.update(items)
        before = h.registers.copy()
        h.update(items * 3)
        self.assertTrue((h.registers == before).all())

    def test_merge_equals_union(self):
        items = distinct_items(6000, random.Random(3))
        whole, a, b = HyperLogLog(11), HyperLogLog(11), HyperLogLog(11)
        whole.update(items)
        a.update(items[:3500])
        b.update(items[2500:])                                         # overlaps with a
        a.merge(b)
        self.assertTrue((a.registers == whole.registers).all())
        with self.assertRaises(ValueError):
            a.merge(HyperLogLog(12))

    def test_memory_alpha_and_inputs(self):
        self.assertEqual(HyperLogLog(12).memory_bytes(), 4096)
        self.assertEqual(HyperLogLog(12).registers.dtype.name, "uint8")
        self.assertEqual([HyperLogLog(p).alpha for p in (4, 5, 6)], [0.673, 0.697, 0.709])
        self.assertAlmostEqual(HyperLogLog(12).alpha, 0.7213 / (1 + 1.079 / 4096))
        h1, h2 = HyperLogLog(10), HyperLogLog(10)
        h1.add("161-236")
        h2.add(b"161-236")                                             # str and bytes hash the same
        self.assertTrue((h1.registers == h2.registers).all())
        for bad in (3, 19):
            with self.assertRaises(ValueError):
                HyperLogLog(bad)


if __name__ == "__main__":
    unittest.main(verbosity=2)
