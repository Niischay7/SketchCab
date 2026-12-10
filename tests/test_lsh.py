#!/usr/bin/env python3
"""MinHash / LSH tests. Run from anywhere:  python3 tests/test_lsh.py"""
import math
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import numpy as np  # noqa: E402

from common.lsh import (all_pairs_exact, approx_threshold, estimate_jaccard, exact_jaccard,  # noqa: E402
                        lsh_candidates, minhash_signatures, s_curve)

NUM_HASHES = 100
CONFIGS = ((20, 5), (50, 2), (10, 10), (25, 4))          # (bands, rows), all with bands * rows = 100
UNIVERSE = 10_000


def pair_with_jaccard(target, rng, size=100):
    """Two sets of `size` elements whose Jaccard similarity is close to `target`."""
    inter = round(2 * size * target / (1 + target))
    pool = rng.choice(UNIVERSE, size=2 * size - inter, replace=False).tolist()
    a = set(pool[:size])
    b = set(pool[:inter]) | set(pool[size:])
    return a, b


class LshTest(unittest.TestCase):
    def test_minhash_is_unbiased_on_constructed_pairs(self):
        rng, pairs = np.random.default_rng(1), 300
        print(f"\nMinHash estimate vs exact Jaccard: {pairs} pairs per row, {NUM_HASHES} hashes, a new seed for every pair")
        print(f"{'target':>7}{'exact (mean)':>14}{'estimate (mean)':>17}{'bias':>9}{'std dev':>9}{'theory':>8}")
        for target in (0.1, 0.3, 0.5, 0.7, 0.9):
            exact, est = [], []
            for i in range(pairs):
                a, b = pair_with_jaccard(target, rng)
                sigs = minhash_signatures({"a": a, "b": b}, NUM_HASHES, seed=1000 * int(target * 10) + i)
                exact.append(exact_jaccard(a, b))
                est.append(estimate_jaccard(sigs["a"], sigs["b"]))
            exact, est = np.array(exact), np.array(est)
            bias = float(np.mean(est - exact))
            theory = float(np.sqrt(np.mean(exact * (1 - exact)) / NUM_HASHES))      # std of a mean of NUM_HASHES coin flips
            se = theory / math.sqrt(pairs)
            print(f"{target:>7.1f}{exact.mean():>14.4f}{est.mean():>17.4f}{bias:>+9.4f}{float(np.std(est - exact)):>9.4f}{theory:>8.4f}")
            self.assertLess(abs(bias), 4 * se + 0.002, f"target {target}: MinHash looks biased")
            self.assertLess(float(np.std(est - exact)), 1.3 * theory)

    def test_minhash_is_unbiased_on_random_sets(self):
        rng, errors, pairs = np.random.default_rng(2), [], 1500
        for i in range(pairs):
            na, nb, shared = (int(x) for x in rng.integers(20, 200, size=3))
            pool = rng.choice(2000, size=na + nb, replace=False).tolist()
            a = set(pool[:na])
            b = set(pool[na:na + nb]) | set(pool[:min(shared, na)])
            sigs = minhash_signatures({"a": a, "b": b}, NUM_HASHES, seed=i)
            errors.append(estimate_jaccard(sigs["a"], sigs["b"]) - exact_jaccard(a, b))
        errors = np.array(errors)
        se = errors.std() / math.sqrt(pairs)
        print(f"\nrandom sets (sizes 20-200, random overlap): {pairs} pairs, mean (estimate - exact) = {errors.mean():+.4f}, "
              f"std {errors.std():.4f}, standard error of the mean {se:.4f}")
        self.assertLess(abs(errors.mean()), 4 * se + 0.002)

    def test_minhash_bias_on_zone_like_sets(self):
        # The Stage 3 case: elements are zone ids 1..265 (dense, small). The linear hash (a*x + b) mod p is only
        # approximately min-wise independent, and on dense small ids it shows a small real bias. A 20,000-pair run
        # gave -0.0019 +- 0.0003 (a truly random hash on the same pairs: -0.0003 +- 0.0003), about 25x smaller than the
        # +-0.05 noise of 100 hashes. So: no bias that matters, but not exactly zero either.
        rng, errors, exact_all, pairs = np.random.default_rng(4), [], [], 1500
        for i in range(pairs):
            na, nb = (int(x) for x in rng.integers(10, 130, size=2))
            a = set((rng.choice(265, size=na, replace=False) + 1).tolist())
            b = set((rng.choice(265, size=nb, replace=False) + 1).tolist())
            if i % 2 == 0:                                            # make half of the pairs more similar
                b = set(list(b)[:nb // 2]) | set(list(a)[:na // 2 + na // 4])
            sigs = minhash_signatures({"a": a, "b": b}, NUM_HASHES, seed=50_000 + i)
            exact_all.append(exact_jaccard(a, b))
            errors.append(estimate_jaccard(sigs["a"], sigs["b"]) - exact_all[-1])
        errors = np.array(errors)
        se = errors.std() / math.sqrt(pairs)
        print(f"\nzone-like sets (ids 1..265, sizes 10-130): {pairs} pairs, Jaccard {min(exact_all):.2f}-{max(exact_all):.2f}, "
              f"mean (estimate - exact) = {errors.mean():+.4f} +- {se:.4f}, std {errors.std():.4f}")
        self.assertLess(abs(errors.mean()), 0.005)                    # small bias allowed (see above), far below 1/sqrt(100)

    def test_s_curve_table_and_empirical_check(self):
        s_values, pairs = (0.3, 0.5, 0.7, 0.9), 400
        print(f"\nS-curve: chance that a pair with Jaccard s becomes a candidate, 1 - (1 - s^r)^b "
              f"(theory) and the share of {pairs} real pairs that LSH made candidates (measured)")
        print(f"{'config':>8}{'threshold':>10} |" + "".join(f"  s={s:<4}theory  measured |" for s in s_values))
        measured = {c: {} for c in CONFIGS}
        rng = np.random.default_rng(3)
        for s in s_values:
            found = {c: 0 for c in CONFIGS}
            for i in range(pairs):
                a, b = pair_with_jaccard(s, rng)
                sigs = minhash_signatures({"a": a, "b": b}, NUM_HASHES, seed=7 * i + int(s * 10))
                for bands, rows in CONFIGS:
                    found[(bands, rows)] += ("a", "b") in lsh_candidates(sigs, bands, rows)
            for c in CONFIGS:
                measured[c][s] = found[c] / pairs
        for bands, rows in CONFIGS:
            line = f"{bands:>4}x{rows:<3}{approx_threshold(bands, rows):>10.3f} |"
            for s in s_values:
                theory = float(s_curve(s, bands, rows))
                line += f"       {theory:>6.3f}   {measured[(bands, rows)][s]:>6.3f} |"
                se = math.sqrt(max(theory * (1 - theory), 0.0005) / pairs)
                self.assertLess(abs(measured[(bands, rows)][s] - theory), 4 * se + 0.03,
                                f"{bands}x{rows} at s={s}: measured candidate rate far from the S-curve")
            print(line)

    def test_s_curve_properties(self):
        for bands, rows in CONFIGS:
            curve = s_curve(np.linspace(0, 1, 101), bands, rows)
            self.assertEqual((curve[0], curve[-1]), (0.0, 1.0))
            self.assertTrue(np.all(np.diff(curve) >= 0))
        self.assertAlmostEqual(float(s_curve(0.5, 20, 5)), 1 - (1 - 0.5 ** 5) ** 20)

    def test_candidates_and_exact(self):
        sets = {"A": {1, 2, 3, 4, 5, 6, 7, 8}, "B": {1, 2, 3, 4, 5, 6, 7, 8}, "C": {100, 101, 102, 103}, "D": {1, 2, 3, 4, 5, 6, 7, 9}}
        sigs = minhash_signatures(sets, NUM_HASHES, seed=5)
        cands = lsh_candidates(sigs, 20, 5)
        self.assertIn(("A", "B"), cands)                                   # identical sets always collide
        self.assertTrue(all(len(p) == 2 and p[0] < p[1] for p in cands))
        self.assertFalse(any("C" in p for p in cands))                     # disjoint from everything
        self.assertEqual(exact_jaccard({1, 2, 3}, {2, 3, 4}), 0.5)
        self.assertEqual(exact_jaccard(set(), set()), 0.0)
        truth = all_pairs_exact(sets, 0.5)
        self.assertEqual(set(truth), {("A", "B"), ("A", "D"), ("B", "D")})
        self.assertAlmostEqual(truth[("A", "D")], 7 / 9)
        self.assertEqual(all_pairs_exact([{1, 2}, {1, 2}, {3}], 0.9), {(0, 1): 1.0})   # a list of sets works too

    def test_determinism_and_errors(self):
        sets = {i: set(range(i, i + 30)) for i in range(5)}
        s1, s2 = minhash_signatures(sets, 60, seed=9), minhash_signatures(sets, 60, seed=9)
        self.assertTrue(all((s1[k] == s2[k]).all() for k in sets))
        s3 = minhash_signatures(sets, 60, seed=10)
        self.assertFalse(all((s1[k] == s3[k]).all() for k in sets))
        with self.assertRaises(ValueError):
            lsh_candidates(s1, bands=20, rows=5)                           # 60 entries, not 100
        empty = minhash_signatures({"x": set(), "y": {1}}, 10)
        self.assertEqual(estimate_jaccard(empty["x"], empty["y"]), 0.0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
