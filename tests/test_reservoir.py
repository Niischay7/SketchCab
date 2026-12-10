#!/usr/bin/env python3
"""Reservoir sampling tests. Run from anywhere:  python3 tests/test_reservoir.py"""
import math
import random
import statistics
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.reservoir import ReservoirSampler, RunningMean, percent_error  # noqa: E402

N, SEEDS, KS = 100_000, 50, (100, 1000, 10000)
SIGMA = 0.6                                   # lognormal shape of the fake fares


def fake_fares(n, seed=123):
    rng = random.Random(seed)
    return [round(max(3.0, rng.lognormvariate(2.7, SIGMA)), 2) for _ in range(n)]


class ReservoirTest(unittest.TestCase):
    def test_sample_mean_vs_exact_mean(self):
        fares = fake_fares(N)
        exact = RunningMean()
        for x in fares:
            exact.add(x)
        sd = statistics.pstdev(fares)
        print(f"\nstream of {N} fares, exact mean {exact.mean:.4f}, {SEEDS} seeds per k")
        print(f"{'k':>6}  {'avg % error':>12}  {'max % error':>12}  {'expected (theory)':>18}")
        averages = {}
        for k in KS:
            errors = []
            for seed in range(SEEDS):
                r = ReservoirSampler(k, seed=seed)
                for x in fares:
                    r.add(x)
                errors.append(percent_error(r.mean(), exact.mean))
            averages[k] = sum(errors) / len(errors)
            # mean |error| of a sample mean is about sqrt(2/pi) * sd / sqrt(k) * sqrt(1 - k/N) (finite population)
            theory = math.sqrt(2 / math.pi) * sd / math.sqrt(k) * math.sqrt(1 - k / N) / exact.mean * 100
            print(f"{k:>6}  {averages[k]:>11.3f}%  {max(errors):>11.3f}%  {theory:>17.3f}%")
            self.assertLess(averages[k], 2.5 * theory, f"k={k}: error far above what sampling theory predicts")
        self.assertTrue(averages[100] > averages[1000] > averages[10000], "error should shrink as k grows")

    def test_inclusion_probability_is_uniform(self):
        # Every item of a 1000-item stream must end up in the sample with probability k/n = 0.1.
        n, k, trials = 1000, 100, 2000
        hits = [0] * n
        for t in range(trials):
            r = ReservoirSampler(k, seed=t)
            for i in range(n):
                r.add(i)
            for i in r.sample:
                hits[i] += 1
        expected, sigma = trials * k / n, math.sqrt(trials * 0.1 * 0.9)
        print(f"\ninclusion counts per item: expected {expected:.0f}, min {min(hits)}, max {max(hits)} (sigma {sigma:.1f})")
        self.assertLess(max(abs(h - expected) for h in hits), 5 * sigma)
        # early and late items must be equally likely (a common bug favours one end)
        self.assertLess(abs(sum(hits[:100]) - sum(hits[-100:])) / (100 * expected), 0.05)

    def test_basics(self):
        r = ReservoirSampler(5, seed=1)
        self.assertIsNone(r.mean())
        for i in range(3):
            r.add(i)
        self.assertEqual((len(r), r.n_seen, sorted(r.sample)), (3, 3, [0, 1, 2]))   # fewer than k: keeps all
        for i in range(3, 1000):
            r.add(i)
        self.assertEqual((len(r), r.n_seen), (5, 1000))
        self.assertTrue(set(r.sample) <= set(range(1000)))
        self.assertEqual(r.mean(key=lambda x: 2 * x), 2 * r.mean())

    def test_fixed_seed_is_repeatable(self):
        def run(seed):
            r = ReservoirSampler(50, seed=seed)
            for i in range(5000):
                r.add(i)
            return r.sample
        self.assertEqual(run(7), run(7))
        self.assertNotEqual(run(7), run(8))

    def test_running_mean_is_exact(self):
        rng = random.Random(5)
        values = [rng.uniform(-1e6, 1e6) + 0.1 for _ in range(50_000)]
        m = RunningMean()
        self.assertIsNone(m.mean)
        for v in values:
            m.add(v)
        self.assertEqual(m.count, len(values))
        self.assertAlmostEqual(m.mean, statistics.fmean(values), places=9)

    def test_percent_error(self):
        self.assertAlmostEqual(percent_error(9, 10), 10.0)
        self.assertIsNone(percent_error(1, 0))
        self.assertIsNone(percent_error(None, 5))


if __name__ == "__main__":
    unittest.main(verbosity=2)
