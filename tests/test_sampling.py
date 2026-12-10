#!/usr/bin/env python3
"""Event vs entity sampling of the diverse fraction, on real taxi data. Run:  python3 tests/test_sampling.py

Dataset: $TAXI_DATA, else config.yaml data_path if that file exists, else ~/Downloads/yellow_tripdata_2026-01.parquet.
Without a dataset the real-data test is skipped (the unit tests still run).
"""
import os
import statistics
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import numpy as np  # noqa: E402

from common.config import load_config  # noqa: E402
from common.data import load_trips  # noqa: E402
from common.sampling import (EntitySampler, EventSampler, ExactWindow, diverse_fraction,  # noqa: E402
                             entity_q_for_budget, event_q_for_budget, zone_bucket)

# Hour-long windows spread over the month (weekdays, a Saturday, a Sunday; morning to night): (day, hour).
WINDOWS = [(6, 8), (7, 12), (8, 18), (10, 14), (11, 3), (14, 9), (21, 17), (24, 21)]
BUDGET_FRACTIONS = (0.05, 0.10, 0.25)   # stored events per window as a share of the previous window's events
DETAIL_BUDGET = 0.10
TRIALS = 100


def find_dataset():
    candidates = [os.environ.get("TAXI_DATA")]
    try:
        candidates.append(str(ROOT / load_config(argv=[]).data_path))
    except Exception:
        pass
    candidates.append(str(Path.home() / "Downloads" / "yellow_tripdata_2026-01.parquet"))
    return next((c for c in candidates if c and Path(c).is_file()), None)


class UnitTests(unittest.TestCase):
    def test_exact_fraction(self):
        zd = {1: set(range(10)), 2: set(range(9)), 3: set(range(50)), 4: {1}}   # 10 and 50 distinct are diverse
        self.assertEqual(diverse_fraction(zd), (0.5, 2, 4))
        self.assertEqual(diverse_fraction({}), (None, 0, 0))

    def test_q_one_equals_exact(self):
        events = [(z, d) for z in range(1, 30) for d in range(1, 1 + z)]
        exact, ev, en = ExactWindow(), EventSampler(1.0, seed=1), EntitySampler(1.0)
        for z, d in events:
            exact.add(z, d), ev.add(z, d), en.add(z, d)
        self.assertEqual(ev.result(), exact.result())
        self.assertEqual(en.result(), exact.result())

    def test_entity_keeps_all_events_of_kept_zones_and_none_of_the_rest(self):
        events = [(z, d) for z in range(1, 200) for d in range(1 + z % 17)]
        en = EntitySampler(0.3, seed=5)
        for z, d in events:
            en.add(z, d)
        kept = {z for z in range(1, 200) if zone_bucket(z, 5) < 300}
        self.assertEqual(set(en.zone_dropoffs), kept)
        self.assertEqual(en.stored_events, sum(1 for z, _ in events if z in kept))
        self.assertTrue(30 < len(kept) < 90)           # about 30% of 199 zones
        self.assertEqual(zone_bucket(7, 5), zone_bucket(7, 5))     # deterministic

    def test_budget_choice(self):
        self.assertEqual(event_q_for_budget(500, 5000), 0.1)
        self.assertEqual(event_q_for_budget(500, 100), 1.0)
        counts = {z: 10 * z for z in range(1, 100)}                 # zone sizes 10 .. 990
        q = entity_q_for_budget(counts, budget=3000, seed=0)
        stored = sum(c for z, c in counts.items() if zone_bucket(z, 0) < round(q * 1000))
        self.assertLess(abs(stored - 3000), 1000)                   # within one big zone of the budget
        self.assertEqual(entity_q_for_budget({}, 100), 0.0)


@unittest.skipUnless(find_dataset(), "no taxi dataset found (set TAXI_DATA)")
class RealDataTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.path = find_dataset()
        print(f"\nloading {cls.path} ...", flush=True)
        trips = load_trips(cls.path)
        cls.t = trips["pickup_datetime"].values
        cls.pu = trips["PULocationID"].to_numpy()
        cls.do = trips["DOLocationID"].to_numpy()
        print(f"{len(trips)} trips, {trips['PULocationID'].nunique()} pickup zones, "
              f"{trips['pickup_datetime'].min()} .. {trips['pickup_datetime'].max()}")

    def window(self, day, hour):
        start = np.datetime64(f"2026-01-{day:02d}T{hour:02d}:00:00")
        lo, hi = np.searchsorted(self.t, [start, start + np.timedelta64(60, "m")])
        return list(zip(self.pu[lo:hi].tolist(), self.do[lo:hi].tolist()))

    def test_bias_and_spread_vs_exact(self):
        rows = {b: [] for b in BUDGET_FRACTIONS}      # budget -> per-window result dicts
        for day, hour in WINDOWS:
            prev_h = (hour - 1) % 24
            prev = self.window(day if hour else day - 1, prev_h)       # previous hour: calibration only
            events = self.window(day, hour)
            self.assertGreater(len(events), 500, f"window {day} {hour}:00 is nearly empty")
            exact = ExactWindow()
            for z, d in events:
                exact.add(z, d)
            exact_frac, n_div, n_act = exact.result()
            prev_counts = {}
            for z, _ in prev:
                prev_counts[z] = prev_counts.get(z, 0) + 1
            for b in BUDGET_FRACTIONS:
                budget = b * len(prev)
                q_event = event_q_for_budget(budget, len(prev))
                ev_est, en_est, ev_n, en_n, en_q = [], [], [], [], []
                for trial in range(TRIALS):
                    ev = EventSampler(q_event, seed=trial)
                    q_en = entity_q_for_budget(prev_counts, budget, seed=trial)   # threshold depends on the hash seed
                    en = EntitySampler(q_en, seed=trial)
                    for z, d in events:
                        ev.add(z, d)
                        en.add(z, d)
                    for sampler, est, n in ((ev, ev_est, ev_n), (en, en_est, en_n)):
                        frac = sampler.result()[0]
                        est.append(0.0 if frac is None else frac)       # nothing sampled -> estimate 0
                        n.append(sampler.stored_events)
                    en_q.append(q_en)
                rows[b].append({"window": f"Jan {day:02d} {hour:02d}:00", "n": len(events), "active": n_act,
                                "exact": exact_frac, "q_event": q_event, "q_entity": statistics.mean(en_q),
                                "ev": ev_est, "en": en_est, "ev_n": statistics.mean(ev_n), "en_n": statistics.mean(en_n)})
                for key in ("ev", "en"):
                    for x in rows[b][-1][key]:
                        self.assertTrue(0.0 <= x <= 1.0)

        def stats(r, key):
            est = r[key]
            return (statistics.mean(est) - r["exact"]) * 100, statistics.pstdev(est) * 100

        b = DETAIL_BUDGET
        print(f"\n=== per window, budget {b:.0%} of the previous window's events, {TRIALS} random trials each ===")
        print("bias = mean estimate - exact, spread = std of the estimate; both in percentage points")
        print(f"{'window':<14}{'events':>7}{'zones':>6}{'exact':>7} | {'q':>6}{'stored':>7}{'bias':>7}{'spread':>7} | "
              f"{'q':>6}{'stored':>7}{'bias':>7}{'spread':>7}")
        print(f"{'':<34} | {'EVENT sampling':^27} | {'ENTITY sampling':^27}")
        for r in rows[b]:
            eb, es = stats(r, "ev")
            nb, ns = stats(r, "en")
            print(f"{r['window']:<14}{r['n']:>7}{r['active']:>6}{r['exact'] * 100:>6.1f}% | {r['q_event']:>6.3f}{r['ev_n']:>7.0f}"
                  f"{eb:>+7.1f}{es:>7.1f} | {r['q_entity']:>6.3f}{r['en_n']:>7.0f}{nb:>+7.1f}{ns:>7.1f}")

        print(f"\n=== summary over {len(WINDOWS)} windows (percentage points) ===")
        print(f"{'budget':>7} | {'EVENT: stored':>13}{'mean bias':>10}{'mean spread':>12}{'RMSE':>7} | "
              f"{'ENTITY: stored':>14}{'mean bias':>10}{'mean spread':>12}{'RMSE':>7}")
        for bf in BUDGET_FRACTIONS:
            out = []
            for key, nkey in (("ev", "ev_n"), ("en", "en_n")):
                biases = [stats(r, key)[0] for r in rows[bf]]
                spreads = [stats(r, key)[1] for r in rows[bf]]
                rmse = (statistics.mean([(statistics.mean(r[key]) - r["exact"]) ** 2 + statistics.pvariance(r[key])
                                         for r in rows[bf]]) ** 0.5) * 100
                out.append((statistics.mean(r[nkey] for r in rows[bf]), statistics.mean(biases), statistics.mean(spreads), rmse))
            (en1, eb, es, er), (en2, nb, ns, nr) = out
            print(f"{bf:>7.0%} | {en1:>13.0f}{eb:>+10.1f}{es:>12.1f}{er:>7.1f} | {en2:>14.0f}{nb:>+10.1f}{ns:>12.1f}{nr:>7.1f}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
