"""Event sampling vs entity sampling for a non-linear statistic: the "diverse fraction" of a window.

A pickup zone is *diverse* if it has at least `min_dropoffs` (10) distinct drop-off zones in the window.
    diverse fraction = diverse zones / active zones        (active = at least one event in the window)

    exact = ExactWindow();  ev = EventSampler(q=0.1, seed=1);  en = EntitySampler(q=0.1, seed=1)
    for zone, dropoff in window_events:
        exact.add(zone, dropoff); ev.add(zone, dropoff); en.add(zone, dropoff)
    exact.result(), ev.result(), en.result()        # (fraction, n_diverse, n_active); fraction is None if no zone

How the two samplers differ
  EventSampler  keeps each event independently with probability q. A zone's distinct-drop-off count is
                computed from a thinned set of its trips, so it is under-counted: a zone that is diverse in
                full often looks non-diverse, and zones whose few trips were all dropped vanish from the
                active-zone count. The estimate is biased, and the bias depends on q.
  EntitySampler keeps a pickup zone if its hash bucket (0..999) is below round(q * 1000), and then keeps ALL
                of that zone's events. Each kept zone is classified exactly, so the estimate is the exact
                diverse fraction of a random subset of zones: no classification bias, only sampling noise
                that shrinks with the number of zones kept.

Choosing q so both use about the same storage budget B (stored events per window). Only information from
the previous window is used, which a streaming job really has:
  event sampling   q = B / (events in the previous window)         -> expected stored events = q * N = B
  entity sampling  zones differ a lot in size, so q = B / N only matches on average and which zones the hash
                   picks changes the storage a lot. Instead choose the hash threshold so the zones below it
                   held about B events in the previous window (entity_q_for_budget). q is a multiple of 1/1000.
"""
import random

import mmh3

BUCKETS = 1000


def diverse_fraction(zone_dropoffs, min_dropoffs=10):
    """zone_dropoffs: {pickup_zone: set of drop-off zones}. Returns (fraction or None, n_diverse, n_active)."""
    n_active = len(zone_dropoffs)
    n_diverse = sum(1 for d in zone_dropoffs.values() if len(d) >= min_dropoffs)
    return (n_diverse / n_active if n_active else None), n_diverse, n_active


def zone_bucket(zone, seed=0):
    """Deterministic hash bucket 0..999 of a zone. A different seed gives a different random subset of zones."""
    return mmh3.hash(str(zone), seed, False) % BUCKETS


def event_q_for_budget(budget, expected_events):
    """Event sampling: keep probability so that about `budget` events are stored."""
    return min(1.0, budget / expected_events) if expected_events > 0 else 1.0


def entity_q_for_budget(zone_counts, budget, seed=0):
    """Entity sampling: q (a multiple of 1/1000) so the zones with bucket < q*1000 hold about `budget` events.

    zone_counts: {zone: events} from the previous window. Zones are taken in hash-bucket order until the
    stored total is as close to the budget as it can get.
    """
    per_bucket = {}
    for zone, count in zone_counts.items():
        b = zone_bucket(zone, seed)
        per_bucket[b] = per_bucket.get(b, 0) + count
    best_t, best_gap, total = 0, abs(budget), 0
    for b in sorted(per_bucket):
        total += per_bucket[b]
        if abs(total - budget) < best_gap:
            best_t, best_gap = b + 1, abs(total - budget)
    if best_t == 0 and per_bucket:                       # budget smaller than any zone: keep at least one
        best_t = min(per_bucket) + 1
    return best_t / BUCKETS


class ExactWindow:
    """Keeps everything: the exact answer, and the base class of the samplers."""

    def __init__(self, min_dropoffs=10):
        self.min_dropoffs = min_dropoffs
        self.zone_dropoffs = {}
        self.stored_events = 0

    def _store(self, zone, dropoff):
        self.zone_dropoffs.setdefault(zone, set()).add(dropoff)
        self.stored_events += 1

    def add(self, zone, dropoff):
        self._store(zone, dropoff)

    def result(self):
        return diverse_fraction(self.zone_dropoffs, self.min_dropoffs)


class EventSampler(ExactWindow):
    """Keep each event with probability q; compute the fraction from the kept events only."""

    def __init__(self, q, seed=None, min_dropoffs=10):
        super().__init__(min_dropoffs)
        self.q = q
        self._rng = random.Random(seed)

    def add(self, zone, dropoff):
        if self._rng.random() < self.q:
            self._store(zone, dropoff)


class EntitySampler(ExactWindow):
    """Keep a zone if zone_bucket(zone) < round(q * 1000), and then keep all of its events."""

    def __init__(self, q, seed=0, min_dropoffs=10):
        super().__init__(min_dropoffs)
        self.q, self.seed = q, seed
        self._threshold = round(q * BUCKETS)
        self._keep = {}                                  # zone -> bool, so each zone is hashed once

    def keeps(self, zone):
        keep = self._keep.get(zone)
        if keep is None:
            keep = self._keep[zone] = zone_bucket(zone, self.seed) < self._threshold
        return keep

    def add(self, zone, dropoff):
        if self.keeps(zone):
            self._store(zone, dropoff)
