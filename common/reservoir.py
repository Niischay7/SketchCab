"""Reservoir sampling (Algorithm R) and an exact running mean.

    r = ReservoirSampler(k=1000, seed=42)       # seed=None for a different sample each run
    for event in stream:
        r.add(event)
    r.mean(key=lambda e: e["fare_amount"])       # estimate of the stream's mean fare

    exact = RunningMean()
    exact.add(fare);  exact.mean                 # the exact baseline to compare with
    percent_error(r.mean(...), exact.mean)
"""
import random


class ReservoirSampler:
    """Uniform random sample of k items from a stream of unknown length (Vitter's Algorithm R).

    Keep the first k items. For item number n > k (1-based), draw j uniformly from 0..n-1 and,
    if j < k, replace slot j. After n items every item has been kept with probability k / n.
    """

    def __init__(self, k, seed=None):
        if k < 1:
            raise ValueError("k must be at least 1")
        self.k = k
        self.n_seen = 0
        self._items = []
        self._rng = random.Random(seed)

    def add(self, item):
        self.n_seen += 1
        if len(self._items) < self.k:
            self._items.append(item)
        else:
            j = self._rng.randrange(self.n_seen)
            if j < self.k:
                self._items[j] = item

    @property
    def sample(self):
        """A copy of the current sample (size min(k, n_seen))."""
        return list(self._items)

    def __len__(self):
        return len(self._items)

    def mean(self, key=None):
        """Mean of the sample (of key(item) if given); None while the sample is empty."""
        if not self._items:
            return None
        values = self._items if key is None else [key(x) for x in self._items]
        return sum(values) / len(values)


class RunningMean:
    """Exact running mean. Uses Neumaier compensated summation, so rounding error does not build up."""

    def __init__(self):
        self.count = 0
        self._sum = 0.0
        self._comp = 0.0

    def add(self, x):
        self.count += 1
        t = self._sum + x
        if abs(self._sum) >= abs(x):
            self._comp += (self._sum - t) + x
        else:
            self._comp += (x - t) + self._sum
        self._sum = t

    @property
    def total(self):
        return self._sum + self._comp

    @property
    def mean(self):
        """None while nothing has been added."""
        return self.total / self.count if self.count else None


def percent_error(estimate, exact):
    """|estimate - exact| / |exact| * 100; None if exact is 0 or either value is missing."""
    if estimate is None or exact is None or exact == 0:
        return None
    return abs(estimate - exact) / abs(exact) * 100
