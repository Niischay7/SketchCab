"""DGIM (Datar-Gionis-Indyk-Motwani): approximate count of 1s in the last k bits of a binary stream.

The merge step (_merge) keeps the structure bounded: at most r buckets of each size, about r * log2(window) buckets in all.

    d = DGIM(window=10_000, r=2)
    for bit in stream:              # bit is 0 or 1; the stream has to be fed one bit at a time, in order
        d.add(bit)
    d.query(5_000)                  # estimated number of 1s among the last 5,000 bits
    d.num_buckets()

Timestamps. Bit number t (t = 1, 2, 3, ...) arrives when self.t == t. A bucket stores the timestamp of its MOST
RECENT 1. The window is the last `window` bits, i.e. timestamps t - window + 1 .. t, so a bucket whose timestamp
is <= t - window has fallen out of the window and must be dropped (_expire).

Bucket list. self.buckets is a deque of Bucket(timestamp, size), ordered OLDEST on the left, NEWEST on the right.
New 1s are appended on the right, expired buckets are popped on the left. Sizes are powers of two and never
decrease from the newest bucket to the oldest.

Query. For the last k bits, add the sizes of all buckets whose timestamp is inside them, but count only HALF of
the oldest of those buckets: it may reach back beyond the last k bits, and half its size is the best guess.
That half bucket is the only source of error. With at most r buckets of each size the error is at most about
1/(2*(r-1)) of the true count (r = 2: up to 50%, r = 3: up to 25%), at the price of about r * log2(window) buckets.
"""
from collections import deque, namedtuple

Bucket = namedtuple("Bucket", ["timestamp", "size"])   # timestamp of the most recent 1 in it; number of 1s it stands for


class DGIM:
    def __init__(self, window, r=2):
        if window < 1:
            raise ValueError("window must be at least 1")
        if r < 2:
            raise ValueError("r must be at least 2")
        self.window = window        # N: how many of the most recent bits are kept
        self.r = r                  # at most r buckets of each size
        self.t = 0                  # number of bits seen so far = timestamp of the newest bit
        self.buckets = deque()      # Bucket objects, oldest on the left

    def add(self, bit):
        """Process the next bit of the stream."""
        if bit not in (0, 1):
            raise ValueError("bit must be 0 or 1")
        self.t += 1
        self._expire()
        if bit == 1:
            self.buckets.append(Bucket(self.t, 1))      # a new 1 is a bucket of size 1, the newest of all
            self._merge()

    def _expire(self):
        """Drop buckets whose most recent 1 is no longer inside the window. Only the oldest can expire."""
        while self.buckets and self.buckets[0].timestamp <= self.t - self.window:
            self.buckets.popleft()

    def _merge(self):
        """Restore the DGIM rules after a new size-1 bucket was appended on the right.

        The rules (the invariant to restore):
          1. Bucket sizes are powers of two: 1, 2, 4, 8, ...
          2. Looking from the newest bucket to the oldest, sizes never decrease (equal sizes sit next to each other).
          3. For every size there are AT MOST self.r buckets.
          4. Timestamps strictly increase from the oldest bucket (left) to the newest (right).

        What to do: whenever some size s has more than r buckets (r + 1 of them):
          - take the TWO OLDEST buckets of size s, i.e. the two with the earliest timestamps;
          - replace them with ONE bucket of size 2 * s;
          - give it the timestamp of the MORE RECENT of the two (the time of the most recent 1 it contains),
            and keep it at the right place in the deque so rules 2 and 4 still hold.
        Cascade upward: the new bucket of size 2 * s can make 2 * s exceed r in turn. Then merge the two oldest
        buckets of size 2 * s, and so on for 4 * s, 8 * s, ... until every size has at most r buckets. After one
        new 1 the cascade can touch at most about log2(window) sizes.

        """
        buckets = list(self.buckets)
        size = 1
        while True:
            same = [i for i, b in enumerate(buckets) if b.size == size]     # contiguous run, oldest first
            if len(same) <= self.r:
                break
            i, j = same[0], same[1]                                         # the two oldest of this size
            buckets[i:j + 1] = [Bucket(buckets[j].timestamp, 2 * size)]     # keep the more recent timestamp
            size *= 2                                                       # the new bucket may overflow the next size
        self.buckets = deque(buckets)

    def query(self, k):
        """Estimated number of 1s among the last k bits (1 <= k <= window)."""
        if not 1 <= k <= self.window:
            raise ValueError(f"k must be between 1 and the window size {self.window}")
        cutoff = self.t - k                  # timestamps > cutoff are among the last k bits
        total, oldest_size = 0, 0
        for b in reversed(self.buckets):     # newest to oldest
            if b.timestamp <= cutoff:
                break
            total += b.size
            oldest_size = b.size             # ends as the size of the oldest bucket inside the last k bits
        return total - oldest_size / 2       # that bucket may stick out of the range: count half of it

    def num_buckets(self):
        return len(self.buckets)

    def check_invariants(self):
        """Return a list of broken DGIM rules (empty = fine). For tests and for debugging _merge."""
        problems, per_size = [], {}
        prev = None
        for b in self.buckets:                                   # oldest -> newest
            if b.size < 1 or b.size & (b.size - 1):
                problems.append(f"size {b.size} is not a power of two")
            per_size[b.size] = per_size.get(b.size, 0) + 1
            if prev is not None:
                if b.timestamp <= prev.timestamp:
                    problems.append(f"timestamps do not increase: {prev.timestamp} then {b.timestamp}")
                if b.size > prev.size:
                    problems.append(f"sizes grow toward the newest end: {prev.size} then {b.size}")
            prev = b
        for size, n in sorted(per_size.items()):
            if n > self.r:
                problems.append(f"{n} buckets of size {size} (at most r = {self.r} allowed)")
        return problems
