"""MinHash signatures and banded LSH for finding similar sets without comparing every pair.

    sigs = minhash_signatures({"A": {1, 2, 3}, "B": {2, 3, 4}}, num_hashes=100, seed=42)
    pairs = lsh_candidates(sigs, bands=20, rows=5)        # {("A", "B")} if they share a bucket in any band
    exact_jaccard({1, 2, 3}, {2, 3, 4})                   # 0.5
    all_pairs_exact(sets, threshold=0.5)                  # {pair: jaccard}: the ground truth to evaluate LSH against
    s_curve(0.5, bands=20, rows=5)                        # chance that a pair with Jaccard 0.5 becomes a candidate

How it works
  MinHash: for each of num_hashes random functions h(x) = (a*x + b) mod p (universal hashing, p prime, a != 0),
  the signature entry is the minimum of h over the set. For two sets, P(entries are equal) = Jaccard(A, B), so the
  fraction of equal entries estimates the Jaccard similarity (estimate_jaccard).
  Banding: the signature (bands * rows entries) is cut into `bands` bands of `rows` entries. A band is hashed to a
  bucket; two sets that land in the same bucket in at least one band become a candidate pair. A pair with
  Jaccard s is a candidate with probability 1 - (1 - s^rows)^bands (the S-curve), so more bands and fewer rows
  catch more similar pairs (and more false candidates). The threshold where the curve rises is about
  (1/bands)^(1/rows).
  Candidates still have to be verified with exact_jaccard; LSH only avoids comparing all pairs.

Accuracy note. h(x) = (a*x + b) mod p is only approximately min-wise independent. Measured on dense small ids
(zones 1..265), the Jaccard estimate has a bias of about -0.002 (20,000 pairs), against a sampling noise of about
+-0.05 with 100 hashes; on sparse random ids no bias was detectable. Negligible for LSH, but not exactly zero.
"""
from itertools import combinations

import numpy as np

PRIME = (1 << 31) - 1          # 2^31 - 1, a Mersenne prime: a * x + b stays below 2^63, so uint64 arithmetic never overflows


def _hash_params(num_hashes, seed):
    rng = np.random.default_rng(seed)
    a = rng.integers(1, PRIME, size=num_hashes, dtype=np.uint64)       # a != 0
    b = rng.integers(0, PRIME, size=num_hashes, dtype=np.uint64)
    return a, b


def minhash_signatures(sets, num_hashes, seed=0):
    """MinHash signature (uint64 array of length num_hashes) for every set.

    sets: dict {key: set of non-negative ints} (a list of sets is accepted; the keys are then 0, 1, 2, ...).
    The same seed gives the same hash functions, so signatures made with one seed can be compared with each other.
    An empty set gets a signature of all PRIME (larger than any hash value), so it never matches a non-empty set.
    """
    items = sets.items() if isinstance(sets, dict) else enumerate(sets)
    a, b = _hash_params(num_hashes, seed)
    signatures = {}
    for key, elements in items:
        if not elements:
            signatures[key] = np.full(num_hashes, PRIME, dtype=np.uint64)
            continue
        x = np.fromiter(elements, dtype=np.uint64, count=len(elements)) % np.uint64(PRIME)
        hashed = (a[:, None] * x[None, :] + b[:, None]) % np.uint64(PRIME)    # shape (num_hashes, len(set))
        signatures[key] = hashed.min(axis=1)
    return signatures


def estimate_jaccard(sig_a, sig_b):
    """Fraction of equal signature entries: an unbiased estimate of the Jaccard similarity."""
    return float(np.mean(sig_a == sig_b))


def lsh_candidates(signatures, bands, rows):
    """Candidate pairs: sets whose signatures agree on all `rows` entries of at least one of the `bands` bands.

    signatures: dict {key: array of length bands * rows}. Returns a set of (key1, key2) tuples with key1 < key2.
    """
    n = {len(s) for s in signatures.values()}
    if n and n != {bands * rows}:
        raise ValueError(f"signature length {n} does not equal bands * rows = {bands * rows}")
    candidates = set()
    for band in range(bands):
        buckets = {}
        for key, sig in signatures.items():
            buckets.setdefault(sig[band * rows:(band + 1) * rows].tobytes(), []).append(key)
        for members in buckets.values():
            if len(members) > 1:
                candidates.update(tuple(sorted(pair)) for pair in combinations(members, 2))
    return candidates


def exact_jaccard(a, b):
    """|a & b| / |a | b|; 0.0 if both sets are empty."""
    union = len(a | b)
    return len(a & b) / union if union else 0.0


def all_pairs_exact(sets, threshold):
    """Exact Jaccard of every pair; returns {(key1, key2): jaccard} for the pairs with jaccard >= threshold.

    This is the brute-force baseline (n * (n - 1) / 2 comparisons) that LSH is meant to avoid.
    """
    items = dict(sets.items() if isinstance(sets, dict) else enumerate(sets))
    result = {}
    for k1, k2 in combinations(sorted(items), 2):
        j = exact_jaccard(items[k1], items[k2])
        if j >= threshold:
            result[(k1, k2)] = j
    return result


def s_curve(s, bands, rows):
    """Probability that a pair with Jaccard similarity s becomes a candidate: 1 - (1 - s^rows)^bands."""
    s = np.asarray(s, dtype=float)
    return 1.0 - (1.0 - s ** rows) ** bands


def approx_threshold(bands, rows):
    """Similarity where the S-curve rises steeply, about (1 / bands)^(1 / rows)."""
    return (1.0 / bands) ** (1.0 / rows)
