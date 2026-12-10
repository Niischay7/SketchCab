"""Bloom filter with double hashing (mmh3), sizing from n and p, and save/load.

    bf = BloomFilter(n_expected=200_000, fp_rate=0.01)
    seen = bf.check_and_add(event_id)   # True = "probably seen before" (false positives possible),
                                        # False = definitely new (no false negatives)
    bf.save("checkpoints/bloom.bin");  bf = BloomFilter.load("checkpoints/bloom.bin")
"""
import json
import math
import os
import struct

import mmh3

MAGIC = b"BLM1"


class BloomFilter:
    def __init__(self, n_expected, fp_rate, seed=0):
        if n_expected < 1 or not 0 < fp_rate < 1:
            raise ValueError("need n_expected >= 1 and 0 < fp_rate < 1")
        self.n_expected, self.fp_rate, self.seed = n_expected, fp_rate, seed
        # Optimal sizing for n items and false-positive rate p:
        #   m = -n * ln(p) / (ln 2)^2          number of bits
        #   k = (m / n) * ln 2                 number of hash functions (rounded, at least 1)
        self.m = math.ceil(-n_expected * math.log(fp_rate) / math.log(2) ** 2)
        self.k = max(1, round(self.m / n_expected * math.log(2)))
        self.bits = bytearray((self.m + 7) // 8)
        self.n_inserted = 0
        self.extra = {}   # caller metadata stored by save() and restored by load() (e.g. a batch id)

    # Double hashing (Kirsch-Mitzenmacher): two 64-bit murmur3 hashes h1, h2 give all k indexes,
    #   index_i = (h1 + i * h2) mod m,   i = 0 .. k-1
    # which keeps the same asymptotic FP rate as k independent hashes. h2 is made odd so it is not 0.
    def _indexes(self, item):
        data = item.encode("utf-8") if isinstance(item, str) else bytes(item)
        h1, h2 = mmh3.hash64(data, self.seed, True, False)  # (key, seed, x64arch, signed)
        h2 |= 1
        return [(h1 + i * h2) % self.m for i in range(self.k)]

    def add(self, item):
        for idx in self._indexes(item):
            self.bits[idx >> 3] |= 1 << (idx & 7)
        self.n_inserted += 1

    def contains(self, item):
        return all(self.bits[idx >> 3] & (1 << (idx & 7)) for idx in self._indexes(item))

    __contains__ = contains

    def check_and_add(self, item):
        """Return whether the item was (probably) present before, then make sure it is present.

        n_inserted only grows when the item was not already present, so duplicates (and the rare
        false positive, which looks like a duplicate) are not counted as inserted.
        """
        idxs = self._indexes(item)
        present = all(self.bits[i >> 3] & (1 << (i & 7)) for i in idxs)
        if not present:
            for i in idxs:
                self.bits[i >> 3] |= 1 << (i & 7)
            self.n_inserted += 1
        return present

    def stats(self):
        n = self.n_inserted
        bits_set = int.from_bytes(self.bits, "little").bit_count()
        return {
            "n_inserted": n,
            "m": self.m,
            "k": self.k,
            "memory_bytes": len(self.bits),
            # Expected FP rate after n insertions:  (1 - e^(-k n / m))^k
            "theoretical_fp_rate": (1 - math.exp(-self.k * n / self.m)) ** self.k,
            "target_fp_rate": self.fp_rate,
            "n_expected": self.n_expected,
            "fill_ratio": bits_set / self.m,
        }

    def save(self, path, extra=None):
        """Write header + bit array atomically (temp file, then rename). `extra` is a JSON-able dict."""
        header = json.dumps({"n_expected": self.n_expected, "fp_rate": self.fp_rate, "seed": self.seed,
                             "m": self.m, "k": self.k, "n_inserted": self.n_inserted,
                             "extra": self.extra if extra is None else extra}).encode()
        tmp = f"{path}.tmp"
        with open(tmp, "wb") as f:
            f.write(MAGIC + struct.pack("<I", len(header)) + header + bytes(self.bits))
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)

    @classmethod
    def load(cls, path):
        with open(path, "rb") as f:
            blob = f.read()
        if blob[:4] != MAGIC:
            raise ValueError(f"{path}: not a Bloom filter file")
        (hlen,) = struct.unpack("<I", blob[4:8])
        h = json.loads(blob[8:8 + hlen])
        bf = cls(h["n_expected"], h["fp_rate"], h["seed"])
        bits = blob[8 + hlen:]
        if (bf.m, bf.k) != (h["m"], h["k"]) or len(bits) != len(bf.bits):
            raise ValueError(f"{path}: size does not match its header (corrupt or written by another version)")
        bf.bits[:] = bits
        bf.n_inserted = h["n_inserted"]
        bf.extra = h.get("extra", {})
        return bf
