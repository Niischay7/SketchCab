"""HyperLogLog distinct counter (Flajolet, Fyhrie, Gandouet, Meunier 2007) with a 64-bit hash.

    h = HyperLogLog(p=12)          # m = 2**12 = 4096 registers, 4096 bytes
    h.add("161-236")               # str / bytes / anything str() can turn into text
    h.estimate()                   # approximate number of distinct items added
    h.memory_bytes()               # size of the sketch

How it works
  hash = 64-bit murmur3 of the item
  register index  = the top p bits of the hash                       (0 .. m-1)
  rank            = 1 + number of leading zero bits in the other 64-p bits  (1 .. 64-p+1)
  registers[index] keeps the largest rank seen. A register that has seen about n/m items holds about log2(n/m),
  so 2^register estimates the count in its share of the stream.

Estimate
  raw  E = alpha_m * m^2 / sum(2^-register)                          harmonic mean of the registers
  alpha_m = 0.673 (m=16), 0.697 (m=32), 0.709 (m=64), 0.7213 / (1 + 1.079/m) (m >= 128)
  small-range correction: if E <= 2.5 m and some register is still 0 (V of them), use linear counting
  E = m * ln(m / V), which is much more accurate while many registers are empty.
  No large-range correction: that is only needed with 32-bit hashes (it fixes collisions near 2^32).
Relative standard error is about 1.04 / sqrt(m).
"""
import math

import mmh3
import numpy as np


class HyperLogLog:
    def __init__(self, p=12, seed=0):
        if not 4 <= p <= 18:
            raise ValueError("p must be between 4 and 18")
        self.p, self.m, self.seed = p, 1 << p, seed
        self.registers = np.zeros(self.m, dtype=np.uint8)
        if self.m == 16:
            self.alpha = 0.673
        elif self.m == 32:
            self.alpha = 0.697
        elif self.m == 64:
            self.alpha = 0.709
        else:
            self.alpha = 0.7213 / (1 + 1.079 / self.m)

    @property
    def std_error(self):
        """Expected relative standard error of the estimate (1.04 / sqrt(m))."""
        return 1.04 / math.sqrt(self.m)

    def add(self, item):
        data = bytes(item) if isinstance(item, (bytes, bytearray)) else str(item).encode("utf-8")
        h, _ = mmh3.hash64(data, self.seed, True, False)       # first 64-bit half, unsigned
        rest_bits = 64 - self.p
        index = h >> rest_bits                                  # top p bits
        rest = h & ((1 << rest_bits) - 1)                       # remaining bits
        rank = rest_bits - rest.bit_length() + 1                # leading zeros + 1 (rest == 0 gives rest_bits + 1)
        if rank > self.registers[index]:
            self.registers[index] = rank

    def update(self, items):
        for item in items:
            self.add(item)

    def estimate(self):
        raw = self.alpha * self.m * self.m / float(np.sum(np.power(2.0, -self.registers.astype(np.float64))))
        zeros = int(np.count_nonzero(self.registers == 0))
        if raw <= 2.5 * self.m and zeros > 0:                   # small range: linear counting
            return self.m * math.log(self.m / zeros)
        return raw

    def uses_linear_counting(self):
        """True if estimate() is currently using the small-range correction."""
        raw = self.alpha * self.m * self.m / float(np.sum(np.power(2.0, -self.registers.astype(np.float64))))
        return raw <= 2.5 * self.m and bool(np.any(self.registers == 0))

    def memory_bytes(self):
        """Size of the register array in bytes (one byte per register)."""
        return int(self.registers.nbytes)

    def merge(self, other):
        """Fold another sketch (same p and seed) into this one: the result counts the union of both streams."""
        if (other.p, other.seed) != (self.p, self.seed):
            raise ValueError("can only merge sketches with the same p and seed")
        np.maximum(self.registers, other.registers, out=self.registers)
