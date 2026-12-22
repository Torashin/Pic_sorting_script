"""Synthetic data shared by the scan and matching tests."""

import random


def noise(count, bits, seed=1):
    rng = random.Random(seed)
    return [rng.getrandbits(bits) for _ in range(count)]


def timed(hashes):
    return [(float(i), h) for i, h in enumerate(hashes)]
