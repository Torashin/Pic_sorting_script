"""Hash matching: candidate lookup, self-repeats, smoothing and segments."""

import random
import unittest

import numpy as np

from dedupe.pair_match import audio_match_offset
from dedupe.self_repeat import detect_self_repeat_segments_from_timeline_hashes
from dedupe.timeline_segments import gaussian_smooth_1d, segments_from_matches


def noise(count, bits, seed=1):
    rng = random.Random(seed)
    return [rng.getrandbits(bits) for _ in range(count)]


def timed(hashes):
    return [(float(i), h) for i, h in enumerate(hashes)]


class CandidateLookupTests(unittest.TestCase):
    def test_exact_clip_near_the_end_of_a_long_recording_matches_like_brute_force(self):
        long_run = noise(7200, 31)
        clip, full = timed(long_run[6500:7100]), timed(long_run)
        settings = dict(total_bits=31, hamming_thresh=5, bin_s=1.0, min_votes=40, min_overlap_s=60.0,
                        hop_s=1.0, lsh_chunks=7, strict_hamming_thresh=3, max_candidates_per_frame=2000)
        looked_up = audio_match_offset(clip, full, brute_limit=0, **settings)
        brute = audio_match_offset(clip, full, brute_limit=10**8, **settings)
        self.assertEqual(looked_up, brute)
        self.assertEqual(looked_up[:2], (True, 6500.0))
        self.assertEqual(looked_up[3], 600.0)
