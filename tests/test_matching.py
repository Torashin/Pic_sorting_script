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


class LongTapeTests(unittest.TestCase):
    def test_self_repeat_is_still_found_when_a_long_timeline_is_strided(self):
        hashes = noise(9000, 64)
        hashes[7000:7600] = hashes[1000:1600]
        found = detect_self_repeat_segments_from_timeline_hashes(timed(hashes))
        self.assertEqual(found["canonical_segments"], [(1000.0, 1600.0)])
        self.assertEqual(found["repeated_segments"], [(7000.0, 7600.0)])


class PostfitTests(unittest.TestCase):
    def test_smoother_keeps_an_impulse_in_place_when_wider_than_the_signal(self):
        impulse = np.zeros(100)
        impulse[50] = 1.0
        self.assertEqual(int(np.argmax(gaussian_smooth_1d(impulse, 60.0))), 50)

    def test_segments_follow_the_slope_of_their_own_line(self):
        rows = [(float(t), t * 0.1, 0) for t in range(0, 40, 4)]
        found = segments_from_matches(rows, slope=0.1, offset=0.0, step_s=1.0, run_gap_mult=4.21)
        self.assertEqual(found, [(0.0, 37.0)])
