"""The duplicate scans: pair order, folder listing, unreadable files and reports."""

import unittest

from find_helpers import noise, timed

from dedupe.pair_eval import iter_pair_results


class PairOrderTests(unittest.TestCase):
    def test_pool_results_come_back_in_pair_order_when_the_first_pair_is_slowest(self):
        long_tape, clip = timed(noise(4000, 64)), timed(noise(20, 64, seed=2))
        entries = [{"seq": seq} for seq in (long_tape, long_tape, clip, clip, clip)]
        params = dict(total_bits=64, hamming_thresh=4, bin_s=1.0, min_votes=5, min_overlap_s=5.0,
                      hop_s=1.0, lsh_chunks=8, brute_limit=10**8)
        pairs = [(2, 3), (0, 1), (3, 4), (2, 4)]
        results = iter_pair_results("audio", pairs, entries, params, workers=2, chunksize=1)
        self.assertEqual([(r[0], r[1]) for r, _seconds in results], sorted(pairs))
