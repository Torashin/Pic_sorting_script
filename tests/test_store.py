"""The cache on disk keeps working across code changes."""

import json
import unittest
from pathlib import Path
from unittest import mock

from tests.store_helpers import StoreTestCase

FIXTURE = Path(__file__).parent / "data" / "cache_v1.json"
NEVER = AssertionError("recomputed a cached block")


class ExistingCacheTests(StoreTestCase):
    """data/cache_v1.json was written by the store before blocks recorded file sizes."""

    def setUp(self):
        super().setUp()
        self.video = self.make_video()
        block = json.loads(FIXTURE.read_text())["tape_a.mkv"]
        self.cache.write_text(json.dumps({self.video: block}, indent=2))
        for target in (
            "dedupe.store_visual.sample_hashes_with_times",
            "dedupe.store_visual.sample_anchor_hashes",
            "dedupe.store_visual.sample_timeline_hashes",
            "dedupe.store_visual.estimate_trim_bounds",
            "dedupe.store_analysis.compute_audio_fingerprints",
            "dedupe.store_analysis.confirm_internal_dead_regions_with_streaming",
            "dedupe.store_analysis.detect_self_repeat_segments_from_timeline_hashes",
        ):
            patcher = mock.patch(target, side_effect=NEVER)
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_every_block_type_still_hits(self):
        store = self.open_store()
        video = self.video
        for inspect in (
            store.inspect_anchor_cache,
            store.inspect_timeline_cache,
            store.inspect_audio_fingerprint_cache,
            store.inspect_internal_dead_cache,
            store.inspect_a_self_repeat_cache,
            store.inspect_timestamp_cache,
        ):
            with self.subTest(inspect.__name__):
                self.assertIsNone(inspect(video)["cache_miss_reason"])

        self.assertEqual(store.get(video)[0], "f" * 16)
        anchors, trim = store.get_anchors(video)
        self.assertEqual((anchors["start"], trim), ([(1.0, b"\x01" * 8)], (1.0, 2.0)))
        self.assertEqual(len(store.get_timeline(video)[0]), 6)
        self.assertEqual(store.get_audio_fingerprint(video)["data"], [(0.0, 5), (1.0, 6), (30.0, 7)])
        self.assertEqual(store.get_confirmed_internal_dead_regions(video), ([(2.0, 29.0)], True))
        self.assertTrue(store.get_a_self_repeat_analysis(video)[1])
        self.assertEqual(store.get_cached_trim_bounds(video), ((1.0, 2.0), None, "timeline"))
        self.assertEqual(store.get_timestamp_scan(video)["data"]["duration_s"], 60.0)


if __name__ == "__main__":
    unittest.main()
