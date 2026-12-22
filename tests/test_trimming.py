"""Silence trimming and the blank-region record."""

import os
import shutil
import subprocess
import unittest
from unittest import mock

import audio_processing
from dedupe import frames
from tests.store_helpers import StoreTestCase


class TrimTests(StoreTestCase):
    def test_a_silent_track_does_not_trim_the_whole_clip(self):
        silent = {"duration_s": 100.0, "head_silences": [(0.0, 100.0)], "tail_silences": [(0.0, 100.0)]}
        with mock.patch("dedupe.frames.detect_head_tail_silence_ffmpeg", return_value=silent):
            self.assertEqual(frames.estimate_trim_bounds("tape_a.mkv"), (0.0, 0.0))

    def test_a_silent_track_on_a_long_tape_does_not_trim_it(self):
        silent = {"duration_s": 2400.0, "head_silences": [(0.0, 90.0)], "tail_silences": [(600.0, 2400.0)]}
        with mock.patch("dedupe.frames.detect_head_tail_silence_ffmpeg", return_value=silent):
            self.assertEqual(frames.estimate_trim_bounds("tape_a.mkv"), (0.0, 0.0))
            silent["head_silences"] = [(0.0, 4.0)]
            self.assertEqual(frames.estimate_trim_bounds("tape_a.mkv"), (4.0, 1800.0))

    @unittest.skipUnless(shutil.which("ffmpeg") and shutil.which("ffprobe"),
                         "Requires FFmpeg and ffprobe on PATH")
    def test_mono_and_stereo_are_measured_at_the_same_level(self):
        # A tone at about -52 dB, above the -55 dB silence threshold.
        for channels in (1, 2):
            with self.subTest(channels=channels):
                path = self.root / f"tone_{channels}.wav"
                subprocess.run(
                    ["ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
                     "-f", "lavfi", "-i", "sine=frequency=1000:sample_rate=8000:duration=5",
                     "-af", "volume=-31dB:precision=double", "-ac", str(channels),
                     "-c:a", "pcm_f32le", str(path)],
                    check=True, capture_output=True, timeout=30)
                found = audio_processing.detect_head_tail_silence_ffmpeg(str(path))
                self.assertEqual(found["head_silences"], [])


class BlankRegionCacheTests(StoreTestCase):
    def setUp(self):
        super().setUp()
        self.video = self.make_video()
        self.store = self.open_store()
        self.audio = {"params": {"hop_s": 1.0}, "data": [[0.0, 5], [30.0, 7]]}

    def regions(self, audio):
        return self.store.get_confirmed_internal_dead_regions(self.video, audio_entry=audio)

    def test_nothing_is_stored_before_there_are_fingerprints(self):
        self.assertEqual(self.regions(None), ([], False))
        self.assertEqual(self.store._data, {})

    def test_a_missing_file_keeps_its_stored_regions(self):
        with mock.patch("dedupe.store_analysis.confirm_internal_dead_regions_with_streaming",
                        return_value=[(10.0, 20.0)]):
            self.regions(self.audio)
        os.remove(self.video)
        self.assertEqual(self.regions(self.audio), ([], False))
        self.assertEqual(self.store._data[self.video]["internal_dead"]["data"], [[10.0, 20.0]])


if __name__ == "__main__":
    unittest.main()
