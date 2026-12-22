"""The date scan with stubbed video reading and OCR."""

import unittest
from unittest import mock

import numpy as np

from dedupe.timestamp_scan import scan_video_timestamps
from tests.store_helpers import StoreTestCase

FRAME = np.zeros((576, 768, 3), np.uint8)


def read_frames(path, start_s, duration_s, **_kwargs):
    for i in range(3):
        yield start_s + i, FRAME


class ScanTestCase(StoreTestCase):
    def setUp(self):
        super().setUp()
        self.videos = [self.make_video("tape_a.mkv"), self.make_video("tape_b.mkv")]
        self.store = self.open_store()
        self.ocr_text = ""
        self.stub("dedupe.timestamp_state.ffprobe_duration_seconds", return_value=30.0)
        self.stub("dedupe.timestamp_pipeline.stream_bgr_frames_ffmpeg", side_effect=read_frames)
        self.stub("dedupe.timestamps.winrt_ocr_text", side_effect=lambda _p: self.ocr_text)

    def stub(self, target, **kwargs):
        patcher = mock.patch(target, **kwargs)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def scan(self):
        return scan_video_timestamps([str(self.root)], export_report=False, timestamp_workers=1)

    def is_cached(self, video):
        return self.store.inspect_timestamp_cache(video)["cache_hit"]


class FailedScanTests(ScanTestCase):
    def test_results_are_cached_when_reading_works(self):
        self.ocr_text = "12 MAY 1994"
        self.assertEqual(self.scan()["status"].tolist(), ["ok", "ok"])
        self.assertTrue(all(map(self.is_cached, self.videos)))

    def test_failed_ocr_is_not_cached(self):
        self.stub("dedupe.timestamps.winrt_ocr_text", side_effect=RuntimeError("no engine"))
        self.assertEqual(self.scan()["status"].tolist(), ["scan_failed", "scan_failed"])
        self.assertFalse(any(map(self.is_cached, self.videos)))

    def test_failed_read_skips_only_that_video(self):
        def read(path, *args, **kwargs):
            if path.endswith("tape_a.mkv"):
                raise RuntimeError("FFmpeg exited with code 1")
            yield from read_frames(path, *args, **kwargs)

        self.stub("dedupe.timestamp_pipeline.stream_bgr_frames_ffmpeg", side_effect=read)
        self.assertEqual(self.scan()["status"].tolist(), ["scan_failed", "no_ocr_text"])
        self.assertEqual([self.is_cached(v) for v in self.videos], [False, True])

    def test_unknown_duration_is_not_cached(self):
        self.stub("dedupe.timestamp_state.ffprobe_duration_seconds", side_effect=RuntimeError)
        self.assertEqual(self.scan()["status"].tolist(), ["duration_unknown"] * 2)
        self.assertFalse(any(map(self.is_cached, self.videos)))


class InterruptedScanTests(ScanTestCase):
    def interrupt_when(self, video_name, call):
        calls = []

        def read(path, *args, **kwargs):
            if path.endswith(video_name):
                calls.append(path)
                if len(calls) == call:
                    raise KeyboardInterrupt
            yield from read_frames(path, *args, **kwargs)

        self.stub("dedupe.timestamp_pipeline.stream_bgr_frames_ffmpeg", side_effect=read)
        with self.assertRaises(KeyboardInterrupt):
            self.scan()

    def test_finished_files_are_kept_and_unfinished_ones_are_not(self):
        self.interrupt_when("tape_b.mkv", 1)
        self.assertEqual([self.is_cached(v) for v in self.videos], [True, False])

    def test_a_file_waiting_for_its_dense_pass_is_not_cached(self):
        self.ocr_text = "12 MAY 1994"
        self.interrupt_when("tape_a.mkv", 2)  # the second read of a file is its dense pass
        self.assertEqual([self.is_cached(v) for v in self.videos], [False, False])


if __name__ == "__main__":
    unittest.main()
