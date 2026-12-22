"""A read that fails must raise and leave nothing in the cache."""

import shutil
import subprocess
import unittest
from unittest import mock

import audio_processing
import camcorder_timestamp_ocr
from dedupe import frames
from tests.store_helpers import StoreTestCase

HAS_FFMPEG = bool(shutil.which("ffmpeg") and shutil.which("ffprobe"))


def make_clip(path, *, audio=True, seconds=6):
    cmd = ["ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
           "-f", "lavfi", "-i", f"testsrc2=size=160x120:rate=10:duration={seconds}"]
    if audio:
        cmd += ["-f", "lavfi", "-i", f"sine=frequency=1000:sample_rate=8000:duration={seconds}", "-c:a", "aac"]
    subprocess.run(cmd + ["-c:v", "mpeg4", "-g", "5", str(path)], check=True, capture_output=True, timeout=30)


@unittest.skipUnless(HAS_FFMPEG, "Requires FFmpeg and ffprobe on PATH")
class DecoderFailureTests(StoreTestCase):
    def test_broken_file_raises_and_is_not_cached(self):
        broken = self.make_video("broken.mkv", size=4000)
        with self.assertRaises(RuntimeError):
            list(frames.stream_gray_frames_ffmpeg(broken, 0.0, 5.0))
        with self.assertRaises(RuntimeError):
            audio_processing.compute_audio_fingerprints(broken)
        store = self.open_store()
        for get in (store.get_timeline, store.get_anchors, store.get_audio_fingerprint):
            with self.subTest(get.__name__), self.assertRaises(RuntimeError):
                get(broken)
        self.assertEqual(store._data, {})

    def test_missing_ffmpeg_is_not_cached_as_silence(self):
        video = self.make_video()
        store = self.open_store()
        with mock.patch("subprocess.run", side_effect=FileNotFoundError), self.assertRaises(RuntimeError):
            store.get_audio_fingerprint(video)
        self.assertEqual(store._data, {})

    def test_no_audio_stream_is_a_valid_empty_result(self):
        path = self.root / "mute.mkv"
        make_clip(path, audio=False)
        self.assertEqual(audio_processing.compute_audio_fingerprints(str(path)), [])
        self.assertEqual(frames.estimate_trim_bounds(str(path)), (0.0, 0.0))

    def test_broken_audio_keeps_the_picture_and_fails_only_the_fingerprint(self):
        path = self.root / "bad_audio.mkv"
        make_clip(path)
        # An unknown codec name: the audio stream is listed but nothing can decode it.
        path.write_bytes(path.read_bytes().replace(b"A_AAC", b"A_ZZZ"))
        self.assertEqual(frames.estimate_trim_bounds(str(path)), (0.0, 0.0))
        store = self.open_store()
        self.assertTrue(store.get_timeline(str(path))[0])
        self.assertTrue(store.get_anchors(str(path))[0]["start"])
        with self.assertRaises(RuntimeError):
            store.get_audio_fingerprint(str(path))
        self.assertIsNone(store.inspect_timeline_cache(str(path))["cache_miss_reason"])
        self.assertIsNotNone(store.inspect_audio_fingerprint_cache(str(path))["cache_miss_reason"])

    def test_damaged_frames_do_not_make_a_tape_unreadable(self):
        path = self.root / "damaged.mkv"
        make_clip(path, seconds=20)
        data = bytearray(path.read_bytes())
        middle = len(data) // 2
        data[middle:middle + 3000] = bytes(range(256)) * 11 + bytes(184)
        path.write_bytes(data)
        self.assertGreater(len(list(frames.stream_gray_frames_ffmpeg(str(path), 0.0, 20.0))), 10)

    def test_file_cut_off_part_way_is_unreadable_not_short(self):
        path = self.root / "cut_off.mkv"
        make_clip(path, audio=False, seconds=80)
        store = self.open_store()
        self.assertGreater(len(store.get_timeline(str(path))[0]), 75)
        path.write_bytes(path.read_bytes()[:path.stat().st_size // 3])
        with self.assertRaisesRegex(RuntimeError, "Only the first"):
            store.get_timeline(str(path))

    def test_stopping_a_stream_early_is_not_an_error(self):
        path = self.root / "clip.mkv"
        make_clip(path)
        stream = frames.stream_gray_frames_ffmpeg(str(path), 0.0, 6.0, fps=10.0)
        next(stream)
        stream.close()


class PipeTests(unittest.TestCase):
    def test_a_frame_split_across_pipe_reads_is_not_the_end(self):
        chunks = [b"\x01" * 3, b"\x01" * 1, b"\x02" * 4, b""]
        proc = mock.Mock()
        proc.stdout.read.side_effect = lambda _n: chunks.pop(0)
        proc.wait.return_value = 0
        with mock.patch("subprocess.Popen", return_value=proc):
            got = list(frames.stream_gray_frames_ffmpeg("tape_a.mkv", 0.0, 2.0, w=2, h=2))
        self.assertEqual(len(got), 2)


class OcrFailureTests(unittest.TestCase):
    def test_failed_ocr_raises_instead_of_reading_no_text(self):
        failed = subprocess.CompletedProcess([], 1, b"", b"No OCR language is installed")
        with mock.patch("subprocess.run", return_value=failed), self.assertRaises(RuntimeError):
            camcorder_timestamp_ocr.winrt_ocr_text("frame.png")


if __name__ == "__main__":
    unittest.main()
