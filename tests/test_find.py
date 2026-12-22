"""The duplicate scans: pair order, folder listing, unreadable files and reports."""

import contextlib
import io
import os
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd

from find_helpers import FakeStore, VideoFolders, noise, timed

from dedupe.pair_eval import iter_pair_results
from dedupe.scan_config import ScanRun
from dedupe.video_files import file_identities, list_videos
from dedupe.visual_mode import VisualConfig, VisualFile, _faiss_pairs


class PairOrderTests(unittest.TestCase):
    def test_pool_results_come_back_in_pair_order_when_the_first_pair_is_slowest(self):
        long_tape, clip = timed(noise(4000, 64)), timed(noise(20, 64, seed=2))
        entries = [{"seq": seq} for seq in (long_tape, long_tape, clip, clip, clip)]
        params = dict(total_bits=64, hamming_thresh=4, bin_s=1.0, min_votes=5, min_overlap_s=5.0,
                      hop_s=1.0, lsh_chunks=8, brute_limit=10**8)
        pairs = [(2, 3), (0, 1), (3, 4), (2, 4)]
        results = iter_pair_results("audio", pairs, entries, params, workers=2, chunksize=1)
        self.assertEqual([(r[0], r[1]) for r, _seconds in results], sorted(pairs))


class FolderTests(VideoFolders):
    def test_a_missing_folder_is_an_error_not_an_empty_folder(self):
        with self.assertRaises(OSError):
            list_videos(str(self.root / "no_such_folder"))

    def test_an_unreadable_subfolder_is_reported(self):
        self.video("top/tape_a.mp4")
        locked = self.video("top/locked/tape_b.mp4").parent
        real_scandir = os.scandir

        def scandir(path="."):
            if Path(path) == locked:
                raise PermissionError(13, "Access is denied", str(path))
            return real_scandir(path)

        unreadable = {}
        with patch("os.scandir", scandir):
            found = list_videos(str(self.root / "top"), unreadable)
        self.assertEqual([Path(p).name for p in found], ["tape_a.mp4"])
        self.assertEqual(list(unreadable), [str(locked)])

    def test_overlapping_folders_never_pair_a_file_with_itself(self):
        self.video("top/sub/tape_a.mp4")
        store = FakeStore()
        for mode in ("timeline", "audio", "anchors"):
            with self.subTest(mode=mode):
                found = self.scan(store, [self.root / "top", self.root / "top" / "sub"], mode)
                self.assertEqual(len(found), 0)

    def test_different_files_of_equal_size_and_time_stay_separate(self):
        paths = [str(self.video(name)) for name in ("x/tape_a.mp4", "x/tape_b.mp4")]
        for path in paths:
            os.utime(path, (1_000_000, 1_000_000))
        self.assertEqual(file_identities(paths), {p: p for p in paths})


class UnreadableTests(VideoFolders):
    def test_an_unreadable_video_is_skipped_and_listed_in_the_report(self):
        for name in ("a/tape_a.mp4", "a/broken.mp4", "a/unreadable.mp4", "b/tape_b.mp4"):
            self.video(name)
        for mode in ("timeline", "audio", "anchors"):
            with self.subTest(mode=mode):
                report = self.root / f"{mode}.xlsx"
                found = self.scan(FakeStore(), [self.root / "a", self.root / "b"], mode,
                                  export_report=True, report_path=str(report))
                self.assertEqual([Path(p).name for p in found["file_a"]], ["tape_a.mp4"])
                sheet = pd.read_excel(report, sheet_name="Unreadable")
                self.assertEqual([Path(p).name for p in sheet["path"]], ["broken.mp4", "unreadable.mp4"])

    def test_pairs_skipped_for_memory_are_listed_in_the_report(self):
        self.video("a/tape_a.mp4")
        self.video("b/tape_b.mp4")
        report = self.root / "timeline.xlsx"
        with patch("dedupe.pair_match.audio_match_offset", side_effect=MemoryError):
            self.scan(FakeStore(), [self.root / "a", self.root / "b"], "timeline",
                      export_report=True, report_path=str(report))
        self.assertEqual(len(pd.read_excel(report, sheet_name="Skipped Pairs")), 1)


class LegacyShortlistTests(unittest.TestCase):
    def test_same_folder_look_alikes_cannot_crowd_out_the_other_folder(self):
        paths = [f"a/clip_{n}.mp4" for n in range(6)]
        files = [VisualFile(p, 0, 1, 60.0, "0" * 16, []) for p in paths]
        files.append(VisualFile("b/tape_b.mp4", 1, 1, 60.0, "0" * 15 + "3", []))
        run = ScanRun([], False, 0, None, None, 0.0, "", False, False, {})
        cfg = VisualConfig("legacy", faiss_threshold=10, align_threshold=1, align_offset_limit_s=1,
                           top_k=5, use_gpu=False)
        with contextlib.redirect_stdout(io.StringIO()):
            pairs, _distances = _faiss_pairs(files, run, cfg)
        self.assertEqual(pairs, {(n, 6) for n in range(6)})


class InterruptTests(VideoFolders):
    def test_ctrl_c_drops_the_files_still_queued(self):
        for n in range(10):
            self.video(f"a/tape_{n}.mp4")
        read = []

        class Interrupted(FakeStore):
            def get_anchors(self, path, **options):
                read.append(path)
                if len(read) == 1:
                    raise KeyboardInterrupt
                time.sleep(0.2)
                return super().get_anchors(path, **options)

        with self.assertRaises(KeyboardInterrupt):
            self.scan(Interrupted(), [self.root / "a"], "anchors")
        self.assertLess(len(read), 4)
