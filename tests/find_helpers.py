"""Synthetic data shared by the scan and matching tests."""

import contextlib
import io
import random
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from dedupe.find import find_video_duplicates


def noise(count, bits, seed=1):
    rng = random.Random(seed)
    return [rng.getrandbits(bits) for _ in range(count)]


def timed(hashes):
    return [(float(i), h) for i, h in enumerate(hashes)]


class FakeStore:
    """
    Stands in for VideoHashStore. Every file holds the same footage, so any two
    match; reading "broken" or "unreadable" files fails, the latter only here.
    """

    def __init__(self):
        self.footage = noise(600, 64)

    def _check(self, path):
        if Path(path).stem in ("broken", "unreadable"):
            raise RuntimeError("Cannot open video")

    def inspect_timeline_cache(self, path, **_):
        return {"cache_hit": True}

    inspect_audio_fingerprint_cache = inspect_anchor_cache = inspect_timeline_cache

    def get_timeline(self, path, **_):
        self._check(path)
        return [(float(t), h.to_bytes(8, "big")) for t, h in enumerate(self.footage)], (0.0, 0.0)

    def get_audio_fingerprint(self, path, **_):
        self._check(path)
        return {"cache_hit": True, "data": timed([h >> 33 for h in self.footage])}

    def get_anchors(self, path, **_):
        self._check(path)
        hashes = [(float(t), h.to_bytes(8, "big")) for t, h in enumerate(self.footage[:20])]
        return {"start": hashes, "end": hashes}, (0.0, 0.0)

    def save_if_dirty(self):
        pass


class _Capture:
    def __init__(self, path):
        self.path = path

    def isOpened(self):
        return "broken" not in Path(self.path).name

    def get(self, _prop):
        return 600.0

    def release(self):
        pass


class VideoFolders(unittest.TestCase):
    """A temporary folder of placeholder videos, scanned without ffmpeg or the real cache."""

    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="pic_sorting_test_")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def video(self, name):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"not really a video")
        return path

    def scan(self, store, folders, mode, **options):
        options.setdefault("export_report", False)
        patches = [patch(f"dedupe.{module}.VideoHashStore", lambda: store)
                   for module in ("audio_mode", "timeline_mode", "visual_mode")]
        patches += [patch(f"dedupe.{module}.ffprobe_duration_seconds", lambda _path: 600.0)
                    for module in ("audio_mode", "timeline_mode")]
        patches.append(patch("cv2.VideoCapture", _Capture))
        with contextlib.ExitStack() as stack, contextlib.redirect_stdout(io.StringIO()):
            for item in patches:
                stack.enter_context(item)
            return find_video_duplicates([str(f) for f in folders], refine_mode=mode, open_report=False,
                                         audio_pair_workers=1, timeline_pair_workers=1, **options)
