"""Shared setup for tests that need a VideoHashStore of their own."""

import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dedupe.hash_store import VideoHashStore

MTIME = 1600000000


class StoreTestCase(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="pic_sorting_store_")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.cache = self.root / "video_cache.json"
        saved = VideoHashStore._inst
        VideoHashStore._inst = None
        self.addCleanup(setattr, VideoHashStore, "_inst", saved)
        # Stores made here must not write to the temp folder after it is gone.
        patcher = mock.patch("atexit.register")
        patcher.start()
        self.addCleanup(patcher.stop)

    def open_store(self) -> VideoHashStore:
        VideoHashStore._inst = None
        return VideoHashStore(str(self.cache))

    def make_video(self, name: str = "tape_a.mkv", size: int = 100) -> str:
        path = self.root / name
        path.write_bytes(b"x" * size)
        os.utime(path, (MTIME, MTIME))
        return str(path)
