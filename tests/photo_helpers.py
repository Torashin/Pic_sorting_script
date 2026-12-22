"""Synthetic photos for the photo sorting tests."""

import contextlib
import hashlib
import io
import os
import random
import tempfile
import time
import unittest
from collections import Counter
from pathlib import Path

from PIL import Image


def make_photo(path, seed=1, taken=None, model=None, modified=None):
    """A blocky picture that differs by seed, so image hashes tell seeds apart."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    blocks = Image.new("L", (8, 8))
    blocks.putdata([rng.choice((0, 255)) for _ in range(64)])
    exif = Image.Exif()
    if taken:
        exif[36867] = taken
    if model:
        exif[272] = model
    blocks.resize((64, 64), Image.Resampling.NEAREST).convert("RGB").save(path, exif=exif)
    if modified:
        set_modified(path, modified)
    return path


def set_modified(path, text):
    stamp = time.mktime(time.strptime(text, "%Y-%m-%d %H:%M:%S"))
    os.utime(path, (stamp, stamp))


def contents(folder):
    """How many files under folder hold each content."""
    return Counter(hashlib.sha256(p.read_bytes()).hexdigest()
                   for p in Path(folder).rglob("*") if p.is_file())


def names(folder):
    return sorted(p.relative_to(folder).as_posix() for p in Path(folder).rglob("*") if p.is_file())


class TempFolderTest(unittest.TestCase):
    """Gives each test source and destination folders, and hides the progress output."""

    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="pic_sorting_test_")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.source = self.root / "source"
        self.dest = self.root / "dest"
        self.source.mkdir()
        self.dest.mkdir()
        self.output = io.StringIO()
        quiet = contextlib.redirect_stdout(self.output)
        quiet.__enter__()
        self.addCleanup(quiet.__exit__, None, None, None)
