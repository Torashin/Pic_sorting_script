"""ExifTool access: non-ASCII names, kept file dates and reported failures."""

import os
import time
import unicodedata
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

from photo_helpers import TempFolderTest, make_photo, names
from photos import metadata
from photos.metadata import edit_metadata
from photos.sorting import bulkprocess


@unittest.skipUnless(os.name == "nt", "Uses the bundled Windows ExifTool")
class MetadataTest(TempFolderTest):
    def test_non_ascii_names_are_sorted_with_their_dates(self):
        originals = ["日本.jpg", unicodedata.normalize("NFD", "Zoë.jpg"), unicodedata.normalize("NFC", "Zoé.jpg")]
        for seed, name in enumerate(originals):
            make_photo(self.source / name, seed=seed, taken="2024:02:19 12:00:00", modified="2024-02-20 10:00:00")
        bulkprocess(str(self.source), str(self.dest))
        self.assertEqual(names(self.dest), sorted(f"2024-02/{name}" for name in originals))
        self.assertNotIn("Error", self.output.getvalue())

    def test_edit_keeps_the_modified_date(self):
        photo = make_photo(self.source / "a.jpg", taken="2024:02:19 12:00:00", modified="2020-01-02 03:04:05")
        before = os.path.getmtime(photo)
        edit_metadata(str(photo), {"DateTimeOriginal": "2024:02:20 01:02:03"})
        self.assertEqual(time.localtime(os.path.getmtime(photo)), time.localtime(before))

    def test_first_use_by_many_threads_works(self):
        # exiftool.exe unpacks itself into the temp folder, which starts empty here.
        photo = str(make_photo(self.source / "a.jpg", taken="2024:02:19 12:00:00"))
        temp = self.root / "temp"
        temp.mkdir()
        with mock.patch.dict(os.environ, TEMP=str(temp), TMP=str(temp)), mock.patch.object(metadata, "_unpacked", False):
            with ThreadPoolExecutor(8) as pool:
                found = list(pool.map(metadata.get_metadata, [photo] * 8))
        self.assertTrue(any(temp.iterdir()))
        self.assertEqual([len(tags) for tags in found], [1] * 8)

    def test_failed_edit_raises(self):
        broken = self.source / "broken.jpg"
        broken.write_bytes(b"not a photo")
        with self.assertRaises(Exception):
            edit_metadata(str(broken), {"DateTimeOriginal": "2024:02:20 01:02:03"})


if __name__ == "__main__":
    unittest.main()
