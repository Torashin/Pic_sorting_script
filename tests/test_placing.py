"""Copying and moving must never lose or damage a photo."""

import os
import shutil
import time
import unittest
from unittest import mock

from photo_helpers import TempFolderTest, contents, make_photo, names
from photos.files import case_insensitive_exists
from photos.metadata import get_metadata
from photos.sorting import SortOptions, bulkprocess

TAKEN = "2024:02:19 12:34:56"
# Close to TAKEN, or the photos are not sorted into a shared folder.
SAVED = "2024-02-20 10:00:00"


def stub_exiftool(test):
    """Every photo reports the same capture time, without starting ExifTool."""
    for target, replacement in (
        ("photos.fileinfo.get_metadata", lambda path: [{"EXIF:DateTimeOriginal": TAKEN}]),
        ("photos.files.set_creation_date", lambda path, date: None),
    ):
        patcher = mock.patch(target, replacement)
        patcher.start()
        test.addCleanup(patcher.stop)


def after_a_pause(look_up):
    def paused(path):
        found = look_up(path)
        time.sleep(0.002)
        return found
    return paused


class NameClashStressTest(TempFolderTest):
    def test_same_named_photos_all_survive_copy_and_move(self):
        stub_exiftool(self)
        # Widens the gap between finding a name free and using it, where the race was.
        slow = mock.patch("photos.files.case_insensitive_exists", after_a_pause(case_insensitive_exists))
        slow.start()
        self.addCleanup(slow.stop)
        for move in (False, True):
            for repeat in range(15):
                shutil.rmtree(self.source)
                shutil.rmtree(self.dest)
                # Every third folder repeats an earlier picture, to exercise Duplicates too.
                for i in range(24):
                    make_photo(self.source / f"f{i:02}" / "IMG_1.jpg", seed=i % 16, modified=SAVED)
                before = contents(self.source)
                bulkprocess(str(self.source), str(self.dest), SortOptions(movefiles=move))
                with self.subTest(move=move, repeat=repeat):
                    self.assertEqual(contents(self.dest), before)
                    self.assertEqual(contents(self.source), type(before)() if move else before)


class PlacingTest(TempFolderTest):
    def test_failed_copy_leaves_nothing_under_the_photo_name(self):
        stub_exiftool(self)
        make_photo(self.source / "IMG_5.jpg", modified=SAVED)

        def half_copy(source, target):
            with open(target, "wb") as f:
                f.write(b"half")
            raise OSError("disk full")

        with mock.patch("shutil.copy2", half_copy):
            bulkprocess(str(self.source), str(self.dest))
        self.assertEqual(names(self.dest), [])
        self.assertEqual(names(self.source), ["IMG_5.jpg"])

    def test_name_the_folder_listing_does_not_show_is_numbered(self):
        stub_exiftool(self)
        make_photo(self.source / "IMG_6.jpg", seed=1, modified=SAVED)
        make_photo(self.dest / "2024-02" / "IMG_6.jpg", seed=2, modified=SAVED)
        with mock.patch("os.listdir", return_value=[]):
            bulkprocess(str(self.source), str(self.dest))
        self.assertEqual(names(self.dest), ["2024-02/IMG_6 (2).jpg", "2024-02/IMG_6.jpg"])

    def test_sorting_a_folder_onto_itself_leaves_sorted_photos(self):
        stub_exiftool(self)
        make_photo(self.source / "2024-02" / "IMG_4.jpg", modified=SAVED)
        for move in (False, True):
            bulkprocess(str(self.source), str(self.source), SortOptions(movefiles=move))
            self.assertEqual(names(self.source), ["2024-02/IMG_4.jpg"])

    @unittest.skipUnless(os.name == "nt", "Uses the bundled Windows ExifTool")
    def test_move_can_update_the_metadata_date(self):
        make_photo(self.source / "2024-02-03.jpg", taken="2024:02:19 12:34:56")
        bulkprocess(str(self.source), str(self.dest),
                    SortOptions(movefiles=True, update_meta_date=True, filedate_beats_metadata=False))
        self.assertNotIn("Error processing", self.output.getvalue())
        self.assertEqual(get_metadata(str(self.dest / "2024-02" / "2024-02-03.jpg"))[0]["EXIF:DateTimeOriginal"],
                         "2024:02:19 12:34:56")


if __name__ == "__main__":
    unittest.main()
