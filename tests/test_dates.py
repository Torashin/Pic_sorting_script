"""Choosing the date a file is sorted by."""

import unittest
from types import SimpleNamespace

from photo_helpers import TempFolderTest
from photos.dates import datelogic, parentdirname

FILE_DATE = "2024-03-01 10-00-00"
TAKEN = "2024-02-01 10-00-00"


def undated_name(file_date=FILE_DATE, taken=TAKEN, known_year=None):
    """A file with no date in its name or folders."""
    return SimpleNamespace(abs_path="a.jpg", updated_creation_date=file_date, meta_date=taken,
                           filename_date=False, folder_date=False, known_year=known_year, known_month=None)


class FileDatePriorityTest(TempFolderTest):
    def choose(self, fileobj, file_date_first):
        return datelogic(fileobj, False, file_date_first, False)

    def test_chosen_file_date_wins_without_a_folder_or_name_date(self):
        self.assertEqual(self.choose(undated_name(), True), FILE_DATE)
        self.assertEqual(self.choose(undated_name(), False), TAKEN)
        self.assertEqual(self.choose(undated_name(taken="2010-02-01 10-00-00"), True), FILE_DATE)

    def test_metadata_date_is_used_when_the_file_date_is_outside_the_known_year(self):
        fileobj = undated_name(file_date="2025-01-01 10-00-00", known_year=2024)
        self.assertEqual(self.choose(fileobj, True), TAKEN)


class FolderNameTest(unittest.TestCase):
    def test_only_a_trailing_copy_mark_is_dropped(self):
        for folder, expected in (("2019_10_12", "2019_10_12"), ("DSC_1234", "DSC_1234"), ("2019-10_1", "2019-10")):
            self.assertEqual(parentdirname(f"photos/{folder}/a.jpg"), expected)


if __name__ == "__main__":
    unittest.main()
