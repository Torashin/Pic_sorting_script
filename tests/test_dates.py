"""Choosing the date a file is sorted by."""

import unittest
from types import SimpleNamespace

from photo_helpers import TempFolderTest
from photos.dates import analyse_date, datelogic, parentdirname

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


class DayFirstTest(unittest.TestCase):
    def test_numbers_are_read_day_first_unless_the_year_leads(self):
        for name, expected in (
            ("03-04-1994", "1994-04-03"), ("03.04.94", "1994-04-03"),
            ("25-12-1994", "1994-12-25"), ("12-25-1994", "1994-12-25"), ("3 April 1994", "1994-04-03"),
            ("1994-03-04", "1994-03-04"), ("2024 03 04", "2024-03-04"), ("2024-3-4 (2)", "2024-03-04"),
            ("94-03-04", "1994-03-04"), ("IMG-20210304-WA0000", "2021-03-04"),
        ):
            with self.subTest(name):
                self.assertEqual(analyse_date(name), f"{expected} 00-00-00")


class FolderNameTest(unittest.TestCase):
    def test_only_a_trailing_copy_mark_is_dropped(self):
        for folder, expected in (("2019_10_12", "2019_10_12"), ("DSC_1234", "DSC_1234"), ("2019-10_1", "2019-10")):
            self.assertEqual(parentdirname(f"photos/{folder}/a.jpg"), expected)


if __name__ == "__main__":
    unittest.main()
