"""Whole runs of bulkprocess."""

import os
import unittest
from unittest import mock

from photo_helpers import TempFolderTest, make_photo, names
from photos.sorting import SortOptions, bulkprocess


@unittest.skipUnless(os.name == "nt", "Uses the bundled Windows ExifTool")
class RunTest(TempFolderTest):
    def test_second_run_does_not_reuse_the_first_runs_results(self):
        make_photo(self.source / "a.jpg", taken="2024:02:19 12:00:00", modified="2024-02-20 10:00:00")
        bulkprocess(str(self.source), str(self.dest), SortOptions(need_folderdate_match=True))
        bulkprocess(str(self.source), str(self.dest))
        self.assertEqual(names(self.dest), ["2024-02/a.jpg", "Couldn't Sort/a.jpg"])

    def test_unsupported_files_keep_their_name_and_folder(self):
        (self.source / "Trip").mkdir()
        (self.source / "notes.txt").write_text("a")
        (self.source / "Trip" / "notes.txt").write_text("b")
        bulkprocess(str(self.source), str(self.dest))
        self.assertEqual(names(self.dest), ["Unsupported/Trip/notes.txt", "Unsupported/notes.txt"])

    def test_unreadable_folders_are_reported(self):
        gui = mock.MagicMock(stop_event=None)
        bulkprocess(str(self.root / "missing"), str(self.dest), gui_obj=gui)
        self.assertEqual(len(gui.failed_items), 1)


if __name__ == "__main__":
    unittest.main()
