"""The standalone scripts in Other/."""

import os
import sys
import unittest
from pathlib import Path

from photo_helpers import TempFolderTest

sys.path.append(str(Path(__file__).resolve().parents[1] / "Other"))
from folder_renaming import rename_directories  # noqa: E402
from list_files_in_folder import write_video_list_report  # noqa: E402


class OtherScriptsTest(TempFolderTest):
    def test_folder_ending_in_a_comma_is_left_alone(self):
        for name in ("Oslo,", "a, Rome"):
            (self.source / name).mkdir()
        self.assertEqual(rename_directories(str(self.source)), [("a, Rome", "Rome")])
        self.assertEqual(sorted(os.listdir(self.source)), ["Oslo,", "Rome"])

    def test_report_without_a_folder_goes_to_the_current_folder(self):
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(self.root)
        write_video_list_report(str(self.source), "list.xlsx")
        self.assertTrue((self.root / "list.xlsx").exists())


if __name__ == "__main__":
    unittest.main()
