"""The window's handling of runs, with the window itself replaced by a stub."""

import threading
import unittest
from unittest import mock

import main
from photo_helpers import TempFolderTest


def gui_without_window():
    with mock.patch.object(main.PicSortingScriptGUI, "create_window", lambda self: mock.MagicMock()):
        return main.PicSortingScriptGUI()


class FailureReportTest(TempFolderTest):
    def test_failures_are_shown_when_the_run_ends(self):
        gui = gui_without_window()
        gui.total_files = gui.files_processed = 3
        gui.failed_items = [("a.jpg", "disk full")]
        with mock.patch.object(main.sg, "popup_scrolled") as popup:
            gui.finish_run()
        gui.update_status()
        self.assertEqual(gui.status, "Finished with 1 failures")
        self.assertIn("a.jpg: disk full", popup.call_args.args[0])


if __name__ == "__main__":
    unittest.main()
