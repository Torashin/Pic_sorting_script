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


class StartTest(TempFolderTest):
    def start(self, source, dest, **chosen):
        gui = gui_without_window()
        values = {key: False for key in ("-move-", "-generate-", "-filedate-", "-folderdate_true-",
                                         "-update_file_date_true-", "-update_meta_date_true-")}
        values.update({"-sourcedir-": source, "-destdir-": dest}, **chosen)
        with mock.patch.object(main.threading, "Thread") as thread:
            gui.start_process(values)
        return gui, thread

    def test_file_date_priority_reaches_the_sort(self):
        for chosen in (False, True):
            _, thread = self.start(str(self.source), str(self.dest), **{"-filedate-": chosen})
            self.assertEqual(thread.call_args.kwargs["args"][2].filedate_beats_metadata, chosen)


if __name__ == "__main__":
    unittest.main()
