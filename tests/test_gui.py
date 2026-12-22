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

    def test_missing_folders_are_refused(self):
        for source, dest in ((str(self.source), ""), (str(self.root / "missing"), str(self.dest)),
                             ("", str(self.dest))):
            gui, thread = self.start(source, dest)
            self.assertFalse(thread.called)
            self.assertFalse(gui.is_running)
            self.assertIn("Choose", gui.status)


class StopTest(unittest.TestCase):
    def running_gui(self):
        gui = gui_without_window()
        gui.is_running = True
        gui.process_thread = threading.Thread(target=gui.stop_event.wait, args=(5,))
        gui.process_thread.start()
        self.addCleanup(gui.stop_event.set)
        return gui

    def test_stop_does_not_wait_for_files_in_progress(self):
        gui = self.running_gui()
        with mock.patch.object(gui.process_thread, "join") as join:
            gui.stop_process()
        self.assertFalse(join.called)
        self.assertTrue(gui.stop_event.is_set())

    def test_closing_the_window_stops_the_run(self):
        gui = self.running_gui()
        gui.window.read.return_value = (main.sg.WIN_CLOSED, None)
        gui.run()
        self.assertTrue(gui.stop_event.is_set())
        self.assertFalse(gui.process_thread.is_alive())


if __name__ == "__main__":
    unittest.main()
