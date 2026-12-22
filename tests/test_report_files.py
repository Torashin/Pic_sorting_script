"""Replacing a report must never lose the old one or claim a write that did not happen."""

import contextlib
import io
import os
import tempfile
import unittest
from unittest import mock

import pandas as pd

from dedupe import report_files
from dedupe.report_files import archived_copies, export_excel


class ReplaceWorkbookTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="dedupe_test_")
        self.addCleanup(temp.cleanup)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(temp.name)
        self.path = os.path.join("reports", "dedupe_timeline.xlsx")
        self.export("old")

    def export(self, value):
        with contextlib.redirect_stdout(io.StringIO()):
            export_excel(pd.DataFrame({"name": [value]}), self.path)

    def value(self, path=None):
        return pd.read_excel(path or self.path)["name"].item()

    def test_replaced_report_goes_to_the_backups(self):
        self.export("new")
        self.assertEqual(self.value(), "new")
        self.assertEqual([self.value(p) for p in archived_copies(self.path)], ["old"])

    def test_failed_write_keeps_the_old_report_and_raises(self):
        with self.assertRaises(Exception):
            self.export("control character \x01")
        self.assertEqual(self.value(), "old")
        self.assertEqual(os.listdir("reports"), ["dedupe_timeline.xlsx"])

    def test_giving_up_on_a_locked_report_raises(self):
        with (
            mock.patch.object(report_files.os, "replace", side_effect=PermissionError),
            mock.patch.object(report_files.sg, "popup_yes_no", return_value="No"),
            self.assertRaisesRegex(PermissionError, "was not written"),
        ):
            self.export("new")
        self.assertEqual(self.value(), "old")
        self.assertEqual(archived_copies(self.path), [])

    def test_failed_backup_leaves_the_old_report(self):
        with mock.patch.object(report_files.shutil, "copy2", side_effect=OSError("no space")):
            with self.assertRaises(OSError):
                self.export("new")
        self.assertEqual(self.value(), "old")
        self.assertEqual([n for n in os.listdir("reports") if "unfinished" in n], [])

    def test_retry_writes_once_the_report_is_unlocked(self):
        replace, calls = os.replace, []

        def locked_once(source, target):
            calls.append(target)
            if len(calls) == 1:
                raise PermissionError(target)
            replace(source, target)

        with (
            mock.patch.object(report_files.os, "replace", side_effect=locked_once),
            mock.patch.object(report_files.sg, "popup_yes_no", return_value="Yes"),
        ):
            self.export("new")
        self.assertEqual(self.value(), "new")
        self.assertEqual([self.value(p) for p in archived_copies(self.path)], ["old"])


if __name__ == "__main__":
    unittest.main()
