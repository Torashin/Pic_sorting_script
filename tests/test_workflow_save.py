"""Saving the workbook."""

import shutil
import unittest
from pathlib import Path
from unittest import mock

import openpyxl

from test_workflow_support import WorkflowCase
from workflow.save import save_workbook


def broken_save(_wb, target):
    Path(target).write_bytes(b"PK")
    raise OSError("disk full")


class SafeSaveTests(WorkflowCase):
    def setUp(self):
        super().setUp()
        self.workbook(Rename_Queue=[{"file_path": "a.mkv"}])
        self.before = self.book.read_bytes()

    def save(self):
        wb = openpyxl.load_workbook(self.book)
        wb.active["A2"] = "b.mkv"
        save_workbook(self.book, wb)

    def backups(self):
        return list((self.root / "reports" / "archive" / "backups").glob("w__*.xlsx"))

    def test_the_original_is_backed_up_and_replaced(self):
        self.save()
        self.assertEqual(self.rows("Rename_Queue")[0]["file_path"], "b.mkv")
        self.assertEqual([p.read_bytes() for p in self.backups()], [self.before])

    def test_a_failed_write_or_backup_leaves_the_original(self):
        for target, name, failure in ((openpyxl.Workbook, "save", broken_save),
                                      (shutil, "copy2", mock.Mock(side_effect=OSError("no space")))):
            with self.subTest(failing=name), mock.patch.object(target, name, failure):
                with self.assertRaises(OSError):
                    self.save()
                self.assertEqual(self.book.read_bytes(), self.before)
                self.assertEqual(list(self.book.parent.glob("*.tmp*")), [])


if __name__ == "__main__":
    unittest.main()
