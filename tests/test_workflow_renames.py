"""What a rename changes in the cache, the workbook and the mode reports."""

import json
import unittest
from pathlib import Path
from unittest import mock

from test_workflow_support import WorkflowCase
from workflow import update


def queue_row(path, new_name, **extra):
    return {"execution_status": "run", "proposed_new_name": new_name, "file_name": Path(path).name,
            "file_path": path, **extra}


class RenameRecordTests(WorkflowCase):
    def test_a_stale_cache_entry_at_the_new_name_is_replaced(self):
        old = self.file("a.mkv")
        new = str(self.root / "new.mkv")
        (self.root / "cache.json").write_text(json.dumps({old: {"duration": 1.0}, new: {"duration": 9.0}}))
        self.workbook(Rename_Queue=[queue_row(old, "new")])
        _, payload, _ = self.run_workflow(mode="rename")
        self.assertEqual(payload["rename_results"][0]["message"], "cache entry moved")
        cache = json.loads((self.root / "cache.json").read_text())
        self.assertEqual([(k, v["duration"]) for k, v in cache.items()], [(new, 1.0)])

    def test_chained_renames_give_each_row_its_own_file(self):
        a, b = self.file("a.mkv"), self.file("b.mkv")
        self.workbook(Rename_Queue=[queue_row(b, "c"), queue_row(a, "b")],
                      Remux_Plan=[{"source_file_path": a}, {"source_file_path": b}])
        self.run_workflow(mode="rename")
        names = [(Path(r["file_path"]).name, r["file_name"]) for r in self.rows("Rename_Queue")]
        self.assertEqual(names, [("c.mkv", "c.mkv"), ("b.mkv", "b.mkv")])
        self.assertEqual([Path(r["source_file_path"]).name for r in self.rows("Remux_Plan")], ["b.mkv", "c.mkv"])

    def test_changes_saved_during_the_update_are_kept(self):
        old, other = self.file("a.mkv"), self.file("z.mkv")
        self.workbook(Rename_Queue=[queue_row(old, "new")])
        real, calls = update.replace_workbook, []

        def saved_first(path, write, **options):
            if not calls:
                # The user sorts another tape above the renamed one, and saves.
                self.workbook(Rename_Queue=[{**queue_row(other, ""), "execution_status": None, "notes": "typed"},
                                            queue_row(old, "new")])
            calls.append(path)
            return real(path, write, **options)

        with mock.patch.object(update, "replace_workbook", saved_first):
            self.run_workflow(mode="rename")
        rows = self.rows("Rename_Queue")
        self.assertEqual((rows[0]["notes"], rows[0]["file_path"], rows[0]["execution_status"]), ("typed", other, None))
        self.assertEqual(Path(rows[1]["file_path"]).name, "new.mkv")

    def test_a_file_renamed_twice_in_one_run_is_recorded_under_its_last_name(self):
        a, b = self.file("a.mkv"), str(self.root / "b.mkv")
        self.workbook(Rename_Queue=[queue_row(a, "b"), queue_row(b, "c")], Remux_Plan=[{"source_file_path": a}])
        self.run_workflow(mode="rename")
        self.assertEqual({Path(row["file_path"]).name for row in self.rows("Rename_Queue")}, {"c.mkv"})
        self.assertEqual(Path(self.rows("Remux_Plan")[0]["source_file_path"]).name, "c.mkv")

    def test_names_shared_between_folders_are_left_alone(self):
        one, two = self.file("A/t.mkv"), self.file("B/t.mkv")
        self.workbook(Rename_Queue=[queue_row(one, "new")],
                      Rename_Done=[queue_row(two, "x", execution_status="done", matched_file_names="t.mkv | u.mkv")])
        self.run_workflow(mode="rename")
        row = self.rows("Rename_Done")[0]
        self.assertEqual((row["file_name"], row["matched_file_names"]), ("t.mkv", "t.mkv | u.mkv"))

    def test_name_lists_full_path_columns_and_mode_reports_follow_a_rename(self):
        old, other = self.file("t.mkv"), self.file("u.mkv")
        new = str(self.root / "1999.mkv")
        self.workbook(Rename_Queue=[queue_row(old, "1999"),
                                    {"file_path": other, "file_name": "u.mkv", "matched_file_names": "t.mkv | u.mkv"}],
                      Consolidated=[{"file_a": old, "file_b": other}],
                      Unmatched_A=[{"unmatched_in_folder_a": old}],
                      B_Coverage=[{"file_b": other, "matched_file_a_names": "t.mkv"}])
        report = self.book.parent / "dedupe_timeline.xlsx"
        self.workbook(report, Duplicates=[{"file_a": old, "file_b": other}])
        self.run_workflow(mode="rename")
        self.assertEqual(self.rows("Rename_Queue")[1]["matched_file_names"], "1999.mkv | u.mkv")
        self.assertEqual(self.rows("Consolidated")[0]["file_a"], new)
        self.assertEqual(self.rows("Unmatched_A")[0]["unmatched_in_folder_a"], new)
        self.assertEqual(self.rows("B_Coverage")[0]["matched_file_a_names"], "1999.mkv")
        self.assertEqual(self.rows("Duplicates", report)[0]["file_a"], new)
        self.assertEqual(len(list((self.book.parent / "archive" / "backups").glob("dedupe_timeline__*"))), 1)


if __name__ == "__main__":
    unittest.main()
