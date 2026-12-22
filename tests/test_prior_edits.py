"""What the user typed into the workbook must survive a rebuild."""

import os
import shutil
import unittest
from unittest import mock

from dedupe.prior_edits import TypedFormula, load_prior_edits
from dedupe.report_files import WorkbookChanged
from report_fixtures import WORKBOOK, ReportCase, edit_workbook, row_for, row_number


class PriorEditsTests(ReportCase):
    def setUp(self):
        super().setUp()
        self.a = self.tape("a", "tape_a.mkv", 3600.0)
        self.b = self.tape("b", "tape_b.mkv", 1500.0)
        self.match(self.a, self.b, [(0.0, 1500.0)], [(0.0, 1500.0)])
        self.consolidate()

    def edit_tape(self, path, **values):
        row = row_number(WORKBOOK, "Rename_Queue", file_path=path)
        with edit_workbook() as (_book, put):
            put("Rename_Queue", row, values)

    def edit_segment(self, **values):
        with edit_workbook() as (_book, put):
            put("Remux_Plan", 2, values)

    def archive(self, stamp, age_s, move=False):
        """Put the current workbook in the backups folder."""
        folder = os.path.join("reports", "archive", "backups")
        os.makedirs(folder, exist_ok=True)
        backup = os.path.join(folder, f"dedupe_consolidated__{stamp}.xlsx")
        (shutil.move if move else shutil.copy2)(WORKBOOK, backup)
        modified = os.path.getmtime(backup) - age_s
        os.utime(backup, (modified, modified))

    def test_older_backup_does_not_replace_newer_entries(self):
        self.edit_tape(self.b, workflow_status="done", notes="old note", proposed_new_name="old_name")
        self.edit_segment(execution_status="run")
        self.archive("20200101_000000", 1000)
        self.edit_tape(self.b, workflow_status=None, notes=None, proposed_new_name="new_name")
        self.edit_segment(execution_status="skip")

        sheets = self.consolidate()
        row = row_for(sheets["Rename_Queue"], file_path=self.b)
        self.assertEqual(
            (row["workflow_status"], row["notes"], row["proposed_new_name"]), (None, None, "new_name")
        )
        self.assertEqual(sheets["Remux_Plan"][0]["execution_status"], "skip")

    def test_newest_backup_is_used_when_the_workbook_is_gone(self):
        self.edit_tape(self.b, workflow_status="done", notes="old note")
        self.archive("20200101_000000", 1000)
        self.edit_tape(self.b, workflow_status=None, notes="new note")
        self.edit_segment(notes="cut here")
        with edit_workbook() as (_book, put):
            put("Edit_Plan", 2, {"output_name": "joined.mkv", "source_file_path": self.a})
        self.archive("20200101_000500", 0, move=True)

        sheets = self.consolidate()
        self.assertEqual(row_for(sheets["Rename_Queue"], file_path=self.b)["notes"], "new note")
        self.assertEqual(sheets["Remux_Plan"][0]["notes"], "cut here")
        self.assertEqual(sheets["Edit_Plan"][0]["output_name"], "joined.mkv")

    def test_damaged_workbook_falls_back_to_the_backup(self):
        self.edit_tape(self.b, notes="kept")
        self.archive("20200101_000000", 0)
        with open(WORKBOOK, "wb") as f:
            f.write(b"not a workbook")
        self.assertEqual(row_for(self.consolidate()["Rename_Queue"], file_path=self.b)["notes"], "kept")
        self.assertIn("cannot read", self.log)

    def test_words_that_pandas_reads_as_missing_are_kept(self):
        self.edit_tape(self.b, notes="N/A")
        self.assertEqual(row_for(self.consolidate()["Rename_Queue"], file_path=self.b)["notes"], "N/A")

    def test_formula_follows_its_tape_to_another_row(self):
        old_row = row_number(WORKBOOK, "Rename_Queue", file_path=self.b)
        self.edit_tape(self.b, execution_status=f'=IF(A{old_row}="yes","execute","")')
        # A second, better match sorts above the first group and pushes it down.
        a2, b2 = self.tape("a", "other_a.mkv", 600.0), self.tape("b", "other_b.mkv", 600.0)
        self.match(a2, b2, [(0.0, 600.0)], [(0.0, 600.0)])
        rows = self.consolidate()["Rename_Queue"]
        new_row = rows.index(row_for(rows, file_path=self.b)) + 2
        self.assertNotEqual(new_row, old_row)
        self.assertEqual(rows[new_row - 2]["execution_status"], f'=IF(A{new_row}="yes","execute","")')

    def test_edit_plan_keeps_formulas_order_and_added_columns(self):
        with edit_workbook() as (book, put):
            sheet = book["Edit_Plan"]
            sheet.cell(1, sheet.max_column + 1).value = "my column"
            put("Edit_Plan", 2, {"output_name": "one.mkv", "execution_status": '=IF(A2="x","execute","")'})
            put("Edit_Plan", 4, {"output_name": "two.mkv", "my column": "mine"})
        rows = self.consolidate()["Edit_Plan"]
        self.assertEqual([row["output_name"] for row in rows], ["one.mkv", None, "two.mkv"])
        self.assertEqual(rows[0]["execution_status"], '=IF(A2="x","execute","")')
        self.assertEqual(rows[2]["my column"], "mine")

    def test_edit_plan_times_survive_repeated_rebuilds(self):
        with edit_workbook() as (_book, put):
            put("Edit_Plan", 2, {"output_name": "one.mkv", "segment_start_s": 60, "segment_end_s": 600})
        for _ in range(3):
            row = self.consolidate()["Edit_Plan"][0]
            self.assertEqual((row["segment_start_s"].total_seconds(), row["segment_end_s"].total_seconds()), (60, 600))

    def test_changes_saved_during_a_rebuild_are_not_overwritten(self):
        def saved_meanwhile(path):
            edits = load_prior_edits(path)
            self.edit_tape(self.b, notes="typed during the rebuild, and saved")
            return edits

        with mock.patch("dedupe.consolidate.load_prior_edits", saved_meanwhile):
            with self.assertRaises(WorkbookChanged):
                self.consolidate()
        self.assertEqual(
            row_for(self.consolidate()["Rename_Queue"], file_path=self.b)["notes"], "typed during the rebuild, and saved"
        )

    def test_changed_segment_gets_the_old_notes_but_not_the_old_decision(self):
        self.edit_segment(
            workflow_status="done", execution_status="run", proposed_output_name="clip.mkv", notes="party"
        )
        self.matches.clear()
        self.match(self.a, self.b, [(0.0, 1490.0)], [(0.0, 1490.0)])
        sheets = self.consolidate()
        segment = sheets["Remux_Plan"][0]
        self.assertEqual(segment["notes"], "party")
        self.assertEqual(
            [segment[name] for name in ("workflow_status", "execution_status", "proposed_output_name")], [None] * 3
        )
        kept = row_for(sheets["Carried_Over"], from_sheet="Remux_Plan")
        self.assertEqual((kept["workflow_status"], kept["proposed_name"]), ("done", "clip.mkv"))

    def test_entries_for_an_absent_tape_come_back_with_it(self):
        extra = self.tape("b", "Holiday.mkv", 60.0)
        self.consolidate()
        self.edit_tape(extra, notes="keep me", proposed_new_name="2001 holiday")
        os.remove(extra)
        sheets = self.consolidate()
        self.assertEqual(row_for(sheets["Carried_Over"], file_path=extra)["notes"], "keep me")
        self.consolidate()
        self.tape("b", "Holiday.mkv", 60.0)
        sheets = self.consolidate()
        row = row_for(sheets["Rename_Queue"], file_path=extra)
        self.assertEqual((row["notes"], row["proposed_new_name"]), ("keep me", "2001 holiday"))
        self.assertNotIn("Carried_Over", sheets)

    def test_done_tapes_move_to_their_own_sheet(self):
        self.edit_tape(self.b, workflow_status="Done!")
        sheets = self.consolidate()
        self.assertEqual([row["file_path"] for row in sheets["Rename_Done"]], [self.b])
        self.assertNotIn(self.b, [row["file_path"] for row in sheets["Rename_Queue"]])


class TypedFormulaTests(unittest.TestCase):
    def test_formula_about_another_row_becomes_its_result_when_it_moves(self):
        formula = TypedFormula('=D4&" part 2"', "D5", "picnic part 2")
        self.assertEqual(formula.text_at("D5", rows_moved=False), '=D4&" part 2"')
        # Its own cell can stay put while the row above it changes.
        self.assertEqual(formula.text_at("D5"), "picnic part 2")
        self.assertEqual(formula.text_at("D9"), "picnic part 2")


if __name__ == "__main__":
    unittest.main()
