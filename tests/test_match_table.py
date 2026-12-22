"""Scores and dates added to the matched pairs."""

import os
import unittest

import pandas as pd

from dedupe.match_table import add_confidence, read_match_reports
from dedupe.report_files import export_excel
from dedupe.timestamp_report import load_tape_dates
from report_fixtures import ReportCase, row_for


class LegacyStrengthTests(ReportCase):
    def test_frame_difference_sets_the_strength(self):
        report = os.path.join("reports", "dedupe_legacy.xlsx")
        rows = [
            {"file_a": os.path.join("a", "x.mkv"), "file_b": os.path.join("b", f"{difference}.mkv"),
             "avg_frame_diff (064)": 0.0, "legacy_best_aligned_diff (064)": difference}
            for difference in (0, 16)
        ]
        export_excel(pd.DataFrame(rows), report)
        pairs, metrics = read_match_reports([report], "a", "b")
        add_confidence(pairs, metrics)
        self.assertEqual(pairs["strength_legacy"].tolist(), [1.0, 0.75])


class TapeDatesTests(ReportCase):
    REPORT = os.path.join("reports", "dedupe_timestamps.xlsx")

    def setUp(self):
        super().setUp()
        self.a, self.b = self.tape("a", "tape_a.mkv", 600.0), self.tape("b", "tape_b.mkv", 600.0)
        self.match(self.a, self.b, [(0.0, 600.0)], [(0.0, 600.0)])
        export_excel(pd.DataFrame([
            {"file_path": self.a, "osd_month_year_start": "1999-05", "osd_month_year_end": "1999-06",
             "osd_out_of_order_in_video": True},
            {"file_path": self.b, "osd_month_year_start": None, "osd_month_year_end": None,
             "osd_out_of_order_in_video": None},
        ]), self.REPORT)

    def test_empty_cells_stay_empty(self):
        dates = load_tape_dates(self.REPORT)
        self.assertEqual((dates[os.path.normcase(self.a)].start, dates[os.path.normcase(self.a)].out_of_order),
                         ("1999-05", True))
        blank = dates[os.path.normcase(self.b)]
        self.assertEqual((blank.start, blank.end, blank.out_of_order), ("", "", False))

    def test_dates_are_left_out_unless_asked_for(self):
        for path, start in ((None, None), (self.REPORT, "1999-05")):
            row = row_for(self.consolidate(timestamp_report_path=path)["Rename_Queue"], file_path=self.a)
            self.assertEqual(row["osd_month_year_start"], start)


if __name__ == "__main__":
    unittest.main()
