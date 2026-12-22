"""The pipeline does only what its options ask for."""

import contextlib
import io
import os
from unittest import mock
import unittest

import pandas as pd

from dedupe import pipeline
from dedupe.report_files import export_excel
from report_fixtures import TIMELINE_REPORT, WORKBOOK, ReportCase, read_sheets


class PipelineTests(ReportCase):
    def setUp(self):
        super().setUp()
        a, b = self.tape("a", "tape_a.mkv", 600.0), self.tape("b", "tape_b.mkv", 600.0)
        self.match(a, b, [(0.0, 600.0)], [(0.0, 600.0)])
        export_excel(pd.DataFrame(self.matches), TIMELINE_REPORT)
        self.find = self.patch("dedupe.pipeline.find_video_duplicates")
        self.tune = self.patch("dedupe.pipeline.auto_tune_timeline_from_reports", return_value={"gate": 1})

    def run_pipeline(self, **options):
        with contextlib.redirect_stdout(io.StringIO()) as log:
            result = pipeline.run_dedupe_pipeline(directories=["a", "b"], **options)
        self.log = log.getvalue()
        return result

    def test_no_seed_report_without_tuning(self):
        self.run_pipeline(run_timeline_scan=False)
        self.assertEqual(sorted(os.listdir("reports")), ["dedupe_consolidated.xlsx", "dedupe_timeline.xlsx"])
        self.tune.assert_not_called()

    def test_tuning_needs_a_timeline_scan(self):
        self.run_pipeline(run_timeline_scan=False, auto_tune_timeline=True)
        self.tune.assert_not_called()
        self.run_pipeline(auto_tune_timeline=True)
        self.assertEqual(self.find.call_args.kwargs["gate"], 1)

    def test_speed_sweep_reaches_the_comparison_of_b_tapes(self):
        with mock.patch("dedupe.consolidate.compare_b_tapes", return_value=[]) as compare:
            for sweep in (False, True):
                self.run_pipeline(run_timeline_scan=False, timeline_enable_speed_sweep=sweep)
                self.assertEqual(compare.call_args.args[-1]["speed_steps"] > 1, sweep)

    def test_interrupted_scan_leaves_the_workbook_in_place(self):
        self.run_pipeline(run_timeline_scan=False)
        self.find.side_effect = KeyboardInterrupt
        with self.assertRaises(KeyboardInterrupt):
            self.run_pipeline()
        self.assertIn("Rename_Queue", read_sheets(WORKBOOK))

    def test_no_matches_is_not_reported_as_completed(self):
        export_excel(pd.DataFrame({"file_a": [], "file_b": []}), TIMELINE_REPORT)
        self.run_pipeline(run_timeline_scan=False)
        self.assertIn("was not rewritten", self.log)
        self.assertNotIn("completed", self.log)


if __name__ == "__main__":
    unittest.main()
