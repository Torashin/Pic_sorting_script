"""Footage that only an A tape has must never be reported as covered."""

import os
import unittest

from dedupe.coverage import Amount
from dedupe.playable import PlayableWindow
from report_fixtures import TIMELINE_REPORT, ReportCase, row_for


class UniqueFootageTests(ReportCase):
    def assert_kept(self, sheets, file_a, segments):
        """These stretches are listed to cut out, and the tape is not called safe."""
        rows = [row for name in ("Remux_Plan", "Remux_Short") for row in sheets.get(name, [])]
        found = [(row["segment_start_s"], row["segment_end_s"]) for row in rows if row["source_file_path"] == file_a]
        found = sorted((start.total_seconds(), end.total_seconds()) for start, end in found)
        self.assertEqual(found, segments)
        self.assertNotEqual(row_for(sheets["Rename_Queue"], file_path=file_a)["triage_tier"], "A")
        coverage = row_for(sheets["A_Coverage"], file_a=file_a)
        missing_s = sum(end - start for start, end in segments)
        self.assertAlmostEqual(
            coverage["timeline_a_unique_duration_est_s"].total_seconds()
            - coverage["timeline_a_unique_covered_est_s"].total_seconds(),
            missing_s,
            delta=1.0,
        )

    def test_start_and_end(self):
        a, b = self.tape("a", "tape_a.mkv", 3600.0), self.tape("b", "tape_b.mkv", 2400.0)
        self.match(a, b, [(600.0, 3000.0)], [(0.0, 2400.0)])
        self.assert_kept(self.consolidate(), a, [(0.0, 600.0), (3000.0, 3600.0)])

    def test_middle_between_two_b_tapes(self):
        a = self.tape("a", "tape_a.mkv", 7200.0)
        b1, b2 = self.tape("b", "part_1.mkv", 2400.0), self.tape("b", "part_2.mkv", 2400.0)
        self.match(a, b1, [(0.0, 2400.0)], [(0.0, 2400.0)])
        self.match(a, b2, [(4800.0, 7200.0)], [(0.0, 2400.0)])
        self.assert_kept(self.consolidate(), a, [(2400.0, 4800.0)])

    def test_short_end_when_the_whole_of_b_is_matched(self):
        a, b = self.tape("a", "tape_a.mkv", 600.0), self.tape("b", "tape_b.mkv", 520.0)
        self.match(a, b, [(0.0, 520.0)], [(0.0, 520.0)])
        sheets = self.consolidate()
        self.assert_kept(sheets, a, [(520.0, 600.0)])
        self.assertFalse(sheets["Consolidated"][0]["rename_ready"])

    def test_longer_gap_than_b_has_is_not_all_shared(self):
        a, b = self.tape("a", "tape_a.mkv", 600.0), self.tape("b", "tape_b.mkv", 528.0)
        self.match(a, b, [(0.0, 520.0)], [(0.0, 520.0)])
        sheets = self.consolidate()
        self.assertEqual(len(sheets["Remux_Plan"]), 1)
        self.assertLess(row_for(sheets["A_Coverage"], file_a=a)["timeline_a_unique_covered_est_pct"], 90.0)
        self.assertNotEqual(row_for(sheets["Rename_Queue"], file_path=a)["triage_tier"], "A")

    def test_gap_at_the_other_end_of_b_does_not_count_as_shared(self):
        a, b = self.tape("a", "tape_a.mkv", 600.0), self.tape("b", "tape_b.mkv", 600.0)
        self.match(a, b, [(0.0, 520.0)], [(80.0, 600.0)])
        self.assert_kept(self.consolidate(), a, [(520.0, 600.0)])

    def test_gap_at_the_same_end_of_both_tapes_counts_as_shared(self):
        a, b = self.tape("a", "tape_a.mkv", 600.0), self.tape("b", "tape_b.mkv", 600.0)
        self.match(a, b, [(0.0, 520.0)], [(0.0, 520.0)])
        sheets = self.consolidate()
        self.assertNotIn("Remux_Plan", sheets)
        self.assertEqual(row_for(sheets["A_Coverage"], file_a=a)["timeline_a_unique_covered_est_pct"], 100.0)

    def test_footage_added_after_the_scan(self):
        a, b = self.tape("a", "tape_a.mkv", 600.0), self.tape("b", "tape_b.mkv", 600.0)
        self.match(a, b, [(0.0, 600.0)], [(0.0, 600.0)])
        self.tape("a", "tape_a.mkv", 1200.0)
        self.assert_kept(self.consolidate(), a, [(600.0, 1200.0)])

    def test_tape_without_a_match(self):
        self.match(self.tape("a", "tape_a.mkv", 60.0), self.tape("b", "tape_b.mkv", 60.0), [(0, 60)], [(0, 60)])
        alone = self.tape("a", "alone.mkv", 8.0)
        sheets = self.consolidate()
        self.assertEqual(row_for(sheets["A_Coverage"], file_a=alone)["timeline_a_unique_covered_est_pct"], 0.0)
        self.assertEqual(row_for(sheets["Rename_Queue"], file_path=alone)["triage_tier"], "U")
        self.assertEqual([row["unmatched_in_folder_a"] for row in sheets["Unmatched_A"]], [alone])

    @unittest.skipUnless(os.name == "nt", "Paths differ by letter case elsewhere")
    def test_report_with_other_letter_case(self):
        a, b = self.tape("a", "tape_a.mkv", 3600.0), self.tape("b", "tape_b.mkv", 1800.0)
        self.durations[a.upper()], self.durations[b.upper()] = 3600.0, 1800.0
        self.match(a.upper(), b.upper(), [(0.0, 1800.0)], [(0.0, 1800.0)])
        self.assert_kept(self.consolidate(), a, [(1800.0, 3600.0)])

    def test_folders_given_the_other_way_round_stop_the_run(self):
        a, b = self.tape("a", "tape_a.mkv", 3600.0), self.tape("b", "tape_b.mkv", 1800.0)
        self.match(b, a, [(0.0, 1800.0)], [(0.0, 1800.0)])
        with self.assertRaisesRegex(ValueError, "other way round"):
            self.consolidate()
        self.assertTrue(os.path.exists(TIMELINE_REPORT))


class AmountTests(unittest.TestCase):
    def test_nothing_covered_is_never_full(self):
        self.assertFalse(Amount(0.0, 8.0).is_full)
        self.assertFalse(Amount(0.0, 0.0).is_full)
        self.assertTrue(Amount(595.0, 600.0).is_full)


class PlayableWindowTests(unittest.TestCase):
    def test_segment_beside_a_dead_stretch_stays_on_its_own_side(self):
        window = PlayableWindow(0.0, 100.0, [(0.0, 40.0), (60.0, 100.0)])
        self.assertEqual(window.to_source([(0.0, 40.0)]), [(0.0, 40.0)])
        self.assertEqual(window.to_source([(40.0, 80.0)]), [(60.0, 100.0)])
        self.assertEqual(window.to_source([(30.0, 50.0)]), [(30.0, 70.0)])


if __name__ == "__main__":
    unittest.main()
