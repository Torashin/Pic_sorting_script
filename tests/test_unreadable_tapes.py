"""A tape that is missing or cannot be read must not stop the rebuild, or be called safe."""

import os
import unittest

from dedupe.tuning import _load_cached_entries_for_tuning
from report_fixtures import ReportCase, row_for


class UnreadableTapeTests(ReportCase):
    def setUp(self):
        super().setUp()
        self.a = self.tape("a", "tape_a.mkv", 1200.0)
        self.b1 = self.tape("b", "part_1.mkv", 600.0)
        self.b2 = self.tape("b", "part_2.mkv", 600.0)
        self.match(self.a, self.b1, [(0.0, 600.0)], [(0.0, 600.0)])
        self.match(self.a, self.b2, [(600.0, 1200.0)], [(0.0, 600.0)])

    def fail_for(self, bad_path, result):
        def read(path, *_args, **_kwargs):
            if path == bad_path:
                raise RuntimeError("cannot decode")
            return result
        return read

    def assert_not_safe(self, sheets):
        row = row_for(sheets["Rename_Queue"] + sheets.get("Rename_Done", []), file_path=self.a)
        self.assertNotEqual(row["triage_tier"], "A")
        for pair in sheets["Consolidated"]:
            if self.bad in (pair["file_a"], pair["file_b"]):
                self.assertFalse(pair["rename_ready"])
                self.assertIn("missing_or_unreadable_tape", pair["review_flags"])

    def test_readable_tapes_are_safe(self):
        sheets = self.consolidate()
        self.assertEqual(row_for(sheets["Rename_Queue"], file_path=self.a)["triage_tier"], "A")
        self.assertTrue(all(pair["rename_ready"] for pair in sheets["Consolidated"]))

    def test_tape_whose_length_cannot_be_read(self):
        for self.bad in (self.a, self.b2):
            with self.subTest(bad=self.bad):
                self.patch(
                    "dedupe.coverage_views.ffprobe_duration_seconds", side_effect=self.fail_for(self.bad, 600.0)
                )
                self.assert_not_safe(self.consolidate())
                self.assertIn(f"cannot read {self.bad}", self.log)

    def test_b_tape_whose_hashes_cannot_be_read(self):
        self.bad = self.b2
        self.patch("dedupe.playable.TapeHashes.timeline", side_effect=self.fail_for(self.bad, []))
        sheets = self.consolidate()
        self.assert_not_safe(sheets)
        self.assertEqual([row["timeline_relation"] for row in sheets["B_Group_Compare"]], ["unreadable"])

    def test_a_tape_whose_hashes_cannot_be_read(self):
        self.bad = self.a
        self.matches.pop()
        self.patch("dedupe.playable.TapeHashes.timeline", side_effect=self.fail_for(self.bad, []))
        self.patch("dedupe.unique_footage.TIMELINE_A_SELF_REPEAT_TRIGGER_MIN_COVERAGE_PCT", new=0.0)
        sheets = self.consolidate()
        self.assert_not_safe(sheets)
        segment = sheets["Remux_Plan"][0]
        self.assertEqual(segment["source_file_path"], self.a)
        self.assertIn("cannot read", self.log)

    def test_missing_tape_gives_a_warning_and_is_not_safe(self):
        self.bad = self.b2
        os.remove(self.b2)
        self.assert_not_safe(self.consolidate())
        self.assertRegex(self.log, r"WARNING: 1 of the 3 files .* no longer exist")
        self.assertIn("Run the scans again", self.log)

    def test_unreadable_tape_is_left_out_of_tuning(self):
        self.patch("dedupe.tuning.ffprobe_duration_seconds", return_value=600.0)
        self.patch(
            "dedupe.hash_store.VideoHashStore.get_timeline",
            side_effect=self.fail_for(self.b1, ([], (0.0, 0.0))),
        )
        entries = _load_cached_entries_for_tuning(["a", "b"])
        self.assertEqual([entry["path"] for entry in entries], [self.a, self.b2])


if __name__ == "__main__":
    unittest.main()
