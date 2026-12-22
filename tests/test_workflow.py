"""Rename, remux and edit rows run through the public entry point."""

import unittest
from pathlib import Path
from unittest import mock

from test_workflow_support import WorkflowCase, make_clip, needs_ffmpeg


def statuses(payload, kind):
    return [row["status"] for row in payload[f"{kind}_results"]]


class FailingRowTests(WorkflowCase):
    def test_a_failed_rename_leaves_the_others_recorded(self):
        a, b = self.file("a.mkv"), self.file("b.mkv")
        self.workbook(Rename_Queue=[
            {"execution_status": "run", "proposed_new_name": "a2", "file_path": a},
            {"execution_status": "run", "proposed_new_name": "b2", "file_path": b},
        ])
        rename = Path.rename

        def locked(path, target):
            if path.name == "b.mkv":
                raise PermissionError("file is in use")
            return rename(path, target)

        with mock.patch.object(Path, "rename", locked):
            _, payload, _ = self.run_workflow(mode="rename")
        self.assertEqual(statuses(payload, "rename"), ["renamed", "error"])
        self.assertEqual([r["execution_status"] for r in self.rows("Rename_Queue")], ["done", "run"])
        self.assertEqual(Path(self.rows("Rename_Queue")[0]["file_path"]).name, "a2.mkv")

    @needs_ffmpeg
    def test_a_failed_cut_leaves_no_partial_file_and_later_rows_run(self):
        source = make_clip(self.root / "tape.mp4", audio=0)
        row = {"execution_status": "run", "source_file_path": source, "segment_start_s": 0, "segment_end_s": 1}
        self.workbook(Remux_Plan=[{**row, "proposed_output_name": "bad.webm"},
                                  {**row, "proposed_output_name": "good"}])
        _, payload, _ = self.run_workflow(mode="remux")
        self.assertEqual(statuses(payload, "remux"), ["error", "remuxed"])
        self.assertEqual([p.name for p in self.out.iterdir()], ["good.mkv"])


if __name__ == "__main__":
    unittest.main()
