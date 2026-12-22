"""Rename, remux and edit rows run through the public entry point."""

import datetime
import io
import re
import unittest
import zipfile
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

import video_rename_remux as rr

from test_workflow_support import WorkflowCase, make_clip, needs_ffmpeg
from workflow.media import ffprobe_stream_signatures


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


class RowReadingTests(WorkflowCase):
    def part(self, **extra):
        return {"execution_status": "run", "output_name": "joined", "edit_group": "g",
                "source_file_path": str(self.root / "tape.mp4"), "segment_start_s": 0, "segment_end_s": 1, **extra}

    def assert_no_edit(self, *rows):
        self.file("tape.mp4")
        self.workbook(Edit_Plan=list(rows))
        code, payload, _ = self.run_workflow(mode="edit", apply=False)
        self.assertEqual(set(statuses(payload, "edit")), {"invalid_row"})
        self.assertEqual(code, 1)
        return payload["edit_results"]

    def test_a_group_with_an_unreadable_part_is_not_built(self):
        results = self.assert_no_edit(self.part(part_index=1), self.part(part_index=2, segment_start_s="0;03"))
        self.assertEqual(len(results), 2)

    def test_a_partly_marked_group_is_not_built(self):
        self.assert_no_edit(self.part(part_index=1), self.part(part_index=2, execution_status=""))

    def test_formulas_without_a_saved_value_are_errors(self):
        source = self.file("a.mkv")
        self.workbook(Rename_Queue=[
            {"execution_status": "run", "proposed_new_name": '=D2&"_x"', "file_path": source},
            {"execution_status": '=IF(B3="y","run","")', "proposed_new_name": "b", "file_path": source},
        ])
        _, payload, _ = self.run_workflow(mode="rename")
        self.assertEqual(statuses(payload, "rename"), ["invalid_row", "invalid_row"])
        self.assertTrue(all("Excel" in r["message"] for r in payload["rename_results"]))
        self.assertTrue(Path(source).exists())

    def test_a_formula_whose_saved_value_is_empty_text_is_just_not_marked(self):
        self.workbook(Rename_Queue=[
            {"execution_status": '=IF(1=2,"run","")', "proposed_new_name": "b", "file_path": self.file("a.mkv")},
        ])
        save_as_excel_would(self.book, "A2", "")
        _, payload, _ = self.run_workflow(mode="rename", apply=False)
        self.assertEqual(payload["rename_results"], [])

    @needs_ffmpeg
    def test_bad_times_are_reported_on_their_row(self):
        source = make_clip(self.root / "tape.mp4", audio=0)
        row = {"execution_status": "run", "source_file_path": source, "segment_start_s": 0, "segment_end_s": 1}
        self.workbook(Remux_Plan=[
            {**row, "segment_start_s": 2, "segment_end_s": 1},
            {**row, "segment_start_s": "soon"},
            {**row, "segment_start_s": datetime.timedelta(days=5), "segment_end_s": datetime.timedelta(days=6)},
            {**row, "segment_start_s": "0:01", "segment_end_s": "0:02", "proposed_output_name": "short"},
        ])
        _, payload, _ = self.run_workflow(mode="remux", apply=False)
        self.assertEqual(statuses(payload, "remux"), ["invalid_row"] * 3 + ["planned"])


@needs_ffmpeg
class OutputTests(WorkflowCase):
    def test_a_joined_edit_keeps_every_audio_track(self):
        source = make_clip(self.root / "tape.mp4", audio=2)
        row = {"execution_status": "run", "output_name": "joined", "source_file_path": source}
        self.workbook(Edit_Plan=[{**row, "segment_start_s": 0, "segment_end_s": 1},
                                 {**row, "segment_start_s": 2, "segment_end_s": 3}])
        self.run_workflow(mode="edit")
        kinds = [s["codec_type"] for s in ffprobe_stream_signatures(str(self.out / "joined.mkv"))]
        self.assertEqual(kinds, ["video", "audio", "audio"])

    def test_two_rows_may_not_share_an_output_or_overwrite_a_source(self):
        source = make_clip(self.root / "tape.mkv", audio=0)
        row = {"execution_status": "run", "source_file_path": source, "segment_start_s": 0, "segment_end_s": 1}
        self.workbook(Remux_Plan=[{**row, "proposed_output_name": "same"}, {**row, "proposed_output_name": "Same"},
                                  {**row, "proposed_output_name": "tape"}],
                      Edit_Plan=[{**row, "output_name": "clash"}],
                      Remux_Short=[{**row, "proposed_output_name": "clash"}])
        self.out = self.root
        original = Path(source).read_bytes()
        _, payload, _ = self.run_workflow(mode="all", overwrite=True, include_short=True)
        self.assertEqual(statuses(payload, "remux") + statuses(payload, "edit"), ["invalid_row"] * 5)
        self.assertEqual(Path(source).read_bytes(), original)


class NamingAndRunTests(WorkflowCase):
    def test_a_dot_in_the_new_name_keeps_the_video_extension(self):
        self.workbook(Rename_Queue=[
            {"execution_status": "run", "proposed_new_name": "Xmas 12.05.1998", "file_path": self.file("a.mkv")},
            {"execution_status": "run", "proposed_new_name": "b2.MP4", "file_path": self.file("b.mkv")},
        ])
        _, payload, _ = self.run_workflow(mode="rename")
        self.assertEqual([Path(r["target_path"]).name for r in payload["rename_results"]],
                         ["Xmas 12.05.1998.mkv", "b2.MP4"])

    def test_a_drive_root_map_redirects_rows_and_unmapped_rows_are_refused(self):
        copy = self.file("copy/a.mkv")
        real = str(Path(self.root.anchor) / "no_such_folder" / "a.mkv")
        elsewhere = self.file("b.mkv")
        self.workbook(Rename_Queue=[
            {"execution_status": "run", "proposed_new_name": "new", "file_path": real},
            {"execution_status": "run", "proposed_new_name": "new2", "file_path": elsewhere},
        ])
        before = self.book.read_bytes()
        mapping = f"{self.root.anchor}no_such_folder={Path(copy).parent}"
        _, payload, _ = self.run_workflow(mode="rename", path_map=[mapping])
        self.assertEqual(statuses(payload, "rename"), ["renamed", "invalid_row"])
        self.assertTrue(Path(elsewhere).exists())
        self.assertEqual(self.book.read_bytes(), before)
        _, payload, _ = self.run_workflow(mode="rename", apply=False,
                                          path_map=[f"{self.root.anchor}={self.root}"])
        self.assertTrue(payload["rename_results"][0]["source_path"].startswith(str(self.root)))


class DryRunTests(WorkflowCase):
    def queue(self, *renames):
        for old, _ in renames:
            self.file(old)
        self.workbook(Rename_Queue=[
            {"execution_status": "run", "proposed_new_name": new, "file_path": str(self.root / old)}
            for old, new in renames
        ])

    def snapshot(self):
        return {str(p.relative_to(self.root)): p.read_bytes() for p in self.root.rglob("*") if p.is_file()}

    def test_a_dry_run_writes_nothing_and_predicts_apply(self):
        # Two rows want one name; b frees its name for a.
        self.queue(("x.mkv", "z"), ("y.mkv", "z"), ("b.mkv", "c"), ("a.mkv", "b"))
        before = self.snapshot()
        _, dry, printed = self.run_workflow(apply=False)
        self.assertEqual(self.snapshot(), before)
        self.assertIn("z.mkv", printed)
        _, applied, _ = self.run_workflow(mode="rename")
        self.assertEqual(statuses(dry, "rename"), ["planned", "target_exists", "planned", "planned"])
        self.assertEqual(statuses(applied, "rename"), ["renamed", "target_exists", "renamed", "renamed"])

    def test_the_default_manifest_is_not_overwritten_by_later_runs(self):
        self.queue(("a.mkv", "a2"))
        options = {"workbook": str(self.book), "mode": "rename", "apply": True,
                   "cache_path": str(self.root / "cache.json")}
        with redirect_stdout(io.StringIO()):
            rr.run_workflow(**options)
            rr.run_workflow(**options)
        manifests = sorted((self.root / "reports").glob("workflow_run_manifest*.json"))
        self.assertEqual(len(manifests), 2)
        self.assertIn("a2.mkv", manifests[0].read_text())

    def test_a_case_only_rename_is_carried_out(self):
        self.queue(("case.mkv", "Case"))
        _, payload, _ = self.run_workflow(mode="rename")
        self.assertEqual(statuses(payload, "rename"), ["renamed"])
        self.assertEqual([p.name for p in self.root.glob("*.mkv")], ["Case.mkv"])

    @needs_ffmpeg
    def test_a_one_part_edit_can_overwrite(self):
        source = make_clip(self.root / "tape.mp4", audio=0)
        self.workbook(Edit_Plan=[{"execution_status": "run", "output_name": "one", "source_file_path": source,
                                  "segment_start_s": 0, "segment_end_s": 1}])
        self.file("out/one.mkv", b"old")
        _, payload, _ = self.run_workflow(mode="edit", overwrite=True)
        self.assertEqual(statuses(payload, "edit"), ["edited"])
        self.assertGreater((self.out / "one.mkv").stat().st_size, 100)


def save_as_excel_would(path, cell, text):
    """Give a formula cell the saved text result that openpyxl itself cannot write."""
    with zipfile.ZipFile(path) as book:
        parts = {name: book.read(name) for name in book.namelist()}
    sheet = parts["xl/worksheets/sheet1.xml"].decode()
    sheet, count = re.subn(rf'<c r="{cell}"([^>]*)><f>(.*?)</f><v\s*/?>(</v>)?</c>',
                           rf'<c r="{cell}"\1 t="str"><f>\2</f><v>{text}</v></c>', sheet)
    assert count == 1, sheet
    parts["xl/worksheets/sheet1.xml"] = sheet.encode()
    with zipfile.ZipFile(path, "w") as book:
        for name, data in parts.items():
            book.writestr(name, data)


if __name__ == "__main__":
    unittest.main()
