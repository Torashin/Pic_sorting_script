"""Made-up scan reports and empty tape files, for tests that rebuild the consolidated workbook."""

import contextlib
import io
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from openpyxl import load_workbook
import pandas as pd

from dedupe.consolidate import consolidate_dedupe_reports
from dedupe.hash_store import VideoHashStore
from dedupe.report_files import export_excel

WORKBOOK = os.path.join("reports", "dedupe_consolidated.xlsx")
TIMELINE_REPORT = os.path.join("reports", "dedupe_timeline.xlsx")


def _segments_text(segments):
    return "; ".join(f"{start:.1f}-{end:.1f}" for start, end in segments)


class ReportCase(unittest.TestCase):
    """Works in a temporary folder with folders a and b, and never decodes a video."""

    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="dedupe_test_")
        self.addCleanup(temp.cleanup)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(temp.name)
        self.durations = {}
        self.matches = []
        store = mock.patch.object(VideoHashStore, "_inst", None)
        self.patch("dedupe.coverage_views.ffprobe_duration_seconds", side_effect=lambda p: self.durations[p])
        self.patch("dedupe.playable.estimate_trim_bounds", return_value=(0.0, 0.0))
        self.patch("dedupe.playable.TapeHashes.timeline", return_value=[])
        self.patch("dedupe.playable.TapeHashes.anchors", return_value={"start": [], "end": []})
        self.patch("dedupe.remux_plan.sample_segment_probe_descriptors", return_value=[])
        self.patch("PySimpleGUI.popup_yes_no", side_effect=AssertionError("a window was opened"))
        store.start()
        self.addCleanup(store.stop)

    def patch(self, target, **kwargs):
        patcher = mock.patch(target, **kwargs)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def tape(self, folder, name, duration_s):
        path = os.path.join(folder, name)
        Path(folder).mkdir(exist_ok=True)
        Path(path).touch()
        self.durations[path] = duration_s
        return path

    def match(self, file_a, file_b, segments_a, segments_b, votes=100_000):
        """Add a pair to the timeline report. The segments are (start, end) in seconds."""
        overlap = sum(end - start for start, end in segments_a)
        texts = {
            f"timeline_segments_{side}_{kind}": _segments_text(segments)
            for side, segments in (("a", segments_a), ("b", segments_b)) for kind in ("raw", "strict")
        }
        self.matches.append({
            "file_a": file_a,
            "file_b": file_b,
            "duration_a (s)": self.durations.get(file_a, 0.0),
            "duration_b (s)": self.durations.get(file_b, 0.0),
            "timeline_offset_s": segments_b[0][0] - segments_a[0][0],
            "timeline_votes": votes,
            "timeline_overlap_s": overlap,
            "timeline_overlap_strict_s": overlap,
            **texts,
        })

    def consolidate(self, **options):
        """Rebuild the workbook. Returns {sheet: rows as dictionaries} and keeps the log in self.log."""
        log = io.StringIO()
        with contextlib.redirect_stdout(log):
            export_excel(pd.DataFrame(self.matches), TIMELINE_REPORT)
            consolidate_dedupe_reports(
                [TIMELINE_REPORT], folder_a="a", folder_b="b", output_path=WORKBOOK, **options
            )
        self.log = log.getvalue()
        return read_sheets(WORKBOOK)


def read_sheets(path):
    book = load_workbook(path)
    sheets = {}
    for sheet in book:
        header, *rows = sheet.iter_rows(values_only=True)
        sheets[sheet.title] = [dict(zip(header, row)) for row in rows]
    book.close()
    return sheets


def row_for(rows, **wanted):
    """The one row with these values."""
    found = [row for row in rows if all(row.get(name) == value for name, value in wanted.items())]
    if len(found) != 1:
        raise AssertionError(f"{len(found)} rows match {wanted}")
    return found[0]


@contextlib.contextmanager
def edit_workbook(path=WORKBOOK):
    """Change cells the way the user would, through put(sheet, row number, {column: value})."""
    book = load_workbook(path)

    def put(sheet, row_number, values):
        columns = {cell.value: cell.column for cell in book[sheet][1]}
        for name, value in values.items():
            book[sheet].cell(row_number, columns[name]).value = value

    yield book, put
    book.save(path)
    book.close()


def row_number(path, sheet, **wanted):
    rows = read_sheets(path)[sheet]
    return rows.index(row_for(rows, **wanted)) + 2
