"""Writing the results of an applied run back into the workbook."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Callable

import openpyxl

from dedupe.report_files import WorkbookChanged, file_state, replace_workbook
from dedupe.workbook_state import EDIT_PLAN_SHEET_COLUMNS
from workflow.cells import coerce_seconds, path_key, safe_text

USER_EDIT_HEADERS = {"notes", "proposed_new_name", "proposed_output_name"}
# A file's own name, next to the column holding its path.
OWN_NAME_HEADERS = {"file_name": "file_path", "file_a_name": "source_file_path", "source_file_name": "source_file_path"}
# Bare names of other files, which can only be followed when no two files share them.
OTHER_NAME_HEADERS = {"file_a", "file_b", "file_b_1", "file_b_2", "borderline_maybe_file_b_name"}
NAME_LIST_HEADERS = {"matched_file_names", "matched_file_a_names", "matched_file_b_names"}
# Written by the scans next to the consolidated workbook; a rebuild reads them.
MODE_REPORTS = ("anchors", "legacy", "audio", "timeline", "timestamps")


def _change_workbook(path: str | Path, change: Callable[[openpyxl.Workbook], bool]) -> None:
    """Load, change and save a workbook. change returns whether there is anything to save."""
    while True:
        read_state = file_state(str(path))
        wb = openpyxl.load_workbook(path, data_only=False)
        if not change(wb):
            return
        try:
            return replace_workbook(str(path), wb.save, backup_label="workflow", read_state=read_state)
        except WorkbookChanged:
            print(f"[workflow] {path} was saved meanwhile. Updating the new version.", flush=True)


def _build_header_map(ws) -> dict[str, int]:
    out: dict[str, int] = {}
    for col_idx in range(1, ws.max_column + 1):
        header = safe_text(ws.cell(row=1, column=col_idx).value)
        if header:
            out[header] = col_idx
    return out


def _is_path(value: object) -> bool:
    return isinstance(value, str) and not value.startswith("=") and ("/" in value or "\\" in value)


class _Renamed:
    """Looks every cell up once, against the names from before the run."""

    def __init__(self, renamed: list[dict[str, object]], workbooks):
        self.paths: dict[str, str] = {}
        for row in renamed:  # in the order they were done, so a file renamed twice gets its last name
            source, target = path_key(row["source_path"]), str(row["target_path"])
            self.paths |= {old: target for old, new in self.paths.items() if path_key(new) == source}
            self.paths[source] = target
        files: dict[str, set[str]] = {}
        known = [str(row["source_path"]) for row in renamed]
        known += [v for wb in workbooks for ws in wb.worksheets for values in ws.values for v in values if _is_path(v)]
        for path in known:
            files.setdefault(os.path.normcase(Path(path).name), set()).add(path_key(path))
        self.names = {
            Path(str(row["source_path"])).name: Path(self.paths[path_key(row["source_path"])]).name
            for row in renamed
            if len(files[os.path.normcase(Path(str(row["source_path"])).name)]) == 1
        }

    def _list(self, value: str) -> str:
        separator = "|" if "|" in value else ";"
        parts = [part.strip() for part in value.split(separator)]
        new = [self.names.get(part, part) for part in parts]
        if new == parts:
            return value
        return (" | " if separator == "|" else "; ").join(new)

    def _cell(self, header: str, value: str, row: dict[str, object]) -> str:
        if _is_path(value) and path_key(value) in self.paths:
            return self.paths[path_key(value)]
        if header in OWN_NAME_HEADERS:
            own = row.get(OWN_NAME_HEADERS[header])
            if _is_path(own) and path_key(own) in self.paths and value == Path(own).name:
                return Path(self.paths[path_key(own)]).name
        elif header in OTHER_NAME_HEADERS:
            return self.names.get(value, value)
        elif header in NAME_LIST_HEADERS:
            return self._list(value)
        return value

    def apply(self, wb) -> bool:
        changed = False
        for ws in wb.worksheets:
            headers = _build_header_map(ws)
            for row_idx in range(2, ws.max_row + 1):
                before = {h: ws.cell(row=row_idx, column=col).value for h, col in headers.items()}
                for header, value in before.items():
                    if header in USER_EDIT_HEADERS or not isinstance(value, str) or not value:
                        continue
                    new_value = self._cell(header, value, before)
                    if new_value != value:
                        ws.cell(row=row_idx, column=headers[header]).value = new_value
                        changed = True
        return changed


def _result_row(wb, result: dict[str, object], path_now: object):
    """The sheet, row number and header map a result came from. None if that row holds another file now."""
    sheet_name = safe_text(result.get("sheet"))
    row_idx = int(result.get("row") or 0)
    if sheet_name not in wb.sheetnames or row_idx < 2:
        return None
    ws = wb[sheet_name]
    headers = _build_header_map(ws)
    # The user may have sorted or added rows while a long run was going on.
    column = headers.get("file_path") or headers.get("source_file_path")
    path = ws.cell(row=row_idx, column=column).value if column else None
    moved = _is_path(path) and path_key(path) != path_key(str(path_now))
    for header, wanted in (("segment_start_s", result.get("start_s")), ("segment_end_s", result.get("end_s"))):
        # "start", "end" and formulas have no number to compare.
        found = coerce_seconds(ws.cell(row=row_idx, column=headers[header]).value) if header in headers else None
        moved = moved or (found is not None and wanted is not None and abs(found - wanted) > 0.1)
    if moved:
        print(f"[workflow] {sheet_name} row {row_idx} has changed since the run started, so it was not marked done. "
              f"It was {path_now}.", flush=True)
        return None
    return ws, row_idx, headers


def _set_cell(ws, row_idx: int, headers: dict[str, int], header: str, value: str) -> None:
    if header in headers:
        ws.cell(row=row_idx, column=headers[header]).value = value


def update_after_renames(workbook_path: str, results: list[dict[str, object]]) -> None:
    """Follow the renames in the workbook and in the mode reports beside it."""
    renamed = [row for row in results if row.get("status") == "renamed"]
    if not renamed:
        return
    book = Path(workbook_path)
    paths = [book] + [p for p in (book.with_name(f"dedupe_{m}.xlsx") for m in MODE_REPORTS) if p.exists()]
    follow = _Renamed(renamed, [openpyxl.load_workbook(p, data_only=False) for p in paths])

    def follow_and_mark_done(wb: openpyxl.Workbook) -> bool:
        follow.apply(wb)
        for row in renamed:
            path_now = follow.paths[path_key(row["source_path"])]
            found = _result_row(wb, row, path_now)
            if found:
                _set_cell(*found, "execution_status", "done")
                _set_cell(*found, "file_path", path_now)
                _set_cell(*found, "file_name", Path(path_now).name)
        return True

    failures: list[Exception] = []
    for path in paths:
        # One locked file must not leave the others still using the old names.
        try:
            _change_workbook(path, follow_and_mark_done if path == book else follow.apply)
        except OSError as exc:
            print(f"[workflow] {path} was not updated with the new names: {exc}", flush=True)
            failures.append(exc)
    if failures:
        raise failures[0]


def mark_done(workbook_path: str, results: list[dict[str, object]], status: str) -> None:
    """Set execution_status to done on the rows whose result has this status."""
    finished = [row for row in results if row.get("status") == status]
    if not finished:
        return

    def change(wb: openpyxl.Workbook) -> bool:
        for row in finished:
            found = _result_row(wb, row, row["source_path"])
            if found:
                _set_cell(*found, "execution_status", "done")
        return True

    _change_workbook(workbook_path, change)


def ensure_edit_plan_sheet(workbook_path: str) -> None:
    """Give the user an Edit_Plan sheet with every column, leaving what is there in place."""
    def change(wb: openpyxl.Workbook) -> bool:
        ws = wb["Edit_Plan"] if "Edit_Plan" in wb.sheetnames else wb.create_sheet("Edit_Plan")
        present = _build_header_map(ws)
        missing = [column for column in EDIT_PLAN_SHEET_COLUMNS if column not in present]
        last = max(present.values(), default=0)
        for col_idx, header in enumerate(missing, start=last + 1):
            ws.cell(row=1, column=col_idx).value = header
        return bool(missing)

    _change_workbook(workbook_path, change)
