"""Writing the results of an applied run back into the workbook."""

from __future__ import annotations

import os
from pathlib import Path

import openpyxl

from dedupe.workbook_state import EDIT_PLAN_SHEET_COLUMNS
from workflow.cells import path_key, safe_text
from workflow.save import save_workbook

USER_EDIT_HEADERS = {"notes", "proposed_new_name", "proposed_output_name"}
# A file's own name, next to the column holding its path.
OWN_NAME_HEADERS = {"file_name": "file_path", "file_a_name": "source_file_path", "source_file_name": "source_file_path"}
# Bare names of other files, which can only be followed when no two files share them.
OTHER_NAME_HEADERS = {"file_a", "file_b", "file_b_1", "file_b_2", "borderline_maybe_file_b_name"}
NAME_LIST_HEADERS = {"matched_file_names", "matched_file_a_names", "matched_file_b_names"}
# Written by the scans next to the consolidated workbook; a rebuild reads them.
MODE_REPORTS = ("anchors", "legacy", "audio", "timeline", "timestamps")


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
        self.paths = {path_key(row["source_path"]): str(row["target_path"]) for row in renamed}
        files: dict[str, set[str]] = {}
        known = [str(row["source_path"]) for row in renamed]
        known += [v for wb in workbooks for ws in wb.worksheets for values in ws.values for v in values if _is_path(v)]
        for path in known:
            files.setdefault(os.path.normcase(Path(path).name), set()).add(path_key(path))
        self.names = {
            Path(str(row["source_path"])).name: Path(str(row["target_path"])).name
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


def _result_row(wb, result: dict[str, object]):
    """The sheet, row number and header map a result came from, or None."""
    sheet_name = safe_text(result.get("sheet"))
    row_idx = int(result.get("row") or 0)
    if sheet_name not in wb.sheetnames or row_idx < 2:
        return None
    ws = wb[sheet_name]
    return ws, row_idx, _build_header_map(ws)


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
    workbooks = [openpyxl.load_workbook(p, data_only=False) for p in paths]
    follow = _Renamed(renamed, workbooks)

    failures: list[Exception] = []
    for path, wb in zip(paths, workbooks, strict=True):
        changed = follow.apply(wb)
        if path == book:
            for row in renamed:
                found = _result_row(wb, row)
                if found:
                    _set_cell(*found, "execution_status", "done")
                    _set_cell(*found, "file_path", str(row["target_path"]))
                    _set_cell(*found, "file_name", Path(str(row["target_path"])).name)
        elif not changed:
            continue
        # One locked file must not leave the others still using the old names.
        try:
            save_workbook(path, wb)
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
    wb = openpyxl.load_workbook(workbook_path, data_only=False)
    for row in finished:
        found = _result_row(wb, row)
        if found:
            _set_cell(*found, "execution_status", "done")
    save_workbook(Path(workbook_path), wb)


def ensure_edit_plan_sheet(workbook_path: str) -> None:
    wb = openpyxl.load_workbook(workbook_path, data_only=False)
    rows: list[list[object]] = []
    if "Edit_Plan" in wb.sheetnames:
        ws = wb["Edit_Plan"]
        existing_headers = [ws.cell(row=1, column=i).value for i in range(1, ws.max_column + 1)]
        if [safe_text(h) for h in existing_headers] == list(EDIT_PLAN_SHEET_COLUMNS):
            return
        # Preserve existing cell values by rebuilding the sheet with the canonical header order.
        header_map = {str(h): idx + 1 for idx, h in enumerate(existing_headers) if h is not None}
        for row_idx in range(2, ws.max_row + 1):
            values = [
                ws.cell(row=row_idx, column=header_map[col]).value if col in header_map else ""
                for col in EDIT_PLAN_SHEET_COLUMNS
            ]
            if any(v not in (None, "") for v in values):
                rows.append(values)
        del wb["Edit_Plan"]
    ws = wb.create_sheet("Edit_Plan")
    for col_idx, header in enumerate(EDIT_PLAN_SHEET_COLUMNS, start=1):
        ws.cell(row=1, column=col_idx).value = header
    for row_idx, values in enumerate(rows, start=2):
        for col_idx, value in enumerate(values, start=1):
            ws.cell(row=row_idx, column=col_idx).value = value
    save_workbook(Path(workbook_path), wb)
