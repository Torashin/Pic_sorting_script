"""Writing the results of an applied run back into the workbook."""

from __future__ import annotations

from pathlib import Path

import openpyxl
import PySimpleGUI as sg

from dedupe.report_files import backup_reports
from dedupe.workbook_state import EDIT_PLAN_SHEET_COLUMNS
from workflow.cells import safe_text

WORKBOOK_USER_EDIT_HEADERS = {"notes", "proposed_new_name", "proposed_output_name"}
WORKBOOK_PATH_HEADERS = {"file_path", "source_file_path"}
WORKBOOK_DIRECT_NAME_HEADERS = {"file_name", "file_a", "file_b", "file_a_name", "borderline_maybe_file_b_name"}
WORKBOOK_NAME_LIST_HEADERS = {"matched_file_names", "matched_file_a_names", "matched_file_b_names"}


def _build_header_map(ws) -> dict[str, int]:
    out: dict[str, int] = {}
    for col_idx in range(1, ws.max_column + 1):
        header = safe_text(ws.cell(row=1, column=col_idx).value)
        if header:
            out[header] = col_idx
    return out


def _replace_list_member(text: str, old_name: str, new_name: str) -> str:
    if not text or not old_name or old_name == new_name:
        return text
    parts = [part.strip() for part in text.split(";")]
    changed = False
    for i, part in enumerate(parts):
        if part == old_name:
            parts[i] = new_name
            changed = True
    return "; ".join(parts) if changed else text


def _save_workbook(path: Path, wb: openpyxl.Workbook, *, backup_label: str) -> None:
    prewrite_backup_done = False
    refresh_backup_before_retry = False
    while True:
        try:
            if not prewrite_backup_done and path.exists():
                backup_reports([str(path)], label=backup_label)
                prewrite_backup_done = True
            if refresh_backup_before_retry and path.exists():
                backup_reports([str(path)], label="retry")
                refresh_backup_before_retry = False
            wb.save(path)
            return
        except PermissionError:
            choice = sg.popup_yes_no(
                f"Can't write to file:\n{path}\n\nIt might be open in Excel.\n\nRetry?",
                title="Workflow Save Failed",
                keep_on_top=True,
            )
            if choice != "Yes":
                raise PermissionError(f"Can't write workbook {path}. It may be open in Excel.")
            refresh_backup_before_retry = True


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
    renamed = [row for row in results if row.get("status") == "renamed"]
    if not renamed:
        return
    wb = openpyxl.load_workbook(workbook_path, data_only=False)
    rename_specs: list[tuple[str, str, str, str]] = []
    for row in renamed:
        source_path = safe_text(row.get("source_path"))
        target_path = safe_text(row.get("target_path"))
        if not source_path or not target_path:
            continue
        rename_specs.append((source_path, target_path, Path(source_path).name, Path(target_path).name))
        found = _result_row(wb, row)
        if found:
            _set_cell(*found, "execution_status", "done")
            _set_cell(*found, "file_path", target_path)
            _set_cell(*found, "file_name", Path(target_path).name)

    for ws in wb.worksheets:
        headers = _build_header_map(ws)
        for row_idx in range(2, ws.max_row + 1):
            for header, col_idx in headers.items():
                if header in WORKBOOK_USER_EDIT_HEADERS:
                    continue
                cell = ws.cell(row=row_idx, column=col_idx)
                value = cell.value
                if not isinstance(value, str) or not value:
                    continue
                new_value = value
                for old_path, new_path, old_name, new_name in rename_specs:
                    if header in WORKBOOK_PATH_HEADERS:
                        if new_value == old_path:
                            new_value = new_path
                    elif header in WORKBOOK_DIRECT_NAME_HEADERS:
                        if new_value == old_name:
                            new_value = new_name
                    elif header in WORKBOOK_NAME_LIST_HEADERS:
                        new_value = _replace_list_member(new_value, old_name, new_name)
                if new_value != value:
                    cell.value = new_value

    _save_workbook(Path(workbook_path), wb, backup_label="workflow")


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
    _save_workbook(Path(workbook_path), wb, backup_label="workflow")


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
    _save_workbook(Path(workbook_path), wb, backup_label="workflow")
