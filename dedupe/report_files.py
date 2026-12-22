"""Excel output, report backups and lookup of earlier reports."""

from __future__ import annotations

import datetime
import glob
import os
import platform
import shutil
import subprocess
import time
from pathlib import Path
from typing import Callable

import numpy as np
import pandas as pd
import PySimpleGUI as sg
from openpyxl.styles import Font, numbers
from openpyxl.utils import get_column_letter
from pandas import ExcelWriter

from dedupe.settings import REPORTS_DIR


def format_excel_sheet(df: pd.DataFrame, ws) -> None:
    """Apply header styles, frozen panes, column widths, and number formats."""
    # Header styling
    for cell in ws[1]:
        cell.font = Font(bold=True)
    ws.freeze_panes = "A2"

    # Column widths + number formats
    duration_display_cols: set[str] = set()
    for col in df.columns:
        col_norm = str(col).strip().lower()
        if not col_norm.endswith("_s"):
            continue
        series = pd.to_numeric(df[col], errors="coerce").replace([np.inf, -np.inf], np.nan).dropna()
        if series.empty:
            duration_display_cols.add(col_norm)
            continue
        if float(series.min()) >= 0.0:
            duration_display_cols.add(col_norm)
    for idx, col in enumerate(df.columns, start=1):
        col_norm = str(col).strip().lower()
        max_len = df[col].astype(str).map(len).max() if not df.empty else 0
        width = max(len(col), max_len) + 2
        if col_norm in duration_display_cols:
            width = max(width, 14)
        ws.column_dimensions[get_column_letter(idx)].width = width

        if col_norm in duration_display_cols:
            fmt = "[h]:mm:ss"
        elif "file_a" in col.lower() or "file_b" in col.lower():
            fmt = numbers.FORMAT_GENERAL
        elif "%" in col:
            fmt = numbers.FORMAT_PERCENTAGE_00
        else:
            fmt = numbers.FORMAT_NUMBER_00
        if col_norm in duration_display_cols:
            for row_idx, raw_value in enumerate(df[col].tolist(), start=2):
                cell = ws.cell(row=row_idx, column=idx)
                try:
                    if raw_value in ("", None):
                        pass
                    elif isinstance(raw_value, datetime.timedelta):
                        cell.value = float(raw_value.total_seconds()) / 86400.0
                    elif isinstance(raw_value, pd.Timedelta):
                        cell.value = float(raw_value.total_seconds()) / 86400.0
                    else:
                        num = pd.to_numeric(raw_value, errors="coerce")
                        if not pd.isna(num):
                            cell.value = float(num) / 86400.0
                except Exception:
                    pass
                cell.number_format = fmt
        else:
            for cell in ws[get_column_letter(idx)][1:]:
                cell.number_format = fmt


def _copy_to_backups(path: str, label: str) -> str:
    backup_dir = os.path.join(REPORTS_DIR, "archive", "backups")
    os.makedirs(backup_dir, exist_ok=True)
    stem, ext = os.path.splitext(os.path.basename(path))
    stem = f"{stem}__{time.strftime('%Y%m%d_%H%M%S')}" + (f"__{label}" if label else "")
    copy = os.path.join(backup_dir, f"{stem}{ext}")
    n = 2
    while os.path.exists(copy):
        copy = os.path.join(backup_dir, f"{stem}__{n}{ext}")
        n += 1
    shutil.copy2(path, copy)
    return copy


class WorkbookChanged(RuntimeError):
    """The user saved the workbook after it was read, so replacing it would drop their changes."""


def file_state(path: str) -> tuple[int, int] | None:
    """Changes whenever the file is saved. None if there is no file."""
    try:
        stat = os.stat(path)
    except FileNotFoundError:
        return None
    return stat.st_mtime_ns, stat.st_size


def _swap_in(new_path: str, path: str, label: str, read_state: tuple[int, int] | None) -> None:
    if not os.path.exists(path):
        os.replace(new_path, path)
        return
    if read_state and file_state(path) != read_state:
        raise WorkbookChanged(f"{path} was saved by someone else meanwhile, so it was left as it is. Run again.")
    backup = _copy_to_backups(path, label)
    try:
        os.replace(new_path, path)
    except OSError:
        # The old workbook is still in place, and a retry makes a fresh copy of it.
        os.remove(backup)
        raise
    print(f"[reports] backup: {path} -> {backup}", flush=True)


def replace_workbook(
    path: str,
    write: Callable[[str], None],
    *,
    backup_label: str = "",
    read_state: tuple[int, int] | None = None,
) -> None:
    """
    Write a workbook beside the old one, then back up the old one and swap.

    A failure at any step leaves the old workbook as it was. Raises if the old
    workbook stays locked and the user gives up. With read_state, the file_state from
    before the old workbook was read, raises WorkbookChanged if it was saved since.
    """
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    root, ext = os.path.splitext(path)
    unfinished = f"{root}.unfinished{ext}"
    try:
        write(unfinished)
        while True:
            try:
                return _swap_in(unfinished, path, backup_label, read_state)
            except PermissionError as e:
                choice = sg.popup_yes_no(
                    f"Can't write to file:\n{path}\n\nIt might be open in Excel.\n\nRetry?",
                    title="Export Failed",
                    keep_on_top=True,
                )
                if choice != "Yes":
                    raise PermissionError(f"{path} was not written. Close it in Excel and run again.") from e
    finally:
        if os.path.exists(unfinished):
            os.remove(unfinished)


def write_sheets(path: str, sheets: dict[str, pd.DataFrame]) -> None:
    """Write formatted sheets to a new workbook."""
    with ExcelWriter(path, engine="openpyxl") as writer:
        for name, df in sheets.items():
            df.to_excel(writer, index=False, sheet_name=name)
            format_excel_sheet(df, writer.sheets[name])


def export_excel(df: pd.DataFrame, path: str) -> None:
    """Write a formatted single-sheet workbook. The file it replaces goes to the backups folder."""
    replace_workbook(path, lambda new_path: write_sheets(new_path, {"Duplicates": df}))


def infer_mode_from_path(path: str) -> str:
    stem = Path(path).stem.lower()
    if stem.startswith("dedupe_"):
        stem = stem[len("dedupe_"):]
    # Keep letters/numbers/underscore only for clean column names.
    out = []
    for ch in stem:
        out.append(ch if (ch.isalnum() or ch == "_") else "_")
    return "".join(out) or "report"


def archived_copies(report_path: str) -> list[str]:
    """Backups of a report, newest first."""
    stem = glob.escape(Path(report_path).stem)
    found = glob.glob(os.path.join(REPORTS_DIR, "archive", "backups", f"{stem}__*.xlsx"))
    return sorted(found, key=os.path.getmtime, reverse=True)


def resolve_report_path(canonical_report_path: str) -> tuple[str | None, bool]:
    """
    Resolve a report path with archive fallback.
    Returns (resolved_path_or_none, used_archive_fallback).
    """
    if os.path.exists(canonical_report_path):
        return canonical_report_path, False
    archived = archived_copies(canonical_report_path)
    return (archived[0], True) if archived else (None, False)


def open_excel_file(path):
    """Open the Excel file with the OS default application (best-effort)."""
    try:
        if platform.system() == "Windows":
            os.startfile(path)  # type: ignore
        elif platform.system() == "Darwin":
            subprocess.call(["open", path])
        elif platform.system() == "Linux":
            subprocess.call(["xdg-open", path])
    except Exception as e:
        print(f"Could not open Excel file: {e}")
