"""Excel output, report backups and lookup of earlier reports."""

from __future__ import annotations

import datetime
import glob
import os
import platform
import subprocess
import time
from pathlib import Path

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


def export_excel(df: pd.DataFrame, path: str):
    """
    Write a single-sheet Excel file with bold headers, frozen top row,
    sane column widths, and simple number formatting.
    """
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    refresh_backup_before_retry = False
    while True:
        try:
            if refresh_backup_before_retry and os.path.exists(path):
                backup_reports([path], label="retry")
                refresh_backup_before_retry = False
            with ExcelWriter(path, engine="openpyxl") as writer:
                df.to_excel(writer, index=False, sheet_name="Duplicates")
                ws = writer.sheets["Duplicates"]
                format_excel_sheet(df, ws)
            break
        except PermissionError:
            choice = sg.popup_yes_no(
                f"Can't write to file:\n{path}\n\nIt might be open in Excel.\n\nRetry?",
                title="Export Failed",
                keep_on_top=True
            )
            if choice != 'Yes':
                print(f"Export to {path} aborted by user.")
                break
            refresh_backup_before_retry = True
        except Exception as e:
            sg.popup_error(f"Unexpected error while exporting:\n{e}", title="Export Failed", keep_on_top=True)
            break


def infer_mode_from_path(path: str) -> str:
    stem = Path(path).stem.lower()
    if stem.startswith("dedupe_"):
        stem = stem[len("dedupe_"):]
    # Keep letters/numbers/underscore only for clean column names.
    out = []
    for ch in stem:
        out.append(ch if (ch.isalnum() or ch == "_") else "_")
    return "".join(out) or "report"


def sanitize_mode_name(mode: str) -> str:
    mode = (mode or "").strip().lower()
    out = []
    for ch in mode:
        out.append(ch if (ch.isalnum() or ch == "_") else "_")
    return "".join(out) or "report"


def backup_reports(report_paths: list[str], *, label: str = "") -> dict[str, str]:
    """
    Move existing reports into reports/archive/backups with a stable naming scheme so reruns
    don't overwrite old outputs.
    Returns {original_path: backup_path}.
    """
    backups: dict[str, str] = {}
    stamp = time.strftime("%Y%m%d_%H%M%S")
    backup_dir = os.path.join(REPORTS_DIR, "archive", "backups")
    os.makedirs(backup_dir, exist_ok=True)
    label_clean = "".join(ch if (ch.isalnum() or ch in ("-", "_")) else "_" for ch in str(label or ""))
    label_clean = label_clean.strip("_")
    label_suffix = f"__{label_clean}" if label_clean else ""
    for path in report_paths:
        if not path:
            continue
        if not os.path.exists(path):
            continue
        base_name = os.path.basename(path)
        stem, ext = os.path.splitext(base_name)
        dst = os.path.join(backup_dir, f"{stem}__{stamp}{label_suffix}{ext}")
        n = 2
        while os.path.exists(dst):
            dst = os.path.join(backup_dir, f"{stem}__{stamp}{label_suffix}__{n}{ext}")
            n += 1
        try:
            os.replace(path, dst)
            backups[path] = dst
            print(f"[reports] backup: {path} -> {dst}", flush=True)
        except Exception as e:
            print(f"[reports] backup failed for {path}: {e}", flush=True)
    return backups


def _latest_archived_report_for(canonical_report_path: str) -> str | None:
    """
    Return the newest archived backup for a canonical report path, or None.
    Example canonical path: reports/dedupe_timeline.xlsx
    Archived layout: reports/archive/backups/dedupe_timeline__YYYYMMDD_HHMMSS*.xlsx
    """
    try:
        stem = Path(canonical_report_path).stem
    except Exception:
        return None
    backup_dir = os.path.join(REPORTS_DIR, "archive", "backups")
    pattern = os.path.join(backup_dir, f"{stem}__*.xlsx")
    candidates = [p for p in glob.glob(pattern) if os.path.isfile(p)]
    if not candidates:
        return None
    return max(candidates, key=os.path.getmtime)


def resolve_report_path(canonical_report_path: str) -> tuple[str | None, bool]:
    """
    Resolve a report path with archive fallback.
    Returns (resolved_path_or_none, used_archive_fallback).
    """
    if os.path.exists(canonical_report_path):
        return canonical_report_path, False
    archived = _latest_archived_report_for(canonical_report_path)
    if archived and os.path.exists(archived):
        return archived, True
    return None, False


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
