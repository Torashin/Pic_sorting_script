"""Read the per-file date report used by consolidation."""

from __future__ import annotations

import os
from typing import NamedTuple

import pandas as pd
from openpyxl import load_workbook

from dedupe.hash_store import VideoHashStore
from dedupe.report_files import backup_reports
from dedupe.settings import REPORTS_DIR, TIMESTAMP_SUMMARY_VERSION
from dedupe.text import normalize_col_name, safe_text_cell
from dedupe.timestamps import summarize_osd_candidates, timestamp_summary_differs
from dedupe.video_files import normalize_path


def _refresh_timestamp_report_from_cache(report_path: str) -> int:
    """
    Refresh stale month/year summary fields in dedupe_timestamps.xlsx from cached OCR
    candidates, without rescanning video frames.

    This is intentionally summary-only: it preserves the original OCR candidate data and
    simply reapplies the current summarization logic when cache/report summaries are old.
    """
    if not report_path or not os.path.exists(report_path):
        return 0

    try:
        wb = load_workbook(report_path)
    except Exception as e:
        print(f"[timestamps] warning: failed opening timestamp report {report_path}: {e}", flush=True)
        return 0

    ws = wb["Duplicates"] if "Duplicates" in wb.sheetnames else wb.active
    headers = {
        normalize_col_name(cell.value): idx
        for idx, cell in enumerate(ws[1], start=1)
        if cell.value is not None
    }
    c_path = headers.get("file_path") or headers.get("file") or headers.get("path")
    if not c_path:
        return 0

    field_to_col = {
        "osd_month_year_start": headers.get("osd_month_year_start"),
        "osd_month_year_end": headers.get("osd_month_year_end"),
        "osd_month_year_first_in_video": headers.get("osd_month_year_first_in_video"),
        "osd_month_year_last_in_video": headers.get("osd_month_year_last_in_video"),
        "osd_month_year_span_months": headers.get("osd_month_year_span_months"),
        "osd_out_of_order_in_video": headers.get("osd_out_of_order_in_video"),
        "osd_unique_month_year_count": headers.get("osd_unique_month_year_count"),
        "osd_top_month_year_counts": headers.get("osd_top_month_year_counts"),
        "osd_candidate_hits": headers.get("osd_candidate_hits") or headers.get("ym_hits"),
        "status": headers.get("status"),
    }

    vhs = VideoHashStore()
    changed_rows = 0

    for row_idx in range(2, ws.max_row + 1):
        path_cell = ws.cell(row=row_idx, column=c_path).value
        if not isinstance(path_cell, str) or not path_cell.strip():
            continue
        path_str = path_cell.strip()

        entry = vhs._data.get(path_str) or {}
        cached = entry.get("osd_dates") if isinstance(entry, dict) else None
        if not isinstance(cached, dict):
            continue
        data_existing = dict(cached.get("data", {}) or {})
        candidates_existing = data_existing.get("candidates", []) or []
        if not candidates_existing:
            continue

        refreshed = summarize_osd_candidates(candidates_existing)
        refreshed["summary_version"] = int(TIMESTAMP_SUMMARY_VERSION)

        row_changed = False
        for field, col_idx in field_to_col.items():
            if not col_idx:
                continue
            if field == "osd_candidate_hits":
                new_value = int(refreshed.get("osd_candidate_hits", len(candidates_existing)) or 0)
            elif field == "status":
                new_value = safe_text_cell(data_existing.get("status", "") or refreshed.get("status", ""))
            elif field in {"osd_month_year_span_months", "osd_unique_month_year_count"}:
                new_value = int(refreshed.get(field, 0) or 0)
            elif field == "osd_out_of_order_in_video":
                new_value = bool(refreshed.get(field, False))
            else:
                new_value = safe_text_cell(refreshed.get(field, ""))

            current_value = ws.cell(row=row_idx, column=col_idx).value
            if current_value != new_value:
                ws.cell(row=row_idx, column=col_idx).value = new_value
                row_changed = True

        if timestamp_summary_differs(data_existing, refreshed):
            data_existing.update(refreshed)
            cached["data"] = data_existing
            entry["osd_dates"] = cached
            vhs._data[path_str] = entry
            vhs._dirty = True
            row_changed = True

        if row_changed:
            changed_rows += 1

    if vhs._dirty:
        try:
            vhs.save_if_dirty()
        except Exception as e:
            print(f"[timestamps] warning: failed saving refreshed timestamp cache: {e}", flush=True)

    if changed_rows:
        try:
            if os.path.exists(report_path):
                backup_reports([report_path], label="refresh")
            wb.save(report_path)
        except Exception as e:
            print(f"[timestamps] warning: failed saving refreshed timestamp report {report_path}: {e}", flush=True)
            return 0
        print(
            f"[timestamps] refreshed report summaries from cache: {changed_rows} row(s)",
            flush=True,
        )

    return changed_rows


class TapeDates(NamedTuple):
    """The dates read off one tape's picture."""
    start: str = ""
    end: str = ""
    span_months: int = 0
    hits: int = 0
    out_of_order: bool = False


NO_DATES = TapeDates()


def load_tape_dates(report_path: str | None) -> dict[str, TapeDates]:
    """Read the timestamp report as {normalised path: dates}."""
    if report_path is None:
        report_path = os.path.join(REPORTS_DIR, "dedupe_timestamps.xlsx")
    if not os.path.exists(report_path):
        return {}
    dates: dict[str, TapeDates] = {}
    try:
        _refresh_timestamp_report_from_cache(report_path)
        df = pd.read_excel(report_path)
        cols = {normalize_col_name(c): c for c in df.columns}
        c_path = cols.get("file_path") or cols.get("file") or cols.get("path")
        c_start = cols.get("osd_month_year_start")
        c_end = cols.get("osd_month_year_end")
        c_span = cols.get("osd_month_year_span_months")
        c_hits = cols.get("osd_candidate_hits") or cols.get("ym_hits")
        c_order = cols.get("osd_out_of_order_in_video")
        if not (c_path and c_start and c_end):
            print(f"[consolidate] warning: timestamp report missing required columns in {report_path}", flush=True)
            return {}
        for _, row in df.iterrows():
            path = row[c_path]
            if isinstance(path, str) and path.strip():
                dates[normalize_path(path)] = TapeDates(
                    start=str(row[c_start] or ""),
                    end=str(row[c_end] or ""),
                    span_months=_whole_number(row.get(c_span)),
                    hits=_whole_number(row.get(c_hits)),
                    out_of_order=bool(row.get(c_order, False)),
                )
    except Exception as e:
        print(f"[consolidate] warning: failed reading timestamp report {report_path}: {e}", flush=True)
    return dates


def _whole_number(value) -> int:
    number = pd.to_numeric(value, errors="coerce")
    return 0 if pd.isna(number) else int(number)
