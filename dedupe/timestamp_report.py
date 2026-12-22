"""Read the per-file date report used by consolidation."""

from __future__ import annotations

import os

import pandas as pd
from openpyxl import load_workbook

from dedupe.hash_store import VideoHashStore
from dedupe.report_files import backup_reports
from dedupe.settings import REPORTS_DIR, TIMESTAMP_SUMMARY_VERSION
from dedupe.text import normalize_col_name, safe_text_cell
from dedupe.timestamps import summarize_osd_candidates, timestamp_summary_differs
from dedupe.video_files import normalize_path


def _refresh_timestamp_report_from_cache(
    report_path: str,
    *,
    paths: list[str] | None = None,
) -> int:
    """
    Refresh stale month/year summary fields in dedupe_timestamps.xlsx from cached OCR
    candidates, without rescanning video frames.

    This is intentionally summary-only: it preserves the original OCR candidate data and
    simply reapplies the current summarization logic when cache/report summaries are old.
    """
    if not report_path or not os.path.exists(report_path):
        return 0

    wanted_norms = {normalize_path(p) for p in (paths or []) if isinstance(p, str) and p.strip()}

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
        if wanted_norms and normalize_path(path_str) not in wanted_norms:
            continue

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


def remux_segment_summary(
    seg_status: str,
    seg_len_s: float,
    uncertain_overlap_s: float,
) -> str:
    def _fmt(seconds: float) -> str:
        total = max(0, int(round(float(seconds))))
        h = total // 3600
        m = (total % 3600) // 60
        s = total % 60
        return f"{h:d}:{m:02d}:{s:02d}"

    seg_len_s = max(0.0, float(seg_len_s))
    uncertain_overlap_s = max(0.0, min(seg_len_s, float(uncertain_overlap_s)))
    if seg_len_s <= 0.0:
        return "snippet: empty interval"
    if seg_status == "definite_unique":
        return f"snippet: definite unique; duration {_fmt(seg_len_s)}"
    if seg_status == "borderline_maybe_match":
        return (
            f"snippet: borderline maybe match; duration {_fmt(seg_len_s)}; "
            f"borderline across entire snippet"
        )
    if seg_status == "uncertain_unresolved":
        return (
            f"snippet: unresolved/uncertain; duration {_fmt(seg_len_s)}; "
            f"no confirmed B-side location"
        )
    uncertain_pct = 100.0 * (uncertain_overlap_s / seg_len_s) if seg_len_s > 0.0 else 0.0
    return (
        f"snippet: mixed unique and borderline; duration {_fmt(seg_len_s)}; "
        f"borderline in ~{uncertain_pct:.1f}% of snippet"
    )


def load_timestamp_metadata_from_report(timestamp_report_path: str | None) -> dict[str, dict]:
    timestamp_map: dict[str, dict] = {}
    ts_path = timestamp_report_path
    if ts_path is None:
        default_ts_path = os.path.join(REPORTS_DIR, "dedupe_timestamps.xlsx")
        if os.path.exists(default_ts_path):
            ts_path = default_ts_path
    if not ts_path or (not os.path.exists(ts_path)):
        return timestamp_map
    try:
        _refresh_timestamp_report_from_cache(ts_path)
        ts_df = pd.read_excel(ts_path)
        if ts_df.empty:
            return timestamp_map
        cols_norm = {normalize_col_name(c): c for c in ts_df.columns}
        c_path = cols_norm.get("file_path") or cols_norm.get("file") or cols_norm.get("path")
        c_start = cols_norm.get("osd_month_year_start")
        c_end = cols_norm.get("osd_month_year_end")
        c_span = cols_norm.get("osd_month_year_span_months")
        c_hits = cols_norm.get("osd_candidate_hits") or cols_norm.get("ym_hits")
        c_status = cols_norm.get("status")
        c_out = cols_norm.get("osd_out_of_order_in_video")

        def _to_int_safe(v) -> int:
            num = pd.to_numeric(v, errors="coerce")
            if pd.isna(num):
                return 0
            try:
                return int(num)
            except Exception:
                return 0

        if not (c_path and c_start and c_end):
            print(
                f"[consolidate] warning: timestamp report missing required columns in {ts_path}",
                flush=True,
            )
            return timestamp_map

        for _, row in ts_df.iterrows():
            p = row.get(c_path)
            if not isinstance(p, str) or not p.strip():
                continue
            norm = normalize_path(p)
            timestamp_map[norm] = {
                "start": str(row.get(c_start, "") or ""),
                "end": str(row.get(c_end, "") or ""),
                "span_months": _to_int_safe(row.get(c_span)) if c_span else 0,
                "hits": _to_int_safe(row.get(c_hits)) if c_hits else 0,
                "status": str(row.get(c_status, "") or "") if c_status else "",
                "out_of_order": bool(row.get(c_out, False)) if c_out else False,
            }
    except Exception as e:
        print(f"[consolidate] warning: failed reading timestamp report {ts_path}: {e}", flush=True)
    return timestamp_map
