"""Turn on-screen camcorder dates (OSD) into a date range per tape."""

from __future__ import annotations

import os
import tempfile
import time
from collections import Counter
from pathlib import Path

import cv2
import numpy as np

from camcorder_timestamp_ocr import (
    parse_timestamp_text,
    roi_likely_has_timestamp_text,
    timestamp_roi_tophat,
    winrt_ocr_text,
)
from dedupe.intervals import merge_intervals_simple
from dedupe.settings import (
    TIMESTAMP_BURST_MAX_WINDOWS,
    TIMESTAMP_BURST_MERGE_GAP_S,
    TIMESTAMP_BURST_STEP_S,
    TIMESTAMP_BURST_WINDOW_S,
    TIMESTAMP_MONTH_ONLY_INFER_NEARBY_S,
    TIMESTAMP_SUMMARY_CLUSTER_MAX_GAP_MONTHS,
    TIMESTAMP_SUMMARY_FIELDS,
    TIMESTAMP_SUMMARY_MIN_CLUSTER_SHARE,
    TIMESTAMP_SUMMARY_MIN_DISTINCT_MONTHS_FOR_ALT_CLUSTER,
    TIMESTAMP_SUMMARY_MIN_EVENT_SPAN_S_FOR_ALT_CLUSTER,
    TIMESTAMP_SUMMARY_VERSION,
    TIMESTAMP_YEAR_MAX,
    TIMESTAMP_YEAR_MIN,
)
from dedupe.text import month_year_index, month_year_str, safe_text_cell

def summarize_osd_candidates(candidates: list[dict]) -> dict:
    """
    Summarize parsed OSD date candidates from one video.
    Resolve one month-year per inferred timestamp event, then summarize those
    event-level dates. This is more robust than counting individual OCR frames:
    each on-screen timestamp appearance should represent one date even if some
    frames inside that burst are noisy or incomplete.
    """
    out = {
        "osd_month_year_start": "",
        "osd_month_year_end": "",
        "osd_month_year_first_in_video": "",
        "osd_month_year_last_in_video": "",
        "osd_month_year_span_months": 0,
        "osd_out_of_order_in_video": False,
        "osd_unique_month_year_count": 0,
        "osd_top_month_year_counts": "",
    }
    resolved_events = _resolve_osd_events(_parse_osd_hits(candidates or []))
    if not resolved_events:
        return out
    counts = Counter(ev["key"] for ev in resolved_events)
    retained_keys = _retained_months(resolved_events, counts)
    if not retained_keys:
        return out

    start_y, start_m = min(retained_keys, key=lambda k: month_year_index(k[0], k[1]))
    end_y, end_m = max(retained_keys, key=lambda k: month_year_index(k[0], k[1]))
    cluster_events = [ev for ev in resolved_events if ev["key"] in retained_keys]
    first_y, first_m = min(cluster_events, key=lambda ev: float(ev["t_first"]))["key"]
    last_y, last_m = max(cluster_events, key=lambda ev: float(ev["t_last"]))["key"]

    span_months = max(0, month_year_index(end_y, end_m) - month_year_index(start_y, start_m))
    out["osd_month_year_start"] = month_year_str(start_y, start_m)
    out["osd_month_year_end"] = month_year_str(end_y, end_m)
    out["osd_month_year_first_in_video"] = month_year_str(first_y, first_m)
    out["osd_month_year_last_in_video"] = month_year_str(last_y, last_m)
    out["osd_month_year_span_months"] = int(span_months)
    out["osd_out_of_order_in_video"] = (
        out["osd_month_year_first_in_video"] != out["osd_month_year_start"]
        or out["osd_month_year_last_in_video"] != out["osd_month_year_end"]
    )
    out["osd_unique_month_year_count"] = int(len(counts))
    top_parts = []
    for (y, m), n in counts.most_common(5):
        top_parts.append(f"{month_year_str(y, m)}x{int(n)}")
    out["osd_top_month_year_counts"] = "; ".join(top_parts)
    return out


def _parse_osd_hits(candidates: list[dict]) -> list[dict]:
    """Candidates with a usable month, in video order."""
    parsed_hits: list[dict] = []
    for c in candidates:
        try:
            m = int(c.get("month"))
            t = float(c.get("t_s", 0.0))
        except Exception:
            continue
        if m < 1 or m > 12:
            continue
        y_raw = c.get("year")
        year = None
        if y_raw is not None and y_raw != "":
            try:
                year = int(y_raw)
            except Exception:
                year = None
        parsed_hits.append({"t_s": t, "month": m, "year": year})

    parsed_hits.sort(key=lambda row: float(row["t_s"]))
    return parsed_hits


def _resolve_osd_events(parsed_hits: list[dict]) -> list[dict]:
    """One month-year per on-screen date appearance, inferring missing years."""
    global_full_rows = [
        (int(row["year"]), int(row["month"]), float(row["t_s"]))
        for row in parsed_hits
        if row.get("year") is not None
    ]
    global_year_counts = Counter(y for y, _m, _t in global_full_rows)
    dominant_year = None
    dominant_year_count = 0
    single_year = False
    if global_year_counts:
        dominant_year, dominant_year_count = global_year_counts.most_common(1)[0]
        dominant_year = int(dominant_year)
        dominant_year_count = int(dominant_year_count)
        single_year = len(global_year_counts) == 1

    event_gap_s = max(2.0, float(TIMESTAMP_BURST_STEP_S) * 1.5)
    events: list[list[dict]] = []
    for hit in parsed_hits:
        if not events:
            events.append([hit])
            continue
        prev_t = float(events[-1][-1]["t_s"])
        if float(hit["t_s"]) - prev_t <= event_gap_s:
            events[-1].append(hit)
        else:
            events.append([hit])

    resolved_events: list[dict] = []
    for event in events:
        event_full_rows = [
            (int(row["year"]), int(row["month"]), float(row["t_s"]))
            for row in event
            if row.get("year") is not None
        ]
        event_year_counts = Counter(y for y, _m, _t in event_full_rows)
        event_dominant_year = None
        if event_year_counts:
            event_dominant_year = int(event_year_counts.most_common(1)[0][0])

        resolved_rows: list[tuple[int, int, float, bool]] = []
        for row in event:
            month = int(row["month"])
            t_s = float(row["t_s"])
            year = row.get("year")
            inferred = False
            if year is None:
                inferred_year = None
                if event_dominant_year is not None:
                    inferred_year = int(event_dominant_year)
                elif global_full_rows:
                    nearest_row = min(global_full_rows, key=lambda r: abs(float(r[2]) - t_s))
                    if abs(float(nearest_row[2]) - t_s) <= float(TIMESTAMP_MONTH_ONLY_INFER_NEARBY_S):
                        inferred_year = int(nearest_row[0])
                    elif single_year or dominant_year_count >= max(3, int(round(0.8 * len(global_full_rows)))):
                        inferred_year = int(dominant_year)
                elif single_year and dominant_year is not None:
                    inferred_year = int(dominant_year)
                if inferred_year is None:
                    continue
                year = inferred_year
                inferred = True
            resolved_rows.append((int(year), month, t_s, inferred))

        if not resolved_rows:
            continue

        ym_counts = Counter((y, m) for y, m, _t, _inferred in resolved_rows)
        full_counts = Counter((y, m) for y, m, _t, inferred in resolved_rows if not inferred)
        best_key = max(
            ym_counts.keys(),
            key=lambda k: (
                int(ym_counts.get(k, 0)),
                int(full_counts.get(k, 0)),
                -month_year_index(k[0], k[1]),
            ),
        )
        resolved_events.append(
            {
                "key": best_key,
                "t_first": min(float(t) for _y, _m, t, _inf in resolved_rows),
                "t_last": max(float(t) for _y, _m, t, _inf in resolved_rows),
                "votes": int(ym_counts.get(best_key, 0)),
            }
        )
    return resolved_events


def _retained_months(resolved_events: list[dict], counts: Counter) -> set[tuple[int, int]]:
    """Month-years to report, without isolated misreads far from the rest."""
    use_keys = sorted(counts.keys(), key=lambda k: month_year_index(k[0], k[1]))
    cluster_gap = max(0, int(TIMESTAMP_SUMMARY_CLUSTER_MAX_GAP_MONTHS))
    ym_clusters: list[list[tuple[int, int]]] = []
    for key in use_keys:
        if not ym_clusters:
            ym_clusters.append([key])
            continue
        prev = ym_clusters[-1][-1]
        gap = month_year_index(key[0], key[1]) - month_year_index(prev[0], prev[1])
        if gap <= max(1, cluster_gap):
            ym_clusters[-1].append(key)
        else:
            ym_clusters.append([key])

    def _cluster_rows(cluster: list[tuple[int, int]]) -> list[dict]:
        cluster_keys = set(cluster)
        return [ev for ev in resolved_events if ev["key"] in cluster_keys]

    def _cluster_score(cluster: list[tuple[int, int]]) -> tuple[int, int, int, int]:
        first_idx = month_year_index(cluster[0][0], cluster[0][1])
        last_idx = month_year_index(cluster[-1][0], cluster[-1][1])
        total_votes = int(sum(counts.get(k, 0) for k in cluster))
        span = int(last_idx - first_idx)
        return (total_votes, span, len(cluster), -first_idx)

    cluster_infos = []
    for cluster in ym_clusters if ym_clusters else [use_keys]:
        rows = _cluster_rows(cluster)
        if not rows:
            continue
        total_votes = int(sum(counts.get(k, 0) for k in cluster))
        first_t = min(float(row["t_first"]) for row in rows)
        last_t = max(float(row["t_last"]) for row in rows)
        cluster_infos.append(
            {
                "cluster": list(cluster),
                "score": _cluster_score(cluster),
                "total_votes": total_votes,
                "distinct_months": int(len(cluster)),
                "event_span_s": max(0.0, last_t - first_t),
            }
        )
    if not cluster_infos:
        return set()
    dominant_info = max(cluster_infos, key=lambda info: info["score"])
    dominant_votes = max(1, int(dominant_info["total_votes"]))
    retained_clusters: list[list[tuple[int, int]]] = []
    for info in cluster_infos:
        cluster = list(info["cluster"])
        if info is dominant_info:
            retained_clusters.append(cluster)
            continue
        if int(info["distinct_months"]) >= int(TIMESTAMP_SUMMARY_MIN_DISTINCT_MONTHS_FOR_ALT_CLUSTER):
            retained_clusters.append(cluster)
            continue
        if (
            float(info["event_span_s"]) >= float(TIMESTAMP_SUMMARY_MIN_EVENT_SPAN_S_FOR_ALT_CLUSTER)
            and (float(info["total_votes"]) / float(dominant_votes)) >= float(TIMESTAMP_SUMMARY_MIN_CLUSTER_SHARE)
        ):
            retained_clusters.append(cluster)
            continue
    retained_keys = {k for cluster in retained_clusters for k in cluster}
    if not retained_keys:
        retained_keys = set(dominant_info["cluster"])
    return retained_keys


def build_timestamp_burst_windows(
    hit_times: list[float],
    *,
    scan_start_s: float,
    scan_end_s: float,
    coarse_step_s: float,
) -> list[tuple[float, float]]:
    """
    Build local dense-scan windows around coarse OCR hits.
    Nearby windows are merged aggressively so burst mode behaves like a small
    number of streaming reads instead of many tiny FFmpeg seeks.
    """
    if not hit_times:
        return []
    burst_window_s = max(0.5, float(TIMESTAMP_BURST_WINDOW_S), float(coarse_step_s))
    burst_step_s = max(0.25, float(TIMESTAMP_BURST_STEP_S))
    merge_gap_s = max(float(TIMESTAMP_BURST_MERGE_GAP_S), burst_step_s)
    raw_windows: list[tuple[float, float]] = []
    for t_hit in sorted(set(round(float(t), 1) for t in hit_times)):
        lo = max(float(scan_start_s), float(t_hit) - burst_window_s)
        hi = min(float(scan_end_s), float(t_hit) + burst_window_s)
        if hi > lo:
            raw_windows.append((lo, hi))
    if not raw_windows:
        return []
    windows = merge_intervals_simple(raw_windows, gap_tolerance_s=merge_gap_s)
    max_windows = max(1, int(TIMESTAMP_BURST_MAX_WINDOWS))
    if len(windows) > max_windows:
        windows = sorted(windows, key=lambda r: (r[1] - r[0]), reverse=True)[:max_windows]
        windows = sorted(windows, key=lambda r: r[0])
    return windows


def timestamp_scan_row_from_data(path: str, fid: int, data: dict) -> dict:
    return {
        "file_path": path,
        "file_name": Path(path).name,
        "folder_id": int(fid),
        "duration_s": round(float(data.get("duration_s", 0.0) or 0.0), 1),
        "trim_head_s": round(float(data.get("trim_head_s", 0.0) or 0.0), 1),
        "trim_tail_s": round(float(data.get("trim_tail_s", 0.0) or 0.0), 1),
        "scan_start_s": round(float(data.get("scan_start_s", 0.0) or 0.0), 1),
        "scan_end_s": round(float(data.get("scan_end_s", 0.0) or 0.0), 1),
        "scan_step_s": round(float(data.get("scan_step_s", 0.0) or 0.0), 1),
        "sampled_frames": int(data.get("sampled_frames", 0) or 0),
        "ocr_text_hits": int(data.get("ocr_text_hits", 0) or 0),
        "osd_candidate_hits": int(data.get("osd_candidate_hits", 0) or 0),
        "osd_month_year_start": safe_text_cell(data.get("osd_month_year_start", "")),
        "osd_month_year_end": safe_text_cell(data.get("osd_month_year_end", "")),
        "osd_month_year_first_in_video": safe_text_cell(data.get("osd_month_year_first_in_video", "")),
        "osd_month_year_last_in_video": safe_text_cell(data.get("osd_month_year_last_in_video", "")),
        "osd_month_year_span_months": int(data.get("osd_month_year_span_months", 0) or 0),
        "osd_out_of_order_in_video": bool(data.get("osd_out_of_order_in_video", False)),
        "osd_unique_month_year_count": int(data.get("osd_unique_month_year_count", 0) or 0),
        "osd_top_month_year_counts": safe_text_cell(data.get("osd_top_month_year_counts", "")),
        "status": safe_text_cell(data.get("status", "")),
    }


def timestamp_summary_differs(existing: dict, refreshed: dict) -> bool:
    for field in TIMESTAMP_SUMMARY_FIELDS:
        if existing.get(field) != refreshed.get(field):
            return True
    return int(existing.get("summary_version", 0) or 0) != int(TIMESTAMP_SUMMARY_VERSION)


def timestamp_ocr_batch_worker(frames: list[tuple[float, np.ndarray]]) -> tuple[list[dict], float]:
    """
    OCR and parse a batch of (time, frame) pairs.
    Returns (one row per frame, seconds taken); the caller aggregates them per file.
    """
    batch_t0 = time.time()
    rows: list[dict] = []
    with tempfile.TemporaryDirectory() as td:
        for i, (t_s, frame_bgr) in enumerate(frames):
            roi_path = os.path.join(td, f"roi_{i:04d}.png")
            try:
                roi_img = timestamp_roi_tophat(frame_bgr)
                cv2.imwrite(roi_path, roi_img)
                text = str(winrt_ocr_text(roi_path) or "").strip()
            except Exception:
                roi_img = None
                text = ""
            rows.append(
                {
                    "key": int(round(float(t_s) * 10.0)),
                    "t_s": round(float(t_s), 1),
                    "text_hit": bool(text),
                    "burst_trigger": roi_img is not None and roi_likely_has_timestamp_text(roi_img),
                    "candidate": _frame_candidate(t_s, text),
                }
            )
    return rows, max(0.0, time.time() - batch_t0)


def _frame_candidate(t_s: float, text: str) -> dict | None:
    """The date read from one frame, if its text names a month."""
    parsed = parse_timestamp_text(text)
    month, year, day = parsed["month"], parsed["year"], parsed["day"]
    if month is None:
        return None
    if year is not None and not (TIMESTAMP_YEAR_MIN <= year <= TIMESTAMP_YEAR_MAX):
        year = None
    return {
        "t_s": round(float(t_s), 1),
        "year": year,
        "month": month,
        "day": day,
        "time_text": parsed["time_text"] or "",
    }
