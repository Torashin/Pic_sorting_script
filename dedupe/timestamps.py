"""Turn on-screen camcorder dates (OSD) into a date range per tape."""

from __future__ import annotations

import math
import os
import tempfile
import time
from collections import Counter
from pathlib import Path

import cv2
import numpy as np

from audio_processing import ffprobe_duration_seconds
from dedupe.intervals import merge_intervals_simple
from dedupe.settings import (
    TIMESTAMP_BURST_ENABLE,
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

try:
    from camcorder_timestamp_ocr import (
        _winrt_ocr_text as _osd_ocr_text,
        _timestamp_roi_tophat as _osd_roi_tophat,
        _roi_likely_has_timestamp_text as _osd_roi_has_timestamp_like_text,
        _extract_month as _osd_extract_month,
        _extract_year as _osd_extract_year,
        _extract_day as _osd_extract_day,
        _extract_time as _osd_extract_time,
    )
except Exception:
    _osd_ocr_text = None
    _osd_roi_tophat = None
    _osd_roi_has_timestamp_like_text = None
    _osd_extract_month = None
    _osd_extract_year = None
    _osd_extract_day = None
    _osd_extract_time = None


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
    if not candidates:
        return out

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

    if not parsed_hits:
        return out

    parsed_hits.sort(key=lambda row: float(row["t_s"]))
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

    if not resolved_events:
        return out

    counts = Counter(ev["key"] for ev in resolved_events)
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
        return out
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


def init_timestamp_scan_state(
    path: str,
    *,
    step_s: float,
    cached_trim: tuple[float, float] | None = None,
    cached_duration_s: float | None = None,
) -> dict:
    """
    Build per-file timestamp scan state used by the two-stage pipeline.
    Stage 1 (I/O): sequential frame reads.
    Stage 2 (CPU): OCR + date parsing on queued frame batches.
    """
    data = {
        "duration_s": 0.0,
        "trim_head_s": 0.0,
        "trim_tail_s": 0.0,
        "scan_start_s": 0.0,
        "scan_end_s": 0.0,
        "scan_step_s": float(step_s),
        "sampled_frames": 0,
        "ocr_text_hits": 0,
        "osd_candidate_hits": 0,
        "status": "no_data",
        "candidates": [],
        "burst_enabled": bool(TIMESTAMP_BURST_ENABLE),
        "burst_windows_used": 0,
        "burst_sampled_frames": 0,
    }

    state = {
        "path": path,
        "data": data,
        "coarse_fps": 0.0,
        "burst_fps": 1.0 / max(1e-6, float(TIMESTAMP_BURST_STEP_S)),
        "coarse_target_frames": 0,
        "estimated_total_frames": 0,
        "scan_start_s": 0.0,
        "scan_end_s": 0.0,
        "scan_span_s": 0.0,
        "queued_keys": set(),
        "processed_keys": set(),
        "candidates": [],
        "ocr_text_hits": 0,
        "coarse_text_hit_times": [],
        "coarse_submitted_batches": 0,
        "coarse_done_batches": 0,
        "coarse_submit_finished": False,
        "coarse_committed": False,
        "burst_submitted_batches": 0,
        "burst_done_batches": 0,
        "burst_submit_finished": False,
        "burst_committed": False,
        "burst_windows": [],
        "burst_windows_used": 0,
        "burst_sampled_frames": 0,
        "ready_for_io": False,
    }

    if (_osd_ocr_text is None) or (_osd_roi_tophat is None):
        data["status"] = "ocr_unavailable"
        return state

    duration_s = 0.0
    if cached_duration_s is not None:
        try:
            duration_s = float(cached_duration_s)
        except Exception:
            duration_s = 0.0
    if duration_s <= 0.0:
        try:
            duration_s = float(ffprobe_duration_seconds(path))
        except Exception:
            duration_s = 0.0
    data["duration_s"] = round(max(0.0, duration_s), 1)
    if duration_s <= 0.0:
        data["status"] = "duration_unknown"
        return state

    if cached_trim is not None:
        try:
            trim_head_s = max(0.0, float(cached_trim[0]))
            trim_tail_s = max(0.0, float(cached_trim[1]))
        except Exception:
            trim_head_s, trim_tail_s = 0.0, 0.0
    else:
        # Timestamp scan should not spend minutes per file on fresh silencedetect.
        # Reuse cached trim bounds when available; otherwise scan the full runtime.
        trim_head_s, trim_tail_s = 0.0, 0.0
    trim_head_s = max(0.0, float(trim_head_s))
    trim_tail_s = max(0.0, float(trim_tail_s))
    scan_start_s = trim_head_s
    scan_end_s = max(scan_start_s, duration_s - trim_tail_s)
    scan_span_s = max(0.0, scan_end_s - scan_start_s)
    data["trim_head_s"] = round(trim_head_s, 1)
    data["trim_tail_s"] = round(trim_tail_s, 1)
    data["scan_start_s"] = round(scan_start_s, 1)
    data["scan_end_s"] = round(scan_end_s, 1)
    if scan_span_s <= 0.0:
        data["status"] = "empty_after_trim"
        return state

    step_eff = max(1.0, float(step_s))
    coarse_target_frames = max(1, int(math.floor(scan_span_s / step_eff)) + 1)
    data["scan_step_s"] = round(step_eff, 1)
    coarse_fps = 1.0 / max(1e-6, step_eff)
    burst_window_s = max(0.5, float(TIMESTAMP_BURST_WINDOW_S))
    burst_window_s = max(burst_window_s, step_eff)
    burst_step_s = max(0.25, float(TIMESTAMP_BURST_STEP_S))
    burst_frames_per_window = max(1, int(math.floor((2.0 * burst_window_s) / burst_step_s)) + 1)
    estimated_total_frames = int(coarse_target_frames)
    if bool(TIMESTAMP_BURST_ENABLE):
        estimated_total_frames += int(max(1, int(TIMESTAMP_BURST_MAX_WINDOWS)) * burst_frames_per_window)

    state.update(
        {
            "coarse_fps": float(coarse_fps),
            "coarse_target_frames": int(coarse_target_frames),
            "estimated_total_frames": int(estimated_total_frames),
            "scan_start_s": float(scan_start_s),
            "scan_end_s": float(scan_end_s),
            "scan_span_s": float(scan_span_s),
            "ready_for_io": True,
        }
    )
    data["status"] = "pending"
    return state


def timestamp_ocr_batch_worker(
    task: tuple[str, str, list[tuple[float, np.ndarray]]]
) -> tuple[str, str, list[dict], dict]:
    """
    OCR/parse a batch of timestamp frames (CPU stage of pipeline).
    Returns per-frame rows with minimal parsed info; aggregation happens in caller thread.
    """
    path, stage, frames = task
    out_rows: list[dict] = []
    if not frames:
        return path, stage, out_rows, {"elapsed_s": 0.0, "frame_count": 0, "text_hits": 0, "candidate_hits": 0}

    batch_t0 = time.time()
    text_hits = 0
    candidate_hits = 0
    with tempfile.TemporaryDirectory() as td:
        for i, (t_s, frame_bgr) in enumerate(frames):
            roi_path = os.path.join(td, f"roi_{i:04d}.png")
            try:
                roi_img = _osd_roi_tophat(frame_bgr)
                cv2.imwrite(roi_path, roi_img)
                text = str(_osd_ocr_text(roi_path) or "").strip()
            except Exception:
                roi_img = None
                text = ""

            burst_trigger = bool(_osd_roi_has_timestamp_like_text(roi_img)) if _osd_roi_has_timestamp_like_text is not None and roi_img is not None else False
            text_hit = bool(text)
            if text_hit:
                text_hits += 1
            try:
                month = int(_osd_extract_month(text)) if _osd_extract_month is not None else None
            except Exception:
                month = None
            try:
                year = int(_osd_extract_year(text)) if _osd_extract_year is not None else None
            except Exception:
                year = None
            if year is not None and not (int(TIMESTAMP_YEAR_MIN) <= int(year) <= int(TIMESTAMP_YEAR_MAX)):
                year = None

            candidate = None
            if month is not None and 1 <= month <= 12:
                try:
                    day_val = _osd_extract_day(text) if _osd_extract_day is not None else None
                except Exception:
                    day_val = None
                try:
                    time_val = _osd_extract_time(text) if _osd_extract_time is not None else None
                except Exception:
                    time_val = None
                candidate = {
                    "t_s": round(float(t_s), 1),
                    "year": int(year) if year is not None else None,
                    "month": int(month),
                    "day": int(day_val) if day_val is not None else None,
                    "time_text": str(time_val or ""),
                }
                candidate_hits += 1

            out_rows.append(
                {
                    "key": int(round(float(t_s) * 10.0)),
                    "t_s": round(float(t_s), 1),
                    "text_hit": bool(text_hit),
                    "burst_trigger": bool(burst_trigger),
                    "candidate": candidate,
                }
            )
    return path, stage, out_rows, {
        "elapsed_s": max(0.0, time.time() - batch_t0),
        "frame_count": int(len(frames)),
        "text_hits": int(text_hits),
        "candidate_hits": int(candidate_hits),
    }
