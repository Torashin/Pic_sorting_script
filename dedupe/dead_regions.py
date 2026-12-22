"""Detect blank or static stretches inside a tape."""

from __future__ import annotations

import math
import os

import cv2
import numpy as np

from dedupe.frames import stream_bgr_frames_ffmpeg
from dedupe.intervals import merge_intervals_simple
from dedupe.settings import (
    TIMELINE_INTERNAL_DEAD_AUDIO_GAP_MIN_S,
    TIMELINE_INTERNAL_DEAD_BLACK_MEAN_MAX,
    TIMELINE_INTERNAL_DEAD_BLACK_STD_MAX,
    TIMELINE_INTERNAL_DEAD_ENABLE,
    TIMELINE_INTERNAL_DEAD_NOISE_NEIGHBOR_CORR_MAX,
    TIMELINE_INTERNAL_DEAD_NOISE_SAT_MAX,
    TIMELINE_INTERNAL_DEAD_NOISE_STD_MIN,
    TIMELINE_INTERNAL_DEAD_STRIPED_ANISOTROPY_MIN,
    TIMELINE_INTERNAL_DEAD_STRIPED_CORR_HIGH_MIN,
    TIMELINE_INTERNAL_DEAD_STRIPED_CORR_LOW_MAX,
    TIMELINE_INTERNAL_DEAD_STRIPED_SAT_MAX,
    TIMELINE_INTERNAL_DEAD_STRIPED_STD_MIN,
    TIMELINE_INTERNAL_DEAD_VISUAL_FRAME_H,
    TIMELINE_INTERNAL_DEAD_VISUAL_FRAME_W,
    TIMELINE_INTERNAL_DEAD_VISUAL_SAMPLE_COUNT,
)


def _internal_dead_crop_roi(frame: np.ndarray) -> np.ndarray:
    h, w = frame.shape[:2]
    if h <= 0 or w <= 0:
        return frame
    mx = max(0, int(round(w * 0.08)))
    my = max(0, int(round(h * 0.08)))
    x0 = min(mx, max(0, w - 1))
    x1 = max(x0 + 1, w - mx)
    y0 = min(my, max(0, h - 1))
    y1 = max(y0 + 1, h - my)
    return frame[y0:y1, x0:x1]


def _neighbor_correlation(gray: np.ndarray, axis: int) -> float:
    if gray.size <= 4:
        return 1.0
    if axis == 0:
        a = gray[:-1, :].astype(np.float32).ravel()
        b = gray[1:, :].astype(np.float32).ravel()
    else:
        a = gray[:, :-1].astype(np.float32).ravel()
        b = gray[:, 1:].astype(np.float32).ravel()
    if a.size <= 4 or b.size <= 4:
        return 1.0
    a = a - float(a.mean())
    b = b - float(b.mean())
    da = float(np.linalg.norm(a))
    db = float(np.linalg.norm(b))
    if da <= 1e-6 or db <= 1e-6:
        return 1.0
    return float(np.dot(a, b) / (da * db))


def _frame_is_internal_dead_like(frame: np.ndarray) -> bool:
    roi = _internal_dead_crop_roi(frame)
    if roi.size == 0:
        return False
    gray = cv2.cvtColor(roi, cv2.COLOR_BGR2GRAY)
    mean_v = float(gray.mean())
    std_v = float(gray.std())
    if (
        mean_v <= float(TIMELINE_INTERNAL_DEAD_BLACK_MEAN_MAX)
        and std_v <= float(TIMELINE_INTERNAL_DEAD_BLACK_STD_MAX)
    ):
        return True

    hsv = cv2.cvtColor(roi, cv2.COLOR_BGR2HSV)
    sat_mean = float(hsv[:, :, 1].mean())
    if sat_mean > float(TIMELINE_INTERNAL_DEAD_NOISE_SAT_MAX):
        return False
    if std_v < float(TIMELINE_INTERNAL_DEAD_NOISE_STD_MIN):
        return False

    small = cv2.resize(gray, (128, 96), interpolation=cv2.INTER_AREA)
    corr_h = abs(_neighbor_correlation(small, axis=1))
    corr_v = abs(_neighbor_correlation(small, axis=0))
    if (
        corr_h <= float(TIMELINE_INTERNAL_DEAD_NOISE_NEIGHBOR_CORR_MAX)
        and corr_v <= float(TIMELINE_INTERNAL_DEAD_NOISE_NEIGHBOR_CORR_MAX)
    ):
        return True

    corr_hi = max(corr_h, corr_v)
    corr_lo = min(corr_h, corr_v)
    if (
        sat_mean <= float(TIMELINE_INTERNAL_DEAD_STRIPED_SAT_MAX)
        and std_v >= float(TIMELINE_INTERNAL_DEAD_STRIPED_STD_MIN)
        and corr_hi >= float(TIMELINE_INTERNAL_DEAD_STRIPED_CORR_HIGH_MIN)
        and corr_lo <= float(TIMELINE_INTERNAL_DEAD_STRIPED_CORR_LOW_MAX)
        and (corr_hi - corr_lo) >= float(TIMELINE_INTERNAL_DEAD_STRIPED_ANISOTROPY_MIN)
    ):
        return True
    return False


def candidate_internal_dead_regions_from_audio_cache(audio_entry: dict) -> list[tuple[float, float]]:
    if not TIMELINE_INTERNAL_DEAD_ENABLE:
        return []
    if not isinstance(audio_entry, dict):
        return []
    rows = audio_entry.get("data")
    if not isinstance(rows, list) or len(rows) < 2:
        return []
    params = audio_entry.get("params")
    hop_s = 1.0
    if isinstance(params, dict):
        try:
            hop_s = max(0.1, float(params.get("hop_s", 1.0) or 1.0))
        except Exception:
            hop_s = 1.0

    times: list[float] = []
    for item in rows:
        if not isinstance(item, (list, tuple)) or len(item) < 1:
            continue
        try:
            t_s = float(item[0])
        except Exception:
            continue
        if np.isfinite(t_s):
            times.append(t_s)
    if len(times) < 2:
        return []
    times = sorted(set(times))
    min_gap_s = max(float(TIMELINE_INTERNAL_DEAD_AUDIO_GAP_MIN_S), 2.0 * hop_s)
    dead: list[tuple[float, float]] = []
    for i in range(1, len(times)):
        prev_t = float(times[i - 1])
        cur_t = float(times[i])
        gap_s = cur_t - prev_t
        if gap_s < min_gap_s:
            continue
        s = prev_t + hop_s
        e = cur_t
        if (e - s) >= min_gap_s:
            dead.append((s, e))
    return merge_intervals_simple(dead, gap_tolerance_s=0.0)


def confirm_internal_dead_regions_with_streaming(
    path: str,
    gaps: list[tuple[float, float]],
) -> list[tuple[float, float]]:
    if not gaps or (not os.path.exists(path)):
        return []
    sample_count = max(2, int(TIMELINE_INTERNAL_DEAD_VISUAL_SAMPLE_COUNT))
    kept: list[tuple[float, float]] = []
    for s, e in gaps:
        gap_len = max(0.0, float(e) - float(s))
        if gap_len < float(TIMELINE_INTERNAL_DEAD_AUDIO_GAP_MIN_S):
            continue
        window_start = float(s) + gap_len * 0.15
        window_end = float(s) + gap_len * 0.85
        window_duration = max(0.0, window_end - window_start)
        if window_duration <= 0.0:
            continue
        fps = max(1e-6, float(sample_count - 1) / window_duration)
        dead_votes = 0
        total_reads = 0
        for idx, (_t_s, frame) in enumerate(
            stream_bgr_frames_ffmpeg(
                path,
                window_start,
                window_duration + 1e-3,
                fps=fps,
                w=TIMELINE_INTERNAL_DEAD_VISUAL_FRAME_W,
                h=TIMELINE_INTERNAL_DEAD_VISUAL_FRAME_H,
            )
        ):
            total_reads += 1
            if _frame_is_internal_dead_like(frame):
                dead_votes += 1
            if idx + 1 >= sample_count:
                break
        if total_reads <= 0:
            continue
        min_votes = max(total_reads - 1, int(math.ceil(total_reads * 0.75)))
        if dead_votes >= min_votes:
            kept.append((float(s), float(e)))
    return merge_intervals_simple(kept, gap_tolerance_s=0.0)
