"""Cached on-screen date scans."""

from __future__ import annotations

import os

from dedupe.settings import (
    TIMESTAMP_BURST_ENABLE,
    TIMESTAMP_BURST_MAX_WINDOWS,
    TIMESTAMP_BURST_STEP_S,
    TIMESTAMP_BURST_WINDOW_S,
    TIMESTAMP_CACHE_VERSION,
    TIMESTAMP_MIN_REPEAT_FOR_ROBUST,
    TIMESTAMP_SCAN_FRAME_H,
    TIMESTAMP_SCAN_FRAME_W,
    TIMESTAMP_SCAN_STEP_S,
    TIMESTAMP_SUMMARY_VERSION,
    TIMESTAMP_YEAR_MAX,
    TIMESTAMP_YEAR_MIN,
)
from dedupe.timestamps import summarize_osd_candidates, timestamp_summary_differs


def timestamp_params(step_s: float, frame_w: int, frame_h: int) -> dict:
    return {
        "version": int(TIMESTAMP_CACHE_VERSION),
        "step_s": float(step_s),
        "frame_w": int(frame_w),
        "frame_h": int(frame_h),
        "year_min": int(TIMESTAMP_YEAR_MIN),
        "year_max": int(TIMESTAMP_YEAR_MAX),
        "min_repeat": int(TIMESTAMP_MIN_REPEAT_FOR_ROBUST),
        "burst_enable": bool(TIMESTAMP_BURST_ENABLE),
        "burst_window_s": float(TIMESTAMP_BURST_WINDOW_S),
        "burst_step_s": float(TIMESTAMP_BURST_STEP_S),
        "burst_max_windows": int(TIMESTAMP_BURST_MAX_WINDOWS),
    }


class TimestampBlocks:
    """Part of VideoHashStore; uses its _data, _dirty, inspect_block and put_block."""

    def inspect_timestamp_cache(
        self,
        path: str,
        *,
        step_s: float = TIMESTAMP_SCAN_STEP_S,
        frame_w: int = TIMESTAMP_SCAN_FRAME_W,
        frame_h: int = TIMESTAMP_SCAN_FRAME_H,
    ) -> dict:
        params = timestamp_params(step_s, frame_w, frame_h)
        return self.inspect_block(path, "osd_dates", "timestamp", params)

    def get_timestamp_scan(
        self,
        path: str,
        *,
        step_s: float = TIMESTAMP_SCAN_STEP_S,
        frame_w: int = TIMESTAMP_SCAN_FRAME_W,
        frame_h: int = TIMESTAMP_SCAN_FRAME_H,
    ) -> dict:
        """Return a cached scan, redoing its summary if the summary rules have changed."""
        status = self.inspect_timestamp_cache(path, step_s=step_s, frame_w=frame_w, frame_h=frame_h)
        if not status["cache_hit"]:
            raise KeyError(f"No usable timestamp scan cached for {path}")

        cached = self._data[path]["osd_dates"]
        data = dict(cached.get("data", {}) or {})
        candidates = data.get("candidates", []) or []
        if candidates:
            refreshed = summarize_osd_candidates(candidates)
            stale = timestamp_summary_differs(data, refreshed)
        else:
            refreshed = {}
            stale = int(data.get("summary_version", 0) or 0) != int(TIMESTAMP_SUMMARY_VERSION)
        if stale:
            data.update(refreshed)
            data["summary_version"] = int(TIMESTAMP_SUMMARY_VERSION)
            with self._lock:
                cached["data"] = data
                self._dirty = True
        return {"params": status["params"], "data": dict(cached.get("data", {}))}

    def put_timestamp_scan(
        self,
        path: str,
        *,
        data: dict,
        step_s: float = TIMESTAMP_SCAN_STEP_S,
        frame_w: int = TIMESTAMP_SCAN_FRAME_W,
        frame_h: int = TIMESTAMP_SCAN_FRAME_H,
    ) -> None:
        """
        Store externally computed timestamp scan data into unified cache.
        """
        try:
            mtime = float(os.path.getmtime(path))
        except OSError:
            mtime = 0.0
        self.put_block(path, "osd_dates", {
            "mtime": mtime,
            "params": timestamp_params(step_s, frame_w, frame_h),
            "data": dict(data or {}),
        })
