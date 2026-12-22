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


class TimestampBlocks:
    """Part of VideoHashStore; uses its _data and _dirty."""

    def inspect_timestamp_cache(
        self,
        path: str,
        *,
        step_s: float = TIMESTAMP_SCAN_STEP_S,
        frame_w: int = TIMESTAMP_SCAN_FRAME_W,
        frame_h: int = TIMESTAMP_SCAN_FRAME_H,
        force: bool = False,
    ) -> dict:
        """
        Inspect whether per-video OSD timestamp scan can be reused from cache.
        """
        mtime = os.path.getmtime(path)
        params = {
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
        if force:
            return {
                "cache_hit": False,
                "cache_miss_reason": "forced_rebuild",
                "params": params,
                "mtime": float(mtime),
            }

        entry = self._data.get(path)
        if entry is None:
            return {
                "cache_hit": False,
                "cache_miss_reason": "missing_entry",
                "params": params,
                "mtime": float(mtime),
            }

        cached = entry.get("osd_dates")
        if cached is None:
            return {
                "cache_hit": False,
                "cache_miss_reason": "missing_timestamp_cache",
                "params": params,
                "mtime": float(mtime),
            }

        try:
            if not isinstance(cached, dict):
                return {
                    "cache_hit": False,
                    "cache_miss_reason": "invalid_timestamp_cache",
                    "params": params,
                    "mtime": float(mtime),
                }
            if cached.get("params") != params:
                return {
                    "cache_hit": False,
                    "cache_miss_reason": "params_changed",
                    "params": params,
                    "mtime": float(mtime),
                }
            if float(cached.get("mtime", 0.0)) != float(mtime):
                return {
                    "cache_hit": False,
                    "cache_miss_reason": "mtime_changed",
                    "params": params,
                    "mtime": float(mtime),
                }
            if "data" not in cached:
                return {
                    "cache_hit": False,
                    "cache_miss_reason": "missing_timestamp_data",
                    "params": params,
                    "mtime": float(mtime),
                }
        except Exception:
            return {
                "cache_hit": False,
                "cache_miss_reason": "invalid_timestamp_cache",
                "params": params,
                "mtime": float(mtime),
            }

        return {
            "cache_hit": True,
            "cache_miss_reason": None,
            "params": params,
            "mtime": float(mtime),
        }

    def get_timestamp_scan(
        self,
        path: str,
        *,
        step_s: float = TIMESTAMP_SCAN_STEP_S,
        frame_w: int = TIMESTAMP_SCAN_FRAME_W,
        frame_h: int = TIMESTAMP_SCAN_FRAME_H,
        force: bool = False,
    ) -> dict:
        cache_status = self.inspect_timestamp_cache(
            path,
            step_s=step_s,
            frame_w=frame_w,
            frame_h=frame_h,
            force=force,
        )
        mtime = float(cache_status["mtime"])
        params = cache_status["params"]
        valid = bool(cache_status["cache_hit"])
        miss_reason = str(cache_status.get("cache_miss_reason") or "unknown")

        entry = self._data.get(path)
        if entry is None:
            entry = {}
            self._data[path] = entry

        cached = entry.get("osd_dates")
        if valid and not (isinstance(cached, dict) and ("data" in cached)):
            valid = False
            miss_reason = "invalid_timestamp_cache"

        if not valid:
            raise KeyError(f"No usable timestamp scan cached for {path}")
        if isinstance(cached, dict):
            data_existing = dict(cached.get("data", {}) or {})
            candidates_existing = data_existing.get("candidates", []) or []
            if candidates_existing:
                refreshed_summary = summarize_osd_candidates(candidates_existing)
                if timestamp_summary_differs(data_existing, refreshed_summary):
                    data_existing.update(refreshed_summary)
                    data_existing["summary_version"] = int(TIMESTAMP_SUMMARY_VERSION)
                    cached["data"] = data_existing
                    entry["osd_dates"] = cached
                    self._data[path] = entry
                    self._dirty = True
            elif int(data_existing.get("summary_version", 0) or 0) != int(TIMESTAMP_SUMMARY_VERSION):
                data_existing["summary_version"] = int(TIMESTAMP_SUMMARY_VERSION)
                cached["data"] = data_existing
                entry["osd_dates"] = cached
                self._data[path] = entry
                self._dirty = True

        runtime_data = dict(cached.get("data", {}))
        return {
            "params": params,
            "data": runtime_data,
            "cache_hit": bool(valid),
            "cache_miss_reason": None if valid else miss_reason,
        }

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
        except Exception:
            mtime = 0.0
        params = {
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
        entry = self._data.get(path)
        if entry is None:
            entry = {}
        entry["osd_dates"] = {
            "mtime": mtime,
            "params": params,
            "data": dict(data or {}),
        }
        self._data[path] = entry
        self._dirty = True
