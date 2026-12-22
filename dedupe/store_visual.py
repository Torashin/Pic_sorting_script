"""Cached frame hashes: legacy samples, anchors and full timelines."""

from __future__ import annotations

import os
from pathlib import Path
from typing import List, Tuple

from dedupe.frames import (
    estimate_trim_bounds,
    sample_anchor_hashes,
    sample_hashes_with_times,
    sample_timeline_hashes,
)
from dedupe.hashing import (
    average_hex,
    bytes_to_int64,
    filter_hash_seq,
    hash_bytes_to_hex_list,
    hash_hex_to_bytes_list,
)
from dedupe.settings import (
    ANCHOR_STEP_S,
    ANCHOR_WINDOW_S,
    SAVE_EVERY,
    TIMELINE_MAX_BITCOUNT,
    TIMELINE_MIN_BITCOUNT,
    TIMELINE_STEP_S,
)


class VisualBlocks:
    """Part of VideoHashStore; uses its _data, _dirty, inspect_block and put_block."""

    def get(self, filepath: str) -> Tuple[str, List[Tuple[str, float]]]:
        """Fetch or compute legacy data for one file. Returns (avg_hex, sparse_seq[(hex, t), ])."""
        mtime = os.path.getmtime(filepath)
        entry = self._data.get(filepath)

        if (
            not entry
            or entry.get("mtime") != mtime
            or "avg" not in entry
            or "seq" not in entry
            or self.size_changed(entry, "seq_size", filepath)
        ):
            size = os.path.getsize(filepath)
            seq_pairs = sample_hashes_with_times(filepath)
            avg_hex   = average_hex(seq_pairs)
            with self._lock:
                # Update in place: the same entry also holds the audio, timeline and OCR results.
                self._data.setdefault(filepath, {}).update(mtime=mtime, seq_size=size, avg=avg_hex, seq=seq_pairs)
                self._dirty = True
                self._new_count += 1
                save_now = self._new_count >= SAVE_EVERY
                if save_now:
                    self._new_count = 0
            print(f"[HashStore] NEW {Path(filepath).name} ({len(seq_pairs)} samples)", flush=True)
            if save_now:
                self.save_if_dirty()
            return avg_hex, seq_pairs

        print(f"[HashStore] CACHE {Path(filepath).name}", flush=True)
        return entry["avg"], entry["seq"]

    def get_anchors(
        self,
        path: str,
        *,
        window_s: float = ANCHOR_WINDOW_S,
        step_s: float = ANCHOR_STEP_S,
    ) -> tuple[dict, tuple[float, float]]:
        """
        Fetch (or compute & cache) start/end anchor hashes for a file.
        Returns: (anchors_dict, trim_tuple)
        """
        status = self.inspect_anchor_cache(path, window_s=window_s, step_s=step_s)
        if not status["cache_hit"]:
            trim = estimate_trim_bounds(path)
            data = sample_anchor_hashes(path, window_s=window_s, step_s=step_s, trim=trim)
            self.put_block(path, "anchors", {
                "mtime": status["mtime"],
                "params": status["params"],
                "trim": (round(float(trim[0]), 1), round(float(trim[1]), 1)),
                "data": {
                    "start": hash_bytes_to_hex_list(data.get("start", [])),
                    "end":   hash_bytes_to_hex_list(data.get("end",   [])),
                },
            })

        anc = self._data[path]["anchors"]
        runtime_data = {
            "start": hash_hex_to_bytes_list(anc["data"].get("start", [])),
            "end":   hash_hex_to_bytes_list(anc["data"].get("end",   [])),
        }
        trim_tuple = (float(anc["trim"][0]), float(anc["trim"][1]))
        return runtime_data, trim_tuple

    def get_timeline(
        self,
        path: str,
        *,
        step_s: float = TIMELINE_STEP_S,
    ) -> tuple[list[tuple[float, bytes]], tuple[float, float]]:
        status = self.inspect_timeline_cache(path, step_s=step_s)
        if not status["cache_hit"]:
            trim = estimate_trim_bounds(path)
            data = sample_timeline_hashes(path, step_s=step_s, trim=trim)
            self.put_block(path, "timeline", {
                "mtime": status["mtime"],
                "params": status["params"],
                "trim": (round(float(trim[0]), 1), round(float(trim[1]), 1)),
                "data": hash_bytes_to_hex_list(data),
            })

        tl = self._data[path]["timeline"]
        runtime_seq = hash_hex_to_bytes_list(tl.get("data", []))
        trim_tuple = (float(tl["trim"][0]), float(tl["trim"][1]))
        return runtime_seq, trim_tuple

    def get_timeline_seq(self, path: str) -> list[tuple[float, int]]:
        """The timeline as integer hashes, without the low-information ones; runs are kept."""
        timeline_raw, _trim = self.get_timeline(path, step_s=TIMELINE_STEP_S)
        return filter_hash_seq(
            [(t, bytes_to_int64(h)) for t, h in timeline_raw],
            min_bitcount=TIMELINE_MIN_BITCOUNT,
            max_bitcount=TIMELINE_MAX_BITCOUNT,
            collapse_runs=False,
        )

    def get_cached_trim_bounds(
        self,
        path: str,
    ) -> tuple[tuple[float, float] | None, float | None, str | None]:
        """
        Fetch cached trim bounds without triggering recomputation.
        Preference order:
        1. timeline trim
        2. anchors trim
        3. prior timestamp-scan trim
        Returns: (trim_tuple|None, duration_s|None, source|None)
        """
        entry = self._data.get(path)
        if not isinstance(entry, dict):
            return None, None, None

        try:
            file_mtime = float(os.path.getmtime(path))
        except Exception:
            file_mtime = None

        def _mtime_ok(block: dict | None) -> bool:
            if not isinstance(block, dict):
                return False
            if file_mtime is None:
                return True
            if self.size_changed(block, "size", path):
                return False
            try:
                return abs(float(block.get("mtime", 0.0) or 0.0) - file_mtime) <= 0.5
            except Exception:
                return False

        for key, source in (("timeline", "timeline"), ("anchors", "anchors")):
            block = entry.get(key)
            if not _mtime_ok(block):
                continue
            trim = block.get("trim")
            if not isinstance(trim, (list, tuple)) or len(trim) < 2:
                continue
            try:
                trim_head = max(0.0, float(trim[0]))
                trim_tail = max(0.0, float(trim[1]))
            except Exception:
                continue
            return (trim_head, trim_tail), None, source

        block = entry.get("osd_dates")
        if _mtime_ok(block):
            data = block.get("data")
            if isinstance(data, dict):
                try:
                    trim_head = max(0.0, float(data.get("trim_head_s", 0.0) or 0.0))
                    trim_tail = max(0.0, float(data.get("trim_tail_s", 0.0) or 0.0))
                    duration_s = float(data.get("duration_s", 0.0) or 0.0)
                    return (trim_head, trim_tail), (duration_s if duration_s > 0.0 else None), "timestamp_cache"
                except Exception:
                    pass
        return None, None, None

    def inspect_anchor_cache(
        self,
        path: str,
        *,
        window_s: float = ANCHOR_WINDOW_S,
        step_s: float = ANCHOR_STEP_S,
    ) -> dict:
        params = {"version": 1, "window_s": float(window_s), "step_s": float(step_s)}
        return self.inspect_block(path, "anchors", "anchor", params, required=("data", "trim"))

    def inspect_timeline_cache(self, path: str, *, step_s: float = TIMELINE_STEP_S) -> dict:
        params = {"version": 1, "step_s": float(step_s)}
        return self.inspect_block(path, "timeline", "timeline", params, required=("data", "trim"))
