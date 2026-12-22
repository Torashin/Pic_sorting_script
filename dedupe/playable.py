"""Playable range of each tape once blank sections are removed."""

from __future__ import annotations

import os

from dedupe.frames import estimate_trim_bounds
from dedupe.hash_store import VideoHashStore
from dedupe.hashing import bytes_to_int64, filter_hash_seq
from dedupe.intervals import merge_intervals_simple
from dedupe.settings import (
    ANCHOR_STEP_S,
    ANCHOR_WINDOW_S,
    TIMELINE_HASH_EDGE_TRIM_MIN_S,
    TIMELINE_INTERNAL_DEAD_AUDIO_GAP_MIN_S,
    TIMELINE_MAX_BITCOUNT,
    TIMELINE_MIN_BITCOUNT,
    TIMELINE_STEP_S,
)
from dedupe.video_files import normalize_path


def load_playable_basis_maps(
    paths: list[str],
) -> tuple[
    dict[str, tuple[float, float]],
    dict[str, tuple[float, float]],
    dict[str, list[tuple[float, float]]],
    int,
    int,
    int,
]:
    """
    Reuse cached timeline trim/dead-gap analysis for a set of files.

    Returns trim bounds, active hash bounds, confirmed internal dead regions,
    trim cache hits, trim estimates performed, and internal-dead cache hits.
    """
    trim_bounds: dict[str, tuple[float, float]] = {}
    active_bounds: dict[str, tuple[float, float]] = {}
    internal_dead_regions: dict[str, list[tuple[float, float]]] = {}
    path_by_norm: dict[str, str] = {}
    for p in paths:
        if not isinstance(p, str) or (not p.strip()):
            continue
        path_by_norm.setdefault(normalize_path(p), p)
    target = set(path_by_norm.keys())
    if not target:
        return trim_bounds, active_bounds, internal_dead_regions, 0, 0, 0

    cache_hits = 0
    estimated_hits = 0
    internal_dead_hits = 0
    vhs_local = VideoHashStore()
    cache_data = vhs_local._data if isinstance(vhs_local._data, dict) else {}
    if isinstance(cache_data, dict):
        for raw_path, entry in cache_data.items():
            if not isinstance(raw_path, str) or not isinstance(entry, dict):
                continue
            norm_path = normalize_path(raw_path)
            if norm_path not in target:
                continue
            tl = entry.get("timeline")
            if not isinstance(tl, dict):
                continue
            trim = tl.get("trim")
            if not isinstance(trim, (list, tuple)) or len(trim) < 2:
                continue
            try:
                trim_head = max(0.0, float(trim[0]))
                trim_tail = max(0.0, float(trim[1]))
            except Exception:
                continue
            try:
                if os.path.exists(raw_path) and ("mtime" in tl):
                    cache_mtime = float(tl.get("mtime", 0.0) or 0.0)
                    file_mtime = float(os.path.getmtime(raw_path))
                    if abs(cache_mtime - file_mtime) > 0.5:
                        continue
            except Exception:
                pass
            trim_bounds[norm_path] = (trim_head, trim_tail)
            dead_regions, dead_cache_hit = vhs_local.get_confirmed_internal_dead_regions(
                raw_path,
                audio_entry=entry.get("audio"),
            )
            if dead_regions:
                internal_dead_regions[norm_path] = dead_regions
            if dead_cache_hit:
                internal_dead_hits += 1
            data_rows = tl.get("data")
            if isinstance(data_rows, list) and data_rows:
                first_t = None
                last_t = None
                for item in data_rows:
                    if not isinstance(item, (list, tuple)) or len(item) < 1:
                        continue
                    try:
                        t_s = float(item[0])
                    except Exception:
                        continue
                    if (first_t is None) or (t_s < first_t):
                        first_t = t_s
                    if (last_t is None) or (t_s > last_t):
                        last_t = t_s
                if (first_t is not None) and (last_t is not None) and (last_t > first_t):
                    active_bounds[norm_path] = (max(0.0, float(first_t)), max(0.0, float(last_t)))
            cache_hits += 1
    if vhs_local._dirty:
        vhs_local.save_if_dirty()

    for norm_path, raw_path in path_by_norm.items():
        if norm_path in trim_bounds:
            continue
        if (not isinstance(raw_path, str)) or (not os.path.exists(raw_path)):
            continue
        try:
            trim_head, trim_tail = estimate_trim_bounds(raw_path)
            trim_head = max(0.0, float(trim_head))
            trim_tail = max(0.0, float(trim_tail))
        except Exception:
            trim_head, trim_tail = 0.0, 0.0
        trim_bounds[norm_path] = (trim_head, trim_tail)
        estimated_hits += 1

    return trim_bounds, active_bounds, internal_dead_regions, cache_hits, estimated_hits, internal_dead_hits


def resolve_playable_window_from_maps(
    path: str,
    dur_full_s: float,
    trim_bounds_map: dict[str, tuple[float, float]],
    hash_active_bounds_map: dict[str, tuple[float, float]],
    internal_dead_regions_map: dict[str, list[tuple[float, float]]],
) -> tuple[float, float, float, float, float, list[tuple[float, float]]]:
    norm_path = normalize_path(path)
    trim_head_s, trim_tail_s = trim_bounds_map.get(norm_path, (0.0, 0.0))
    hash_first_s, hash_last_s = hash_active_bounds_map.get(norm_path, (None, None))
    dur_full_s = max(0.0, float(dur_full_s))
    if dur_full_s > 0.0:
        if (trim_head_s <= 0.0) and (hash_first_s is not None):
            inferred_head = max(0.0, min(float(dur_full_s), float(hash_first_s)))
            if inferred_head >= float(TIMELINE_HASH_EDGE_TRIM_MIN_S):
                trim_head_s = inferred_head
        if (trim_tail_s <= 0.0) and (hash_last_s is not None):
            inferred_tail = max(0.0, float(dur_full_s) - float(hash_last_s))
            if inferred_tail >= float(TIMELINE_HASH_EDGE_TRIM_MIN_S):
                trim_tail_s = inferred_tail
    play_start = max(0.0, min(dur_full_s, float(trim_head_s)))
    play_end = max(play_start, dur_full_s - max(0.0, min(float(trim_tail_s), max(0.0, dur_full_s - play_start))))
    dead_regions = internal_dead_regions_map.get(norm_path, [])
    dead_regions_clamped: list[tuple[float, float]] = []
    if dead_regions and (play_end > play_start):
        edge_touch_tol = max(1.0, min(5.0, float(TIMELINE_STEP_S)))
        min_dead = max(1.0, float(TIMELINE_INTERNAL_DEAD_AUDIO_GAP_MIN_S))
        for s, e in dead_regions:
            s2 = max(play_start, float(s))
            e2 = min(play_end, float(e))
            if (e2 - s2) < min_dead:
                continue
            if (s2 - play_start) <= edge_touch_tol:
                continue
            if (play_end - e2) <= edge_touch_tol:
                continue
            dead_regions_clamped.append((s2, e2))
        dead_regions_clamped = merge_intervals_simple(dead_regions_clamped, gap_tolerance_s=0.0)
    dead_total = float(sum((e - s) for s, e in dead_regions_clamped))
    play_dur = max(0.0, (play_end - play_start) - dead_total)
    return (
        float(trim_head_s),
        float(trim_tail_s),
        float(play_start),
        float(play_end),
        float(play_dur),
        dead_regions_clamped,
    )


def get_filtered_timeline_seq_cached(
    vhs: "VideoHashStore",
    seq_cache: dict[str, list[tuple[float, int]]],
    path: str,
) -> list[tuple[float, int]]:
    cached = seq_cache.get(path)
    if cached is not None:
        return cached
    timeline_raw, _trim = vhs.get_timeline(path, step_s=TIMELINE_STEP_S)
    seq = filter_hash_seq(
        [(t, bytes_to_int64(h)) for t, h in timeline_raw],
        min_bitcount=TIMELINE_MIN_BITCOUNT,
        max_bitcount=TIMELINE_MAX_BITCOUNT,
        collapse_runs=False,
    )
    seq_cache[path] = seq
    return seq


def get_cached_anchors(
    vhs: "VideoHashStore",
    anchor_cache: dict[str, dict[str, list[tuple[float, bytes]]]],
    path: str,
) -> dict[str, list[tuple[float, bytes]]]:
    cached = anchor_cache.get(path)
    if cached is not None:
        return cached
    anchors, _trim = vhs.get_anchors(path, window_s=ANCHOR_WINDOW_S, step_s=ANCHOR_STEP_S)
    anchor_cache[path] = anchors
    return anchors
