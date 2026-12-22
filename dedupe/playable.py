"""The part of each tape that holds picture, and its cached hashes."""

from __future__ import annotations

import os
from dataclasses import dataclass

from dedupe.frames import estimate_trim_bounds
from dedupe.hash_store import VideoHashStore
from dedupe.hashing import bytes_to_int64, filter_hash_seq
from dedupe.intervals import interval_complement, merge_intervals_simple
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

Intervals = list[tuple[float, float]]

# What the cache lookups and frame readers raise when a file cannot be read.
READ_ERRORS = (OSError, RuntimeError)


def total_s(intervals: Intervals) -> float:
    return float(sum(end - start for start, end in intervals))


class UnreadableTapes:
    """
    Tapes that are missing or could not be read in this run.

    A scan report may still list their matches, but nothing that depends on them is
    called safe to rename or retire.
    """

    def __init__(self) -> None:
        self._paths: set[str] = set()

    def add(self, path: str, error: Exception) -> None:
        if path not in self:
            print(f"[consolidate] warning: cannot read {path}: {error}", flush=True)
            self.add_missing(path)

    def add_missing(self, path: str) -> None:
        self._paths.add(normalize_path(path))

    def __contains__(self, path: str) -> bool:
        return normalize_path(path) in self._paths


@dataclass(frozen=True)
class PlayableWindow:
    """
    The stretches of a tape that hold picture, in source-file seconds.

    Playable time is source time with everything outside these spans cut out.
    """
    start_s: float
    end_s: float
    spans: Intervals

    @property
    def duration_s(self) -> float:
        return total_s(self.spans)

    def to_playable(self, intervals: Intervals) -> Intervals:
        out: Intervals = []
        for start, end in intervals:
            offset = 0.0
            for span_start, span_end in self.spans:
                lo, hi = max(start, span_start), min(end, span_end)
                if hi > lo:
                    out.append((offset + (lo - span_start), offset + (hi - span_start)))
                offset += span_end - span_start
        return out

    def to_source(self, intervals: Intervals) -> Intervals:
        return merge_intervals_simple([
            (self._source_time(start), self._source_time(end, is_end=True)) for start, end in intervals if end > start
        ])

    def _source_time(self, playable_s: float, *, is_end: bool = False) -> float:
        """Where two spans meet, a stretch ends with the first span and starts with the second."""
        offset = 0.0
        source_s = playable_s
        for span_start, span_end in self.spans:
            into_span_s = playable_s - offset
            if into_span_s > 1e-6 or (into_span_s > -1e-6 and not is_end):
                source_s = span_start + max(0.0, into_span_s)
            offset += span_end - span_start
        return source_s


@dataclass
class PlayableBasis:
    """What the cache knows about where each tape's picture starts, stops and breaks off."""
    trims: dict[str, tuple[float, float]]
    hash_bounds: dict[str, tuple[float, float]]
    dead_regions: dict[str, Intervals]

    def window(self, path: str, duration_s: float) -> PlayableWindow:
        norm = normalize_path(path)
        head, tail = self.trims.get(norm, (0.0, 0.0))
        if norm in self.hash_bounds:
            first_s, last_s = self.hash_bounds[norm]
            if head <= 0.0 and min(duration_s, first_s) >= TIMELINE_HASH_EDGE_TRIM_MIN_S:
                head = first_s
            if tail <= 0.0 and duration_s - last_s >= TIMELINE_HASH_EDGE_TRIM_MIN_S:
                tail = duration_s - last_s
        start = min(duration_s, head)
        end = max(start, duration_s - tail)

        edge = max(1.0, min(5.0, float(TIMELINE_STEP_S)))
        dead = []
        for dead_start, dead_end in self.dead_regions.get(norm, []):
            dead_start, dead_end = max(start, dead_start), min(end, dead_end)
            long_enough = dead_end - dead_start >= max(1.0, TIMELINE_INTERNAL_DEAD_AUDIO_GAP_MIN_S)
            if long_enough and dead_start - start > edge and end - dead_end > edge:
                dead.append((dead_start, dead_end))
        return PlayableWindow(start, end, interval_complement(dead, start_s=start, end_s=end))


def _cached_trim(path: str, timeline: dict) -> tuple[float, float] | None:
    """The trim stored with a tape's timeline hashes, unless the file has changed since."""
    trim = timeline.get("trim")
    if not isinstance(trim, (list, tuple)) or len(trim) < 2:
        return None
    if os.path.exists(path) and "mtime" in timeline:
        if abs(float(timeline["mtime"] or 0.0) - os.path.getmtime(path)) > 0.5:
            return None
    return max(0.0, float(trim[0])), max(0.0, float(trim[1]))


def load_playable_basis(paths: list[str], unreadable: UnreadableTapes) -> PlayableBasis:
    """Collect cached trim and dead-gap analysis for these tapes, estimating trims that are missing."""
    basis = PlayableBasis({}, {}, {})
    wanted: dict[str, str] = {}
    for path in paths:
        wanted.setdefault(normalize_path(path), path)

    store = VideoHashStore()
    for path, entry in store._data.items():
        norm = normalize_path(path)
        timeline = entry.get("timeline") if isinstance(entry, dict) else None
        if norm not in wanted or not isinstance(timeline, dict):
            continue
        trim = _cached_trim(path, timeline)
        if trim is None:
            continue
        basis.trims[norm] = trim
        try:
            dead_regions, _hit = store.get_confirmed_internal_dead_regions(path, audio_entry=entry.get("audio"))
            if dead_regions:
                basis.dead_regions[norm] = dead_regions
        except READ_ERRORS as e:
            unreadable.add(path, e)
        times = [float(row[0]) for row in timeline.get("data") or []]
        if times and max(times) > min(times):
            basis.hash_bounds[norm] = (min(times), max(times))
    store.save_if_dirty()
    cached = len(basis.trims)

    for norm, path in wanted.items():
        if norm not in basis.trims and os.path.exists(path):
            try:
                head, tail = estimate_trim_bounds(path)
            except READ_ERRORS as e:
                unreadable.add(path, e)
                head, tail = 0.0, 0.0
            basis.trims[norm] = (max(0.0, head), max(0.0, tail))
    print(
        f"[consolidate] playable range known for {len(basis.trims)} file(s) "
        f"(cached={cached}, estimated={len(basis.trims) - cached}, "
        f"with dead gaps={len(basis.dead_regions)})",
        flush=True,
    )
    return basis


class TapeHashes:
    """Filtered timeline hashes and anchors, computed at most once per run. Raises READ_ERRORS."""

    def __init__(self) -> None:
        self.store = VideoHashStore()
        self._timelines: dict[str, list[tuple[float, int]]] = {}
        self._anchors: dict[str, dict[str, list[tuple[float, bytes]]]] = {}

    def timeline(self, path: str) -> list[tuple[float, int]]:
        if path not in self._timelines:
            raw, _trim = self.store.get_timeline(path, step_s=TIMELINE_STEP_S)
            self._timelines[path] = filter_hash_seq(
                [(t, bytes_to_int64(h)) for t, h in raw],
                min_bitcount=TIMELINE_MIN_BITCOUNT,
                max_bitcount=TIMELINE_MAX_BITCOUNT,
                collapse_runs=False,
            )
        return self._timelines[path]

    def anchors(self, path: str) -> dict[str, list[tuple[float, bytes]]]:
        if path not in self._anchors:
            self._anchors[path], _trim = self.store.get_anchors(path, window_s=ANCHOR_WINDOW_S, step_s=ANCHOR_STEP_S)
        return self._anchors[path]
