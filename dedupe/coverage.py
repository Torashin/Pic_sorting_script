"""How much of each tape the matches cover."""

from __future__ import annotations

from dataclasses import dataclass, field

import numpy as np
import pandas as pd

from dedupe.coverage_text import describe_uncertain, describe_unmatched
from dedupe.intervals import interval_complement, merge_intervals_simple, parse_segments_text
from dedupe.playable import Intervals, PlayableBasis, PlayableWindow, total_s
from dedupe.settings import (
    TIMELINE_COVERAGE_BRIDGE_FRAC_OF_B,
    TIMELINE_COVERAGE_BRIDGE_MAX_S,
    TIMELINE_COVERAGE_BRIDGE_MIN_S,
    TIMELINE_COVERAGE_FULL_MAX_MISSING_S,
    TIMELINE_COVERAGE_FULL_MIN_PCT,
    TIMELINE_STEP_S,
)
from dedupe.video_files import normalize_path


@dataclass(frozen=True)
class Amount:
    """Seconds covered out of a duration."""
    covered_s: float
    duration_s: float

    @property
    def pct(self) -> float:
        if self.duration_s <= 0.0:
            return 0.0
        return max(0.0, min(100.0, 100.0 * self.covered_s / self.duration_s))

    @property
    def missing_s(self) -> float:
        return max(0.0, self.duration_s - self.covered_s)

    @property
    def is_full(self) -> bool:
        return (
            self.pct >= TIMELINE_COVERAGE_FULL_MIN_PCT
            or self.missing_s <= TIMELINE_COVERAGE_FULL_MAX_MISSING_S
        )


@dataclass
class UniqueFootage:
    """
    What B preserves of an A tape's own footage, counting replayed stretches once.

    The missing and uncertain segments are in source-file seconds.
    """
    amount: Amount
    sections: int = 0
    repeated_s: float = 0.0
    uncertain_text: str = ""
    missing: Intervals = field(default_factory=list)
    uncertain: Intervals = field(default_factory=list)


@dataclass
class TapeCoverage:
    """
    The part of one tape that its matches cover.

    covered and uncertain are in playable time. matched_source and unbridged_source
    are the matched segments as reported, in source-file time.
    """
    path: str
    window: PlayableWindow
    amount: Amount
    raw: Amount
    bridge_gap_s: float = 0.0
    raw_sections: int = 0
    covered: Intervals = field(default_factory=list)
    uncertain: Intervals = field(default_factory=list)
    matched_source: Intervals = field(default_factory=list)
    unbridged_source: Intervals = field(default_factory=list)
    unmatched_text: str = ""
    uncertain_text: str = ""
    unique: UniqueFootage | None = None  # A tapes only

    @property
    def sections(self) -> int:
        return len(self.covered)

    @property
    def missing_start_s(self) -> float:
        return self.covered[0][0] if self.covered else self.amount.duration_s

    @property
    def missing_end_s(self) -> float:
        return max(0.0, self.amount.duration_s - self.covered[-1][1]) if self.covered else 0.0


def blank_coverage(path: str, window: PlayableWindow, side: str) -> TapeCoverage:
    """The record for a tape that has no match."""
    nothing = Amount(0.0, window.duration_s)
    unique = UniqueFootage(nothing) if side == "a" else None
    return TapeCoverage(path, window, nothing, nothing, unique=unique)


def _reported_segments(row: dict, side: str, kinds: tuple[str, ...]) -> Intervals:
    """The first complete segment list of these kinds. A list ending in "..." was cut short in the report."""
    for kind in kinds:
        text = row[f"timeline_est_segments_{side}_{kind}"]
        segments = parse_segments_text(text)
        if segments and "..." not in text:
            return segments
    return []


def _matched_segments(row: dict, side: str) -> Intervals:
    segments = _reported_segments(row, side, ("strict",))
    if segments:
        return segments
    start, end = row[f"timeline_est_{side}_start_s"], row[f"timeline_est_{side}_end_s"]
    return [(start, end)] if end > start else []


def _unbridged_segments(row: dict, side: str) -> Intervals:
    segments = _reported_segments(row, side, ("raw", "strict"))
    if segments:
        return segments
    start = row[f"timeline_est_{side}_start_s"]
    end = start + row["timeline_est_overlap_raw_s"]
    duration = row[f"timeline_est_duration_{side}_s"]
    if duration < end:
        end = duration
    return [(start, end)] if end > start else []


def _source_duration_s(rows: pd.DataFrame, side: str) -> float:
    """The longer of the durations the reports give, so that no reported segment is clipped."""
    timeline = rows[f"timeline_est_duration_{side}_s"].dropna()
    reported = [
        value
        for col in rows.columns if col.endswith(f"__duration_{side} (s)")
        for value in pd.to_numeric(rows[col], errors="coerce").dropna()
    ]
    return max(
        float(timeline.median()) if not timeline.empty else 0.0,
        float(np.median(reported)) if reported else 0.0,
    )


def _uncertain_gaps(covered: Intervals, duration_s: float, bridge_gap_s: float) -> Intervals:
    """
    Gaps short enough that the matcher may have missed an overlap there.

    Only unmatched stretches can be uncertain; accepted matches stay covered.
    """
    internal_max_s = min(300.0, max(45.0, 0.75 * bridge_gap_s))
    edge_max_s = min(120.0, max(15.0, 0.20 * bridge_gap_s))
    edge = 0.5 * float(TIMELINE_STEP_S)
    uncertain = []
    for start, end in interval_complement(covered, start_s=0.0, end_s=duration_s):
        at_edge = start <= edge or end >= duration_s - edge
        if end - start <= (edge_max_s if at_edge else internal_max_s):
            uncertain.append((start, end))
    return uncertain


def _measure_tape(rows: pd.DataFrame, side: str, basis: PlayableBasis, runtime_s: float) -> TapeCoverage:
    path = rows[f"file_{side}"].iloc[0]
    # A file that is longer now than when it was scanned has footage that no report has compared.
    window = basis.window(path, max(runtime_s, _source_duration_s(rows, side)))
    records = rows.to_dict("records")
    matched = [seg for row in records for seg in _matched_segments(row, side)]
    unbridged = [seg for row in records for seg in _unbridged_segments(row, side)]

    duration_s = window.duration_s
    bridge_gap_s = min(
        TIMELINE_COVERAGE_BRIDGE_MAX_S,
        max(TIMELINE_COVERAGE_BRIDGE_MIN_S, TIMELINE_COVERAGE_BRIDGE_FRAC_OF_B * duration_s),
    )
    covered = merge_intervals_simple(window.to_playable(matched), gap_tolerance_s=bridge_gap_s)
    raw = merge_intervals_simple(window.to_playable(unbridged))
    uncertain = _uncertain_gaps(covered, duration_s, bridge_gap_s)
    return TapeCoverage(
        path=path,
        window=window,
        amount=Amount(total_s(covered), duration_s),
        raw=Amount(total_s(raw), duration_s),
        bridge_gap_s=bridge_gap_s,
        raw_sections=len(raw),
        covered=covered,
        uncertain=uncertain,
        matched_source=matched,
        unbridged_source=unbridged,
        unmatched_text=describe_unmatched(covered, duration_s),
        uncertain_text=describe_uncertain(uncertain, duration_s),
    )


def rows_by_tape(matches: pd.DataFrame, side: str) -> dict[str, pd.DataFrame]:
    """Split the match table into {normalised path: that tape's rows}."""
    return dict(list(matches.groupby(matches[f"file_{side}"].map(normalize_path))))


def measure_side(
    matches: pd.DataFrame, side: str, basis: PlayableBasis, runtimes: dict[str, float]
) -> dict[str, TapeCoverage]:
    """Measure every matched tape on one side, as {normalised path: coverage}."""
    return {
        norm: _measure_tape(rows, side, basis, runtimes.get(norm, 0.0))
        for norm, rows in rows_by_tape(matches, side).items()
    }
