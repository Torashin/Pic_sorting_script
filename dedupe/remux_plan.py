"""The Remux_Plan and Remux_Short sheets: stretches that only an A tape has."""

from __future__ import annotations

import os

import numpy as np
import pandas as pd

from dedupe.coverage import rows_by_tape
from dedupe.coverage_text import format_hms, segment_summary
from dedupe.coverage_views import TapeSummary
from dedupe.frame_probes import (
    build_timeline_descriptor_grid,
    sample_segment_probe_descriptors,
    score_segment_against_descriptor_grid,
)
from dedupe.hash_store import VideoHashStore
from dedupe.intervals import intersect_intervals_simple
from dedupe.match_groups import TapeGroup
from dedupe.playable import READ_ERRORS, UnreadableTapes, total_s
from dedupe.prior_edits import PriorEdits
from dedupe.settings import (
    REMUX_BORDERLINE_MAX_SEGMENT_S,
    REMUX_BORDERLINE_PROBE_COUNT,
    REMUX_BORDERLINE_REFINE_RADIUS_S,
    REMUX_BORDERLINE_REFINE_STEP_S,
    REMUX_BORDERLINE_SCORE_MARGIN,
    REMUX_BORDERLINE_SCORE_MIN,
    REMUX_BORDERLINE_SEARCH_STEP_S,
    REMUX_PLAN_MIN_UNIQUE_SEGMENT_S,
    REMUX_PLAN_SHORT_MIN_UNIQUE_SEGMENT_S,
)
from dedupe.timestamps import summarize_osd_candidates
from dedupe.video_files import normalize_path
from dedupe.workbook_state import REMUX_PLAN_SHEET_COLUMNS, select_existing_columns


def _dates_in_segment(path: str, start_s: float, end_s: float) -> tuple[str, str]:
    """First and last month seen on screen within a segment, from the cached date scan."""
    scan = (VideoHashStore()._data.get(path) or {}).get("osd_dates") or {}
    seen = []
    for candidate in (scan.get("data") or {}).get("candidates") or []:
        t_s = pd.to_numeric(candidate.get("t_s"), errors="coerce")
        if start_s <= t_s <= end_s:
            seen.append(candidate)
    if not seen:
        return "", ""
    summary = summarize_osd_candidates(seen)
    return summary.get("osd_month_year_start") or "", summary.get("osd_month_year_end") or ""


def _best_starts(probes: list, grid: dict, lo: float, hi: float, step: float) -> tuple[float, float, float]:
    """Slide the segment over the grid. Returns (best start, best score, second best score)."""
    best_start, best, second = lo, -1.0, -1.0
    for start in np.arange(lo, hi + 1e-6, step).tolist():
        score, probes_used = score_segment_against_descriptor_grid(probes, grid, start)
        if probes_used < 2:
            continue
        if score > best:
            best_start, best, second = start, score, best
        elif score > second:
            second = score
    return best_start, best, second


class BorderlineFinder:
    """Search the matched B tapes for the picture of a short segment that nearly matched."""

    def __init__(self, matches: pd.DataFrame, unreadable: UnreadableTapes) -> None:
        self._rows = rows_by_tape(matches, "a")
        self._unreadable = unreadable
        self._grids: dict[str, dict] = {}

    def _find_in(self, probes: list, file_b: str, duration_b: float, length_s: float) -> tuple[float, float] | None:
        """The start and score of the segment's place in one B tape, if one place stands out."""
        if file_b not in self._grids:
            self._grids[file_b] = build_timeline_descriptor_grid(
                file_b, duration_s=duration_b, step_s=REMUX_BORDERLINE_SEARCH_STEP_S
            )
        last_start = duration_b - length_s
        coarse_start, coarse, second = _best_starts(
            probes, self._grids[file_b], 0.0, last_start, REMUX_BORDERLINE_SEARCH_STEP_S
        )
        if coarse <= -1.0:
            return None
        lo = max(0.0, coarse_start - REMUX_BORDERLINE_REFINE_RADIUS_S)
        hi = min(last_start, coarse_start + REMUX_BORDERLINE_REFINE_RADIUS_S)
        fine_grid = build_timeline_descriptor_grid(
            file_b,
            start_s=lo,
            duration_s=hi - lo + length_s + REMUX_BORDERLINE_REFINE_STEP_S,
            step_s=REMUX_BORDERLINE_REFINE_STEP_S,
        )
        fine_start, fine, _second = _best_starts(probes, fine_grid, lo, hi, REMUX_BORDERLINE_REFINE_STEP_S)
        start, score = (fine_start, fine) if fine > coarse else (coarse_start, coarse)
        if score < REMUX_BORDERLINE_SCORE_MIN:
            return None
        if second > -0.5 and score - second < REMUX_BORDERLINE_SCORE_MARGIN:
            return None
        return start, score

    def find(self, file_a: str, start_s: float, end_s: float) -> dict[str, object]:
        """The borderline_maybe_* columns for this segment, or {} when nothing stands out."""
        length_s = end_s - start_s
        if length_s > REMUX_BORDERLINE_MAX_SEGMENT_S:
            return {}
        try:
            probes = sample_segment_probe_descriptors(file_a, start_s, end_s, probe_count=REMUX_BORDERLINE_PROBE_COUNT)
        except READ_ERRORS as e:
            self._unreadable.add(file_a, e)
            return {}
        if len(probes) < 2:
            return {}
        found = []
        for row in self._rows[normalize_path(file_a)].to_dict("records"):
            file_b, duration_b = row["file_b"], row["timeline_est_duration_b_s"]
            try:
                place = self._find_in(probes, file_b, duration_b, length_s) if duration_b > length_s else None
            except READ_ERRORS as e:
                self._unreadable.add(file_b, e)
                continue
            if place:
                found.append((-place[1], -row["confidence_score"], place[0], file_b, duration_b))
        if not found:
            return {}
        minus_score, _confidence, b_start, file_b, duration_b = min(found)
        b_end = min(duration_b, b_start + length_s)
        name = os.path.basename(file_b)
        return {
            "borderline_maybe_file_b_name": name,
            "borderline_maybe_b_start_s": round(b_start, 1),
            "borderline_maybe_b_end_s": round(b_end, 1),
            "borderline_maybe_summary": (
                f"possible visual match to {name} around {format_hms(b_start)}-{format_hms(b_end)} "
                f"(descriptor search score {-minus_score:.2f})"
            ),
        }


def _segment_status(length_s: float, uncertain_s: float) -> str:
    if uncertain_s <= 0.0:
        return "definite_unique"
    if uncertain_s >= length_s - 1e-6:
        return "borderline_maybe_match"
    return "mixed_unique_and_borderline"


def _segment_rows(group_id: str, tape: TapeSummary, prior: PriorEdits, finder: BorderlineFinder) -> list[dict]:
    unique = tape.coverage.unique
    dates = tape.date_columns
    shared = {
        "group_id": group_id,
        "file_a_name": os.path.basename(tape.path),
        "matched_file_b_names": " | ".join(tape.match_names),
        "file_a_unique_summary": tape.text,
        "file_a_osd_month_year_start": dates["osd_month_year_start"],
        "file_a_osd_month_year_end": dates["osd_month_year_end"],
        "source_file_path": tape.path,
        "video_runtime_s": round(tape.runtime_s, 1),
        "runtime_ex_dead_and_duplicate_s": round(unique.amount.duration_s, 1),
    }
    rows = []
    for start_s, end_s in unique.missing:
        length_s = end_s - start_s
        if length_s < REMUX_PLAN_SHORT_MIN_UNIQUE_SEGMENT_S:
            continue
        uncertain_s = total_s(intersect_intervals_simple([(start_s, end_s)], unique.uncertain))
        status = _segment_status(length_s, uncertain_s)
        borderline = {} if status == "definite_unique" else finder.find(tape.path, start_s, end_s)
        if status == "borderline_maybe_match" and not borderline:
            status = "uncertain_unresolved"
        first_month, last_month = _dates_in_segment(tape.path, start_s, end_s)
        rows.append({
            **shared,
            "segment_index": len(rows) + 1,
            "unique_segment_status": status,
            "borderline_maybe_file_b_name": "",
            "borderline_maybe_b_start_s": "",
            "borderline_maybe_b_end_s": "",
            "borderline_maybe_summary": "",
            **borderline,
            "_length_s": length_s,
            "unique_segment_duration_s": round(length_s, 1),
            "unique_segment_summary": segment_summary(status, length_s, uncertain_s),
            "unique_segment_osd_month_year_start": first_month,
            "unique_segment_osd_month_year_end": last_month,
            "segment_start_s": round(start_s, 1),
            "segment_end_s": round(end_s, 1),
            **prior.for_segment(tape.path, start_s, end_s),
        })
    return rows


def _sheet(rows: list[dict]) -> pd.DataFrame:
    df = pd.DataFrame(rows)
    if df.empty:
        return df
    df = df.sort_values(by=["group_id", "file_a_name", "segment_start_s"]).reset_index(drop=True)
    return select_existing_columns(df, REMUX_PLAN_SHEET_COLUMNS)


def build_remux_sheets(
    groups: list[TapeGroup], matches: pd.DataFrame, prior: PriorEdits, unreadable: UnreadableTapes
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Returns (Remux_Plan, Remux_Short), split on the length worth keeping as its own clip."""
    finder = BorderlineFinder(matches, unreadable)
    rows = [row for g in groups for tape in g.a_tapes for row in _segment_rows(g.group_id, tape, prior, finder)]
    long = [row for row in rows if row["_length_s"] >= REMUX_PLAN_MIN_UNIQUE_SEGMENT_S]
    short = [row for row in rows if row["_length_s"] < REMUX_PLAN_MIN_UNIQUE_SEGMENT_S]
    print(f"[consolidate] remux plan: long_rows={len(long)}, short_rows={len(short)}", flush=True)
    return _sheet(long), _sheet(short)
