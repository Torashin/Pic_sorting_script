"""Coverage, ambiguity and review columns for each matched pair."""

from __future__ import annotations

import numpy as np
import pandas as pd

from dedupe.coverage import TapeCoverage
from dedupe.coverage_text import clash_hint, coverage_phrase
from dedupe.intervals import intersect_intervals_simple
from dedupe.playable import UnreadableTapes, total_s
from dedupe.settings import TIMELINE_COVERAGE_FULL_MIN_PCT, TIMELINE_COVERAGE_MOSTLY_MIN_PCT
from dedupe.video_files import normalize_path

SAFE_A_COVERAGE_MIN_PCT = 95.0
LOW_CONFIDENCE = 70.0
RENAME_MIN_CONFIDENCE = 85.0
RENAME_MIN_OVERLAP_S = 120.0

Tapes = dict[str, TapeCoverage]


def describe_tape(tape: TapeCoverage, match_count: int) -> str:
    """One line on how much of a tape is covered. For an A tape this counts only its own footage."""
    if tape.unique is None:
        return coverage_phrase(
            "file_b", tape.amount, match_count, tape.sections, tape.unmatched_text, tape.uncertain_text
        )
    unique = tape.unique
    return coverage_phrase(
        "file_a unique content", unique.amount, match_count, unique.sections, tape.unmatched_text, unique.uncertain_text
    )


def add_coverage_columns(df: pd.DataFrame, side: str, tapes: Tapes) -> None:
    """Copy each tape's coverage onto its rows."""
    found = [tapes[normalize_path(p)] for p in df[f"file_{side}"]]
    prefix = f"timeline_{side}"
    columns = {
        "coverage_est_s": [t.amount.covered_s for t in found],
        "coverage_raw_s": [t.raw.covered_s for t in found],
        "duration_est_s": [t.amount.duration_s for t in found],
        "coverage_est_pct": [t.amount.pct for t in found],
        "coverage_raw_pct": [t.raw.pct for t in found],
    }
    if side == "a":
        columns |= {
            "unique_covered_est_s": [t.unique.amount.covered_s for t in found],
            "unique_duration_est_s": [t.unique.amount.duration_s for t in found],
            "unique_covered_est_pct": [t.unique.amount.pct for t in found],
            "self_repeat_redundant_s": [t.unique.repeated_s for t in found],
            "self_repeat_redundant_pct": [repeated_pct(t) for t in found],
        }
        df["timeline_a_unique_coverage_sections_est"] = [t.unique.sections for t in found]
    for name, values in columns.items():
        df[f"{prefix}_{name}"] = pd.Series(values, index=df.index, dtype=float).round(1)
    df[f"{prefix}_coverage_sections_est"] = [t.sections for t in found]
    df[f"{prefix}_coverage_sections_raw"] = [t.raw_sections for t in found]
    df[f"{prefix}_has_unmatched_parts"] = [not t.amount.is_full for t in found]
    df[f"{prefix}_has_internal_unmatched_gaps"] = [t.sections >= 2 and not t.amount.is_full for t in found]

    match_counts = df.groupby(f"file_{side}")[f"file_{side}"].transform("size")
    df[f"file_{side}_candidate_count"] = match_counts.astype(int)
    df[f"file_{side}_group_summary"] = [describe_tape(t, n) for t, n in zip(found, match_counts)]


def repeated_pct(tape: TapeCoverage) -> float:
    duration_s = tape.amount.duration_s
    return min(100.0, 100.0 * tape.unique.repeated_s / duration_s) if duration_s > 0.0 else 0.0


def add_clash_columns(df: pd.DataFrame, side: str) -> None:
    """Flag rows whose matched stretch overlaps another match on the same tape."""
    counts = pd.Series(0, index=df.index, dtype=int)
    seconds = pd.Series(0.0, index=df.index, dtype=float)
    placed = df[df[f"timeline_est_{side}_end_s"] > df[f"timeline_est_{side}_start_s"]]
    for _path, rows in placed.groupby(f"file_{side}"):
        spans = dict(zip(rows.index, zip(rows[f"timeline_est_{side}_start_s"], rows[f"timeline_est_{side}_end_s"])))
        for idx, (start, end) in spans.items():
            others = [(s, e) for other, (s, e) in spans.items() if other != idx and e > start and s < end]
            counts[idx] = len(others)
            seconds[idx] = total_s(intersect_intervals_simple([(start, end)], others))
    overlap = df["timeline_overlap_exact_s"]
    pct = (100.0 * seconds / overlap).where(overlap > 0.0, 0.0).clip(lower=0.0, upper=100.0)
    prefix = f"timeline_{side}_overlap"
    df[f"{prefix}_clash_count"] = counts
    df[f"{prefix}_clash_s"] = seconds.round(1)
    df[f"{prefix}_clash_pct"] = pct.round(1)
    df[f"{prefix}_multimatch"] = counts > 0


def _mostly_covered(pct: float) -> bool:
    return TIMELINE_COVERAGE_MOSTLY_MIN_PCT <= pct < TIMELINE_COVERAGE_FULL_MIN_PCT


def _match_summary(row: dict, a_tapes: Tapes, b_tapes: Tapes) -> str:
    parts = []
    for side, other in (("b", "a"), ("a", "b")):
        if row[f"timeline_{side}_overlap_multimatch"]:
            hint = clash_hint(row[f"timeline_{side}_overlap_clash_s"], row[f"timeline_{side}_overlap_clash_pct"])
            parts.append(f"{side.upper()}-interval overlaps another file_{other} match ({hint})")
    for side in ("b", "a"):
        if row[f"timeline_{side}_has_internal_unmatched_gaps"]:
            parts.append(f"internal unmatched gap(s) remain in file_{side}")
    b_tape = b_tapes[normalize_path(row["file_b"])]
    unique = a_tapes[normalize_path(row["file_a"])].unique
    if b_tape.uncertain_text and _mostly_covered(row["timeline_b_coverage_est_pct"]):
        parts.append(f"file_b has {b_tape.uncertain_text}")
    if unique.uncertain_text and _mostly_covered(row["timeline_a_unique_covered_est_pct"]):
        parts.append(f"file_a unique-content has {unique.uncertain_text}")
    if row["timeline_a_self_repeat_redundant_pct"] >= 5.0:
        parts.append(f"file_a contains ~{row['timeline_a_self_repeat_redundant_pct']:.1f}% repeated playback")
    return "; ".join(parts) or "clean timeline placement (no overlap clash / no internal gap flags)"


def add_review_columns(df: pd.DataFrame, a_tapes: Tapes, b_tapes: Tapes, unreadable: UnreadableTapes) -> None:
    """
    Flag the pairs that need a person to look, and those safe to rename.

    A tape split over several matches is normal, so partial coverage alone is no flag.
    """
    df["match_summary"] = [_match_summary(row, a_tapes, b_tapes) for row in df.to_dict("records")]

    confidence = df["confidence_score"]
    a_covered_pct = df["timeline_a_unique_covered_est_pct"]
    clash = (
        (df["timeline_b_overlap_clash_pct"] > 5.0)
        | (df["timeline_a_overlap_clash_pct"] > 5.0)
        | ((df["timeline_b_overlap_multimatch"] | df["timeline_a_overlap_multimatch"]) & (confidence < LOW_CONFIDENCE))
    )
    a_gap = a_covered_pct < SAFE_A_COVERAGE_MIN_PCT
    low_confidence = confidence < LOW_CONFIDENCE
    cannot_read = pd.Series(
        [a in unreadable or b in unreadable for a, b in zip(df["file_a"], df["file_b"])], index=df.index, dtype=bool
    )
    flags = {
        "missing_or_unreadable_tape": cannot_read,
        "overlap_multimatch": clash,
        "a_unique_coverage_lt_95pct": a_gap,
        "low_confidence": low_confidence,
    }
    df["review_flags"] = [
        ";".join(name for name, raised in zip(flags, row) if raised) for row in zip(*flags.values())
    ]
    df["needs_review"] = df["review_flags"] != ""
    df["review_priority"] = np.where(clash | cannot_read, "high", np.where(a_gap | low_confidence, "medium", "none"))

    df["file_b_part_order"] = (
        df.groupby("file_b")["timeline_est_b_start_s"].rank(method="dense", na_option="bottom").astype(int)
    )
    df["rename_ready"] = (
        ~df["needs_review"]
        & (confidence >= RENAME_MIN_CONFIDENCE)
        & (df["timeline_est_overlap_s"] >= RENAME_MIN_OVERLAP_S)
    )
    if "matched_by_timeline" in df.columns:
        df["rename_ready"] &= df["matched_by_timeline"]

    # Nothing fills these in any more. They hold their place so the sheet's columns stay put.
    df["anchor_full_full_conflict"] = False
    df["timeline_gap_verify_status"] = ""
    df["timeline_gap_verify_notes"] = ""


def sort_pairs(df: pd.DataFrame) -> pd.DataFrame:
    """Strongest file_b groups first, and the strongest pairs first within a group."""
    order = [
        ("group_best_confidence", False),
        ("group_confidence_gap", False),
        ("_file_b", True),
        ("confidence_score", False),
        ("evidence_score", False),
        ("matched_by_count", False),
        ("_file_a", True),
    ]
    keyed = df.assign(_file_a=df["file_a"].map(normalize_path), _file_b=df["file_b"].map(normalize_path))
    keyed = keyed.sort_values(by=[c for c, _ in order], ascending=[up for _, up in order])
    return keyed.drop(columns=["_file_a", "_file_b"]).reset_index(drop=True)
