"""The Rename_Queue sheet: every tape with its group's advice and the user's own entries."""

from __future__ import annotations

import os

import numpy as np
import pandas as pd

from dedupe.coverage_views import TapeSummary
from dedupe.match_groups import TapeGroup
from dedupe.pair_review import repeated_pct
from dedupe.playable import UnreadableTapes
from dedupe.prior_edits import PriorEdits
from dedupe.video_files import normalize_path


def _tape_row(tape: TapeSummary, notes_on_others: list[str]) -> dict[str, object]:
    coverage, unique = tape.coverage, tape.coverage.unique
    return {
        "row_type": "file",
        "file_side": tape.side.upper(),
        "file_path": tape.path,
        "file_name": os.path.basename(tape.path),
        **tape.date_columns,
        "matched_file_names": " | ".join(tape.match_names),
        "same_group_file_b_summary": " | ".join(notes_on_others),
        "avg_pair_confidence_score": tape.avg_confidence,
        "video_runtime_s": round(tape.runtime_s, 1),
        "runtime_ex_dead_and_duplicate_s": round(
            unique.amount.duration_s if unique and unique.amount.duration_s > 0.0 else tape.playable_s, 1
        ),
        "timeline_a_unique_covered_est_pct": round(unique.amount.pct, 1) if unique else "",
        "timeline_a_self_repeat_redundant_pct": round(repeated_pct(coverage), 1) if unique else "",
        "timeline_coverage_est_pct": round(coverage.amount.pct, 1),
        "timeline_coverage_sections_est": coverage.sections,
        "overlap_multimatch": tape.multimatch,
        "has_internal_unmatched_gaps": tape.internal_gap,
        "has_middle_unmatched_gap": "middle" in coverage.unmatched_text,
        "coverage_summary": tape.text,
    }


def _triage_tier(
    group: TapeGroup, a_pcts: list[float], b_pcts: list[float], rows: list[dict], unreadable: UnreadableTapes
) -> str:
    """
    A: likely safe to retire the A tapes. B: spot check. C: review by hand. U: unmatched, keep.
    """
    if group.kind != "matched_group":
        return "U"
    if group.depends_on(unreadable):
        return "C"
    confidence = max(t.best_confidence for t in group.a_tapes + group.b_tapes)
    any_multimatch = any(row["overlap_multimatch"] for row in rows)
    any_gap = any(row["has_internal_unmatched_gaps"] for row in rows)
    if any(row["has_middle_unmatched_gap"] for row in rows):
        return "C"
    if min(a_pcts) >= 95.0 and min(b_pcts) >= 90.0 and confidence >= 82.0:
        # Several overlapping matches are normal for split captures. They only
        # matter when something is still left uncovered.
        settled = not any_gap and min(a_pcts) >= 99.5 and min(b_pcts) >= 99.5
        return "B" if any_multimatch and not settled else "A"
    if max(np.median(a_pcts), np.median(b_pcts)) >= 85.0 and confidence >= 72.0:
        return "B"
    if confidence >= 78.0 and not any_gap:
        return "B"
    return "C"


def _group_rows(group: TapeGroup, unreadable: UnreadableTapes) -> list[dict[str, object]]:
    rows = [_tape_row(t, group.b_notes.get(normalize_path(t.path), [])) for t in group.b_tapes + group.a_tapes]
    a_pcts = [row["timeline_a_unique_covered_est_pct"] for row in rows if row["file_side"] == "A"]
    b_pcts = [row["timeline_coverage_est_pct"] for row in rows if row["file_side"] == "B"]
    shared = {
        "group_id": group.group_id,
        "group_file_count": len(rows),
        "group_file_a_count": len(group.a_tapes),
        "group_file_b_count": len(group.b_tapes),
        "group_min_a_unique_covered_est_pct": min(a_pcts, default=np.nan),
        "group_min_b_coverage_est_pct": min(b_pcts, default=np.nan),
        "group_best_confidence_score": max(t.best_confidence for t in group.a_tapes + group.b_tapes),
        "group_any_overlap_multimatch": any(row["overlap_multimatch"] for row in rows),
        "group_any_internal_unmatched_gaps": any(row["has_internal_unmatched_gaps"] for row in rows),
        "group_any_middle_unmatched_gap": any(row["has_middle_unmatched_gap"] for row in rows),
        "triage_tier": _triage_tier(group, a_pcts, b_pcts, rows, unreadable),
    }
    return [row | shared for row in rows]


def build_rename_queue(groups: list[TapeGroup], prior: PriorEdits, unreadable: UnreadableTapes) -> pd.DataFrame:
    """One row per tape, with the groups that are safest to act on first."""
    blocks = [(group.kind, _group_rows(group, unreadable)) for group in groups]
    kinds = ("matched_group", "unmatched_a", "unmatched_b")
    blocks.sort(key=lambda block: (block[1][0]["triage_tier"], kinds.index(block[0])))
    rows = [row for _kind, block in blocks for row in block]
    for row in rows:
        row |= prior.for_tape(row["file_path"])
    return pd.DataFrame(rows)
