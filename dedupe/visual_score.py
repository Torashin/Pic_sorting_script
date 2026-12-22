"""Judge one candidate pair by legacy hash alignment and/or start and end anchors."""

from __future__ import annotations

import math
from dataclasses import dataclass

from dedupe.anchors import compare_anchors, decide_subset_match, median_offset_ordered
from dedupe.pair_match import aligned_distance_and_time_limited
from dedupe.settings import ANCHOR_HAMMING_THRESH, ANCHOR_MAX_MAD_S, ANCHOR_MIN_FRACTION
from dedupe.text import format_mmss

_BASE_COLUMNS = [
    "file_a", "file_b",
    "duration_a (s)", "duration_b (s)",
    "size_a (MB)", "size_b (MB)",
    "match_confidence",
]
_LEGACY_COLUMNS = [
    "avg_frame_diff (064)",
    "legacy_best_aligned_diff (064)",
    "legacy_time_shift_s",
]
_ANCHOR_COLUMNS = [
    "relation", "relation_dir", "full_clip", "subset_clip",
    "subset_start_in_full_s", "subset_start_mm:ss",
    "start_match_fraction", "start_offset_s", "start_offset_mad_s",
    "end_match_fraction",   "end_offset_s",   "end_offset_mad_s",
]
COLUMNS = {
    "legacy": _BASE_COLUMNS + _LEGACY_COLUMNS,
    "anchors": _BASE_COLUMNS + _ANCHOR_COLUMNS,
    "both": _BASE_COLUMNS + _LEGACY_COLUMNS + _ANCHOR_COLUMNS,
}


@dataclass
class VisualFile:
    path: str
    fid: int
    size: int
    duration: float
    avg_hex: str | None
    seq: list | None


def _legacy_score(a: VisualFile, b: VisualFile, align_threshold: float, offset_limit_s: float):
    """Return (accepted, score, report cells)."""
    sec_per = (a.duration / len(a.seq)) if a.seq else float('inf')
    max_shift = int(offset_limit_s / sec_per) if math.isfinite(sec_per) and sec_per > 0 else 0
    best_h, best_ts = aligned_distance_and_time_limited(a.seq, b.seq, max_shift, offset_limit_s)
    dist_score = max(0.0, 1.0 - (float(best_h) / max(1.0, float(align_threshold) * 1.5)))
    shift_score = max(0.0, 1.0 - (abs(float(best_ts)) / max(1.0, float(offset_limit_s) * 1.5)))
    cells = {
        "legacy_best_aligned_diff (064)": best_h,
        "legacy_time_shift_s": round(best_ts, 1),
    }
    return best_h <= align_threshold, 0.8 * dist_score + 0.2 * shift_score, cells


def _subset_roles(relation: str, duration_a: float, duration_b: float, anchors_a: dict, anchors_b: dict) -> dict:
    """For a part/full match, say which file is the full one and where the part starts in it."""
    cells = {"relation_dir": relation, "full_clip": None, "subset_clip": None, "subset_start_in_full_s": None}
    edge = {"first_partfull": ("start", "first_part"), "second_partfull": ("end", "second_part")}.get(relation)
    if edge is None:
        return cells
    # A 5% duration difference or less leaves the direction ambiguous.
    if duration_a > 1.05 * duration_b:
        full, subset, part, whole = "A", "B", anchors_b, anchors_a
    elif duration_b > 1.05 * duration_a:
        full, subset, part, whole = "B", "A", anchors_a, anchors_b
    else:
        return cells
    anchor, role = edge
    med, _mad, _ = median_offset_ordered(part[anchor], whole[anchor], hamming_thresh=ANCHOR_HAMMING_THRESH)
    return {
        "relation_dir": f"{full}=full, {subset}={role}",
        "full_clip": full,
        "subset_clip": subset,
        "subset_start_in_full_s": round(-med, 1),
    }


def _finite_round(value: float) -> float | None:
    return round(value, 1) if math.isfinite(value) else None


def _anchor_score(a: VisualFile, b: VisualFile, anchors_a: dict, anchors_b: dict):
    """Return (accepted, score, report cells)."""
    stats = compare_anchors(anchors_a, anchors_b, hamming_thresh=ANCHOR_HAMMING_THRESH)
    ok, relation = decide_subset_match(stats, min_fraction=ANCHOR_MIN_FRACTION, max_mad_s=ANCHOR_MAX_MAD_S)
    roles = _subset_roles(relation if ok else "", a.duration, b.duration, anchors_a, anchors_b)
    if not ok:
        roles["relation_dir"] = relation
    cells = {
        "relation": relation,
        **roles,
        "subset_start_mm:ss": format_mmss(roles["subset_start_in_full_s"]),
        # Symmetric quality stats for transparency.
        "start_match_fraction": round(stats["start_fraction"], 3),
        "start_offset_s": round(stats["start_offset_s"], 1),
        "start_offset_mad_s": _finite_round(stats["start_mad_s"]),
        "end_match_fraction": round(stats["end_fraction"], 3),
        "end_offset_s": round(stats["end_offset_s"], 1),
        "end_offset_mad_s": _finite_round(stats["end_mad_s"]),
    }
    frac_score = max(float(stats["start_fraction"]), float(stats["end_fraction"]))
    mads = [float(m) for m in (stats["start_mad_s"], stats["end_mad_s"]) if math.isfinite(float(m))]
    mad_score = max(0.0, 1.0 - (min(mads) / max(1e-6, float(ANCHOR_MAX_MAD_S) * 2.0))) if mads else 0.0
    return ok, 0.75 * frac_score + 0.25 * mad_score, cells


def score_pair(
    a: VisualFile,
    b: VisualFile,
    *,
    mode: str,
    anchors: tuple[dict, dict] | None,
    faiss_distance: float | None,
    align_threshold: float,
    align_offset_limit_s: float,
) -> dict | None:
    """Return the report row for a matching pair, or None."""
    row = {
        "file_a": a.path,
        "file_b": b.path,
        "size_a (MB)": round(a.size / (1024 * 1024), 2),
        "size_b (MB)": round(b.size / (1024 * 1024), 2),
        "duration_a (s)": round(a.duration, 1),
        "duration_b (s)": round(b.duration, 1),
    }
    accepted_scores: list[float] = []
    scores: list[float] = []
    if mode in ("legacy", "both"):
        row["avg_frame_diff (064)"] = faiss_distance
        ok, score, cells = _legacy_score(a, b, align_threshold, align_offset_limit_s)
        row.update(cells)
        scores.append(score)
        accepted_scores += [score] if ok else []
    if mode in ("anchors", "both"):
        ok, score, cells = _anchor_score(a, b, *anchors)
        row.update(cells)
        scores.append(score)
        accepted_scores += [score] if ok else []
    if not accepted_scores:
        return None
    # "both" reports the better score even when only one method accepted the pair.
    row["match_confidence"] = round(float(max(scores)), 3)
    return row
