"""Compare the start and end of two videos."""

from __future__ import annotations

import numpy as np

from dedupe.hashing import hamming64
from dedupe.settings import ANCHOR_HAMMING_THRESH, ANCHOR_MAX_MAD_S, ANCHOR_MIN_FRACTION


def _nearest_offsets(
    queries: list[tuple[float, bytes]], targets: list[tuple[float, bytes]], hamming_thresh: int
) -> list[float]:
    """Time difference to the most similar target, for each query that has one within the threshold."""
    offsets: list[float] = []
    for t_s, query in queries:
        best = 65
        best_t = 0.0
        for target_t, target in targets:
            d = hamming64(query, target)
            if d < best:
                best, best_t = d, target_t
                if best == 0:
                    break
        if best <= hamming_thresh:
            offsets.append(t_s - best_t)
    return offsets


def _median_and_mad(offsets: list[float]) -> tuple[float, float]:
    offs = np.array(offsets, dtype=np.float64)
    med = float(np.median(offs))
    return med, float(np.median(np.abs(offs - med)))


def match_anchor_sets(
    a: list[tuple[float, bytes]],
    b: list[tuple[float, bytes]],
    *,
    hamming_thresh: int = ANCHOR_HAMMING_THRESH,
) -> tuple[float, float, float]:
    """
    For each element of the smaller set, find nearest neighbour in the larger set by Hamming.
    Keep pairs with Hamming  hamming_thresh and collect time offsets.
    Returns: (match_fraction_wrt_smaller, median_offset_s, MAD_offset_s)
    """
    if not a or not b:
        return 0.0, 0.0, float("inf")

    queries, targets = (a, b) if len(a) <= len(b) else (b, a)
    offsets = _nearest_offsets(queries, targets, hamming_thresh)
    if not offsets:
        return 0.0, 0.0, float("inf")
    med, mad = _median_and_mad(offsets)
    return len(offsets) / float(len(queries)), med, mad


def compare_anchors(
    anchorsA: dict[str, list[tuple[float, bytes]]],
    anchorsB: dict[str, list[tuple[float, bytes]]],
    *,
    hamming_thresh: int = ANCHOR_HAMMING_THRESH,
) -> dict:
    """Compare startstart and endend anchor sets and return fractions + robust offsets."""
    f1, o1, m1 = match_anchor_sets(anchorsA.get("start", []), anchorsB.get("start", []), hamming_thresh=hamming_thresh)
    f2, o2, m2 = match_anchor_sets(anchorsA.get("end",   []), anchorsB.get("end",   []), hamming_thresh=hamming_thresh)
    return {
        "start_fraction": f1, "start_offset_s": o1, "start_mad_s": m1,
        "end_fraction":   f2, "end_offset_s":   o2, "end_mad_s":   m2,
    }


def median_offset_ordered(
    a_list: list[tuple[float, bytes]],
    b_list: list[tuple[float, bytes]],
    *,
    hamming_thresh: int = ANCHOR_HAMMING_THRESH,
) -> tuple[float, float, float]:
    """
    Compute offsets in a fixed order: for each (t_a, h_a) in A, find nearest in B.
    Returns (median_offset_seconds = t_a - t_b, MAD_seconds, match_fraction_wrt_A).
    """
    if not a_list or not b_list:
        return 0.0, float("inf"), 0.0
    offsets = _nearest_offsets(a_list, b_list, hamming_thresh)
    if not offsets:
        return 0.0, float("inf"), 0.0
    med, mad = _median_and_mad(offsets)
    return med, mad, len(offsets) / float(len(a_list))


def decide_subset_match(
    stats: dict,
    *,
    min_fraction: float = ANCHOR_MIN_FRACTION,
    max_mad_s: float = ANCHOR_MAX_MAD_S,
) -> tuple[bool, str]:
    """
    Decide the relation label based on match strength at start and end.
    Labels: {"fullfull", "first_partfull", "second_partfull", "ambiguous"}.
    """
    sf, sm = stats["start_fraction"], stats["start_mad_s"]
    ef, em = stats["end_fraction"],   stats["end_mad_s"]

    start_strong = (sf >= min_fraction) and (sm <= max_mad_s)
    end_strong   = (ef >= min_fraction) and (em <= max_mad_s)

    if start_strong and end_strong:
        return True, "fullfull"
    if start_strong and not end_strong:
        return True, "first_partfull"
    if end_strong and not start_strong:
        return True, "second_partfull"
    return False, "ambiguous"
