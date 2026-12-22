"""Compare the start and end of two videos."""

from __future__ import annotations

import numpy as np

from dedupe.hashing import hamming64
from dedupe.settings import ANCHOR_HAMMING_THRESH, ANCHOR_MAX_MAD_S, ANCHOR_MIN_FRACTION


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
    t_hashes = [h for _, h in targets]

    offsets: list[float] = []
    num_good = 0
    for t_s, qh in queries:
        best = 65
        best_idx = -1
        for idx, th in enumerate(t_hashes):
            d = hamming64(qh, th)
            if d < best:
                best = d
                best_idx = idx
                if best == 0:
                    break
        if best_idx >= 0 and best <= hamming_thresh:
            num_good += 1
            ref_s = targets[best_idx][0]
            offsets.append(t_s - ref_s)

    if num_good == 0:
        return 0.0, 0.0, float("inf")

    offs = np.array(offsets, dtype=np.float64)
    med = float(np.median(offs))
    mad = float(np.median(np.abs(offs - med)))
    return num_good / float(len(queries)), med, mad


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
    offsets: list[float] = []
    good = 0
    b_hashes = [h for _, h in b_list]
    for t_a, h_a in a_list:
        best = 65
        best_idx = -1
        for idx, h_b in enumerate(b_hashes):
            d = hamming64(h_a, h_b)
            if d < best:
                best = d
                best_idx = idx
                if best == 0:
                    break
        if best_idx >= 0 and best <= hamming_thresh:
            good += 1
            t_b = b_list[best_idx][0]
            offsets.append(t_a - t_b)
    if good == 0:
        return 0.0, float("inf"), 0.0
    offs = np.array(offsets, dtype=np.float64)
    med = float(np.median(offs))
    mad = float(np.median(np.abs(offs - med)))
    frac = good / float(len(a_list))
    return med, mad, frac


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
