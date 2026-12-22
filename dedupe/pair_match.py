"""Decide whether two hash sequences share footage, and at what offset."""

from __future__ import annotations

import math
import sys
from typing import List, Tuple

from dedupe.alignment import AlignGates, AlignGrid, MatchBins, evaluate_alignment, peak_votes, rescue_alignment
from dedupe.hashing import hamming_hex, iter_hash_matches
from dedupe.settings import (
    SHORT_CLIP_DURATION_RATIO_MIN,
    SHORT_CLIP_DURATION_RELAX_MAX_S,
    TIMELINE_SPEED_RATIO_FIXED,
)


def spawn_pool_supported_in_this_launch() -> tuple[bool, str]:
    """
    Windows multiprocessing "spawn" requires a real script path for __main__.
    Interactive launches (stdin / -c) expose virtual paths (<stdin>/<string>)
    and child bootstrap fails. Return (supported, descriptor).
    """
    main_mod = sys.modules.get("__main__")
    main_file = getattr(main_mod, "__file__", "") if main_mod else ""
    descriptor = str(main_file or "")
    if not descriptor:
        return False, "<no-main-file>"
    if "<stdin>" in descriptor or "<string>" in descriptor:
        return False, descriptor
    if descriptor.startswith("<") and descriptor.endswith(">"):
        return False, descriptor
    return True, descriptor


def resolve_timeline_speed_search(
    enable_sweep: bool,
    ratio_min: float,
    ratio_max: float,
    steps: int,
    *,
    fixed_ratio: float = TIMELINE_SPEED_RATIO_FIXED,
) -> tuple[float, float, int]:
    """
    Resolve timeline speed search settings into effective values.
    Returns (min_ratio, max_ratio, steps). If sweep is disabled or invalid,
    returns fixed-ratio search (fixed, fixed, 1).
    """
    rmin = float(min(ratio_min, ratio_max))
    rmax = float(max(ratio_min, ratio_max))
    n = int(max(1, steps))
    if bool(enable_sweep) and n > 1 and (rmax - rmin) > 1e-6:
        return rmin, rmax, n
    rfix = float(fixed_ratio)
    return rfix, rfix, 1


def _seq_span_s(seq: list[tuple[float, int]], hop_s: float) -> float:
    if not seq:
        return 0.0
    return max(float(hop_s), (float(seq[-1][0]) - float(seq[0][0])) + float(hop_s))


def _adaptive_overlap_req(requested_s: float, shorter_span_s: float, frac: float, hop_s: float) -> float:
    """Never demand more overlap than the shorter file can provide."""
    req = max(0.0, float(requested_s))
    shorter = max(0.0, float(shorter_span_s))
    if shorter <= 0.0:
        return req
    return min(req, max(float(hop_s), shorter * max(0.0, float(frac))))


def audio_match_offset(
    seq_a: list[tuple[float, int]],
    seq_b: list[tuple[float, int]],
    *,
    total_bits: int,
    hamming_thresh: int,
    bin_s: float,
    min_votes: int,
    min_overlap_s: float,
    hop_s: float,
    lsh_chunks: int,
    brute_limit: int | None = None,
    strict_hamming_thresh: int | None = None,
    strict_min_overlap_s: float | None = None,
    min_vote_fraction: float = 0.0,
    peak_ratio_min: float = 1.0,
    peak_margin: int = 0,
    speed_ratio_min: float = 1.0,
    speed_ratio_max: float = 1.0,
    speed_steps: int = 1,
    max_candidates_per_frame: int | None = None,
    long_overlap_override_s: float | None = None,
    long_overlap_vote_mult: float = 1.0,
    run_gap_mult: float = 1.5,
    mutual_overlap_ratio_min: float = 0.0,
    rank_candidates: bool = False,
) -> tuple[bool, float | None, int, float]:
    """Vote on the time offset between two hash sequences: (match, offset_s, votes, overlap_s)."""
    if not seq_a or not seq_b:
        return False, None, 0, 0.0

    hist: dict[int, int] = {}
    matches_by_bin: MatchBins = {}
    for t_a, t_b, hd in iter_hash_matches(
        seq_a,
        seq_b,
        total_bits=total_bits,
        hamming_thresh=hamming_thresh,
        lsh_chunks=lsh_chunks,
        brute_limit=brute_limit,
        max_candidates_per_frame=max_candidates_per_frame,
        rank_candidates=rank_candidates,
    ):
        bin_key = int(round((t_b - t_a) / bin_s))
        hist[bin_key] = hist.get(bin_key, 0) + 1
        matches_by_bin.setdefault(bin_key, []).append((t_a, t_b, hd))
    if not hist:
        return False, None, 0, 0.0

    min_votes_req = max(
        int(min_votes),
        int(math.ceil(float(min_vote_fraction) * min(len(seq_a), len(seq_b))))
    )
    shorter_span_s = min(_seq_span_s(seq_a, hop_s), _seq_span_s(seq_b, hop_s))
    strict_overlap_base = min_overlap_s if strict_min_overlap_s is None else strict_min_overlap_s
    gates = AlignGates(
        min_votes=min_votes_req,
        peak_ratio=peak_ratio_min,
        peak_margin=peak_margin,
        overlap_s=_adaptive_overlap_req(min_overlap_s, shorter_span_s, 0.85, hop_s),
        strict_overlap_s=_adaptive_overlap_req(strict_overlap_base, shorter_span_s, 0.75, hop_s),
        strict_votes=max(6, int(math.ceil(min_votes_req * 0.5))),
        mutual_ratio=mutual_overlap_ratio_min,
    )
    grid = AlignGrid(
        bin_s=bin_s,
        hop_s=hop_s,
        run_gap_mult=run_gap_mult,
        strict_thresh=hamming_thresh if strict_hamming_thresh is None else min(hamming_thresh, strict_hamming_thresh),
        long_overlap_s=long_overlap_override_s,
        long_votes_mult=long_overlap_vote_mult,
    )

    first = evaluate_alignment(matches_by_bin, peak_votes(hist), 1.0, gates, grid)
    if first[0]:
        return first
    return rescue_alignment(
        matches_by_bin,
        gates,
        grid,
        first,
        speed_ratio_min=speed_ratio_min,
        speed_ratio_max=speed_ratio_max,
        speed_steps=speed_steps,
    )


def effective_duration_ratio_min(shorter_duration_s: float, base_ratio_min: float) -> float:
    """
    Relax duration-ratio gating for genuinely short clips.

    Otherwise a 1-3 minute excerpt can be rejected before matching even starts
    when compared against a much longer full-tape transfer.
    """
    shorter = max(0.0, float(shorter_duration_s))
    base = max(0.0, float(base_ratio_min))
    if shorter <= float(SHORT_CLIP_DURATION_RELAX_MAX_S):
        return min(base, float(SHORT_CLIP_DURATION_RATIO_MIN))
    return base


_PAIR_ENTRIES: list[dict] | None = None


_PAIR_PARAMS: dict | None = None


def init_pair_worker(entries: list[dict], params: dict) -> None:
    global _PAIR_ENTRIES, _PAIR_PARAMS
    _PAIR_ENTRIES = entries
    _PAIR_PARAMS = params


def eval_pair_worker(pair: tuple[int, int]) -> tuple[int, int, bool, float | None, int, float]:
    i, j = pair
    seq_a = _PAIR_ENTRIES[i]["seq"]
    seq_b = _PAIR_ENTRIES[j]["seq"]
    try:
        ok, offset_s, votes, overlap_s = audio_match_offset(seq_a, seq_b, **_PAIR_PARAMS)
        return i, j, ok, offset_s, votes, overlap_s
    except MemoryError:
        # Keep long runs alive: skip this pair instead of crashing the full job.
        # votes = -1 is a sentinel used only for logging skipped memory-limited pairs.
        return i, j, False, None, -1, 0.0


def order_pair(i: int, j: int, folder_ids: list[int], paths: list[str], prefer_folder: int | None) -> tuple[int, int]:
    """
    Return (a_idx, b_idx) in a consistent order.
    - If prefer_folder is set, try to put that folder on the A side when present.
    - Otherwise order by (folder_id, path) to make it stable across runs.
    """
    fi, fj = folder_ids[i], folder_ids[j]
    if prefer_folder is not None:
        if fi == prefer_folder and fj != prefer_folder:
            return i, j
        if fj == prefer_folder and fi != prefer_folder:
            return j, i
    # fallback: stable ordering by (folder, path)
    return (i, j) if (fi, paths[i]) <= (fj, paths[j]) else (j, i)


def aligned_distance_and_time_limited(
    seq_a: List[Tuple[str, float]],
    seq_b: List[Tuple[str, float]],
    max_shift_samples: int,
    offset_limit_s: float
) -> Tuple[float, float]:
    """
    Try small temporal shifts (max_shift_samples) and compute the mean Hamming
    of overlapping sparse samples, but only if their timestamps are within offset_limit_s.
    Returns: (best_mean_hamming, average_time_shift_seconds)
    """
    if not seq_a or not seq_b:
        return 64.0, 0.0

    best_dist = 64.0
    best_time_shift = 0.0
    L1, L2 = len(seq_a), len(seq_b)
    min_shift = max(-(L2 - 1), -max_shift_samples)
    max_shift = min(L1 - 1, max_shift_samples)

    for shift in range(min_shift, max_shift + 1):
        dists, ts_list = [], []
        for i, (ha, ta) in enumerate(seq_a):
            j = i - shift
            if 0 <= j < L2:
                hb, tb = seq_b[j]
                ts = tb - ta
                if abs(ts) <= offset_limit_s:
                    dists.append(hamming_hex(ha, hb))
                    ts_list.append(ts)
        if dists:
            mean_d = sum(dists) / len(dists)
            if mean_d < best_dist:
                best_dist = mean_d
                best_time_shift = sum(ts_list) / len(ts_list)

    return best_dist, best_time_shift
