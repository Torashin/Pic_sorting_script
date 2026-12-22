"""Decide whether two hash sequences share footage, and at what offset."""

from __future__ import annotations

import math
import sys
from typing import List, Tuple

import numpy as np

from dedupe.hashing import (
    build_audio_lsh,
    collect_lsh_candidates,
    filter_hash_seq,
    hamming_hex,
    hamming_int,
    longest_time_run,
)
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
    min_bitcount: int | None = None,
    max_bitcount: int | None = None,
    speed_ratio_min: float = 1.0,
    speed_ratio_max: float = 1.0,
    speed_steps: int = 1,
    max_candidates_per_frame: int | None = None,
    long_overlap_override_s: float | None = None,
    long_overlap_vote_mult: float = 1.0,
    run_gap_mult: float = 1.5,
    mutual_overlap_ratio_min: float = 0.0,
) -> tuple[bool, float | None, int, float]:
    def _seq_span_s(seq_local: list[tuple[float, int]], hop_local: float) -> float:
        if not seq_local:
            return 0.0
        try:
            first_t = float(seq_local[0][0])
            last_t = float(seq_local[-1][0])
        except Exception:
            return 0.0
        return max(float(hop_local), (last_t - first_t) + float(hop_local))

    def _adaptive_overlap_req(requested_s: float, shorter_span_s: float, frac: float) -> float:
        req = max(0.0, float(requested_s))
        shorter = max(0.0, float(shorter_span_s))
        if shorter <= 0.0:
            return req
        return min(req, max(float(hop_s), shorter * max(0.0, float(frac))))

    # Backward-compatible path (used by timeline mode): legacy acceptance gates,
    # with optional candidate downsampling to bound hot buckets.
    if (
        strict_hamming_thresh is None
        and strict_min_overlap_s is None
        and min_vote_fraction <= 0.0
        and peak_ratio_min <= 1.0
        and peak_margin <= 0
        and min_bitcount is None
        and max_bitcount is None
    ):
        if not seq_a or not seq_b:
            return False, None, 0, 0.0

        hist: dict[int, int] = {}
        matches_by_bin: dict[int, list[tuple[float, float]]] = {}

        use_brute = False
        if brute_limit is not None:
            if len(seq_a) * len(seq_b) <= brute_limit:
                use_brute = True

        if use_brute:
            for t_a, h_a in seq_a:
                for t_b, h_b in seq_b:
                    if hamming_int(h_a, h_b) <= hamming_thresh:
                        offset = t_b - t_a
                        bin_key = int(round(offset / bin_s))
                        hist[bin_key] = hist.get(bin_key, 0) + 1
                        matches_by_bin.setdefault(bin_key, []).append((t_a, t_b))
        else:
            tables, chunk_size = build_audio_lsh(seq_b, total_bits, lsh_chunks)
            for t_a, h_a in seq_a:
                cand_iter = collect_lsh_candidates(
                    hash_value=h_a,
                    tables=tables,
                    chunk_size=chunk_size,
                    chunks=lsh_chunks,
                    max_candidates_per_frame=max_candidates_per_frame,
                )
                for idx in cand_iter:
                    t_b, h_b = seq_b[idx]
                    if hamming_int(h_a, h_b) <= hamming_thresh:
                        offset = t_b - t_a
                        bin_key = int(round(offset / bin_s))
                        hist[bin_key] = hist.get(bin_key, 0) + 1
                        matches_by_bin.setdefault(bin_key, []).append((t_a, t_b))

        if not hist:
            return False, None, 0, 0.0

        shorter_span_s = min(_seq_span_s(seq_a, hop_s), _seq_span_s(seq_b, hop_s))
        eff_min_overlap_s = _adaptive_overlap_req(min_overlap_s, shorter_span_s, frac=0.85)
        best_bin = max(hist, key=hist.get)
        best_votes = hist[best_bin]
        offset_s = best_bin * bin_s
        if best_votes < min_votes:
            return False, offset_s, best_votes, 0.0

        matches = matches_by_bin.get(best_bin, [])
        if not matches:
            return False, offset_s, best_votes, 0.0

        overlap_s = longest_time_run(
            [t_a for (t_a, _t_b) in matches],
            hop_s=hop_s,
            gap_mult=run_gap_mult,
        )

        if overlap_s < eff_min_overlap_s:
            return False, offset_s, best_votes, overlap_s

        return True, offset_s, best_votes, overlap_s

    # Stricter path for audio mode.
    if min_bitcount is None and max_bitcount is None:
        seq_a_f = seq_a
        seq_b_f = seq_b
    else:
        seq_a_f = filter_hash_seq(seq_a, min_bitcount=min_bitcount, max_bitcount=max_bitcount, collapse_runs=False)
        seq_b_f = filter_hash_seq(seq_b, min_bitcount=min_bitcount, max_bitcount=max_bitcount, collapse_runs=False)
    if not seq_a_f or not seq_b_f:
        return False, None, 0, 0.0

    hist: dict[int, int] = {}
    # Store (t_a, t_b, loose_hamming) to support strict second-pass verification.
    matches_by_bin: dict[int, list[tuple[float, float, int]]] = {}

    use_brute = False
    if brute_limit is not None:
        if len(seq_a_f) * len(seq_b_f) <= brute_limit:
            use_brute = True

    if use_brute:
        for t_a, h_a in seq_a_f:
            for t_b, h_b in seq_b_f:
                hd = hamming_int(h_a, h_b)
                if hd <= hamming_thresh:
                    offset = t_b - t_a
                    bin_key = int(round(offset / bin_s))
                    hist[bin_key] = hist.get(bin_key, 0) + 1
                    row = (t_a, t_b, hd)
                    matches_by_bin.setdefault(bin_key, []).append(row)
    else:
        tables, chunk_size = build_audio_lsh(seq_b_f, total_bits, lsh_chunks)
        for t_a, h_a in seq_a_f:
            cand_iter = collect_lsh_candidates(
                hash_value=h_a,
                tables=tables,
                chunk_size=chunk_size,
                chunks=lsh_chunks,
                max_candidates_per_frame=max_candidates_per_frame,
            )
            for idx in cand_iter:
                t_b, h_b = seq_b_f[idx]
                hd = hamming_int(h_a, h_b)
                if hd <= hamming_thresh:
                    offset = t_b - t_a
                    bin_key = int(round(offset / bin_s))
                    hist[bin_key] = hist.get(bin_key, 0) + 1
                    row = (t_a, t_b, hd)
                    matches_by_bin.setdefault(bin_key, []).append(row)

    if not hist:
        return False, None, 0, 0.0

    dyn_min_votes = max(
        int(min_votes),
        int(math.ceil(float(min_vote_fraction) * min(len(seq_a_f), len(seq_b_f))))
    )
    strict_thresh = hamming_thresh if strict_hamming_thresh is None else min(hamming_thresh, strict_hamming_thresh)
    shorter_span_s = min(_seq_span_s(seq_a_f, hop_s), _seq_span_s(seq_b_f, hop_s))
    eff_min_overlap_s = _adaptive_overlap_req(min_overlap_s, shorter_span_s, frac=0.85)
    req_strict_overlap_base = min_overlap_s if strict_min_overlap_s is None else strict_min_overlap_s
    req_strict_overlap = _adaptive_overlap_req(req_strict_overlap_base, shorter_span_s, frac=0.75)
    req_strict_votes = max(6, int(math.ceil(dyn_min_votes * 0.5)))

    def _evaluate_alignment(
        *,
        bins: dict[int, list[tuple[float, float, int]]],
        slope: float,
        best_bin_local: int,
        best_votes_local: int,
        second_votes_local: int,
        min_votes_req: int,
        ratio_req: float,
        margin_req: int,
        overlap_req: float,
        strict_overlap_req: float,
        strict_votes_req: int,
        long_overlap_req: float | None,
        long_votes_mult: float,
        mutual_overlap_ratio_req: float,
    ) -> tuple[bool, float, int, float]:
        offset_local = best_bin_local * bin_s
        if best_votes_local < min_votes_req:
            return False, offset_local, best_votes_local, 0.0

        near: list[tuple[float, float, int]] = []
        for k in (best_bin_local - 1, best_bin_local, best_bin_local + 1):
            near.extend(bins.get(k, []))
        if not near:
            return False, offset_local, best_votes_local, 0.0
        near = [m for m in near if abs((m[1] - (slope * m[0])) - offset_local) <= (1.5 * bin_s)]
        if not near:
            return False, offset_local, best_votes_local, 0.0

        loose_overlap_s = longest_time_run(
            [t_a for (t_a, _t_b, _hd) in near],
            hop_s=hop_s,
            gap_mult=run_gap_mult,
        )
        if loose_overlap_s < overlap_req:
            return False, offset_local, best_votes_local, loose_overlap_s

        strict = [m for m in near if m[2] <= strict_thresh]
        strict_overlap_a_s = longest_time_run(
            [t_a for (t_a, _t_b, _hd) in strict],
            hop_s=hop_s,
            gap_mult=run_gap_mult,
        )
        strict_overlap_b_s = longest_time_run(
            [t_b for (_t_a, t_b, _hd) in strict],
            hop_s=hop_s,
            gap_mult=run_gap_mult,
        )
        slope_abs = max(1e-6, abs(float(slope)))
        strict_overlap_b_norm_s = strict_overlap_b_s / slope_abs
        strict_overlap_s = min(strict_overlap_a_s, strict_overlap_b_norm_s)
        strict_overlap_max_s = max(strict_overlap_a_s, strict_overlap_b_norm_s)
        strict_overlap_balance = strict_overlap_s / max(1e-6, strict_overlap_max_s)

        # Use unique timestamps on both sides to avoid inflated votes from many-to-one collisions.
        strict_unique_a = len({t_a for (t_a, _t_b, _hd) in strict})
        strict_unique_b = len({t_b for (_t_a, t_b, _hd) in strict})
        strict_votes_local = min(strict_unique_a, strict_unique_b)

        if strict_votes_local < strict_votes_req:
            return False, offset_local, strict_votes_local, strict_overlap_s
        if strict_overlap_s < strict_overlap_req:
            return False, offset_local, strict_votes_local, strict_overlap_s
        if strict_overlap_balance < max(0.0, float(mutual_overlap_ratio_req)):
            return False, offset_local, strict_votes_local, strict_overlap_s
        if long_overlap_req is not None and long_overlap_req > 0:
            long_votes_req = max(strict_votes_req, int(math.ceil(min_votes_req * max(0.0, float(long_votes_mult)))))
            if strict_overlap_s >= float(long_overlap_req) and strict_votes_local >= long_votes_req:
                return True, offset_local, strict_votes_local, strict_overlap_s
        if second_votes_local > 0:
            if best_votes_local < int(math.ceil(second_votes_local * max(1.0, ratio_req))):
                return False, offset_local, strict_votes_local, strict_overlap_s
            if (best_votes_local - second_votes_local) < int(max(0, margin_req)):
                return False, offset_local, strict_votes_local, strict_overlap_s
        return True, offset_local, strict_votes_local, strict_overlap_s

    def _rebin_matches_for_slope(
        slope_local: float,
    ) -> tuple[dict[int, int], dict[int, list[tuple[float, float, int]]]]:
        hist_local: dict[int, int] = {}
        bins_local: dict[int, list[tuple[float, float, int]]] = {}
        for rows in matches_by_bin.values():
            for t_a, t_b, hd in rows:
                delta = t_b - (float(slope_local) * t_a)
                k = int(round(delta / bin_s))
                hist_local[k] = hist_local.get(k, 0) + 1
                bins_local.setdefault(k, []).append((t_a, t_b, hd))
        return hist_local, bins_local

    # First try fixed-offset alignment.
    best_bin = max(hist, key=hist.get)
    best_votes = int(hist[best_bin])
    second_votes = max((v for k, v in hist.items() if k != best_bin), default=0)
    ok, offset_s, votes_s, overlap_s = _evaluate_alignment(
        bins=matches_by_bin,
        slope=1.0,
        best_bin_local=best_bin,
        best_votes_local=best_votes,
        second_votes_local=second_votes,
        min_votes_req=dyn_min_votes,
        ratio_req=peak_ratio_min,
        margin_req=peak_margin,
        overlap_req=eff_min_overlap_s,
        strict_overlap_req=req_strict_overlap,
        strict_votes_req=req_strict_votes,
        long_overlap_req=long_overlap_override_s,
        long_votes_mult=long_overlap_vote_mult,
        mutual_overlap_ratio_req=mutual_overlap_ratio_min,
    )
    if ok:
        return True, offset_s, votes_s, overlap_s

    fail_offset, fail_votes, fail_overlap = offset_s, votes_s, overlap_s

    # Rescue fallback: if base alignment has strong evidence but fails strict
    # dominance gates, retry with slightly relaxed gates. This now works even
    # when speed sweep is disabled (speed_steps=1), so fixed-ratio runs do not
    # silently lose otherwise clear matches.
    n_steps = int(max(1, speed_steps))
    s_min = float(min(speed_ratio_min, speed_ratio_max))
    s_max = float(max(speed_ratio_min, speed_ratio_max))
    can_drift = (
        n_steps > 1
        and (s_max - s_min) > 1e-6
        and sum(len(v) for v in matches_by_bin.values()) >= max(10, int(math.ceil(dyn_min_votes * 0.6)))
    )
    strong_near_miss = (
        fail_overlap >= max(45.0, float(eff_min_overlap_s) * 0.75, float(req_strict_overlap) * 0.75)
        and fail_votes >= max(req_strict_votes * 2, int(math.ceil(dyn_min_votes * 1.5)))
    )
    if strong_near_miss:
        relaxed_min_votes = max(8, int(math.ceil(dyn_min_votes * 0.8)))
        relaxed_ratio = max(1.05, float(peak_ratio_min) - 0.15)
        relaxed_margin = max(1, int(peak_margin) - 3)
        relaxed_overlap = max(float(hop_s), float(eff_min_overlap_s) * 0.75)
        relaxed_strict_overlap = max(float(hop_s), float(req_strict_overlap) * 0.75)
        relaxed_strict_votes = max(5, int(math.ceil(req_strict_votes * 0.75)))
        # Timeline mode uses mutual_overlap_ratio_min=0 by design; keep it disabled there.
        if float(mutual_overlap_ratio_min) > 0.0:
            relaxed_mutual_overlap_ratio = max(0.35, float(mutual_overlap_ratio_min) * 0.8)
        else:
            relaxed_mutual_overlap_ratio = 0.0

        best_candidate: tuple[tuple[float, int], float, int, float] | None = None
        slope_candidates: list[float] = [1.0]
        if can_drift:
            slope_candidates.extend(float(s) for s in np.linspace(s_min, s_max, n_steps))
        # Stable dedupe ordering for reproducibility.
        slope_candidates = sorted(set(slope_candidates))

        for slope in slope_candidates:
            hist_d, bins_d_all = _rebin_matches_for_slope(float(slope))
            if not hist_d:
                continue

            best_bin_d = max(hist_d, key=hist_d.get)
            best_votes_d = int(hist_d[best_bin_d])
            second_votes_d = max((v for k, v in hist_d.items() if k != best_bin_d), default=0)
            keep_bins = {best_bin_d - 1, best_bin_d, best_bin_d + 1}
            bins_d = {k: v for k, v in bins_d_all.items() if k in keep_bins}
            ok_d, off_d, votes_d, overlap_d = _evaluate_alignment(
                bins=bins_d,
                slope=float(slope),
                best_bin_local=best_bin_d,
                best_votes_local=best_votes_d,
                second_votes_local=second_votes_d,
                min_votes_req=relaxed_min_votes,
                ratio_req=relaxed_ratio,
                margin_req=relaxed_margin,
                overlap_req=relaxed_overlap,
                strict_overlap_req=relaxed_strict_overlap,
                strict_votes_req=relaxed_strict_votes,
                long_overlap_req=long_overlap_override_s,
                long_votes_mult=long_overlap_vote_mult,
                mutual_overlap_ratio_req=relaxed_mutual_overlap_ratio,
            )
            if not ok_d:
                continue

            score = (float(overlap_d), int(votes_d))
            if best_candidate is None or score > best_candidate[0]:
                best_candidate = (score, off_d, votes_d, overlap_d)

        if best_candidate is not None:
            _score, off_d, votes_d, overlap_d = best_candidate
            return True, off_d, votes_d, overlap_d

    return False, fail_offset, fail_votes, fail_overlap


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
