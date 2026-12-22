"""Work out which stretches of two matched tapes line up."""

from __future__ import annotations

import math

import numpy as np

from dedupe.hashing import build_audio_lsh, collect_lsh_candidates, hamming_int
from dedupe.intervals import (
    intersect_intervals_simple,
    interval_complement,
    merge_intervals_simple,
    segments_to_text,
)
from dedupe.settings import (
    TIMELINE_POSTFIT_ALT_MAX_B_OVERLAP_FRAC,
    TIMELINE_POSTFIT_ALT_MAX_LINES,
    TIMELINE_POSTFIT_ALT_MIN_ADDED_S,
    TIMELINE_POSTFIT_ALT_MIN_STRICT_S,
    TIMELINE_POSTFIT_ALT_OFFSET_SEP_S,
    TIMELINE_POSTFIT_GAUSS_RAW_CLAMP_MIN,
    TIMELINE_POSTFIT_GAUSS_SCORE_MIN,
    TIMELINE_POSTFIT_GAUSS_SEED_BLEND,
    TIMELINE_POSTFIT_GAUSS_SIGMA_S,
    TIMELINE_POSTFIT_LOCAL_SEARCH_TOL_S,
)


def _gaussian_smooth_1d(values: np.ndarray, sigma_bins: float) -> np.ndarray:
    """Centered Gaussian smoother with sigma in bins."""
    if values.size == 0:
        return values.copy()
    sigma = float(sigma_bins)
    if sigma <= 0.5:
        return values.astype(np.float64, copy=True)
    radius = int(max(1, math.ceil(4.0 * sigma)))
    x = np.arange(-radius, radius + 1, dtype=np.float64)
    kernel = np.exp(-0.5 * (x / sigma) ** 2)
    ksum = float(np.sum(kernel))
    if ksum <= 0.0:
        return values.astype(np.float64, copy=True)
    kernel /= ksum
    out = np.convolve(values.astype(np.float64), kernel, mode="same")
    # np.convolve(mode="same") returns length max(len(values), len(kernel)).
    # When kernel is wider than the signal (large sigma on short clips), center-crop
    # back to signal length so downstream masks always align.
    n = int(values.size)
    if out.size == n:
        return out
    if out.size > n:
        start = int((out.size - n) // 2)
        return out[start:start + n]
    # Defensive (should not happen): pad edges to expected length.
    pad = n - int(out.size)
    left = pad // 2
    right = pad - left
    return np.pad(out, (left, right), mode="edge")


def timeline_postfit_details(
    seq_a: list[tuple[float, int]],
    seq_b: list[tuple[float, int]],
    *,
    total_bits: int,
    loose_hamming_thresh: int,
    strict_hamming_thresh: int,
    bin_s: float,
    step_s: float,
    lsh_chunks: int,
    brute_limit: int | None,
    speed_ratio_min: float,
    speed_ratio_max: float,
    speed_steps: int,
    max_candidates_per_frame: int | None,
    run_gap_mult: float,
    max_matches: int,
    seed_gap_s: float,
    return_debug: bool = False,
) -> dict:
    """
    Post-fit accepted timeline pairs with a robust drift-aware line:
      t_b ~= offset + drift_ratio * t_a
    and derive segment-level overlap statistics using gaussian-only bridging.
    """
    out = {
        "offset_s": None,
        "drift_ratio": 1.0,
        "votes_raw": 0,
        "votes_strict": 0,
        "overlap_raw_s": 0.0,
        "overlap_strict_unbridged_s": 0.0,
        "overlap_strict_s": 0.0,
        "segment_count_raw": 0,
        "segment_count_strict_unbridged": 0,
        "segment_count_strict": 0,
        "segments_a_raw": "",
        "segments_b_raw": "",
        "segments_a_strict": "",
        "segments_b_strict": "",
    }
    if return_debug:
        out["debug"] = {}
    if not seq_a or not seq_b:
        return out

    matches: list[tuple[float, float, int]] = []
    use_brute = bool(brute_limit is not None and (len(seq_a) * len(seq_b) <= int(brute_limit)))
    if use_brute:
        for t_a, h_a in seq_a:
            for t_b, h_b in seq_b:
                hd = hamming_int(h_a, h_b)
                if hd <= loose_hamming_thresh:
                    matches.append((float(t_a), float(t_b), int(hd)))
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
                hd = hamming_int(h_a, h_b)
                if hd <= loose_hamming_thresh:
                    matches.append((float(t_a), float(t_b), int(hd)))

    if not matches:
        return out

    max_keep = max(10_000, int(max_matches))
    if len(matches) > max_keep:
        # Keep representative points while preferring lower hamming distances.
        matches.sort(key=lambda r: (r[2], r[0], r[1]))
        step = max(1, len(matches) // max_keep)
        matches = matches[::step][:max_keep]

    s_min = float(min(speed_ratio_min, speed_ratio_max))
    s_max = float(max(speed_ratio_min, speed_ratio_max))
    n_steps = int(max(1, speed_steps))
    if n_steps <= 1 or abs(s_max - s_min) <= 1e-6:
        slope_grid = [1.0]
    else:
        slope_grid = sorted({1.0, *[float(v) for v in np.linspace(s_min, s_max, n_steps)]})

    max_t = max((float(t_a) for t_a, _h in seq_a), default=0.0)
    min_t_b = min((float(t_b) for t_b, _h_b in seq_b), default=0.0)
    max_t_b = max((float(t_b) for t_b, _h_b in seq_b), default=0.0) + float(step_s)
    n_bins = max(1, int(math.ceil(max_t / max(1e-6, float(step_s)))) + 2)
    b_times = np.array([float(t_b) for t_b, _h_b in seq_b], dtype=np.float64)
    b_hashes = [int(h_b) for _t_b, h_b in seq_b]
    align_tol_s = max(
        float(step_s) * 2.0,
        float(bin_s) * 1.5,
        float(TIMELINE_POSTFIT_LOCAL_SEARCH_TOL_S),
    )
    search_radius_bins = max(1, int(math.ceil(align_tol_s / max(1e-6, float(step_s)))))
    dense_max_hd = max(int(loose_hamming_thresh) + 4, int(strict_hamming_thresh) + 4)

    def _build_line_candidate(
        *,
        slope_local: float,
        bin_key_local: int,
        votes_local: int,
    ) -> dict | None:
        offset_guess = float(bin_key_local * bin_s)
        near_local = [
            m for m in matches
            if abs((m[1] - (float(slope_local) * m[0])) - offset_guess) <= (1.5 * bin_s)
        ]
        if not near_local:
            return None
        offset_refined = float(np.median([t_b - (float(slope_local) * t_a) for t_a, t_b, _hd in near_local]))
        near_local = [
            m for m in near_local
            if abs((m[1] - (float(slope_local) * m[0])) - offset_refined) <= (1.5 * bin_s)
        ]
        if not near_local:
            return None
        return {
            "score": (len(near_local), int(votes_local), -abs(float(slope_local) - 1.0)),
            "slope": float(slope_local),
            "offset_s": float(offset_refined),
            "near_matches": near_local,
            "votes_bin": int(votes_local),
        }

    line_candidates: list[dict] = []
    for slope in slope_grid:
        hist: dict[int, int] = {}
        for t_a, t_b, _hd in matches:
            k = int(round((t_b - (float(slope) * t_a)) / bin_s))
            hist[k] = hist.get(k, 0) + 1
        if not hist:
            continue
        top_bins = sorted(hist.items(), key=lambda kv: (-kv[1], abs(kv[0])))[: max(1, int(TIMELINE_POSTFIT_ALT_MAX_LINES))]
        for bin_key, votes_local in top_bins:
            cand = _build_line_candidate(
                slope_local=float(slope),
                bin_key_local=int(bin_key),
                votes_local=int(votes_local),
            )
            if cand is not None:
                line_candidates.append(cand)

    if not line_candidates:
        return out

    best_line = max(line_candidates, key=lambda row: row["score"])
    slope = float(best_line["slope"])
    offset_s = float(best_line["offset_s"])
    out["offset_s"] = float(offset_s)
    out["drift_ratio"] = float(slope)

    def _merge_ranges(ranges: list[tuple[float, float]]) -> list[tuple[float, float]]:
        if not ranges:
            return []
        segs = sorted((float(a), float(b)) for a, b in ranges if b > a)
        if not segs:
            return []
        out_ranges: list[tuple[float, float]] = []
        cur_s, cur_e = segs[0]
        for s, e in segs[1:]:
            if s <= cur_e:
                if e > cur_e:
                    cur_e = e
            else:
                out_ranges.append((cur_s, cur_e))
                cur_s, cur_e = s, e
        out_ranges.append((cur_s, cur_e))
        return out_ranges

    def _segments_from_matches(
        rows: list[tuple[float, float, int]],
        *,
        slope_local: float,
        offset_local: float,
    ) -> tuple[list[tuple[float, float]], list[tuple[float, float]]]:
        if not rows:
            return [], []
        # For duplicate t_a values, keep the point closest to fitted line.
        best_by_ta: dict[float, tuple[float, float]] = {}
        for t_a, t_b, _hd in rows:
            k = round(float(t_a), 3)
            resid = abs((t_b - (float(slope_local) * t_a)) - float(offset_local))
            prev = best_by_ta.get(k)
            if (prev is None) or (resid < prev[0]):
                best_by_ta[k] = (resid, float(t_b))
        pts = sorted((float(k), float(v[1])) for k, v in best_by_ta.items())
        if not pts:
            return [], []

        seg_a: list[tuple[float, float]] = []
        seg_b: list[tuple[float, float]] = []
        gap_a = max(float(step_s), float(step_s) * max(1.0, float(run_gap_mult)))
        slope_abs = max(1e-6, abs(float(slope_local)))
        gap_resid = max(float(step_s), float(step_s) * slope_abs * max(1.0, float(run_gap_mult)))

        start_a, start_b = pts[0]
        prev_a, prev_b = pts[0]
        for t_a, t_b in pts[1:]:
            da = float(t_a - prev_a)
            expected_db = float(slope * da)
            db = float(t_b - prev_b)
            resid_db = abs(db - expected_db)
            contiguous = (da <= gap_a) and (resid_db <= gap_resid)
            if contiguous:
                prev_a, prev_b = t_a, t_b
                continue
            a0, a1 = float(start_a), float(prev_a + step_s)
            b0, b1 = float(start_b), float(prev_b + (step_s * slope_abs))
            if a1 > a0:
                seg_a.append((a0, a1))
            if b1 > b0:
                seg_b.append((b0, b1))
            start_a, start_b = t_a, t_b
            prev_a, prev_b = t_a, t_b

        a0, a1 = float(start_a), float(prev_a + step_s)
        b0, b1 = float(start_b), float(prev_b + (step_s * slope_abs))
        if a1 > a0:
            seg_a.append((a0, a1))
        if b1 > b0:
            seg_b.append((b0, b1))
        return _merge_ranges(seg_a), _merge_ranges(seg_b)

    def _project_a_segments_to_b(
        seg_a: list[tuple[float, float]],
        *,
        slope_local: float,
        offset_local: float,
    ) -> list[tuple[float, float]]:
        slope_f = float(slope_local)
        out_b: list[tuple[float, float]] = []
        for a0, a1 in seg_a:
            b0 = (slope_f * float(a0)) + float(offset_local)
            b1 = (slope_f * float(a1)) + float(offset_local)
            if b1 < b0:
                b0, b1 = b1, b0
            b0 = max(float(min_t_b), min(float(max_t_b), float(b0)))
            b1 = max(float(min_t_b), min(float(max_t_b), float(b1)))
            if b1 > b0:
                out_b.append((b0, b1))
        return merge_intervals_simple(out_b, gap_tolerance_s=0.0)

    def _segments_to_mask(segments: list[tuple[float, float]]) -> np.ndarray:
        mask = np.zeros(n_bins, dtype=bool)
        for s, e in segments:
            i0 = max(0, int(math.floor(float(s) / max(1e-6, float(step_s)))))
            i1 = min(n_bins, int(math.ceil(float(e) / max(1e-6, float(step_s)))))
            if i1 > i0:
                mask[i0:i1] = True
        return mask

    def _mask_to_segments(mask: np.ndarray, *, require_seed_mask: np.ndarray | None = None) -> list[tuple[float, float]]:
        if mask.size == 0:
            return []
        segs: list[tuple[float, float]] = []
        i = 0
        n = int(mask.size)
        while i < n:
            if not bool(mask[i]):
                i += 1
                continue
            j = i + 1
            while j < n and bool(mask[j]):
                j += 1
            if require_seed_mask is not None and not bool(np.any(require_seed_mask[i:j])):
                i = j
                continue
            s = float(i) * float(step_s)
            e = float(j) * float(step_s)
            if e > s:
                segs.append((s, e))
            i = j
        return merge_intervals_simple(segs, gap_tolerance_s=0.0)

    def _clamp_segments_to_raw_support(
        segments: list[tuple[float, float]],
        *,
        raw_support_mask: np.ndarray,
    ) -> list[tuple[float, float]]:
        if not segments:
            return []
        clamped: list[tuple[float, float]] = []
        for s, e in segments:
            i0 = max(0, int(math.floor(float(s) / max(1e-6, float(step_s)))))
            i1 = min(n_bins - 1, int(math.ceil(float(e) / max(1e-6, float(step_s)))))
            if i1 <= i0:
                continue
            local = raw_support_mask[i0:i1 + 1]
            if local.size == 0:
                continue
            nz = np.flatnonzero(local)
            if nz.size == 0:
                continue
            new_i0 = i0 + int(nz[0])
            new_i1 = i0 + int(nz[-1]) + 1
            new_s = max(float(s), float(new_i0) * float(step_s))
            new_e = min(float(e), float(new_i1) * float(step_s))
            if new_e > new_s:
                clamped.append((new_s, new_e))
        return merge_intervals_simple(clamped, gap_tolerance_s=0.0)

    def _evaluate_line(
        line: dict,
        *,
        include_debug: bool = False,
    ) -> dict:
        slope_local = float(line["slope"])
        offset_local = float(line["offset_s"])
        near_matches_local = list(line["near_matches"])
        strict_matches_local = [m for m in near_matches_local if m[2] <= strict_hamming_thresh]
        seg_a_raw_local, _seg_b_raw_local = _segments_from_matches(
            near_matches_local,
            slope_local=slope_local,
            offset_local=offset_local,
        )
        seg_a_strict_unbridged_local, _seg_b_strict_unbridged_local = _segments_from_matches(
            strict_matches_local,
            slope_local=slope_local,
            offset_local=offset_local,
        )
        seg_a_strict_seed_local = merge_intervals_simple(
            seg_a_strict_unbridged_local,
            gap_tolerance_s=float(max(0.0, seed_gap_s)),
        )
        seg_a_strict_final_local = list(seg_a_strict_seed_local)

        sparse_loose_signal = np.zeros(n_bins, dtype=np.float64)
        dense_loose_signal = np.zeros(n_bins, dtype=np.float64)
        strict_signal = np.zeros(n_bins, dtype=np.float64)
        dense_best_hd = np.full(n_bins, np.nan, dtype=np.float64)
        dense_best_dt = np.full(n_bins, np.nan, dtype=np.float64)
        loose_denom = max(1.0, float(loose_hamming_thresh))

        for t_a, _t_b, hd in near_matches_local:
            idx = int(round(float(t_a) / max(1e-6, float(step_s))))
            if idx < 0 or idx >= n_bins:
                continue
            score = max(0.0, 1.0 - (float(hd) / loose_denom))
            if score > sparse_loose_signal[idx]:
                sparse_loose_signal[idx] = score
        for t_a, _t_b, _hd in strict_matches_local:
            idx = int(round(float(t_a) / max(1e-6, float(step_s))))
            if 0 <= idx < n_bins:
                strict_signal[idx] = 1.0

        if b_times.size > 0 and dense_max_hd > 0:
            for t_a, h_a in seq_a:
                idx = int(round(float(t_a) / max(1e-6, float(step_s))))
                if idx < 0 or idx >= n_bins:
                    continue
                pred_b = float(offset_local) + (float(slope_local) * float(t_a))
                center = int(np.searchsorted(b_times, pred_b, side="left"))
                lo = max(0, center - search_radius_bins - 1)
                hi = min(int(b_times.size), center + search_radius_bins + 2)
                best_hd = None
                best_dt = None
                for j in range(lo, hi):
                    dt = abs(float(b_times[j]) - pred_b)
                    if dt > align_tol_s:
                        continue
                    hd = hamming_int(int(h_a), b_hashes[j])
                    if (best_hd is None) or (hd < best_hd) or (hd == best_hd and (best_dt is None or dt < best_dt)):
                        best_hd = int(hd)
                        best_dt = float(dt)
                if best_hd is None or best_hd > dense_max_hd:
                    continue
                dense_best_hd[idx] = float(best_hd)
                dense_best_dt[idx] = float(best_dt or 0.0)
                dense_score = max(0.0, 1.0 - (float(best_hd) / float(dense_max_hd)))
                if dense_score > dense_loose_signal[idx]:
                    dense_loose_signal[idx] = dense_score

        can_try_gaussian = (len(seg_a_strict_unbridged_local) >= 2) and (len(near_matches_local) > 0)
        raw_score = np.maximum(np.maximum(sparse_loose_signal, dense_loose_signal), strict_signal)
        seed_mask = _segments_to_mask(seg_a_strict_seed_local)
        gauss_signal = np.zeros(n_bins, dtype=np.float64)
        gauss_mask = np.zeros(n_bins, dtype=bool)
        if can_try_gaussian:
            sigma_bins = float(TIMELINE_POSTFIT_GAUSS_SIGMA_S) / max(1e-6, float(step_s))
            seed_blend = max(0.0, min(1.0, float(TIMELINE_POSTFIT_GAUSS_SEED_BLEND)))
            gauss_raw = _gaussian_smooth_1d(raw_score, sigma_bins)
            gauss_seed = _gaussian_smooth_1d(seed_mask.astype(np.float64), sigma_bins)
            gauss_signal = ((1.0 - seed_blend) * gauss_raw) + (seed_blend * gauss_seed)
            gauss_mask = gauss_signal >= float(TIMELINE_POSTFIT_GAUSS_SCORE_MIN)
            gauss_mask = np.logical_or(gauss_mask, seed_mask)
            seg_a_strict_gaussian = _mask_to_segments(gauss_mask, require_seed_mask=seed_mask)
            gauss_support = (raw_score >= float(TIMELINE_POSTFIT_GAUSS_RAW_CLAMP_MIN)) | (strict_signal > 0.0)
            seg_a_strict_gaussian = _clamp_segments_to_raw_support(
                seg_a_strict_gaussian,
                raw_support_mask=gauss_support,
            )
            if seg_a_strict_gaussian:
                seg_a_strict_final_local = seg_a_strict_gaussian

        seg_b_strict_final_local = _project_a_segments_to_b(
            seg_a_strict_final_local,
            slope_local=slope_local,
            offset_local=offset_local,
        )
        result = {
            "line": line,
            "slope": float(slope_local),
            "offset_s": float(offset_local),
            "near_matches": near_matches_local,
            "strict_matches": strict_matches_local,
            "votes_raw": int(min(len({m[0] for m in near_matches_local}), len({m[1] for m in near_matches_local}))),
            "votes_strict": int(min(len({m[0] for m in strict_matches_local}), len({m[1] for m in strict_matches_local}))),
            "seg_a_raw": seg_a_raw_local,
            "seg_a_strict_unbridged": seg_a_strict_unbridged_local,
            "seg_a_strict_final": seg_a_strict_final_local,
            "seg_b_strict_final": seg_b_strict_final_local,
            "overlap_raw_s": float(sum((b - a) for a, b in seg_a_raw_local)),
            "overlap_strict_unbridged_s": float(sum((b - a) for a, b in seg_a_strict_unbridged_local)),
            "overlap_strict_s": float(sum((b - a) for a, b in seg_a_strict_final_local)),
        }
        if include_debug:
            result["debug"] = {
                "time_a_s": (np.arange(n_bins, dtype=np.float64) * float(step_s)).round(3).tolist(),
                "predicted_b_s": (
                    (np.arange(n_bins, dtype=np.float64) * float(step_s) * float(slope_local)) + float(offset_local)
                ).round(3).tolist(),
                "sparse_loose_score": sparse_loose_signal.round(6).tolist(),
                "dense_loose_score": dense_loose_signal.round(6).tolist(),
                "combined_raw_score": raw_score.round(6).tolist(),
                "strict_seed_signal": strict_signal.round(6).tolist(),
                "seed_mask": seed_mask.astype(int).tolist(),
                "gauss_signal": gauss_signal.round(6).tolist(),
                "gauss_mask": gauss_mask.astype(int).tolist(),
                "final_mask": _segments_to_mask(seg_a_strict_final_local).astype(int).tolist(),
                "dense_best_hd": np.where(np.isfinite(dense_best_hd), dense_best_hd, -1).astype(int).tolist(),
                "dense_best_dt_s": np.where(np.isfinite(dense_best_dt), dense_best_dt, -1.0).round(3).tolist(),
            }
        return result

    primary_eval = _evaluate_line(best_line, include_debug=return_debug)
    accepted_evals: list[dict] = [primary_eval]
    accepted_a_strict = merge_intervals_simple(primary_eval["seg_a_strict_final"], gap_tolerance_s=0.0)
    accepted_b_strict = merge_intervals_simple(primary_eval["seg_b_strict_final"], gap_tolerance_s=0.0)

    alt_summaries: list[dict[str, object]] = []
    alt_lines = sorted(line_candidates, key=lambda row: row["score"], reverse=True)
    for cand in alt_lines:
        slope_c = float(cand["slope"])
        offset_c = float(cand["offset_s"])
        if any(
            abs(offset_c - float(prev["offset_s"])) <= float(TIMELINE_POSTFIT_ALT_OFFSET_SEP_S)
            and abs(slope_c - float(prev["slope"])) <= 1e-6
            for prev in accepted_evals
        ):
            continue
        alt_eval = _evaluate_line(cand, include_debug=False)
        if alt_eval["overlap_strict_s"] < float(TIMELINE_POSTFIT_ALT_MIN_STRICT_S):
            alt_summaries.append({
                "offset_s": round(offset_c, 3),
                "slope": round(slope_c, 6),
                "status": "rejected_small_overlap",
                "overlap_strict_s": round(float(alt_eval["overlap_strict_s"]), 1),
            })
            continue
        uncovered_a = interval_complement(
            accepted_a_strict,
            start_s=0.0,
            end_s=float(max_t + float(step_s)),
        )
        added_a = intersect_intervals_simple(alt_eval["seg_a_strict_final"], uncovered_a)
        added_a = merge_intervals_simple(added_a, gap_tolerance_s=0.0)
        added_a_s = float(sum((e - s) for s, e in added_a))
        if added_a_s < float(TIMELINE_POSTFIT_ALT_MIN_ADDED_S):
            alt_summaries.append({
                "offset_s": round(offset_c, 3),
                "slope": round(slope_c, 6),
                "status": "rejected_small_gain",
                "added_a_s": round(added_a_s, 1),
            })
            continue
        added_b = _project_a_segments_to_b(
            added_a,
            slope_local=slope_c,
            offset_local=offset_c,
        )
        added_b_s = float(sum((e - s) for s, e in added_b))
        overlap_b = intersect_intervals_simple(added_b, accepted_b_strict)
        overlap_b_s = float(sum((e - s) for s, e in overlap_b))
        if added_b_s <= 0.0 or overlap_b_s > (added_b_s * float(TIMELINE_POSTFIT_ALT_MAX_B_OVERLAP_FRAC)):
            alt_summaries.append({
                "offset_s": round(offset_c, 3),
                "slope": round(slope_c, 6),
                "status": "rejected_b_overlap",
                "added_a_s": round(added_a_s, 1),
                "added_b_s": round(added_b_s, 1),
                "overlap_b_s": round(overlap_b_s, 1),
            })
            continue
        accepted_evals.append(alt_eval)
        accepted_a_strict = merge_intervals_simple(accepted_a_strict + added_a, gap_tolerance_s=0.0)
        accepted_b_strict = merge_intervals_simple(accepted_b_strict + added_b, gap_tolerance_s=0.0)
        alt_summaries.append({
            "offset_s": round(offset_c, 3),
            "slope": round(slope_c, 6),
            "status": "accepted",
            "added_a_s": round(added_a_s, 1),
            "added_b_s": round(added_b_s, 1),
        })

    all_raw = merge_intervals_simple(
        [seg for row in accepted_evals for seg in row["seg_a_raw"]],
        gap_tolerance_s=0.0,
    )
    all_unbridged = merge_intervals_simple(
        [seg for row in accepted_evals for seg in row["seg_a_strict_unbridged"]],
        gap_tolerance_s=0.0,
    )
    all_final = merge_intervals_simple(accepted_a_strict, gap_tolerance_s=0.0)
    all_b_final = merge_intervals_simple(accepted_b_strict, gap_tolerance_s=0.0)
    raw_a_times = {t for row in accepted_evals for (t, _tb, _hd) in row["near_matches"]}
    raw_b_times = {tb for row in accepted_evals for (_ta, tb, _hd) in row["near_matches"]}
    strict_a_times = {t for row in accepted_evals for (t, _tb, _hd) in row["strict_matches"]}
    strict_b_times = {tb for row in accepted_evals for (_ta, tb, _hd) in row["strict_matches"]}

    out["votes_raw"] = int(min(len(raw_a_times), len(raw_b_times)))
    out["votes_strict"] = int(min(len(strict_a_times), len(strict_b_times)))
    out["segment_count_raw"] = int(len(all_raw))
    out["segment_count_strict_unbridged"] = int(len(all_unbridged))
    out["segment_count_strict"] = int(len(all_final))
    out["overlap_raw_s"] = float(sum((b - a) for a, b in all_raw))
    out["overlap_strict_unbridged_s"] = float(sum((b - a) for a, b in all_unbridged))
    out["overlap_strict_s"] = float(sum((b - a) for a, b in all_final))
    out["segments_a_raw"] = segments_to_text(all_raw)
    out["segments_b_raw"] = segments_to_text(
        merge_intervals_simple(
            [
                seg
                for row in accepted_evals
                for seg in _project_a_segments_to_b(
                    row["seg_a_raw"],
                    slope_local=float(row["slope"]),
                    offset_local=float(row["offset_s"]),
                )
            ],
            gap_tolerance_s=0.0,
        )
    )
    out["segments_a_strict"] = segments_to_text(all_final)
    out["segments_b_strict"] = segments_to_text(all_b_final)
    if return_debug:
        out["debug"] = dict(primary_eval.get("debug", {}))
        out["debug"]["accepted_lines"] = [
            {
                "offset_s": round(float(row["offset_s"]), 3),
                "slope": round(float(row["slope"]), 6),
                "overlap_strict_s": round(float(row["overlap_strict_s"]), 1),
                "segments_a_strict": segments_to_text(row["seg_a_strict_final"]),
                "segments_b_strict": segments_to_text(row["seg_b_strict_final"]),
            }
            for row in accepted_evals
        ]
        out["debug"]["alt_line_decisions"] = alt_summaries
    return out
