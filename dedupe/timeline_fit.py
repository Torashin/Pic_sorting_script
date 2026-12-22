"""Work out which stretches of two matched tapes line up."""

from __future__ import annotations

import math
from dataclasses import dataclass

import numpy as np

from dedupe.hashing import hamming_int, iter_hash_matches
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
from dedupe.timeline_segments import (
    clamp_to_raw_support,
    gaussian_smooth_1d,
    mask_to_segments,
    project_a_to_b,
    segments_from_matches,
    segments_to_mask,
)

Matches = list[tuple[float, float, int]]


@dataclass(frozen=True)
class FitContext:
    """What every candidate line of one pair is judged against."""
    seq_a: list[tuple[float, int]]
    b_times: np.ndarray
    b_hashes: list[int]
    step_s: float
    n_bins: int
    max_t_a: float
    min_t_b: float
    max_t_b: float
    run_gap_mult: float
    seed_gap_s: float
    loose_thresh: int
    strict_thresh: int
    align_tol_s: float
    best_slope: float = 1.0

    def bin_of(self, t_a: float) -> int:
        return int(round(float(t_a) / max(1e-6, float(self.step_s))))

    def segments(self, rows: Matches, slope: float, offset: float) -> list[tuple[float, float]]:
        return segments_from_matches(
            rows,
            slope=slope,
            offset=offset,
            expected_slope=self.best_slope,
            step_s=self.step_s,
            run_gap_mult=self.run_gap_mult,
        )

    def to_b(self, segments_a: list[tuple[float, float]], slope: float, offset: float) -> list[tuple[float, float]]:
        return project_a_to_b(segments_a, slope=slope, offset=offset, min_b=self.min_t_b, max_b=self.max_t_b)


def _total_s(segments: list[tuple[float, float]]) -> float:
    return float(sum((b - a) for a, b in segments))


def _unique_votes(rows: Matches) -> int:
    return int(min(len({m[0] for m in rows}), len({m[1] for m in rows})))


def _fit_offset_lines(matches: Matches, slope_grid: list[float], bin_s: float) -> list[dict]:
    """Candidate lines t_b = offset + slope * t_a from the busiest offset bins of each slope."""
    lines: list[dict] = []
    for slope in slope_grid:
        slope = float(slope)
        hist: dict[int, int] = {}
        for t_a, t_b, _hd in matches:
            k = int(round((t_b - (slope * t_a)) / bin_s))
            hist[k] = hist.get(k, 0) + 1
        top_bins = sorted(hist.items(), key=lambda kv: (-kv[1], abs(kv[0])))[: max(1, int(TIMELINE_POSTFIT_ALT_MAX_LINES))]
        for bin_key, votes in top_bins:
            offset_guess = float(int(bin_key) * bin_s)
            near = [m for m in matches if abs((m[1] - (slope * m[0])) - offset_guess) <= (1.5 * bin_s)]
            if not near:
                continue
            offset = float(np.median([t_b - (slope * t_a) for t_a, t_b, _hd in near]))
            near = [m for m in near if abs((m[1] - (slope * m[0])) - offset) <= (1.5 * bin_s)]
            if not near:
                continue
            lines.append({
                "score": (len(near), int(votes), -abs(slope - 1.0)),
                "slope": slope,
                "offset_s": offset,
                "near_matches": near,
            })
    return lines


def _dense_support(ctx: FitContext, slope: float, offset: float):
    """For every point of A, the closest hash of B near where the line predicts it."""
    dense_max_hd = max(int(ctx.loose_thresh) + 4, int(ctx.strict_thresh) + 4)
    signal = np.zeros(ctx.n_bins, dtype=np.float64)
    best_hds = np.full(ctx.n_bins, np.nan, dtype=np.float64)
    best_dts = np.full(ctx.n_bins, np.nan, dtype=np.float64)
    if ctx.b_times.size == 0 or dense_max_hd <= 0:
        return signal, best_hds, best_dts
    radius = max(1, int(math.ceil(ctx.align_tol_s / max(1e-6, float(ctx.step_s)))))
    for t_a, h_a in ctx.seq_a:
        idx = ctx.bin_of(t_a)
        if idx < 0 or idx >= ctx.n_bins:
            continue
        pred_b = float(offset) + (float(slope) * float(t_a))
        center = int(np.searchsorted(ctx.b_times, pred_b, side="left"))
        best_hd = None
        best_dt = None
        for j in range(max(0, center - radius - 1), min(int(ctx.b_times.size), center + radius + 2)):
            dt = abs(float(ctx.b_times[j]) - pred_b)
            if dt > ctx.align_tol_s:
                continue
            hd = hamming_int(int(h_a), ctx.b_hashes[j])
            if (best_hd is None) or (hd < best_hd) or (hd == best_hd and (best_dt is None or dt < best_dt)):
                best_hd = int(hd)
                best_dt = float(dt)
        if best_hd is None or best_hd > dense_max_hd:
            continue
        best_hds[idx] = float(best_hd)
        best_dts[idx] = float(best_dt or 0.0)
        signal[idx] = max(signal[idx], max(0.0, 1.0 - (float(best_hd) / float(dense_max_hd))))
    return signal, best_hds, best_dts


def _sparse_signals(ctx: FitContext, near: Matches, strict: Matches) -> tuple[np.ndarray, np.ndarray]:
    loose_signal = np.zeros(ctx.n_bins, dtype=np.float64)
    strict_signal = np.zeros(ctx.n_bins, dtype=np.float64)
    loose_denom = max(1.0, float(ctx.loose_thresh))
    for t_a, _t_b, hd in near:
        idx = ctx.bin_of(t_a)
        if 0 <= idx < ctx.n_bins:
            loose_signal[idx] = max(loose_signal[idx], max(0.0, 1.0 - (float(hd) / loose_denom)))
    for t_a, _t_b, _hd in strict:
        idx = ctx.bin_of(t_a)
        if 0 <= idx < ctx.n_bins:
            strict_signal[idx] = 1.0
    return loose_signal, strict_signal


def _evaluate_line(ctx: FitContext, line: dict, *, include_debug: bool = False) -> dict:
    slope = float(line["slope"])
    offset = float(line["offset_s"])
    near = list(line["near_matches"])
    strict = [m for m in near if m[2] <= ctx.strict_thresh]
    seg_a_raw = ctx.segments(near, slope, offset)
    seg_a_unbridged = ctx.segments(strict, slope, offset)
    seg_a_seed = merge_intervals_simple(seg_a_unbridged, gap_tolerance_s=float(max(0.0, ctx.seed_gap_s)))
    seg_a_final = list(seg_a_seed)

    loose_signal, strict_signal = _sparse_signals(ctx, near, strict)
    dense_signal, dense_best_hd, dense_best_dt = _dense_support(ctx, slope, offset)
    raw_score = np.maximum(np.maximum(loose_signal, dense_signal), strict_signal)
    seed_mask = segments_to_mask(seg_a_seed, n_bins=ctx.n_bins, step_s=ctx.step_s)
    gauss_signal = np.zeros(ctx.n_bins, dtype=np.float64)
    gauss_mask = np.zeros(ctx.n_bins, dtype=bool)
    if len(seg_a_unbridged) >= 2 and near:
        sigma_bins = float(TIMELINE_POSTFIT_GAUSS_SIGMA_S) / max(1e-6, float(ctx.step_s))
        blend = max(0.0, min(1.0, float(TIMELINE_POSTFIT_GAUSS_SEED_BLEND)))
        gauss_signal = (
            (1.0 - blend) * gaussian_smooth_1d(raw_score, sigma_bins)
            + blend * gaussian_smooth_1d(seed_mask.astype(np.float64), sigma_bins)
        )
        gauss_mask = np.logical_or(gauss_signal >= float(TIMELINE_POSTFIT_GAUSS_SCORE_MIN), seed_mask)
        bridged = clamp_to_raw_support(
            mask_to_segments(gauss_mask, step_s=ctx.step_s, seed_mask=seed_mask),
            support=(raw_score >= float(TIMELINE_POSTFIT_GAUSS_RAW_CLAMP_MIN)) | (strict_signal > 0.0),
            step_s=ctx.step_s,
        )
        if bridged:
            seg_a_final = bridged

    result = {
        "slope": slope,
        "offset_s": offset,
        "near_matches": near,
        "strict_matches": strict,
        "seg_a_raw": seg_a_raw,
        "seg_a_strict_unbridged": seg_a_unbridged,
        "seg_a_strict_final": seg_a_final,
        "seg_b_strict_final": ctx.to_b(seg_a_final, slope, offset),
        "overlap_strict_s": _total_s(seg_a_final),
    }
    if include_debug:
        times = np.arange(ctx.n_bins, dtype=np.float64) * float(ctx.step_s)
        final_mask = segments_to_mask(seg_a_final, n_bins=ctx.n_bins, step_s=ctx.step_s)
        result["debug"] = {
            "time_a_s": times.round(3).tolist(),
            "predicted_b_s": ((times * slope) + offset).round(3).tolist(),
            "sparse_loose_score": loose_signal.round(6).tolist(),
            "dense_loose_score": dense_signal.round(6).tolist(),
            "combined_raw_score": raw_score.round(6).tolist(),
            "strict_seed_signal": strict_signal.round(6).tolist(),
            "seed_mask": seed_mask.astype(int).tolist(),
            "gauss_signal": gauss_signal.round(6).tolist(),
            "gauss_mask": gauss_mask.astype(int).tolist(),
            "final_mask": final_mask.astype(int).tolist(),
            "dense_best_hd": np.where(np.isfinite(dense_best_hd), dense_best_hd, -1).astype(int).tolist(),
            "dense_best_dt_s": np.where(np.isfinite(dense_best_dt), dense_best_dt, -1.0).round(3).tolist(),
        }
    return result


def _add_alternate_lines(ctx: FitContext, lines: list[dict], primary: dict):
    """
    Add other lines that cover footage the accepted ones miss, such as after a
    cut in one tape. Returns (accepted, strict_a, strict_b, decisions).
    """
    accepted = [primary]
    strict_a = merge_intervals_simple(primary["seg_a_strict_final"])
    strict_b = merge_intervals_simple(primary["seg_b_strict_final"])
    decisions: list[dict[str, object]] = []
    for cand in sorted(lines, key=lambda row: row["score"], reverse=True):
        slope = float(cand["slope"])
        offset = float(cand["offset_s"])
        if any(
            abs(offset - float(prev["offset_s"])) <= float(TIMELINE_POSTFIT_ALT_OFFSET_SEP_S)
            and abs(slope - float(prev["slope"])) <= 1e-6
            for prev in accepted
        ):
            continue

        decision = {"offset_s": round(offset, 3), "slope": round(slope, 6)}
        decisions.append(decision)
        alt = _evaluate_line(ctx, cand)
        if alt["overlap_strict_s"] < float(TIMELINE_POSTFIT_ALT_MIN_STRICT_S):
            decision.update(status="rejected_small_overlap", overlap_strict_s=round(float(alt["overlap_strict_s"]), 1))
            continue
        uncovered_a = interval_complement(strict_a, start_s=0.0, end_s=float(ctx.max_t_a + float(ctx.step_s)))
        added_a = merge_intervals_simple(intersect_intervals_simple(alt["seg_a_strict_final"], uncovered_a))
        added_a_s = _total_s(added_a)
        if added_a_s < float(TIMELINE_POSTFIT_ALT_MIN_ADDED_S):
            decision.update(status="rejected_small_gain", added_a_s=round(added_a_s, 1))
            continue
        added_b = ctx.to_b(added_a, slope, offset)
        added_b_s = _total_s(added_b)
        overlap_b_s = _total_s(intersect_intervals_simple(added_b, strict_b))
        if added_b_s <= 0.0 or overlap_b_s > (added_b_s * float(TIMELINE_POSTFIT_ALT_MAX_B_OVERLAP_FRAC)):
            decision.update(status="rejected_b_overlap", added_a_s=round(added_a_s, 1),
                            added_b_s=round(added_b_s, 1), overlap_b_s=round(overlap_b_s, 1))
            continue
        accepted.append(alt)
        strict_a = merge_intervals_simple(strict_a + added_a)
        strict_b = merge_intervals_simple(strict_b + added_b)
        decision.update(status="accepted", added_a_s=round(added_a_s, 1), added_b_s=round(added_b_s, 1))
    return accepted, strict_a, strict_b, decisions


def _postfit_summary(ctx: FitContext, accepted: list[dict], strict_a, strict_b) -> dict:
    all_raw = merge_intervals_simple([seg for row in accepted for seg in row["seg_a_raw"]])
    all_unbridged = merge_intervals_simple([seg for row in accepted for seg in row["seg_a_strict_unbridged"]])
    all_final = merge_intervals_simple(strict_a)
    all_b_final = merge_intervals_simple(strict_b)
    raw_b = merge_intervals_simple([
        seg for row in accepted for seg in ctx.to_b(row["seg_a_raw"], float(row["slope"]), float(row["offset_s"]))
    ])
    return {
        "votes_raw": _unique_votes([m for row in accepted for m in row["near_matches"]]),
        "votes_strict": _unique_votes([m for row in accepted for m in row["strict_matches"]]),
        "segment_count_raw": len(all_raw),
        "segment_count_strict_unbridged": len(all_unbridged),
        "segment_count_strict": len(all_final),
        "overlap_raw_s": _total_s(all_raw),
        "overlap_strict_unbridged_s": _total_s(all_unbridged),
        "overlap_strict_s": _total_s(all_final),
        "segments_a_raw": segments_to_text(all_raw),
        "segments_b_raw": segments_to_text(raw_b),
        "segments_a_strict": segments_to_text(all_final),
        "segments_b_strict": segments_to_text(all_b_final),
    }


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

    matches = [
        (float(t_a), float(t_b), hd)
        for t_a, t_b, hd in iter_hash_matches(
            seq_a,
            seq_b,
            total_bits=total_bits,
            hamming_thresh=loose_hamming_thresh,
            lsh_chunks=lsh_chunks,
            brute_limit=brute_limit,
            max_candidates_per_frame=max_candidates_per_frame,
        )
    ]
    if not matches:
        return out

    max_keep = max(10_000, int(max_matches))
    if len(matches) > max_keep:
        # Keep representative points while preferring lower hamming distances.
        matches.sort(key=lambda r: (r[2], r[0], r[1]))
        matches = matches[::max(1, len(matches) // max_keep)][:max_keep]

    s_min = float(min(speed_ratio_min, speed_ratio_max))
    s_max = float(max(speed_ratio_min, speed_ratio_max))
    n_steps = int(max(1, speed_steps))
    if n_steps <= 1 or abs(s_max - s_min) <= 1e-6:
        slope_grid = [1.0]
    else:
        slope_grid = sorted({1.0, *[float(v) for v in np.linspace(s_min, s_max, n_steps)]})

    lines = _fit_offset_lines(matches, slope_grid, bin_s)
    if not lines:
        return out
    best_line = max(lines, key=lambda row: row["score"])
    out["offset_s"] = float(best_line["offset_s"])
    out["drift_ratio"] = float(best_line["slope"])

    max_t_a = max(float(t_a) for t_a, _h in seq_a)
    b_times = [float(t_b) for t_b, _h in seq_b]
    ctx = FitContext(
        seq_a=seq_a,
        b_times=np.array(b_times, dtype=np.float64),
        b_hashes=[int(h_b) for _t_b, h_b in seq_b],
        step_s=step_s,
        n_bins=max(1, int(math.ceil(max_t_a / max(1e-6, float(step_s)))) + 2),
        max_t_a=max_t_a,
        min_t_b=min(b_times),
        max_t_b=max(b_times) + float(step_s),
        run_gap_mult=run_gap_mult,
        seed_gap_s=seed_gap_s,
        loose_thresh=loose_hamming_thresh,
        strict_thresh=strict_hamming_thresh,
        align_tol_s=max(float(step_s) * 2.0, float(bin_s) * 1.5, float(TIMELINE_POSTFIT_LOCAL_SEARCH_TOL_S)),
        best_slope=float(best_line["slope"]),
    )
    primary = _evaluate_line(ctx, best_line, include_debug=return_debug)
    accepted, strict_a, strict_b, decisions = _add_alternate_lines(ctx, lines, primary)
    out.update(_postfit_summary(ctx, accepted, strict_a, strict_b))
    if return_debug:
        out["debug"] = dict(primary.get("debug", {}))
        out["debug"]["accepted_lines"] = [
            {
                "offset_s": round(float(row["offset_s"]), 3),
                "slope": round(float(row["slope"]), 6),
                "overlap_strict_s": round(float(row["overlap_strict_s"]), 1),
                "segments_a_strict": segments_to_text(row["seg_a_strict_final"]),
                "segments_b_strict": segments_to_text(row["seg_b_strict_final"]),
            }
            for row in accepted
        ]
        out["debug"]["alt_line_decisions"] = decisions
    return out
