"""Decide whether the hash matches at one time offset are a real alignment."""

from __future__ import annotations

import math
from dataclasses import dataclass, replace

import numpy as np

from dedupe.hashing import longest_time_run

# (t_a, t_b, hamming) keyed by rounded offset.
MatchBins = dict[int, list[tuple[float, float, int]]]


@dataclass(frozen=True)
class AlignGrid:
    bin_s: float
    hop_s: float
    run_gap_mult: float
    strict_thresh: int
    long_overlap_s: float | None
    long_votes_mult: float


@dataclass(frozen=True)
class AlignGates:
    min_votes: int
    peak_ratio: float
    peak_margin: int
    overlap_s: float
    strict_overlap_s: float
    strict_votes: int
    mutual_ratio: float


def peak_votes(hist: dict[int, int]) -> tuple[int, int, int]:
    """Return (best bin, its votes, votes of the runner-up bin)."""
    best_bin = max(hist, key=hist.get)
    return best_bin, int(hist[best_bin]), max((v for k, v in hist.items() if k != best_bin), default=0)


def evaluate_alignment(
    bins: MatchBins,
    peak: tuple[int, int, int],
    slope: float,
    gates: AlignGates,
    grid: AlignGrid,
) -> tuple[bool, float, int, float]:
    """Return (accepted, offset_s, votes, overlap_s) for the best offset bin."""
    best_bin, best_votes, second_votes = peak
    offset = best_bin * grid.bin_s
    if best_votes < gates.min_votes:
        return False, offset, best_votes, 0.0

    near: list[tuple[float, float, int]] = []
    for k in (best_bin - 1, best_bin, best_bin + 1):
        near.extend(bins.get(k, []))
    near = [m for m in near if abs((m[1] - (slope * m[0])) - offset) <= (1.5 * grid.bin_s)]
    if not near:
        return False, offset, best_votes, 0.0

    loose_overlap_s = longest_time_run([m[0] for m in near], hop_s=grid.hop_s, gap_mult=grid.run_gap_mult)
    if loose_overlap_s < gates.overlap_s:
        return False, offset, best_votes, loose_overlap_s

    strict = [m for m in near if m[2] <= grid.strict_thresh]
    overlap_a_s = longest_time_run([m[0] for m in strict], hop_s=grid.hop_s, gap_mult=grid.run_gap_mult)
    overlap_b_s = longest_time_run([m[1] for m in strict], hop_s=grid.hop_s, gap_mult=grid.run_gap_mult)
    overlap_b_norm_s = overlap_b_s / max(1e-6, abs(float(slope)))
    strict_overlap_s = min(overlap_a_s, overlap_b_norm_s)
    balance = strict_overlap_s / max(1e-6, max(overlap_a_s, overlap_b_norm_s))

    # Unique timestamps on both sides, so many-to-one collisions do not inflate the votes.
    votes = min(len({m[0] for m in strict}), len({m[1] for m in strict}))

    result = (False, offset, votes, strict_overlap_s)
    if votes < gates.strict_votes or strict_overlap_s < gates.strict_overlap_s:
        return result
    if balance < max(0.0, float(gates.mutual_ratio)):
        return result
    accepted = (True, offset, votes, strict_overlap_s)
    if grid.long_overlap_s is not None and grid.long_overlap_s > 0:
        long_votes = max(gates.strict_votes, int(math.ceil(gates.min_votes * max(0.0, float(grid.long_votes_mult)))))
        if strict_overlap_s >= float(grid.long_overlap_s) and votes >= long_votes:
            return accepted
    if second_votes > 0:
        if best_votes < int(math.ceil(second_votes * max(1.0, gates.peak_ratio))):
            return result
        if (best_votes - second_votes) < int(max(0, gates.peak_margin)):
            return result
    return accepted


def _rebin_for_slope(matches_by_bin: MatchBins, slope: float, bin_s: float) -> tuple[dict[int, int], MatchBins]:
    hist: dict[int, int] = {}
    bins: MatchBins = {}
    for rows in matches_by_bin.values():
        for t_a, t_b, hd in rows:
            k = int(round((t_b - (float(slope) * t_a)) / bin_s))
            hist[k] = hist.get(k, 0) + 1
            bins.setdefault(k, []).append((t_a, t_b, hd))
    return hist, bins


def rescue_alignment(
    matches_by_bin: MatchBins,
    gates: AlignGates,
    grid: AlignGrid,
    failed: tuple[bool, float, int, float],
    *,
    speed_ratio_min: float,
    speed_ratio_max: float,
    speed_steps: int,
) -> tuple[bool, float, int, float]:
    """
    Retry a strong near miss with slightly relaxed gates, also at other tape speeds.
    This runs even with the speed sweep off (speed_steps=1), so fixed-ratio runs
    do not silently lose otherwise clear matches.
    """
    _ok, _offset, fail_votes, fail_overlap = failed
    strong_near_miss = (
        fail_overlap >= max(45.0, float(gates.overlap_s) * 0.75, float(gates.strict_overlap_s) * 0.75)
        and fail_votes >= max(gates.strict_votes * 2, int(math.ceil(gates.min_votes * 1.5)))
    )
    if not strong_near_miss:
        return failed

    relaxed = replace(
        gates,
        min_votes=max(8, int(math.ceil(gates.min_votes * 0.8))),
        peak_ratio=max(1.05, float(gates.peak_ratio) - 0.15),
        peak_margin=max(1, int(gates.peak_margin) - 3),
        overlap_s=max(float(grid.hop_s), float(gates.overlap_s) * 0.75),
        strict_overlap_s=max(float(grid.hop_s), float(gates.strict_overlap_s) * 0.75),
        strict_votes=max(5, int(math.ceil(gates.strict_votes * 0.75))),
        # Timeline mode turns this gate off with 0 on purpose; keep it off there.
        mutual_ratio=max(0.35, float(gates.mutual_ratio) * 0.8) if float(gates.mutual_ratio) > 0.0 else 0.0,
    )

    slopes = {1.0}
    n_steps = int(max(1, speed_steps))
    s_min = float(min(speed_ratio_min, speed_ratio_max))
    s_max = float(max(speed_ratio_min, speed_ratio_max))
    if (
        n_steps > 1
        and (s_max - s_min) > 1e-6
        and sum(len(v) for v in matches_by_bin.values()) >= max(10, int(math.ceil(gates.min_votes * 0.6)))
    ):
        slopes.update(float(s) for s in np.linspace(s_min, s_max, n_steps))

    best: tuple[bool, float, int, float] | None = None
    for slope in sorted(slopes):
        hist, bins = _rebin_for_slope(matches_by_bin, slope, grid.bin_s)
        if not hist:
            continue
        found = evaluate_alignment(bins, peak_votes(hist), float(slope), relaxed, grid)
        if found[0] and (best is None or (found[3], found[2]) > (best[3], best[2])):
            best = found
    return failed if best is None else best
