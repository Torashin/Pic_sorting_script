"""Turn matched points along a fitted line into time segments."""

from __future__ import annotations

import math

import numpy as np

from dedupe.intervals import merge_intervals_simple


def gaussian_smooth_1d(values: np.ndarray, sigma_bins: float) -> np.ndarray:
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
    # mode="same" returns the longer of the two lengths, so crop back when the kernel is wider.
    n = int(values.size)
    if out.size == n:
        return out
    start = int((out.size - n) // 2)
    return out[start:start + n]


def segments_from_matches(
    rows: list[tuple[float, float, int]],
    *,
    slope: float,
    offset: float,
    expected_slope: float,
    step_s: float,
    run_gap_mult: float,
) -> list[tuple[float, float]]:
    """Return the stretches of A covered by matches that follow on from each other."""
    if not rows:
        return []
    # For duplicate t_a values, keep the point closest to the fitted line.
    best_by_ta: dict[float, tuple[float, float]] = {}
    for t_a, t_b, _hd in rows:
        k = round(float(t_a), 3)
        resid = abs((t_b - (float(slope) * t_a)) - float(offset))
        prev = best_by_ta.get(k)
        if (prev is None) or (resid < prev[0]):
            best_by_ta[k] = (resid, float(t_b))
    pts = sorted((float(k), float(v[1])) for k, v in best_by_ta.items())

    gap_a = max(float(step_s), float(step_s) * max(1.0, float(run_gap_mult)))
    slope_abs = max(1e-6, abs(float(slope)))
    gap_resid = max(float(step_s), float(step_s) * slope_abs * max(1.0, float(run_gap_mult)))

    segments: list[tuple[float, float]] = []
    start_a = pts[0][0]
    prev_a, prev_b = pts[0]
    for t_a, t_b in pts[1:]:
        da = float(t_a - prev_a)
        resid_db = abs(float(t_b - prev_b) - float(expected_slope * da))
        if not ((da <= gap_a) and (resid_db <= gap_resid)):
            segments.append((float(start_a), float(prev_a + step_s)))
            start_a = t_a
        prev_a, prev_b = t_a, t_b
    segments.append((float(start_a), float(prev_a + step_s)))
    return merge_intervals_simple(segments)


def project_a_to_b(
    segments_a: list[tuple[float, float]],
    *,
    slope: float,
    offset: float,
    min_b: float,
    max_b: float,
) -> list[tuple[float, float]]:
    out: list[tuple[float, float]] = []
    for a0, a1 in segments_a:
        b0 = (float(slope) * float(a0)) + float(offset)
        b1 = (float(slope) * float(a1)) + float(offset)
        if b1 < b0:
            b0, b1 = b1, b0
        b0 = max(float(min_b), min(float(max_b), float(b0)))
        b1 = max(float(min_b), min(float(max_b), float(b1)))
        if b1 > b0:
            out.append((b0, b1))
    return merge_intervals_simple(out)


def segments_to_mask(segments: list[tuple[float, float]], *, n_bins: int, step_s: float) -> np.ndarray:
    mask = np.zeros(n_bins, dtype=bool)
    for s, e in segments:
        i0 = max(0, int(math.floor(float(s) / max(1e-6, float(step_s)))))
        i1 = min(n_bins, int(math.ceil(float(e) / max(1e-6, float(step_s)))))
        if i1 > i0:
            mask[i0:i1] = True
    return mask


def mask_to_segments(mask: np.ndarray, *, step_s: float, seed_mask: np.ndarray) -> list[tuple[float, float]]:
    """Return the runs of the mask that contain at least one seed bin."""
    segments: list[tuple[float, float]] = []
    i = 0
    n = int(mask.size)
    while i < n:
        if not bool(mask[i]):
            i += 1
            continue
        j = i + 1
        while j < n and bool(mask[j]):
            j += 1
        if bool(np.any(seed_mask[i:j])):
            segments.append((float(i) * float(step_s), float(j) * float(step_s)))
        i = j
    return merge_intervals_simple(segments)


def clamp_to_raw_support(
    segments: list[tuple[float, float]],
    *,
    support: np.ndarray,
    step_s: float,
) -> list[tuple[float, float]]:
    """Trim smoothed segments back to the first and last bins with real evidence."""
    clamped: list[tuple[float, float]] = []
    for s, e in segments:
        i0 = max(0, int(math.floor(float(s) / max(1e-6, float(step_s)))))
        i1 = min(int(support.size) - 1, int(math.ceil(float(e) / max(1e-6, float(step_s)))))
        if i1 <= i0:
            continue
        nz = np.flatnonzero(support[i0:i1 + 1])
        if nz.size == 0:
            continue
        new_s = max(float(s), float(i0 + int(nz[0])) * float(step_s))
        new_e = min(float(e), float(i0 + int(nz[-1]) + 1) * float(step_s))
        if new_e > new_s:
            clamped.append((new_s, new_e))
    return merge_intervals_simple(clamped)
