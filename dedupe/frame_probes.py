"""Compare a few frames of a short segment against another tape."""

from __future__ import annotations

import os

import cv2
import numpy as np

from dedupe.frames import stream_gray_frames_ffmpeg


def _timeline_probe_descriptor(frame: np.ndarray) -> tuple[np.ndarray, np.ndarray] | None:
    if frame is None or getattr(frame, "size", 0) <= 0:
        return None
    if len(getattr(frame, "shape", ())) == 2:
        gray = frame
    else:
        try:
            gray = cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
        except Exception:
            return None
    h, w = gray.shape[:2]
    if h < 40 or w < 40:
        return None

    # Ignore borders and the typical camcorder timestamp region at bottom-right.
    x0 = int(round(w * 0.04))
    x1 = int(round(w * 0.96))
    y0 = int(round(h * 0.04))
    y1 = int(round(h * 0.92))
    roi = gray[y0:y1, x0:x1].copy()
    if roi.size <= 0:
        return None
    rh, rw = roi.shape[:2]
    ts_y0 = int(round(rh * 0.78))
    ts_x0 = int(round(rw * 0.60))
    fill_val = int(np.median(roi)) if roi.size else 0
    roi[ts_y0:rh, ts_x0:rw] = fill_val

    roi = cv2.GaussianBlur(roi, (5, 5), 0)
    small = cv2.resize(roi, (24, 18), interpolation=cv2.INTER_AREA).astype(np.float32)
    small = cv2.equalizeHist(np.clip(small, 0, 255).astype(np.uint8)).astype(np.float32)
    small -= float(np.mean(small))
    n_small = float(np.linalg.norm(small))
    if n_small <= 1e-6:
        return None
    small /= n_small

    gx = cv2.Sobel(roi, cv2.CV_32F, 1, 0, ksize=3)
    gy = cv2.Sobel(roi, cv2.CV_32F, 0, 1, ksize=3)
    grad = cv2.magnitude(gx, gy)
    grad = cv2.resize(grad, (24, 18), interpolation=cv2.INTER_AREA).astype(np.float32)
    grad -= float(np.mean(grad))
    n_grad = float(np.linalg.norm(grad))
    if n_grad <= 1e-6:
        return small.reshape(-1), np.zeros_like(small.reshape(-1))
    grad /= n_grad
    return small.reshape(-1), grad.reshape(-1)


def _timeline_probe_similarity(
    desc_a: tuple[np.ndarray, np.ndarray] | None,
    desc_b: tuple[np.ndarray, np.ndarray] | None,
) -> float:
    if desc_a is None or desc_b is None:
        return -1.0
    app = float(np.dot(desc_a[0], desc_b[0]))
    grad = float(np.dot(desc_a[1], desc_b[1]))
    return (0.65 * app) + (0.35 * grad)


def build_timeline_descriptor_grid(
    path: str,
    *,
    start_s: float = 0.0,
    duration_s: float,
    step_s: float = 1.0,
    w: int = 96,
    h: int = 72,
) -> dict[float, tuple[np.ndarray, np.ndarray]]:
    out: dict[float, tuple[np.ndarray, np.ndarray]] = {}
    if (not path) or (not os.path.exists(path)) or float(duration_s) <= 0.0:
        return out
    fps = 1.0 / max(0.1, float(step_s))
    for t_s, frame in stream_gray_frames_ffmpeg(
        path,
        float(start_s),
        float(duration_s),
        fps=float(fps),
        w=int(w),
        h=int(h),
    ):
        desc = _timeline_probe_descriptor(frame)
        if desc is not None:
            out[round(float(t_s), 1)] = desc
    return out


def sample_segment_probe_descriptors(
    path: str,
    seg_start_s: float,
    seg_end_s: float,
    *,
    probe_count: int = 3,
    w: int = 96,
    h: int = 72,
) -> list[tuple[float, tuple[np.ndarray, np.ndarray]]]:
    seg_len_s = max(0.0, float(seg_end_s) - float(seg_start_s))
    if seg_len_s <= 0.0 or (not path) or (not os.path.exists(path)):
        return []
    frames = list(
        stream_gray_frames_ffmpeg(
            path,
            float(seg_start_s),
            float(seg_len_s),
            fps=1.0,
            w=int(w),
            h=int(h),
        )
    )
    if not frames:
        return []
    probe_offsets = np.linspace(0.0, float(seg_len_s), max(1, int(probe_count)) + 2, dtype=np.float64)[1:-1]
    out: list[tuple[float, tuple[np.ndarray, np.ndarray]]] = []
    for probe_off in probe_offsets.tolist():
        frame_t_s, frame = min(frames, key=lambda item: abs(item[0] - seg_start_s - probe_off))
        desc = _timeline_probe_descriptor(frame)
        if desc is not None:
            # The frame's own time, not the wanted one: only whole steps line up with the other tape's grid.
            out.append((frame_t_s - seg_start_s, desc))
    return out


def score_segment_against_descriptor_grid(
    probe_descs: list[tuple[float, tuple[np.ndarray, np.ndarray]]],
    b_grid: dict[float, tuple[np.ndarray, np.ndarray]],
    candidate_start_s: float,
) -> tuple[float, int]:
    if not probe_descs or not b_grid:
        return -1.0, 0
    scores: list[float] = []
    for probe_off, desc_a in probe_descs:
        t_b = round(float(candidate_start_s) + float(probe_off), 1)
        desc_b = b_grid.get(t_b)
        if desc_b is None:
            continue
        scores.append(_timeline_probe_similarity(desc_a, desc_b))
    if not scores:
        return -1.0, 0
    return float(sum(scores) / len(scores)), int(len(scores))
