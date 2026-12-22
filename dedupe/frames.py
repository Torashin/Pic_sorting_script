"""Read frames through FFmpeg/OpenCV and turn them into hashes."""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import List, Tuple

import cv2
import imagehash
import numpy as np
from PIL import Image

from audio_processing import detect_head_tail_silence_ffmpeg, merge_close_regions
from dedupe.hashing import bytes_to_int64, calculate_target_samples, phash64_from_gray
from dedupe.settings import (
    ANCHOR_STEP_S,
    ANCHOR_WINDOW_S,
    FFMPEG_THREADS,
    TIMELINE_MAX_BITCOUNT,
    TIMELINE_MIN_BITCOUNT,
    TIMELINE_STEP_S,
    TIMESTAMP_SCAN_FRAME_H,
    TIMESTAMP_SCAN_FRAME_W,
)


def sample_hashes_with_times(path: str) -> List[Tuple[str, float]]:
    """
    Legacy sampler: sparsely sample frames across the whole video and pHash them.
    Returns: [(hash_hex, timestamp_seconds), ...] up to ~MAX_SAMPLES elements.
    """
    cap = cv2.VideoCapture(path)
    if not cap.isOpened():
        raise RuntimeError(f"Cannot open video: {path}")

    fps = cap.get(cv2.CAP_PROP_FPS) or 30.0
    frame_count = int(cap.get(cv2.CAP_PROP_FRAME_COUNT)) or 1
    duration = frame_count / fps

    k = calculate_target_samples(duration)
    step = max(1, int(frame_count / k))
    out: List[Tuple[str, float]] = []

    for frame_idx in range(0, frame_count, step):
        cap.set(cv2.CAP_PROP_POS_FRAMES, frame_idx)
        ok, frame = cap.read()
        if not ok:
            break
        timestamp = frame_idx / fps
        img = Image.fromarray(cv2.cvtColor(frame, cv2.COLOR_BGR2RGB))
        out.append((str(imagehash.phash(img)), timestamp))
        if len(out) >= k:
            break

    cap.release()
    return out


def estimate_trim_bounds(
    path: str,
    *,
    head_scan_s: float = 90.0,     # scan first N seconds for silence
    tail_scan_s: float = 1800.0,   # scan last N seconds for silence (30 min)
    noise_thresh_db: float = -55.0,
    min_silence_s: float = 1.5,
    merge_min_duration_s: float = 1.5,
    merge_max_gap_s: float = 0.8,
    guard_head_max_s: float = 60.0,
    guard_tail_max_s: float = 1800.0,
) -> tuple[float, float]:
    """
    Use audio to find head/tail silence and return (trim_head_s, trim_tail_s).
    If audio analysis fails (e.g. no audio stream), fall back to (0.0, 0.0).
    Times are rounded to 1 dp.
    """
    # Try audio-guided trim first
    try:
        res = detect_head_tail_silence_ffmpeg(
            path,
            noise_thresh_db=noise_thresh_db,
            min_silence_s=min_silence_s,
            head_scan_s=head_scan_s,
            tail_scan_s=tail_scan_s,
            downmix_mono=True,
        )
        duration = float(res.get("duration_s", 0.0))
        head_regions = merge_close_regions(
            res.get("head_silences", []),
            min_duration_s=merge_min_duration_s,
            max_gap_s=merge_max_gap_s,
        )
        tail_regions = merge_close_regions(
            res.get("tail_silences", []),
            min_duration_s=merge_min_duration_s,
            max_gap_s=merge_max_gap_s,
        )
    except Exception as e:
        # No audio stream or silencedetect failure  fall back gracefully
        # Get duration via OpenCV so tail logic can still clamp properly.
        try:
            cap = cv2.VideoCapture(path)
            fps = cap.get(cv2.CAP_PROP_FPS) or 25.0
            cnt = cap.get(cv2.CAP_PROP_FRAME_COUNT) or 0.0
            duration = float(cnt / max(fps, 1e-6))
            cap.release()
        except Exception:
            duration = 0.0
        head_regions, tail_regions = [], []
        try:
            fname = Path(path).name
        except Exception:
            fname = str(path)
        print(f"[audio] silencedetect unavailable for {fname} - assuming no trim. Reason: {e}", flush=True)

    # Compute trims from (possibly empty) regions
    trim_head = 0.0
    if head_regions:
        s0, e0 = head_regions[0]
        if s0 <= 0.3:  # only if silence starts ~at 0 s
            trim_head = min(e0, guard_head_max_s)

    trim_tail = 0.0
    if tail_regions and duration > 0.0:
        s_last, e_last = tail_regions[-1]
        if (duration - e_last) <= 1.0:  # ends ~at EOF
            trim_tail = min(duration - s_last, guard_tail_max_s)

    trim_head = round(max(0.0, min(trim_head, guard_head_max_s)), 1)
    trim_tail = round(max(0.0, min(trim_tail, guard_tail_max_s)), 1)
    return trim_head, trim_tail


def stream_gray_frames_ffmpeg(
    path: str,
    start_s: float,
    duration_s: float,
    *,
    fps: float = 1.0,
    w: int = 32,
    h: int = 32,
    ffmpeg_path: str = "ffmpeg",
):
    """
    Stream grayscale frames at a fixed fps over [start_s, start_s + duration_s].
    FFmpeg does the decode + scale to 3232 gray. We silence logs and send stderr to DEVNULL
    to prevent pipe blocking on noisy sources.
    """
    start_s = max(0.0, float(start_s))
    duration_s = max(0.0, float(duration_s))
    if duration_s <= 0.0:
        return

    vf = f"fps={fps},scale={w}:{h}:flags=bicubic,format=gray"

    cmd = [
        ffmpeg_path,
        "-hide_banner", "-nostdin",
        "-loglevel", "quiet", "-nostats",  # hard-silence logs
        "-ss", f"{start_s:.3f}",
        "-t",  f"{duration_s:.3f}",
        "-i",  path,
        "-vf", vf,
        "-an", "-sn",
        "-f", "rawvideo", "-vcodec", "rawvideo",
        "-threads", str(FFMPEG_THREADS),
        "pipe:1",
    ]

    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,   # <- avoid deadlock on stderr
        stdin=subprocess.DEVNULL,    # <- be explicit
        bufsize=0,
    )
    frame_size = w * h
    idx = 0
    try:
        while True:
            buf = proc.stdout.read(frame_size)
            if not buf or len(buf) < frame_size:
                break
            frame = np.frombuffer(buf, dtype=np.uint8).reshape(h, w)
            t = start_s + idx / fps
            yield (round(t, 1), frame)
            idx += 1
    finally:
        try:
            if proc.stdout:
                proc.stdout.close()
        except Exception:
            pass
        try:
            proc.wait(timeout=5)
        except Exception:
            proc.kill()


def stream_bgr_frames_ffmpeg(
    path: str,
    start_s: float,
    duration_s: float,
    *,
    fps: float,
    w: int = TIMESTAMP_SCAN_FRAME_W,
    h: int = TIMESTAMP_SCAN_FRAME_H,
    ffmpeg_path: str = "ffmpeg",
):
    """
    Stream BGR frames at fixed fps over [start_s, start_s + duration_s].
    Used by timestamp OCR scan so we can run ROI extraction on reasonably sized frames.
    """
    start_s = max(0.0, float(start_s))
    duration_s = max(0.0, float(duration_s))
    fps = max(1e-6, float(fps))
    if duration_s <= 0.0:
        return

    vf = f"fps={fps:.8f},scale={int(w)}:{int(h)}:flags=bicubic,format=bgr24"
    cmd = [
        ffmpeg_path,
        "-hide_banner", "-nostdin",
        "-loglevel", "quiet", "-nostats",
        "-ss", f"{start_s:.3f}",
        "-t", f"{duration_s:.3f}",
        "-i", path,
        "-vf", vf,
        "-an", "-sn",
        "-pix_fmt", "bgr24",
        "-f", "rawvideo",
        "-vcodec", "rawvideo",
        "-threads", str(FFMPEG_THREADS),
        "pipe:1",
    ]

    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        stdin=subprocess.DEVNULL,
        bufsize=0,
    )
    frame_size = int(w) * int(h) * 3
    idx = 0
    try:
        while True:
            if proc.stdout is None:
                break
            buf = bytearray()
            while len(buf) < frame_size:
                chunk = proc.stdout.read(frame_size - len(buf))
                if not chunk:
                    break
                buf.extend(chunk)
            if len(buf) < frame_size:
                break
            frame = np.frombuffer(buf, dtype=np.uint8).reshape(int(h), int(w), 3)
            t = start_s + (idx / fps)
            yield (round(float(t), 1), frame)
            idx += 1
    finally:
        try:
            if proc.stdout:
                proc.stdout.close()
        except Exception:
            pass
        try:
            proc.wait(timeout=5)
        except Exception:
            proc.kill()


def sample_anchor_hashes(
    path: str,
    *,
    window_s: float = ANCHOR_WINDOW_S,
    step_s: float = ANCHOR_STEP_S,   # 1.0  1 Hz. For speed use 2.0; for accuracy 0.5.
    trim: tuple[float, float] | None = None,
) -> dict[str, list[tuple[float, bytes]]]:
    """
    Sample 64-bit DCT pHash at fixed rate in the first/last window_s seconds, after trimming.
    Frames are streamed via FFmpeg (sequential reads)  much faster than random seeks.

    Returns: {"start": [(t_s, 8-byte_hash), ...], "end": [...]}
    """
    head_trim, tail_trim = (0.0, 0.0) if trim is None else trim
    fps = 1.0 / max(step_s, 1e-6)

    # Need total duration to position the tail window.
    cap = cv2.VideoCapture(path)
    if not cap.isOpened():
        raise RuntimeError(f"Could not open video: {path}")
    vfps = cap.get(cv2.CAP_PROP_FPS) or 25.0
    dur = float(cap.get(cv2.CAP_PROP_FRAME_COUNT) / max(vfps, 1e-6))
    cap.release()

    start_t0 = head_trim
    start_dur = max(0.0, window_s)

    end_t1 = dur - tail_trim
    end_t0 = max(head_trim, end_t1 - window_s)
    end_dur = max(0.0, end_t1 - end_t0)

    start_samples: list[tuple[float, bytes]] = []
    for t, gray in stream_gray_frames_ffmpeg(path, start_t0, start_dur, fps=fps):
        start_samples.append((t, phash64_from_gray(gray)))

    end_samples: list[tuple[float, bytes]] = []
    for t, gray in stream_gray_frames_ffmpeg(path, end_t0, end_dur, fps=fps):
        end_samples.append((t, phash64_from_gray(gray)))

    return {"start": start_samples, "end": end_samples}


def sample_timeline_hashes(
    path: str,
    *,
    step_s: float = TIMELINE_STEP_S,
    trim: tuple[float, float] | None = None,
    min_bitcount: int = TIMELINE_MIN_BITCOUNT,
    max_bitcount: int = TIMELINE_MAX_BITCOUNT,
) -> list[tuple[float, bytes]]:
    """
    Sample hashes across the full clip (after head/tail trim).
    Returns [(t, hash_bytes), ...] where t is absolute seconds.
    """
    if trim is None:
        trim = estimate_trim_bounds(path)
    head_trim, tail_trim = trim
    fps = 1.0 / max(step_s, 1e-6)

    cap = cv2.VideoCapture(path)
    if not cap.isOpened():
        raise RuntimeError(f"Cannot open video: {path}")
    fps_src = cap.get(cv2.CAP_PROP_FPS) or 25.0
    frame_count = cap.get(cv2.CAP_PROP_FRAME_COUNT) or 0.0
    duration = float(frame_count / max(fps_src, 1e-6))
    cap.release()

    start_s = max(0.0, float(head_trim))
    end_s = max(start_s, duration - float(tail_trim))
    duration_s = end_s - start_s
    if duration_s <= 0.0:
        return []

    samples: list[tuple[float, bytes]] = []
    for t, gray in stream_gray_frames_ffmpeg(path, start_s, duration_s, fps=fps):
        h = phash64_from_gray(gray)
        bits = bytes_to_int64(h).bit_count()
        if bits < min_bitcount or bits > max_bitcount:
            continue
        samples.append((t, h))
    return samples
