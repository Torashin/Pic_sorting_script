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
    TIMELINE_MAX_UNREAD_END_S,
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
    if not out:
        raise RuntimeError(f"No frames could be read from video: {path}")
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
    A file with no audio, or audio that cannot be decoded, gets (0.0, 0.0).
    Times are rounded to 1 dp.
    """
    try:
        res = detect_head_tail_silence_ffmpeg(
            path,
            noise_thresh_db=noise_thresh_db,
            min_silence_s=min_silence_s,
            head_scan_s=head_scan_s,
            tail_scan_s=tail_scan_s,
            downmix_mono=True,
        )
    except RuntimeError as e:
        # The tape can still be matched on its picture.
        print(f"[audio] silencedetect failed for {Path(path).name} - assuming no trim. Reason: {e}", flush=True)
        return 0.0, 0.0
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

    # Compute trims from (possibly empty) regions
    trim_head = 0.0
    head_all_silent = tail_all_silent = False
    if head_regions:
        s0, e0 = head_regions[0]
        if s0 <= 0.3:  # only if silence starts ~at 0 s
            trim_head = min(e0, guard_head_max_s)
            head_all_silent = e0 >= head_scan_s - 1.0

    trim_tail = 0.0
    if tail_regions and duration > 0.0:
        s_last, e_last = tail_regions[-1]
        if (duration - e_last) <= 1.0:  # ends ~at EOF
            trim_tail = min(duration - s_last, guard_tail_max_s)
            tail_all_silent = duration - s_last >= tail_scan_s - 1.0

    trim_head = round(max(0.0, min(trim_head, guard_head_max_s)), 1)
    trim_tail = round(max(0.0, min(trim_tail, guard_tail_max_s)), 1)
    # A soundtrack that is silent throughout says nothing about where the picture is.
    if (head_all_silent and tail_all_silent) or (duration > 0.0 and trim_head + trim_tail >= duration):
        return 0.0, 0.0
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
    """Yield (t, h x w gray frame) at a fixed fps over [start_s, start_s + duration_s]."""
    return _stream_frames_ffmpeg(
        path, start_s, duration_s, fps=fps, fps_text=f"{fps}", w=w, h=h,
        pix_fmt="gray", channels=1, ffmpeg_path=ffmpeg_path,
    )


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
    """Yield (t, h x w x 3 BGR frame); the OCR scan needs reasonably sized colour frames."""
    fps = max(1e-6, float(fps))
    return _stream_frames_ffmpeg(
        path, start_s, duration_s, fps=fps, fps_text=f"{fps:.8f}", w=w, h=h,
        pix_fmt="bgr24", channels=3, ffmpeg_path=ffmpeg_path,
    )


def _stream_frames_ffmpeg(
    path: str,
    start_s: float,
    duration_s: float,
    *,
    fps: float,
    fps_text: str,
    w: int,
    h: int,
    pix_fmt: str,
    channels: int,
    ffmpeg_path: str,
):
    start_s = max(0.0, float(start_s))
    duration_s = max(0.0, float(duration_s))
    if duration_s <= 0.0:
        return
    w, h = int(w), int(h)

    cmd = [
        ffmpeg_path,
        "-hide_banner", "-nostdin",
        "-loglevel", "quiet", "-nostats",
        "-ss", f"{start_s:.3f}",
        "-t", f"{duration_s:.3f}",
        "-i", path,
        "-vf", f"fps={fps_text},scale={w}:{h}:flags=bicubic,format={pix_fmt}",
        "-an", "-sn",
        "-pix_fmt", pix_fmt,
        "-f", "rawvideo", "-vcodec", "rawvideo",
        "-threads", str(FFMPEG_THREADS),
        "pipe:1",
    ]

    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,   # an unread stderr pipe would deadlock on noisy sources
        stdin=subprocess.DEVNULL,
        bufsize=0,
    )
    shape = (h, w) if channels == 1 else (h, w, channels)
    frame_size = w * h * channels
    idx = 0
    try:
        while True:
            buf = bytearray()
            # A pipe read can return part of a frame.
            while len(buf) < frame_size:
                chunk = proc.stdout.read(frame_size - len(buf))
                if not chunk:
                    break
                buf.extend(chunk)
            if len(buf) < frame_size:
                break
            frame = np.frombuffer(buf, dtype=np.uint8).reshape(shape)
            yield (round(start_s + idx / fps, 1), frame)
            idx += 1
        # Only reached when FFmpeg ended the stream; a caller that stops early skips this.
        returncode = proc.wait(timeout=60)
        if returncode != 0:
            raise RuntimeError(f"FFmpeg exited with code {returncode} while reading {Path(path).name}")
    finally:
        try:
            proc.stdout.close()
        except OSError:
            pass
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def video_duration_s(path: str) -> float:
    """Duration as OpenCV reports it (frame count over frame rate)."""
    cap = cv2.VideoCapture(path)
    if not cap.isOpened():
        raise RuntimeError(f"Cannot open video: {path}")
    fps = cap.get(cv2.CAP_PROP_FPS) or 25.0
    frame_count = cap.get(cv2.CAP_PROP_FRAME_COUNT) or 0.0
    cap.release()
    if frame_count <= 0:
        raise RuntimeError(f"Cannot read the duration of video: {path}")
    return float(frame_count / max(fps, 1e-6))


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

    dur = video_duration_s(path)   # positions the tail window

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

    duration = video_duration_s(path)

    start_s = max(0.0, float(head_trim))
    end_s = max(start_s, duration - float(tail_trim))
    duration_s = end_s - start_s
    if duration_s <= 0.0:
        return []

    samples: list[tuple[float, bytes]] = []
    read_to_s = start_s
    for t, gray in stream_gray_frames_ffmpeg(path, start_s, duration_s, fps=fps):
        read_to_s = t + step_s
        h = phash64_from_gray(gray)
        bits = bytes_to_int64(h).bit_count()
        if bits < min_bitcount or bits > max_bitcount:
            continue
        samples.append((t, h))
    # FFmpeg reports success on a file that is cut off. Its missing end must not pass for blank tape.
    if end_s - read_to_s > TIMELINE_MAX_UNREAD_END_S:
        raise RuntimeError(f"Only the first {read_to_s:.0f} s of {end_s:.0f} s could be read: {path}")
    return samples
