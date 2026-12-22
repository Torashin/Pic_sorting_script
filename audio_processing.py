"""
audio_processing.py

Fast audio silence detection for head/tail trimming.

Key functions:
- detect_head_tail_silence_ffmpeg: use FFmpeg 'silencedetect' on just the head and tail
- merge_close_regions: utility to merge tiny gaps
- compute_audio_fingerprints: coarse per-window hashes of the whole soundtrack

Run directly with a video path to print its head and tail silence.
"""

from __future__ import annotations
import math
import re
import subprocess
import sys
from typing import List, Tuple

import numpy as np

# -------------------------
# FFmpeg helpers
# -------------------------

def _run_ffmpeg(cmd: list[str], timeout_s: float = 3600.0) -> tuple[int, bytes, bytes]:
    try:
        proc = subprocess.run(
            cmd,
            check=False,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=timeout_s,
        )
        return proc.returncode, proc.stdout, proc.stderr
    except FileNotFoundError as e:
        raise RuntimeError(
            "FFmpeg not found. Install it and ensure 'ffmpeg' is on your PATH."
        ) from e
    except subprocess.TimeoutExpired as e:
        raise RuntimeError(f"{cmd[0]} gave no result within {timeout_s:.0f} s") from e


PROBE_TIMEOUT_S = 120.0


def ffprobe_duration_seconds(filepath: str) -> float:
    # Probe duration (format duration fallback if audio stream query fails)
    cmd = [
        "ffprobe", "-hide_banner",
        "-select_streams", "a:0",
        "-show_entries", "format=duration",
        "-of", "default=noprint_wrappers=1:nokey=1",
        filepath,
    ]
    code, out, err = _run_ffmpeg(cmd, PROBE_TIMEOUT_S)
    if code != 0:
        cmd = [
            "ffprobe", "-hide_banner",
            "-show_entries", "format=duration",
            "-of", "default=noprint_wrappers=1:nokey=1",
            filepath,
        ]
        code, out, err = _run_ffmpeg(cmd, PROBE_TIMEOUT_S)
    if code != 0:
        raise RuntimeError("ffprobe failed to read duration:\n" + err.decode("utf-8", "ignore"))
    try:
        return float(out.decode("utf-8", "ignore").strip())
    except ValueError as e:
        raise RuntimeError("Could not parse duration from ffprobe.") from e


def ffprobe_audio_stream(filepath: str) -> tuple[int, int] | None:
    """(stream index, channel count) of the first audio stream, or None if there is none."""
    cmd = [
        "ffprobe", "-hide_banner", "-v", "error",
        "-select_streams", "a:0",
        "-show_entries", "stream=index,channels",
        "-of", "csv=p=0",
        filepath,
    ]
    code, out, err = _run_ffmpeg(cmd, PROBE_TIMEOUT_S)
    if code != 0:
        raise RuntimeError("ffprobe failed to list audio streams:\n" + err.decode("utf-8", "ignore"))
    lines = out.decode("utf-8", "ignore").split()
    if not lines:
        return None
    try:
        index, channels = lines[0].split(",")[:2]
        return int(index), int(channels)
    except ValueError as e:
        raise RuntimeError(f"Could not parse the audio stream from ffprobe: {lines[0]}") from e


# -------------------------
# FAST: head/tail silence via silencedetect
# -------------------------

_silence_start_re = re.compile(r"silence_start:\s*([0-9.]+)")
_silence_end_re   = re.compile(r"silence_end:\s*([0-9.]+)\s*\|\s*silence_duration:\s*([0-9.]+)")

def _parse_silencedetect(stderr_text: str, t0_offset: float = 0.0) -> List[Tuple[float, float]]:
    """Parse FFmpeg silencedetect output (stderr) into [(start_s, end_s)]."""
    regions: List[Tuple[float, float]] = []
    pending_start: float | None = None

    for line in stderr_text.splitlines():
        m_start = _silence_start_re.search(line)
        if m_start:
            pending_start = float(m_start.group(1)) + t0_offset
            continue
        m_end = _silence_end_re.search(line)
        if m_end:
            end = float(m_end.group(1)) + t0_offset
            dur = float(m_end.group(2))
            if pending_start is None:
                # If we began the window mid-silence, FFmpeg can emit an end without a start.
                pending_start = end - dur + t0_offset * 0.0  # explicit to show intent
            regions.append((pending_start, end))
            pending_start = None

    return regions


def detect_head_tail_silence_ffmpeg(
    filepath: str,
    *,
    noise_thresh_db: float = -55.0,
    min_silence_s: float = 1.5,
    head_scan_s: float = 90.0,
    tail_scan_s: float = 1800.0,  # 30 minutes; adjust if your tails can be longer
    downmix_mono: bool = True,
) -> dict:
    """
    Use FFmpeg 'silencedetect' to find silence only in the head and tail windows.

    A file with no audio stream has no silences. A failed decode raises RuntimeError.

    Returns:
        {
          'duration_s': float,
          'head_window': (0.0, head_end),
          'tail_window': (tail_start, duration),
          'head_silences': [(s,e), ...]  # in absolute timeline seconds
          'tail_silences': [(s,e), ...]
        }
    """
    duration = ffprobe_duration_seconds(filepath)
    head_end = min(head_scan_s, duration)
    tail_start = max(0.0, duration - tail_scan_s)
    result = {
        "duration_s": round(duration, 1),
        "head_window": (0.0, round(head_end, 1)),
        "tail_window": (round(tail_start, 1), round(duration, 1)),
        "head_silences": [],
        "tail_silences": [],
    }
    stream = ffprobe_audio_stream(filepath)
    if stream is None:
        return result

    # Build common filter: optional downmix, then silencedetect
    # Note: keep verbosity high enough ('-v info') so silencedetect messages are emitted.
    # A mono source has no second channel, so the pan gains would measure it 6 dB too quiet.
    adown = "pan=mono|c0=0.5*c0+0.5*c1," if downmix_mono and stream[1] > 1 else ""
    afilter = f"{adown}silencedetect=noise={noise_thresh_db}dB:d={min_silence_s}"

    # HEAD window (0 -> head_end)
    cmd_head = [
        "ffmpeg", "-hide_banner", "-nostdin",
        "-v", "info",
        "-ss", "0.0", "-t", f"{head_end:.3f}",
        "-i", filepath,
        "-vn", "-af", afilter,
        "-f", "null", "-"
    ]
    code_h, _out, err_h = _run_ffmpeg(cmd_head)
    if code_h != 0:
        raise RuntimeError("FFmpeg silencedetect (head) failed:\n" + err_h.decode("utf-8", "ignore"))
    head_regions = _parse_silencedetect(err_h.decode("utf-8", "ignore"), t0_offset=0.0)

    # TAIL window (tail_start -> EOF). Use input-seek so we don't decode the whole file.
    cmd_tail = [
        "ffmpeg", "-hide_banner", "-nostdin",
        "-v", "info",
        "-ss", f"{tail_start:.3f}",
        "-i", filepath,
        "-vn", "-af", afilter,
        "-f", "null", "-"
    ]
    code_t, _out, err_t = _run_ffmpeg(cmd_tail)
    if code_t != 0:
        raise RuntimeError("FFmpeg silencedetect (tail) failed:\n" + err_t.decode("utf-8", "ignore"))
    tail_regions = _parse_silencedetect(err_t.decode("utf-8", "ignore"), t0_offset=tail_start)

    result["head_silences"] = head_regions
    result["tail_silences"] = tail_regions
    return result


def merge_close_regions(
    regions: List[Tuple[float, float]],
    *,
    min_duration_s: float = 1.5,
    max_gap_s: float = 0.8,
) -> List[Tuple[float, float]]:
    if not regions:
        return []
    regions = sorted(regions, key=lambda r: r[0])
    merged: List[Tuple[float, float]] = []
    cur_s, cur_e = regions[0]
    for s, e in regions[1:]:
        if s - cur_e <= max_gap_s:
            cur_e = max(cur_e, e)
        else:
            if (cur_e - cur_s) >= min_duration_s:
                merged.append((round(cur_s, 1), round(cur_e, 1)))
            cur_s, cur_e = s, e
    if (cur_e - cur_s) >= min_duration_s:
        merged.append((round(cur_s, 1), round(cur_e, 1)))
    return merged


def read_audio_ffmpeg_pcm(filepath: str, target_sr: int = 8000) -> tuple[np.ndarray, int]:
    """Decode to mono PCM s16le via FFmpeg at a low sample rate (fast)."""
    cmd = [
        "ffmpeg", "-hide_banner", "-nostdin",
        "-i", filepath,
        "-vn", "-ac", "1", "-ar", str(target_sr),
        "-f", "s16le", "-acodec", "pcm_s16le", "pipe:1"
    ]
    code, out, err = _run_ffmpeg(cmd)
    if code != 0 or len(out) == 0:
        stream = ffprobe_audio_stream(filepath)
        if stream is not None:
            cmd = [
                "ffmpeg", "-hide_banner", "-nostdin",
                "-i", filepath,
                "-map", f"0:{stream[0]}",
                "-vn", "-sn", "-dn",
                "-ac", "1", "-ar", str(target_sr),
                "-f", "s16le", "-acodec", "pcm_s16le", "pipe:1"
            ]
            code, out, err = _run_ffmpeg(cmd)
        if code != 0 or len(out) == 0:
            raise RuntimeError("FFmpeg PCM decode failed:\n" + err.decode("utf-8", "ignore"))
    y = np.frombuffer(out, dtype=np.int16).astype(np.float32) / 32768.0
    return y, target_sr


def compute_audio_fingerprints(
    filepath: str,
    *,
    target_sr: int = 8000,
    win_s: float = 1.0,
    hop_s: float = 1.0,
    n_bands: int = 16,
    min_freq: float = 200.0,
    max_freq: float = 3400.0,
    rms_thresh_db: float | None = -55.0,
) -> List[Tuple[float, int]]:
    """
    Compute coarse audio hashes across the full clip for offset voting.
    Returns [(time_s, hash_int), ...].
    A file with no audio stream gives []. A failed decode raises RuntimeError.
    """
    if ffprobe_audio_stream(filepath) is None:
        return []
    y, sr = read_audio_ffmpeg_pcm(filepath, target_sr=target_sr)
    win = max(1, int(round(win_s * sr)))
    hop = max(1, int(round(hop_s * sr)))
    if y.size < win:
        return []

    window = np.hanning(win).astype(np.float32)
    freqs = np.fft.rfftfreq(win, d=1.0 / sr)
    band_edges = np.linspace(min_freq, max_freq, n_bands + 1)
    band_bins = []
    for i in range(n_bands):
        f0, f1 = band_edges[i], band_edges[i + 1]
        b0 = int(np.searchsorted(freqs, f0, side="left"))
        b1 = int(np.searchsorted(freqs, f1, side="right"))
        if b1 <= b0:
            b1 = min(b0 + 1, freqs.size)
        band_bins.append((b0, b1))

    out: List[Tuple[float, int]] = []
    eps = 1e-12
    for start in range(0, y.size - win + 1, hop):
        frame = y[start:start + win]
        if rms_thresh_db is not None:
            rms = float(np.sqrt(np.mean(frame * frame) + eps))
            rms_db = 20.0 * math.log10(max(rms, eps))
            if rms_db < rms_thresh_db:
                continue

        spec = np.fft.rfft(frame * window)
        mag2 = np.abs(spec) ** 2

        energies = np.empty(n_bands, dtype=np.float32)
        for i, (b0, b1) in enumerate(band_bins):
            energies[i] = mag2[b0:b1].sum()
        if not np.isfinite(energies).all():
            continue

        loge = np.log10(energies + eps)
        med = float(np.median(loge))

        hash_val = 0
        bit_idx = 0
        for i in range(n_bands - 1):
            if loge[i + 1] > loge[i]:
                hash_val |= (1 << bit_idx)
            bit_idx += 1
        for i in range(n_bands):
            if loge[i] > med:
                hash_val |= (1 << bit_idx)
            bit_idx += 1

        t = start / sr
        out.append((float(round(t, 3)), int(hash_val)))
    return out


def print_silence_report(filepath: str) -> None:
    print("Fast head/tail silence via FFmpeg silencedetect…")
    try:
        result = detect_head_tail_silence_ffmpeg(
            filepath,
            noise_thresh_db=-55.0,
            min_silence_s=1.5,
            head_scan_s=90.0,
            tail_scan_s=1800.0,
            downmix_mono=True,
        )
    except RuntimeError as e:
        print(str(e))
        return

    dur = result["duration_s"]
    print(f"Duration: {dur:.1f}s")
    print(f"Head window: {result['head_window']}")
    print(f"Tail window: {result['tail_window']}")

    head = merge_close_regions(result["head_silences"], min_duration_s=1.5, max_gap_s=0.8)
    tail = merge_close_regions(result["tail_silences"], min_duration_s=1.5, max_gap_s=0.8)

    if head:
        print("Head silent regions:")
        for s, e in head:
            print(f"  {s:.1f} → {e:.1f}  (dur {e - s:.1f}s)")
    else:
        print("No head silence.")

    if tail:
        print("Tail silent regions:")
        for s, e in tail:
            print(f"  {s:.1f} → {e:.1f}  (dur {e - s:.1f}s)")
    else:
        print("No tail silence.")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Usage: python audio_processing.py VIDEO")
    print_silence_report(sys.argv[1])
