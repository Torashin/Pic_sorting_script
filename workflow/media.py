"""ffprobe queries and lossless ffmpeg cuts."""

from __future__ import annotations

import bisect
import json
import os
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import NamedTuple


@dataclass(frozen=True)
class KeyframeAlignedClip:
    requested_start_s: float
    requested_end_s: float
    remux_start_s: float
    remux_end_s: float
    padded_head_s: float
    padded_tail_s: float
    seek_s: float | None = None
    to_end: bool = False


def _run_subprocess(cmd: list[str]) -> subprocess.CompletedProcess:
    return subprocess.run(
        cmd,
        check=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        # Stream titles are UTF-8, whatever the Windows code page is.
        encoding="utf-8",
        errors="replace",
    )


def ffprobe_duration_seconds(path: str) -> float:
    proc = _run_subprocess(
        [
            "ffprobe",
            "-hide_banner",
            "-v",
            "error",
            "-show_entries",
            "format=duration",
            "-of",
            "default=noprint_wrappers=1:nokey=1",
            path,
        ]
    )
    if proc.returncode != 0:
        raise RuntimeError(f"ffprobe duration failed for {path}:\n{proc.stderr}")
    try:
        return float(proc.stdout.strip())
    except ValueError as exc:
        raise RuntimeError(f"Could not parse duration for {path}") from exc


def ffprobe_stream_signatures(path: str) -> list[dict[str, object]]:
    proc = _run_subprocess(
        [
            "ffprobe",
            "-hide_banner",
            "-v",
            "error",
            "-show_streams",
            "-of",
            "json",
            path,
        ]
    )
    if proc.returncode != 0:
        raise RuntimeError(f"ffprobe streams failed for {path}:\n{proc.stderr}")
    try:
        data = json.loads(proc.stdout or "{}")
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"Could not decode ffprobe streams for {path}") from exc
    out: list[dict[str, object]] = []
    for stream in data.get("streams", []):
        if not isinstance(stream, dict):
            continue
        codec_type = str(stream.get("codec_type") or "")
        codec_name = str(stream.get("codec_name") or "")
        if not codec_type or not codec_name:
            continue
        sig: dict[str, object] = {
            "codec_type": codec_type,
            "codec_name": codec_name,
            "codec_tag_string": str(stream.get("codec_tag_string") or ""),
            "pix_fmt": str(stream.get("pix_fmt") or ""),
            "width": int(stream.get("width") or 0) if codec_type == "video" else 0,
            "height": int(stream.get("height") or 0) if codec_type == "video" else 0,
            "sample_rate": str(stream.get("sample_rate") or "") if codec_type == "audio" else "",
            "channels": int(stream.get("channels") or 0) if codec_type == "audio" else 0,
            "channel_layout": str(stream.get("channel_layout") or "") if codec_type == "audio" else "",
        }
        out.append(sig)
    if not out:
        raise RuntimeError(f"No streams found in {path}")
    return out


def stream_signature_key(signature: dict[str, object]) -> tuple[object, ...]:
    return (
        signature.get("codec_type"),
        signature.get("codec_name"),
        signature.get("codec_tag_string"),
        signature.get("pix_fmt"),
        signature.get("width"),
        signature.get("height"),
        signature.get("sample_rate"),
        signature.get("channels"),
        signature.get("channel_layout"),
    )


def stream_signature_summary(signatures: list[dict[str, object]]) -> str:
    parts: list[str] = []
    for sig in signatures:
        kind = str(sig.get("codec_type") or "?")
        codec = str(sig.get("codec_name") or "?")
        if kind == "video":
            dims = ""
            if int(sig.get("width") or 0) and int(sig.get("height") or 0):
                dims = f" {int(sig.get('width'))}x{int(sig.get('height'))}"
            parts.append(f"video {codec}{dims}")
        elif kind == "audio":
            rate = str(sig.get("sample_rate") or "")
            chans = int(sig.get("channels") or 0)
            suffix = ""
            if rate:
                suffix += f" {rate}Hz"
            if chans:
                suffix += f" {chans}ch"
            parts.append(f"audio {codec}{suffix}")
        else:
            parts.append(f"{kind} {codec}")
    return "; ".join(parts)


def ffprobe_start_time_seconds(path: str) -> float:
    """The timestamp of the file's first packet. ffmpeg's -ss and -to count from it."""
    proc = _run_subprocess(
        ["ffprobe", "-hide_banner", "-v", "error", "-show_entries", "format=start_time",
         "-of", "default=noprint_wrappers=1:nokey=1", path]
    )
    if proc.returncode != 0:
        raise RuntimeError(f"ffprobe start time failed for {path}:\n{proc.stderr}")
    text = proc.stdout.strip()
    return 0.0 if text in ("", "N/A") else float(text)


class VideoPacket(NamedTuple):
    time_s: float
    is_key: bool
    content: tuple[str, str]  # size and checksum, which identify a packet wherever it is read


def _video_packets(path: str, input_args: tuple[str, ...] = (), output_args: tuple[str, ...] = ()) -> list[VideoPacket]:
    """The video packets a stream copy would write, with source timestamps."""
    proc = _run_subprocess(
        ["ffmpeg", "-hide_banner", "-nostdin", "-v", "error", "-fflags", "+genpts", *input_args, "-i", path,
         "-map", "0:v:0", "-c", "copy", "-copyts", "-avoid_negative_ts", "disabled", *output_args, "-f", "framecrc", "-"]
    )
    if proc.returncode != 0:
        raise RuntimeError(f"ffmpeg could not list video packets of {path}:\n{proc.stderr}")
    time_base = 0.0
    packets: list[VideoPacket] = []
    for line in proc.stdout.splitlines():
        if line.startswith("#tb 0:"):
            num, den = line.split(":", 1)[1].strip().split("/")
            time_base = int(num) / int(den)
        elif line and not line.startswith("#"):
            fields = [f.strip() for f in line.split(",")]
            # framecrc prints flags (F=...) only for packets that are not plain keyframes.
            is_key = not any(f.startswith("F=") for f in fields)
            packets.append(VideoPacket(int(fields[2]) * time_base, is_key, (fields[4], fields[5])))
    return packets


def _keyframe_packets(path: str, start_time: float) -> list[VideoPacket]:
    """Keyframes in time order, timed from the start of the file as -ss counts."""
    keys = [p._replace(time_s=round(max(0.0, p.time_s - start_time), 6)) for p in _video_packets(path) if p.is_key]
    return sorted(keys)


# Demuxers do not land exactly where asked: Matroska with B-frames needs a seek past the
# keyframe, and MPEG-TS/PS can skip to the next one. These are tried until one is right.
SEEK_NUDGES_S = (0.001, 0.15, -0.15, 0.3, 0.6, -0.5, -1.5, -5.0)


END_MARGIN_S = 0.001
MAX_MISSING_S = 1.0  # how much shorter than asked an output may be


def _seek_for_keyframe(path: str, start_time: float, keys: list[VideoPacket], wanted: int) -> tuple[float | None, float]:
    """
    Return (-ss value, time the copied video then starts at) for keys[wanted], or for the
    closest earlier keyframe that can be reached. None means copy from the beginning.
    """
    best: tuple[int, float | None] = (0, None)
    for nudge in SEEK_NUDGES_S:
        seek = max(0.0, keys[wanted].time_s + nudge)
        first = _video_packets(path, ("-ss", f"{seek:.6f}"), ("-frames:v", "1"))
        # Timestamps read after a seek can be off in MPEG-PS, so the packet is found by content.
        same = [i for i, key in enumerate(keys) if first and key.content == first[0].content]
        if not same:
            continue
        landed = min(same, key=lambda i: abs(keys[i].time_s - (first[0].time_s - start_time)))
        if best[0] < landed <= wanted:
            best = (landed, seek)
            if landed == wanted:
                break
    return best[1], keys[best[0]].time_s if best[1] is not None else 0.0


def align_clip_to_keyframes(
    path: str,
    *,
    start_s: float,
    end_s: float,
    start_keyframe_mode: str = "cover",
    end_keyframe_mode: str = "cover",
) -> KeyframeAlignedClip:
    req_start = max(0.0, float(start_s))
    req_end = max(req_start, float(end_s))
    duration_s = ffprobe_duration_seconds(path)
    if req_start >= duration_s:
        raise RuntimeError(f"Start {req_start:.3f}s is past the end of the video ({duration_s:.3f}s)")
    req_end = min(req_end, duration_s)
    start_time = ffprobe_start_time_seconds(path)
    keys = _keyframe_packets(path, start_time)
    keyframes = [key.time_s for key in keys]
    if not keyframes:
        raise RuntimeError(f"No video keyframes found in {path}")

    if req_start <= 0.0:
        wanted_start = 0.0
    elif start_keyframe_mode == "inside":
        wanted_start = next((t for t in keyframes if t >= req_start), duration_s)
    else:
        wanted_start = next((t for t in reversed(keyframes) if t <= req_start), 0.0)

    if req_end >= duration_s:
        remux_end = duration_s
    elif end_keyframe_mode == "inside":
        remux_end = next((t for t in reversed(keyframes) if t <= req_end), 0.0)
    else:
        remux_end = next((t for t in keyframes if t >= req_end), duration_s)
    remux_end = min(remux_end, duration_s)

    if remux_end <= wanted_start:
        raise RuntimeError(
            "No keyframe-safe content remains after applying "
            f"start_keyframe_mode={start_keyframe_mode!r}, end_keyframe_mode={end_keyframe_mode!r} "
            f"to requested clip {req_start:.3f}-{req_end:.3f}s"
        )
    seek_s, remux_start = (None, 0.0)
    wanted = bisect.bisect_right(keyframes, wanted_start) - 1
    if wanted > 0:
        seek_s, remux_start = _seek_for_keyframe(path, start_time, keys, wanted)
    return KeyframeAlignedClip(
        requested_start_s=req_start,
        requested_end_s=req_end,
        remux_start_s=remux_start,
        remux_end_s=remux_end,
        padded_head_s=max(0.0, req_start - remux_start),
        padded_tail_s=max(0.0, remux_end - req_end),
        seek_s=seek_s,
        to_end=remux_end >= duration_s,
    )


def remux_clip_lossless(input_path: str, output_path: str, **request) -> KeyframeAlignedClip:
    """Cut without re-encoding. request is what align_clip_to_keyframes takes."""
    input_path = str(input_path)
    output_path = str(output_path)
    os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
    aligned = align_clip_to_keyframes(input_path, **request)
    seek = [] if aligned.seek_s is None else ["-ss", f"{aligned.seek_s:.6f}"]
    # Without a margin, rounding lets in the keyframe at the end, which belongs to the next part.
    # A joined file can start its timestamps again, and then -to would stop at the first end.
    until = [] if aligned.to_end else ["-to", f"{aligned.remux_end_s - END_MARGIN_S:.6f}"]
    cmd = [
        "ffmpeg",
        "-hide_banner",
        "-nostdin",
        "-y",
        # MPEG program streams leave some timestamps out, which Matroska cannot store.
        "-fflags",
        "+genpts",
        *seek,
        *until,
        "-i",
        input_path,
        "-map",
        "0",
        "-c",
        "copy",
        "-avoid_negative_ts",
        "make_zero",
        output_path,
    ]
    proc = _run_subprocess(cmd)
    if proc.returncode != 0:
        raise RuntimeError(f"ffmpeg remux failed for {input_path}:\n{proc.stderr}")
    # ffmpeg reports success when it runs into a damaged part and stops.
    wanted_s, got_s = aligned.remux_end_s - aligned.remux_start_s, ffprobe_duration_seconds(output_path)
    if got_s < wanted_s - MAX_MISSING_S:
        raise RuntimeError(f"Only {got_s:.1f}s of {wanted_s:.1f}s could be read from {input_path}. It may be damaged.")
    return aligned


def concat_clips_lossless(input_paths: list[str], output_path: str) -> None:
    if not input_paths:
        raise ValueError("concat_clips_lossless requires at least one input path")
    os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="video_edit_concat_") as tmp_dir:
        list_path = Path(tmp_dir) / "concat_list.txt"
        with list_path.open("w", encoding="utf-8") as fh:
            for path in input_paths:
                safe_path = str(Path(path).resolve()).replace("'", "'\\''")
                fh.write(f"file '{safe_path}'\n")
        cmd = [
            "ffmpeg",
            "-hide_banner",
            "-nostdin",
            "-y",
            "-f",
            "concat",
            "-safe",
            "0",
            "-i",
            str(list_path),
            "-map",
            "0",
            "-c",
            "copy",
            output_path,
        ]
        proc = _run_subprocess(cmd)
        if proc.returncode != 0:
            raise RuntimeError(f"ffmpeg concat failed for {output_path}:\n{proc.stderr}")
