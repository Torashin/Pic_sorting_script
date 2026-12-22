"""What the date scan knows about one video while it works through it."""

from __future__ import annotations

import math
from dataclasses import dataclass, field

from audio_processing import ffprobe_duration_seconds
from dedupe.settings import (
    TIMESTAMP_BURST_ENABLE,
    TIMESTAMP_BURST_MAX_WINDOWS,
    TIMESTAMP_BURST_STEP_S,
    TIMESTAMP_BURST_WINDOW_S,
)
from dedupe.timestamps import summarize_osd_candidates


@dataclass
class StageProgress:
    """OCR batches of one file in the coarse or the burst pass."""
    submitted: int = 0
    done: int = 0
    submit_finished: bool = False

    @property
    def complete(self) -> bool:
        return self.submit_finished and self.done >= self.submitted


@dataclass
class FileScanState:
    path: str
    data: dict
    coarse_fps: float = 0.0
    burst_fps: float = 0.0
    coarse_target_frames: int = 0
    estimated_total_frames: int = 0
    scan_start_s: float = 0.0
    scan_end_s: float = 0.0
    scan_span_s: float = 0.0
    ready_for_io: bool = False
    queued_keys: set = field(default_factory=set)
    processed_keys: set = field(default_factory=set)
    candidates: list = field(default_factory=list)
    ocr_text_hits: int = 0
    coarse_text_hit_times: list = field(default_factory=list)
    stages: dict = field(default_factory=lambda: {"coarse": StageProgress(), "burst": StageProgress()})
    burst_windows: list = field(default_factory=list)
    burst_windows_used: int = 0
    burst_sampled_frames: int = 0
    failed: bool = False
    committed: bool = False

    @property
    def needs_burst(self) -> bool:
        return bool(self.data["burst_enabled"] and self.coarse_text_hit_times)

    @property
    def finished(self) -> bool:
        """Every frame the scan wants has been read and OCR'd, so the result can be cached."""
        if self.failed or not self.ready_for_io or not self.processed_keys:
            return False
        return self.stages["coarse"].complete and (not self.needs_burst or self.stages["burst"].complete)

    def merge(self, stage: str, rows: list[dict]) -> None:
        for row in rows:
            key = int(row.get("key", -1))
            if key < 0 or key in self.processed_keys:
                continue
            self.processed_keys.add(key)
            text_hit = bool(row.get("text_hit", False))
            if text_hit:
                self.ocr_text_hits += 1
            if stage == "coarse" and (text_hit or bool(row.get("burst_trigger", False))):
                self.coarse_text_hit_times.append(float(row.get("t_s", 0.0)))
            cand = row.get("candidate")
            if isinstance(cand, dict):
                self.candidates.append(cand)
            if stage == "burst":
                self.burst_sampled_frames += 1

    def build_data(self) -> dict:
        """The record to cache and report for this file."""
        data = dict(self.data)
        if self.failed:
            data["status"] = "scan_failed"
        if not self.ready_for_io:
            return data
        candidates = list(self.candidates)
        sampled_frames = len(self.processed_keys)
        data["sampled_frames"] = sampled_frames
        data["ocr_text_hits"] = self.ocr_text_hits
        data["osd_candidate_hits"] = len(candidates)
        data["candidates"] = candidates
        data["burst_windows_used"] = self.burst_windows_used
        data["burst_sampled_frames"] = self.burst_sampled_frames
        data.update(summarize_osd_candidates(candidates))
        if self.failed:
            pass
        elif sampled_frames <= 0:
            data["status"] = "no_samples"
        elif candidates:
            data["status"] = "ok"
        elif self.ocr_text_hits > 0:
            data["status"] = "ocr_text_no_date"
        else:
            data["status"] = "no_ocr_text"
        return data


def init_file_state(
    path: str,
    *,
    step_s: float,
    cached_trim: tuple[float, float] | None = None,
    cached_duration_s: float | None = None,
) -> FileScanState:
    """Work out what to scan in one video: its duration, trimmed span and frame rates."""
    data = {
        "duration_s": 0.0,
        "trim_head_s": 0.0,
        "trim_tail_s": 0.0,
        "scan_start_s": 0.0,
        "scan_end_s": 0.0,
        "scan_step_s": float(step_s),
        "sampled_frames": 0,
        "ocr_text_hits": 0,
        "osd_candidate_hits": 0,
        "status": "no_data",
        "candidates": [],
        "burst_enabled": bool(TIMESTAMP_BURST_ENABLE),
        "burst_windows_used": 0,
        "burst_sampled_frames": 0,
    }
    state = FileScanState(path, data, burst_fps=1.0 / max(1e-6, float(TIMESTAMP_BURST_STEP_S)))

    duration_s = float(cached_duration_s or 0.0)
    if duration_s <= 0.0:
        try:
            duration_s = float(ffprobe_duration_seconds(path))
        except Exception:
            duration_s = 0.0
    data["duration_s"] = round(max(0.0, duration_s), 1)
    if duration_s <= 0.0:
        data["status"] = "duration_unknown"
        return state

    # A fresh silencedetect costs minutes per file, so only trim bounds already cached are used.
    trim_head_s, trim_tail_s = cached_trim or (0.0, 0.0)
    trim_head_s = max(0.0, float(trim_head_s))
    trim_tail_s = max(0.0, float(trim_tail_s))
    scan_start_s = trim_head_s
    scan_end_s = max(scan_start_s, duration_s - trim_tail_s)
    scan_span_s = max(0.0, scan_end_s - scan_start_s)
    data["trim_head_s"] = round(trim_head_s, 1)
    data["trim_tail_s"] = round(trim_tail_s, 1)
    data["scan_start_s"] = round(scan_start_s, 1)
    data["scan_end_s"] = round(scan_end_s, 1)
    if scan_span_s <= 0.0:
        data["status"] = "empty_after_trim"
        return state

    step_eff = max(1.0, float(step_s))
    data["scan_step_s"] = round(step_eff, 1)
    data["status"] = "pending"
    state.coarse_fps = 1.0 / step_eff
    state.coarse_target_frames = max(1, int(math.floor(scan_span_s / step_eff)) + 1)
    state.estimated_total_frames = state.coarse_target_frames
    if TIMESTAMP_BURST_ENABLE:
        burst_window_s = max(0.5, float(TIMESTAMP_BURST_WINDOW_S), step_eff)
        burst_step_s = max(0.25, float(TIMESTAMP_BURST_STEP_S))
        frames_per_window = max(1, int(math.floor((2.0 * burst_window_s) / burst_step_s)) + 1)
        state.estimated_total_frames += max(1, int(TIMESTAMP_BURST_MAX_WINDOWS)) * frames_per_window
    state.scan_start_s = scan_start_s
    state.scan_end_s = scan_end_s
    state.scan_span_s = scan_span_s
    state.ready_for_io = True
    return state
