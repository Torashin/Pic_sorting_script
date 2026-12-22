"""Scan tapes for on-screen dates."""

from __future__ import annotations

import os
import time
from pathlib import Path

import pandas as pd

from dedupe.hash_store import VideoHashStore
from dedupe.report_files import export_excel, open_excel_file
from dedupe.settings import (
    EXTS,
    REPORTS_DIR,
    TIMESTAMP_BURST_ENABLE,
    TIMESTAMP_BURST_MAX_WINDOWS,
    TIMESTAMP_BURST_STEP_S,
    TIMESTAMP_BURST_WINDOW_S,
    TIMESTAMP_OCR_BATCH_FRAMES,
    TIMESTAMP_OCR_MAX_INFLIGHT_BATCHES,
    TIMESTAMP_SCAN_FRAME_H,
    TIMESTAMP_SCAN_FRAME_W,
    TIMESTAMP_SCAN_STEP_S,
    TIMESTAMP_SCAN_WORKERS,
    TIMESTAMP_SCAN_WORKERS_AUTO_MAX,
)
from dedupe.text import format_duration_auto
from dedupe.timestamp_pipeline import ScanProgress, ScanSettings, TimestampPipeline
from dedupe.timestamps import timestamp_scan_row_from_data


def scan_video_timestamps(
    directories: list[str],
    *,
    report_path: str = os.path.join(REPORTS_DIR, "dedupe_timestamps.xlsx"),
    export_report: bool = True,
    open_report: bool = False,
    step_s: float = TIMESTAMP_SCAN_STEP_S,
    frame_w: int = TIMESTAMP_SCAN_FRAME_W,
    frame_h: int = TIMESTAMP_SCAN_FRAME_H,
    timestamp_workers: int = TIMESTAMP_SCAN_WORKERS,
) -> pd.DataFrame:
    """
    Optional OSD date scan:
      - Samples frames across each trimmed video.
      - OCRs camcorder timestamp overlay (bottom-right).
      - Produces per-file chronological month-year range for naming workflow.
    """
    t0 = time.time()
    print(f"[scan_timestamps] Start {time.strftime('%H:%M:%S')}", flush=True)

    all_tasks = _collect_tasks(directories)
    total = len(all_tasks)
    if total == 0:
        print("[scan_timestamps] No videos found.", flush=True)
        return pd.DataFrame()

    settings = _pipeline_settings(timestamp_workers, step_s, frame_w, frame_h)
    vhs = VideoHashStore()
    scan_args = {"step_s": step_s, "frame_w": frame_w, "frame_h": frame_h}

    print(f"[stage] inspecting timestamp cache for {total} file(s)", flush=True)
    cache_hit_tasks: list[tuple[str, int]] = []
    compute_tasks: list[tuple[str, int]] = []
    miss_reasons: dict[str, int] = {}
    for path, fid in all_tasks:
        plan = vhs.inspect_timestamp_cache(path, **scan_args)
        if plan["cache_hit"]:
            cache_hit_tasks.append((path, fid))
        else:
            compute_tasks.append((path, fid))
            reason = str(plan["cache_miss_reason"] or "unknown")
            miss_reasons[reason] = miss_reasons.get(reason, 0) + 1
    reasons = ", ".join(f"{k}={miss_reasons[k]}" for k in sorted(miss_reasons))
    print(f"[timestamp-cache] plan: cached={len(cache_hit_tasks)}, to_compute={len(compute_tasks)}", flush=True)
    if reasons:
        print(f"[timestamp-cache] plan reasons: {reasons}", flush=True)

    progress = ScanProgress(total)
    rows: list[dict] = []
    for path, fid in cache_hit_tasks:
        data = vhs.get_timestamp_scan(path, **scan_args)["data"]
        rows.append(timestamp_scan_row_from_data(path, fid, data))
        progress.file_done()

    pipeline = None
    if compute_tasks:
        pipeline = TimestampPipeline(vhs, settings, progress)
        rows.extend(pipeline.run(compute_tasks))

    vhs.save_if_dirty()
    print(f"[timestamp-cache] actual: hits={len(cache_hit_tasks)}, rebuilt={len(compute_tasks)}", flush=True)
    if reasons:
        print(f"[timestamp-cache] rebuild reasons: {reasons}", flush=True)
    if pipeline:
        pipeline.print_profile()

    df = pd.DataFrame(rows).sort_values(by=["folder_id", "file_path"], ascending=[True, True]).reset_index(drop=True)
    done_in = f"[scan_timestamps] Done in {format_duration_auto(time.time()-t0)} - {len(df)} file(s)"
    if export_report:
        export_excel(df, report_path)
        print(f"{done_in} written to {report_path}", flush=True)
        if open_report:
            open_excel_file(report_path)
    else:
        print(f"{done_in} scanned", flush=True)
    return df


def _collect_tasks(directories: list[str]) -> list[tuple[str, int]]:
    from funcs import get_list_of_files  # local import avoids circularity

    tasks: list[tuple[str, int]] = []
    for fid, folder in enumerate(directories):
        all_files = get_list_of_files(folder)
        print(f"[scan_timestamps] Folder {fid}: {folder} -> {len(all_files)} files", flush=True)
        video_paths = [f for f in all_files
                       if Path(f).suffix.lower() in EXTS
                       and '_gsdata_' not in f
                       and not Path(f).name.startswith("._")]
        print(f"[scan_timestamps]   -> {len(video_paths)} video files", flush=True)
        tasks.extend((p, fid) for p in video_paths)
    return tasks


def _pipeline_settings(workers: int, step_s: float, frame_w: int, frame_h: int) -> ScanSettings:
    if workers <= 0:
        auto_workers = max(1, (os.cpu_count() or 1) - 1)
        workers = min(auto_workers, max(1, int(TIMESTAMP_SCAN_WORKERS_AUTO_MAX)))
    workers = int(workers)
    print(f"[timestamps] workers: {workers}", flush=True)
    print(
        f"[timestamps] sampling: coarse_step={float(step_s):.1f}s, full-span=on, "
        f"burst={'on' if TIMESTAMP_BURST_ENABLE else 'off'} "
        f"(window={float(TIMESTAMP_BURST_WINDOW_S):.1f}s, step={float(TIMESTAMP_BURST_STEP_S):.1f}s, "
        f"max_windows={int(TIMESTAMP_BURST_MAX_WINDOWS)})",
        flush=True,
    )
    max_inflight = int(TIMESTAMP_OCR_MAX_INFLIGHT_BATCHES)
    if max_inflight <= 0:
        max_inflight = max(2, workers * 2)
    batch_frames = int(TIMESTAMP_OCR_BATCH_FRAMES)
    batch_mode = "manual"
    if batch_frames <= 0:
        # Keep total queued OCR frames in a moderate range so we amortize task
        # overhead without letting memory/latency balloon.
        target_inflight_frames = max(128, min(256, workers * 16))
        batch_frames = max(8, min(24, int(round(target_inflight_frames / max_inflight))))
        batch_mode = "auto"
    print(
        f"[timestamps] pipeline: io_worker=1 (sequential), cpu_workers={workers}, "
        f"ocr_batch_frames={batch_frames} ({batch_mode}), max_inflight_batches={max_inflight}",
        flush=True,
    )
    return ScanSettings(step_s, frame_w, frame_h, workers, batch_frames, max_inflight)
