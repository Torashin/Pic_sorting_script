"""Scan tapes for on-screen dates."""

from __future__ import annotations

import os
import time
import concurrent.futures
from pathlib import Path

import numpy as np
import pandas as pd

from dedupe.frames import stream_bgr_frames_ffmpeg
from dedupe.hash_store import VideoHashStore
from dedupe.report_files import export_excel, open_excel_file
from dedupe.settings import (
    CACHE_AUTOSAVE_SECONDS,
    EXTS,
    REPORTS_DIR,
    TIMESTAMP_BURST_DRAIN_EVERY_WINDOWS,
    TIMESTAMP_BURST_ENABLE,
    TIMESTAMP_BURST_MAX_WINDOWS,
    TIMESTAMP_BURST_STEP_S,
    TIMESTAMP_BURST_WINDOW_S,
    TIMESTAMP_OCR_BATCH_FRAMES,
    TIMESTAMP_OCR_MAX_INFLIGHT_BATCHES,
    TIMESTAMP_PROGRESS_FILE_TICK,
    TIMESTAMP_PROGRESS_HEARTBEAT_S,
    TIMESTAMP_SCAN_FRAME_H,
    TIMESTAMP_SCAN_FRAME_W,
    TIMESTAMP_SCAN_STEP_S,
    TIMESTAMP_SCAN_WORKERS,
    TIMESTAMP_SCAN_WORKERS_AUTO_MAX,
)
from dedupe.text import format_duration_auto
from dedupe.timestamps import (
    build_timestamp_burst_windows,
    init_timestamp_scan_state,
    summarize_osd_candidates,
    timestamp_ocr_batch_worker,
    timestamp_scan_row_from_data,
)

try:
    from camcorder_timestamp_ocr import (
        _winrt_ocr_text as _osd_ocr_text,
        _timestamp_roi_tophat as _osd_roi_tophat,
        _roi_likely_has_timestamp_text as _osd_roi_has_timestamp_like_text,
        _extract_month as _osd_extract_month,
        _extract_year as _osd_extract_year,
        _extract_day as _osd_extract_day,
        _extract_time as _osd_extract_time,
    )
except Exception:
    _osd_ocr_text = None
    _osd_roi_tophat = None
    _osd_roi_has_timestamp_like_text = None
    _osd_extract_month = None
    _osd_extract_year = None
    _osd_extract_day = None
    _osd_extract_time = None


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
    force: bool = False,
) -> pd.DataFrame:
    """
    Optional OSD date scan:
      - Samples frames across each trimmed video.
      - OCRs camcorder timestamp overlay (bottom-right).
      - Produces per-file chronological month-year range for naming workflow.
    """
    t0 = time.time()
    print(f"[scan_timestamps] Start {time.strftime('%H:%M:%S')}", flush=True)
    if _osd_ocr_text is None or _osd_roi_tophat is None:
        print("[scan_timestamps] OCR helpers unavailable; returning empty report.", flush=True)
        return pd.DataFrame()

    from funcs import get_list_of_files  # local import avoids circularity

    all_tasks: list[tuple[str, int]] = []
    for fid, folder in enumerate(directories):
        all_files = get_list_of_files(folder)
        print(f"[scan_timestamps] Folder {fid}: {folder} -> {len(all_files)} files", flush=True)
        video_paths = [f for f in all_files
                       if Path(f).suffix.lower() in EXTS
                       and '_gsdata_' not in f
                       and not Path(f).name.startswith("._")]
        print(f"[scan_timestamps]   -> {len(video_paths)} video files", flush=True)
        all_tasks.extend((p, fid) for p in video_paths)

    total = len(all_tasks)
    if total == 0:
        print("[scan_timestamps] No videos found.", flush=True)
        return pd.DataFrame()

    if timestamp_workers <= 0:
        auto_workers = max(1, (os.cpu_count() or 1) - 1)
        timestamp_workers = min(auto_workers, max(1, int(TIMESTAMP_SCAN_WORKERS_AUTO_MAX)))
    print(f"[timestamps] workers: {int(timestamp_workers)}", flush=True)
    print(
        f"[timestamps] sampling: coarse_step={float(step_s):.1f}s, full-span=on, "
        f"burst={'on' if TIMESTAMP_BURST_ENABLE else 'off'} "
        f"(window={float(TIMESTAMP_BURST_WINDOW_S):.1f}s, step={float(TIMESTAMP_BURST_STEP_S):.1f}s, "
        f"max_windows={int(TIMESTAMP_BURST_MAX_WINDOWS)})",
        flush=True,
    )
    max_inflight_batches = int(TIMESTAMP_OCR_MAX_INFLIGHT_BATCHES)
    if max_inflight_batches <= 0:
        max_inflight_batches = max(2, int(timestamp_workers) * 2)
    if int(TIMESTAMP_OCR_BATCH_FRAMES) <= 0:
        # Keep total queued OCR frames in a moderate range so we amortize task
        # overhead without letting memory/latency balloon.
        target_inflight_frames = max(128, min(256, int(timestamp_workers) * 16))
        batch_frames = max(8, min(24, int(round(target_inflight_frames / max(1, max_inflight_batches)))))
        batch_mode = "auto"
    else:
        batch_frames = max(1, int(TIMESTAMP_OCR_BATCH_FRAMES))
        batch_mode = "manual"
    print(
        f"[timestamps] pipeline: io_worker=1 (sequential), cpu_workers={int(timestamp_workers)}, "
        f"ocr_batch_frames={batch_frames} ({batch_mode}), max_inflight_batches={max_inflight_batches}",
        flush=True,
    )

    vhs = VideoHashStore()
    print(f"[stage] inspecting timestamp cache for {total} file(s)", flush=True)
    planned_hits = 0
    planned_miss_reasons: dict[str, int] = {}
    cache_hit_tasks: list[tuple[str, int]] = []
    compute_tasks: list[tuple[str, int]] = []
    for path, fid in all_tasks:
        plan = vhs.inspect_timestamp_cache(
            path,
            step_s=step_s,
            frame_w=frame_w,
            frame_h=frame_h,
            force=force,
        )
        if plan.get("cache_hit"):
            planned_hits += 1
            cache_hit_tasks.append((path, fid))
        else:
            compute_tasks.append((path, fid))
            reason = str(plan.get("cache_miss_reason") or "unknown")
            planned_miss_reasons[reason] = planned_miss_reasons.get(reason, 0) + 1
    planned_compute = len(compute_tasks)
    print(f"[timestamp-cache] plan: cached={planned_hits}, to_compute={planned_compute}", flush=True)
    if planned_miss_reasons:
        reasons = ", ".join(f"{k}={planned_miss_reasons[k]}" for k in sorted(planned_miss_reasons))
        print(f"[timestamp-cache] plan reasons: {reasons}", flush=True)

    rows: list[dict] = []
    done = 0
    cache_hits = 0
    scan_t0 = time.time()
    tick = max(1, total // 10)
    last_status_t = scan_t0
    next_cache_save_t = scan_t0 + float(CACHE_AUTOSAVE_SECONDS)

    # 1) Load cached entries quickly (single-threaded, safe cache access).
    for path, fid in cache_hit_tasks:
        result = vhs.get_timestamp_scan(
            path,
            step_s=step_s,
            frame_w=frame_w,
            frame_h=frame_h,
            force=False,
        )
        data = result.get("data", {}) if isinstance(result.get("data", {}), dict) else {}
        rows.append(timestamp_scan_row_from_data(path, fid, data))
        cache_hits += 1
        done += 1
        now = time.time()
        if (done % tick == 0) or (done == total) or ((now - last_status_t) >= 10.0):
            elapsed = now - scan_t0
            avg = elapsed / done if done else 0.0
            eta = max(0.0, (total - done) * avg)
            pct = int(round(100 * done / total))
            print(
                f"[progress] timestamp scan {done}/{total} ({pct}%) - "
                f"{format_duration_auto(elapsed)} elapsed - ETA {format_duration_auto(eta)}",
                flush=True,
            )
            last_status_t = now

    # 2) Compute cache misses via two-stage pipeline:
    #    stage A: one sequential I/O producer (video frame reads)
    #    stage B: parallel OCR consumers (CPU-heavy parsing)
    if compute_tasks:
        states: dict[str, dict] = {}
        compute_order: list[tuple[str, int]] = []
        prep_total = int(len(compute_tasks))
        prep_t0 = time.time()
        prep_last_status_t = prep_t0
        prep_tick = max(1, prep_total // 10)
        heartbeat_s = max(1.0, float(TIMESTAMP_PROGRESS_HEARTBEAT_S))
        file_tick_stage = max(1, int(TIMESTAMP_PROGRESS_FILE_TICK))
        prep_done = 0
        ready_paths: list[str] = []
        coarse_files_total = 0
        burst_files_budget_total = 0
        estimated_frame_total = 0
        burst_files_with_windows = 0

        def _record_prepared_state(idx: int, path: str, fid: int, st: dict) -> None:
            nonlocal prep_done, prep_last_status_t, coarse_files_total, burst_files_budget_total, estimated_frame_total
            st["fid"] = int(fid)
            states[path] = st
            compute_order.append((path, int(fid)))
            prep_done += 1
            if bool(st.get("ready_for_io", False)):
                ready_paths.append(path)
                coarse_files_total += 1
                estimated_frame_total += int(st.get("estimated_total_frames", 0) or 0)
                if bool(st["data"].get("burst_enabled", False)):
                    burst_files_budget_total += 1
            now = time.time()
            if (idx % prep_tick == 0) or (idx == prep_total) or ((now - prep_last_status_t) >= heartbeat_s):
                elapsed = now - prep_t0
                avg = elapsed / prep_done if prep_done else 0.0
                eta = max(0.0, (prep_total - prep_done) * avg)
                pct = int(round(100 * prep_done / prep_total)) if prep_total else 100
                print(
                    f"[progress] timestamp state prep {prep_done}/{prep_total} ({pct}%) - "
                    f"{format_duration_auto(elapsed)} elapsed - ETA {format_duration_auto(eta)}",
                    flush=True,
                )
                prep_last_status_t = now

        stage_stats = {
            "coarse": {
                "files_read": 0,
                "batches_submitted": 0,
                "batches_done": 0,
                "frames_enqueued": 0,
                "io_time_s": 0.0,
                "backpressure_wait_s": 0.0,
                "ocr_time_s": 0.0,
                "ocr_frames": 0,
                "ocr_text_hits": 0,
                "ocr_candidate_hits": 0,
            },
            "burst": {
                "files_read": 0,
                "batches_submitted": 0,
                "batches_done": 0,
                "frames_enqueued": 0,
                "io_time_s": 0.0,
                "backpressure_wait_s": 0.0,
                "ocr_time_s": 0.0,
                "ocr_frames": 0,
                "ocr_text_hits": 0,
                "ocr_candidate_hits": 0,
            },
        }
        active_stage = "coarse"
        pending: dict[concurrent.futures.Future, tuple[str, str]] = {}
        last_stage_status_t = time.time()
        pending_highwater = 0
        idle_wait_s = 0.0

        def _print_overall_progress(now_t: float) -> None:
            nonlocal last_status_t
            elapsed = now_t - scan_t0
            avg = elapsed / done if done else 0.0
            eta = max(0.0, (total - done) * avg)
            pct = int(round(100 * done / total)) if total else 100
            print(
                f"[progress] timestamp scan {done}/{total} ({pct}%) - "
                f"{format_duration_auto(elapsed)} elapsed - ETA {format_duration_auto(eta)}",
                flush=True,
            )
            last_status_t = now_t

        def _print_stage_heartbeat(now_t: float) -> None:
            nonlocal last_stage_status_t
            if (now_t - last_stage_status_t) < heartbeat_s:
                return
            c = stage_stats["coarse"]
            b = stage_stats["burst"]
            processed_frames = int(sum(len(states[p]["processed_keys"]) for p in ready_paths)) if ready_paths else 0
            prep_pct = (100.0 * prep_done / prep_total) if prep_total > 0 else 100.0
            coarse_ready = max(int(coarse_files_total), int(c["files_read"]))
            burst_den = burst_files_with_windows if burst_files_with_windows > 0 else burst_files_budget_total
            burst_pct = (100.0 * b["files_read"] / burst_den) if burst_den > 0 else 100.0
            print(
                f"[pipeline] stage={active_stage} "
                f"| prep={prep_done}/{prep_total} ({prep_pct:.1f}%) "
                f"| frames={processed_frames}"
                f"{f'/{estimated_frame_total}' if estimated_frame_total > 0 else ''} "
                f"| coarse={c['files_read']}/{coarse_ready} "
                f"| burst={b['files_read']}/{burst_den} ({burst_pct:.1f}%) "
                f"| pending={len(pending)} "
                f"| io={format_duration_auto(c['io_time_s'] + b['io_time_s'])} "
                f"| ocr={format_duration_auto(c['ocr_time_s'] + b['ocr_time_s'])}",
                flush=True,
            )
            last_stage_status_t = now_t

        def _merge_batch(path_key: str, stage_name: str, batch_rows: list[dict]) -> None:
            st = states[path_key]
            for row in batch_rows:
                key = int(row.get("key", -1))
                if key < 0 or key in st["processed_keys"]:
                    continue
                st["processed_keys"].add(key)
                if bool(row.get("text_hit", False)):
                    st["ocr_text_hits"] += 1
                if stage_name == "coarse" and (bool(row.get("text_hit", False)) or bool(row.get("burst_trigger", False))):
                    st["coarse_text_hit_times"].append(float(row.get("t_s", 0.0)))
                cand = row.get("candidate")
                if isinstance(cand, dict):
                    st["candidates"].append(cand)
                if stage_name == "burst":
                    st["burst_sampled_frames"] += 1

        def _build_timestamp_state_data(st: dict) -> dict:
            data = dict(st["data"])
            if st.get("ready_for_io", False):
                candidates = list(st["candidates"])
                sampled_frames = int(len(st["processed_keys"]))
                ocr_text_hits = int(st["ocr_text_hits"])
                data["sampled_frames"] = sampled_frames
                data["ocr_text_hits"] = ocr_text_hits
                data["osd_candidate_hits"] = int(len(candidates))
                data["candidates"] = candidates
                data["burst_windows_used"] = int(st["burst_windows_used"])
                data["burst_sampled_frames"] = int(st["burst_sampled_frames"])
                data.update(summarize_osd_candidates(candidates))
                if sampled_frames <= 0:
                    data["status"] = "no_samples"
                elif len(candidates) > 0:
                    data["status"] = "ok"
                elif ocr_text_hits > 0:
                    data["status"] = "ocr_text_no_date"
                else:
                    data["status"] = "no_ocr_text"
            return data

        def _commit_timestamp_state(path_key: str, *, stage_name: str) -> None:
            nonlocal next_cache_save_t
            st = states[path_key]
            fid = int(st.get("fid", -1))
            if fid < 0:
                return
            if stage_name == "coarse":
                if bool(st.get("coarse_committed", False)):
                    return
                st["coarse_committed"] = True
            elif stage_name == "burst":
                if bool(st.get("burst_committed", False)):
                    return
                st["burst_committed"] = True
            else:
                return
            data = _build_timestamp_state_data(st)
            vhs.put_timestamp_scan(
                path_key,
                data=data,
                step_s=step_s,
                frame_w=frame_w,
                frame_h=frame_h,
            )
            vhs.save_if_dirty()
            next_cache_save_t = time.time() + float(CACHE_AUTOSAVE_SECONDS)

        def _maybe_commit_completed_stage(path_key: str, stage_name: str) -> None:
            st = states[path_key]
            if not st.get("ready_for_io", False):
                return
            if stage_name == "coarse":
                if bool(st.get("coarse_submit_finished", False)) and int(st.get("coarse_done_batches", 0)) >= int(st.get("coarse_submitted_batches", 0)):
                    _commit_timestamp_state(path_key, stage_name="coarse")
            elif stage_name == "burst":
                if bool(st.get("burst_submit_finished", False)) and int(st.get("burst_done_batches", 0)) >= int(st.get("burst_submitted_batches", 0)):
                    _commit_timestamp_state(path_key, stage_name="burst")

        def _drain_completed(*, wait_all: bool = False, timeout_s: float = 10.0) -> None:
            nonlocal next_cache_save_t, idle_wait_s
            if not pending:
                return

            if wait_all:
                completed = list(pending.keys())
            else:
                wait_t0 = time.time()
                done_set, _ = concurrent.futures.wait(
                    list(pending.keys()),
                    timeout=float(timeout_s),
                    return_when=concurrent.futures.FIRST_COMPLETED,
                )
                wait_elapsed = max(0.0, time.time() - wait_t0)
                completed = list(done_set)
                now_t = time.time()
                if not completed:
                    idle_wait_s += wait_elapsed
                    _print_stage_heartbeat(now_t)
                    if now_t >= next_cache_save_t:
                        vhs.save_if_dirty()
                        next_cache_save_t = now_t + float(CACHE_AUTOSAVE_SECONDS)
                    return

            for fut in completed:
                path_key, stage_name = pending.pop(fut)
                try:
                    _path_ret, _stage_ret, rows_batch, batch_stats = fut.result()
                except Exception as e:
                    print(f"[warn] timestamp OCR batch failed ({Path(path_key).name}): {e}", flush=True)
                    rows_batch = []
                    batch_stats = {"elapsed_s": 0.0, "frame_count": 0, "text_hits": 0, "candidate_hits": 0}
                _merge_batch(path_key, stage_name, rows_batch)
                st = states[path_key]
                st[f"{stage_name}_done_batches"] = int(st.get(f"{stage_name}_done_batches", 0)) + 1
                stage_stats[stage_name]["batches_done"] += 1
                stage_stats[stage_name]["ocr_time_s"] += float(batch_stats.get("elapsed_s", 0.0) or 0.0)
                stage_stats[stage_name]["ocr_frames"] += int(batch_stats.get("frame_count", 0) or 0)
                stage_stats[stage_name]["ocr_text_hits"] += int(batch_stats.get("text_hits", 0) or 0)
                stage_stats[stage_name]["ocr_candidate_hits"] += int(batch_stats.get("candidate_hits", 0) or 0)
                _maybe_commit_completed_stage(path_key, stage_name)

            now_t = time.time()
            _print_stage_heartbeat(now_t)
            if now_t >= next_cache_save_t:
                vhs.save_if_dirty()
                next_cache_save_t = now_t + float(CACHE_AUTOSAVE_SECONDS)

        def _submit_batch(exec_pool, path_key: str, stage_name: str, frames_batch: list[tuple[float, np.ndarray]]) -> None:
            nonlocal pending_highwater
            if not frames_batch:
                return
            st = states[path_key]
            fut = exec_pool.submit(timestamp_ocr_batch_worker, (path_key, stage_name, frames_batch))
            pending[fut] = (path_key, stage_name)
            st[f"{stage_name}_submitted_batches"] = int(st.get(f"{stage_name}_submitted_batches", 0)) + 1
            stage_stats[stage_name]["batches_submitted"] += 1
            pending_highwater = max(int(pending_highwater), int(len(pending)))

        def _queue_stage_frames(
            exec_pool,
            path_key: str,
            stage_name: str,
            *,
            start_s_local: float,
            duration_s_local: float,
            fps_local: float,
            limit_new_frames: int | None,
        ) -> int:
            if duration_s_local <= 0.0:
                return 0
            st = states[path_key]
            queued_before = len(st["queued_keys"])
            batch: list[tuple[float, np.ndarray]] = []
            io_t0 = time.time()
            backpressure_wait_s_local = 0.0
            for t_s, frame_bgr in stream_bgr_frames_ffmpeg(
                path_key,
                start_s_local,
                duration_s_local,
                fps=fps_local,
                w=frame_w,
                h=frame_h,
            ):
                key = int(round(float(t_s) * 10.0))
                if key in st["queued_keys"]:
                    continue
                st["queued_keys"].add(key)
                batch.append((float(t_s), frame_bgr))
                if len(batch) >= batch_frames:
                    _submit_batch(exec_pool, path_key, stage_name, batch)
                    batch = []
                while len(pending) >= max_inflight_batches:
                    bp_t0 = time.time()
                    _drain_completed(wait_all=False)
                    backpressure_wait_s_local += max(0.0, time.time() - bp_t0)
                queued_now = len(st["queued_keys"]) - queued_before
                if (limit_new_frames is not None) and queued_now >= int(limit_new_frames):
                    break
            if batch:
                _submit_batch(exec_pool, path_key, stage_name, batch)
            queued_added = max(0, len(st["queued_keys"]) - queued_before)
            io_elapsed = max(0.0, time.time() - io_t0)
            stage_stats[stage_name]["frames_enqueued"] += int(queued_added)
            stage_stats[stage_name]["backpressure_wait_s"] += float(backpressure_wait_s_local)
            stage_stats[stage_name]["io_time_s"] += max(0.0, float(io_elapsed) - float(backpressure_wait_s_local))
            return queued_added

        cpu_workers = max(1, int(timestamp_workers))
        interrupted = False
        with concurrent.futures.ThreadPoolExecutor(max_workers=cpu_workers) as exec_pool, concurrent.futures.ThreadPoolExecutor(max_workers=1) as prep_pool:
            prep_iter = iter(enumerate(compute_tasks, 1))
            prep_future: concurrent.futures.Future | None = None
            prep_meta: tuple[int, str, int] | None = None

            def _submit_next_prep() -> None:
                nonlocal prep_future, prep_meta
                try:
                    idx, (path, fid) = next(prep_iter)
                except StopIteration:
                    prep_future = None
                    prep_meta = None
                    return
                if idx == 1 or idx == prep_total or (idx % file_tick_stage) == 0:
                    print(f"[pipeline] state prep file {idx}/{prep_total}: {Path(path).name}", flush=True)
                prep_meta = (int(idx), str(path), int(fid))
                cached_trim, cached_duration_s, _trim_source = vhs.get_cached_trim_bounds(path)
                prep_future = prep_pool.submit(
                    init_timestamp_scan_state,
                    path,
                    step_s=step_s,
                    cached_trim=cached_trim,
                    cached_duration_s=cached_duration_s,
                )

            active_stage = "coarse"
            print("[stage] timestamp pipeline: streaming state prep + coarse read -> OCR queue", flush=True)
            try:
                _submit_next_prep()
                while prep_future is not None:
                    if not prep_future.done():
                        if pending:
                            _drain_completed(wait_all=False)
                        else:
                            wait_t0 = time.time()
                            try:
                                prep_future.result(timeout=heartbeat_s)
                            except concurrent.futures.TimeoutError:
                                idle_wait_s += max(0.0, time.time() - wait_t0)
                                now_t = time.time()
                                _print_stage_heartbeat(now_t)
                                if now_t >= next_cache_save_t:
                                    vhs.save_if_dirty()
                                    next_cache_save_t = now_t + float(CACHE_AUTOSAVE_SECONDS)
                                continue

                    if prep_meta is None:
                        break
                    idx, path, fid = prep_meta
                    st = prep_future.result()
                    _record_prepared_state(idx, path, fid, st)
                    _submit_next_prep()
                    if not st.get("ready_for_io", False):
                        continue
                    stage_stats["coarse"]["files_read"] += 1
                    coarse_read_n = int(stage_stats["coarse"]["files_read"])
                    if coarse_read_n == 1 or (coarse_read_n % file_tick_stage) == 0 or prep_done == prep_total:
                        print(
                            f"[pipeline] coarse read file {coarse_read_n}/{max(coarse_files_total, coarse_read_n)}: {Path(path).name}",
                            flush=True,
                        )
                    _queue_stage_frames(
                        exec_pool,
                        path,
                        "coarse",
                        start_s_local=float(st["scan_start_s"]),
                        duration_s_local=float(st["scan_span_s"]),
                        fps_local=float(st["coarse_fps"]),
                        limit_new_frames=int(st["coarse_target_frames"]),
                    )
                    st["coarse_submit_finished"] = True
                    _maybe_commit_completed_stage(path, "coarse")
                    _drain_completed(wait_all=False)
                _drain_completed(wait_all=True)

                # Build burst windows from coarse text hits.
                for path, _fid in compute_order:
                    st = states[path]
                    if not st.get("ready_for_io", False):
                        continue
                    if not bool(st["data"].get("burst_enabled", False)):
                        continue
                    hits = sorted(set(round(float(t), 1) for t in st["coarse_text_hit_times"]))
                    if not hits:
                        continue
                    windows = build_timestamp_burst_windows(
                        hits,
                        scan_start_s=float(st["scan_start_s"]),
                        scan_end_s=float(st["scan_end_s"]),
                        coarse_step_s=float(st["data"].get("scan_step_s", step_s) or step_s),
                    )
                    st["burst_windows"] = windows
                    if windows:
                        burst_files_with_windows += 1

                # Phase B: burst scan windows (single sequential reader, queued OCR).
                active_stage = "burst"
                print("[stage] timestamp pipeline: burst read -> OCR queue", flush=True)
                for path, _fid in compute_order:
                    st = states[path]
                    if not st.get("ready_for_io", False):
                        continue
                    windows = st.get("burst_windows", [])
                    if not windows:
                        continue
                    stage_stats["burst"]["files_read"] += 1
                    burst_den = burst_files_with_windows if burst_files_with_windows > 0 else burst_files_budget_total
                    burst_read_n = int(stage_stats["burst"]["files_read"])
                    if (
                        burst_read_n == 1
                        or burst_read_n == burst_den
                        or (burst_read_n % file_tick_stage) == 0
                    ):
                        print(
                            f"[pipeline] burst read file {burst_read_n}/{burst_den}: {Path(path).name}",
                            flush=True,
                        )
                    windows_since_drain = 0
                    for lo, hi in windows:
                        before = len(st["queued_keys"])
                        _queue_stage_frames(
                            exec_pool,
                            path,
                            "burst",
                            start_s_local=float(lo),
                            duration_s_local=max(0.0, float(hi) - float(lo)),
                            fps_local=float(st["burst_fps"]),
                            limit_new_frames=None,
                        )
                        added = max(0, len(st["queued_keys"]) - before)
                        if added > 0:
                            st["burst_windows_used"] += 1
                        windows_since_drain += 1
                        if windows_since_drain >= max(1, int(TIMESTAMP_BURST_DRAIN_EVERY_WINDOWS)):
                            _drain_completed(wait_all=False)
                            windows_since_drain = 0
                    st["burst_submit_finished"] = True
                    _maybe_commit_completed_stage(path, "burst")
                    _drain_completed(wait_all=False)
                _drain_completed(wait_all=True)
            except KeyboardInterrupt:
                interrupted = True
                print("[scan_timestamps] Interrupt received - saving completed timestamp progress.", flush=True)
                _drain_completed(wait_all=False, timeout_s=0.0)
                for path, _fid in compute_order:
                    _maybe_commit_completed_stage(path, "coarse")
                    _maybe_commit_completed_stage(path, "burst")

        # Finalize each rebuilt file and save to cache/report.
        for path, fid in compute_order:
            st = states[path]
            data = _build_timestamp_state_data(st)

            vhs.put_timestamp_scan(
                path,
                data=data,
                step_s=step_s,
                frame_w=frame_w,
                frame_h=frame_h,
            )
            rows.append(timestamp_scan_row_from_data(path, int(fid), data))
            done += 1
            now = time.time()
            if (done % tick == 0) or (done == total) or ((now - last_status_t) >= 10.0):
                _print_overall_progress(now)
            if now >= next_cache_save_t:
                vhs.save_if_dirty()
                next_cache_save_t = now + float(CACHE_AUTOSAVE_SECONDS)

    vhs.save_if_dirty()
    rebuilt = int(len(compute_tasks))
    print(f"[timestamp-cache] actual: hits={cache_hits}, rebuilt={rebuilt}", flush=True)
    if planned_miss_reasons:
        reasons = ", ".join(f"{k}={planned_miss_reasons[k]}" for k in sorted(planned_miss_reasons))
        print(f"[timestamp-cache] rebuild reasons: {reasons}", flush=True)
    if compute_tasks:
        c = stage_stats["coarse"]
        b = stage_stats["burst"]
        total_io_s = float(c["io_time_s"] + b["io_time_s"])
        total_ocr_s = float(c["ocr_time_s"] + b["ocr_time_s"])
        total_bp_s = float(c["backpressure_wait_s"] + b["backpressure_wait_s"])
        total_ocr_frames = int(c["ocr_frames"] + b["ocr_frames"])
        avg_ocr_ms = (1000.0 * total_ocr_s / total_ocr_frames) if total_ocr_frames > 0 else 0.0
        print(
            "[timestamps] profile: "
            f"io={format_duration_auto(total_io_s)} "
            f"(coarse={format_duration_auto(c['io_time_s'])}, burst={format_duration_auto(b['io_time_s'])}) | "
            f"ocr_batch_wall={format_duration_auto(total_ocr_s)} "
            f"(frames={total_ocr_frames}, avg={avg_ocr_ms:.1f}ms/frame) | "
            f"backpressure_wait={format_duration_auto(total_bp_s)} | "
            f"idle_wait={format_duration_auto(idle_wait_s)} | "
            f"pending_highwater={int(pending_highwater)}",
            flush=True,
        )

    df = pd.DataFrame(rows).sort_values(by=["folder_id", "file_path"], ascending=[True, True]).reset_index(drop=True)
    if export_report:
        export_excel(df, report_path)
        print(
            f"[scan_timestamps] Done in {format_duration_auto(time.time()-t0)} - "
            f"{len(df)} file(s) written to {report_path}",
            flush=True,
        )
        if open_report:
            open_excel_file(report_path)
    else:
        print(
            f"[scan_timestamps] Done in {format_duration_auto(time.time()-t0)} - "
            f"{len(df)} file(s) scanned",
            flush=True,
        )
    return df
