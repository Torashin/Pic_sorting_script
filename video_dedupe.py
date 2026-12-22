"""Find duplicate and unique footage across two folders of home videos."""

from __future__ import annotations

import math
import os
import re
import sys
import time
import multiprocessing as mp
import concurrent.futures
from pathlib import Path
from typing import List

import cv2
import faiss
import numpy as np
import pandas as pd
from openpyxl import load_workbook

from audio_processing import ffprobe_duration_seconds
from dedupe.anchors import compare_anchors, decide_subset_match, median_offset_ordered
from dedupe.coverage_views import build_coverage_views
from dedupe.frame_probes import (
    build_timeline_descriptor_grid,
    sample_segment_probe_descriptors,
    score_segment_against_descriptor_grid,
)
from dedupe.hash_store import VideoHashStore
from dedupe.hashing import bytes_to_int64, filter_hash_seq, hex_to_vec
from dedupe.intervals import (
    intersect_intervals_simple,
    interval_complement,
    merge_intervals_simple,
    parse_segments_text,
)
from dedupe.pair_match import (
    aligned_distance_and_time_limited,
    audio_match_offset,
    effective_duration_ratio_min,
    eval_pair_worker,
    init_pair_worker,
    order_pair,
    resolve_timeline_speed_search,
    spawn_pool_supported_in_this_launch,
)
from dedupe.playable import (
    get_cached_anchors,
    get_filtered_timeline_seq_cached,
    load_playable_basis_maps,
    resolve_playable_window_from_maps,
)
from dedupe.report_files import (
    backup_reports,
    export_excel,
    infer_mode_from_path,
    open_excel_file,
    resolve_report_path,
    sanitize_mode_name,
)
from dedupe.self_repeat import detect_edge_repeat_segments_by_similarity
from dedupe.settings import (
    ALIGN_OFFSET_LIMIT_S,
    ALIGN_THRESHOLD,
    ANCHOR_HAMMING_THRESH,
    ANCHOR_MAX_MAD_S,
    ANCHOR_MIN_FRACTION,
    ANCHOR_STEP_S,
    ANCHOR_WINDOW_S,
    ANCHOR_WORKERS,
    AUDIO_BIN_S,
    AUDIO_BRUTE_MAX,
    AUDIO_DURATION_RATIO_MIN,
    AUDIO_HAMMING_THRESH,
    AUDIO_HOP_S,
    AUDIO_LONG_OVERLAP_OVERRIDE_S,
    AUDIO_LONG_OVERLAP_VOTE_MULT,
    AUDIO_LSH_CHUNKS,
    AUDIO_MAX_BITCOUNT,
    AUDIO_MAX_CANDIDATES_PER_FRAME,
    AUDIO_MIN_BITCOUNT,
    AUDIO_MIN_FILTERED_FRAMES,
    AUDIO_MIN_HASHSET_INTERSECT_RATIO,
    AUDIO_MIN_OVERLAP_S,
    AUDIO_MIN_UNIQUE_RATIO,
    AUDIO_MIN_VOTES,
    AUDIO_MIN_VOTE_FRACTION,
    AUDIO_MUTUAL_OVERLAP_RATIO_MIN,
    AUDIO_N_BANDS,
    AUDIO_PAIR_WORKERS,
    AUDIO_PAIR_WORKERS_AUTO_MAX,
    AUDIO_PEAK_MARGIN,
    AUDIO_PEAK_RATIO_MIN,
    AUDIO_RMS_THRESH_DB,
    AUDIO_RUN_GAP_MULT,
    AUDIO_SPEED_RATIO_MAX,
    AUDIO_SPEED_RATIO_MIN,
    AUDIO_SPEED_STEPS,
    AUDIO_STRICT_HAMMING_THRESH,
    AUDIO_STRICT_MIN_OVERLAP_S,
    CACHE_AUTOSAVE_SECONDS,
    DEFAULT_REPORT_PATH,
    DURATION_RATIO_MIN,
    EXTS,
    FAISS_THRESHOLD,
    MAX_WORKERS,
    REMUX_BORDERLINE_MAX_SEGMENT_S,
    REMUX_BORDERLINE_PROBE_COUNT,
    REMUX_BORDERLINE_REFINE_RADIUS_S,
    REMUX_BORDERLINE_REFINE_STEP_S,
    REMUX_BORDERLINE_SCORE_MARGIN,
    REMUX_BORDERLINE_SCORE_MIN,
    REMUX_BORDERLINE_SEARCH_STEP_S,
    REMUX_PLAN_MIN_UNIQUE_SEGMENT_S,
    REMUX_PLAN_SHORT_MIN_UNIQUE_SEGMENT_S,
    REPORTS_DIR,
    TIMELINE_A_COMMON_EDGE_RECOVERY_ENABLE,
    TIMELINE_A_COMMON_EDGE_RECOVERY_FULL_IF_RESIDUAL_LE_S,
    TIMELINE_A_COMMON_EDGE_RECOVERY_MIN_CONF,
    TIMELINE_A_SELF_REPEAT_ENABLE,
    TIMELINE_A_SELF_REPEAT_HAMMING_THRESH,
    TIMELINE_A_SELF_REPEAT_MIN_OFFSET_S,
    TIMELINE_A_SELF_REPEAT_MIN_SEGMENT_S,
    TIMELINE_A_SELF_REPEAT_TRIGGER_MIN_COVERAGE_PCT,
    TIMELINE_BIN_S,
    TIMELINE_BRUTE_MAX,
    TIMELINE_COVERAGE_BRIDGE_FRAC_OF_B,
    TIMELINE_COVERAGE_BRIDGE_MAX_S,
    TIMELINE_COVERAGE_BRIDGE_MIN_S,
    TIMELINE_COVERAGE_FULL_MAX_MISSING_S,
    TIMELINE_COVERAGE_FULL_MIN_PCT,
    TIMELINE_COVERAGE_MOSTLY_MIN_PCT,
    TIMELINE_DURATION_RATIO_MIN,
    TIMELINE_ENABLE_SPEED_SWEEP,
    TIMELINE_HAMMING_THRESH,
    TIMELINE_LONG_OVERLAP_OVERRIDE_S,
    TIMELINE_LONG_OVERLAP_VOTE_MULT,
    TIMELINE_LSH_CHUNKS,
    TIMELINE_MAX_BITCOUNT,
    TIMELINE_MAX_CANDIDATES_PER_FRAME,
    TIMELINE_MIN_BITCOUNT,
    TIMELINE_MIN_FILTERED_FRAMES,
    TIMELINE_MIN_OVERLAP_S,
    TIMELINE_MIN_UNIQUE_RATIO,
    TIMELINE_MIN_VOTES,
    TIMELINE_MIN_VOTE_FRACTION,
    TIMELINE_PAIR_WORKERS,
    TIMELINE_PEAK_MARGIN,
    TIMELINE_PEAK_RATIO_MIN,
    TIMELINE_POSTFIT_ENABLE,
    TIMELINE_POSTFIT_MAX_MATCHES,
    TIMELINE_POSTFIT_SEED_GAP_S,
    TIMELINE_RUN_GAP_MULT,
    TIMELINE_SPEED_RATIO_FIXED,
    TIMELINE_SPEED_RATIO_MAX,
    TIMELINE_SPEED_RATIO_MIN,
    TIMELINE_SPEED_STEPS,
    TIMELINE_STEP_S,
    TIMELINE_STRICT_HAMMING_THRESH,
    TIMELINE_STRICT_MIN_OVERLAP_S,
    TIMESTAMP_SCAN_FRAME_H,
    TIMESTAMP_SCAN_FRAME_W,
    TIMESTAMP_SCAN_STEP_S,
    TIMESTAMP_SCAN_WORKERS,
    TOP_K,
)
from dedupe.text import format_duration_auto, format_mmss, normalize_col_name, safe_text_cell
from dedupe.timeline_fit import timeline_postfit_details
from dedupe.timestamp_report import load_timestamp_metadata_from_report, remux_segment_summary
from dedupe.timestamp_scan import scan_video_timestamps
from dedupe.timestamps import summarize_osd_candidates
from dedupe.tuning import auto_tune_timeline_from_reports
from dedupe.video_files import canonicalize_pair, list_videos_in_folder, normalize_path
from dedupe.workbook_state import (
    B_GROUP_COMPARE_SHEET_COLUMNS,
    REMUX_PLAN_SHEET_COLUMNS,
    RENAME_WORKFLOW_SHEET_COLUMNS,
    consolidated_sheet_columns,
    load_prior_edit_plan,
    load_prior_workflow_and_remux_state,
    remux_segment_state_key,
    select_existing_columns,
    write_consolidated_workbook,
)
from run_settings import load_run_settings


def _process_video(path_fid, *, need_legacy: bool):
    """
    Threadpool worker:
       Get fps & frame count (for duration).
       If need_legacy=True: compute legacy avg+seq via the cache (slow).
       Else: skip legacy hashes entirely (anchors mode is faster).
       Return metadata tuple.
    """
    path, fid = path_fid
    try:
        cap = cv2.VideoCapture(path)
        if not cap.isOpened():
            return None
        fps = cap.get(cv2.CAP_PROP_FPS) or 30.0
        cnt = cap.get(cv2.CAP_PROP_FRAME_COUNT) or 1
        cap.release()

        file_size = os.path.getsize(path)
        duration = cnt / fps

        if need_legacy:
            avg_hex, seq = VideoHashStore().get(path)
        else:
            avg_hex, seq = None, None

        return (path, fid, fps, cnt, avg_hex, seq, file_size, duration)
    except Exception as e:
        print(f"[find_video_duplicates] ERROR processing {path}: {e}", flush=True)
        return None


def find_video_duplicates(
    directories: List[str],
    faiss_threshold: float      = FAISS_THRESHOLD,
    align_threshold: float      = ALIGN_THRESHOLD,
    align_offset_limit_s: float = ALIGN_OFFSET_LIMIT_S,
    top_k: int                  = TOP_K,
    self_compare: bool          = False,
    use_gpu: bool               = True,
    report_path: str            = DEFAULT_REPORT_PATH,
    refine_mode: str            = "anchors",   # "anchors" | "legacy" | "both" | "audio" | "timeline"
    export_report: bool         = True,
    open_report: bool           = True,
    audio_rms_thresh_db: float | None = AUDIO_RMS_THRESH_DB,
    audio_hamming_thresh: int   = AUDIO_HAMMING_THRESH,
    audio_strict_hamming_thresh: int | None = AUDIO_STRICT_HAMMING_THRESH,
    audio_bin_s: float          = AUDIO_BIN_S,
    audio_min_votes: int        = AUDIO_MIN_VOTES,
    audio_min_vote_fraction: float = AUDIO_MIN_VOTE_FRACTION,
    audio_min_overlap_s: float  = AUDIO_MIN_OVERLAP_S,
    audio_strict_min_overlap_s: float = AUDIO_STRICT_MIN_OVERLAP_S,
    audio_peak_ratio_min: float = AUDIO_PEAK_RATIO_MIN,
    audio_peak_margin: int      = AUDIO_PEAK_MARGIN,
    audio_lsh_chunks: int       = AUDIO_LSH_CHUNKS,
    audio_brute_max: int        = AUDIO_BRUTE_MAX,
    audio_min_bitcount: int = AUDIO_MIN_BITCOUNT,
    audio_max_bitcount: int = AUDIO_MAX_BITCOUNT,
    audio_min_filtered_frames: int = AUDIO_MIN_FILTERED_FRAMES,
    audio_min_unique_ratio: float = AUDIO_MIN_UNIQUE_RATIO,
    audio_duration_ratio_min: float = AUDIO_DURATION_RATIO_MIN,
    audio_min_hashset_intersect_ratio: float = AUDIO_MIN_HASHSET_INTERSECT_RATIO,
    audio_speed_ratio_min: float = AUDIO_SPEED_RATIO_MIN,
    audio_speed_ratio_max: float = AUDIO_SPEED_RATIO_MAX,
    audio_speed_steps: int = AUDIO_SPEED_STEPS,
    audio_max_candidates_per_frame: int = AUDIO_MAX_CANDIDATES_PER_FRAME,
    audio_long_overlap_override_s: float | None = AUDIO_LONG_OVERLAP_OVERRIDE_S,
    audio_long_overlap_vote_mult: float = AUDIO_LONG_OVERLAP_VOTE_MULT,
    audio_run_gap_mult: float = AUDIO_RUN_GAP_MULT,
    audio_mutual_overlap_ratio_min: float = AUDIO_MUTUAL_OVERLAP_RATIO_MIN,
    audio_pair_workers: int | None = None,
    audio_debug_pairs: list[tuple[str, str]] | None = None,
    timeline_pair_workers: int | None = None,
    timeline_hamming_thresh: int = TIMELINE_HAMMING_THRESH,
    timeline_strict_hamming_thresh: int | None = TIMELINE_STRICT_HAMMING_THRESH,
    timeline_bin_s: float = TIMELINE_BIN_S,
    timeline_min_votes: int = TIMELINE_MIN_VOTES,
    timeline_min_vote_fraction: float = TIMELINE_MIN_VOTE_FRACTION,
    timeline_min_overlap_s: float = TIMELINE_MIN_OVERLAP_S,
    timeline_strict_min_overlap_s: float = TIMELINE_STRICT_MIN_OVERLAP_S,
    timeline_peak_ratio_min: float = TIMELINE_PEAK_RATIO_MIN,
    timeline_peak_margin: int = TIMELINE_PEAK_MARGIN,
    timeline_lsh_chunks: int = TIMELINE_LSH_CHUNKS,
    timeline_brute_max: int = TIMELINE_BRUTE_MAX,
    timeline_min_bitcount: int = TIMELINE_MIN_BITCOUNT,
    timeline_max_bitcount: int = TIMELINE_MAX_BITCOUNT,
    timeline_min_filtered_frames: int = TIMELINE_MIN_FILTERED_FRAMES,
    timeline_min_unique_ratio: float = TIMELINE_MIN_UNIQUE_RATIO,
    timeline_duration_ratio_min: float = TIMELINE_DURATION_RATIO_MIN,
    timeline_enable_speed_sweep: bool = TIMELINE_ENABLE_SPEED_SWEEP,
    timeline_speed_ratio_min: float = TIMELINE_SPEED_RATIO_MIN,
    timeline_speed_ratio_max: float = TIMELINE_SPEED_RATIO_MAX,
    timeline_speed_steps: int = TIMELINE_SPEED_STEPS,
    timeline_max_candidates_per_frame: int = TIMELINE_MAX_CANDIDATES_PER_FRAME,
    timeline_long_overlap_override_s: float | None = TIMELINE_LONG_OVERLAP_OVERRIDE_S,
    timeline_long_overlap_vote_mult: float = TIMELINE_LONG_OVERLAP_VOTE_MULT,
    timeline_run_gap_mult: float = TIMELINE_RUN_GAP_MULT,
    focus_file_a_paths: list[str] | None = None,
    focus_file_b_paths: list[str] | None = None,
) -> pd.DataFrame:
    """
    Run dedupe over one or more directories.

    Pipeline:
      1) Walk files (recursive), filter by extensions.
      2) If audio: build audio fingerprints and offset-vote across pairs.
      3) If timeline: build full-timeline hashes and offset-vote across pairs.
      4) Parallel: gather metadata + legacy hashes only if mode needs them.
      5) If anchors are needed: precompute anchors for all files (parallel, cached).
      6) Build candidate pairs:
           - anchors: direct all-pairs (with duration sanity gate).
           - legacy/both: FAISS shortlist on legacy avg hash.
      7) Evaluate pairs with chosen refine(s).
      8) Export a mode-specific report and open it.
    """
    t0 = time.time()
    print(f"[find_video_duplicates] Start {time.strftime('%H:%M:%S')} (mode={refine_mode})", flush=True)
    print(f"[mode] legacy={'yes' if refine_mode in ('legacy','both') else 'no'}, "
          f"anchors={'yes' if refine_mode in ('anchors','both') else 'no'}, "
          f"audio={'yes' if refine_mode == 'audio' else 'no'}, "
          f"timeline={'yes' if refine_mode == 'timeline' else 'no'}, "
          f"faiss={'no' if refine_mode in ('anchors','audio','timeline') else 'yes'}")

    from funcs import get_list_of_files  # local import avoids circularity

    #  1) Gather files (recursive)  build a single grand total
    all_tasks = []
    grand_total = 0
    for fid, folder in enumerate(directories):
        all_files = get_list_of_files(folder)
        print(f"[find_video_duplicates] Folder {fid}: {folder} -> {len(all_files)} files", flush=True)
        video_paths = [f for f in all_files
                       if Path(f).suffix.lower() in EXTS
                       and '_gsdata_' not in f
                       and not Path(f).name.startswith("._")]
        print(f"[find_video_duplicates]   -> {len(video_paths)} video files", flush=True)
        all_tasks += [(p, fid) for p in video_paths]
        grand_total += len(video_paths)

    if grand_total == 0:
        print("No readable videos found.", flush=True)
        return pd.DataFrame()
    print(f"[totals] {grand_total} videos across {len(directories)} folder(s)", flush=True)

    focus_file_b_set: set[str] | None = None
    if focus_file_b_paths and len(directories) == 2:
        focus_file_b_set = {
            normalize_path(p)
            for p in focus_file_b_paths
            if isinstance(p, str) and p.strip()
        }
        print(f"[focus] limiting pair evaluation to {len(focus_file_b_set)} file_b path(s)", flush=True)
    focus_file_a_set: set[str] | None = None
    if focus_file_a_paths and len(directories) == 2:
        focus_file_a_set = {
            normalize_path(p)
            for p in focus_file_a_paths
            if isinstance(p, str) and p.strip()
        }
        print(f"[focus] limiting pair evaluation to {len(focus_file_a_set)} file_a path(s)", flush=True)

    if refine_mode == "audio":
        prefer_folder = 0 if len(directories) == 2 else None
        vhs = VideoHashStore()
        debug_pairs = set()
        if audio_debug_pairs:
            for a, b in audio_debug_pairs:
                debug_pairs.add((os.path.normpath(a), os.path.normpath(b)))
                debug_pairs.add((os.path.normpath(b), os.path.normpath(a)))
        if audio_pair_workers is None:
            audio_pair_workers = AUDIO_PAIR_WORKERS
        if audio_pair_workers <= 0:
            auto_workers = max(1, (os.cpu_count() or 1) - 1)
            audio_pair_workers = min(auto_workers, max(1, int(AUDIO_PAIR_WORKERS_AUTO_MAX)))
        if audio_debug_pairs:
            audio_pair_workers = 1
        print(f"[audio] pair workers: {audio_pair_workers}", flush=True)

        entries = []
        no_audio_files = []
        low_info_files = []
        total_audio = len(all_tasks)
        print(f"[stage] inspecting audio cache for {total_audio} file(s)", flush=True)
        planned_cache_hits = 0
        planned_cache_miss_reasons = {}
        for path, _fid in all_tasks:
            cache_plan = vhs.inspect_audio_fingerprint_cache(path, rms_thresh_db=audio_rms_thresh_db)
            if cache_plan.get("cache_hit"):
                planned_cache_hits += 1
            else:
                reason = str(cache_plan.get("cache_miss_reason") or "unknown")
                planned_cache_miss_reasons[reason] = planned_cache_miss_reasons.get(reason, 0) + 1
        planned_to_compute = max(0, total_audio - planned_cache_hits)
        print(f"[audio-cache] plan: cached={planned_cache_hits}, to_compute={planned_to_compute}", flush=True)
        if planned_cache_miss_reasons:
            reasons = ", ".join(f"{k}={planned_cache_miss_reasons[k]}" for k in sorted(planned_cache_miss_reasons))
            print(f"[audio-cache] plan reasons: {reasons}", flush=True)
        print(
            f"[stage] loading metadata + audio fingerprints for {total_audio} file(s)"
            f" ({planned_to_compute} to compute)",
            flush=True,
        )
        tick_audio = max(1, total_audio // 10)
        audio_t0 = time.time()
        last_audio_status_t = audio_t0
        next_cache_save_t = audio_t0 + float(CACHE_AUTOSAVE_SECONDS)
        audio_done = 0
        audio_cache_hits = 0
        audio_cache_miss_reasons = {}
        for path, fid in all_tasks:
            try:
                duration = float(ffprobe_duration_seconds(path))
            except Exception:
                duration = 0.0
            try:
                size = os.path.getsize(path)
            except Exception:
                size = 0
            audio = vhs.get_audio_fingerprint(path, rms_thresh_db=audio_rms_thresh_db)
            if audio.get("cache_hit"):
                audio_cache_hits += 1
            else:
                reason = str(audio.get("cache_miss_reason") or "unknown")
                audio_cache_miss_reasons[reason] = audio_cache_miss_reasons.get(reason, 0) + 1
            audio_data_raw = audio["data"]
            if not audio_data_raw:
                no_audio_files.append(path)
            audio_data = filter_hash_seq(
                audio_data_raw,
                min_bitcount=audio_min_bitcount,
                max_bitcount=audio_max_bitcount,
                collapse_runs=True,
            )
            hash_set = {h for _t, h in audio_data}
            unique_ratio = (
                float(len(hash_set) / max(1, len(audio_data)))
                if audio_data else 0.0
            )
            if audio_data and (len(audio_data) < audio_min_filtered_frames or unique_ratio < audio_min_unique_ratio):
                low_info_files.append({
                    "file_path": path,
                    "usable_fingerprints": len(audio_data),
                    "unique_ratio": round(unique_ratio, 3),
                })
                audio_data = []
            entries.append({
                "path": path,
                "fid": fid,
                "duration": duration,
                "size": size,
                "seq": audio_data,
                "seq_len": len(audio_data),
                "hash_set": hash_set,
                "audio_unique_ratio": unique_ratio,
            })
            audio_done += 1
            now = time.time()
            if (audio_done % tick_audio == 0) or (audio_done == total_audio) or ((now - last_audio_status_t) >= 10.0):
                elapsed = now - audio_t0
                avg = elapsed / audio_done if audio_done else 0.0
                eta = max(0.0, (total_audio - audio_done) * avg)
                pct = int(round(100 * audio_done / total_audio)) if total_audio else 100
                print(f"[progress] audio fingerprints {audio_done}/{total_audio} ({pct}%) - "
                      f"{format_duration_auto(elapsed)} elapsed - ETA {format_duration_auto(eta)}", flush=True)
                last_audio_status_t = now
            if now >= next_cache_save_t:
                vhs.save_if_dirty()
                next_cache_save_t = now + float(CACHE_AUTOSAVE_SECONDS)
            if audio_debug_pairs:
                norm_path = os.path.normpath(path)
                if any(norm_path in pair for pair in debug_pairs):
                    if not audio_data:
                        print(f"[audio-debug] Empty audio fingerprints for {path}", flush=True)

        audio_cache_misses = max(0, total_audio - audio_cache_hits)
        print(f"[audio-cache] actual: hits={audio_cache_hits}, rebuilt={audio_cache_misses}", flush=True)
        if audio_cache_miss_reasons:
            reasons = ", ".join(f"{k}={audio_cache_miss_reasons[k]}" for k in sorted(audio_cache_miss_reasons))
            print(f"[audio-cache] rebuild reasons: {reasons}", flush=True)
        # Persist rebuilt fingerprints before long pair-evaluation stage.
        vhs.save_if_dirty()

        if low_info_files:
            print(f"[audio] {len(low_info_files)} file(s) skipped due to low-information fingerprints.", flush=True)

        folder_ids = [e["fid"] for e in entries]
        paths = [e["path"] for e in entries]
        raw_pairs = []
        skipped_empty = 0
        skipped_ratio = 0
        skipped_hashset = 0
        skipped_focus_a = 0
        skipped_focus = 0
        for i in range(len(entries)):
            for j in range(i + 1, len(entries)):
                if not self_compare and folder_ids[i] == folder_ids[j]:
                    continue
                if focus_file_a_set is not None:
                    a_path = None
                    if int(entries[i]["fid"]) == 0:
                        a_path = entries[i]["path"]
                    elif int(entries[j]["fid"]) == 0:
                        a_path = entries[j]["path"]
                    if (a_path is None) or (normalize_path(a_path) not in focus_file_a_set):
                        skipped_focus_a += 1
                        continue
                if focus_file_b_set is not None:
                    b_path = None
                    if int(entries[i]["fid"]) == 1:
                        b_path = entries[i]["path"]
                    elif int(entries[j]["fid"]) == 1:
                        b_path = entries[j]["path"]
                    if (b_path is None) or (normalize_path(b_path) not in focus_file_b_set):
                        skipped_focus += 1
                        continue
                if not entries[i]["seq"] or not entries[j]["seq"]:
                    skipped_empty += 1
                    continue
                if max(entries[i]["duration"], entries[j]["duration"]) <= 0:
                    skipped_ratio += 1
                    continue
                shorter_dur = min(entries[i]["duration"], entries[j]["duration"])
                ratio = shorter_dur / max(entries[i]["duration"], entries[j]["duration"])
                eff_ratio_min = effective_duration_ratio_min(shorter_dur, audio_duration_ratio_min)
                if ratio < eff_ratio_min:
                    skipped_ratio += 1
                    continue
                if audio_min_hashset_intersect_ratio > 0.0:
                    hs_i = entries[i]["hash_set"]
                    hs_j = entries[j]["hash_set"]
                    if hs_i and hs_j:
                        small, big = (hs_i, hs_j) if len(hs_i) <= len(hs_j) else (hs_j, hs_i)
                        common = 0
                        for h in small:
                            if h in big:
                                common += 1
                        shared_ratio = float(common) / float(max(1, len(small)))
                        if shared_ratio < float(audio_min_hashset_intersect_ratio):
                            skipped_hashset += 1
                            continue
                a, b = order_pair(i, j, folder_ids, paths, prefer_folder)
                raw_pairs.append((a, b))
        print(
            f"[audio] candidate pairs: {len(raw_pairs)} "
            f"(skipped empty={skipped_empty}, ratio={skipped_ratio}, hashset={skipped_hashset}, "
            f"focus_a={skipped_focus_a}, focus_b={skipped_focus})",
            flush=True,
        )

        total_bits = 2 * AUDIO_N_BANDS - 1
        results_rows = []
        eval_total = len(raw_pairs)
        eval_tick = max(1, eval_total // 10)
        eval_t0 = time.time()
        mem_limited_pairs = 0
        use_mp = audio_pair_workers > 1 and eval_total > 0
        if use_mp:
            spawn_ok, launch_desc = spawn_pool_supported_in_this_launch()
            if not spawn_ok:
                print(
                    f"[audio] multiprocessing disabled for this launch context ({launch_desc}); "
                    "falling back to single worker.",
                    flush=True,
                )
                use_mp = False
        params = {
            "total_bits": total_bits,
            "hamming_thresh": audio_hamming_thresh,
            "bin_s": audio_bin_s,
            "min_votes": audio_min_votes,
            "min_overlap_s": audio_min_overlap_s,
            "hop_s": AUDIO_HOP_S,
            "lsh_chunks": audio_lsh_chunks,
            "brute_limit": audio_brute_max,
            "strict_hamming_thresh": audio_strict_hamming_thresh,
            "strict_min_overlap_s": audio_strict_min_overlap_s,
            "min_vote_fraction": audio_min_vote_fraction,
            "peak_ratio_min": audio_peak_ratio_min,
            "peak_margin": audio_peak_margin,
            "speed_ratio_min": audio_speed_ratio_min,
            "speed_ratio_max": audio_speed_ratio_max,
            "speed_steps": audio_speed_steps,
            "max_candidates_per_frame": audio_max_candidates_per_frame,
            "long_overlap_override_s": audio_long_overlap_override_s,
            "long_overlap_vote_mult": audio_long_overlap_vote_mult,
            "run_gap_mult": audio_run_gap_mult,
            "mutual_overlap_ratio_min": audio_mutual_overlap_ratio_min,
        }
        print(f"[stage] evaluating audio candidates - {eval_total} pair(s)", flush=True)
        if use_mp:
            ctx = mp.get_context("spawn")
            if eval_total <= 5_000:
                chunksize = 8
            elif eval_total <= 20_000:
                chunksize = 16
            else:
                chunksize = 32
            last_status_t = time.time()
            with ctx.Pool(
                processes=audio_pair_workers,
                initializer=init_pair_worker,
                initargs=(entries, params),
            ) as pool:
                for n, (i, j, ok, offset_s, votes, overlap_s) in enumerate(
                    pool.imap_unordered(eval_pair_worker, raw_pairs, chunksize=chunksize), 1
                ):
                    if votes < 0:
                        mem_limited_pairs += 1
                        continue
                    if ok:
                        results_rows.append({
                            "file_a": entries[i]["path"],
                            "file_b": entries[j]["path"],
                            "duration_a (s)": round(entries[i]["duration"], 1),
                            "duration_b (s)": round(entries[j]["duration"], 1),
                            "size_a (MB)": round(entries[i]["size"] / (1024 * 1024), 2),
                            "size_b (MB)": round(entries[j]["size"] / (1024 * 1024), 2),
                            "audio_offset_s": round(float(offset_s or 0.0), 1),
                            "audio_votes": int(votes),
                            "audio_overlap_s": round(float(overlap_s), 1),
                            "audio_seq_a": int(entries[i]["seq_len"]),
                            "audio_seq_b": int(entries[j]["seq_len"]),
                            "audio_unique_ratio_a": round(float(entries[i]["audio_unique_ratio"]), 3),
                            "audio_unique_ratio_b": round(float(entries[j]["audio_unique_ratio"]), 3),
                        })
                    now = time.time()
                    if (n % eval_tick == 0) or (n == eval_total) or ((now - last_status_t) >= 10.0):
                        pct = int(round(100 * n / eval_total)) if eval_total else 100
                        elapsed = now - eval_t0
                        avg = elapsed / n if n else 0.0
                        eta = max(0.0, (eval_total - n) * avg)
                        print(f"[progress] audio {n}/{eval_total} ({pct}%) - "
                              f"{format_duration_auto(elapsed)} elapsed - ETA {format_duration_auto(eta)}",
                              flush=True)
                        last_status_t = now
        else:
            init_pair_worker(entries, params)
            last_status_t = time.time()
            for n, (i, j) in enumerate(raw_pairs, 1):
                pair_t0 = time.time()
                i, j, ok, offset_s, votes, overlap_s = eval_pair_worker((i, j))
                pair_elapsed = time.time() - pair_t0
                now = time.time()
                force_tick = (now - last_status_t) >= 10.0
                if votes < 0:
                    mem_limited_pairs += 1
                    continue
                if debug_pairs and (entries[i]["path"], entries[j]["path"]) in debug_pairs:
                    print(
                        "[audio-debug] "
                        f"{entries[i]['path']} | {entries[j]['path']} "
                        f"seqs={len(entries[i]['seq'])}/{len(entries[j]['seq'])} "
                        f"offset={offset_s} votes={votes} overlap_s={overlap_s} ok={ok}",
                        flush=True,
                    )
                if ok:
                    results_rows.append({
                        "file_a": entries[i]["path"],
                        "file_b": entries[j]["path"],
                        "duration_a (s)": round(entries[i]["duration"], 1),
                        "duration_b (s)": round(entries[j]["duration"], 1),
                        "size_a (MB)": round(entries[i]["size"] / (1024 * 1024), 2),
                        "size_b (MB)": round(entries[j]["size"] / (1024 * 1024), 2),
                        "audio_offset_s": round(float(offset_s or 0.0), 1),
                        "audio_votes": int(votes),
                        "audio_overlap_s": round(float(overlap_s), 1),
                        "audio_seq_a": int(entries[i]["seq_len"]),
                        "audio_seq_b": int(entries[j]["seq_len"]),
                        "audio_unique_ratio_a": round(float(entries[i]["audio_unique_ratio"]), 3),
                        "audio_unique_ratio_b": round(float(entries[j]["audio_unique_ratio"]), 3),
                    })

                if (n % eval_tick == 0) or (n == eval_total) or force_tick:
                    pct = int(round(100 * n / eval_total)) if eval_total else 100
                    elapsed = now - eval_t0
                    avg = elapsed / n if n else 0.0
                    eta = max(0.0, (eval_total - n) * avg)
                    print(f"[progress] audio {n}/{eval_total} ({pct}%) - "
                          f"{format_duration_auto(elapsed)} elapsed - ETA {format_duration_auto(eta)}",
                          flush=True)
                    last_status_t = now
                if pair_elapsed > 8.0 and not ((n % eval_tick == 0) or (n == eval_total) or force_tick):
                    elapsed = now - eval_t0
                    avg = elapsed / n if n else 0.0
                    eta = max(0.0, (eval_total - n) * avg)
                    print(f"[progress] audio {n}/{eval_total} - slow pair {format_duration_auto(pair_elapsed)}"
                          f" - ETA {format_duration_auto(eta)}",
                          flush=True)
        if mem_limited_pairs > 0:
            print(f"[audio] memory-limited pairs skipped: {mem_limited_pairs}", flush=True)

        columns = [
            "file_a", "file_b",
            "duration_a (s)", "duration_b (s)",
            "size_a (MB)", "size_b (MB)",
            "audio_offset_s", "audio_votes", "audio_overlap_s",
            "audio_seq_a", "audio_seq_b",
            "audio_unique_ratio_a", "audio_unique_ratio_b",
        ]
        df = pd.DataFrame(results_rows, columns=columns)
        if export_report:
            export_excel(df, report_path)
            if no_audio_files or low_info_files:
                try:
                    wb = load_workbook(report_path)
                    if no_audio_files:
                        ws = wb.create_sheet("No Audio")
                        ws.append(["file_path"])
                        for path in sorted(no_audio_files):
                            ws.append([path])
                        ws.freeze_panes = "A2"
                        max_len = max((len(p) for p in no_audio_files), default=len("file_path"))
                        ws.column_dimensions["A"].width = min(max_len + 2, 120)
                    if low_info_files:
                        ws2 = wb.create_sheet("Low Audio Info")
                        ws2.append(["file_path", "usable_fingerprints", "unique_ratio"])
                        for row in sorted(low_info_files, key=lambda r: r["file_path"]):
                            ws2.append([row["file_path"], row["usable_fingerprints"], row["unique_ratio"]])
                        ws2.freeze_panes = "A2"
                        max_len2 = max((len(r["file_path"]) for r in low_info_files), default=len("file_path"))
                        ws2.column_dimensions["A"].width = min(max_len2 + 2, 120)
                        ws2.column_dimensions["B"].width = 22
                        ws2.column_dimensions["C"].width = 14
                    wb.save(report_path)
                    if no_audio_files:
                        print(f"[audio] {len(no_audio_files)} file(s) have no audio; listed in 'No Audio' sheet.", flush=True)
                    if low_info_files:
                        print(f"[audio] {len(low_info_files)} file(s) listed in 'Low Audio Info' sheet.", flush=True)
                except Exception as e:
                    print(f"[audio] Failed to write audio diagnostics sheets: {e}", flush=True)
            print(f"[find_video_duplicates] Done in {format_duration_auto(time.time()-t0)} - "
                  f"{len(results_rows)} pairs saved", flush=True)
            if open_report:
                open_excel_file(report_path)
        else:
            print(f"[find_video_duplicates] Done in {format_duration_auto(time.time()-t0)} - "
                  f"{len(results_rows)} pairs found", flush=True)
        return df

    if refine_mode == "timeline":
        prefer_folder = 0 if len(directories) == 2 else None
        vhs = VideoHashStore()
        if timeline_pair_workers is None:
            timeline_pair_workers = TIMELINE_PAIR_WORKERS
        if timeline_pair_workers <= 0:
            timeline_pair_workers = max(1, (os.cpu_count() or 1) - 1)
        print(f"[timeline] pair workers: {timeline_pair_workers}", flush=True)

        entries = []
        no_timeline_files = []
        low_info_files = []
        total_timeline = len(all_tasks)
        print(f"[stage] inspecting timeline cache for {total_timeline} file(s)", flush=True)
        planned_cache_hits = 0
        planned_cache_miss_reasons = {}
        for path, _fid in all_tasks:
            cache_plan = vhs.inspect_timeline_cache(path, step_s=TIMELINE_STEP_S)
            if cache_plan.get("cache_hit"):
                planned_cache_hits += 1
            else:
                reason = str(cache_plan.get("cache_miss_reason") or "unknown")
                planned_cache_miss_reasons[reason] = planned_cache_miss_reasons.get(reason, 0) + 1
        planned_to_compute = max(0, total_timeline - planned_cache_hits)
        print(f"[timeline-cache] plan: cached={planned_cache_hits}, to_compute={planned_to_compute}", flush=True)
        if planned_cache_miss_reasons:
            reasons = ", ".join(f"{k}={planned_cache_miss_reasons[k]}" for k in sorted(planned_cache_miss_reasons))
            print(f"[timeline-cache] plan reasons: {reasons}", flush=True)
        print(
            f"[stage] loading metadata + timeline fingerprints for {total_timeline} file(s)"
            f" ({planned_to_compute} to compute)",
            flush=True,
        )
        tick_timeline = max(1, total_timeline // 10)
        timeline_t0 = time.time()
        last_timeline_status_t = timeline_t0
        next_cache_save_t = timeline_t0 + float(CACHE_AUTOSAVE_SECONDS)
        timeline_done = 0
        timeline_cache_hits = 0
        timeline_cache_miss_reasons = {}
        for path, fid in all_tasks:
            try:
                duration = float(ffprobe_duration_seconds(path))
            except Exception:
                duration = 0.0
            try:
                size = os.path.getsize(path)
            except Exception:
                size = 0
            timeline_cache_state = vhs.inspect_timeline_cache(path, step_s=TIMELINE_STEP_S)
            if timeline_cache_state.get("cache_hit"):
                timeline_cache_hits += 1
            else:
                reason = str(timeline_cache_state.get("cache_miss_reason") or "unknown")
                timeline_cache_miss_reasons[reason] = timeline_cache_miss_reasons.get(reason, 0) + 1
            timeline_bytes, _trim = vhs.get_timeline(path, step_s=TIMELINE_STEP_S)
            timeline_seq_raw = [(t, bytes_to_int64(h)) for t, h in timeline_bytes]
            if not timeline_seq_raw:
                no_timeline_files.append(path)
            # Keep full filtered timeline (no run-collapsing) for matching.
            # Collapsing can under-estimate contiguous overlap on repetitive footage.
            timeline_seq = filter_hash_seq(
                timeline_seq_raw,
                min_bitcount=timeline_min_bitcount,
                max_bitcount=timeline_max_bitcount,
                collapse_runs=False,
            )
            # Use a compact collapsed view only for low-information diagnostics/gating.
            timeline_seq_compact = filter_hash_seq(
                timeline_seq_raw,
                min_bitcount=timeline_min_bitcount,
                max_bitcount=timeline_max_bitcount,
                collapse_runs=True,
            )
            unique_ratio = (
                float(len({h for _t, h in timeline_seq_compact}) / max(1, len(timeline_seq_compact)))
                if timeline_seq_compact else 0.0
            )
            if timeline_seq and (
                len(timeline_seq_compact) < timeline_min_filtered_frames
                or unique_ratio < timeline_min_unique_ratio
            ):
                low_info_files.append({
                    "file_path": path,
                    "usable_fingerprints": len(timeline_seq_compact),
                    "unique_ratio": round(unique_ratio, 3),
                })
                timeline_seq = []
            entries.append({
                "path": path,
                "fid": fid,
                "duration": duration,
                "size": size,
                "seq": timeline_seq,
                "seq_len": len(timeline_seq),
                "timeline_unique_ratio": unique_ratio,
            })
            timeline_done += 1
            now = time.time()
            if now >= next_cache_save_t:
                vhs.save_if_dirty()
                next_cache_save_t = now + float(CACHE_AUTOSAVE_SECONDS)
            if (timeline_done % tick_timeline == 0) or (timeline_done == total_timeline) or ((now - last_timeline_status_t) >= 10.0):
                elapsed = now - timeline_t0
                avg = elapsed / timeline_done if timeline_done else 0.0
                eta = max(0.0, (total_timeline - timeline_done) * avg)
                pct = int(round(100 * timeline_done / total_timeline)) if total_timeline else 100
                last_timeline_status_t = now
                print(f"[progress] timeline fingerprints {timeline_done}/{total_timeline} ({pct}%) - "
                      f"{format_duration_auto(elapsed)} elapsed - ETA {format_duration_auto(eta)}", flush=True)

        timeline_cache_misses = max(0, total_timeline - timeline_cache_hits)
        print(f"[timeline-cache] actual: hits={timeline_cache_hits}, rebuilt={timeline_cache_misses}", flush=True)
        if timeline_cache_miss_reasons:
            reasons = ", ".join(f"{k}={timeline_cache_miss_reasons[k]}" for k in sorted(timeline_cache_miss_reasons))
            print(f"[timeline-cache] rebuild reasons: {reasons}", flush=True)
        vhs.save_if_dirty()
        if low_info_files:
            print(f"[timeline] {len(low_info_files)} file(s) skipped due to low-information fingerprints.", flush=True)

        folder_ids = [e["fid"] for e in entries]
        paths = [e["path"] for e in entries]
        raw_pairs = []
        skipped_empty = 0
        skipped_ratio = 0
        skipped_focus = 0
        skipped_focus_a = 0
        for i in range(len(entries)):
            for j in range(i + 1, len(entries)):
                if not self_compare and folder_ids[i] == folder_ids[j]:
                    continue
                if focus_file_a_set is not None:
                    a_path = None
                    if int(entries[i]["fid"]) == 0:
                        a_path = entries[i]["path"]
                    elif int(entries[j]["fid"]) == 0:
                        a_path = entries[j]["path"]
                    if (a_path is None) or (normalize_path(a_path) not in focus_file_a_set):
                        skipped_focus_a += 1
                        continue
                if focus_file_b_set is not None:
                    b_path = None
                    if int(entries[i]["fid"]) == 1:
                        b_path = entries[i]["path"]
                    elif int(entries[j]["fid"]) == 1:
                        b_path = entries[j]["path"]
                    if (b_path is None) or (normalize_path(b_path) not in focus_file_b_set):
                        skipped_focus += 1
                        continue
                if not entries[i]["seq"] or not entries[j]["seq"]:
                    skipped_empty += 1
                    continue
                if max(entries[i]["duration"], entries[j]["duration"]) <= 0:
                    skipped_ratio += 1
                    continue
                shorter_dur = min(entries[i]["duration"], entries[j]["duration"])
                ratio = shorter_dur / max(entries[i]["duration"], entries[j]["duration"])
                eff_ratio_min = effective_duration_ratio_min(shorter_dur, timeline_duration_ratio_min)
                if ratio < eff_ratio_min:
                    skipped_ratio += 1
                    continue
                a, b = order_pair(i, j, folder_ids, paths, prefer_folder)
                raw_pairs.append((a, b))
        print(
            f"[timeline] candidate pairs: {len(raw_pairs)} "
            f"(skipped empty={skipped_empty}, ratio={skipped_ratio}, focus={skipped_focus}, focus_a={skipped_focus_a})",
            flush=True,
        )

        total_bits = 64
        results_rows = []
        eval_total = len(raw_pairs)
        eval_tick = max(1, eval_total // 10)
        eval_t0 = time.time()
        use_mp = timeline_pair_workers > 1 and eval_total > 0
        (
            timeline_speed_ratio_min_eff,
            timeline_speed_ratio_max_eff,
            timeline_speed_steps_eff,
        ) = resolve_timeline_speed_search(
            timeline_enable_speed_sweep,
            timeline_speed_ratio_min,
            timeline_speed_ratio_max,
            timeline_speed_steps,
            fixed_ratio=TIMELINE_SPEED_RATIO_FIXED,
        )
        if timeline_speed_steps_eff > 1:
            print(
                "[timeline] speed sweep: "
                f"on ({timeline_speed_ratio_min_eff:.3f}..{timeline_speed_ratio_max_eff:.3f}, "
                f"steps={timeline_speed_steps_eff})",
                flush=True,
            )
        else:
            print(f"[timeline] speed sweep: off (fixed={timeline_speed_ratio_min_eff:.3f})", flush=True)
        if use_mp:
            spawn_ok, launch_desc = spawn_pool_supported_in_this_launch()
            if not spawn_ok:
                print(
                    f"[timeline] multiprocessing disabled for this launch context ({launch_desc}); "
                    "falling back to single worker.",
                    flush=True,
                )
                use_mp = False
        print(f"[stage] evaluating timeline candidates - {eval_total} pair(s)", flush=True)
        params = {
            "total_bits": total_bits,
            "hamming_thresh": timeline_hamming_thresh,
            "bin_s": timeline_bin_s,
            "min_votes": timeline_min_votes,
            "min_overlap_s": timeline_min_overlap_s,
            "hop_s": TIMELINE_STEP_S,
            "lsh_chunks": timeline_lsh_chunks,
            "brute_limit": timeline_brute_max,
            "strict_hamming_thresh": timeline_strict_hamming_thresh,
            "strict_min_overlap_s": timeline_strict_min_overlap_s,
            "min_vote_fraction": timeline_min_vote_fraction,
            "peak_ratio_min": timeline_peak_ratio_min,
            "peak_margin": timeline_peak_margin,
            "speed_ratio_min": timeline_speed_ratio_min_eff,
            "speed_ratio_max": timeline_speed_ratio_max_eff,
            "speed_steps": timeline_speed_steps_eff,
            "max_candidates_per_frame": timeline_max_candidates_per_frame,
            "long_overlap_override_s": timeline_long_overlap_override_s,
            "long_overlap_vote_mult": timeline_long_overlap_vote_mult,
            "run_gap_mult": timeline_run_gap_mult,
        }
        # Postfit rescue gates: for strong near-miss pairs rejected by base voting,
        # accept if detailed postfit evidence is clearly strong.
        rescue_votes_min = max(150, int(math.ceil(float(timeline_min_votes) * 3.0)))
        rescue_overlap_min = max(60.0, float(timeline_min_overlap_s) * 0.75)
        rescue_strict_overlap_min = max(float(timeline_strict_min_overlap_s), float(timeline_min_overlap_s) * 0.75)
        rescue_strict_votes_min = max(12, int(math.ceil(float(timeline_min_votes) * 0.35)))
        rescue_attempted = 0
        rescue_accepted = 0

        def _is_timeline_rescue_candidate(ok_flag: bool, votes_n: int, overlap_n: float) -> bool:
            return (
                (not ok_flag)
                and bool(TIMELINE_POSTFIT_ENABLE)
                and (int(votes_n) >= rescue_votes_min)
                and (float(overlap_n) >= rescue_overlap_min)
            )

        def _timeline_row_passes_rescue(row: dict) -> bool:
            strict_overlap = float(row.get("timeline_overlap_strict_s", row.get("timeline_overlap_s", 0.0)) or 0.0)
            strict_votes = int(row.get("timeline_votes", 0) or 0)
            strict_seg_n = int(row.get("timeline_segment_count_strict", 0) or 0)
            return (
                strict_seg_n > 0
                and strict_overlap >= rescue_strict_overlap_min
                and strict_votes >= rescue_strict_votes_min
            )

        def _timeline_match_confidence(i_idx: int, j_idx: int, votes_n: int, overlap_n: float) -> float:
            votes_score = min(1.0, float(votes_n) / max(1.0, timeline_min_votes * 2.0))
            overlap_score = min(1.0, float(overlap_n) / max(1.0, timeline_min_overlap_s * 2.0))
            seq_score = min(
                1.0,
                float(min(entries[i_idx]["seq_len"], entries[j_idx]["seq_len"])) / max(1.0, timeline_min_filtered_frames * 2.0),
            )
            uniq_floor = max(1e-6, timeline_min_unique_ratio * 3.0)
            uniq_score = min(
                1.0,
                float(min(entries[i_idx]["timeline_unique_ratio"], entries[j_idx]["timeline_unique_ratio"])) / uniq_floor,
            )
            return round(0.45 * votes_score + 0.45 * overlap_score + 0.05 * seq_score + 0.05 * uniq_score, 3)

        def _build_timeline_result_row(
            i_idx: int,
            j_idx: int,
            offset_s_raw: float | None,
            votes_raw: int,
            overlap_raw: float,
        ) -> dict:
            details = {}
            if TIMELINE_POSTFIT_ENABLE:
                try:
                    details = timeline_postfit_details(
                        entries[i_idx]["seq"],
                        entries[j_idx]["seq"],
                        total_bits=total_bits,
                        loose_hamming_thresh=timeline_hamming_thresh,
                        strict_hamming_thresh=timeline_strict_hamming_thresh,
                        bin_s=timeline_bin_s,
                        step_s=TIMELINE_STEP_S,
                        lsh_chunks=timeline_lsh_chunks,
                        brute_limit=timeline_brute_max,
                        speed_ratio_min=timeline_speed_ratio_min_eff,
                        speed_ratio_max=timeline_speed_ratio_max_eff,
                        speed_steps=timeline_speed_steps_eff,
                        max_candidates_per_frame=timeline_max_candidates_per_frame,
                        run_gap_mult=timeline_run_gap_mult,
                        max_matches=TIMELINE_POSTFIT_MAX_MATCHES,
                        seed_gap_s=TIMELINE_POSTFIT_SEED_GAP_S,
                    )
                except Exception as ex:
                    print(
                        f"[timeline-postfit] warning: failed for pair: "
                        f"{entries[i_idx]['path']} | {entries[j_idx]['path']} "
                        f"({ex.__class__.__name__}: {ex})",
                        flush=True,
                    )
                    details = {}

            drift_ratio = float(details.get("drift_ratio", 1.0) or 1.0)
            refined_offset = details.get("offset_s", None)
            offset_final = float(offset_s_raw or 0.0) if refined_offset is None else float(refined_offset)
            overlap_strict = float(details.get("overlap_strict_s", 0.0) or 0.0)
            overlap_loose = float(details.get("overlap_raw_s", 0.0) or 0.0)
            overlap_final = float(overlap_raw)
            if overlap_strict > 0.0:
                overlap_final = overlap_strict
            overlap_loose = max(overlap_loose, overlap_final)
            votes_final = int(votes_raw)
            if details:
                votes_final = max(votes_final, int(details.get("votes_strict", 0) or 0))

            row = {
                "file_a": entries[i_idx]["path"],
                "file_b": entries[j_idx]["path"],
                "duration_a (s)": round(entries[i_idx]["duration"], 1),
                "duration_b (s)": round(entries[j_idx]["duration"], 1),
                "size_a (MB)": round(entries[i_idx]["size"] / (1024 * 1024), 2),
                "size_b (MB)": round(entries[j_idx]["size"] / (1024 * 1024), 2),
                "timeline_offset_s": round(offset_final, 1),
                "timeline_votes": int(votes_final),
                "timeline_overlap_s": round(float(overlap_final), 1),
                "match_confidence": _timeline_match_confidence(i_idx, j_idx, int(votes_final), float(overlap_final)),
                "timeline_seq_a": int(entries[i_idx]["seq_len"]),
                "timeline_seq_b": int(entries[j_idx]["seq_len"]),
                "timeline_unique_ratio_a": round(float(entries[i_idx]["timeline_unique_ratio"]), 3),
                "timeline_unique_ratio_b": round(float(entries[j_idx]["timeline_unique_ratio"]), 3),
                # Timeline-specific diagnostics.
                "timeline_drift_ratio": round(drift_ratio, 4),
                "timeline_overlap_raw_s": round(float(overlap_loose), 1),
                "timeline_overlap_strict_unbridged_s": round(float(details.get("overlap_strict_unbridged_s", overlap_final)), 1),
                "timeline_overlap_strict_s": round(float(overlap_final), 1),
                "timeline_segment_count_raw": int(details.get("segment_count_raw", 0) or 0),
                "timeline_segment_count_strict_unbridged": int(details.get("segment_count_strict_unbridged", 0) or 0),
                "timeline_segment_count_strict": int(details.get("segment_count_strict", 0) or 0),
                "timeline_segments_a_raw": str(details.get("segments_a_raw", "") or ""),
                "timeline_segments_b_raw": str(details.get("segments_b_raw", "") or ""),
                "timeline_segments_a_strict": str(details.get("segments_a_strict", "") or ""),
                "timeline_segments_b_strict": str(details.get("segments_b_strict", "") or ""),
                # Shared normalized fields for cross-mode consolidation.
                "drift_ratio": round(drift_ratio, 4),
                "overlap_raw_s": round(float(overlap_loose), 1),
                "overlap_strict_s": round(float(overlap_final), 1),
                "segment_count_strict": int(details.get("segment_count_strict", 0) or 0),
            }
            return row
        if use_mp:
            ctx = mp.get_context("spawn")
            chunksize = max(1, eval_total // (timeline_pair_workers * 8))
            last_status_t = time.time()
            with ctx.Pool(
                processes=timeline_pair_workers,
                initializer=init_pair_worker,
                initargs=(entries, params),
            ) as pool:
                for n, (i, j, ok, offset_s, votes, overlap_s) in enumerate(
                    pool.imap_unordered(eval_pair_worker, raw_pairs, chunksize=chunksize), 1
                ):
                    if ok:
                        results_rows.append(_build_timeline_result_row(i, j, offset_s, int(votes), float(overlap_s)))
                    elif _is_timeline_rescue_candidate(ok, int(votes), float(overlap_s)):
                        rescue_attempted += 1
                        rescue_row = _build_timeline_result_row(i, j, offset_s, int(votes), float(overlap_s))
                        if _timeline_row_passes_rescue(rescue_row):
                            results_rows.append(rescue_row)
                            rescue_accepted += 1
                    now = time.time()
                    if (n % eval_tick == 0) or (n == eval_total) or ((now - last_status_t) >= 10.0):
                        pct = int(round(100 * n / eval_total)) if eval_total else 100
                        elapsed = now - eval_t0
                        avg = elapsed / n if n else 0.0
                        eta = max(0.0, (eval_total - n) * avg)
                        accept_rate = (100.0 * len(results_rows) / n) if n else 0.0
                        print(
                            f"[progress] timeline {n}/{eval_total} ({pct}%) - "
                            f"{format_duration_auto(elapsed)} elapsed - ETA {format_duration_auto(eta)}"
                            f" - accepted {len(results_rows)} ({accept_rate:.1f}%)",
                            flush=True,
                        )
                        last_status_t = now
        else:
            init_pair_worker(entries, params)
            last_status_t = time.time()
            for n, (i, j) in enumerate(raw_pairs, 1):
                i, j, ok, offset_s, votes, overlap_s = eval_pair_worker((i, j))
                if ok:
                    results_rows.append(_build_timeline_result_row(i, j, offset_s, int(votes), float(overlap_s)))
                elif _is_timeline_rescue_candidate(ok, int(votes), float(overlap_s)):
                    rescue_attempted += 1
                    rescue_row = _build_timeline_result_row(i, j, offset_s, int(votes), float(overlap_s))
                    if _timeline_row_passes_rescue(rescue_row):
                        results_rows.append(rescue_row)
                        rescue_accepted += 1

                now = time.time()
                if (n % eval_tick == 0) or (n == eval_total) or ((now - last_status_t) >= 10.0):
                    pct = int(round(100 * n / eval_total)) if eval_total else 100
                    elapsed = now - eval_t0
                    avg = elapsed / n if n else 0.0
                    eta = max(0.0, (eval_total - n) * avg)
                    accept_rate = (100.0 * len(results_rows) / n) if n else 0.0
                    print(
                        f"[progress] timeline {n}/{eval_total} ({pct}%) - "
                        f"{format_duration_auto(elapsed)} elapsed - ETA {format_duration_auto(eta)}"
                        f" - accepted {len(results_rows)} ({accept_rate:.1f}%)",
                        flush=True,
                    )
                    last_status_t = now
        if rescue_attempted > 0:
            print(
                f"[timeline] postfit rescue: accepted {rescue_accepted}/{rescue_attempted} "
                f"near-miss pair(s)",
                flush=True,
            )

        columns = [
            "file_a", "file_b",
            "duration_a (s)", "duration_b (s)",
            "size_a (MB)", "size_b (MB)",
            "timeline_offset_s", "timeline_votes", "timeline_overlap_s",
            "match_confidence",
            "timeline_seq_a", "timeline_seq_b",
            "timeline_unique_ratio_a", "timeline_unique_ratio_b",
            "timeline_drift_ratio",
            "timeline_overlap_raw_s", "timeline_overlap_strict_s",
            "timeline_overlap_strict_unbridged_s",
            "timeline_segment_count_raw", "timeline_segment_count_strict", "timeline_segment_count_strict_unbridged",
            "timeline_segments_a_raw", "timeline_segments_b_raw",
            "timeline_segments_a_strict", "timeline_segments_b_strict",
            "drift_ratio", "overlap_raw_s", "overlap_strict_s", "segment_count_strict",
        ]
        df = pd.DataFrame(results_rows, columns=columns)
        if export_report:
            export_excel(df, report_path)
            if no_timeline_files or low_info_files:
                try:
                    wb = load_workbook(report_path)
                    if no_timeline_files:
                        ws = wb.create_sheet("No Timeline")
                        ws.append(["file_path"])
                        for path in sorted(no_timeline_files):
                            ws.append([path])
                        ws.freeze_panes = "A2"
                        max_len = max((len(p) for p in no_timeline_files), default=len("file_path"))
                        ws.column_dimensions["A"].width = min(max_len + 2, 120)
                    if low_info_files:
                        ws2 = wb.create_sheet("Low Timeline Info")
                        ws2.append(["file_path", "usable_fingerprints", "unique_ratio"])
                        for row in sorted(low_info_files, key=lambda r: r["file_path"]):
                            ws2.append([row["file_path"], row["usable_fingerprints"], row["unique_ratio"]])
                        ws2.freeze_panes = "A2"
                        max_len2 = max((len(r["file_path"]) for r in low_info_files), default=len("file_path"))
                        ws2.column_dimensions["A"].width = min(max_len2 + 2, 120)
                        ws2.column_dimensions["B"].width = 22
                        ws2.column_dimensions["C"].width = 14
                    wb.save(report_path)
                    if no_timeline_files:
                        print(f"[timeline] {len(no_timeline_files)} file(s) have no timeline hashes; listed in 'No Timeline' sheet.", flush=True)
                    if low_info_files:
                        print(f"[timeline] {len(low_info_files)} file(s) listed in 'Low Timeline Info' sheet.", flush=True)
                except Exception as e:
                    print(f"[timeline] Failed to write timeline diagnostics sheets: {e}", flush=True)
            print(f"[find_video_duplicates] Done in {format_duration_auto(time.time()-t0)} - "
                  f"{len(results_rows)} pairs saved", flush=True)
            if open_report:
                open_excel_file(report_path)
        else:
            print(f"[find_video_duplicates] Done in {format_duration_auto(time.time()-t0)} - "
                  f"{len(results_rows)} pairs found", flush=True)
        return df

    # If the user passed exactly two folders, put folder 0 on the A side.
    prefer_folder = 0 if len(directories) == 2 else None

    #  2) Metadata (+ legacy hashes only if needed)
    need_legacy = (refine_mode in ("legacy", "both"))
    results = []
    total_jobs = len(all_tasks)
    tick = max(1, total_jobs // 10)  # ~10 updates
    print(f"[stage] metadata scan - need_legacy={need_legacy} - {total_jobs} file(s)")
    meta_t0 = time.time()
    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as exec:
        # Keep file order: matching and report order must not depend on which file finishes first.
        for i, res in enumerate(exec.map(lambda t: _process_video(t, need_legacy=need_legacy), all_tasks), 1):
            if res:
                results.append(res)
            if (i % tick == 0) or (i == total_jobs):
                pct = int(round(100 * i / total_jobs))
                elapsed = time.time() - meta_t0
                print(f"[progress] metadata {i}/{total_jobs} ({pct}%) - "
                      f"{format_duration_auto(elapsed)} elapsed", flush=True)

    # Unpack basics
    paths, folder_ids, durations, sizes = [], [], [], []
    for path, fid, fps, cnt, avg_hex, seq, file_size, duration in results:
        paths.append(path)
        folder_ids.append(fid)
        durations.append(duration)
        sizes.append(file_size)

    #  3) Anchors precompute (parallel) if needed
    anchors_cache: dict[int, dict] = {}
    if refine_mode in ("anchors", "both"):
        vhs = VideoHashStore()
        total_jobs = len(paths)
        print(f"[stage] inspecting anchors cache for {total_jobs} file(s)", flush=True)
        planned_anchor_hits = 0
        planned_anchor_miss_reasons = {}
        for p in paths:
            cache_plan = vhs.inspect_anchor_cache(p, window_s=ANCHOR_WINDOW_S, step_s=ANCHOR_STEP_S)
            if cache_plan.get("cache_hit"):
                planned_anchor_hits += 1
            else:
                reason = str(cache_plan.get("cache_miss_reason") or "unknown")
                planned_anchor_miss_reasons[reason] = planned_anchor_miss_reasons.get(reason, 0) + 1
        planned_anchor_build = max(0, total_jobs - planned_anchor_hits)
        print(f"[anchors-cache] plan: cached={planned_anchor_hits}, to_compute={planned_anchor_build}", flush=True)
        if planned_anchor_miss_reasons:
            reasons = ", ".join(f"{k}={planned_anchor_miss_reasons[k]}" for k in sorted(planned_anchor_miss_reasons))
            print(f"[anchors-cache] plan reasons: {reasons}", flush=True)
        print(f"[stage] anchors precompute - {total_jobs} file(s) ({planned_anchor_build} to compute)", flush=True)
        anc_t0 = time.time()
        next_anchor_save_t = anc_t0 + float(CACHE_AUTOSAVE_SECONDS)

        def _build(idx_path):
            idx, p = idx_path
            anc, _ = vhs.get_anchors(
                p,
                window_s=ANCHOR_WINDOW_S,
                step_s=ANCHOR_STEP_S,
            )
            return idx, anc

        with concurrent.futures.ThreadPoolExecutor(max_workers=ANCHOR_WORKERS) as exec:
            futures = {exec.submit(_build, (idx, p)): idx for idx, p in enumerate(paths)}
            done_count = 0
            last_print = 0.0
            pending = set(futures.keys())

            while pending:
                # wait up to 10s to either get completions or emit a heartbeat
                done, pending = concurrent.futures.wait(
                    pending,
                    timeout=10.0,
                    return_when=concurrent.futures.FIRST_COMPLETED,
                )

                # collect finished tasks
                for fut in done:
                    idx, anc = fut.result()
                    anchors_cache[idx] = anc
                    done_count += 1

                # heartbeat every 10s (or on completion)
                now = time.time()
                if now >= next_anchor_save_t:
                    vhs.save_if_dirty()
                    next_anchor_save_t = now + float(CACHE_AUTOSAVE_SECONDS)
                if (now - last_print) >= 10.0 or not pending:
                    pct = int(round(100 * done_count / total_jobs)) if total_jobs else 100
                    elapsed = now - anc_t0
                    avg = (elapsed / done_count) if done_count else 0.0
                    eta = max(0.0, (total_jobs - done_count) * avg) if done_count else 0.0
                    print(f"[progress] anchors {done_count}/{total_jobs} ({pct}%) - "
                          f"{format_duration_auto(elapsed)} elapsed - ~{format_duration_auto(avg)}/file"
                          f" - ETA {format_duration_auto(eta)}",
                          flush=True)
                    last_print = now
        vhs.save_if_dirty()

    #  4) Candidate pairs
    if refine_mode == "anchors":
        # Direct all-pairs (unique), with an ultra-cheap duration sanity gate.
        raw_pairs = set()
        N = len(paths)
        for i in range(N):
            for j in range(i + 1, N):
                if paths[i] == paths[j]:
                    continue  # skip self-pairs even if the same file appears twice
                if not self_compare and folder_ids[i] == folder_ids[j]:
                    continue
                if max(durations[i], durations[j]) <= 0:
                    continue
                shorter_dur = min(durations[i], durations[j])
                ratio = shorter_dur / max(durations[i], durations[j])
                eff_ratio_min = effective_duration_ratio_min(shorter_dur, DURATION_RATIO_MIN)
                if ratio < eff_ratio_min:
                    continue
                a, b = order_pair(i, j, folder_ids, paths, prefer_folder)
                raw_pairs.add((a, b))
        print(f"[find_video_duplicates] (anchors) {len(raw_pairs)} candidate pairs (no FAISS)", flush=True)
        faiss_dist = {}  # not used in anchors mode

    else:
        # legacy / both: FAISS shortlist on legacy avg hash
        print(f"[stage] FAISS shortlist (legacy avg hash) - {len(paths)} vector(s)")
        avg_vecs = []
        seqs = []  # legacy sparse sequences for aligner
        for (_, _, _, _, avg_hex, seq, _, _) in results:
            avg_vecs.append(hex_to_vec(avg_hex))
            seqs.append(seq)

        mat = np.stack(avg_vecs).astype("float32")
        index = faiss.IndexFlatL2(mat.shape[1])
        if use_gpu and hasattr(faiss, "StandardGpuResources"):  # absent from faiss-cpu
            res = faiss.StandardGpuResources()
            index = faiss.index_cpu_to_gpu(res, 0, index)
        index.add(mat)
        D, I = index.search(mat, top_k + 1)
        print(f"[find_video_duplicates] FAISS search done", flush=True)

        raw_pairs = set()
        for i, (drow, idxrow) in enumerate(zip(D, I)):
            for dist, j in zip(drow, idxrow):
                if paths[i] == paths[j]:
                    continue  # skip self-pairs even if the same file appears twice
                if i == j or dist > faiss_threshold:
                    continue
                if not self_compare and folder_ids[i] == folder_ids[j]:
                    continue
                a, b = order_pair(i, j, folder_ids, paths, prefer_folder)
                raw_pairs.add((a, b))
        print(f"[find_video_duplicates] {len(raw_pairs)} candidate pairs", flush=True)

        # Distance lookup for report
        faiss_dist = {(i, j): float(D[i][k])
                      for i, (drow, idxrow) in enumerate(zip(D, I))
                      for k, j in enumerate(idxrow) if i != j}

    #  5) Evaluate candidates
    results_rows = []
    eval_total = len(raw_pairs)
    eval_tick = max(1, eval_total // 10)
    print(f"[stage] evaluating candidates - {eval_total} pair(s)")
    eval_t0 = time.time()
    last_eval_status_t = eval_t0
    seen_pairs: set[tuple[str, str]] = set()

    for n, (i, j) in enumerate(sorted(raw_pairs), 1):
        row = {
            "file_a": paths[i],
            "file_b": paths[j],
            "size_a (MB)": round(sizes[i] / (1024 * 1024), 2),
            "size_b (MB)": round(sizes[j] / (1024 * 1024), 2),
            "duration_a (s)": round(durations[i], 1),
            "duration_b (s)": round(durations[j], 1),
        }
        # Drop exact duplicates across modes/passes (path-level)
        pair_key = (row["file_a"], row["file_b"])
        if pair_key in seen_pairs:
            continue
        seen_pairs.add(pair_key)

        if refine_mode != "anchors":
            # Only legacy/both have meaningful FAISS distances to display
            row["avg_frame_diff (064)"] = faiss_dist.get((i, j), faiss_dist.get((j, i)))

        legacy_ok = False
        anchors_ok = False
        legacy_score = 0.0
        anchors_score = 0.0

        # Legacy refine (only if mode needs it)
        if refine_mode in ("legacy", "both"):
            seq_i = results[i][5]
            seq_j = results[j][5]
            sec_per = (durations[i] / len(seq_i)) if seq_i else float('inf')
            max_shift = int(align_offset_limit_s / sec_per) if math.isfinite(sec_per) and sec_per > 0 else 0
            best_h, best_ts = aligned_distance_and_time_limited(
                seq_i, seq_j, max_shift, align_offset_limit_s
            )
            legacy_ok = (best_h <= align_threshold)
            row.update({
                "legacy_best_aligned_diff (064)": best_h,
                "legacy_time_shift_s": round(best_ts, 1),
            })
            dist_score = max(0.0, 1.0 - (float(best_h) / max(1.0, float(align_threshold) * 1.5)))
            shift_score = max(0.0, 1.0 - (abs(float(best_ts)) / max(1.0, float(align_offset_limit_s) * 1.5)))
            legacy_score = 0.8 * dist_score + 0.2 * shift_score

        # Anchors refine (only if mode needs it)
        if refine_mode in ("anchors", "both"):
            ancA = anchors_cache[i]
            ancB = anchors_cache[j]
            stats = compare_anchors(ancA, ancB, hamming_thresh=ANCHOR_HAMMING_THRESH)
            ok, relation = decide_subset_match(
                stats,
                min_fraction=ANCHOR_MIN_FRACTION,
                max_mad_s=ANCHOR_MAX_MAD_S
            )
            anchors_ok = ok

            # Directional roles by duration (5% tolerance = ambiguous)
            relation_dir = relation
            full_clip = None
            subset_clip = None
            subset_start_in_full_s = None

            if ok and relation in ("first_partfull", "second_partfull"):
                durA, durB = durations[i], durations[j]
                if durA > 1.05 * durB:
                    full_clip, subset_clip = "A", "B"
                elif durB > 1.05 * durA:
                    full_clip, subset_clip = "B", "A"

                if full_clip and subset_clip:
                    if relation == "first_partfull":
                        # STARTSTART offsets, ordered subsetfull
                        if subset_clip == "A":
                            med, _mad, _ = median_offset_ordered(ancA["start"], ancB["start"],
                                                                  hamming_thresh=ANCHOR_HAMMING_THRESH)
                        else:
                            med, _mad, _ = median_offset_ordered(ancB["start"], ancA["start"],
                                                                  hamming_thresh=ANCHOR_HAMMING_THRESH)
                        subset_start_in_full_s = round(-med, 1)
                        relation_dir = f"{full_clip}=full, {subset_clip}=first_part"

                    elif relation == "second_partfull":
                        # ENDEND offsets, ordered subsetfull
                        if subset_clip == "A":
                            med, _mad, _ = median_offset_ordered(ancA["end"], ancB["end"],
                                                                  hamming_thresh=ANCHOR_HAMMING_THRESH)
                        else:
                            med, _mad, _ = median_offset_ordered(ancB["end"], ancA["end"],
                                                                  hamming_thresh=ANCHOR_HAMMING_THRESH)
                        subset_start_in_full_s = round(-med, 1)
                        relation_dir = f"{full_clip}=full, {subset_clip}=second_part"

            row.update({
                "relation": relation,
                "relation_dir": relation_dir,
                "full_clip": full_clip,
                "subset_clip": subset_clip,
                "subset_start_in_full_s": subset_start_in_full_s,
                "subset_start_mm:ss": format_mmss(subset_start_in_full_s),
                # symmetric quality stats for transparency
                "start_match_fraction": round(stats["start_fraction"], 3),
                "start_offset_s": round(stats["start_offset_s"], 1),
                "start_offset_mad_s": (round(stats["start_mad_s"], 1)
                                       if math.isfinite(stats["start_mad_s"]) else None),
                "end_match_fraction": round(stats["end_fraction"], 3),
                "end_offset_s": round(stats["end_offset_s"], 1),
                "end_offset_mad_s": (round(stats["end_mad_s"], 1)
                                     if math.isfinite(stats["end_mad_s"]) else None),
            })
            frac_score = max(float(stats["start_fraction"]), float(stats["end_fraction"]))
            mad_candidates = [stats["start_mad_s"], stats["end_mad_s"]]
            finite_mads = [float(m) for m in mad_candidates if math.isfinite(float(m))]
            if finite_mads:
                mad_score = max(0.0, 1.0 - (min(finite_mads) / max(1e-6, float(ANCHOR_MAX_MAD_S) * 2.0)))
            else:
                mad_score = 0.0
            anchors_score = 0.75 * frac_score + 0.25 * mad_score

        keep = ((refine_mode == "legacy"  and legacy_ok) or
                (refine_mode == "anchors" and anchors_ok) or
                (refine_mode == "both"    and (legacy_ok or anchors_ok)))
        if keep:
            if refine_mode == "legacy":
                pair_score = legacy_score
            elif refine_mode == "anchors":
                pair_score = anchors_score
            else:
                pair_score = max(legacy_score, anchors_score)
            row["match_confidence"] = round(float(pair_score), 3)
            results_rows.append(row)

        now = time.time()
        if (n % eval_tick == 0) or (n == eval_total) or ((now - last_eval_status_t) >= 10.0):
            pct = int(round(100 * n / eval_total)) if eval_total else 100
            elapsed = now - eval_t0
            avg = elapsed / n if n else 0.0
            eta = max(0.0, (eval_total - n) * avg)
            accept_rate = (100.0 * len(results_rows) / n) if n else 0.0
            print(
                f"[progress] evaluate {n}/{eval_total} ({pct}%) - "
                f"{format_duration_auto(elapsed)} elapsed - ETA {format_duration_auto(eta)}"
                f" - accepted {len(results_rows)} ({accept_rate:.1f}%)",
                flush=True,
            )
            last_eval_status_t = now

    #  6) Export
    if refine_mode == "legacy":
        columns = [
            "file_a", "file_b",
            "duration_a (s)", "duration_b (s)",
            "size_a (MB)", "size_b (MB)",
            "match_confidence",
            "avg_frame_diff (064)",
            "legacy_best_aligned_diff (064)",
            "legacy_time_shift_s",
        ]
    elif refine_mode == "anchors":
        columns = [
            "file_a", "file_b",
            "duration_a (s)", "duration_b (s)",
            "size_a (MB)", "size_b (MB)",
            "match_confidence",
            "relation", "relation_dir", "full_clip", "subset_clip",
            "subset_start_in_full_s", "subset_start_mm:ss",
            "start_match_fraction", "start_offset_s", "start_offset_mad_s",
            "end_match_fraction",   "end_offset_s",   "end_offset_mad_s",
        ]
    else:  # both
        columns = [
            "file_a", "file_b",
            "duration_a (s)", "duration_b (s)",
            "size_a (MB)", "size_b (MB)",
            "match_confidence",
            "avg_frame_diff (064)",
            # legacy
            "legacy_best_aligned_diff (064)",
            "legacy_time_shift_s",
            # anchors
            "relation", "relation_dir", "full_clip", "subset_clip",
            "subset_start_in_full_s", "subset_start_mm:ss",
            "start_match_fraction", "start_offset_s", "start_offset_mad_s",
            "end_match_fraction",   "end_offset_s",   "end_offset_mad_s",
        ]

    filtered = [{k: r.get(k, None) for k in columns} for r in results_rows]
    df = pd.DataFrame(filtered, columns=columns)

    if export_report:
        export_excel(df, report_path)
        print(f"[find_video_duplicates] Done in {format_duration_auto(time.time()-t0)} - "
              f"{len(results_rows)} pairs saved", flush=True)
        if open_report:
            open_excel_file(report_path)
    else:
        print(f"[find_video_duplicates] Done in {format_duration_auto(time.time()-t0)} - "
              f"{len(results_rows)} pairs found", flush=True)
    return df


def list_videos_missing_duplicates(
    folder_a: str,
    folder_b: str,
    report_path: str | None = None,
    refine_mode: str = "anchors",
    faiss_threshold: float = FAISS_THRESHOLD,
    align_threshold: float = ALIGN_THRESHOLD,
    align_offset_limit_s: float = ALIGN_OFFSET_LIMIT_S,
) -> pd.DataFrame:
    """
    Compare two folders and list videos in folder_a that have no match in folder_b.
    Writes a single-column Excel report to reports/ and returns the DataFrame.
    """
    from funcs import get_list_of_files  # local import avoids circularity

    if report_path is None:
        report_path = os.path.join(REPORTS_DIR, "missing_from_folder_b.xlsx")

    all_a = get_list_of_files(folder_a)
    videos_a = sorted(
        f for f in all_a
        if Path(f).suffix.lower() in EXTS
        and '_gsdata_' not in f
        and not Path(f).name.startswith("._")
    )

    matches_df = find_video_duplicates(
        directories=[folder_a, folder_b],
        faiss_threshold=faiss_threshold,
        align_threshold=align_threshold,
        align_offset_limit_s=align_offset_limit_s,
        self_compare=False,
        report_path=os.path.join(REPORTS_DIR, "temp_duplicates_report.xlsx"),
        refine_mode=refine_mode,
        export_report=False,
        open_report=False,
    )

    matched_a = set(matches_df["file_a"]) if not matches_df.empty else set()
    missing = [path for path in videos_a if path not in matched_a]

    out_df = pd.DataFrame({"missing_in_folder_b": missing})
    export_excel(out_df, report_path)
    return out_df


def consolidate_dedupe_reports(
    report_paths: list[str] | None = None,
    *,
    report_dfs: list[tuple[str, pd.DataFrame]] | None = None,
    folder_a: str | None = None,
    folder_b: str | None = None,
    output_path: str | None = None,
    state_source_path: str | None = None,
    timestamp_report_path: str | None = None,
    metrics_whitelist: dict[str, list[str]] | None = None,
    mode_weights: dict[str, float] | None = None,
) -> pd.DataFrame:
    """
    Consolidate multiple dedupe reports into one file with per-mode flags.

    - report_paths: list of Excel report paths. If None, uses canonical report names
      (anchors/legacy/audio/timeline) when present.
    - report_dfs: optional list of (mode_name, DataFrame) to consolidate without reading Excel.
    - folder_a/folder_b: optional folder paths used to canonicalize A/B ordering
      and to generate unmatched lists.
    - timestamp_report_path: optional per-file OSD timestamp report path
      (from scan_video_timestamps). If present, adds date-range columns for file_a/file_b.
    - metrics_whitelist: optional {mode: [col, ...]} to keep only selected metrics.
    - mode_weights: optional {mode: weight} for confidence scoring (default 1.0 each).

    Output Excel has sheets:
    - Rename_Queue (primary workflow; grouped file rows with separators)
    - Rename_Done (optional; rows marked done/completed/archived on prior run)
    - Remux_Plan (A-side unique segments above threshold, for preservation/remux planning)
    - Edit_Plan (manual multi-part rebuild/concat plan)
    - Consolidated (pair-level detail for deeper inspection)
    - A_Coverage (all folder-A files, counterpart file-B names, and coverage metrics)
    - B_Coverage (all folder-B files, counterpart file-A names, and coverage metrics)
    - Unmatched_A / Unmatched_B (when folders provided)
    Returns the consolidated DataFrame.
    """
    if output_path is None:
        output_path = os.path.join(REPORTS_DIR, "dedupe_consolidated.xlsx")

    # Track mode names and merged rows keyed by canonicalized paths.
    mode_names: list[str] = []
    rows_by_key: dict[tuple[str, str], dict] = {}
    display_by_key: dict[tuple[str, str], tuple[str, str]] = {}

    def _unique_mode_name(base: str) -> str:
        mode = base
        n = 2
        while mode in mode_names:
            mode = f"{base}_{n}"
            n += 1
        mode_names.append(mode)
        return mode

    def _ingest_df(mode: str, df: pd.DataFrame, source_label: str) -> None:
        if df.empty:
            print(f"[consolidate] Empty report: {source_label}")
            return

        cols_norm = {normalize_col_name(c): c for c in df.columns}
        col_a = cols_norm.get("file_a") or cols_norm.get("file_a_path") or cols_norm.get("file_a_full")
        col_b = cols_norm.get("file_b") or cols_norm.get("file_b_path") or cols_norm.get("file_b_full")
        if not col_a or not col_b:
            raise ValueError(f"Report {source_label} missing file_a/file_b columns.")

        for _, row in df.iterrows():
            file_a = row.get(col_a)
            file_b = row.get(col_b)
            if not isinstance(file_a, str) or not isinstance(file_b, str):
                continue

            a, b = canonicalize_pair(file_a, file_b, folder_a, folder_b)
            key = (os.path.normcase(os.path.normpath(a)), os.path.normcase(os.path.normpath(b)))

            if key not in rows_by_key:
                rows_by_key[key] = {"file_a": a, "file_b": b}
                display_by_key[key] = (a, b)

            rows_by_key[key][f"matched_by_{mode}"] = True

            # Carry over metrics (mode-prefixed) when present.
            if metrics_whitelist is not None:
                allowed = set(metrics_whitelist.get(mode, []))
            else:
                allowed = None
            for col in df.columns:
                if col in (col_a, col_b):
                    continue
                if allowed is not None and col not in allowed:
                    continue
                val = row.get(col)
                if pd.isna(val):
                    continue
                out_col = f"{mode}__{col}"
                if out_col not in rows_by_key[key]:
                    rows_by_key[key][out_col] = val

    any_sources = False

    if report_dfs:
        for mode_label, df in report_dfs:
            mode = _unique_mode_name(sanitize_mode_name(mode_label))
            _ingest_df(mode, df, mode_label)
            any_sources = True

    if report_paths is None:
        report_paths = [
            os.path.join(REPORTS_DIR, "dedupe_anchors.xlsx"),
            os.path.join(REPORTS_DIR, "dedupe_legacy.xlsx"),
            os.path.join(REPORTS_DIR, "dedupe_audio.xlsx"),
            os.path.join(REPORTS_DIR, "dedupe_timeline.xlsx"),
        ]
    if report_paths:
        for requested_path in report_paths:
            resolved_path, used_archive = resolve_report_path(requested_path)
            if not resolved_path:
                print(f"[consolidate] Skipping missing report: {requested_path}")
                continue
            if used_archive:
                print(
                    f"[consolidate] Using archived fallback for {requested_path}: {resolved_path}",
                    flush=True,
                )
            # Infer mode from the requested canonical path so archived timestamped
            # filenames still map to stable mode labels (e.g., timeline/anchors).
            mode = _unique_mode_name(infer_mode_from_path(requested_path))
            df = pd.read_excel(resolved_path)
            _ingest_df(mode, df, resolved_path)
            any_sources = True

    if not any_sources:
        raise FileNotFoundError(
            "No report paths/DataFrames provided and no canonical dedupe reports found in reports/."
        )

    # Build consolidated DataFrame with missing flags defaulting to False.
    records = []
    for key, rec in rows_by_key.items():
        rec_out = dict(rec)
        for mode in mode_names:
            rec_out.setdefault(f"matched_by_{mode}", False)
        modes_list = [m for m in mode_names if rec_out.get(f"matched_by_{m}")]
        rec_out["modes"] = ", ".join(modes_list)
        records.append(rec_out)

    df_out = pd.DataFrame(records)
    if df_out.empty:
        print("[consolidate] No rows to export.")
        return df_out

    def _norm_metric_key(name: str) -> str:
        return "".join(ch if ch.isalnum() else "_" for ch in name.lower())

    def _metric_map_for_mode(mode: str) -> dict[str, str]:
        prefix = f"{mode}__"
        out = {}
        for col in df_out.columns:
            if col.startswith(prefix):
                key = _norm_metric_key(col[len(prefix):])
                out[key] = col
        return out

    def _series_from(df: pd.DataFrame, col: str) -> pd.Series:
        s = df[col]
        try:
            if pd.api.types.is_timedelta64_dtype(s):
                return pd.Series(s.dt.total_seconds(), index=s.index, dtype=float)
        except Exception:
            pass
        try:
            if pd.api.types.is_object_dtype(s):
                sample = s.dropna().head(5).tolist()
                if sample and all(hasattr(v, "total_seconds") for v in sample):
                    return pd.Series(
                        [float(v.total_seconds()) if hasattr(v, "total_seconds") else np.nan for v in s],
                        index=s.index,
                        dtype=float,
                    )
        except Exception:
            pass
        return pd.to_numeric(s, errors="coerce")

    def _clip01(s: pd.Series) -> pd.Series:
        return s.clip(lower=0.0, upper=1.0)

    # Optional OSD timestamp enrichment (per-file metadata, independent of match mode).
    timestamp_map = load_timestamp_metadata_from_report(timestamp_report_path)
    if timestamp_map:
        print(f"[consolidate] loaded timestamp metadata for {len(timestamp_map)} file(s)", flush=True)

    timestamp_candidates_cache: dict[str, list[dict]] = {}
    vhs_ts = VideoHashStore()

    def _format_hms_compact(seconds: float) -> str:
        total = max(0, int(round(float(seconds))))
        h = total // 3600
        m = (total % 3600) // 60
        s = total % 60
        return f"{h:d}:{m:02d}:{s:02d}"

    def _get_timestamp_candidates(path: str) -> list[dict]:
        norm = normalize_path(path)
        cached = timestamp_candidates_cache.get(norm)
        if cached is not None:
            return cached
        try:
            entry = vhs_ts._data.get(path) or {}
            osd_entry = entry.get("osd_dates") if isinstance(entry, dict) else {}
            candidates = ((osd_entry or {}).get("data") or {}).get("candidates", []) or []
            out = [c for c in candidates if isinstance(c, dict)]
        except Exception:
            out = []
        timestamp_candidates_cache[norm] = out
        return out

    def _summarize_timestamp_interval(path: str, start_s: float, end_s: float) -> tuple[str, str]:
        if not isinstance(path, str) or not path.strip():
            return "", ""
        lo = max(0.0, float(start_s))
        hi = max(lo, float(end_s))
        candidates = []
        for cand in _get_timestamp_candidates(path):
            t_s = pd.to_numeric(cand.get("t_s"), errors="coerce")
            if pd.isna(t_s):
                continue
            t_f = float(t_s)
            if lo <= t_f <= hi:
                candidates.append(cand)
        if not candidates:
            return "", ""
        summary = summarize_osd_candidates(candidates)
        return (
            str(summary.get("osd_month_year_start", "") or ""),
            str(summary.get("osd_month_year_end", "") or ""),
        )

    def _map_trimmed_rel_to_abs(
        rel_intervals: list[tuple[float, float]],
        trim_head_s: float,
        dead_regions_abs: list[tuple[float, float]] | None = None,
    ) -> list[tuple[float, float]]:
        """
        Map trim-head-relative intervals back to source-file time.

        If internal dead regions were removed from the playable basis, the relative
        timeline has those holes collapsed out. Reinsert them when mapping back to
        source time so remux/snippet intervals line up with the original file.
        """
        head = max(0.0, float(trim_head_s))
        dead_sorted = merge_intervals_simple(list(dead_regions_abs or []), gap_tolerance_s=0.0)

        def _map_point(rel_t: float) -> float:
            abs_t = head + float(rel_t)
            for ds, de in dead_sorted:
                ds_f = float(ds)
                de_f = float(de)
                if de_f <= head:
                    continue
                insert_at = max(head, ds_f)
                if abs_t >= insert_at:
                    abs_t += max(0.0, de_f - insert_at)
            return abs_t

        out: list[tuple[float, float]] = []
        for s, e in rel_intervals:
            s_f = float(s)
            e_f = float(e)
            if e_f <= s_f:
                continue
            out.append((_map_point(s_f), _map_point(e_f)))
        return _merge_intervals(out, gap_tolerance_s=0.0)

    # Confidence scoring:
    # - per-mode strengths stay in [0,1]
    # - evidence_score = weighted average over matched modes only (quality of evidence)
    # - consensus_score = fraction of total mode-weight that matched (cross-technique agreement)
    # - confidence_score = blend of quality + agreement
    matched_cols = [f"matched_by_{m}" for m in mode_names]
    if matched_cols:
        weights = {m: 1.0 for m in mode_names}
        if mode_weights:
            for m, w in mode_weights.items():
                if m in weights:
                    try:
                        weights[m] = float(w)
                    except Exception:
                        pass
        total_w = sum(max(0.0, weights[m]) for m in mode_names)
        if total_w <= 0:
            total_w = float(len(mode_names))
            weights = {m: 1.0 for m in mode_names}

        df_out["matched_by_count"] = df_out[matched_cols].sum(axis=1).astype(int)

        strength_cols: dict[str, pd.Series] = {}

        def _ratio_score(series: pd.Series, pivot: float) -> pd.Series:
            p = max(1e-6, float(pivot))
            s = pd.to_numeric(series, errors="coerce").fillna(0.0)
            return _clip01(s / (s + p))

        for mode in mode_names:
            mcols = _metric_map_for_mode(mode)
            strength = None

            # Anchors-style metrics.
            if ("start_match_fraction" in mcols) or ("end_match_fraction" in mcols):
                start = (_series_from(df_out, mcols.get("start_match_fraction", ""))
                         if "start_match_fraction" in mcols else pd.Series(np.nan, index=df_out.index))
                end = (_series_from(df_out, mcols.get("end_match_fraction", ""))
                       if "end_match_fraction" in mcols else pd.Series(np.nan, index=df_out.index))
                frac = pd.concat([start, end], axis=1).max(axis=1)

                mad_start = (_series_from(df_out, mcols.get("start_offset_mad_s", ""))
                             if "start_offset_mad_s" in mcols else pd.Series(np.nan, index=df_out.index))
                mad_end = (_series_from(df_out, mcols.get("end_offset_mad_s", ""))
                           if "end_offset_mad_s" in mcols else pd.Series(np.nan, index=df_out.index))
                mad = pd.concat([mad_start, mad_end], axis=1).min(axis=1)

                mad_score = pd.Series(1.0, index=df_out.index)
                mad_score = mad_score.where(mad.isna(), 1.0 - (mad / max(1.0, ANCHOR_MAX_MAD_S * 2.0)))
                frac_score = _clip01(frac.fillna(0.0))
                strength = _clip01(0.8 * frac_score + 0.2 * _clip01(mad_score.fillna(1.0)))

            # Timeline-style metrics.
            if ("timeline_votes" in mcols) or ("timeline_overlap_s" in mcols) or ("overlap_strict_s" in mcols):
                votes = (_series_from(df_out, mcols.get("timeline_votes", ""))
                         if "timeline_votes" in mcols else pd.Series(np.nan, index=df_out.index))
                overlap_col = (
                    mcols.get("timeline_overlap_strict_s")
                    or mcols.get("overlap_strict_s")
                    or mcols.get("timeline_overlap_s")
                )
                overlap = (_series_from(df_out, overlap_col)
                           if overlap_col else pd.Series(np.nan, index=df_out.index))
                votes_score = _ratio_score(votes, max(600.0, TIMELINE_MIN_VOTES * 20.0))
                overlap_score = _ratio_score(overlap, max(90.0, TIMELINE_MIN_OVERLAP_S * 0.8))
                tl_strength = _clip01(0.55 * votes_score + 0.45 * overlap_score)
                strength = tl_strength if strength is None else _clip01(pd.concat([strength, tl_strength], axis=1).max(axis=1))

            # Audio-style metrics.
            if ("audio_votes" in mcols) or ("audio_overlap_s" in mcols):
                votes = (_series_from(df_out, mcols.get("audio_votes", ""))
                         if "audio_votes" in mcols else pd.Series(np.nan, index=df_out.index))
                overlap = (_series_from(df_out, mcols.get("audio_overlap_s", ""))
                           if "audio_overlap_s" in mcols else pd.Series(np.nan, index=df_out.index))
                votes_score = _ratio_score(votes, max(900.0, AUDIO_MIN_VOTES * 120.0))
                overlap_score = _ratio_score(overlap, max(70.0, AUDIO_MIN_OVERLAP_S * 1.2))
                au_strength = _clip01(0.55 * votes_score + 0.45 * overlap_score)
                strength = au_strength if strength is None else _clip01(pd.concat([strength, au_strength], axis=1).max(axis=1))

            # Legacy-style metrics.
            legacy_key = "legacy_best_aligned_diff_0_64"
            avg_key = "avg_frame_diff_0_64"
            legacy_col = mcols.get(legacy_key) or mcols.get(avg_key)
            if legacy_col:
                diff = _series_from(df_out, legacy_col)
                leg_strength = _clip01(1.0 - (diff / 64.0))
                strength = leg_strength if strength is None else _clip01(pd.concat([strength, leg_strength], axis=1).max(axis=1))

            # Fallback: if matched but no usable metrics, treat as 1.0.
            if strength is None:
                strength = df_out[f"matched_by_{mode}"].astype(float)
            else:
                strength = strength.where(df_out[f"matched_by_{mode}"], 0.0)

            strength_cols[mode] = strength
            df_out[f"strength_{mode}"] = strength.round(3)

        weighted_strength = sum(strength_cols[m] * max(0.0, weights[m]) for m in mode_names)
        weighted_presence = sum(
            df_out[f"matched_by_{m}"].astype(float) * max(0.0, weights[m]) for m in mode_names
        )
        weighted_presence_safe = weighted_presence.replace(0.0, np.nan)
        evidence_score = (weighted_strength / weighted_presence_safe).fillna(0.0)
        consensus_score = _clip01(weighted_presence / total_w)
        confidence_score = _clip01(0.70 * evidence_score + 0.30 * consensus_score)

        df_out["evidence_score"] = (100.0 * evidence_score).round(1)
        df_out["consensus_score"] = (100.0 * consensus_score).round(1)
        df_out["confidence_score"] = (100.0 * confidence_score).round(1)
    else:
        df_out["matched_by_count"] = 0
        df_out["evidence_score"] = 0.0
        df_out["consensus_score"] = 0.0
        df_out["confidence_score"] = 0.0

    # Anchor full<->full support is useful, but not sufficient on its own:
    # start/end can still match while the middle differs. Use it only to decide
    # which timeline-partial rows deserve targeted A-side content recovery.
    anchor_full_full_pre = pd.Series(False, index=df_out.index, dtype=bool)
    for mode in mode_names:
        rel_col = _metric_map_for_mode(mode).get("relation_dir")
        if not rel_col:
            continue
        rel = (
            df_out[rel_col]
            .fillna("")
            .astype(str)
            .str.replace(" ", "", regex=False)
            .str.replace("↔", "<->", regex=False)
            .str.replace("â†”", "<->", regex=False)
            .str.lower()
        )
        matched = df_out[f"matched_by_{mode}"].astype(bool)
        strength = pd.to_numeric(
            df_out.get(f"strength_{mode}", pd.Series(0.0, index=df_out.index)),
            errors="coerce",
        ).fillna(0.0)
        anchor_full_full_pre = anchor_full_full_pre | (matched & rel.eq("full<->full") & (strength >= 0.90))

    def _map_timestamp_field(path_series: pd.Series, field: str, *, default):
        if not timestamp_map:
            return pd.Series([default] * len(path_series), index=path_series.index)
        return path_series.map(
            lambda p: timestamp_map.get(normalize_path(p), {}).get(field, default) if isinstance(p, str) else default
        )

    file_a_series_ts = df_out["file_a"].astype(str)
    file_b_series_ts = df_out["file_b"].astype(str)
    df_out["file_a_osd_month_year_start"] = _map_timestamp_field(file_a_series_ts, "start", default="").astype(str)
    df_out["file_a_osd_month_year_end"] = _map_timestamp_field(file_a_series_ts, "end", default="").astype(str)
    df_out["file_a_osd_span_months"] = pd.to_numeric(
        _map_timestamp_field(file_a_series_ts, "span_months", default=0), errors="coerce"
    ).fillna(0).astype(int)
    df_out["file_a_osd_hits"] = pd.to_numeric(
        _map_timestamp_field(file_a_series_ts, "hits", default=0), errors="coerce"
    ).fillna(0).astype(int)
    df_out["file_a_osd_status"] = _map_timestamp_field(file_a_series_ts, "status", default="").astype(str)
    df_out["file_a_osd_out_of_order"] = _map_timestamp_field(file_a_series_ts, "out_of_order", default=False).astype(bool)

    df_out["file_b_osd_month_year_start"] = _map_timestamp_field(file_b_series_ts, "start", default="").astype(str)
    df_out["file_b_osd_month_year_end"] = _map_timestamp_field(file_b_series_ts, "end", default="").astype(str)
    df_out["file_b_osd_span_months"] = pd.to_numeric(
        _map_timestamp_field(file_b_series_ts, "span_months", default=0), errors="coerce"
    ).fillna(0).astype(int)
    df_out["file_b_osd_hits"] = pd.to_numeric(
        _map_timestamp_field(file_b_series_ts, "hits", default=0), errors="coerce"
    ).fillna(0).astype(int)
    df_out["file_b_osd_status"] = _map_timestamp_field(file_b_series_ts, "status", default="").astype(str)
    df_out["file_b_osd_out_of_order"] = _map_timestamp_field(file_b_series_ts, "out_of_order", default=False).astype(bool)

    # Group-level review helpers.
    df_out["group_candidate_count"] = df_out.groupby("file_b")["file_a"].transform("size").astype(int)
    df_out["group_best_confidence"] = df_out.groupby("file_b")["confidence_score"].transform("max")
    df_out["group_second_confidence"] = df_out.groupby("file_b")["confidence_score"].transform(
        lambda s: float(s.nlargest(2).iloc[-1]) if len(s) >= 2 else np.nan
    )
    df_out["group_confidence_gap"] = (
        df_out["group_best_confidence"] - df_out["group_second_confidence"]
    ).fillna(df_out["group_best_confidence"])
    # Review flags to prioritize manual checks.
    review_flags = pd.Series([""] * len(df_out), index=df_out.index, dtype=object)

    def _add_review_flag(mask: pd.Series, label: str) -> None:
        if not bool(mask.any()):
            return
        current = review_flags.loc[mask]
        review_flags.loc[mask] = np.where(current == "", label, current + ";" + label)

    df_out["confidence_tier"] = pd.cut(
        df_out["confidence_score"],
        bins=[-1.0, 40.0, 60.0, 80.0, 100.0],
        labels=["low", "medium", "high", "very_high"],
    ).astype(str)

    # Timeline-based file_b coverage estimate.
    # This estimates how much of each file_b timeline is covered by matched file_a segments,
    # using timeline offset + overlap to place intervals on file_b and unioning them.
    def _union_interval_length(intervals: list[tuple[float, float]], *, gap_tolerance_s: float = 0.0) -> float:
        if not intervals:
            return 0.0
        segs = sorted((float(a), float(b)) for a, b in intervals if (b > a))
        if not segs:
            return 0.0
        cur_s, cur_e = segs[0]
        total = 0.0
        gap_tol = max(0.0, float(gap_tolerance_s))
        for s, e in segs[1:]:
            if s <= (cur_e + gap_tol):
                if e > cur_e:
                    cur_e = e
            else:
                total += max(0.0, cur_e - cur_s)
                cur_s, cur_e = s, e
        total += max(0.0, cur_e - cur_s)
        return total

    def _merge_intervals(intervals: list[tuple[float, float]], *, gap_tolerance_s: float = 0.0) -> list[tuple[float, float]]:
        if not intervals:
            return []
        segs = sorted((float(a), float(b)) for a, b in intervals if (b > a))
        if not segs:
            return []
        out: list[tuple[float, float]] = []
        cur_s, cur_e = segs[0]
        gap_tol = max(0.0, float(gap_tolerance_s))
        for s, e in segs[1:]:
            if s <= (cur_e + gap_tol):
                if e > cur_e:
                    cur_e = e
            else:
                out.append((cur_s, cur_e))
                cur_s, cur_e = s, e
        out.append((cur_s, cur_e))
        return out

    timeline_mode_infos: list[tuple[str, str, str, str | None, str | None]] = []
    for mode in mode_names:
        mcols = _metric_map_for_mode(mode)
        col_off = mcols.get("timeline_offset_s")
        col_ov = mcols.get("timeline_overlap_s")
        if not col_off or not col_ov:
            continue
        col_dur_a = mcols.get("duration_a__s_")
        if not col_dur_a:
            for k, c in mcols.items():
                if k.startswith("duration_a"):
                    col_dur_a = c
                    break
        col_dur_b = mcols.get("duration_b__s_")
        if not col_dur_b:
            for k, c in mcols.items():
                if k.startswith("duration_b"):
                    col_dur_b = c
                    break
        timeline_mode_infos.append((mode, col_off, col_ov, col_dur_a, col_dur_b))

    # Row-level timeline interval estimate (best available timeline mode per row).
    est_start = pd.Series(np.nan, index=df_out.index, dtype=float)
    est_end = pd.Series(np.nan, index=df_out.index, dtype=float)
    est_overlap = pd.Series(np.nan, index=df_out.index, dtype=float)
    est_overlap_raw = pd.Series(np.nan, index=df_out.index, dtype=float)
    est_dur_b = pd.Series(np.nan, index=df_out.index, dtype=float)
    est_start_a = pd.Series(np.nan, index=df_out.index, dtype=float)
    est_end_a = pd.Series(np.nan, index=df_out.index, dtype=float)
    est_dur_a = pd.Series(np.nan, index=df_out.index, dtype=float)
    est_tl_votes = pd.Series(np.nan, index=df_out.index, dtype=float)
    est_tl_offset = pd.Series(np.nan, index=df_out.index, dtype=float)
    est_tl_unique_min = pd.Series(np.nan, index=df_out.index, dtype=float)
    est_tl_drift = pd.Series(1.0, index=df_out.index, dtype=float)
    est_tl_mode = pd.Series("", index=df_out.index, dtype=object)
    est_tl_segments_a_raw = pd.Series("", index=df_out.index, dtype=object)
    est_tl_segments_b_raw = pd.Series("", index=df_out.index, dtype=object)
    est_tl_segments_a = pd.Series("", index=df_out.index, dtype=object)
    est_tl_segments_b = pd.Series("", index=df_out.index, dtype=object)
    chosen_overlap = pd.Series(-1.0, index=df_out.index, dtype=float)
    any_timeline_match = pd.Series(False, index=df_out.index, dtype=bool)

    for mode, col_off, col_ov, col_dur_a, col_dur_b in timeline_mode_infos:
        mode_mask = df_out[f"matched_by_{mode}"].astype(bool)
        any_timeline_match = any_timeline_match | mode_mask
        mcols = _metric_map_for_mode(mode)
        off = _series_from(df_out, col_off)
        ov = _series_from(df_out, col_ov).clip(lower=0.0)
        overlap_raw_col = (
            mcols.get("timeline_overlap_strict_unbridged_s")
            or mcols.get("overlap_strict_unbridged_s")
            or mcols.get("timeline_overlap_raw_s")
            or mcols.get("overlap_raw_s")
            or col_ov
        )
        ov_raw = _series_from(df_out, overlap_raw_col).clip(lower=0.0)
        # Raw cannot exceed final selected overlap for a row.
        ov_raw = pd.Series(
            np.minimum(ov_raw.fillna(0.0), ov.fillna(0.0)),
            index=df_out.index,
            dtype=float,
        )
        if col_dur_a:
            dur_a_s = _series_from(df_out, col_dur_a)
        else:
            dur_a_s = pd.Series(np.nan, index=df_out.index, dtype=float)
        if col_dur_b:
            dur_b_s = _series_from(df_out, col_dur_b)
        else:
            dur_b_s = pd.Series(np.nan, index=df_out.index, dtype=float)
        if "timeline_votes" in mcols:
            votes_s = _series_from(df_out, mcols["timeline_votes"])
        else:
            votes_s = pd.Series(np.nan, index=df_out.index, dtype=float)
        drift_col = mcols.get("timeline_drift_ratio") or mcols.get("drift_ratio")
        drift_s = _series_from(df_out, drift_col) if drift_col else pd.Series(1.0, index=df_out.index, dtype=float)
        seg_a_col = mcols.get("timeline_segments_a_strict") or mcols.get("segments_a_strict")
        seg_b_col = mcols.get("timeline_segments_b_strict") or mcols.get("segments_b_strict")
        seg_a_raw_col = mcols.get("timeline_segments_a_raw") or mcols.get("segments_a_raw")
        seg_b_raw_col = mcols.get("timeline_segments_b_raw") or mcols.get("segments_b_raw")
        seg_a_s = df_out[seg_a_col].astype(str) if seg_a_col else pd.Series([""] * len(df_out), index=df_out.index, dtype=object)
        seg_b_s = df_out[seg_b_col].astype(str) if seg_b_col else pd.Series([""] * len(df_out), index=df_out.index, dtype=object)
        seg_a_raw_s = df_out[seg_a_raw_col].astype(str) if seg_a_raw_col else pd.Series([""] * len(df_out), index=df_out.index, dtype=object)
        seg_b_raw_s = df_out[seg_b_raw_col].astype(str) if seg_b_raw_col else pd.Series([""] * len(df_out), index=df_out.index, dtype=object)
        uniq_a = _series_from(df_out, mcols.get("timeline_unique_ratio_a", "")) if "timeline_unique_ratio_a" in mcols else pd.Series(np.nan, index=df_out.index, dtype=float)
        uniq_b = _series_from(df_out, mcols.get("timeline_unique_ratio_b", "")) if "timeline_unique_ratio_b" in mcols else pd.Series(np.nan, index=df_out.index, dtype=float)
        uniq_min = pd.concat([uniq_a, uniq_b], axis=1).min(axis=1)

        start_b = off.clip(lower=0.0)
        end_b = start_b + ov
        end_b = np.where(dur_b_s.notna(), np.minimum(end_b, dur_b_s), end_b)
        end_b = pd.Series(end_b, index=df_out.index, dtype=float)
        start_a = (-off).clip(lower=0.0)
        end_a = start_a + ov
        end_a = np.where(dur_a_s.notna(), np.minimum(end_a, dur_a_s), end_a)
        end_a = pd.Series(end_a, index=df_out.index, dtype=float)

        valid = mode_mask & ov.notna() & (ov > 0.0) & start_b.notna() & end_b.notna() & (end_b > start_b)
        valid = valid & (dur_b_s.isna() | (start_b < dur_b_s))
        valid = valid & start_a.notna() & end_a.notna() & (end_a > start_a)
        valid = valid & (dur_a_s.isna() | (start_a < dur_a_s))
        better = valid & (ov > chosen_overlap)
        if bool(better.any()):
            chosen_overlap.loc[better] = ov.loc[better]
            est_start.loc[better] = start_b.loc[better]
            est_end.loc[better] = end_b.loc[better]
            est_overlap.loc[better] = ov.loc[better]
            est_overlap_raw.loc[better] = ov_raw.loc[better]
            est_start_a.loc[better] = start_a.loc[better]
            est_end_a.loc[better] = end_a.loc[better]
            est_dur_a.loc[better] = dur_a_s.loc[better]
            est_dur_b.loc[better] = dur_b_s.loc[better]
            est_tl_votes.loc[better] = votes_s.loc[better]
            est_tl_offset.loc[better] = off.loc[better]
            est_tl_unique_min.loc[better] = uniq_min.loc[better]
            est_tl_drift.loc[better] = drift_s.loc[better]
            est_tl_mode.loc[better] = mode
            est_tl_segments_a.loc[better] = seg_a_s.loc[better]
            est_tl_segments_b.loc[better] = seg_b_s.loc[better]
            est_tl_segments_a_raw.loc[better] = seg_a_raw_s.loc[better]
            est_tl_segments_b_raw.loc[better] = seg_b_raw_s.loc[better]

    df_out["timeline_est_b_start_s"] = est_start.round(1)
    df_out["timeline_est_b_end_s"] = est_end.round(1)
    df_out["timeline_est_overlap_s"] = est_overlap.round(1)
    # Pre-bridge overlap estimate from timeline mode internals.
    # Falls back to final overlap when raw-specific metric is unavailable.
    est_overlap_raw = est_overlap_raw.where(est_overlap_raw.notna(), est_overlap)
    df_out["timeline_est_overlap_raw_s"] = est_overlap_raw.round(1)
    df_out["timeline_est_a_start_s"] = est_start_a.round(1)
    df_out["timeline_est_a_end_s"] = est_end_a.round(1)
    df_out["timeline_est_duration_a_s"] = est_dur_a.round(1)
    df_out["timeline_est_duration_b_s"] = est_dur_b.round(1)
    df_out["timeline_tuned_offset_s"] = est_tl_offset.round(1)
    df_out["timeline_tuned_votes"] = est_tl_votes.round(1)
    df_out["timeline_tuned_unique_ratio_min"] = est_tl_unique_min.round(3)
    df_out["timeline_est_drift_ratio"] = est_tl_drift.round(4)
    df_out["timeline_est_mode"] = est_tl_mode.astype(str)
    df_out["timeline_est_segments_a_raw"] = est_tl_segments_a_raw.astype(str)
    df_out["timeline_est_segments_b_raw"] = est_tl_segments_b_raw.astype(str)
    df_out["timeline_est_segments_a_strict"] = est_tl_segments_a.astype(str)
    df_out["timeline_est_segments_b_strict"] = est_tl_segments_b.astype(str)

    # Coverage semantics:
    # - any timeline match with a valid projected interval contributes.
    # This avoids reporting 0 coverage sections on timeline-matched pairs.
    coverage_any_timeline = est_start.notna() & est_end.notna() & any_timeline_match
    coverage_contributor = coverage_any_timeline.copy()
    df_out["anchor_full_full_conflict"] = False
    df_out["timeline_gap_verify_status"] = ""
    df_out["timeline_gap_verify_notes"] = ""
    df_out["timeline_b_coverage_contributor"] = coverage_contributor

    # Coverage denominator should reflect useful video content, not dead head/tail.
    # Reuse cached trim/dead-gap analysis when available, and only estimate missing
    # trim bounds on demand.

    def _project_intervals_to_playable(
        intervals: list[tuple[float, float]],
        *,
        duration_s: float,
        trim_head_s: float,
        trim_tail_s: float,
        dead_regions_abs: list[tuple[float, float]] | None = None,
    ) -> tuple[list[tuple[float, float]], float]:
        dur = max(0.0, float(duration_s))
        head = max(0.0, min(float(trim_head_s), dur))
        tail = max(0.0, min(float(trim_tail_s), max(0.0, dur - head)))
        play_start = head
        play_end = max(play_start, dur - tail)
        playable_spans: list[tuple[float, float]] = [(play_start, play_end)] if play_end > play_start else []
        if dead_regions_abs:
            dead_clamped = merge_intervals_simple(
                [
                    (max(play_start, float(s)), min(play_end, float(e)))
                    for s, e in dead_regions_abs
                    if float(e) > float(s)
                ],
                gap_tolerance_s=0.0,
            )
            if dead_clamped:
                kept: list[tuple[float, float]] = []
                for span_s, span_e in playable_spans:
                    work = [(span_s, span_e)]
                    for dead_s, dead_e in dead_clamped:
                        next_work: list[tuple[float, float]] = []
                        for ws, we in work:
                            if dead_e <= ws or dead_s >= we:
                                next_work.append((ws, we))
                                continue
                            if dead_s > ws:
                                next_work.append((ws, dead_s))
                            if dead_e < we:
                                next_work.append((dead_e, we))
                        work = next_work
                        if not work:
                            break
                    kept.extend(work)
                playable_spans = merge_intervals_simple(kept, gap_tolerance_s=0.0)
        playable_dur = float(sum((e - s) for s, e in playable_spans))
        if playable_dur <= 0.0:
            return [], 0.0
        span_offsets: list[tuple[float, float, float]] = []
        cursor = 0.0
        for span_s, span_e in playable_spans:
            span_offsets.append((float(span_s), float(span_e), float(cursor)))
            cursor += max(0.0, float(span_e) - float(span_s))
        out_intervals: list[tuple[float, float]] = []
        for s, e in intervals:
            s = float(s)
            e = float(e)
            if e <= s:
                continue
            s2 = max(play_start, s)
            e2 = min(play_end, e)
            if e2 <= s2:
                continue
            for span_s, span_e, span_off in span_offsets:
                x0 = max(s2, span_s)
                x1 = min(e2, span_e)
                if x1 > x0:
                    out_intervals.append(
                        (
                            float(span_off) + (float(x0) - float(span_s)),
                            float(span_off) + (float(x1) - float(span_s)),
                        )
                    )
        return out_intervals, playable_dur

    listed_folder_a_files = list_videos_in_folder(folder_a) if folder_a else []
    listed_folder_b_files = list_videos_in_folder(folder_b) if folder_b else []
    _all_paths_for_trim = pd.concat(
        [df_out["file_a"].astype(str), df_out["file_b"].astype(str)],
        axis=0,
        ignore_index=True,
    ).tolist()
    if listed_folder_a_files:
        _all_paths_for_trim.extend(str(p) for p in listed_folder_a_files if isinstance(p, str))
    if listed_folder_b_files:
        _all_paths_for_trim.extend(str(p) for p in listed_folder_b_files if isinstance(p, str))
    (
        timeline_trim_bounds_map,
        timeline_hash_active_bounds_map,
        timeline_internal_dead_regions_map,
        timeline_trim_cache_hits,
        timeline_trim_estimated,
        timeline_internal_dead_hits,
    ) = load_playable_basis_maps(_all_paths_for_trim)
    if timeline_trim_bounds_map:
        print(
            "[consolidate] timeline trim coverage basis available for "
            f"{len(timeline_trim_bounds_map)} file(s) "
            f"(cache={timeline_trim_cache_hits}, estimated={timeline_trim_estimated}, "
            f"hash_bounds={len(timeline_hash_active_bounds_map)}, "
            f"internal_dead={timeline_internal_dead_hits})",
            flush=True,
        )

    print(
        "[consolidate] options: "
        f"a_self_repeat={'on' if TIMELINE_A_SELF_REPEAT_ENABLE else 'off'}",
        flush=True,
    )

    def _resolve_playable_window(
        path: str,
        dur_full_s: float,
    ) -> tuple[float, float, float, float, float, list[tuple[float, float]]]:
        return resolve_playable_window_from_maps(
            path,
            dur_full_s,
            timeline_trim_bounds_map,
            timeline_hash_active_bounds_map,
            timeline_internal_dead_regions_map,
        )

    gap_verify_cache: dict[int, dict] = {}
    a_candidate_count_pre = df_out.groupby("file_a")["file_b"].transform("size").astype(int)
    vhs_gap = VideoHashStore()
    seq_cache_gap: dict[str, list[tuple[float, int]]] = {}
    self_repeat_cache_hits = 0
    self_repeat_rebuilt = 0

    def _get_filtered_timeline_seq_for_gap(path: str) -> list[tuple[float, int]]:
        return get_filtered_timeline_seq_cached(vhs_gap, seq_cache_gap, path)

    coverage_b_s_map: dict[str, float] = {}
    coverage_b_raw_s_map: dict[str, float] = {}
    duration_b_map: dict[str, float] = {}
    coverage_b_pairs_map: dict[str, int] = {}
    coverage_b_gap_s_map: dict[str, float] = {}
    coverage_b_sections_raw_map: dict[str, int] = {}
    coverage_b_sections_est_map: dict[str, int] = {}
    coverage_b_missing_start_s_map: dict[str, float] = {}
    coverage_b_missing_end_s_map: dict[str, float] = {}
    coverage_b_unmatched_desc_map: dict[str, str] = {}
    coverage_b_uncertain_desc_map: dict[str, str] = {}

    coverage_a_s_map: dict[str, float] = {}
    coverage_a_raw_s_map: dict[str, float] = {}
    duration_a_map: dict[str, float] = {}
    coverage_a_pairs_map: dict[str, int] = {}
    coverage_a_gap_s_map: dict[str, float] = {}
    coverage_a_sections_raw_map: dict[str, int] = {}
    coverage_a_sections_est_map: dict[str, int] = {}
    coverage_a_unmatched_desc_map: dict[str, str] = {}
    coverage_a_uncertain_desc_map: dict[str, str] = {}
    coverage_a_unique_s_map: dict[str, float] = {}
    coverage_a_unique_duration_map: dict[str, float] = {}
    coverage_a_unique_sections_est_map: dict[str, int] = {}
    coverage_a_unique_uncertain_desc_map: dict[str, str] = {}
    coverage_a_unique_unmatched_segments_map: dict[str, list[tuple[float, float]]] = {}
    coverage_a_unique_uncertain_segments_map: dict[str, list[tuple[float, float]]] = {}
    coverage_a_unique_unmatched_segments_abs_map: dict[str, list[tuple[float, float]]] = {}
    coverage_a_unique_uncertain_segments_abs_map: dict[str, list[tuple[float, float]]] = {}
    coverage_a_self_repeat_s_map: dict[str, float] = {}

    # Fallback duration columns if timeline duration is missing on some rows.
    duration_b_fallback_cols = [c for c in df_out.columns if c.endswith("__duration_b (s)")]

    def _describe_unmatched_regions(
        merged_covered: list[tuple[float, float]],
        duration_s: float,
    ) -> str:
        dur = float(max(0.0, duration_s))
        if dur <= 0.0:
            return "unmatched location unavailable (duration unknown)"
        if not merged_covered:
            return "unmatched: entire file"

        tol = max(5.0, float(TIMELINE_STEP_S) * 2.0)
        covered = _merge_intervals(merged_covered, gap_tolerance_s=0.0)
        gaps: list[tuple[float, float]] = []
        cursor = 0.0
        for s, e in covered:
            s = max(0.0, min(dur, float(s)))
            e = max(0.0, min(dur, float(e)))
            if s > cursor:
                gaps.append((cursor, s))
            cursor = max(cursor, e)
        if cursor < dur:
            gaps.append((cursor, dur))

        gaps = [(s, e) for s, e in gaps if (e - s) > tol]
        if not gaps:
            return "no unmatched region"

        where_tags: list[str] = []
        for s, e in gaps:
            if s <= tol:
                where_tags.append("start")
            elif e >= (dur - tol):
                where_tags.append("end")
            else:
                where_tags.append("middle")
        where_unique = []
        for tag in ("start", "middle", "end"):
            if tag in where_tags:
                where_unique.append(tag)
        where_text = "+".join(where_unique) if where_unique else "unknown"

        # Also report the largest unmatched gap location as a coarse percent span.
        largest = max(gaps, key=lambda x: (x[1] - x[0]))
        g0 = max(0.0, min(100.0, 100.0 * largest[0] / dur))
        g1 = max(0.0, min(100.0, 100.0 * largest[1] / dur))
        return f"unmatched at {where_text}; largest gap ~{g0:.0f}-{g1:.0f}%"

    def _describe_uncertain_regions(
        uncertain_intervals: list[tuple[float, float]],
        duration_s: float,
    ) -> str:
        dur = float(max(0.0, duration_s))
        if dur <= 0.0:
            return ""
        segs = _merge_intervals(uncertain_intervals, gap_tolerance_s=0.0)
        tol = max(5.0, float(TIMELINE_STEP_S) * 2.0)
        segs = [(max(0.0, float(s)), min(dur, float(e))) for s, e in segs if (float(e) - float(s)) > tol]
        if not segs:
            return ""
        where_tags: list[str] = []
        for s, e in segs:
            if s <= tol:
                where_tags.append("start")
            elif e >= (dur - tol):
                where_tags.append("end")
            else:
                where_tags.append("middle")
        where_unique = []
        for tag in ("start", "middle", "end"):
            if tag in where_tags:
                where_unique.append(tag)
        where_text = "+".join(where_unique) if where_unique else "unknown"
        largest = max(segs, key=lambda x: (x[1] - x[0]))
        g0 = max(0.0, min(100.0, 100.0 * largest[0] / dur))
        g1 = max(0.0, min(100.0, 100.0 * largest[1] / dur))
        # Suppress meaningless edge slivers that only show up as 0-0% or 100-100%
        # after percentage rounding. Those are not helpful review hints.
        if (round(g0) == round(g1)) and set(where_unique).issubset({"start", "end"}):
            return ""
        return f"borderline unmatched around {where_text}; largest gap ~{g0:.0f}-{g1:.0f}%"

    def _derive_uncertain_unmatched_regions(
        covered_intervals: list[tuple[float, float]],
        duration_s: float,
        bridge_gap_s: float,
    ) -> list[tuple[float, float]]:
        """
        Mark only borderline unmatched gaps as uncertain.

        This is intentionally gap-side logic: accepted covered regions remain
        covered. The uncertain label is reserved for unmatched regions that are
        small enough, or sufficiently internal, that they may plausibly be missed
        overlap rather than true unique content / true non-match.
        """
        dur = float(max(0.0, duration_s))
        if dur <= 0.0:
            return []
        covered = _merge_intervals(covered_intervals, gap_tolerance_s=0.0)
        gaps = interval_complement(covered, start_s=0.0, end_s=dur)
        if not gaps:
            return []

        internal_max_s = min(300.0, max(45.0, 0.75 * float(bridge_gap_s)))
        edge_max_s = min(120.0, max(15.0, 0.20 * float(bridge_gap_s)))
        eps = max(1e-6, 0.5 * float(TIMELINE_STEP_S))

        uncertain: list[tuple[float, float]] = []
        for g0, g1 in gaps:
            span_s = max(0.0, float(g1) - float(g0))
            if span_s <= 0.0:
                continue
            at_start = float(g0) <= eps
            at_end = float(g1) >= (dur - eps)
            is_internal = (not at_start) and (not at_end)
            if is_internal and (span_s <= internal_max_s):
                uncertain.append((float(g0), float(g1)))
            elif (at_start or at_end) and (span_s <= edge_max_s):
                uncertain.append((float(g0), float(g1)))
        return _merge_intervals(uncertain, gap_tolerance_s=0.0)

    b_groups = list(df_out.groupby("file_b", dropna=True))
    b_total = len(b_groups)
    b_t0 = time.time()
    b_tick = max(1, b_total // 8) if b_total else 1
    for b_idx, (file_b, grp) in enumerate(b_groups, start=1):
        if not isinstance(file_b, str):
            continue
        # Use a single trusted contributor population for both "raw" and "est":
        # - raw = unbridged union (gap_tolerance=0)
        # - est = bridged union (gap_tolerance=gap_s)
        # This guarantees est >= raw and keeps the comparison intuitive.
        g_cov = grp[coverage_contributor.loc[grp.index]]
        g_any = grp[coverage_any_timeline.loc[grp.index]]

        intervals_est = []
        for _idx, row in g_cov.iterrows():
            seg_b_text = str(row.get("timeline_est_segments_b_strict") or "")
            segs_b_abs = parse_segments_text(seg_b_text)
            seg_b_truncated = ("..." in seg_b_text)
            if segs_b_abs and (not seg_b_truncated):
                intervals_est.extend([(float(s0), float(s1)) for s0, s1 in segs_b_abs if float(s1) > float(s0)])
                continue
            s = row.get("timeline_est_b_start_s")
            e = row.get("timeline_est_b_end_s")
            if pd.isna(s) or pd.isna(e):
                continue
            s = float(s)
            e = float(e)
            if e > s:
                intervals_est.append((s, e))

        intervals_raw = []
        for _idx, row in g_cov.iterrows():
            seg_b_raw_text = str(row.get("timeline_est_segments_b_raw") or "")
            segs_b_raw = parse_segments_text(seg_b_raw_text)
            seg_b_raw_truncated = ("..." in seg_b_raw_text)
            if segs_b_raw and (not seg_b_raw_truncated):
                intervals_raw.extend([(float(s0), float(s1)) for s0, s1 in segs_b_raw if float(s1) > float(s0)])
                continue
            seg_b_strict_text = str(row.get("timeline_est_segments_b_strict") or "")
            segs_b_strict = parse_segments_text(seg_b_strict_text)
            seg_b_strict_truncated = ("..." in seg_b_strict_text)
            if segs_b_strict and (not seg_b_strict_truncated):
                intervals_raw.extend([(float(s0), float(s1)) for s0, s1 in segs_b_strict if float(s1) > float(s0)])
                continue
            s = row.get("timeline_est_b_start_s")
            ov_raw = row.get("timeline_est_overlap_raw_s")
            dur_row = row.get("timeline_est_duration_b_s")
            if pd.isna(s) or pd.isna(ov_raw):
                continue
            s = float(s)
            e = s + float(ov_raw)
            if not pd.isna(dur_row):
                e = min(e, float(dur_row))
            if pd.isna(s) or pd.isna(e):
                continue
            if e > s:
                intervals_raw.append((s, e))

        dur_candidates = pd.to_numeric(g_any.get("timeline_est_duration_b_s", pd.Series([], dtype=float)), errors="coerce")
        dur_candidates = dur_candidates.dropna()
        vals = []
        for col in duration_b_fallback_cols:
            s = pd.to_numeric(grp[col], errors="coerce").dropna()
            if not s.empty:
                vals.extend(s.tolist())
        fallback_dur_s = float(np.median(vals)) if vals else 0.0
        if dur_candidates.empty:
            # Fallback to any available duration_b columns from merged reports.
            dur_full_s = float(fallback_dur_s)
        else:
            # Use the larger basis to avoid clipping absolute timeline segments.
            dur_full_s = max(float(dur_candidates.median()), float(fallback_dur_s))
        trim_head_s, trim_tail_s, _play_start_b, _play_end_b, _play_dur_b, dead_b_abs = _resolve_playable_window(file_b, dur_full_s)
        intervals_est, dur_s = _project_intervals_to_playable(
            intervals_est,
            duration_s=dur_full_s,
            trim_head_s=trim_head_s,
            trim_tail_s=trim_tail_s,
            dead_regions_abs=dead_b_abs,
        )
        intervals_raw, _ = _project_intervals_to_playable(
            intervals_raw,
            duration_s=dur_full_s,
            trim_head_s=trim_head_s,
            trim_tail_s=trim_tail_s,
            dead_regions_abs=dead_b_abs,
        )
        cov_raw_s = _union_interval_length(intervals_raw, gap_tolerance_s=0.0)
        cov_pairs = len(intervals_est)

        gap_s = min(
            float(TIMELINE_COVERAGE_BRIDGE_MAX_S),
            max(float(TIMELINE_COVERAGE_BRIDGE_MIN_S), float(TIMELINE_COVERAGE_BRIDGE_FRAC_OF_B) * float(dur_s)),
        )
        cov_s = _union_interval_length(intervals_est, gap_tolerance_s=gap_s)
        merged_raw = _merge_intervals(intervals_raw, gap_tolerance_s=0.0)
        merged_est = _merge_intervals(intervals_est, gap_tolerance_s=gap_s)
        uncertain_b = _derive_uncertain_unmatched_regions(
            merged_est,
            duration_s=dur_s,
            bridge_gap_s=gap_s,
        )

        coverage_b_s_map[file_b] = float(cov_s)
        coverage_b_raw_s_map[file_b] = float(cov_raw_s)
        duration_b_map[file_b] = float(dur_s)
        coverage_b_pairs_map[file_b] = int(cov_pairs)
        coverage_b_gap_s_map[file_b] = float(gap_s)
        coverage_b_sections_raw_map[file_b] = int(len(merged_raw))
        coverage_b_sections_est_map[file_b] = int(len(merged_est))
        coverage_b_unmatched_desc_map[file_b] = _describe_unmatched_regions(merged_est, dur_s)
        coverage_b_uncertain_desc_map[file_b] = _describe_uncertain_regions(uncertain_b, dur_s)
        if merged_est:
            coverage_b_missing_start_s_map[file_b] = max(0.0, float(merged_est[0][0]))
            coverage_b_missing_end_s_map[file_b] = max(0.0, float(dur_s) - float(merged_est[-1][1]))
        else:
            coverage_b_missing_start_s_map[file_b] = float(max(0.0, dur_s))
            coverage_b_missing_end_s_map[file_b] = 0.0
        if (b_idx % b_tick == 0) or (b_idx == b_total):
            elapsed = time.time() - b_t0
            avg = elapsed / b_idx if b_idx else 0.0
            eta = max(0.0, (b_total - b_idx) * avg)
            print(
                f"[progress] consolidate B coverage {b_idx}/{b_total} "
                f"- {format_duration_auto(elapsed)} elapsed - ETA {format_duration_auto(eta)}",
                flush=True,
            )

    # A-side coverage from the same contributor rows, projected onto file_a timelines.
    # Fallback duration columns if timeline duration is missing on some rows.
    duration_a_fallback_cols = [c for c in df_out.columns if c.endswith("__duration_a (s)")]
    a_groups = list(df_out.groupby("file_a", dropna=True))
    a_total = len(a_groups)
    a_t0 = time.time()
    a_tick = max(1, a_total // 8) if a_total else 1
    for a_idx, (file_a, grp) in enumerate(a_groups, start=1):
        if not isinstance(file_a, str):
            continue
        # Keep raw/est semantics aligned with B-side coverage.
        g_cov = grp[coverage_contributor.loc[grp.index]]
        g_any = grp[coverage_any_timeline.loc[grp.index]]

        intervals_est = []
        for _idx, row in g_cov.iterrows():
            seg_a_text = str(row.get("timeline_est_segments_a_strict") or "")
            segs_a_abs = parse_segments_text(seg_a_text)
            seg_a_truncated = ("..." in seg_a_text)
            if segs_a_abs and (not seg_a_truncated):
                intervals_est.extend([(float(s0), float(s1)) for s0, s1 in segs_a_abs if float(s1) > float(s0)])
            else:
                s = row.get("timeline_est_a_start_s")
                e = row.get("timeline_est_a_end_s")
                if not (pd.isna(s) or pd.isna(e)):
                    s = float(s)
                    e = float(e)
                    if e > s:
                        intervals_est.append((s, e))
            verify_result = gap_verify_cache.get(int(_idx))
            if verify_result:
                intervals_est.extend([
                    (float(x0), float(x1))
                    for x0, x1 in verify_result.get("verified_gap_intervals_a", [])
                    if float(x1) > float(x0)
                ])

        intervals_raw = []
        for _idx, row in g_cov.iterrows():
            seg_a_raw_text = str(row.get("timeline_est_segments_a_raw") or "")
            segs_a_raw = parse_segments_text(seg_a_raw_text)
            seg_a_raw_truncated = ("..." in seg_a_raw_text)
            if segs_a_raw and (not seg_a_raw_truncated):
                intervals_raw.extend([(float(s0), float(s1)) for s0, s1 in segs_a_raw if float(s1) > float(s0)])
                continue
            seg_a_strict_text = str(row.get("timeline_est_segments_a_strict") or "")
            segs_a_strict = parse_segments_text(seg_a_strict_text)
            seg_a_strict_truncated = ("..." in seg_a_strict_text)
            if segs_a_strict and (not seg_a_strict_truncated):
                intervals_raw.extend([(float(s0), float(s1)) for s0, s1 in segs_a_strict if float(s1) > float(s0)])
                continue
            s = row.get("timeline_est_a_start_s")
            ov_raw = row.get("timeline_est_overlap_raw_s")
            dur_row = row.get("timeline_est_duration_a_s")
            if pd.isna(s) or pd.isna(ov_raw):
                continue
            s = float(s)
            e = s + float(ov_raw)
            if not pd.isna(dur_row):
                e = min(e, float(dur_row))
            if pd.isna(s) or pd.isna(e):
                continue
            if e > s:
                intervals_raw.append((s, e))

        dur_candidates = pd.to_numeric(g_any.get("timeline_est_duration_a_s", pd.Series([], dtype=float)), errors="coerce")
        dur_candidates = dur_candidates.dropna()
        vals = []
        for col in duration_a_fallback_cols:
            s = pd.to_numeric(grp[col], errors="coerce").dropna()
            if not s.empty:
                vals.extend(s.tolist())
        fallback_dur_s = float(np.median(vals)) if vals else 0.0
        if dur_candidates.empty:
            dur_full_s = float(fallback_dur_s)
        else:
            dur_full_s = max(float(dur_candidates.median()), float(fallback_dur_s))
        trim_head_s, trim_tail_s, _play_start_a, _play_end_a, _play_dur_a, dead_a_abs = _resolve_playable_window(file_a, dur_full_s)
        intervals_est_abs = list(intervals_est)
        intervals_raw_abs = list(intervals_raw)
        intervals_est, dur_s = _project_intervals_to_playable(
            intervals_est,
            duration_s=dur_full_s,
            trim_head_s=trim_head_s,
            trim_tail_s=trim_tail_s,
            dead_regions_abs=dead_a_abs,
        )
        intervals_raw, _ = _project_intervals_to_playable(
            intervals_raw,
            duration_s=dur_full_s,
            trim_head_s=trim_head_s,
            trim_tail_s=trim_tail_s,
            dead_regions_abs=dead_a_abs,
        )
        cov_raw_s = _union_interval_length(intervals_raw, gap_tolerance_s=0.0)
        cov_pairs = len(intervals_est)

        gap_s = min(
            float(TIMELINE_COVERAGE_BRIDGE_MAX_S),
            max(float(TIMELINE_COVERAGE_BRIDGE_MIN_S), float(TIMELINE_COVERAGE_BRIDGE_FRAC_OF_B) * float(dur_s)),
        )
        cov_s = _union_interval_length(intervals_est, gap_tolerance_s=gap_s)
        merged_raw = _merge_intervals(intervals_raw, gap_tolerance_s=0.0)
        merged_est = _merge_intervals(intervals_est, gap_tolerance_s=gap_s)
        uncertain_a = _derive_uncertain_unmatched_regions(
            merged_est,
            duration_s=dur_s,
            bridge_gap_s=gap_s,
        )

        coverage_a_s_map[file_a] = float(cov_s)
        coverage_a_raw_s_map[file_a] = float(cov_raw_s)
        duration_a_map[file_a] = float(dur_s)
        coverage_a_pairs_map[file_a] = int(cov_pairs)
        coverage_a_gap_s_map[file_a] = float(gap_s)
        coverage_a_sections_raw_map[file_a] = int(len(merged_raw))
        coverage_a_sections_est_map[file_a] = int(len(merged_est))
        coverage_a_unmatched_desc_map[file_a] = _describe_unmatched_regions(merged_est, dur_s)
        coverage_a_uncertain_desc_map[file_a] = _describe_uncertain_regions(uncertain_a, dur_s)
        unmatched_est_abs = interval_complement(
            intervals_est_abs,
            start_s=_play_start_a,
            end_s=_play_end_a,
        )
        if dead_a_abs:
            playable_non_dead_abs = interval_complement(
                dead_a_abs,
                start_s=_play_start_a,
                end_s=_play_end_a,
            )
            unmatched_est_abs = intersect_intervals_simple(unmatched_est_abs, playable_non_dead_abs)
        edge_guard_s = max(2.0 * float(TIMELINE_STEP_S), 1.0)
        edge_unmatched_abs = [
            (u0, u1)
            for u0, u1 in unmatched_est_abs
            if (float(u0) <= (_play_start_a + edge_guard_s)) or (float(u1) >= (_play_end_a - edge_guard_s))
        ]
        has_edge_unmatched_gap = any(
            (float(u1) - float(u0)) >= float(TIMELINE_A_SELF_REPEAT_MIN_SEGMENT_S)
            for u0, u1 in edge_unmatched_abs
        )

        unique_basis_abs = [(_play_start_a, _play_end_a)] if dur_s > 0.0 else []
        unique_covered_est_abs = list(intervals_est_abs)
        cov_pct_a = (100.0 * float(cov_s) / float(dur_s)) if float(dur_s) > 0.0 else 0.0
        if (
            TIMELINE_A_SELF_REPEAT_ENABLE
            and dur_s > 0.0
            and (intervals_est_abs or intervals_raw_abs)
            and (float(cov_s) + max(5.0, 0.005 * float(dur_s)) < float(dur_s))
            and has_edge_unmatched_gap
            and cov_pct_a >= float(TIMELINE_A_SELF_REPEAT_TRIGGER_MIN_COVERAGE_PCT)
        ):
            print(f"[stage] self-repeat check {a_idx}/{a_total}: {Path(file_a).name}", flush=True)
            seq_a_gap = _get_filtered_timeline_seq_for_gap(file_a)
            repeat_info, repeat_cache_hit = vhs_gap.get_a_self_repeat_analysis(
                file_a,
                seq=seq_a_gap,
            )
            if repeat_cache_hit:
                self_repeat_cache_hits += 1
            else:
                self_repeat_rebuilt += 1
            repeated_abs = repeat_info.get("repeated_segments", [])
            if repeated_abs:
                # Only discount repeated playback where A is currently unmatched.
                repeated_abs = intersect_intervals_simple(repeated_abs, unmatched_est_abs)
            residual_edge_unmatched_abs = intersect_intervals_simple(
                edge_unmatched_abs,
                interval_complement(
                    repeated_abs,
                    start_s=_play_start_a,
                    end_s=_play_end_a,
                ),
            )
            edge_repeat_abs = detect_edge_repeat_segments_by_similarity(
                seq_a_gap,
                edge_intervals=residual_edge_unmatched_abs,
                total_bits=64,
                hamming_thresh=TIMELINE_A_SELF_REPEAT_HAMMING_THRESH,
                step_s=TIMELINE_STEP_S,
                lsh_chunks=TIMELINE_LSH_CHUNKS,
                max_candidates_per_frame=TIMELINE_MAX_CANDIDATES_PER_FRAME,
                run_gap_mult=TIMELINE_RUN_GAP_MULT,
                min_segment_s=TIMELINE_A_SELF_REPEAT_MIN_SEGMENT_S,
                min_offset_s=TIMELINE_A_SELF_REPEAT_MIN_OFFSET_S,
                min_match_fraction=0.90,
            )
            edge_repeat_abs = intersect_intervals_simple(edge_repeat_abs, unmatched_est_abs)
            if edge_repeat_abs:
                repeated_abs = merge_intervals_simple(
                    list(repeated_abs) + list(edge_repeat_abs),
                    gap_tolerance_s=0.0,
                )
            if repeated_abs:
                unique_basis_abs = interval_complement(
                    repeated_abs,
                    start_s=_play_start_a,
                    end_s=_play_end_a,
                )
            for pair_info in repeat_info.get("repeat_pairs", []):
                try:
                    offset_s = float(pair_info.get("offset_s", 0.0))
                except Exception:
                    offset_s = 0.0
                if offset_s <= 0.0:
                    continue
                for later_s, later_e in pair_info.get("later_segments", []):
                    later_s = float(later_s)
                    later_e = float(later_e)
                    if later_e <= later_s:
                        continue
                    for cov_s_abs, cov_e_abs in intervals_est_abs:
                        x0 = max(float(cov_s_abs), later_s)
                        x1 = min(float(cov_e_abs), later_e)
                        if x1 > x0:
                            unique_covered_est_abs.append((x0 - offset_s, x1 - offset_s))

        unique_basis_rel, _playable_dur_a = _project_intervals_to_playable(
            unique_basis_abs,
            duration_s=dur_full_s,
            trim_head_s=trim_head_s,
            trim_tail_s=trim_tail_s,
            dead_regions_abs=dead_a_abs,
        )
        unique_covered_est_rel, _ = _project_intervals_to_playable(
            unique_covered_est_abs,
            duration_s=dur_full_s,
            trim_head_s=trim_head_s,
            trim_tail_s=trim_tail_s,
            dead_regions_abs=dead_a_abs,
        )
        unique_covered_est_rel = _merge_intervals(unique_covered_est_rel, gap_tolerance_s=gap_s)
        unique_basis_rel = _merge_intervals(unique_basis_rel, gap_tolerance_s=0.0)
        unique_dur_s = _union_interval_length(unique_basis_rel, gap_tolerance_s=0.0)
        unique_cov_segments = intersect_intervals_simple(unique_covered_est_rel, unique_basis_rel)
        unique_unmatched_segments = intersect_intervals_simple(
            unique_basis_rel,
            interval_complement(unique_cov_segments, start_s=0.0, end_s=dur_s),
        )
        unique_uncertain_segments = intersect_intervals_simple(unique_unmatched_segments, uncertain_a)
        unique_cov_s = _union_interval_length(unique_cov_segments, gap_tolerance_s=0.0)
        if merged_est:
            a_missing_start_s = max(0.0, float(merged_est[0][0]))
            a_missing_end_s = max(0.0, float(dur_s) - float(merged_est[-1][1]))
        else:
            a_missing_start_s = float(max(0.0, dur_s))
            a_missing_end_s = 0.0
        if (
            TIMELINE_A_COMMON_EDGE_RECOVERY_ENABLE
            and unique_dur_s > 0.0
            and int(len(merged_est)) == 1
        ):
            b_path = ""
            conf_val = 0.0
            try:
                grp_conf = pd.to_numeric(grp.get("confidence_score", pd.Series([], dtype=float)), errors="coerce").fillna(0.0)
                if len(grp_conf) == len(grp):
                    best_idx = grp_conf.idxmax()
                    b_path = str(grp.at[best_idx, "file_b"])
                    conf_val = float(grp_conf.loc[best_idx])
                else:
                    conf_val = float(grp_conf.max()) if (len(grp_conf) > 0) else 0.0
                    b_path = str(grp["file_b"].dropna().astype(str).iloc[0]) if int(grp["file_b"].dropna().shape[0]) > 0 else ""
            except Exception:
                b_path = ""
                conf_val = 0.0
            b_sections_est = int(coverage_b_sections_est_map.get(b_path, 0))
            if (
                b_path
                and (b_sections_est == 1)
                and (conf_val >= float(TIMELINE_A_COMMON_EDGE_RECOVERY_MIN_CONF))
            ):
                a_missing_s = max(0.0, float(unique_dur_s) - float(unique_cov_s))
                b_missing_start_s = float(coverage_b_missing_start_s_map.get(b_path, 0.0))
                b_missing_end_s = float(coverage_b_missing_end_s_map.get(b_path, 0.0))
                shared_start_s = min(float(a_missing_start_s), float(b_missing_start_s))
                shared_end_s = min(float(a_missing_end_s), float(b_missing_end_s))
                shared_edge_s = max(0.0, float(shared_start_s + shared_end_s))
                if shared_edge_s > 0.0:
                    unique_cov_s = min(float(unique_dur_s), float(unique_cov_s) + min(float(a_missing_s), float(shared_edge_s)))
                residual_s = max(0.0, float(unique_dur_s) - float(unique_cov_s))
                if residual_s <= float(TIMELINE_A_COMMON_EDGE_RECOVERY_FULL_IF_RESIDUAL_LE_S):
                    unique_cov_s = float(unique_dur_s)
        unique_missing_s = max(0.0, float(unique_dur_s) - float(unique_cov_s))
        unique_full = False
        if unique_dur_s > 0.0:
            unique_cov_pct_local = 100.0 * float(unique_cov_s) / float(unique_dur_s)
            if unique_cov_pct_local >= float(TIMELINE_COVERAGE_FULL_MIN_PCT):
                unique_full = True
        if unique_missing_s <= float(TIMELINE_COVERAGE_FULL_MAX_MISSING_S):
            unique_full = True
        if unique_full:
            unique_unmatched_segments = []
            unique_uncertain_segments = []
        unique_unmatched_segments_abs = _map_trimmed_rel_to_abs(
            unique_unmatched_segments,
            _play_start_a,
            dead_regions_abs=dead_a_abs,
        )
        unique_uncertain_segments_abs = _map_trimmed_rel_to_abs(
            unique_uncertain_segments,
            _play_start_a,
            dead_regions_abs=dead_a_abs,
        )
        redundant_s = max(0.0, float(dur_s) - float(unique_dur_s))
        coverage_a_unique_s_map[file_a] = float(unique_cov_s)
        coverage_a_unique_duration_map[file_a] = float(unique_dur_s)
        coverage_a_unique_sections_est_map[file_a] = int(len(_merge_intervals(unique_cov_segments, gap_tolerance_s=0.0)))
        coverage_a_unique_uncertain_desc_map[file_a] = _describe_uncertain_regions(unique_uncertain_segments, unique_dur_s)
        coverage_a_unique_unmatched_segments_map[file_a] = list(unique_unmatched_segments)
        coverage_a_unique_uncertain_segments_map[file_a] = list(unique_uncertain_segments)
        coverage_a_unique_unmatched_segments_abs_map[file_a] = list(unique_unmatched_segments_abs)
        coverage_a_unique_uncertain_segments_abs_map[file_a] = list(unique_uncertain_segments_abs)
        coverage_a_self_repeat_s_map[file_a] = float(redundant_s)
        if (a_idx % a_tick == 0) or (a_idx == a_total):
            elapsed = time.time() - a_t0
            avg = elapsed / a_idx if a_idx else 0.0
            eta = max(0.0, (a_total - a_idx) * avg)
            print(
                f"[progress] consolidate A coverage {a_idx}/{a_total} "
                f"- {format_duration_auto(elapsed)} elapsed - ETA {format_duration_auto(eta)}",
                flush=True,
            )
    if vhs_gap._dirty:
        vhs_gap.save_if_dirty()
    if TIMELINE_A_SELF_REPEAT_ENABLE:
        print(
            f"[consolidate] a_self_repeat cache: hits={self_repeat_cache_hits}, rebuilt={self_repeat_rebuilt}",
            flush=True,
        )

    file_b_series = df_out["file_b"].astype(str)
    cov_s_series = file_b_series.map(lambda b: coverage_b_s_map.get(b, 0.0)).astype(float)
    cov_raw_s_series = file_b_series.map(lambda b: coverage_b_raw_s_map.get(b, 0.0)).astype(float)
    dur_s_series = file_b_series.map(lambda b: duration_b_map.get(b, 0.0)).astype(float)
    cov_pairs_series = file_b_series.map(lambda b: coverage_b_pairs_map.get(b, 0)).astype(int)
    cov_gap_s_series = file_b_series.map(lambda b: coverage_b_gap_s_map.get(b, 0.0)).astype(float)
    cov_sections_raw_series = file_b_series.map(lambda b: coverage_b_sections_raw_map.get(b, 0)).astype(int)
    cov_sections_est_series = file_b_series.map(lambda b: coverage_b_sections_est_map.get(b, 0)).astype(int)

    cov_raw_pct_series = pd.Series(
        np.where(dur_s_series > 0.0, (100.0 * cov_raw_s_series / dur_s_series), 0.0),
        index=df_out.index,
        dtype=float,
    ).clip(lower=0.0, upper=100.0)
    cov_pct_series = pd.Series(
        np.where(dur_s_series > 0.0, (100.0 * cov_s_series / dur_s_series), 0.0),
        index=df_out.index,
        dtype=float,
    ).clip(lower=0.0, upper=100.0)

    df_out["timeline_b_coverage_est_s"] = cov_s_series.round(1)
    df_out["timeline_b_coverage_raw_s"] = cov_raw_s_series.round(1)
    df_out["timeline_b_duration_est_s"] = dur_s_series.round(1)
    df_out["timeline_b_coverage_est_pct"] = cov_pct_series.round(1)
    df_out["timeline_b_coverage_raw_pct"] = cov_raw_pct_series.round(1)
    df_out["timeline_b_coverage_bridge_gap_s"] = cov_gap_s_series.round(1)
    df_out["timeline_b_coverage_pair_count"] = cov_pairs_series
    df_out["timeline_b_coverage_sections_raw"] = cov_sections_raw_series
    df_out["timeline_b_coverage_sections_est"] = cov_sections_est_series

    file_a_series = df_out["file_a"].astype(str)
    cov_a_s_series = file_a_series.map(lambda a: coverage_a_s_map.get(a, 0.0)).astype(float)
    cov_a_raw_s_series = file_a_series.map(lambda a: coverage_a_raw_s_map.get(a, 0.0)).astype(float)
    dur_a_series = file_a_series.map(lambda a: duration_a_map.get(a, 0.0)).astype(float)
    cov_a_unique_s_series = file_a_series.map(lambda a: coverage_a_unique_s_map.get(a, 0.0)).astype(float)
    dur_a_unique_series = file_a_series.map(lambda a: coverage_a_unique_duration_map.get(a, 0.0)).astype(float)
    cov_a_self_repeat_s_series = file_a_series.map(lambda a: coverage_a_self_repeat_s_map.get(a, 0.0)).astype(float)
    cov_a_pairs_series = file_a_series.map(lambda a: coverage_a_pairs_map.get(a, 0)).astype(int)
    cov_a_gap_s_series = file_a_series.map(lambda a: coverage_a_gap_s_map.get(a, 0.0)).astype(float)
    cov_a_sections_raw_series = file_a_series.map(lambda a: coverage_a_sections_raw_map.get(a, 0)).astype(int)
    cov_a_sections_est_series = file_a_series.map(lambda a: coverage_a_sections_est_map.get(a, 0)).astype(int)
    cov_a_unique_sections_est_series = file_a_series.map(lambda a: coverage_a_unique_sections_est_map.get(a, 0)).astype(int)
    cov_a_raw_pct_series = pd.Series(
        np.where(dur_a_series > 0.0, (100.0 * cov_a_raw_s_series / dur_a_series), 0.0),
        index=df_out.index,
        dtype=float,
    ).clip(lower=0.0, upper=100.0)
    cov_a_pct_series = pd.Series(
        np.where(dur_a_series > 0.0, (100.0 * cov_a_s_series / dur_a_series), 0.0),
        index=df_out.index,
        dtype=float,
    ).clip(lower=0.0, upper=100.0)
    cov_a_unique_pct_series = pd.Series(
        np.where(dur_a_unique_series > 0.0, (100.0 * cov_a_unique_s_series / dur_a_unique_series), 0.0),
        index=df_out.index,
        dtype=float,
    ).clip(lower=0.0, upper=100.0)
    cov_a_self_repeat_pct_series = pd.Series(
        np.where(dur_a_series > 0.0, (100.0 * cov_a_self_repeat_s_series / dur_a_series), 0.0),
        index=df_out.index,
        dtype=float,
    ).clip(lower=0.0, upper=100.0)
    df_out["timeline_a_coverage_est_s"] = cov_a_s_series.round(1)
    df_out["timeline_a_coverage_raw_s"] = cov_a_raw_s_series.round(1)
    df_out["timeline_a_duration_est_s"] = dur_a_series.round(1)
    df_out["timeline_a_unique_covered_est_s"] = cov_a_unique_s_series.round(1)
    df_out["timeline_a_unique_duration_est_s"] = dur_a_unique_series.round(1)
    df_out["timeline_a_self_repeat_redundant_s"] = cov_a_self_repeat_s_series.round(1)
    df_out["timeline_a_coverage_est_pct"] = cov_a_pct_series.round(1)
    df_out["timeline_a_coverage_raw_pct"] = cov_a_raw_pct_series.round(1)
    df_out["timeline_a_unique_covered_est_pct"] = cov_a_unique_pct_series.round(1)
    df_out["timeline_a_self_repeat_redundant_pct"] = cov_a_self_repeat_pct_series.round(1)
    df_out["timeline_a_coverage_pair_count"] = cov_a_pairs_series
    df_out["timeline_a_coverage_bridge_gap_s"] = cov_a_gap_s_series.round(1)
    df_out["timeline_a_coverage_sections_raw"] = cov_a_sections_raw_series
    df_out["timeline_a_coverage_sections_est"] = cov_a_sections_est_series
    df_out["timeline_a_unique_coverage_sections_est"] = cov_a_unique_sections_est_series

    # Pair-level overlap-clash metrics:
    # "clash" means this row's matched interval overlaps another matched interval
    # on the same timeline (B-side or A-side). Useful to spot multi-match ambiguity.
    def _overlap_clash_metrics(group_key: str, start_col: str, end_col: str) -> tuple[pd.Series, pd.Series, pd.Series]:
        clash_count = pd.Series(0, index=df_out.index, dtype=int)
        clash_seconds = pd.Series(0.0, index=df_out.index, dtype=float)
        for _group_value, grp in df_out.groupby(group_key, dropna=True):
            items: list[tuple[int, float, float]] = []
            for idx, row in grp.iterrows():
                if not bool(coverage_any_timeline.loc[idx]):
                    continue
                s = row.get(start_col)
                e = row.get(end_col)
                if pd.isna(s) or pd.isna(e):
                    continue
                s = float(s)
                e = float(e)
                if e > s:
                    items.append((int(idx), s, e))
            if len(items) < 2:
                continue
            for idx, s, e in items:
                others = [(s2, e2) for oid, s2, e2 in items if oid != idx and (e2 > s) and (s2 < e)]
                if not others:
                    continue
                clash_count.loc[idx] = len(others)
                merged_others = _merge_intervals(others, gap_tolerance_s=0.0)
                overlap_s = 0.0
                for s2, e2 in merged_others:
                    x0 = max(s, s2)
                    x1 = min(e, e2)
                    if x1 > x0:
                        overlap_s += (x1 - x0)
                clash_seconds.loc[idx] = overlap_s
        clash_pct = pd.Series(
            np.where(est_overlap > 0.0, 100.0 * clash_seconds / est_overlap, 0.0),
            index=df_out.index,
            dtype=float,
        ).clip(lower=0.0, upper=100.0)
        return clash_count, clash_seconds, clash_pct

    b_clash_count, b_clash_seconds, b_clash_pct = _overlap_clash_metrics(
        "file_b", "timeline_est_b_start_s", "timeline_est_b_end_s"
    )
    a_clash_count, a_clash_seconds, a_clash_pct = _overlap_clash_metrics(
        "file_a", "timeline_est_a_start_s", "timeline_est_a_end_s"
    )
    df_out["timeline_b_overlap_clash_count"] = b_clash_count
    df_out["timeline_b_overlap_clash_s"] = b_clash_seconds.round(1)
    df_out["timeline_b_overlap_clash_pct"] = b_clash_pct.round(1)
    df_out["timeline_a_overlap_clash_count"] = a_clash_count
    df_out["timeline_a_overlap_clash_s"] = a_clash_seconds.round(1)
    df_out["timeline_a_overlap_clash_pct"] = a_clash_pct.round(1)
    df_out["timeline_b_overlap_multimatch"] = b_clash_count > 0
    df_out["timeline_a_overlap_multimatch"] = a_clash_count > 0
    b_missing_s_series = (dur_s_series - cov_s_series).clip(lower=0.0)
    a_missing_s_series = (dur_a_series - cov_a_s_series).clip(lower=0.0)
    b_is_full_series = (
        (pd.to_numeric(df_out["timeline_b_coverage_est_pct"], errors="coerce").fillna(0.0) >= float(TIMELINE_COVERAGE_FULL_MIN_PCT))
        | (b_missing_s_series <= float(TIMELINE_COVERAGE_FULL_MAX_MISSING_S))
    )
    a_is_full_series = (
        (pd.to_numeric(df_out["timeline_a_coverage_est_pct"], errors="coerce").fillna(0.0) >= float(TIMELINE_COVERAGE_FULL_MIN_PCT))
        | (a_missing_s_series <= float(TIMELINE_COVERAGE_FULL_MAX_MISSING_S))
    )
    df_out["timeline_b_has_unmatched_parts"] = ~b_is_full_series
    df_out["timeline_a_has_unmatched_parts"] = ~a_is_full_series
    df_out["timeline_b_has_internal_unmatched_gaps"] = (
        (pd.to_numeric(df_out["timeline_b_coverage_sections_est"], errors="coerce").fillna(0).astype(int) >= 2)
        & (~b_is_full_series)
    )
    df_out["timeline_a_has_internal_unmatched_gaps"] = (
        (pd.to_numeric(df_out["timeline_a_coverage_sections_est"], errors="coerce").fillna(0).astype(int) >= 2)
        & (~a_is_full_series)
    )

    def _format_clash_hint(overlap_s: float, overlap_pct: float) -> str:
        s = max(0.0, float(overlap_s))
        p = max(0.0, min(100.0, float(overlap_pct)))
        # Short overlap is easier to reason about in seconds; larger overlap in percent.
        if s < 180.0:
            return f"~{s:.0f}s overlap"
        return f"~{p:.1f}% overlap"

    def _coverage_phrase(
        subject: str,
        pct: float,
        count: int,
        sections: int,
        unmatched_desc: str = "",
        uncertain_desc: str = "",
        *,
        covered_s: float | None = None,
        duration_s: float | None = None,
    ) -> str:
        if count <= 0:
            return f"{subject}: no matches"
        is_full = False
        if pct >= float(TIMELINE_COVERAGE_FULL_MIN_PCT):
            is_full = True
        if (covered_s is not None) and (duration_s is not None):
            try:
                missing_s = max(0.0, float(duration_s) - float(covered_s))
                if missing_s <= float(TIMELINE_COVERAGE_FULL_MAX_MISSING_S):
                    is_full = True
            except Exception:
                pass
        if is_full:
            base = f"{subject}: fully covered by {count} match(es)"
        elif pct >= float(TIMELINE_COVERAGE_MOSTLY_MIN_PCT):
            base = f"{subject}: mostly covered ({pct:.1f}%) by {count} match(es)"
        else:
            base = f"{subject}: partially covered ({pct:.1f}%) by {count} match(es)"
        if sections <= 1:
            detail = "contiguous coverage"
        else:
            detail = f"split into {sections} matched sections"
        include_uncertain = bool(uncertain_desc) and (not is_full)
        if include_uncertain and unmatched_desc and ("no unmatched region" not in unmatched_desc.lower()):
            include_uncertain = False
        if include_uncertain:
            detail = f"{detail}; {uncertain_desc}"
        if (not is_full) and unmatched_desc and ("no unmatched region" not in unmatched_desc.lower()):
            detail = f"{detail}; {unmatched_desc}"
        return f"{base}; {detail}"

    a_cov_num = pd.to_numeric(df_out["timeline_a_coverage_est_pct"], errors="coerce").fillna(0.0)
    a_unique_cov_num = pd.to_numeric(df_out["timeline_a_unique_covered_est_pct"], errors="coerce").fillna(0.0)
    b_cov_num = pd.to_numeric(df_out["timeline_b_coverage_est_pct"], errors="coerce").fillna(0.0)
    a_sec_num = pd.to_numeric(df_out["timeline_a_coverage_sections_est"], errors="coerce").fillna(0).astype(int)
    a_unique_sec_num = pd.to_numeric(df_out["timeline_a_unique_coverage_sections_est"], errors="coerce").fillna(0).astype(int)
    b_sec_num = pd.to_numeric(df_out["timeline_b_coverage_sections_est"], errors="coerce").fillna(0).astype(int)
    a_cnt_num = df_out.groupby("file_a")["file_b"].transform("size").astype(int)
    b_cnt_num = pd.to_numeric(df_out["group_candidate_count"], errors="coerce").fillna(0).astype(int)
    cov_b_desc_norm_local = {normalize_path(k): str(v) for k, v in coverage_b_unmatched_desc_map.items()}
    cov_b_uncertain_desc_norm_local = {normalize_path(k): str(v) for k, v in coverage_b_uncertain_desc_map.items()}
    cov_a_desc_norm_local = {normalize_path(k): str(v) for k, v in coverage_a_unmatched_desc_map.items()}
    cov_a_unique_uncertain_desc_norm_local = {normalize_path(k): str(v) for k, v in coverage_a_unique_uncertain_desc_map.items()}

    df_out["file_b_group_summary"] = [
        _coverage_phrase(
            "file_b",
            float(p),
            int(c),
            int(s),
            str(cov_b_desc_norm_local.get(normalize_path(str(fb)), "")),
            str(cov_b_uncertain_desc_norm_local.get(normalize_path(str(fb)), "")),
            covered_s=float(cs),
            duration_s=float(ds),
        )
        for p, c, s, fb, cs, ds in zip(
            b_cov_num,
            b_cnt_num,
            b_sec_num,
            df_out["file_b"].astype(str),
            cov_s_series,
            dur_s_series,
        )
    ]
    df_out["file_a_group_summary"] = [
        _coverage_phrase(
            "file_a unique content",
            float(pu),
            int(c),
            int(su),
            str(cov_a_desc_norm_local.get(normalize_path(str(fa)), "")),
            str(cov_a_unique_uncertain_desc_norm_local.get(normalize_path(str(fa)), "")),
            covered_s=float(cus),
            duration_s=float(dus),
        )
        for pu, c, su, fa, cus, dus in zip(
            a_unique_cov_num,
            a_cnt_num,
            a_unique_sec_num,
            df_out["file_a"].astype(str),
            cov_a_unique_s_series,
            dur_a_unique_series,
        )
    ]

    pair_summaries: list[str] = []
    for idx in df_out.index:
        parts: list[str] = []
        if bool(df_out.at[idx, "anchor_full_full_conflict"]):
            verify_status = str(df_out.at[idx, "timeline_gap_verify_status"] or "")
            verify_notes = str(df_out.at[idx, "timeline_gap_verify_notes"] or "")
            if verify_status == "verified":
                parts.append("anchors full<->full conflict resolved by A-side recovery")
            elif verify_status == "partial":
                parts.append("anchors full<->full conflict partially resolved by A-side recovery")
            elif verify_status:
                parts.append(f"anchors full<->full conflict remains ({verify_status})")
            else:
                parts.append("anchors full<->full conflict remains")
            if verify_notes:
                parts.append(verify_notes)
        if bool(df_out.at[idx, "timeline_b_overlap_multimatch"]):
            b_s = pd.to_numeric(df_out.at[idx, "timeline_b_overlap_clash_s"], errors="coerce")
            b_p = pd.to_numeric(df_out.at[idx, "timeline_b_overlap_clash_pct"], errors="coerce")
            b_s = 0.0 if pd.isna(b_s) else float(b_s)
            b_p = 0.0 if pd.isna(b_p) else float(b_p)
            parts.append(
                f"B-interval overlaps another file_a match ({_format_clash_hint(b_s, b_p)})"
            )
        if bool(df_out.at[idx, "timeline_a_overlap_multimatch"]):
            a_s = pd.to_numeric(df_out.at[idx, "timeline_a_overlap_clash_s"], errors="coerce")
            a_p = pd.to_numeric(df_out.at[idx, "timeline_a_overlap_clash_pct"], errors="coerce")
            a_s = 0.0 if pd.isna(a_s) else float(a_s)
            a_p = 0.0 if pd.isna(a_p) else float(a_p)
            parts.append(
                f"A-interval overlaps another file_b match ({_format_clash_hint(a_s, a_p)})"
            )
        if bool(df_out.at[idx, "timeline_b_has_internal_unmatched_gaps"]):
            parts.append("internal unmatched gap(s) remain in file_b")
        if bool(df_out.at[idx, "timeline_a_has_internal_unmatched_gaps"]):
            parts.append("internal unmatched gap(s) remain in file_a")
        b_uncertain_desc = str(cov_b_uncertain_desc_norm_local.get(normalize_path(str(df_out.at[idx, "file_b"])), ""))
        a_uncertain_desc = str(cov_a_unique_uncertain_desc_norm_local.get(normalize_path(str(df_out.at[idx, "file_a"])), ""))
        b_cov_pct = float(pd.to_numeric(df_out.at[idx, "timeline_b_coverage_est_pct"], errors="coerce"))
        a_unique_cov_pct = float(pd.to_numeric(df_out.at[idx, "timeline_a_unique_covered_est_pct"], errors="coerce"))
        if b_uncertain_desc and (float(TIMELINE_COVERAGE_MOSTLY_MIN_PCT) <= b_cov_pct < float(TIMELINE_COVERAGE_FULL_MIN_PCT)):
            parts.append(f"file_b has {b_uncertain_desc}")
        if a_uncertain_desc and (float(TIMELINE_COVERAGE_MOSTLY_MIN_PCT) <= a_unique_cov_pct < float(TIMELINE_COVERAGE_FULL_MIN_PCT)):
            parts.append(f"file_a unique-content has {a_uncertain_desc}")
        a_repeat_pct = pd.to_numeric(df_out.at[idx, "timeline_a_self_repeat_redundant_pct"], errors="coerce")
        a_repeat_pct = 0.0 if pd.isna(a_repeat_pct) else float(a_repeat_pct)
        if a_repeat_pct >= 5.0:
            parts.append(f"file_a contains ~{a_repeat_pct:.1f}% repeated playback")
        if not parts:
            parts.append("clean timeline placement (no overlap clash / no internal gap flags)")
        pair_summaries.append("; ".join(parts))
    df_out["match_summary"] = pair_summaries

    # Final review flags: keep this focused on true manual-risk cases.
    # Partial coverage is expected for split tapes and is shown in coverage sheets,
    # but does not by itself require row-level review.
    SAFE_A_COVERAGE_MIN_PCT = 95.0
    REVIEW_LOW_CONFIDENCE_MIN = 70.0
    b_clash_pct_num = pd.to_numeric(df_out["timeline_b_overlap_clash_pct"], errors="coerce").fillna(0.0)
    b_clash_count_num = pd.to_numeric(df_out["timeline_b_overlap_clash_count"], errors="coerce").fillna(0).astype(int)
    a_clash_pct_num = pd.to_numeric(df_out["timeline_a_overlap_clash_pct"], errors="coerce").fillna(0.0)
    a_clash_count_num = pd.to_numeric(df_out["timeline_a_overlap_clash_count"], errors="coerce").fillna(0).astype(int)
    a_cov_pct_num = pd.to_numeric(df_out["timeline_a_unique_covered_est_pct"], errors="coerce").fillna(0.0)
    conf_num = pd.to_numeric(df_out["confidence_score"], errors="coerce").fillna(0.0)
    review_has_clash = (
        (b_clash_pct_num > 5.0)
        | (a_clash_pct_num > 5.0)
        | (((b_clash_count_num + a_clash_count_num) > 0) & (conf_num < 70.0))
    )
    review_low_conf = conf_num < REVIEW_LOW_CONFIDENCE_MIN
    review_a_coverage_gap = a_cov_pct_num < SAFE_A_COVERAGE_MIN_PCT
    verify_status_s = df_out["timeline_gap_verify_status"].fillna("").astype(str)
    review_anchor_timeline_conflict = (
        df_out["anchor_full_full_conflict"].fillna(False).astype(bool)
        & verify_status_s.isin(["failed", "partial", "open_failed", "missing_file"])
    )

    _add_review_flag(review_has_clash, "overlap_multimatch")
    _add_review_flag(review_a_coverage_gap, "a_unique_coverage_lt_95pct")
    _add_review_flag(review_low_conf, "low_confidence")
    _add_review_flag(review_anchor_timeline_conflict, "anchor_timeline_conflict")
    df_out["review_flags"] = review_flags
    df_out["needs_review"] = (df_out["review_flags"] != "")
    df_out["review_priority"] = np.where(
        review_has_clash,
        "high",
        np.where(review_a_coverage_gap | review_low_conf, "medium", "none"),
    )

    # Rename workflow helpers.
    df_out["file_a_candidate_count"] = df_out.groupby("file_a")["file_b"].transform("size").astype(int)
    df_out["file_b_candidate_count"] = df_out["group_candidate_count"].astype(int)
    b_start_num = pd.to_numeric(df_out["timeline_est_b_start_s"], errors="coerce")
    df_out["file_b_part_order"] = (
        b_start_num.groupby(df_out["file_b"]).rank(method="dense", na_option="bottom").fillna(0).astype(int)
    )
    min_safe_overlap_s = 120.0
    rename_ready = (
        (~df_out["needs_review"])
        & (pd.to_numeric(df_out["confidence_score"], errors="coerce").fillna(0.0) >= 85.0)
        & (pd.to_numeric(df_out["timeline_est_overlap_s"], errors="coerce").fillna(0.0) >= min_safe_overlap_s)
        & (pd.to_numeric(df_out["timeline_a_unique_covered_est_pct"], errors="coerce").fillna(0.0) >= SAFE_A_COVERAGE_MIN_PCT)
    )
    if "matched_by_timeline" in df_out.columns:
        rename_ready = rename_ready & df_out["matched_by_timeline"].astype(bool)
    df_out["rename_ready"] = rename_ready

    # Sorting: strong groups first, keep file_b grouped, strong rows first within each group.
    df_out["_file_b_sort"] = df_out["file_b"].map(
        lambda x: os.path.normcase(os.path.normpath(x)) if isinstance(x, str) else ""
    )
    df_out["_file_a_sort"] = df_out["file_a"].map(
        lambda x: os.path.normcase(os.path.normpath(x)) if isinstance(x, str) else ""
    )
    df_out = df_out.sort_values(
        by=[
            "group_best_confidence",
            "group_confidence_gap",
            "_file_b_sort",
            "confidence_score",
            "evidence_score",
            "matched_by_count",
            "_file_a_sort",
        ],
        ascending=[False, False, True, False, False, False, True],
    ).drop(columns=["_file_b_sort", "_file_a_sort"]).reset_index(drop=True)

    # Export a compact Consolidated sheet (reduce noise from raw mode metrics).
    consolidated_view = select_existing_columns(
        df_out,
        consolidated_sheet_columns(mode_names, list(df_out.columns)),
    )

    # Build full-file coverage sheets for A and B (include matched and unmatched files).

    runtime_basis_cache: dict[str, tuple[float, float]] = {}

    def _get_runtime_basis(path: str) -> tuple[float, float]:
        """
        Return (raw_duration_s, playable_duration_s) for report rows.

        playable_duration_s excludes dead head/tail and any inferred internal dead sections,
        but not A-side self-repeat removal. That stays in the A-unique coverage metrics.
        """
        norm = normalize_path(path)
        cached = runtime_basis_cache.get(norm)
        if cached is not None:
            return cached

        raw_duration_s = 0.0
        for source_map in (duration_a_map, duration_b_map):
            if path in source_map:
                try:
                    raw_duration_s = max(raw_duration_s, float(source_map[path]))
                except Exception:
                    pass
        try:
            probe_duration_s = float(ffprobe_duration_seconds(path))
        except Exception:
            probe_duration_s = 0.0
        raw_duration_s = max(raw_duration_s, max(0.0, probe_duration_s))

        if raw_duration_s > 0.0:
            _trim_head, _trim_tail, _play_start, _play_end, playable_duration_s, _dead = _resolve_playable_window(
                path,
                raw_duration_s,
            )
        else:
            playable_duration_s = 0.0

        out = (float(raw_duration_s), float(playable_duration_s))
        runtime_basis_cache[norm] = out
        return out

    timeline_speed_ratio_min_eff, timeline_speed_ratio_max_eff, timeline_speed_steps_eff = resolve_timeline_speed_search(
        TIMELINE_ENABLE_SPEED_SWEEP,
        TIMELINE_SPEED_RATIO_MIN,
        TIMELINE_SPEED_RATIO_MAX,
        TIMELINE_SPEED_STEPS,
        fixed_ratio=TIMELINE_SPEED_RATIO_FIXED,
    )
    group_timeline_seq_cache: dict[str, list[tuple[float, int]]] = {}
    group_anchor_cache: dict[str, dict[str, list[tuple[float, bytes]]]] = {}

    def _get_group_timeline_seq(path: str) -> list[tuple[float, int]]:
        return get_filtered_timeline_seq_cached(vhs_gap, group_timeline_seq_cache, path)

    def _get_group_anchors(path: str) -> dict[str, list[tuple[float, bytes]]]:
        return get_cached_anchors(vhs_gap, group_anchor_cache, path)

    def _interval_total_s(intervals: list[tuple[float, float]]) -> float:
        return float(sum(max(0.0, float(e) - float(s)) for s, e in intervals if float(e) > float(s)))

    def _classify_group_b_relation(cov1_pct: float, cov2_pct: float, ok_timeline: bool) -> str:
        if cov1_pct >= float(TIMELINE_COVERAGE_FULL_MIN_PCT) and cov2_pct >= float(TIMELINE_COVERAGE_FULL_MIN_PCT):
            return "full_duplicate"
        if cov1_pct >= float(TIMELINE_COVERAGE_FULL_MIN_PCT):
            return "file_b_1_within_file_b_2"
        if cov2_pct >= float(TIMELINE_COVERAGE_FULL_MIN_PCT):
            return "file_b_2_within_file_b_1"
        if ok_timeline and max(cov1_pct, cov2_pct) >= 30.0:
            return "partial_overlap"
        return "no_clear_overlap"

    def _compare_group_b_pair(group_id: str, file_b_1: str, file_b_2: str) -> dict[str, object]:
        anc_1 = _get_group_anchors(file_b_1)
        anc_2 = _get_group_anchors(file_b_2)
        anchor_stats = compare_anchors(anc_1, anc_2, hamming_thresh=ANCHOR_HAMMING_THRESH)
        anchor_ok, anchor_relation = decide_subset_match(
            anchor_stats,
            min_fraction=ANCHOR_MIN_FRACTION,
            max_mad_s=ANCHOR_MAX_MAD_S,
        )
        if not anchor_ok:
            anchor_relation = "ambiguous"

        seq_1 = _get_group_timeline_seq(file_b_1)
        seq_2 = _get_group_timeline_seq(file_b_2)
        ok_timeline = False
        details = {
            "overlap_strict_s": 0.0,
            "segment_count_strict": 0,
            "segments_a_strict": "",
            "segments_b_strict": "",
        }
        if seq_1 and seq_2:
            ok_timeline, _offset_s, _votes_n, _overlap_n = audio_match_offset(
                seq_1,
                seq_2,
                total_bits=64,
                hamming_thresh=TIMELINE_HAMMING_THRESH,
                bin_s=TIMELINE_BIN_S,
                min_votes=TIMELINE_MIN_VOTES,
                min_overlap_s=TIMELINE_MIN_OVERLAP_S,
                hop_s=TIMELINE_STEP_S,
                lsh_chunks=TIMELINE_LSH_CHUNKS,
                brute_limit=TIMELINE_BRUTE_MAX,
                strict_hamming_thresh=TIMELINE_STRICT_HAMMING_THRESH,
                strict_min_overlap_s=TIMELINE_STRICT_MIN_OVERLAP_S,
                min_vote_fraction=TIMELINE_MIN_VOTE_FRACTION,
                peak_ratio_min=TIMELINE_PEAK_RATIO_MIN,
                peak_margin=TIMELINE_PEAK_MARGIN,
                speed_ratio_min=timeline_speed_ratio_min_eff,
                speed_ratio_max=timeline_speed_ratio_max_eff,
                speed_steps=timeline_speed_steps_eff,
                max_candidates_per_frame=TIMELINE_MAX_CANDIDATES_PER_FRAME,
                long_overlap_override_s=TIMELINE_LONG_OVERLAP_OVERRIDE_S,
                long_overlap_vote_mult=TIMELINE_LONG_OVERLAP_VOTE_MULT,
                run_gap_mult=TIMELINE_RUN_GAP_MULT,
            )
            details = timeline_postfit_details(
                seq_1,
                seq_2,
                total_bits=64,
                loose_hamming_thresh=TIMELINE_HAMMING_THRESH,
                strict_hamming_thresh=TIMELINE_STRICT_HAMMING_THRESH,
                bin_s=TIMELINE_BIN_S,
                step_s=TIMELINE_STEP_S,
                lsh_chunks=TIMELINE_LSH_CHUNKS,
                brute_limit=TIMELINE_BRUTE_MAX,
                speed_ratio_min=timeline_speed_ratio_min_eff,
                speed_ratio_max=timeline_speed_ratio_max_eff,
                speed_steps=timeline_speed_steps_eff,
                max_candidates_per_frame=TIMELINE_MAX_CANDIDATES_PER_FRAME,
                run_gap_mult=TIMELINE_RUN_GAP_MULT,
                max_matches=TIMELINE_POSTFIT_MAX_MATCHES,
                seed_gap_s=TIMELINE_POSTFIT_SEED_GAP_S,
                return_debug=False,
            )

        overlap_b1_s = float(details.get("overlap_strict_s") or 0.0)
        segments_b2 = parse_segments_text(str(details.get("segments_b_strict") or ""))
        overlap_b2_s = _interval_total_s(segments_b2)
        _raw_1, play_1 = _get_runtime_basis(file_b_1)
        _raw_2, play_2 = _get_runtime_basis(file_b_2)
        overlap_b1_pct = (100.0 * overlap_b1_s / play_1) if play_1 > 0 else 0.0
        overlap_b2_pct = (100.0 * overlap_b2_s / play_2) if play_2 > 0 else 0.0
        timeline_relation = _classify_group_b_relation(overlap_b1_pct, overlap_b2_pct, bool(ok_timeline))
        summary = (
            f"{timeline_relation}; "
            f"{os.path.basename(file_b_1)}={overlap_b1_pct:.1f}%, "
            f"{os.path.basename(file_b_2)}={overlap_b2_pct:.1f}%"
        )
        return {
            "group_id": group_id,
            "file_b_1": file_b_1,
            "file_b_2": file_b_2,
            "timeline_relation": timeline_relation,
            "timeline_match_ok": bool(ok_timeline),
            "timeline_overlap_b1_pct": round(max(0.0, min(100.0, overlap_b1_pct)), 1),
            "timeline_overlap_b2_pct": round(max(0.0, min(100.0, overlap_b2_pct)), 1),
            "timeline_overlap_b1_s": round(max(0.0, overlap_b1_s), 1),
            "timeline_overlap_b2_s": round(max(0.0, overlap_b2_s), 1),
            "timeline_segment_count": int(details.get("segment_count_strict") or 0),
            "timeline_segments_b1": str(details.get("segments_a_strict") or ""),
            "timeline_segments_b2": str(details.get("segments_b_strict") or ""),
            "anchor_relation": str(anchor_relation),
            "anchor_start_fraction": round(float(anchor_stats.get("start_fraction", 0.0) or 0.0), 3),
            "anchor_end_fraction": round(float(anchor_stats.get("end_fraction", 0.0) or 0.0), 3),
            "summary": summary,
        }

    (
        b_coverage_df,
        a_coverage_df,
        unmatched_a_df,
        unmatched_b_df,
        b_matches_norm,
        a_matches_norm,
        b_multimatch_norm,
        b_internal_gap_norm,
        a_multimatch_norm,
        a_internal_gap_norm,
        all_b_files,
        all_a_files,
        b_best_conf,
        a_best_conf,
        b_avg_conf,
        a_avg_conf,
    ) = build_coverage_views(
        df_out=df_out,
        folder_a=folder_a,
        folder_b=folder_b,
        listed_folder_a_files=listed_folder_a_files,
        listed_folder_b_files=listed_folder_b_files,
        timestamp_map=timestamp_map,
        coverage_b_s_map=coverage_b_s_map,
        coverage_b_raw_s_map=coverage_b_raw_s_map,
        duration_b_map=duration_b_map,
        coverage_b_sections_raw_map=coverage_b_sections_raw_map,
        coverage_b_sections_est_map=coverage_b_sections_est_map,
        coverage_b_unmatched_desc_map=coverage_b_unmatched_desc_map,
        coverage_b_uncertain_desc_map=coverage_b_uncertain_desc_map,
        coverage_a_s_map=coverage_a_s_map,
        coverage_a_raw_s_map=coverage_a_raw_s_map,
        duration_a_map=duration_a_map,
        coverage_a_unique_s_map=coverage_a_unique_s_map,
        coverage_a_unique_duration_map=coverage_a_unique_duration_map,
        coverage_a_self_repeat_s_map=coverage_a_self_repeat_s_map,
        coverage_a_sections_raw_map=coverage_a_sections_raw_map,
        coverage_a_sections_est_map=coverage_a_sections_est_map,
        coverage_a_unique_sections_est_map=coverage_a_unique_sections_est_map,
        coverage_a_unmatched_desc_map=coverage_a_unmatched_desc_map,
        coverage_a_unique_uncertain_desc_map=coverage_a_unique_uncertain_desc_map,
        get_runtime_basis=_get_runtime_basis,
        coverage_phrase_fn=_coverage_phrase,
    )
    df_work = df_out.copy()
    df_work["_file_a_norm"] = df_work["file_a"].map(lambda x: normalize_path(x) if isinstance(x, str) else "")
    df_work["_file_b_norm"] = df_work["file_b"].map(lambda x: normalize_path(x) if isinstance(x, str) else "")
    ts_start_norm = {k: str(v.get("start", "") or "") for k, v in timestamp_map.items()}
    ts_end_norm = {k: str(v.get("end", "") or "") for k, v in timestamp_map.items()}
    ts_span_norm = {k: int(v.get("span_months", 0) or 0) for k, v in timestamp_map.items()}
    ts_hits_norm = {k: int(v.get("hits", 0) or 0) for k, v in timestamp_map.items()}
    ts_out_order_norm = {k: bool(v.get("out_of_order", False)) for k, v in timestamp_map.items()}
    coverage_b_s_norm = {normalize_path(k): float(v) for k, v in coverage_b_s_map.items()}
    duration_b_norm = {normalize_path(k): float(v) for k, v in duration_b_map.items()}
    coverage_b_sections_est_norm = {normalize_path(k): int(v) for k, v in coverage_b_sections_est_map.items()}
    coverage_b_unmatched_desc_norm = {normalize_path(k): str(v) for k, v in coverage_b_unmatched_desc_map.items()}
    coverage_b_uncertain_desc_norm = {normalize_path(k): str(v) for k, v in coverage_b_uncertain_desc_map.items()}
    coverage_a_s_norm = {normalize_path(k): float(v) for k, v in coverage_a_s_map.items()}
    duration_a_norm = {normalize_path(k): float(v) for k, v in duration_a_map.items()}
    coverage_a_unique_s_norm = {normalize_path(k): float(v) for k, v in coverage_a_unique_s_map.items()}
    coverage_a_unique_duration_norm = {normalize_path(k): float(v) for k, v in coverage_a_unique_duration_map.items()}
    coverage_a_self_repeat_s_norm = {normalize_path(k): float(v) for k, v in coverage_a_self_repeat_s_map.items()}
    coverage_a_sections_est_norm = {normalize_path(k): int(v) for k, v in coverage_a_sections_est_map.items()}
    coverage_a_unique_sections_est_norm = {normalize_path(k): int(v) for k, v in coverage_a_unique_sections_est_map.items()}
    coverage_a_unmatched_desc_norm = {normalize_path(k): str(v) for k, v in coverage_a_unmatched_desc_map.items()}
    coverage_a_unique_uncertain_desc_norm = {normalize_path(k): str(v) for k, v in coverage_a_unique_uncertain_desc_map.items()}
    b_match_count = {
        normalize_path(str(row["file_b"])): int(row["matched_file_a_count"])
        for _, row in b_coverage_df.iterrows()
        if isinstance(row.get("file_b"), str)
    }
    a_match_count = {
        normalize_path(str(row["file_a"])): int(row["matched_file_b_count"])
        for _, row in a_coverage_df.iterrows()
        if isinstance(row.get("file_a"), str)
    }

    # Preserve manual workflow status/notes across report rebuilds.
    prior_queue_state, prior_remux_state, prior_remux_state_by_path, has_done_local = load_prior_workflow_and_remux_state(
        output_path=output_path,
        state_source_path=state_source_path,
    )
    edit_plan_df = load_prior_edit_plan(
        output_path=output_path,
        state_source_path=state_source_path,
    )
    done_status_tokens = {"done", "complete", "completed", "archived"}
    if prior_queue_state:
        loaded_done_count = int(
            sum(
                1
                for v in prior_queue_state.values()
                if re.sub(r"[^a-z]+", "", str(v.get("workflow_status", "")).strip().lower()) in done_status_tokens
            )
        )
        print(
            f"[consolidate] prior workflow states loaded: {len(prior_queue_state)} (done={loaded_done_count})",
            flush=True,
        )

    # Build connected match groups (A/B bipartite components) for workflow.
    def _path_sort_key(path: str) -> str:
        return os.path.normcase(os.path.normpath(path)) if isinstance(path, str) else ""

    node_to_path: dict[str, str] = {}
    node_to_side: dict[str, str] = {}
    adjacency: dict[str, set[str]] = {}
    for path in all_b_files:
        norm = normalize_path(path)
        node = f"B|{norm}"
        node_to_path[node] = path
        node_to_side[node] = "B"
        adjacency.setdefault(node, set())
    for path in all_a_files:
        norm = normalize_path(path)
        node = f"A|{norm}"
        node_to_path[node] = path
        node_to_side[node] = "A"
        adjacency.setdefault(node, set())

    for _, row in df_work.iterrows():
        fa = row.get("file_a")
        fb = row.get("file_b")
        if not isinstance(fa, str) or not isinstance(fb, str):
            continue
        an = normalize_path(fa)
        bn = normalize_path(fb)
        a_node = f"A|{an}"
        b_node = f"B|{bn}"
        if a_node not in adjacency or b_node not in adjacency:
            continue
        adjacency[a_node].add(b_node)
        adjacency[b_node].add(a_node)

    def _node_sort_key(node: str) -> tuple[int, str]:
        side = node_to_side.get(node, "Z")
        return (0 if side == "B" else 1, _path_sort_key(node_to_path.get(node, "")))

    components: list[list[str]] = []
    seen_nodes: set[str] = set()
    for node in sorted(adjacency.keys(), key=_node_sort_key):
        if node in seen_nodes:
            continue
        stack = [node]
        comp: list[str] = []
        while stack:
            cur = stack.pop()
            if cur in seen_nodes:
                continue
            seen_nodes.add(cur)
            comp.append(cur)
            for nb in adjacency.get(cur, set()):
                if nb not in seen_nodes:
                    stack.append(nb)
        components.append(comp)

    def _component_sort_key(comp: list[str]) -> tuple[int, str]:
        b_paths = sorted(_path_sort_key(node_to_path[n]) for n in comp if node_to_side.get(n) == "B")
        a_paths = sorted(_path_sort_key(node_to_path[n]) for n in comp if node_to_side.get(n) == "A")
        if b_paths:
            return (0, b_paths[0])
        if a_paths:
            return (1, a_paths[0])
        return (2, "")

    components = sorted(components, key=_component_sort_key)

    rename_queue_rows: list[dict[str, object]] = []
    b_group_compare_rows: list[dict[str, object]] = []
    b_group_summary_map: dict[str, list[str]] = {}
    for g_idx, comp in enumerate(components, start=1):
        group_id = f"G{g_idx:03d}"
        members = sorted(comp, key=_node_sort_key)
        group_a_count = int(sum(1 for n in members if node_to_side.get(n) == "A"))
        group_b_count = int(sum(1 for n in members if node_to_side.get(n) == "B"))
        if group_a_count > 0 and group_b_count > 0:
            group_kind = "matched_group"
        elif group_a_count > 0:
            group_kind = "unmatched_a"
        else:
            group_kind = "unmatched_b"

        if group_b_count >= 2:
            b_paths_in_group = sorted(
                [node_to_path[n] for n in members if node_to_side.get(n) == "B" and isinstance(node_to_path.get(n), str)],
                key=_path_sort_key,
            )
            for i in range(len(b_paths_in_group)):
                for j in range(i + 1, len(b_paths_in_group)):
                    pair_row = _compare_group_b_pair(group_id, b_paths_in_group[i], b_paths_in_group[j])
                    b_group_compare_rows.append(pair_row)
                    rel = str(pair_row.get("timeline_relation", "") or "")
                    p1 = str(pair_row.get("file_b_1", "") or "")
                    p2 = str(pair_row.get("file_b_2", "") or "")
                    pct1 = float(pair_row.get("timeline_overlap_b1_pct", 0.0) or 0.0)
                    pct2 = float(pair_row.get("timeline_overlap_b2_pct", 0.0) or 0.0)
                    if p1:
                        b_group_summary_map.setdefault(normalize_path(p1), []).append(
                            f"{os.path.basename(p2)}: {rel} ({pct1:.1f}% of this, {pct2:.1f}% of other)"
                        )
                    if p2:
                        b_group_summary_map.setdefault(normalize_path(p2), []).append(
                            f"{os.path.basename(p1)}: {rel} ({pct2:.1f}% of this, {pct1:.1f}% of other)"
                        )

        for m_idx, node in enumerate(members, start=1):
            side = node_to_side.get(node, "")
            path = node_to_path.get(node, "")
            norm = normalize_path(path)
            state = prior_queue_state.get(norm, {})

            base_row = {
                "row_type": "file",
                "group_id": group_id,
                "group_kind": group_kind,
                "group_file_count": int(len(members)),
                "group_file_a_count": group_a_count,
                "group_file_b_count": group_b_count,
                "file_side": side,
                "file_path": path,
                "file_name": os.path.basename(path) if isinstance(path, str) else "",
                "osd_month_year_start": safe_text_cell(ts_start_norm.get(norm, "")),
                "osd_month_year_end": safe_text_cell(ts_end_norm.get(norm, "")),
                "osd_span_months": int(ts_span_norm.get(norm, 0)),
                "osd_hits": int(ts_hits_norm.get(norm, 0)),
                "same_group_file_b_summary": "",
                "workflow_status": safe_text_cell(state.get("workflow_status", "")),
                "execution_status": safe_text_cell(state.get("execution_status", "")),
                "proposed_new_name": safe_text_cell(state.get("proposed_new_name", "")),
                "decision": safe_text_cell(state.get("decision", "")),
                "notes": safe_text_cell(state.get("notes", "")),
                "_group_order": int(g_idx),
                "_member_order": int(m_idx),
            }

            if side == "B":
                raw_runtime_s, playable_runtime_s = _get_runtime_basis(path)
                dur_s = float(duration_b_norm.get(norm, playable_runtime_s))
                cov_est_s = float(coverage_b_s_norm.get(norm, 0.0))
                cov_est_pct = (100.0 * cov_est_s / dur_s) if dur_s > 0 else 0.0
                sections = int(coverage_b_sections_est_norm.get(norm, 0))
                unmatched_desc = str(coverage_b_unmatched_desc_norm.get(norm, ""))
                uncertain_desc = str(coverage_b_uncertain_desc_norm.get(norm, ""))
                has_middle_gap = ("middle" in unmatched_desc.lower())
                coverage_summary = _coverage_phrase(
                    "file_b",
                    float(max(0.0, min(100.0, cov_est_pct))),
                    int(b_match_count.get(norm, 0)),
                    sections,
                    unmatched_desc,
                    uncertain_desc,
                    covered_s=float(cov_est_s),
                    duration_s=float(dur_s),
                )
                row = {
                    **base_row,
                    "matched_file_count": int(b_match_count.get(norm, 0)),
                    "matched_file_names": " | ".join(b_matches_norm.get(norm, [])),
                    "same_group_file_b_summary": " | ".join(b_group_summary_map.get(norm, [])),
                    "best_pair_confidence_score": float(b_best_conf.get(norm, 0.0)),
                    "avg_pair_confidence_score": float(b_avg_conf.get(norm, 0.0)),
                    "video_runtime_s": round(raw_runtime_s, 1),
                    # B-side currently has dead-section removal only; no B self-repeat model yet.
                    "runtime_ex_dead_and_duplicate_s": round(playable_runtime_s, 1),
                    "timeline_a_unique_covered_est_pct": "",
                    "timeline_a_self_repeat_redundant_pct": "",
                    "timeline_coverage_est_pct": round(max(0.0, min(100.0, cov_est_pct)), 1),
                    "timeline_coverage_sections_est": sections,
                    "overlap_multimatch": bool(b_multimatch_norm.get(norm, False)),
                    "has_internal_unmatched_gaps": bool(b_internal_gap_norm.get(norm, False)),
                    "has_middle_unmatched_gap": bool(has_middle_gap),
                    "coverage_summary": coverage_summary,
                }
            else:
                raw_runtime_s, playable_runtime_s = _get_runtime_basis(path)
                dur_s = float(duration_a_norm.get(norm, playable_runtime_s))
                cov_est_s = float(coverage_a_s_norm.get(norm, 0.0))
                cov_est_pct = (100.0 * cov_est_s / dur_s) if dur_s > 0 else 0.0
                unique_cov_est_s = float(coverage_a_unique_s_norm.get(norm, 0.0))
                unique_dur_s = float(coverage_a_unique_duration_norm.get(norm, max(0.0, playable_runtime_s)))
                unique_cov_est_pct = (100.0 * unique_cov_est_s / unique_dur_s) if unique_dur_s > 0 else 0.0
                repeat_s = float(coverage_a_self_repeat_s_norm.get(norm, 0.0))
                repeat_pct = (100.0 * repeat_s / dur_s) if dur_s > 0 else 0.0
                sections = int(coverage_a_sections_est_norm.get(norm, 0))
                unmatched_desc = str(coverage_a_unmatched_desc_norm.get(norm, ""))
                uncertain_desc = str(coverage_a_unique_uncertain_desc_norm.get(norm, ""))
                has_middle_gap = ("middle" in unmatched_desc.lower())
                coverage_summary = _coverage_phrase(
                    "file_a unique content",
                    float(max(0.0, min(100.0, unique_cov_est_pct))),
                    int(a_match_count.get(norm, 0)),
                    int(coverage_a_unique_sections_est_norm.get(norm, 0)),
                    unmatched_desc,
                    uncertain_desc,
                    covered_s=float(unique_cov_est_s),
                    duration_s=float(unique_dur_s),
                )
                row = {
                    **base_row,
                    "matched_file_count": int(a_match_count.get(norm, 0)),
                    "matched_file_names": " | ".join(a_matches_norm.get(norm, [])),
                    "best_pair_confidence_score": float(a_best_conf.get(norm, 0.0)),
                    "avg_pair_confidence_score": float(a_avg_conf.get(norm, 0.0)),
                    "video_runtime_s": round(raw_runtime_s, 1),
                    "runtime_ex_dead_and_duplicate_s": round(unique_dur_s if unique_dur_s > 0 else playable_runtime_s, 1),
                    "timeline_a_unique_covered_est_pct": round(max(0.0, min(100.0, unique_cov_est_pct)), 1),
                    "timeline_a_self_repeat_redundant_pct": round(max(0.0, min(100.0, repeat_pct)), 1),
                    "timeline_coverage_est_pct": round(max(0.0, min(100.0, cov_est_pct)), 1),
                    "timeline_coverage_sections_est": sections,
                    "overlap_multimatch": bool(a_multimatch_norm.get(norm, False)),
                    "has_internal_unmatched_gaps": bool(a_internal_gap_norm.get(norm, False)),
                    "has_middle_unmatched_gap": bool(has_middle_gap),
                    "coverage_summary": coverage_summary,
                }
            rename_queue_rows.append(row)

    rename_queue_df = pd.DataFrame(rename_queue_rows)
    b_group_compare_df = pd.DataFrame(b_group_compare_rows, columns=B_GROUP_COMPARE_SHEET_COLUMNS)
    if not rename_queue_df.empty:
        group_min_a_cov_map: dict[str, float] = {}
        group_min_b_cov_map: dict[str, float] = {}
        group_best_conf_map: dict[str, float] = {}
        group_any_multi_map: dict[str, bool] = {}
        group_any_gap_map: dict[str, bool] = {}
        group_any_middle_gap_map: dict[str, bool] = {}
        group_reco_map: dict[str, str] = {}
        group_tier_map: dict[str, str] = {}

        for gid, grp in rename_queue_df.groupby("group_id", dropna=True):
            gid_s = str(gid)
            a_grp = grp[grp["file_side"].fillna("").astype(str) == "A"]
            b_grp = grp[grp["file_side"].fillna("").astype(str) == "B"]
            a_cov = pd.to_numeric(a_grp.get("timeline_a_unique_covered_est_pct", pd.Series([], dtype=float)), errors="coerce").dropna()
            b_cov = pd.to_numeric(b_grp.get("timeline_coverage_est_pct", pd.Series([], dtype=float)), errors="coerce").dropna()
            conf = pd.to_numeric(grp.get("best_pair_confidence_score", pd.Series([], dtype=float)), errors="coerce").dropna()
            min_a_cov = float(a_cov.min()) if not a_cov.empty else float("nan")
            med_a_cov = float(a_cov.median()) if not a_cov.empty else float("nan")
            min_b_cov = float(b_cov.min()) if not b_cov.empty else float("nan")
            med_b_cov = float(b_cov.median()) if not b_cov.empty else float("nan")
            best_conf = float(conf.max()) if not conf.empty else 0.0
            any_multi = bool(grp["overlap_multimatch"].fillna(False).astype(bool).any())
            any_gap = bool(grp["has_internal_unmatched_gaps"].fillna(False).astype(bool).any())
            any_middle_gap = bool(grp["has_middle_unmatched_gap"].fillna(False).astype(bool).any())
            kind_vals = grp["group_kind"].dropna().astype(str)
            group_kind = str(kind_vals.iloc[0]) if not kind_vals.empty else ""

            reco = "manual_review"
            tier = "C"
            if group_kind == "matched_group":
                if (
                    (not np.isnan(min_a_cov))
                    and (not np.isnan(min_b_cov))
                    and (min_a_cov >= 95.0)
                    and (min_b_cov >= 90.0)
                    and (best_conf >= 82.0)
                    and (not any_middle_gap)
                ):
                    reco = "likely_safe_retire_a"
                    tier = "A"
                elif (
                    (((not np.isnan(med_a_cov)) and (med_a_cov >= 85.0)) or ((not np.isnan(med_b_cov)) and (med_b_cov >= 85.0)))
                    and (best_conf >= 72.0)
                    and (not any_middle_gap)
                ):
                    reco = "spot_check"
                    tier = "B"
                elif (
                    (best_conf >= 78.0)
                    and (not any_middle_gap)
                    and (not any_gap)
                ):
                    reco = "spot_check"
                    tier = "B"
                if any_multi and reco == "likely_safe_retire_a":
                    # Multiple overlaps are expected for split/overlapping captures.
                    # Only downgrade when the multimatch still leaves material ambiguity.
                    multimatch_still_ambiguous = (
                        any_gap
                        or any_middle_gap
                        or np.isnan(min_a_cov)
                        or np.isnan(min_b_cov)
                        or (min_a_cov < 99.5)
                        or (min_b_cov < 99.5)
                    )
                    if multimatch_still_ambiguous:
                        reco = "spot_check"
                        tier = "B"
            elif group_kind == "unmatched_a":
                reco = "unmatched_keep_a"
                tier = "U"
            elif group_kind == "unmatched_b":
                reco = "unmatched_keep_b"
                tier = "U"

            group_min_a_cov_map[gid_s] = min_a_cov
            group_min_b_cov_map[gid_s] = min_b_cov
            group_best_conf_map[gid_s] = best_conf
            group_any_multi_map[gid_s] = any_multi
            group_any_gap_map[gid_s] = any_gap
            group_any_middle_gap_map[gid_s] = any_middle_gap
            group_reco_map[gid_s] = reco
            group_tier_map[gid_s] = tier

        rename_queue_df["group_min_a_unique_covered_est_pct"] = rename_queue_df["group_id"].map(
            lambda g: group_min_a_cov_map.get(str(g), np.nan)
        )
        rename_queue_df["group_min_b_coverage_est_pct"] = rename_queue_df["group_id"].map(
            lambda g: group_min_b_cov_map.get(str(g), np.nan)
        )
        rename_queue_df["group_best_confidence_score"] = rename_queue_df["group_id"].map(
            lambda g: group_best_conf_map.get(str(g), np.nan)
        )
        rename_queue_df["group_any_overlap_multimatch"] = rename_queue_df["group_id"].map(
            lambda g: group_any_multi_map.get(str(g), False)
        )
        rename_queue_df["group_any_internal_unmatched_gaps"] = rename_queue_df["group_id"].map(
            lambda g: group_any_gap_map.get(str(g), False)
        )
        rename_queue_df["group_any_middle_unmatched_gap"] = rename_queue_df["group_id"].map(
            lambda g: group_any_middle_gap_map.get(str(g), False)
        )
        rename_queue_df["group_recommendation"] = rename_queue_df["group_id"].map(
            lambda g: group_reco_map.get(str(g), "")
        )
        rename_queue_df["triage_tier"] = rename_queue_df["group_id"].map(
            lambda g: group_tier_map.get(str(g), "U")
        )
        tier_order = {"A": 0, "B": 1, "C": 2, "U": 3}
        kind_order = {"matched_group": 0, "unmatched_a": 1, "unmatched_b": 2}
        rename_queue_df["_tier_order"] = rename_queue_df["triage_tier"].map(lambda t: tier_order.get(str(t), 9)).astype(int)
        rename_queue_df["_group_kind_order"] = rename_queue_df["group_kind"].map(lambda k: kind_order.get(str(k), 9)).astype(int)
        rename_queue_df = rename_queue_df.sort_values(
            by=["_tier_order", "_group_kind_order", "_group_order", "_member_order"],
            ascending=[True, True, True, True],
        ).reset_index(drop=True)
        rename_queue_df = rename_queue_df.drop(columns=["_tier_order", "_group_kind_order"], errors="ignore")

    remux_plan_rows: list[dict[str, object]] = []
    remux_short_rows: list[dict[str, object]] = []
    a_pair_rows_for_remux: dict[str, pd.DataFrame] = {
        str(k): v.copy()
        for k, v in df_out.groupby("file_a", dropna=True)
        if isinstance(k, str)
    }
    remux_borderline_b_grid_cache: dict[tuple[str, float], dict[float, tuple[np.ndarray, np.ndarray]]] = {}

    def _estimate_borderline_b_match_for_segment(
        file_a: str,
        seg_start_s: float,
        seg_end_s: float,
    ) -> dict[str, object]:
        grp = a_pair_rows_for_remux.get(str(file_a))
        if grp is None or grp.empty:
            return {}
        seg_len_s = max(0.0, float(seg_end_s) - float(seg_start_s))
        if seg_len_s <= 0.0 or seg_len_s > float(REMUX_BORDERLINE_MAX_SEGMENT_S):
            return {}
        probe_descs = sample_segment_probe_descriptors(
            file_a,
            float(seg_start_s),
            float(seg_end_s),
            probe_count=int(REMUX_BORDERLINE_PROBE_COUNT),
        )
        if len(probe_descs) < 2:
            return {}
        best: dict[str, object] | None = None
        best_score: tuple[float, float, float] | None = None
        for _, row in grp.iterrows():
            file_b = str(row.get("file_b", "") or "")
            if not file_b:
                continue
            dur_b = pd.to_numeric(pd.Series([row.get("timeline_est_duration_b_s")]), errors="coerce").iloc[0]
            if pd.isna(dur_b) or float(dur_b) <= float(seg_len_s):
                continue
            grid_key = (str(file_b), float(REMUX_BORDERLINE_SEARCH_STEP_S))
            b_grid = remux_borderline_b_grid_cache.get(grid_key)
            if b_grid is None:
                b_grid = build_timeline_descriptor_grid(
                    file_b,
                    duration_s=float(dur_b),
                    step_s=float(REMUX_BORDERLINE_SEARCH_STEP_S),
                )
                remux_borderline_b_grid_cache[grid_key] = b_grid
            if not b_grid:
                continue
            best_coarse_start = None
            best_coarse_score = -1.0
            second_coarse_score = -1.0
            max_start_s = max(0.0, float(dur_b) - float(seg_len_s))
            start_s = 0.0
            while start_s <= max_start_s + 1e-6:
                avg_score, used_n = score_segment_against_descriptor_grid(
                    probe_descs,
                    b_grid,
                    float(start_s),
                )
                if used_n >= 2:
                    if avg_score > best_coarse_score:
                        second_coarse_score = best_coarse_score
                        best_coarse_score = avg_score
                        best_coarse_start = float(start_s)
                    elif avg_score > second_coarse_score:
                        second_coarse_score = avg_score
                start_s += float(REMUX_BORDERLINE_SEARCH_STEP_S)
            if best_coarse_start is None:
                continue
            refine_start = max(0.0, float(best_coarse_start) - float(REMUX_BORDERLINE_REFINE_RADIUS_S))
            refine_end = min(max_start_s, float(best_coarse_start) + float(REMUX_BORDERLINE_REFINE_RADIUS_S))
            refine_grid = build_timeline_descriptor_grid(
                file_b,
                start_s=float(refine_start),
                duration_s=max(0.0, (float(refine_end) - float(refine_start)) + float(seg_len_s) + float(REMUX_BORDERLINE_REFINE_STEP_S)),
                step_s=float(REMUX_BORDERLINE_REFINE_STEP_S),
            )
            best_refined_start = best_coarse_start
            best_refined_score = best_coarse_score
            refine_pos = refine_start
            while refine_pos <= refine_end + 1e-6:
                avg_score, used_n = score_segment_against_descriptor_grid(
                    probe_descs,
                    refine_grid,
                    float(refine_pos),
                )
                if used_n >= 2 and avg_score > best_refined_score:
                    best_refined_score = avg_score
                    best_refined_start = float(refine_pos)
                refine_pos += float(REMUX_BORDERLINE_REFINE_STEP_S)
            if best_refined_score < float(REMUX_BORDERLINE_SCORE_MIN):
                continue
            if second_coarse_score > -0.5 and (best_refined_score - float(second_coarse_score)) < float(REMUX_BORDERLINE_SCORE_MARGIN):
                continue
            conf = float(pd.to_numeric(pd.Series([row.get("confidence_score")]), errors="coerce").fillna(0.0).iloc[0])
            score = (-float(best_refined_score), -float(conf), float(best_refined_start))
            if best_score is None or score < best_score:
                b_start = max(0.0, min(float(dur_b), float(best_refined_start)))
                b_end = max(0.0, min(float(dur_b), float(best_refined_start) + float(seg_len_s)))
                best_score = score
                best = {
                    "borderline_maybe_file_b_name": Path(file_b).name,
                    "borderline_maybe_b_start_s": round(float(b_start), 1),
                    "borderline_maybe_b_end_s": round(float(b_end), 1),
                    "borderline_maybe_summary": (
                        f"possible visual match to {Path(file_b).name} around "
                        f"{_format_hms_compact(max(0.0, float(b_start)))}-"
                        f"{_format_hms_compact(max(0.0, float(b_end)))} "
                        f"(descriptor search score {best_refined_score:.2f})"
                    ),
                }
        return best or {}

    if not rename_queue_df.empty:
        a_rows_for_remux = rename_queue_df[
            (rename_queue_df["row_type"].fillna("").astype(str) == "file")
            & (rename_queue_df["file_side"].fillna("").astype(str) == "A")
        ].copy()
        for _, arow in a_rows_for_remux.iterrows():
            path = str(arow.get("file_path", "") or "")
            if not path:
                continue
            norm = normalize_path(path)
            unmatched_abs = list(coverage_a_unique_unmatched_segments_abs_map.get(path, []))
            uncertain_abs = list(coverage_a_unique_uncertain_segments_abs_map.get(path, []))
            if not unmatched_abs:
                continue
            seg_idx = 0
            for seg_start_s, seg_end_s in unmatched_abs:
                seg_len_s = max(0.0, float(seg_end_s) - float(seg_start_s))
                if seg_len_s < float(REMUX_PLAN_SHORT_MIN_UNIQUE_SEGMENT_S):
                    continue
                seg_idx += 1
                uncertain_overlap_s = _union_interval_length(
                    intersect_intervals_simple([(float(seg_start_s), float(seg_end_s))], uncertain_abs),
                    gap_tolerance_s=0.0,
                )
                if uncertain_overlap_s <= 0.0:
                    seg_status = "definite_unique"
                elif uncertain_overlap_s >= (seg_len_s - 1e-6):
                    seg_status = "borderline_maybe_match"
                else:
                    seg_status = "mixed_unique_and_borderline"
                seg_osd_start, seg_osd_end = _summarize_timestamp_interval(path, seg_start_s, seg_end_s)
                borderline_match_info = {}
                if seg_status != "definite_unique":
                    borderline_match_info = _estimate_borderline_b_match_for_segment(path, seg_start_s, seg_end_s)
                    if seg_status == "borderline_maybe_match" and not borderline_match_info:
                        seg_status = "uncertain_unresolved"
                seg_key = remux_segment_state_key(path, seg_start_s, seg_end_s)
                seg_state = prior_remux_state.get(seg_key, {})
                if not seg_state:
                    candidates = prior_remux_state_by_path.get(normalize_path(path), [])
                    best_state = None
                    best_score = None
                    for item in candidates:
                        try:
                            old_s = float(item.get("start_s", 0.0))
                            old_e = float(item.get("end_s", 0.0))
                        except Exception:
                            continue
                        inter = max(0.0, min(float(seg_end_s), old_e) - max(float(seg_start_s), old_s))
                        union = max(float(seg_end_s), old_e) - min(float(seg_start_s), old_s)
                        overlap_frac = (inter / union) if union > 0.0 else 0.0
                        edge_delta = abs(float(seg_start_s) - old_s) + abs(float(seg_end_s) - old_e)
                        if overlap_frac <= 0.0:
                            continue
                        score = (-overlap_frac, edge_delta)
                        if best_score is None or score < best_score:
                            best_score = score
                            best_state = item.get("state", {})
                    if best_state and (best_score is not None):
                        overlap_frac = -float(best_score[0])
                        edge_delta = float(best_score[1])
                        if overlap_frac >= 0.60 or edge_delta <= 30.0:
                            seg_state = dict(best_state)
                row_payload = {
                    "workflow_status": safe_text_cell(seg_state.get("workflow_status", "")),
                    "execution_status": safe_text_cell(seg_state.get("execution_status", "")),
                    "proposed_output_name": safe_text_cell(seg_state.get("proposed_output_name", "")),
                    "unique_segment_status": seg_status,
                    "file_a_name": safe_text_cell(arow.get("file_name", "")),
                    "segment_index": int(seg_idx),
                    "matched_file_b_names": safe_text_cell(arow.get("matched_file_names", "")),
                    "borderline_maybe_file_b_name": safe_text_cell(borderline_match_info.get("borderline_maybe_file_b_name", "")),
                    "borderline_maybe_b_start_s": borderline_match_info.get("borderline_maybe_b_start_s", ""),
                    "borderline_maybe_b_end_s": borderline_match_info.get("borderline_maybe_b_end_s", ""),
                    "borderline_maybe_summary": safe_text_cell(borderline_match_info.get("borderline_maybe_summary", "")),
                    "unique_segment_duration_s": round(seg_len_s, 1),
                    "unique_segment_summary": remux_segment_summary(seg_status, seg_len_s, uncertain_overlap_s),
                    "file_a_unique_summary": safe_text_cell(arow.get("coverage_summary", "")),
                    "unique_segment_osd_month_year_start": safe_text_cell(seg_osd_start),
                    "unique_segment_osd_month_year_end": safe_text_cell(seg_osd_end),
                    "file_a_osd_month_year_start": safe_text_cell(arow.get("osd_month_year_start", "")),
                    "file_a_osd_month_year_end": safe_text_cell(arow.get("osd_month_year_end", "")),
                    "source_file_path": path,
                    "segment_start_s": round(float(seg_start_s), 1),
                    "segment_end_s": round(float(seg_end_s), 1),
                    "video_runtime_s": arow.get("video_runtime_s", ""),
                    "runtime_ex_dead_and_duplicate_s": arow.get("runtime_ex_dead_and_duplicate_s", ""),
                    "group_id": safe_text_cell(arow.get("group_id", "")),
                    "notes": safe_text_cell(seg_state.get("notes", "")),
                }
                if seg_len_s >= float(REMUX_PLAN_MIN_UNIQUE_SEGMENT_S):
                    remux_plan_rows.append(row_payload)
                else:
                    remux_short_rows.append(row_payload)
    remux_plan_df = pd.DataFrame(remux_plan_rows)
    remux_short_df = pd.DataFrame(remux_short_rows)
    remux_source_candidates = int(
        sum(
            1
            for segs in coverage_a_unique_unmatched_segments_abs_map.values()
            if any((float(e) - float(s)) >= float(REMUX_PLAN_MIN_UNIQUE_SEGMENT_S) for s, e in segs)
        )
    )
    print(
        (
            f"[consolidate] remux plan candidates: files={remux_source_candidates}, "
            f"long_rows={len(remux_plan_rows)}, short_rows={len(remux_short_rows)}"
        ),
        flush=True,
    )
    if not remux_plan_df.empty:
        remux_plan_df = remux_plan_df.sort_values(
            by=["group_id", "file_a_name", "segment_start_s"],
            ascending=[True, True, True],
        ).reset_index(drop=True)
        remux_plan_df = select_existing_columns(remux_plan_df, REMUX_PLAN_SHEET_COLUMNS)
        for col in [
            "workflow_status",
            "execution_status",
            "proposed_output_name",
            "unique_segment_status",
            "borderline_maybe_file_b_name",
            "borderline_maybe_summary",
            "unique_segment_osd_month_year_start",
            "unique_segment_osd_month_year_end",
            "file_a_osd_month_year_start",
            "file_a_osd_month_year_end",
            "matched_file_b_names",
            "file_a_unique_summary",
            "unique_segment_summary",
            "file_a_name",
            "source_file_path",
            "group_id",
            "notes",
        ]:
            if col in remux_plan_df.columns:
                remux_plan_df[col] = remux_plan_df[col].map(safe_text_cell)

    if not remux_short_df.empty:
        remux_short_df = remux_short_df.sort_values(
            by=["group_id", "file_a_name", "segment_start_s"],
            ascending=[True, True, True],
        ).reset_index(drop=True)
        remux_short_df = select_existing_columns(remux_short_df, REMUX_PLAN_SHEET_COLUMNS)
        for col in [
            "workflow_status",
            "execution_status",
            "proposed_output_name",
            "unique_segment_status",
            "borderline_maybe_file_b_name",
            "borderline_maybe_summary",
            "unique_segment_osd_month_year_start",
            "unique_segment_osd_month_year_end",
            "file_a_osd_month_year_start",
            "file_a_osd_month_year_end",
            "matched_file_b_names",
            "file_a_unique_summary",
            "unique_segment_summary",
            "file_a_name",
            "source_file_path",
            "group_id",
            "notes",
        ]:
            if col in remux_short_df.columns:
                remux_short_df[col] = remux_short_df[col].map(safe_text_cell)

    def _done_status_mask(series: pd.Series) -> pd.Series:
        done_values = {"done", "complete", "completed", "archived"}
        norm = (
            series.fillna("")
            .astype(str)
            .str.strip()
            .str.lower()
            .str.replace(r"[^a-z]", "", regex=True)
        )
        return norm.isin(done_values)

    rename_done_df = pd.DataFrame(columns=rename_queue_df.columns)
    if not rename_queue_df.empty:
        is_done = _done_status_mask(rename_queue_df["workflow_status"])
        rename_done_df = rename_queue_df[is_done].copy().reset_index(drop=True)
        rename_queue_df = rename_queue_df[~is_done].copy().reset_index(drop=True)
        # Hard guard: prevent a file from appearing in both queue and done tabs.
        if (not rename_done_df.empty) and ("file_path" in rename_done_df.columns) and ("file_path" in rename_queue_df.columns):
            done_keys = set(
                rename_done_df["file_path"]
                .fillna("")
                .astype(str)
                .str.strip()
                .str.lower()
            )
            done_keys.discard("")
            if done_keys:
                queue_keys = (
                    rename_queue_df["file_path"]
                    .fillna("")
                    .astype(str)
                    .str.strip()
                    .str.lower()
                )
                rename_queue_df = rename_queue_df[~queue_keys.isin(done_keys)].copy().reset_index(drop=True)

    def _insert_group_separators(df: pd.DataFrame) -> pd.DataFrame:
        if df.empty:
            return df.copy()
        cols = list(df.columns)
        out_rows: list[dict[str, object]] = []
        prev_gid = None
        for _, row in df.iterrows():
            gid = str(row.get("group_id", ""))
            if prev_gid is not None and gid != prev_gid:
                sep = {c: "" for c in cols}
                sep["row_type"] = "separator"
                out_rows.append(sep)
            out_rows.append(row.to_dict())
            prev_gid = gid
        return pd.DataFrame(out_rows, columns=cols)

    rename_queue_df = _insert_group_separators(rename_queue_df)
    rename_done_df = _insert_group_separators(rename_done_df)

    rename_queue_df = select_existing_columns(rename_queue_df, RENAME_WORKFLOW_SHEET_COLUMNS)
    if not rename_done_df.empty:
        rename_done_df = select_existing_columns(rename_done_df, RENAME_WORKFLOW_SHEET_COLUMNS)

    def _validate_report_invariants(named_frames: dict[str, pd.DataFrame]) -> None:
        issues: list[str] = []

        def _check_est_vs_raw(df: pd.DataFrame, sheet: str, est_col: str, raw_col: str, id_cols: list[str]) -> None:
            if est_col not in df.columns or raw_col not in df.columns:
                return
            est = pd.to_numeric(df[est_col], errors="coerce")
            raw = pd.to_numeric(df[raw_col], errors="coerce")
            bad = df[(est + 1e-9) < raw]
            if bad.empty:
                return
            show_cols = [c for c in id_cols + [est_col, raw_col] if c in bad.columns]
            issues.append(f"{sheet}: {est_col} < {raw_col}: {bad[show_cols].head(3).to_dict('records')}")

        def _check_sections(df: pd.DataFrame, sheet: str, est_col: str, raw_col: str, id_cols: list[str]) -> None:
            if est_col not in df.columns or raw_col not in df.columns:
                return
            est = pd.to_numeric(df[est_col], errors="coerce")
            raw = pd.to_numeric(df[raw_col], errors="coerce")
            bad = df[(est - 1e-9) > raw]
            if bad.empty:
                return
            show_cols = [c for c in id_cols + [est_col, raw_col] if c in bad.columns]
            issues.append(f"{sheet}: {est_col} > {raw_col}: {bad[show_cols].head(3).to_dict('records')}")

        def _check_absurd_seconds(df: pd.DataFrame, sheet: str, cols: list[str], id_cols: list[str]) -> None:
            for col in cols:
                if col not in df.columns:
                    continue
                vals = pd.to_numeric(df[col], errors="coerce")
                bad = df[vals.abs() > 1_000_000.0]
                if bad.empty:
                    continue
                show_cols = [c for c in id_cols + [col] if c in bad.columns]
                issues.append(f"{sheet}: absurd seconds in {col}: {bad[show_cols].head(3).to_dict('records')}")

        for sheet, df in named_frames.items():
            if df is None or df.empty:
                continue
            ids = [c for c in ["file_a", "file_b", "file_name"] if c in df.columns]
            _check_est_vs_raw(df, sheet, "timeline_b_coverage_est_pct", "timeline_b_coverage_raw_pct", ids)
            _check_est_vs_raw(df, sheet, "timeline_coverage_est_pct", "timeline_coverage_raw_pct", ids)
            _check_sections(df, sheet, "timeline_b_coverage_sections_est", "timeline_b_coverage_sections_raw", ids)
            _check_sections(df, sheet, "timeline_coverage_sections_est", "timeline_coverage_sections_raw", ids)
            _check_absurd_seconds(
                df,
                sheet,
                [
                    "timeline_est_overlap_s",
                    "timeline_est_overlap_raw_s",
                    "timeline_est_a_start_s",
                    "timeline_est_a_end_s",
                    "timeline_est_b_start_s",
                    "timeline_est_b_end_s",
                    "timeline_coverage_est_s",
                    "timeline_coverage_raw_s",
                    "timeline_b_coverage_est_s",
                    "timeline_b_coverage_raw_s",
                    "segment_start_s",
                    "segment_end_s",
                    "video_runtime_s",
                ],
                ids,
            )

        if issues:
            raise RuntimeError("Report invariant check failed:\n" + "\n".join(issues))

    _validate_report_invariants(
        {
            "Consolidated": consolidated_view,
            "A_Coverage": a_coverage_df,
            "B_Coverage": b_coverage_df,
            "Rename_Queue": rename_queue_df,
            "Rename_Done": rename_done_df,
            "Remux_Plan": remux_plan_df,
            "Remux_Short": remux_short_df,
            "Edit_Plan": edit_plan_df,
        }
    )

    def _blankify_string_nans(df: pd.DataFrame) -> pd.DataFrame:
        if df is None or df.empty:
            return df
        out = df.copy()
        for col in out.columns:
            if pd.api.types.is_object_dtype(out[col]) or pd.api.types.is_string_dtype(out[col]):
                out[col] = out[col].map(safe_text_cell)
        return out

    rename_queue_df = _blankify_string_nans(rename_queue_df)
    rename_done_df = _blankify_string_nans(rename_done_df)
    remux_plan_df = _blankify_string_nans(remux_plan_df)
    remux_short_df = _blankify_string_nans(remux_short_df)
    edit_plan_df = _blankify_string_nans(edit_plan_df)
    b_group_compare_df = _blankify_string_nans(b_group_compare_df)
    consolidated_view = _blankify_string_nans(consolidated_view)
    a_coverage_df = _blankify_string_nans(a_coverage_df)
    b_coverage_df = _blankify_string_nans(b_coverage_df)
    if unmatched_a_df is not None:
        unmatched_a_df = _blankify_string_nans(unmatched_a_df)
    if unmatched_b_df is not None:
        unmatched_b_df = _blankify_string_nans(unmatched_b_df)

    write_consolidated_workbook(
        output_path=output_path,
        row_count=len(df_out),
        rename_queue_df=rename_queue_df,
        rename_done_df=rename_done_df,
        remux_plan_df=remux_plan_df,
        remux_short_df=remux_short_df,
        edit_plan_df=edit_plan_df,
        b_group_compare_df=b_group_compare_df,
        consolidated_view=consolidated_view,
        a_coverage_df=a_coverage_df,
        b_coverage_df=b_coverage_df,
        unmatched_a_df=unmatched_a_df,
        unmatched_b_df=unmatched_b_df,
    )
    return df_out


def run_dedupe_pipeline(
    *,
    directories: list[str],
    run_anchors_scan: bool = False,
    run_legacy_scan: bool = False,
    run_audio_scan: bool = False,
    run_timeline_scan: bool = True,
    run_timestamp_scan: bool = False,
    consolidate_include_anchors: bool = True,
    consolidate_include_legacy: bool = True,
    consolidate_include_audio: bool = False,
    consolidate_include_timeline: bool = True,
    consolidate_include_timestamps: bool = True,
    auto_tune_timeline: bool = False,
    timeline_enable_speed_sweep: bool = TIMELINE_ENABLE_SPEED_SWEEP,
    timestamp_step_s: float = TIMESTAMP_SCAN_STEP_S,
    timestamp_frame_w: int = TIMESTAMP_SCAN_FRAME_W,
    timestamp_frame_h: int = TIMESTAMP_SCAN_FRAME_H,
    timestamp_workers: int = TIMESTAMP_SCAN_WORKERS,
    expected_parts_per_b: int = 2,
    backup_label: str = "",
    open_consolidated_report: bool = False,
) -> dict:
    """
    End-to-end project pipeline:
      1) optional backups
      2) optional auto-tuning per method
      3) optional rescans (anchors/legacy/audio/timeline/timestamps)
      4) consolidated report rebuild
    """
    if len(directories) < 2:
        raise ValueError("run_dedupe_pipeline expects at least two directories (folder A and folder B).")
    folder_a = directories[0]
    folder_b = directories[1]

    # Explicit report names only (no glob), so old suffixed files are ignored.
    anchors_report = os.path.join(REPORTS_DIR, "dedupe_anchors.xlsx")
    legacy_report = os.path.join(REPORTS_DIR, "dedupe_legacy.xlsx")
    audio_report = os.path.join(REPORTS_DIR, "dedupe_audio.xlsx")
    timeline_report = os.path.join(REPORTS_DIR, "dedupe_timeline.xlsx")
    timestamp_report = os.path.join(REPORTS_DIR, "dedupe_timestamps.xlsx")
    consolidated_report = os.path.join(REPORTS_DIR, "dedupe_consolidated.xlsx")
    tuning_report = os.path.join(REPORTS_DIR, "dedupe_tuning.xlsx")
    truth_seed_report = os.path.join(REPORTS_DIR, "dedupe_truth_seed.xlsx")

    overwrite_reports = [consolidated_report, tuning_report]
    if run_anchors_scan:
        overwrite_reports.append(anchors_report)
    if run_legacy_scan:
        overwrite_reports.append(legacy_report)
    if run_audio_scan:
        overwrite_reports.append(audio_report)
    if run_timeline_scan:
        overwrite_reports.append(timeline_report)
    if run_timestamp_scan:
        overwrite_reports.append(timestamp_report)
    backups = backup_reports(overwrite_reports, label=backup_label)

    # Tune using the previous consolidated report when available.
    truth_report = backups.get(consolidated_report)
    if not truth_report:
        truth_report = consolidated_report if os.path.exists(consolidated_report) else ""

    # If there is no previous consolidated report, synthesize one from available mode reports.
    if not truth_report:
        truth_inputs = []
        seed_reports = []
        if consolidate_include_anchors:
            seed_reports.append(anchors_report)
        if consolidate_include_legacy:
            seed_reports.append(legacy_report)
        if consolidate_include_audio:
            seed_reports.append(audio_report)
        if consolidate_include_timeline:
            seed_reports.append(timeline_report)
        for p in seed_reports:
            src = backups.get(p, p)
            if os.path.exists(src):
                truth_inputs.append(src)
        if truth_inputs:
            consolidate_dedupe_reports(
                report_paths=truth_inputs,
                folder_a=folder_a,
                folder_b=folder_b,
                output_path=truth_seed_report,
            )
            truth_report = truth_seed_report

    tuned = {"timeline": {}}
    want_any_tune = bool(auto_tune_timeline)
    if want_any_tune and truth_report and os.path.exists(truth_report):
        tuned = auto_tune_timeline_from_reports(
            directories=directories,
            truth_report_path=truth_report,
            tuning_report_path=tuning_report,
            expected_parts_per_b=expected_parts_per_b,
            enable_timeline=auto_tune_timeline,
        )
        tuned["timeline"] = tuned.get("timeline", {}) if auto_tune_timeline else {}

        print(
            f"[tune] enabled modes: timeline={'yes' if auto_tune_timeline else 'no'}",
            flush=True,
        )
    elif want_any_tune:
        print("[tune] no truth report available; running with defaults for untuned mode(s).", flush=True)
    else:
        print("[tune] auto-tuning disabled; using defaults.", flush=True)

    # Re-scan selected modes.
    if run_anchors_scan:
        find_video_duplicates(
            directories=directories,
            refine_mode="anchors",
            report_path=anchors_report,
            open_report=False,
            export_report=True,
        )
    if run_legacy_scan:
        find_video_duplicates(
            directories=directories,
            refine_mode="legacy",
            report_path=legacy_report,
            open_report=False,
            export_report=True,
        )
    if run_audio_scan:
        find_video_duplicates(
            directories=directories,
            refine_mode="audio",
            report_path=audio_report,
            open_report=False,
            export_report=True,
        )
    if run_timeline_scan:
        timeline_kwargs = dict(tuned.get("timeline", {}))
        timeline_kwargs.setdefault("timeline_enable_speed_sweep", bool(timeline_enable_speed_sweep))
        find_video_duplicates(
            directories=directories,
            refine_mode="timeline",
            report_path=timeline_report,
            open_report=False,
            export_report=True,
            **timeline_kwargs,
        )
    if run_timestamp_scan:
        scan_video_timestamps(
            directories=directories,
            report_path=timestamp_report,
            export_report=True,
            open_report=False,
            step_s=timestamp_step_s,
            frame_w=timestamp_frame_w,
            frame_h=timestamp_frame_h,
            timestamp_workers=timestamp_workers,
        )

    # Rebuild consolidated report from selected fresh outputs and stable reports.
    fresh_report_candidates = []
    if consolidate_include_anchors:
        fresh_report_candidates.append(anchors_report)
    if consolidate_include_legacy:
        fresh_report_candidates.append(legacy_report)
    if consolidate_include_audio:
        fresh_report_candidates.append(audio_report)
    if consolidate_include_timeline:
        fresh_report_candidates.append(timeline_report)
    resolvable_reports = [p for p in fresh_report_candidates if resolve_report_path(p)[0]]
    if not resolvable_reports:
        raise FileNotFoundError(
            "No reports selected/found for consolidation. "
            "Set consolidate_include_* flags or generate matching reports first."
        )
    prior_state_report = backups.get(consolidated_report)
    if not prior_state_report and os.path.exists(consolidated_report):
        prior_state_report = consolidated_report
    consolidate_dedupe_reports(
        report_paths=fresh_report_candidates,
        folder_a=folder_a,
        folder_b=folder_b,
        output_path=consolidated_report,
        state_source_path=prior_state_report,
        timestamp_report_path=(
            timestamp_report
            if (consolidate_include_timestamps and os.path.exists(timestamp_report))
            else None
        ),
    )
    if open_consolidated_report:
        open_excel_file(consolidated_report)
    print(f"[pipeline] completed. consolidated report: {consolidated_report}", flush=True)

    return {
        "audio_report": audio_report,
        "timeline_report": timeline_report,
        "timestamp_report": timestamp_report,
        "consolidated_report": consolidated_report,
        "tuning_report": tuning_report,
        "truth_report": truth_report,
        "tuned": tuned,
    }


def main() -> None:
    settings = load_run_settings("video_dedupe")
    folder_a, folder_b = settings.pop("folder_a", None), settings.pop("folder_b", None)
    if len(sys.argv) > 1:
        if len(sys.argv) != 3:
            raise SystemExit("Usage: python video_dedupe.py [FOLDER_A FOLDER_B]")
        folder_a, folder_b = sys.argv[1:]
    if not folder_a or not folder_b:
        raise SystemExit("Give two folders, or set folder_a and folder_b in local_settings.json.")
    # Settings may use forward slashes; cache keys use the native form.
    run_dedupe_pipeline(directories=[os.path.normpath(folder_a), os.path.normpath(folder_b)], **settings)


if __name__ == "__main__":
    main()
