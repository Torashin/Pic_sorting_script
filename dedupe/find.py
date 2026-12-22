"""The duplicate scan's public entry points."""

from __future__ import annotations

import os
import time
from typing import List

import pandas as pd

from dedupe import settings
from dedupe.audio_mode import run_audio
from dedupe.pairs import focus_set
from dedupe.report_files import export_excel
from dedupe.scan_config import AudioConfig, ScanRun, TimelineConfig, from_prefixed
from dedupe.scan_report import append_sheets, unreadable_sheet
from dedupe.timeline_mode import run_timeline
from dedupe.video_files import collect_video_tasks, file_identities, list_videos_in_folder
from dedupe.visual_mode import VisualConfig, run_visual


def find_video_duplicates(
    directories: List[str],
    faiss_threshold: float      = settings.FAISS_THRESHOLD,
    align_threshold: float      = settings.ALIGN_THRESHOLD,
    align_offset_limit_s: float = settings.ALIGN_OFFSET_LIMIT_S,
    top_k: int                  = settings.TOP_K,
    self_compare: bool          = False,
    use_gpu: bool               = True,
    report_path: str            = settings.DEFAULT_REPORT_PATH,
    refine_mode: str            = "anchors",   # "anchors" | "legacy" | "both" | "audio" | "timeline"
    export_report: bool         = True,
    open_report: bool           = True,
    audio_rms_thresh_db: float | None = settings.AUDIO_RMS_THRESH_DB,
    audio_hamming_thresh: int   = settings.AUDIO_HAMMING_THRESH,
    audio_strict_hamming_thresh: int | None = settings.AUDIO_STRICT_HAMMING_THRESH,
    audio_bin_s: float          = settings.AUDIO_BIN_S,
    audio_min_votes: int        = settings.AUDIO_MIN_VOTES,
    audio_min_vote_fraction: float = settings.AUDIO_MIN_VOTE_FRACTION,
    audio_min_overlap_s: float  = settings.AUDIO_MIN_OVERLAP_S,
    audio_strict_min_overlap_s: float = settings.AUDIO_STRICT_MIN_OVERLAP_S,
    audio_peak_ratio_min: float = settings.AUDIO_PEAK_RATIO_MIN,
    audio_peak_margin: int      = settings.AUDIO_PEAK_MARGIN,
    audio_lsh_chunks: int       = settings.AUDIO_LSH_CHUNKS,
    audio_brute_max: int        = settings.AUDIO_BRUTE_MAX,
    audio_min_bitcount: int = settings.AUDIO_MIN_BITCOUNT,
    audio_max_bitcount: int = settings.AUDIO_MAX_BITCOUNT,
    audio_min_filtered_frames: int = settings.AUDIO_MIN_FILTERED_FRAMES,
    audio_min_unique_ratio: float = settings.AUDIO_MIN_UNIQUE_RATIO,
    audio_duration_ratio_min: float = settings.AUDIO_DURATION_RATIO_MIN,
    audio_min_hashset_intersect_ratio: float = settings.AUDIO_MIN_HASHSET_INTERSECT_RATIO,
    audio_speed_ratio_min: float = settings.AUDIO_SPEED_RATIO_MIN,
    audio_speed_ratio_max: float = settings.AUDIO_SPEED_RATIO_MAX,
    audio_speed_steps: int = settings.AUDIO_SPEED_STEPS,
    audio_max_candidates_per_frame: int = settings.AUDIO_MAX_CANDIDATES_PER_FRAME,
    audio_long_overlap_override_s: float | None = settings.AUDIO_LONG_OVERLAP_OVERRIDE_S,
    audio_long_overlap_vote_mult: float = settings.AUDIO_LONG_OVERLAP_VOTE_MULT,
    audio_run_gap_mult: float = settings.AUDIO_RUN_GAP_MULT,
    audio_mutual_overlap_ratio_min: float = settings.AUDIO_MUTUAL_OVERLAP_RATIO_MIN,
    audio_pair_workers: int | None = None,
    audio_debug_pairs: list[tuple[str, str]] | None = None,
    timeline_pair_workers: int | None = None,
    timeline_hamming_thresh: int = settings.TIMELINE_HAMMING_THRESH,
    timeline_strict_hamming_thresh: int | None = settings.TIMELINE_STRICT_HAMMING_THRESH,
    timeline_bin_s: float = settings.TIMELINE_BIN_S,
    timeline_min_votes: int = settings.TIMELINE_MIN_VOTES,
    timeline_min_vote_fraction: float = settings.TIMELINE_MIN_VOTE_FRACTION,
    timeline_min_overlap_s: float = settings.TIMELINE_MIN_OVERLAP_S,
    timeline_strict_min_overlap_s: float = settings.TIMELINE_STRICT_MIN_OVERLAP_S,
    timeline_peak_ratio_min: float = settings.TIMELINE_PEAK_RATIO_MIN,
    timeline_peak_margin: int = settings.TIMELINE_PEAK_MARGIN,
    timeline_lsh_chunks: int = settings.TIMELINE_LSH_CHUNKS,
    timeline_brute_max: int = settings.TIMELINE_BRUTE_MAX,
    timeline_min_bitcount: int = settings.TIMELINE_MIN_BITCOUNT,
    timeline_max_bitcount: int = settings.TIMELINE_MAX_BITCOUNT,
    timeline_min_filtered_frames: int = settings.TIMELINE_MIN_FILTERED_FRAMES,
    timeline_min_unique_ratio: float = settings.TIMELINE_MIN_UNIQUE_RATIO,
    timeline_duration_ratio_min: float = settings.TIMELINE_DURATION_RATIO_MIN,
    timeline_enable_speed_sweep: bool = settings.TIMELINE_ENABLE_SPEED_SWEEP,
    timeline_speed_ratio_min: float = settings.TIMELINE_SPEED_RATIO_MIN,
    timeline_speed_ratio_max: float = settings.TIMELINE_SPEED_RATIO_MAX,
    timeline_speed_steps: int = settings.TIMELINE_SPEED_STEPS,
    timeline_max_candidates_per_frame: int = settings.TIMELINE_MAX_CANDIDATES_PER_FRAME,
    timeline_long_overlap_override_s: float | None = settings.TIMELINE_LONG_OVERLAP_OVERRIDE_S,
    timeline_long_overlap_vote_mult: float = settings.TIMELINE_LONG_OVERLAP_VOTE_MULT,
    timeline_run_gap_mult: float = settings.TIMELINE_RUN_GAP_MULT,
    focus_file_a_paths: list[str] | None = None,
    focus_file_b_paths: list[str] | None = None,
) -> pd.DataFrame:
    """
    Run dedupe over one or more directories and write a mode-specific report.

    "audio" and "timeline" fingerprint each file and vote on the time offset between
    each pair. "anchors" compares the start and end of every pair; "legacy" shortlists
    pairs by average hash (FAISS) and aligns sparse hashes; "both" does both.
    """
    arguments = dict(locals())
    t0 = time.time()
    print(f"[find_video_duplicates] Start {time.strftime('%H:%M:%S')} (mode={refine_mode})", flush=True)
    print(f"[mode] legacy={'yes' if refine_mode in ('legacy','both') else 'no'}, "
          f"anchors={'yes' if refine_mode in ('anchors','both') else 'no'}, "
          f"audio={'yes' if refine_mode == 'audio' else 'no'}, "
          f"timeline={'yes' if refine_mode == 'timeline' else 'no'}, "
          f"faiss={'no' if refine_mode in ('anchors','audio','timeline') else 'yes'}")

    unreadable: dict[str, str] = {}
    tasks = collect_video_tasks(directories, unreadable)
    for fid, folder in enumerate(directories):
        count = sum(1 for _path, found_in in tasks if found_in == fid)
        print(f"[find_video_duplicates] Folder {fid}: {folder} -> {count} video files", flush=True)
    same_file = file_identities([path for path, _fid in tasks])
    if self_compare:
        # Within one pool a second listing of a file would only repeat its pairs.
        tasks = [(path, fid) for path, fid in tasks if same_file[path] == path]

    if not tasks:
        print("No readable videos found.", flush=True)
        return pd.DataFrame()
    print(f"[totals] {len(tasks)} videos across {len(directories)} folder(s)", flush=True)

    focus_b = focus_set(focus_file_b_paths, "file_b", len(directories))
    focus_a = focus_set(focus_file_a_paths, "file_a", len(directories))
    run = ScanRun(
        tasks=tasks,
        same_file=same_file,
        unreadable=unreadable,
        self_compare=self_compare,
        # With exactly two folders, folder 0 goes on the A side.
        prefer_folder=0 if len(directories) == 2 else None,
        focus_a=focus_a,
        focus_b=focus_b,
        t0=t0,
        report_path=report_path,
        export_report=export_report,
        open_report=open_report,
    )
    if refine_mode == "audio":
        return run_audio(run, from_prefixed(AudioConfig, "audio_", arguments))
    if refine_mode == "timeline":
        return run_timeline(run, from_prefixed(TimelineConfig, "timeline_", arguments))
    return run_visual(run, VisualConfig(
        mode=refine_mode,
        faiss_threshold=faiss_threshold,
        align_threshold=align_threshold,
        align_offset_limit_s=align_offset_limit_s,
        top_k=top_k,
        use_gpu=use_gpu,
    ))


def list_videos_missing_duplicates(
    folder_a: str,
    folder_b: str,
    report_path: str | None = None,
    refine_mode: str = "anchors",
    faiss_threshold: float = settings.FAISS_THRESHOLD,
    align_threshold: float = settings.ALIGN_THRESHOLD,
    align_offset_limit_s: float = settings.ALIGN_OFFSET_LIMIT_S,
) -> pd.DataFrame:
    """
    Compare two folders and list videos in folder_a that have no match in folder_b.
    Writes a single-column Excel report to reports/ and returns the DataFrame.
    """
    if report_path is None:
        report_path = os.path.join(settings.REPORTS_DIR, "missing_from_folder_b.xlsx")

    videos_a = list_videos_in_folder(folder_a)

    matches_df = find_video_duplicates(
        directories=[folder_a, folder_b],
        faiss_threshold=faiss_threshold,
        align_threshold=align_threshold,
        align_offset_limit_s=align_offset_limit_s,
        self_compare=False,
        report_path=os.path.join(settings.REPORTS_DIR, "temp_duplicates_report.xlsx"),
        refine_mode=refine_mode,
        export_report=False,
        open_report=False,
    )

    matched_a = set(matches_df["file_a"]) if not matches_df.empty else set()
    missing = [path for path in videos_a if path not in matched_a]

    out_df = pd.DataFrame({"missing_in_folder_b": missing})
    export_excel(out_df, report_path)
    append_sheets(report_path, [unreadable_sheet(matches_df.attrs.get("unreadable", {}))], "missing")
    return out_df
