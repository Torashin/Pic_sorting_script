"""The duplicate scan's public entry points."""

from __future__ import annotations

import os
import time
from pathlib import Path
from typing import List

import pandas as pd

from dedupe.audio_mode import run_audio
from dedupe.pairs import focus_set
from dedupe.report_files import export_excel
from dedupe.scan_config import AudioConfig, ScanRun, TimelineConfig, from_prefixed
from dedupe.settings import (
    ALIGN_OFFSET_LIMIT_S,
    ALIGN_THRESHOLD,
    AUDIO_BIN_S,
    AUDIO_BRUTE_MAX,
    AUDIO_DURATION_RATIO_MIN,
    AUDIO_HAMMING_THRESH,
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
    AUDIO_PEAK_MARGIN,
    AUDIO_PEAK_RATIO_MIN,
    AUDIO_RMS_THRESH_DB,
    AUDIO_RUN_GAP_MULT,
    AUDIO_SPEED_RATIO_MAX,
    AUDIO_SPEED_RATIO_MIN,
    AUDIO_SPEED_STEPS,
    AUDIO_STRICT_HAMMING_THRESH,
    AUDIO_STRICT_MIN_OVERLAP_S,
    DEFAULT_REPORT_PATH,
    EXTS,
    FAISS_THRESHOLD,
    REPORTS_DIR,
    TIMELINE_BIN_S,
    TIMELINE_BRUTE_MAX,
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
    TIMELINE_PEAK_MARGIN,
    TIMELINE_PEAK_RATIO_MIN,
    TIMELINE_RUN_GAP_MULT,
    TIMELINE_SPEED_RATIO_MAX,
    TIMELINE_SPEED_RATIO_MIN,
    TIMELINE_SPEED_STEPS,
    TIMELINE_STRICT_HAMMING_THRESH,
    TIMELINE_STRICT_MIN_OVERLAP_S,
    TOP_K,
)
from dedupe.timeline_mode import run_timeline
from dedupe.visual_mode import VisualConfig, run_visual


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

    from funcs import get_list_of_files  # local import avoids circularity

    tasks = []
    for fid, folder in enumerate(directories):
        all_files = get_list_of_files(folder)
        print(f"[find_video_duplicates] Folder {fid}: {folder} -> {len(all_files)} files", flush=True)
        video_paths = [f for f in all_files
                       if Path(f).suffix.lower() in EXTS
                       and '_gsdata_' not in f
                       and not Path(f).name.startswith("._")]
        print(f"[find_video_duplicates]   -> {len(video_paths)} video files", flush=True)
        tasks += [(p, fid) for p in video_paths]

    if not tasks:
        print("No readable videos found.", flush=True)
        return pd.DataFrame()
    print(f"[totals] {len(tasks)} videos across {len(directories)} folder(s)", flush=True)

    focus_b = focus_set(focus_file_b_paths, "file_b", len(directories))
    focus_a = focus_set(focus_file_a_paths, "file_a", len(directories))
    run = ScanRun(
        tasks=tasks,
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
