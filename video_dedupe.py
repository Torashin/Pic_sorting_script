"""Find duplicate and unique footage across two folders of home videos."""

from __future__ import annotations

import os
import sys


from dedupe.consolidate import consolidate_dedupe_reports
from dedupe.find import find_video_duplicates, list_videos_missing_duplicates  # noqa: F401
from dedupe.report_files import (
    backup_reports,
    open_excel_file,
    resolve_report_path,
)
from dedupe.settings import (
    REPORTS_DIR,
    TIMELINE_ENABLE_SPEED_SWEEP,
    TIMESTAMP_SCAN_FRAME_H,
    TIMESTAMP_SCAN_FRAME_W,
    TIMESTAMP_SCAN_STEP_S,
    TIMESTAMP_SCAN_WORKERS,
)
from dedupe.timestamp_scan import scan_video_timestamps
from dedupe.tuning import auto_tune_timeline_from_reports
from run_settings import load_run_settings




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
    if auto_tune_timeline and truth_report and os.path.exists(truth_report):
        tuned["timeline"] = auto_tune_timeline_from_reports(
            directories=directories,
            truth_report_path=truth_report,
            tuning_report_path=tuning_report,
            expected_parts_per_b=expected_parts_per_b,
        )
    elif auto_tune_timeline:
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
