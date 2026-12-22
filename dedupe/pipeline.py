"""Run the chosen scans, then rebuild the consolidated workbook."""

from __future__ import annotations

import os

from dedupe.consolidate import consolidate_dedupe_reports
from dedupe.report_files import backup_reports, open_excel_file, resolve_report_path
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

MATCH_MODES = ("anchors", "legacy", "audio", "timeline")


def _report_path(name: str) -> str:
    return os.path.join(REPORTS_DIR, f"dedupe_{name}.xlsx")


def _find_truth_report(
    directories: list[str], included_modes: list[str], backups: dict[str, str]
) -> str:
    """The previous consolidated report, or one built from the scan reports. Tuning measures itself against it."""
    consolidated = _report_path("consolidated")
    if consolidated in backups or os.path.exists(consolidated):
        return backups.get(consolidated, consolidated)
    reports = [backups.get(path, path) for path in map(_report_path, included_modes)]
    reports = [path for path in reports if os.path.exists(path)]
    if not reports:
        return ""
    seed_report = _report_path("truth_seed")
    consolidate_dedupe_reports(reports, folder_a=directories[0], folder_b=directories[1], output_path=seed_report)
    return seed_report


def _tune_timeline(directories: list[str], truth_report: str, expected_parts_per_b: int) -> dict:
    if not truth_report or not os.path.exists(truth_report):
        print("[tune] no truth report available; running with defaults for untuned mode(s).", flush=True)
        return {}
    return auto_tune_timeline_from_reports(
        directories=directories,
        truth_report_path=truth_report,
        tuning_report_path=_report_path("tuning"),
        expected_parts_per_b=expected_parts_per_b,
    )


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
    Tune the timeline matcher if asked, run the chosen scans, and rebuild the consolidated workbook.

    The run_* options choose what to scan. The consolidate_include_* options choose which
    reports go into the workbook; a report that was not rescanned is reused.
    """
    if len(directories) < 2:
        raise ValueError("run_dedupe_pipeline expects at least two directories (folder A and folder B).")
    scans = dict(zip(MATCH_MODES, (run_anchors_scan, run_legacy_scan, run_audio_scan, run_timeline_scan)))
    included = dict(zip(MATCH_MODES, (
        consolidate_include_anchors, consolidate_include_legacy, consolidate_include_audio, consolidate_include_timeline
    )))
    included_modes = [mode for mode in MATCH_MODES if included[mode]]
    consolidated_report, timestamp_report = _report_path("consolidated"), _report_path("timestamps")

    rewritten = [consolidated_report, _report_path("tuning")] + [_report_path(m) for m in MATCH_MODES if scans[m]]
    if run_timestamp_scan:
        rewritten.append(timestamp_report)
    backups = backup_reports(rewritten, label=backup_label)

    truth_report = _find_truth_report(directories, included_modes, backups)
    tuned = {}
    if auto_tune_timeline:
        tuned = _tune_timeline(directories, truth_report, expected_parts_per_b)
    else:
        print("[tune] auto-tuning disabled; using defaults.", flush=True)

    for mode in MATCH_MODES:
        if scans[mode]:
            options = {"timeline_enable_speed_sweep": timeline_enable_speed_sweep, **tuned} if mode == "timeline" else {}
            find_video_duplicates(
                directories=directories,
                refine_mode=mode,
                report_path=_report_path(mode),
                open_report=False,
                export_report=True,
                **options,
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

    reports = [_report_path(mode) for mode in included_modes]
    if not any(resolve_report_path(path)[0] for path in reports):
        raise FileNotFoundError(
            "No reports selected/found for consolidation. "
            "Set consolidate_include_* flags or generate matching reports first."
        )
    use_dates = consolidate_include_timestamps and os.path.exists(timestamp_report)
    consolidate_dedupe_reports(
        reports,
        folder_a=directories[0],
        folder_b=directories[1],
        output_path=consolidated_report,
        state_source_path=backups.get(consolidated_report),
        timestamp_report_path=timestamp_report if use_dates else None,
    )
    if open_consolidated_report:
        open_excel_file(consolidated_report)
    print(f"[pipeline] completed. consolidated report: {consolidated_report}", flush=True)

    return {
        "audio_report": _report_path("audio"),
        "timeline_report": _report_path("timeline"),
        "timestamp_report": timestamp_report,
        "consolidated_report": consolidated_report,
        "tuning_report": _report_path("tuning"),
        "truth_report": truth_report,
        "tuned": {"timeline": tuned},
    }
