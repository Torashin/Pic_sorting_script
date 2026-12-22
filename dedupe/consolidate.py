"""Rebuild the review workbook from the scan reports."""

from __future__ import annotations

import os

import pandas as pd

from dedupe.coverage import measure_side
from dedupe.coverage_views import coverage_sheet, probe_runtimes, summarise_tapes, unmatched_sheet
from dedupe.match_groups import build_groups, compare_b_tapes
from dedupe.match_table import add_confidence, add_dates, add_timeline_placement, read_match_reports
from dedupe.pair_review import add_clash_columns, add_coverage_columns, add_review_columns, sort_pairs
from dedupe.playable import TapeHashes, UnreadableTapes, load_playable_basis
from dedupe.prior_edits import load_prior_edits, place_formulas
from dedupe.remux_plan import build_remux_sheets
from dedupe.rename_queue import build_rename_queue
from dedupe.report_files import file_state
from dedupe.settings import TIMELINE_ENABLE_SPEED_SWEEP
from dedupe.text import safe_text_cell, unique_in_order
from dedupe.timestamp_report import load_tape_dates
from dedupe.tuning import timeline_match_params
from dedupe.unique_footage import add_unique_footage
from dedupe.video_files import list_videos_in_folder, normalize_path
from dedupe.workbook_state import (
    B_GROUP_COMPARE_SHEET_COLUMNS,
    RENAME_WORKFLOW_SHEET_COLUMNS,
    consolidated_sheet_columns,
    is_done,
    select_existing_columns,
    write_consolidated_workbook,
)


def consolidate_dedupe_reports(
    report_paths: list[str],
    *,
    folder_a: str,
    folder_b: str,
    output_path: str,
    timestamp_report_path: str | None = None,
    timeline_enable_speed_sweep: bool = TIMELINE_ENABLE_SPEED_SWEEP,
) -> pd.DataFrame:
    """
    Merge the scan reports of two folders into one review workbook. Returns the pair table.

    The user's entries in the previous workbook are carried over. timestamp_report_path
    adds each tape's on-screen dates, and timeline_enable_speed_sweep applies to the
    comparison of folder B tapes with each other. The workbook has these sheets:
    - Rename_Queue, Rename_Done: every tape, grouped by match. The user edits these.
    - Remux_Plan, Remux_Short: stretches that only folder A has.
    - Edit_Plan: the user's own list of clips to join.
    - Carried_Over: the user's entries for tapes and segments that are no longer listed.
    - B_Group_Compare: overlap between folder B tapes that match the same A tapes.
    - Consolidated: one row per matched pair.
    - A_Coverage, B_Coverage, Unmatched_A, Unmatched_B: one row per tape.
    """
    pairs, metrics = read_match_reports(report_paths, folder_a, folder_b)
    if pairs.empty:
        print("[consolidate] No rows to export.")
        return pairs
    a_files, b_files = list_videos_in_folder(folder_a), list_videos_in_folder(folder_b)
    # A report may spell a path with different letter case. The cache knows the folder's spelling.
    spelling = {normalize_path(path): path for path in a_files + b_files}
    for column in ("file_a", "file_b"):
        pairs[column] = [spelling.get(normalize_path(path), path) for path in pairs[column]]

    dates = load_tape_dates(timestamp_report_path)
    add_confidence(pairs, metrics)
    add_dates(pairs, dates)
    add_timeline_placement(pairs, metrics)

    unreadable = UnreadableTapes()
    _warn_about_missing_files(pairs, unreadable)
    runtimes = probe_runtimes(a_files + b_files, unreadable)
    basis = load_playable_basis(pairs["file_a"].tolist() + pairs["file_b"].tolist() + a_files + b_files, unreadable)
    hashes = TapeHashes()
    b_tapes = measure_side(pairs, "b", basis, runtimes)
    a_tapes = measure_side(pairs, "a", basis, runtimes)
    add_unique_footage(pairs, a_tapes, b_tapes, hashes, unreadable)

    for side, tapes in (("a", a_tapes), ("b", b_tapes)):
        add_coverage_columns(pairs, side, tapes)
        add_clash_columns(pairs, side)
    pairs = sort_pairs(pairs)

    a_summaries = summarise_tapes(a_files, "a", pairs, a_tapes, basis, dates, runtimes)
    b_summaries = summarise_tapes(b_files, "b", pairs, b_tapes, basis, dates, runtimes)
    groups = build_groups(a_summaries, b_summaries, pairs)
    b_comparisons = compare_b_tapes(groups, hashes, unreadable, timeline_match_params(timeline_enable_speed_sweep))
    hashes.store.save_if_dirty()

    read_state = file_state(output_path)
    prior = load_prior_edits(output_path)
    remux_plan, remux_short = build_remux_sheets(groups, pairs, prior, unreadable)
    # Every step above can find a tape that cannot be read, so the advice comes last.
    queue = build_rename_queue(groups, prior, unreadable)
    add_review_columns(pairs, a_tapes, b_tapes, unreadable)
    a_coverage, b_coverage = coverage_sheet(a_summaries, "a"), coverage_sheet(b_summaries, "b")

    done = queue["workflow_status"].map(is_done).astype(bool)
    sheets = {
        "Rename_Queue": _workflow_sheet(queue[~done]),
        "Rename_Done": _workflow_sheet(queue[done]),
        "Remux_Plan": remux_plan,
        "Remux_Short": remux_short,
        "Edit_Plan": prior.edit_plan,
        "Carried_Over": prior.unused_sheet(),
        "B_Group_Compare": pd.DataFrame(b_comparisons, columns=B_GROUP_COMPARE_SHEET_COLUMNS),
        "Consolidated": select_existing_columns(pairs, consolidated_sheet_columns(list(metrics), list(pairs.columns))),
        "A_Coverage": a_coverage,
        "B_Coverage": b_coverage,
        "Unmatched_A": unmatched_sheet(a_coverage, "a"),
        "Unmatched_B": unmatched_sheet(b_coverage, "b"),
    }
    _check_sheets(sheets)
    finished = {
        name: _blank_missing_text(place_formulas(df, rows_moved=name != "Edit_Plan")) for name, df in sheets.items()
    }
    write_consolidated_workbook(output_path, finished, read_state)
    print(f"[consolidate] Wrote {len(pairs)} row(s) to {output_path}")
    return pairs


def _warn_about_missing_files(pairs: pd.DataFrame, unreadable: UnreadableTapes) -> None:
    listed = unique_in_order(pairs["file_a"].tolist() + pairs["file_b"].tolist())
    missing = [path for path in listed if not os.path.exists(path)]
    for path in missing:
        unreadable.add_missing(path)
    if missing:
        print(
            f"[consolidate] WARNING: {len(missing)} of the {len(listed)} files in the scan reports no longer exist, "
            f"for example {missing[0]}. They may have been renamed or moved, and then they show up as unmatched. "
            "Run the scans again to correct this.",
            flush=True,
        )


def _workflow_sheet(queue: pd.DataFrame) -> pd.DataFrame:
    """Put a blank row between groups and keep the sheet's own columns."""
    rows: list[dict[str, object]] = []
    previous = None
    for row in queue.to_dict("records"):
        if previous not in (None, row["group_id"]):
            rows.append(dict.fromkeys(queue.columns, ""))
        rows.append(row)
        previous = row["group_id"]
    return select_existing_columns(pd.DataFrame(rows, columns=queue.columns), RENAME_WORKFLOW_SHEET_COLUMNS)


def _check_sheets(sheets: dict[str, pd.DataFrame]) -> None:
    """Stop before writing numbers that cannot be right."""
    issues = []

    def check(name: str, df: pd.DataFrame, bad: pd.Series, problem: str, columns: list[str]) -> None:
        if bad.any():
            shown = [c for c in ("file_a", "file_b", "file_name", *columns) if c in df.columns]
            issues.append(f"{name}: {problem}: {df.loc[bad, shown].head(3).to_dict('records')}")

    for name, df in sheets.items():
        for prefix in ("timeline_b_coverage", "timeline_coverage"):
            for unit, sign in (("pct", 1), ("sections", -1)):
                est, raw = (
                    f"{prefix}_{kind}_pct" if unit == "pct" else f"{prefix}_sections_{kind}" for kind in ("est", "raw")
                )
                if est in df.columns and raw in df.columns:
                    # Bridging gaps can only raise the percentage and lower the section count.
                    difference = pd.to_numeric(df[est], errors="coerce") - pd.to_numeric(df[raw], errors="coerce")
                    check(name, df, sign * difference < -1e-9, f"{est} contradicts {raw}", [est, raw])
        for column in df.columns:
            if column.endswith("_s"):
                values = pd.to_numeric(df[column], errors="coerce")
                check(name, df, values.abs() > 1_000_000.0, f"absurd seconds in {column}", [column])
    if issues:
        raise RuntimeError("Report invariant check failed:\n" + "\n".join(issues))


def _blank_missing_text(df: pd.DataFrame) -> pd.DataFrame:
    """Write missing values in text columns as empty cells instead of "nan"."""
    out = df.copy()
    for column in out.columns:
        if pd.api.types.is_object_dtype(out[column]) or pd.api.types.is_string_dtype(out[column]):
            out[column] = out[column].map(safe_text_cell)
    return out
