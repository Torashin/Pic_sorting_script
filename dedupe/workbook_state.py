"""Sheet layout of the consolidated workbook."""

from __future__ import annotations

import re

import pandas as pd

from dedupe.report_files import replace_workbook, write_sheets
from dedupe.text import safe_text_cell


CONSOLIDATED_SHEET_BASE_COLUMNS = [
    "file_a",
    "file_a_osd_month_year_start",
    "file_a_osd_month_year_end",
    "file_a_osd_span_months",
    "file_a_osd_out_of_order",
    "file_a_osd_hits",
    "file_b",
    "file_b_osd_month_year_start",
    "file_b_osd_month_year_end",
    "file_b_osd_span_months",
    "file_b_osd_out_of_order",
    "file_b_osd_hits",
    "file_b_part_order",
    "file_a_candidate_count",
    "group_candidate_count",
    "confidence_score",
    "evidence_score",
    "consensus_score",
    "confidence_tier",
    "matched_by_count",
    "modes",
    "rename_ready",
    "timeline_est_overlap_s",
    "timeline_tuned_offset_s",
    "timeline_est_a_start_s",
    "timeline_est_a_end_s",
    "timeline_est_b_start_s",
    "timeline_est_b_end_s",
    "timeline_a_overlap_multimatch",
    "timeline_b_overlap_multimatch",
    "timeline_a_has_unmatched_parts",
    "timeline_b_has_unmatched_parts",
    "timeline_a_has_internal_unmatched_gaps",
    "timeline_b_has_internal_unmatched_gaps",
    "anchor_full_full_conflict",
    "timeline_gap_verify_status",
    "timeline_gap_verify_notes",
    "match_summary",
    "file_b_group_summary",
    "file_a_group_summary",
    "timeline_a_overlap_clash_count",
    "timeline_a_overlap_clash_s",
    "timeline_a_overlap_clash_pct",
    "timeline_b_overlap_clash_count",
    "timeline_b_overlap_clash_s",
    "timeline_b_overlap_clash_pct",
    "timeline_a_coverage_est_pct",
    "timeline_a_unique_covered_est_pct",
    "timeline_a_coverage_raw_pct",
    "timeline_a_coverage_est_s",
    "timeline_a_unique_covered_est_s",
    "timeline_a_coverage_raw_s",
    "timeline_a_duration_est_s",
    "timeline_a_unique_duration_est_s",
    "timeline_a_self_repeat_redundant_pct",
    "timeline_a_self_repeat_redundant_s",
    "timeline_a_coverage_sections_est",
    "timeline_a_unique_coverage_sections_est",
    "timeline_a_coverage_sections_raw",
    "timeline_b_coverage_est_pct",
    "timeline_b_coverage_raw_pct",
    "timeline_b_coverage_est_s",
    "timeline_b_coverage_raw_s",
    "timeline_b_duration_est_s",
    "timeline_b_coverage_sections_est",
    "timeline_b_coverage_sections_raw",
    "review_priority",
    "needs_review",
    "review_flags",
]


B_COVERAGE_SHEET_COLUMNS = [
    "file_b",
    "osd_month_year_start",
    "osd_month_year_end",
    "osd_span_months",
    "osd_hits",
    "osd_out_of_order",
    "matched_file_a_count",
    "matched_file_a_names",
    "best_pair_confidence_score",
    "avg_pair_confidence_score",
    "timeline_coverage_est_pct",
    "timeline_coverage_raw_pct",
    "timeline_coverage_est_s",
    "timeline_coverage_raw_s",
    "timeline_duration_est_s",
    "timeline_coverage_sections_est",
    "timeline_coverage_sections_raw",
    "coverage_summary",
]


A_COVERAGE_SHEET_COLUMNS = [
    "file_a",
    "osd_month_year_start",
    "osd_month_year_end",
    "osd_span_months",
    "osd_hits",
    "osd_out_of_order",
    "matched_file_b_count",
    "matched_file_b_names",
    "best_pair_confidence_score",
    "avg_pair_confidence_score",
    "timeline_a_unique_covered_est_pct",
    "timeline_a_unique_covered_est_s",
    "timeline_a_unique_duration_est_s",
    "timeline_a_self_repeat_redundant_pct",
    "timeline_a_self_repeat_redundant_s",
    "timeline_a_unique_coverage_sections_est",
    "timeline_coverage_est_pct",
    "timeline_coverage_raw_pct",
    "timeline_coverage_est_s",
    "timeline_coverage_raw_s",
    "timeline_duration_est_s",
    "timeline_coverage_sections_est",
    "timeline_coverage_sections_raw",
    "coverage_summary",
]


B_GROUP_COMPARE_SHEET_COLUMNS = [
    "group_id",
    "file_b_1",
    "file_b_2",
    "timeline_relation",
    "timeline_match_ok",
    "timeline_overlap_b1_pct",
    "timeline_overlap_b2_pct",
    "timeline_overlap_b1_s",
    "timeline_overlap_b2_s",
    "timeline_segment_count",
    "timeline_segments_b1",
    "timeline_segments_b2",
    "anchor_relation",
    "anchor_start_fraction",
    "anchor_end_fraction",
    "summary",
]


RENAME_USER_COLUMNS = ("workflow_status", "execution_status", "notes", "proposed_new_name")

RENAME_WORKFLOW_SHEET_COLUMNS = [
    "workflow_status",
    "execution_status",
    "notes",
    "proposed_new_name",
    "triage_tier",
    "file_side",
    "file_name",
    "osd_month_year_start",
    "osd_month_year_end",
    "matched_file_names",
    "coverage_summary",
    "same_group_file_b_summary",
    "timeline_coverage_est_pct",
    "video_runtime_s",
    "runtime_ex_dead_and_duplicate_s",
    "file_path",
    "group_file_count",
    "group_file_a_count",
    "group_file_b_count",
    "timeline_a_unique_covered_est_pct",
    "group_min_a_unique_covered_est_pct",
    "group_min_b_coverage_est_pct",
    "group_best_confidence_score",
    "group_any_overlap_multimatch",
    "group_any_internal_unmatched_gaps",
    "group_any_middle_unmatched_gap",
    "osd_span_months",
    "osd_hits",
    "timeline_a_self_repeat_redundant_pct",
    "timeline_coverage_sections_est",
    "overlap_multimatch",
    "has_internal_unmatched_gaps",
    "has_middle_unmatched_gap",
    "avg_pair_confidence_score",
]


REMUX_USER_COLUMNS = ("workflow_status", "execution_status", "proposed_output_name", "notes")

REMUX_PLAN_SHEET_COLUMNS = [
    "workflow_status",
    "execution_status",
    "notes",
    "proposed_output_name",
    "unique_segment_status",
    "file_a_name",
    "segment_index",
    "matched_file_b_names",
    "borderline_maybe_file_b_name",
    "borderline_maybe_b_start_s",
    "borderline_maybe_b_end_s",
    "borderline_maybe_summary",
    "unique_segment_duration_s",
    "unique_segment_summary",
    "file_a_unique_summary",
    "unique_segment_osd_month_year_start",
    "unique_segment_osd_month_year_end",
    "file_a_osd_month_year_start",
    "file_a_osd_month_year_end",
    "source_file_path",
    "segment_start_s",
    "segment_end_s",
    "video_runtime_s",
    "runtime_ex_dead_and_duplicate_s",
    "group_id",
]


EDIT_PLAN_SHEET_COLUMNS = [
    "workflow_status",
    "execution_status",
    "notes",
    "output_name",
    "edit_group",
    "part_index",
    "source_file_name",
    "source_file_path",
    "segment_start_s",
    "start_keyframe_mode",
    "segment_end_s",
    "end_keyframe_mode",
    "segment_duration_s",
    "source_video_runtime_s",
    "source_osd_month_year_start",
    "source_osd_month_year_end",
    "codec_summary",
]


CARRIED_OVER_SHEET_COLUMNS = [
    "from_sheet",
    "workflow_status",
    "execution_status",
    "notes",
    "proposed_name",
    "file_path",
    "segment_start_s",
    "segment_end_s",
]


SHEETS_LEFT_OUT_WHEN_EMPTY = {"Rename_Queue", "Rename_Done", "Remux_Plan", "Remux_Short", "B_Group_Compare", "Carried_Over"}

DONE_STATUSES = {"done", "complete", "completed", "archived"}


def is_done(status: object) -> bool:
    """True for "Done", "archived!" and so on. Only the letters count."""
    return re.sub(r"[^a-z]", "", safe_text_cell(status).lower()) in DONE_STATUSES


def select_existing_columns(df: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    """Keep requested columns in order, silently skipping absent ones."""
    keep = [c for c in columns if c in df.columns]
    return df[keep].copy()


def write_consolidated_workbook(
    output_path: str, sheets: dict[str, pd.DataFrame], read_state: tuple[int, int] | None
) -> None:
    sheets = {name: df for name, df in sheets.items() if not (df.empty and name in SHEETS_LEFT_OUT_WHEN_EMPTY)}
    replace_workbook(output_path, lambda path: write_sheets(path, sheets), read_state=read_state)


def consolidated_sheet_columns(mode_names: list[str], available_columns: list[str]) -> list[str]:
    matched_by_cols = [f"matched_by_{m}" for m in mode_names if f"matched_by_{m}" in available_columns]
    strength_cols = [f"strength_{m}" for m in mode_names if f"strength_{m}" in available_columns]
    cols = list(CONSOLIDATED_SHEET_BASE_COLUMNS)
    cols.extend(matched_by_cols)
    cols.extend(strength_cols)
    return [c for c in cols if c in available_columns]
