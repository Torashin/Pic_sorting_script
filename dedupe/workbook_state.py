"""Sheet layout of the consolidated workbook, and the user edits carried between runs."""

from __future__ import annotations

import datetime
import glob
import os
import re
from dataclasses import dataclass

import pandas as pd
import PySimpleGUI as sg
from pandas import ExcelWriter

from dedupe.report_files import backup_reports, format_excel_sheet
from dedupe.settings import REPORTS_DIR
from dedupe.text import normalize_col_name, safe_text_cell
from dedupe.video_files import normalize_path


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


SHEETS_LEFT_OUT_WHEN_EMPTY = {"Rename_Queue", "Rename_Done", "Remux_Plan", "Remux_Short", "B_Group_Compare"}

DONE_STATUSES = {"done", "complete", "completed", "archived"}


def is_done(status: object) -> bool:
    """True for "Done", "archived!" and so on. Only the letters count."""
    return re.sub(r"[^a-z]", "", safe_text_cell(status).lower()) in DONE_STATUSES


def select_existing_columns(df: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    """Keep requested columns in order, silently skipping absent ones."""
    keep = [c for c in columns if c in df.columns]
    return df[keep].copy()


def _write_sheets(path: str, sheets: dict[str, pd.DataFrame]) -> None:
    with ExcelWriter(path, engine="openpyxl") as writer:
        for name, df in sheets.items():
            if df.empty and name in SHEETS_LEFT_OUT_WHEN_EMPTY:
                continue
            df.to_excel(writer, index=False, sheet_name=name)
            format_excel_sheet(df, writer.sheets[name])


def write_consolidated_workbook(output_path: str, sheets: dict[str, pd.DataFrame]) -> None:
    """Move the previous workbook to the backups folder and write the new one."""
    os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
    backup_label = ""
    while True:
        try:
            if backup_label is not None and os.path.exists(output_path):
                backup_reports([output_path], label=backup_label)
            backup_label = None
            _write_sheets(output_path, sheets)
            break
        except PermissionError:
            choice = sg.popup_yes_no(
                f"Can't write to file:\n{output_path}\n\nIt might be open in Excel.\n\nRetry?",
                title="Export Failed",
                keep_on_top=True,
            )
            if choice != "Yes":
                print(f"Export to {output_path} aborted by user.")
                break
            backup_label = "retry"
        except Exception as e:
            sg.popup_error(f"Unexpected error while exporting:\n{e}", title="Export Failed", keep_on_top=True)
            break


def consolidated_sheet_columns(mode_names: list[str], available_columns: list[str]) -> list[str]:
    matched_by_cols = [f"matched_by_{m}" for m in mode_names if f"matched_by_{m}" in available_columns]
    strength_cols = [f"strength_{m}" for m in mode_names if f"strength_{m}" in available_columns]
    cols = list(CONSOLIDATED_SHEET_BASE_COLUMNS)
    cols.extend(matched_by_cols)
    cols.extend(strength_cols)
    return [c for c in cols if c in available_columns]


def remux_segment_state_key(path: str, start_s: float, end_s: float) -> str:
    return f"{normalize_path(path)}|{float(start_s):.1f}|{float(end_s):.1f}"


@dataclass
class RemuxState:
    """The user's entries on the remux sheets, by exact segment and by tape."""
    by_segment: dict[str, dict[str, str]]
    by_path: dict[str, list[dict[str, object]]]

    def for_segment(self, path: str, start_s: float, end_s: float) -> dict[str, str]:
        """This segment's entries, or those of the old segment most like it."""
        exact = self.by_segment.get(remux_segment_state_key(path, start_s, end_s))
        return exact or self._closest(path, start_s, end_s) or dict.fromkeys(REMUX_USER_COLUMNS, "")

    def _closest(self, path: str, start_s: float, end_s: float) -> dict[str, str]:
        scored = []
        for order, old in enumerate(self.by_path.get(normalize_path(path), [])):
            old_start, old_end = old["start_s"], old["end_s"]
            shared = min(end_s, old_end) - max(start_s, old_start)
            if shared > 0.0:
                fraction = shared / (max(end_s, old_end) - min(start_s, old_start))
                scored.append((-fraction, abs(start_s - old_start) + abs(end_s - old_end), order, old["state"]))
        if not scored:
            return {}
        minus_fraction, edge_delta, _order, state = min(scored, key=lambda item: item[:3])
        return state if -minus_fraction >= 0.60 or edge_delta <= 30.0 else {}


def load_prior_workflow_and_remux_state(
    *,
    output_path: str | None,
    state_source_path: str | None,
) -> tuple[dict[str, dict[str, str]], RemuxState]:
    prior_queue_state: dict[str, dict[str, str]] = {}
    prior_remux_state: dict[str, dict[str, str]] = {}
    prior_remux_state_by_path: dict[str, list[dict[str, object]]] = {}
    def _merge_text_state(existing: dict[str, str] | None, incoming: dict[str, str] | None) -> dict[str, str]:
        out = dict(existing or {})
        for k, v in (incoming or {}).items():
            txt = safe_text_cell(v)
            if txt or (k not in out):
                out[k] = txt
        return out

    def _coerce_seconds_cell(value) -> float | None:
        try:
            if value is None or (pd.isna(value) if not isinstance(value, str) else False):
                return None
        except Exception:
            pass
        try:
            if isinstance(value, pd.Timedelta):
                return float(value.total_seconds())
        except Exception:
            pass
        try:
            if isinstance(value, datetime.timedelta):
                return float(value.total_seconds())
        except Exception:
            pass
        if isinstance(value, str):
            txt = value.strip()
            if not txt:
                return None
            try:
                td = pd.to_timedelta(txt)
                if not pd.isna(td):
                    return float(td.total_seconds())
            except Exception:
                pass
        num = pd.to_numeric(value, errors="coerce")
        if pd.isna(num):
            return None
        return float(num)

    def _read_prior_queue_state_from_workbook(path: str) -> tuple[dict[str, dict[str, str]], bool]:
        state_local: dict[str, dict[str, str]] = {}
        has_done_local = False
        for sheet_name in ["Rename_Queue", "Rename_Done"]:
            try:
                prior_queue = pd.read_excel(path, sheet_name=sheet_name)
            except Exception:
                continue
            if prior_queue.empty or ("file_path" not in prior_queue.columns):
                continue
            for _, prow in prior_queue.iterrows():
                p = prow.get("file_path")
                if not isinstance(p, str) or not p.strip():
                    continue
                workflow_status = safe_text_cell(prow.get("workflow_status", ""))
                if is_done(workflow_status):
                    has_done_local = True
                state_local[normalize_path(p)] = _merge_text_state(state_local.get(normalize_path(p)), {
                    "workflow_status": workflow_status,
                    "execution_status": safe_text_cell(prow.get("execution_status", "")),
                    "proposed_new_name": safe_text_cell(prow.get("proposed_new_name", "")),
                    "decision": safe_text_cell(prow.get("decision", "")),
                    "notes": safe_text_cell(prow.get("notes", "")),
                })
        return state_local, has_done_local

    def _read_prior_remux_state_from_workbook(path: str) -> tuple[dict[str, dict[str, str]], dict[str, list[dict[str, object]]]]:
        state_local: dict[str, dict[str, str]] = {}
        by_path_local: dict[str, list[dict[str, object]]] = {}
        for sheet_name in ["Remux_Plan", "Remux_Short"]:
            try:
                remux_df = pd.read_excel(path, sheet_name=sheet_name)
            except Exception:
                continue
            if remux_df.empty:
                continue
            cols_norm = {normalize_col_name(c): c for c in remux_df.columns}
            c_path = cols_norm.get("source_file_path") or cols_norm.get("file_path")
            c_start = cols_norm.get("segment_start_s")
            c_end = cols_norm.get("segment_end_s")
            if not c_path or not c_start or not c_end:
                continue
            for _, prow in remux_df.iterrows():
                p = prow.get(c_path)
                if not isinstance(p, str) or not p.strip():
                    continue
                s = _coerce_seconds_cell(prow.get(c_start))
                e = _coerce_seconds_cell(prow.get(c_end))
                if s is None or e is None:
                    continue
                row_state = {
                    "workflow_status": safe_text_cell(prow.get("workflow_status", "")),
                    "execution_status": safe_text_cell(prow.get("execution_status", "")),
                    "proposed_output_name": safe_text_cell(prow.get("proposed_output_name", "")),
                    "notes": safe_text_cell(prow.get("notes", "")),
                }
                key = remux_segment_state_key(p, float(s), float(e))
                state_local[key] = _merge_text_state(state_local.get(key), row_state)
                by_path_local.setdefault(normalize_path(p), []).append(
                    {"start_s": float(s), "end_s": float(e), "state": row_state}
                )
        return state_local, by_path_local

    state_paths: list[str] = []
    if output_path:
        state_paths.append(str(output_path))
    if state_source_path:
        src = str(state_source_path)
        if src and (src not in state_paths):
            state_paths.append(src)

    has_done_local = False
    for state_path in state_paths:
        if not os.path.exists(state_path):
            continue
        try:
            state_local, has_done_candidate = _read_prior_queue_state_from_workbook(state_path)
            remux_exact_local, remux_by_path_local = _read_prior_remux_state_from_workbook(state_path)
            if not has_done_candidate:
                try:
                    done_sheet = pd.read_excel(state_path, sheet_name="Rename_Done")
                    has_done_candidate = bool((not done_sheet.empty) and ("file_path" in done_sheet.columns))
                except Exception:
                    pass
            for k, v in state_local.items():
                prior_queue_state[k] = _merge_text_state(prior_queue_state.get(k), v)
            for k, v in remux_exact_local.items():
                prior_remux_state[k] = _merge_text_state(prior_remux_state.get(k), v)
            for k, items in remux_by_path_local.items():
                prior_remux_state_by_path.setdefault(k, []).extend(items)
            if has_done_candidate:
                has_done_local = True
                break
        except Exception:
            continue

    if (not prior_queue_state or not has_done_local) and output_path:
        archive_dir = os.path.join(REPORTS_DIR, "archive", "backups")
        if os.path.isdir(archive_dir):
            stem = os.path.splitext(os.path.basename(str(output_path)))[0]
            archive_candidates = sorted(
                glob.glob(os.path.join(archive_dir, f"{stem}*.xlsx")),
                key=lambda p: os.path.getmtime(p),
                reverse=True,
            )
            seen_paths = {os.path.normcase(os.path.normpath(p)) for p in state_paths}
            fallback_state: dict[str, dict[str, str]] = {}
            for candidate in archive_candidates:
                cand_norm = os.path.normcase(os.path.normpath(candidate))
                if cand_norm in seen_paths:
                    continue
                try:
                    state_local, has_done_candidate = _read_prior_queue_state_from_workbook(candidate)
                    remux_exact_local, remux_by_path_local = _read_prior_remux_state_from_workbook(candidate)
                except Exception:
                    continue
                if not state_local:
                    continue
                if not has_done_candidate:
                    try:
                        done_sheet = pd.read_excel(candidate, sheet_name="Rename_Done")
                        has_done_candidate = bool((not done_sheet.empty) and ("file_path" in done_sheet.columns))
                    except Exception:
                        pass
                if has_done_candidate:
                    for k, v in state_local.items():
                        prior_queue_state[k] = _merge_text_state(prior_queue_state.get(k), v)
                    for k, v in remux_exact_local.items():
                        prior_remux_state[k] = _merge_text_state(prior_remux_state.get(k), v)
                    for k, items in remux_by_path_local.items():
                        prior_remux_state_by_path.setdefault(k, []).extend(items)
                    print(f"[consolidate] restored workflow state from archive: {candidate}", flush=True)
                    has_done_local = True
                    break
                if not fallback_state:
                    fallback_state = state_local
            if (not prior_queue_state) and fallback_state:
                for k, v in fallback_state.items():
                    prior_queue_state[k] = _merge_text_state(prior_queue_state.get(k), v)

    if prior_queue_state:
        done = sum(is_done(state["workflow_status"]) for state in prior_queue_state.values())
        print(f"[consolidate] prior workflow states loaded: {len(prior_queue_state)} (done={done})", flush=True)
    return prior_queue_state, RemuxState(prior_remux_state, prior_remux_state_by_path)


def load_prior_edit_plan(
    *,
    output_path: str | None,
    state_source_path: str | None,
) -> pd.DataFrame:
    state_paths: list[str] = []
    if output_path:
        state_paths.append(str(output_path))
    if state_source_path:
        src = str(state_source_path)
        if src and (src not in state_paths):
            state_paths.append(src)

    for path in state_paths:
        if not os.path.exists(path):
            continue
        try:
            df = pd.read_excel(path, sheet_name="Edit_Plan")
        except Exception:
            continue
        if df is None:
            continue
        if df.empty:
            return pd.DataFrame(columns=EDIT_PLAN_SHEET_COLUMNS)
        for col in EDIT_PLAN_SHEET_COLUMNS:
            if col not in df.columns:
                df[col] = ""
        return select_existing_columns(df, EDIT_PLAN_SHEET_COLUMNS)
    return pd.DataFrame(columns=EDIT_PLAN_SHEET_COLUMNS)
