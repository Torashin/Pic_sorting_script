"""Build the per-file coverage sheets."""

from __future__ import annotations

import os
from typing import Callable

import pandas as pd

from dedupe.text import safe_text_cell, unique_in_order
from dedupe.video_files import normalize_path
from dedupe.workbook_state import A_COVERAGE_SHEET_COLUMNS, B_COVERAGE_SHEET_COLUMNS


def build_coverage_views(
    *,
    df_out: pd.DataFrame,
    folder_a: str | None,
    folder_b: str | None,
    listed_folder_a_files: list[str],
    listed_folder_b_files: list[str],
    timestamp_map: dict[str, dict],
    coverage_b_s_map: dict[str, float],
    coverage_b_raw_s_map: dict[str, float],
    duration_b_map: dict[str, float],
    coverage_b_sections_raw_map: dict[str, int],
    coverage_b_sections_est_map: dict[str, int],
    coverage_b_unmatched_desc_map: dict[str, str],
    coverage_b_uncertain_desc_map: dict[str, str],
    coverage_a_s_map: dict[str, float],
    coverage_a_raw_s_map: dict[str, float],
    duration_a_map: dict[str, float],
    coverage_a_unique_s_map: dict[str, float],
    coverage_a_unique_duration_map: dict[str, float],
    coverage_a_self_repeat_s_map: dict[str, float],
    coverage_a_sections_raw_map: dict[str, int],
    coverage_a_sections_est_map: dict[str, int],
    coverage_a_unique_sections_est_map: dict[str, int],
    coverage_a_unmatched_desc_map: dict[str, str],
    coverage_a_unique_uncertain_desc_map: dict[str, str],
    get_runtime_basis: Callable[[str], tuple[float, float]],
    coverage_phrase_fn: Callable[..., str],
) -> tuple[
    pd.DataFrame,
    pd.DataFrame,
    pd.DataFrame | None,
    pd.DataFrame | None,
    dict[str, list[str]],
    dict[str, list[str]],
    dict[str, bool],
    dict[str, bool],
    dict[str, bool],
    dict[str, bool],
    list[str],
    list[str],
    dict[str, float],
    dict[str, float],
    dict[str, float],
    dict[str, float],
]:
    df_work = df_out.copy()
    df_work["_file_a_norm"] = df_work["file_a"].map(lambda x: normalize_path(x) if isinstance(x, str) else "")
    df_work["_file_b_norm"] = df_work["file_b"].map(lambda x: normalize_path(x) if isinstance(x, str) else "")

    coverage_b_s_norm = {normalize_path(k): float(v) for k, v in coverage_b_s_map.items()}
    coverage_b_raw_s_norm = {normalize_path(k): float(v) for k, v in coverage_b_raw_s_map.items()}
    duration_b_norm = {normalize_path(k): float(v) for k, v in duration_b_map.items()}
    coverage_b_sections_raw_norm = {normalize_path(k): int(v) for k, v in coverage_b_sections_raw_map.items()}
    coverage_b_sections_est_norm = {normalize_path(k): int(v) for k, v in coverage_b_sections_est_map.items()}
    coverage_b_unmatched_desc_norm = {normalize_path(k): str(v) for k, v in coverage_b_unmatched_desc_map.items()}
    coverage_b_uncertain_desc_norm = {normalize_path(k): str(v) for k, v in coverage_b_uncertain_desc_map.items()}

    coverage_a_s_norm = {normalize_path(k): float(v) for k, v in coverage_a_s_map.items()}
    coverage_a_raw_s_norm = {normalize_path(k): float(v) for k, v in coverage_a_raw_s_map.items()}
    duration_a_norm = {normalize_path(k): float(v) for k, v in duration_a_map.items()}
    coverage_a_unique_s_norm = {normalize_path(k): float(v) for k, v in coverage_a_unique_s_map.items()}
    coverage_a_unique_duration_norm = {normalize_path(k): float(v) for k, v in coverage_a_unique_duration_map.items()}
    coverage_a_self_repeat_s_norm = {normalize_path(k): float(v) for k, v in coverage_a_self_repeat_s_map.items()}
    coverage_a_sections_raw_norm = {normalize_path(k): int(v) for k, v in coverage_a_sections_raw_map.items()}
    coverage_a_sections_est_norm = {normalize_path(k): int(v) for k, v in coverage_a_sections_est_map.items()}
    coverage_a_unique_sections_est_norm = {normalize_path(k): int(v) for k, v in coverage_a_unique_sections_est_map.items()}
    coverage_a_unmatched_desc_norm = {normalize_path(k): str(v) for k, v in coverage_a_unmatched_desc_map.items()}
    coverage_a_unique_uncertain_desc_norm = {normalize_path(k): str(v) for k, v in coverage_a_unique_uncertain_desc_map.items()}

    ts_start_norm = {k: str(v.get("start", "") or "") for k, v in timestamp_map.items()}
    ts_end_norm = {k: str(v.get("end", "") or "") for k, v in timestamp_map.items()}
    ts_span_norm = {k: int(v.get("span_months", 0) or 0) for k, v in timestamp_map.items()}
    ts_hits_norm = {k: int(v.get("hits", 0) or 0) for k, v in timestamp_map.items()}
    ts_out_order_norm = {k: bool(v.get("out_of_order", False)) for k, v in timestamp_map.items()}

    b_group = df_work.groupby("_file_b_norm", dropna=True)
    b_match_count = b_group["file_a"].nunique().to_dict()
    b_best_conf = b_group["confidence_score"].max().to_dict()
    b_avg_conf = b_group["confidence_score"].mean().to_dict()
    b_display = b_group["file_b"].first().to_dict()

    a_group = df_work.groupby("_file_a_norm", dropna=True)
    a_match_count = a_group["file_b"].nunique().to_dict()
    a_best_conf = a_group["confidence_score"].max().to_dict()
    a_avg_conf = a_group["confidence_score"].mean().to_dict()
    a_display = a_group["file_a"].first().to_dict()

    b_matches_norm: dict[str, list[str]] = {}
    a_matches_norm: dict[str, list[str]] = {}
    b_multimatch_norm: dict[str, bool] = {}
    b_internal_gap_norm: dict[str, bool] = {}
    a_multimatch_norm: dict[str, bool] = {}
    a_internal_gap_norm: dict[str, bool] = {}
    b_sorted_for_names = df_work.sort_values(
        by=["_file_b_norm", "file_b_part_order", "timeline_est_b_start_s", "confidence_score", "_file_a_norm"],
        ascending=[True, True, True, False, True],
    )
    a_sorted_for_names = df_work.sort_values(
        by=["_file_a_norm", "timeline_est_a_start_s", "confidence_score", "_file_b_norm"],
        ascending=[True, True, False, True],
    )
    for norm, grp in b_sorted_for_names.groupby("_file_b_norm", dropna=True):
        if isinstance(norm, str) and norm:
            file_as = [str(v) for v in grp["file_a"].tolist() if isinstance(v, str) and str(v)]
            b_matches_norm[norm] = [os.path.basename(p) for p in unique_in_order(file_as)]
            b_multimatch_norm[norm] = bool(grp["timeline_b_overlap_multimatch"].fillna(False).astype(bool).any())
            b_internal_gap_norm[norm] = bool(
                grp["timeline_b_has_internal_unmatched_gaps"].fillna(False).astype(bool).any()
            )
    for norm, grp in a_sorted_for_names.groupby("_file_a_norm", dropna=True):
        if isinstance(norm, str) and norm:
            file_bs = [str(v) for v in grp["file_b"].tolist() if isinstance(v, str) and str(v)]
            a_matches_norm[norm] = [os.path.basename(p) for p in unique_in_order(file_bs)]
            a_multimatch_norm[norm] = bool(grp["timeline_a_overlap_multimatch"].fillna(False).astype(bool).any())
            a_internal_gap_norm[norm] = bool(
                grp["timeline_a_has_internal_unmatched_gaps"].fillna(False).astype(bool).any()
            )

    all_b_files = list(listed_folder_b_files) if folder_b else sorted(str(v) for v in b_display.values() if isinstance(v, str))
    all_a_files = list(listed_folder_a_files) if folder_a else sorted(str(v) for v in a_display.values() if isinstance(v, str))

    b_coverage_rows = []
    for path in all_b_files:
        norm = normalize_path(path)
        _raw_runtime_s, playable_runtime_s = get_runtime_basis(path)
        dur_s = float(duration_b_norm.get(norm, playable_runtime_s))
        cov_est_s = float(coverage_b_s_norm.get(norm, 0.0))
        cov_raw_s = float(coverage_b_raw_s_norm.get(norm, 0.0))
        cov_est_pct = (100.0 * cov_est_s / dur_s) if dur_s > 0 else 0.0
        cov_raw_pct = (100.0 * cov_raw_s / dur_s) if dur_s > 0 else 0.0
        cov_sections_est = int(coverage_b_sections_est_norm.get(norm, 0))
        b_coverage_rows.append(
            {
                "file_b": path,
                "osd_month_year_start": safe_text_cell(ts_start_norm.get(norm, "")),
                "osd_month_year_end": safe_text_cell(ts_end_norm.get(norm, "")),
                "osd_span_months": int(ts_span_norm.get(norm, 0)),
                "osd_hits": int(ts_hits_norm.get(norm, 0)),
                "osd_out_of_order": bool(ts_out_order_norm.get(norm, False)),
                "matched_file_a_count": int(b_match_count.get(norm, 0)),
                "matched_file_a_names": " | ".join(b_matches_norm.get(norm, [])),
                "best_pair_confidence_score": float(b_best_conf.get(norm, 0.0)),
                "avg_pair_confidence_score": float(b_avg_conf.get(norm, 0.0)),
                "timeline_coverage_est_pct": round(max(0.0, min(100.0, cov_est_pct)), 1),
                "timeline_coverage_raw_pct": round(max(0.0, min(100.0, cov_raw_pct)), 1),
                "timeline_coverage_est_s": round(cov_est_s, 1),
                "timeline_coverage_raw_s": round(cov_raw_s, 1),
                "timeline_duration_est_s": round(dur_s, 1),
                "timeline_coverage_sections_est": int(cov_sections_est),
                "timeline_coverage_sections_raw": int(coverage_b_sections_raw_norm.get(norm, 0)),
                "coverage_summary": coverage_phrase_fn(
                    "file_b",
                    float(max(0.0, min(100.0, cov_est_pct))),
                    int(b_match_count.get(norm, 0)),
                    int(cov_sections_est),
                    str(coverage_b_unmatched_desc_norm.get(norm, "")),
                    str(coverage_b_uncertain_desc_norm.get(norm, "")),
                    covered_s=float(cov_est_s),
                    duration_s=float(dur_s),
                ),
            }
        )
    b_coverage_df = pd.DataFrame(b_coverage_rows, columns=B_COVERAGE_SHEET_COLUMNS).sort_values(
        by=["timeline_coverage_est_pct", "best_pair_confidence_score", "matched_file_a_count", "file_b"],
        ascending=[False, False, False, True],
    ).reset_index(drop=True)

    a_coverage_rows = []
    for path in all_a_files:
        norm = normalize_path(path)
        _raw_runtime_s, playable_runtime_s = get_runtime_basis(path)
        dur_s = float(duration_a_norm.get(norm, playable_runtime_s))
        cov_est_s = float(coverage_a_s_norm.get(norm, 0.0))
        cov_raw_s = float(coverage_a_raw_s_norm.get(norm, 0.0))
        unique_cov_est_s = float(coverage_a_unique_s_norm.get(norm, 0.0))
        unique_dur_s = float(coverage_a_unique_duration_norm.get(norm, max(0.0, playable_runtime_s)))
        repeat_s = float(coverage_a_self_repeat_s_norm.get(norm, 0.0))
        cov_est_pct = (100.0 * cov_est_s / dur_s) if dur_s > 0 else 0.0
        cov_raw_pct = (100.0 * cov_raw_s / dur_s) if dur_s > 0 else 0.0
        unique_cov_est_pct = (100.0 * unique_cov_est_s / unique_dur_s) if unique_dur_s > 0 else 0.0
        repeat_pct = (100.0 * repeat_s / dur_s) if dur_s > 0 else 0.0
        cov_sections_est = int(coverage_a_sections_est_norm.get(norm, 0))
        a_coverage_rows.append(
            {
                "file_a": path,
                "osd_month_year_start": safe_text_cell(ts_start_norm.get(norm, "")),
                "osd_month_year_end": safe_text_cell(ts_end_norm.get(norm, "")),
                "osd_span_months": int(ts_span_norm.get(norm, 0)),
                "osd_hits": int(ts_hits_norm.get(norm, 0)),
                "osd_out_of_order": bool(ts_out_order_norm.get(norm, False)),
                "matched_file_b_count": int(a_match_count.get(norm, 0)),
                "matched_file_b_names": " | ".join(a_matches_norm.get(norm, [])),
                "best_pair_confidence_score": float(a_best_conf.get(norm, 0.0)),
                "avg_pair_confidence_score": float(a_avg_conf.get(norm, 0.0)),
                "timeline_a_unique_covered_est_pct": round(max(0.0, min(100.0, unique_cov_est_pct)), 1),
                "timeline_a_unique_covered_est_s": round(unique_cov_est_s, 1),
                "timeline_a_unique_duration_est_s": round(unique_dur_s, 1),
                "timeline_a_self_repeat_redundant_pct": round(max(0.0, min(100.0, repeat_pct)), 1),
                "timeline_a_self_repeat_redundant_s": round(repeat_s, 1),
                "timeline_a_unique_coverage_sections_est": int(coverage_a_unique_sections_est_norm.get(norm, 0)),
                "timeline_coverage_est_pct": round(max(0.0, min(100.0, cov_est_pct)), 1),
                "timeline_coverage_raw_pct": round(max(0.0, min(100.0, cov_raw_pct)), 1),
                "timeline_coverage_est_s": round(cov_est_s, 1),
                "timeline_coverage_raw_s": round(cov_raw_s, 1),
                "timeline_duration_est_s": round(dur_s, 1),
                "timeline_coverage_sections_est": int(cov_sections_est),
                "timeline_coverage_sections_raw": int(coverage_a_sections_raw_norm.get(norm, 0)),
                "coverage_summary": coverage_phrase_fn(
                    "file_a unique content",
                    float(max(0.0, min(100.0, unique_cov_est_pct))),
                    int(a_match_count.get(norm, 0)),
                    int(coverage_a_unique_sections_est_norm.get(norm, 0)),
                    str(coverage_a_unmatched_desc_norm.get(norm, "")),
                    str(coverage_a_unique_uncertain_desc_norm.get(norm, "")),
                    covered_s=float(unique_cov_est_s),
                    duration_s=float(unique_dur_s),
                ),
            }
        )
    a_coverage_df = pd.DataFrame(a_coverage_rows, columns=A_COVERAGE_SHEET_COLUMNS).sort_values(
        by=["timeline_a_unique_covered_est_pct", "best_pair_confidence_score", "matched_file_b_count", "file_a"],
        ascending=[False, False, False, True],
    ).reset_index(drop=True)

    unmatched_a_df = None
    if folder_a:
        unmatched_a_df = (
            a_coverage_df[a_coverage_df["matched_file_b_count"] <= 0][["file_a"]]
            .rename(columns={"file_a": "unmatched_in_folder_a"})
            .reset_index(drop=True)
        )

    unmatched_b_df = None
    if folder_b:
        unmatched_b_df = (
            b_coverage_df[b_coverage_df["matched_file_a_count"] <= 0][["file_b"]]
            .rename(columns={"file_b": "unmatched_in_folder_b"})
            .reset_index(drop=True)
        )

    return (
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
    )
