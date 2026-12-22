"""One row per matched pair, merged from every scan report, with scores and timeline placement."""

from __future__ import annotations

import os

import numpy as np
import pandas as pd

from dedupe.report_files import infer_mode_from_path, resolve_report_path
from dedupe.settings import (
    ANCHOR_MAX_MAD_S,
    AUDIO_MIN_OVERLAP_S,
    AUDIO_MIN_VOTES,
    TIMELINE_MIN_OVERLAP_S,
    TIMELINE_MIN_VOTES,
)
from dedupe.text import normalize_col_name
from dedupe.timestamp_report import NO_DATES, TapeDates
from dedupe.video_files import normalize_path

# {mode: {plain metric name: column in the match table}}
Metrics = dict[str, dict[str, str]]


def _check_folder_order(path: str, file_a: str, file_b: str, folder_a: str, folder_b: str) -> None:
    """The report's times belong to its own A and B columns, so the names cannot just be swapped."""
    def inside(file: str, folder: str) -> bool:
        return normalize_path(file).startswith(os.path.join(normalize_path(folder), ""))

    if inside(file_a, folder_b) and inside(file_b, folder_a) and not inside(file_a, folder_a):
        raise ValueError(
            f"{path} was made with the two folders the other way round. "
            "Give the folders in the same order as for the scan, or run the scan again."
        )


def _merge_report(rows: dict[tuple[str, str], dict], mode: str, path: str, folder_a: str, folder_b: str) -> None:
    """Add one report's pairs to rows. Its metrics get the mode as a column prefix."""
    df = pd.read_excel(path)
    if df.empty:
        print(f"[consolidate] Empty report: {path}")
        return
    names = {normalize_col_name(c): c for c in df.columns}
    col_a = names.get("file_a") or names.get("file_a_path") or names.get("file_a_full")
    col_b = names.get("file_b") or names.get("file_b_path") or names.get("file_b_full")
    if not col_a or not col_b:
        raise ValueError(f"Report {path} missing file_a/file_b columns.")

    metric_cols = [c for c in df.columns if c not in (col_a, col_b)]
    for _, row in df.iterrows():
        file_a, file_b = row[col_a], row[col_b]
        if not isinstance(file_a, str) or not isinstance(file_b, str):
            continue
        _check_folder_order(path, file_a, file_b, folder_a, folder_b)
        key = (normalize_path(file_a), normalize_path(file_b))
        merged = rows.setdefault(key, {"file_a": file_a, "file_b": file_b})
        merged[f"matched_by_{mode}"] = True
        for col in metric_cols:
            if not pd.isna(row[col]):
                merged.setdefault(f"{mode}__{col}", row[col])


def read_match_reports(report_paths: list[str], folder_a: str, folder_b: str) -> tuple[pd.DataFrame, Metrics]:
    """Merge the scan reports into one row per (file_a, file_b)."""
    modes: list[str] = []
    rows: dict[tuple[str, str], dict] = {}
    for requested in report_paths:
        found, from_archive = resolve_report_path(requested)
        if not found:
            print(f"[consolidate] Skipping missing report: {requested}")
            continue
        if from_archive:
            print(f"[consolidate] Using archived fallback for {requested}: {found}", flush=True)
        # An archived copy has a time stamp in its name, so the mode comes from the requested name.
        mode = infer_mode_from_path(requested)
        modes.append(mode)
        _merge_report(rows, mode, found, folder_a, folder_b)
    if not modes:
        raise FileNotFoundError("None of the requested dedupe reports were found.")

    df = pd.DataFrame(list(rows.values()))
    if df.empty:
        return df, {}
    for mode in modes:
        col = f"matched_by_{mode}"
        df[col] = df[col].eq(True) if col in df.columns else False
    df["modes"] = [
        ", ".join(mode for mode, matched in zip(modes, row) if matched)
        for row in df[[f"matched_by_{m}" for m in modes]].to_numpy()
    ]
    metrics = {
        mode: {_metric_key(c[len(mode) + 2:]): c for c in df.columns if c.startswith(f"{mode}__")}
        for mode in modes
    }
    return df, metrics


def _metric_key(name: str) -> str:
    return "".join(ch if ch.isalnum() else "_" for ch in name.lower())


def _numbers(s: pd.Series) -> pd.Series:
    """Numbers from a report column. Excel durations come back as timedeltas; give their seconds."""
    if pd.api.types.is_timedelta64_dtype(s):
        return s.dt.total_seconds().astype(float)
    if pd.api.types.is_object_dtype(s):
        sample = s.dropna().head(5).tolist()
        if sample and all(hasattr(v, "total_seconds") for v in sample):
            seconds = [float(v.total_seconds()) if hasattr(v, "total_seconds") else np.nan for v in s]
            return pd.Series(seconds, index=s.index, dtype=float)
    return pd.to_numeric(s, errors="coerce")


def _metric(df: pd.DataFrame, cols: dict[str, str], *names: str) -> pd.Series:
    """The first of the named metrics that this mode reported, or all NaN."""
    for name in names:
        if name in cols:
            return _numbers(df[cols[name]])
    return pd.Series(np.nan, index=df.index, dtype=float)


def _clip01(s: pd.Series) -> pd.Series:
    return s.clip(lower=0.0, upper=1.0)


def _ratio_score(s: pd.Series, pivot: float) -> pd.Series:
    s = s.fillna(0.0)
    return _clip01(s / (s + pivot))


def _best_of(*columns: pd.Series) -> pd.Series:
    return pd.concat(columns, axis=1).max(axis=1)


def _mode_strength(df: pd.DataFrame, cols: dict[str, str]) -> pd.Series | None:
    """How strong a mode's evidence is, 0 to 1. None when it reported no usable metric."""
    strengths = []
    if "start_match_fraction" in cols or "end_match_fraction" in cols:
        fraction = _best_of(_metric(df, cols, "start_match_fraction"), _metric(df, cols, "end_match_fraction"))
        mad = pd.concat(
            [_metric(df, cols, "start_offset_mad_s"), _metric(df, cols, "end_offset_mad_s")], axis=1
        ).min(axis=1)
        mad_score = (1.0 - mad / max(1.0, ANCHOR_MAX_MAD_S * 2.0)).fillna(1.0)
        strengths.append(_clip01(0.8 * _clip01(fraction.fillna(0.0)) + 0.2 * _clip01(mad_score)))
    if "timeline_votes" in cols or "timeline_overlap_s" in cols or "overlap_strict_s" in cols:
        votes = _ratio_score(_metric(df, cols, "timeline_votes"), max(600.0, TIMELINE_MIN_VOTES * 20.0))
        overlap = _ratio_score(
            _metric(df, cols, "timeline_overlap_strict_s", "overlap_strict_s", "timeline_overlap_s"),
            max(90.0, TIMELINE_MIN_OVERLAP_S * 0.8),
        )
        strengths.append(_clip01(0.55 * votes + 0.45 * overlap))
    if "audio_votes" in cols or "audio_overlap_s" in cols:
        votes = _ratio_score(_metric(df, cols, "audio_votes"), max(900.0, AUDIO_MIN_VOTES * 120.0))
        overlap = _ratio_score(_metric(df, cols, "audio_overlap_s"), max(70.0, AUDIO_MIN_OVERLAP_S * 1.2))
        strengths.append(_clip01(0.55 * votes + 0.45 * overlap))
    legacy = ("legacy_best_aligned_diff__064_", "avg_frame_diff__064_")
    if any(name in cols for name in legacy):
        strengths.append(_clip01(1.0 - _metric(df, cols, *legacy) / 64.0))
    return _best_of(*strengths) if strengths else None


def add_confidence(df: pd.DataFrame, metrics: Metrics) -> None:
    """
    Score each pair out of 100.

    evidence_score is the mean strength of the modes that matched, consensus_score the share
    of modes that matched, and confidence_score blends them.
    """
    total_strength = 0.0
    for mode, cols in metrics.items():
        matched = df[f"matched_by_{mode}"]
        strength = _mode_strength(df, cols)
        strength = matched.astype(float) if strength is None else strength.where(matched, 0.0)
        df[f"strength_{mode}"] = strength.round(3)
        total_strength = total_strength + strength

    df["matched_by_count"] = df[[f"matched_by_{m}" for m in metrics]].sum(axis=1).astype(int)
    evidence = (total_strength / df["matched_by_count"]).fillna(0.0)
    consensus = df["matched_by_count"] / len(metrics)
    confidence = _clip01(0.70 * evidence + 0.30 * consensus)
    df["evidence_score"] = (100.0 * evidence).round(1)
    df["consensus_score"] = (100.0 * consensus).round(1)
    df["confidence_score"] = (100.0 * confidence).round(1)
    df["confidence_tier"] = pd.cut(
        df["confidence_score"],
        bins=[-1.0, 40.0, 60.0, 80.0, 100.0],
        labels=["low", "medium", "high", "very_high"],
    ).astype(str)

    by_b = df.groupby("file_b")["confidence_score"]
    df["group_candidate_count"] = by_b.transform("size").astype(int)
    df["group_best_confidence"] = by_b.transform("max")
    second = by_b.transform(lambda s: float(s.nlargest(2).iloc[-1]) if len(s) >= 2 else np.nan)
    df["group_confidence_gap"] = (df["group_best_confidence"] - second).fillna(df["group_best_confidence"])


def add_dates(df: pd.DataFrame, dates: dict[str, TapeDates]) -> None:
    """Add the on-screen date range of both tapes."""
    for side in ("a", "b"):
        found = [dates.get(normalize_path(p), NO_DATES) for p in df[f"file_{side}"]]
        prefix = f"file_{side}_osd"
        df[f"{prefix}_month_year_start"] = [d.start for d in found]
        df[f"{prefix}_month_year_end"] = [d.end for d in found]
        df[f"{prefix}_span_months"] = [d.span_months for d in found]
        df[f"{prefix}_hits"] = [d.hits for d in found]
        df[f"{prefix}_out_of_order"] = [d.out_of_order for d in found]


def _segment_text(df: pd.DataFrame, cols: dict[str, str], *names: str) -> pd.Series:
    for name in names:
        if name in cols:
            return df[cols[name]].astype(str)
    return pd.Series("", index=df.index, dtype=object)


def _placement(df: pd.DataFrame, mode: str, cols: dict[str, str]) -> tuple[pd.Series, dict[str, pd.Series]]:
    """Where one timeline mode puts each pair's overlap on both tapes, and which rows are usable."""
    offset = _metric(df, cols, "timeline_offset_s")
    overlap = _metric(df, cols, "timeline_overlap_s").clip(lower=0.0)
    raw = _metric(
        df, cols,
        "timeline_overlap_strict_unbridged_s", "overlap_strict_unbridged_s",
        "timeline_overlap_raw_s", "overlap_raw_s", "timeline_overlap_s",
    ).clip(lower=0.0)
    out = {
        "overlap_s": overlap,
        # The unbridged overlap cannot exceed the overlap it is part of.
        "overlap_raw_s": np.minimum(raw.fillna(0.0), overlap.fillna(0.0)),
        "offset_s": offset,
    }
    usable = df[f"matched_by_{mode}"] & (overlap > 0.0)
    for side, start in (("a", (-offset).clip(lower=0.0)), ("b", offset.clip(lower=0.0))):
        duration_name = next((k for k in cols if k.startswith(f"duration_{side}")), "")
        duration = _metric(df, cols, duration_name)
        end = (start + overlap).where(duration.isna(), np.minimum(start + overlap, duration))
        usable &= end > start
        out[f"start_{side}_s"] = start
        out[f"end_{side}_s"] = end
        out[f"duration_{side}_s"] = duration
        for kind in ("strict", "raw"):
            name = f"segments_{side}_{kind}"
            out[name] = _segment_text(df, cols, f"timeline_{name}", name)
    return usable, out


def add_timeline_placement(df: pd.DataFrame, metrics: Metrics) -> None:
    """Add where the overlap sits on each tape, from the timeline mode with the longest overlap."""
    longest = pd.Series(-1.0, index=df.index)
    best: dict[str, pd.Series] = {}
    for mode, cols in metrics.items():
        if "timeline_offset_s" not in cols or "timeline_overlap_s" not in cols:
            continue
        usable, placement = _placement(df, mode, cols)
        better = usable & (placement["overlap_s"] > longest)
        longest = placement["overlap_s"].where(better, longest)
        for name, values in placement.items():
            empty = "" if name.startswith("segments_") else np.nan
            best[name] = values.where(better, best.get(name, empty))

    def column(name: str) -> pd.Series:
        return best.get(name, pd.Series(np.nan, index=df.index, dtype=float))

    df["timeline_overlap_exact_s"] = column("overlap_s")
    df["timeline_est_overlap_s"] = column("overlap_s").round(1)
    df["timeline_est_overlap_raw_s"] = column("overlap_raw_s").round(1)
    df["timeline_tuned_offset_s"] = column("offset_s").round(1)
    for side in ("a", "b"):
        for name in ("start", "end"):
            df[f"timeline_est_{side}_{name}_s"] = column(f"{name}_{side}_s").round(1)
        df[f"timeline_est_duration_{side}_s"] = column(f"duration_{side}_s").round(1)
        for kind in ("strict", "raw"):
            name = f"segments_{side}_{kind}"
            df[f"timeline_est_{name}"] = best.get(name, pd.Series("", index=df.index, dtype=object))
