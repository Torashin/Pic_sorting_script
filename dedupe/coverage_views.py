"""One summary per tape, and the coverage sheets made from them."""

from __future__ import annotations

import os
from dataclasses import dataclass

import pandas as pd

from audio_processing import ffprobe_duration_seconds
from dedupe.coverage import TapeCoverage, blank_coverage
from dedupe.pair_review import describe_tape, repeated_pct
from dedupe.playable import READ_ERRORS, PlayableBasis, UnreadableTapes
from dedupe.text import safe_text_cell, unique_in_order
from dedupe.timestamp_report import NO_DATES, TapeDates
from dedupe.video_files import normalize_path
from dedupe.workbook_state import A_COVERAGE_SHEET_COLUMNS, B_COVERAGE_SHEET_COLUMNS


@dataclass
class TapeSummary:
    path: str
    side: str
    coverage: TapeCoverage
    dates: TapeDates
    runtime_s: float
    playable_s: float
    text: str
    match_paths: list[str]
    best_confidence: float
    avg_confidence: float
    multimatch: bool
    internal_gap: bool

    @property
    def match_names(self) -> list[str]:
        return [os.path.basename(path) for path in self.match_paths]

    @property
    def date_columns(self) -> dict[str, object]:
        return {
            "osd_month_year_start": safe_text_cell(self.dates.start),
            "osd_month_year_end": safe_text_cell(self.dates.end),
            "osd_span_months": self.dates.span_months,
            "osd_hits": self.dates.hits,
        }


def probe_runtimes(paths: list[str], unreadable: UnreadableTapes) -> dict[str, float]:
    """The length of each tape as {normalised path: seconds}, or 0 for one that cannot be read."""
    runtimes = {}
    for path in paths:
        try:
            runtimes[normalize_path(path)] = max(0.0, ffprobe_duration_seconds(path))
        except READ_ERRORS as e:
            unreadable.add(path, e)
            runtimes[normalize_path(path)] = 0.0
    return runtimes


def summarise_tapes(
    paths: list[str],
    side: str,
    matches: pd.DataFrame,
    tapes: dict[str, TapeCoverage],
    basis: PlayableBasis,
    dates: dict[str, TapeDates],
    runtimes: dict[str, float],
) -> list[TapeSummary]:
    """Summarise every tape in one folder, matched or not."""
    other = "b" if side == "a" else "a"
    keyed = matches.assign(_tape=matches[f"file_{side}"].map(normalize_path))
    keyed["_other"] = keyed[f"file_{other}"].map(normalize_path)
    confidence = keyed.groupby("_tape")["confidence_score"].agg(["max", "mean"])
    keyed = keyed.sort_values(
        by=[f"timeline_est_{side}_start_s", "confidence_score", "_other"], ascending=[True, False, True]
    )
    rows_of = dict(list(keyed.groupby("_tape")))

    out = []
    for path in paths:
        norm = normalize_path(path)
        tape = tapes.get(norm)
        runtime_s = max(runtimes[norm], tape.amount.duration_s if tape else 0.0)
        window = basis.window(path, runtime_s)
        tape = tape or blank_coverage(path, window, side)
        rows = rows_of.get(norm, keyed.iloc[:0])
        match_paths = unique_in_order(rows[f"file_{other}"].tolist())
        out.append(TapeSummary(
            path=path,
            side=side,
            coverage=tape,
            dates=dates.get(norm, NO_DATES),
            runtime_s=runtime_s,
            playable_s=window.duration_s,
            text=describe_tape(tape, len(match_paths)),
            match_paths=match_paths,
            best_confidence=float(confidence["max"].get(norm, 0.0)),
            avg_confidence=float(confidence["mean"].get(norm, 0.0)),
            multimatch=bool(rows[f"timeline_{side}_overlap_multimatch"].any()),
            internal_gap=bool(rows[f"timeline_{side}_has_internal_unmatched_gaps"].any()),
        ))
    return out


def _coverage_row(tape: TapeSummary, other: str) -> dict[str, object]:
    coverage = tape.coverage
    row = {
        f"file_{tape.side}": tape.path,
        **tape.date_columns,
        "osd_out_of_order": tape.dates.out_of_order,
        f"matched_file_{other}_count": len(tape.match_names),
        f"matched_file_{other}_names": " | ".join(tape.match_names),
        "best_pair_confidence_score": tape.best_confidence,
        "avg_pair_confidence_score": tape.avg_confidence,
        "timeline_coverage_est_pct": round(coverage.amount.pct, 1),
        "timeline_coverage_raw_pct": round(coverage.raw.pct, 1),
        "timeline_coverage_est_s": round(coverage.amount.covered_s, 1),
        "timeline_coverage_raw_s": round(coverage.raw.covered_s, 1),
        "timeline_duration_est_s": round(coverage.amount.duration_s, 1),
        "timeline_coverage_sections_est": coverage.sections,
        "timeline_coverage_sections_raw": coverage.raw_sections,
        "coverage_summary": tape.text,
    }
    if coverage.unique is not None:
        unique = coverage.unique
        row |= {
            "timeline_a_unique_covered_est_pct": round(unique.amount.pct, 1),
            "timeline_a_unique_covered_est_s": round(unique.amount.covered_s, 1),
            "timeline_a_unique_duration_est_s": round(unique.amount.duration_s, 1),
            "timeline_a_self_repeat_redundant_pct": round(repeated_pct(coverage), 1),
            "timeline_a_self_repeat_redundant_s": round(unique.repeated_s, 1),
            "timeline_a_unique_coverage_sections_est": unique.sections,
        }
    return row


def coverage_sheet(tapes: list[TapeSummary], side: str) -> pd.DataFrame:
    """The A_Coverage or B_Coverage sheet: every tape in the folder, best covered first."""
    if side == "a":
        columns, other, pct = A_COVERAGE_SHEET_COLUMNS, "b", "timeline_a_unique_covered_est_pct"
    else:
        columns, other, pct = B_COVERAGE_SHEET_COLUMNS, "a", "timeline_coverage_est_pct"
    df = pd.DataFrame([_coverage_row(tape, other) for tape in tapes], columns=columns)
    return df.sort_values(
        by=[pct, "best_pair_confidence_score", f"matched_file_{other}_count", f"file_{side}"],
        ascending=[False, False, False, True],
    ).reset_index(drop=True)


def unmatched_sheet(coverage: pd.DataFrame, side: str) -> pd.DataFrame:
    other = "b" if side == "a" else "a"
    unmatched = coverage[coverage[f"matched_file_{other}_count"] == 0]
    return pd.DataFrame({f"unmatched_in_folder_{side}": unmatched[f"file_{side}"].tolist()})
