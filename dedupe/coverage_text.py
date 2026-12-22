"""Sentences that describe coverage in the review workbook."""

from __future__ import annotations

from dedupe.intervals import interval_complement, merge_intervals_simple
from dedupe.settings import TIMELINE_COVERAGE_MOSTLY_MIN_PCT, TIMELINE_STEP_S

Intervals = list[tuple[float, float]]

# Gaps no longer than this come from the sampling step, not from the footage.
_SAMPLING_GAP_S = max(5.0, float(TIMELINE_STEP_S) * 2.0)


def format_hms(seconds: float) -> str:
    total = max(0, int(round(float(seconds))))
    return f"{total // 3600:d}:{total % 3600 // 60:02d}:{total % 60:02d}"


def _locate(gaps: Intervals, duration_s: float) -> tuple[str, float, float]:
    """Say where the gaps are, and give the largest one as percentages of the tape."""
    tags = set()
    for start, end in gaps:
        if start <= _SAMPLING_GAP_S:
            tags.add("start")
        elif end >= duration_s - _SAMPLING_GAP_S:
            tags.add("end")
        else:
            tags.add("middle")
    start, end = max(gaps, key=lambda gap: gap[1] - gap[0])
    where = "+".join(tag for tag in ("start", "middle", "end") if tag in tags)
    return where, 100.0 * start / duration_s, 100.0 * end / duration_s


def describe_unmatched(covered: Intervals, duration_s: float) -> str:
    if duration_s <= 0.0:
        return "unmatched location unavailable (duration unknown)"
    if not covered:
        return "unmatched: entire file"
    gaps = interval_complement(covered, start_s=0.0, end_s=duration_s)
    gaps = [(s, e) for s, e in gaps if e - s > _SAMPLING_GAP_S]
    if not gaps:
        return "no unmatched region"
    where, start_pct, end_pct = _locate(gaps, duration_s)
    return f"unmatched at {where}; largest gap ~{start_pct:.0f}-{end_pct:.0f}%"


def describe_uncertain(uncertain: Intervals, duration_s: float) -> str:
    gaps = [(max(0.0, s), min(duration_s, e)) for s, e in merge_intervals_simple(uncertain) if e - s > _SAMPLING_GAP_S]
    if duration_s <= 0.0 or not gaps:
        return ""
    where, start_pct, end_pct = _locate(gaps, duration_s)
    # A sliver at an edge would read "0-0%", which tells the reader nothing.
    if round(start_pct) == round(end_pct) and "middle" not in where:
        return ""
    return f"borderline unmatched around {where}; largest gap ~{start_pct:.0f}-{end_pct:.0f}%"


def coverage_phrase(
    subject: str,
    amount,
    match_count: int,
    sections: int,
    unmatched: str,
    uncertain: str,
) -> str:
    """Describe a coverage.Amount, for example "file_b: mostly covered (95.0%) by 2 match(es); ..."."""
    if match_count <= 0:
        return f"{subject}: no matches"
    if amount.is_full:
        level = "fully covered"
    elif amount.pct >= TIMELINE_COVERAGE_MOSTLY_MIN_PCT:
        level = f"mostly covered ({amount.pct:.1f}%)"
    else:
        level = f"partially covered ({amount.pct:.1f}%)"
    parts = [f"{subject}: {level} by {match_count} match(es)"]
    parts.append("contiguous coverage" if sections <= 1 else f"split into {sections} matched sections")
    if not amount.is_full:
        if unmatched and unmatched != "no unmatched region":
            parts.append(unmatched)
        elif uncertain:
            parts.append(uncertain)
    return "; ".join(parts)


def clash_hint(overlap_s: float, overlap_pct: float) -> str:
    # A short overlap is easier to picture in seconds, a long one in percent.
    if overlap_s < 180.0:
        return f"~{overlap_s:.0f}s overlap"
    return f"~{overlap_pct:.1f}% overlap"


def segment_summary(status: str, length_s: float, uncertain_s: float) -> str:
    duration = f"duration {format_hms(length_s)}"
    if status == "definite_unique":
        return f"snippet: definite unique; {duration}"
    if status == "borderline_maybe_match":
        return f"snippet: borderline maybe match; {duration}; borderline across entire snippet"
    if status == "uncertain_unresolved":
        return f"snippet: unresolved/uncertain; {duration}; no confirmed B-side location"
    return (
        f"snippet: mixed unique and borderline; {duration}; "
        f"borderline in ~{100.0 * uncertain_s / length_s:.1f}% of snippet"
    )
