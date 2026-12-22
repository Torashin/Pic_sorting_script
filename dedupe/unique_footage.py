"""Find the footage on each A tape that no B tape holds."""

from __future__ import annotations

import pandas as pd

from dedupe.coverage import Amount, TapeCoverage, UniqueFootage, rows_by_tape
from dedupe.coverage_text import describe_uncertain
from dedupe.intervals import intersect_intervals_simple, interval_complement, merge_intervals_simple
from dedupe.playable import READ_ERRORS, Intervals, TapeHashes, UnreadableTapes, total_s
from dedupe.self_repeat import detect_edge_repeat_segments_by_similarity
from dedupe.settings import (
    TIMELINE_A_COMMON_EDGE_RECOVERY_ENABLE,
    TIMELINE_A_COMMON_EDGE_RECOVERY_FULL_IF_RESIDUAL_LE_S,
    TIMELINE_A_COMMON_EDGE_RECOVERY_MIN_CONF,
    TIMELINE_A_SELF_REPEAT_ENABLE,
    TIMELINE_A_SELF_REPEAT_HAMMING_THRESH,
    TIMELINE_A_SELF_REPEAT_MIN_OFFSET_S,
    TIMELINE_A_SELF_REPEAT_MIN_SEGMENT_S,
    TIMELINE_A_SELF_REPEAT_TRIGGER_MIN_COVERAGE_PCT,
    TIMELINE_LSH_CHUNKS,
    TIMELINE_MAX_CANDIDATES_PER_FRAME,
    TIMELINE_RUN_GAP_MULT,
    TIMELINE_STEP_S,
)
from dedupe.video_files import normalize_path


def _edge_gaps(unmatched: Intervals, tape: TapeCoverage) -> Intervals:
    guard_s = max(2.0 * float(TIMELINE_STEP_S), 1.0)
    window = tape.window
    return [
        (start, end) for start, end in unmatched
        if start <= window.start_s + guard_s or end >= window.end_s - guard_s
    ]


def _find_replays(tape: TapeCoverage, hashes: TapeHashes) -> tuple[Intervals, Intervals]:
    """
    Look for a tape that plays part of itself twice, when a gap at its edge suggests it.

    Returns the unmatched stretches that repeat earlier footage, and earlier stretches that
    are covered because a later replay of them was matched. Both are in source time.
    """
    window, matched = tape.window, tape.matched_source
    unmatched = intersect_intervals_simple(
        interval_complement(matched, start_s=window.start_s, end_s=window.end_s), window.spans
    )
    edge_gaps = _edge_gaps(unmatched, tape)
    duration_s = tape.amount.duration_s
    worth_checking = (
        TIMELINE_A_SELF_REPEAT_ENABLE
        and (matched or tape.unbridged_source)
        and tape.amount.covered_s + max(5.0, 0.005 * duration_s) < duration_s
        and any(end - start >= TIMELINE_A_SELF_REPEAT_MIN_SEGMENT_S for start, end in edge_gaps)
        and tape.amount.pct >= TIMELINE_A_SELF_REPEAT_TRIGGER_MIN_COVERAGE_PCT
    )
    if not worth_checking:
        return [], []

    seq = hashes.timeline(tape.path)
    info, _cached = hashes.store.get_a_self_repeat_analysis(tape.path, seq=seq)
    repeated = intersect_intervals_simple(info.get("repeated_segments", []), unmatched)
    still_unexplained = intersect_intervals_simple(
        edge_gaps, interval_complement(repeated, start_s=window.start_s, end_s=window.end_s)
    )
    edge_repeats = detect_edge_repeat_segments_by_similarity(
        seq,
        edge_intervals=still_unexplained,
        total_bits=64,
        hamming_thresh=TIMELINE_A_SELF_REPEAT_HAMMING_THRESH,
        step_s=TIMELINE_STEP_S,
        lsh_chunks=TIMELINE_LSH_CHUNKS,
        max_candidates_per_frame=TIMELINE_MAX_CANDIDATES_PER_FRAME,
        run_gap_mult=TIMELINE_RUN_GAP_MULT,
        min_segment_s=TIMELINE_A_SELF_REPEAT_MIN_SEGMENT_S,
        min_offset_s=TIMELINE_A_SELF_REPEAT_MIN_OFFSET_S,
        min_match_fraction=0.90,
    )
    repeated = merge_intervals_simple(repeated + intersect_intervals_simple(edge_repeats, unmatched))

    covered_by_replay = []
    for pair in info.get("repeat_pairs", []):
        offset_s = float(pair.get("offset_s", 0.0))
        if offset_s > 0.0:
            matched_replay = intersect_intervals_simple(pair.get("later_segments", []), matched)
            covered_by_replay += [(start - offset_s, end - offset_s) for start, end in matched_replay]
    return repeated, covered_by_replay


def _recover_common_edges(
    unique: Amount, tape: TapeCoverage, rows: pd.DataFrame, b_tapes: dict[str, TapeCoverage]
) -> Amount:
    """
    Credit an edge gap that the best B match has too.

    When both tapes have the same unmatched edge, the matcher most likely missed the
    overlap there, so it is shared footage and not footage that only A has. B can hold
    no more than its own gap, so the rest of a longer gap on A stays.
    """
    if not TIMELINE_A_COMMON_EDGE_RECOVERY_ENABLE or unique.duration_s <= 0.0 or tape.sections != 1:
        return unique
    best = rows.loc[rows["confidence_score"].idxmax()]
    b_tape = b_tapes[normalize_path(best["file_b"])]
    if b_tape.sections != 1 or best["confidence_score"] < TIMELINE_A_COMMON_EDGE_RECOVERY_MIN_CONF:
        return unique
    edges = [(tape.missing_start_s, b_tape.missing_start_s), (tape.missing_end_s, b_tape.missing_end_s)]
    shared_s = sum(min(a_gap_s, b_gap_s) for a_gap_s, b_gap_s in edges)
    residual_s = unique.missing_s - shared_s
    # Matches start and stop on sampled frames, so a few seconds missing is not a gap.
    sampling_s = max(5.0, 2.0 * TIMELINE_STEP_S)
    b_shares_every_gap = all(b_gap_s >= a_gap_s - sampling_s for a_gap_s, b_gap_s in edges if a_gap_s > sampling_s)
    if b_shares_every_gap and residual_s <= TIMELINE_A_COMMON_EDGE_RECOVERY_FULL_IF_RESIDUAL_LE_S:
        return Amount(unique.duration_s, unique.duration_s)
    return Amount(unique.covered_s + shared_s, unique.duration_s)


def _measure_unique(
    tape: TapeCoverage,
    rows: pd.DataFrame,
    b_tapes: dict[str, TapeCoverage],
    hashes: TapeHashes,
    unreadable: UnreadableTapes,
) -> UniqueFootage:
    window, duration_s = tape.window, tape.amount.duration_s
    try:
        repeated, covered_by_replay = _find_replays(tape, hashes)
    except READ_ERRORS as e:
        unreadable.add(tape.path, e)
        repeated, covered_by_replay = [], []
    own = merge_intervals_simple(
        window.to_playable(interval_complement(repeated, start_s=window.start_s, end_s=window.end_s))
    )
    covered = merge_intervals_simple(
        window.to_playable(tape.matched_source + covered_by_replay), gap_tolerance_s=tape.bridge_gap_s
    )
    covered = intersect_intervals_simple(covered, own)
    missing = intersect_intervals_simple(own, interval_complement(covered, start_s=0.0, end_s=duration_s))

    amount = _recover_common_edges(Amount(total_s(covered), total_s(own)), tape, rows, b_tapes)
    if amount.is_full:
        missing = []
    uncertain = intersect_intervals_simple(missing, tape.uncertain)
    return UniqueFootage(
        amount=amount,
        sections=len(covered),
        repeated_s=max(0.0, duration_s - amount.duration_s),
        uncertain_text=describe_uncertain(uncertain, amount.duration_s),
        missing=window.to_source(missing),
        uncertain=window.to_source(uncertain),
    )


def add_unique_footage(
    matches: pd.DataFrame,
    a_tapes: dict[str, TapeCoverage],
    b_tapes: dict[str, TapeCoverage],
    hashes: TapeHashes,
    unreadable: UnreadableTapes,
) -> None:
    """Set .unique on every A tape. The B tapes must be measured first."""
    rows = rows_by_tape(matches, "a")
    for norm, tape in a_tapes.items():
        tape.unique = _measure_unique(tape, rows[norm], b_tapes, hashes, unreadable)
