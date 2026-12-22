"""Group tapes that are linked by matches, and compare the B tapes within a group."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from itertools import combinations

import pandas as pd

from dedupe.anchors import compare_anchors, decide_subset_match
from dedupe.coverage import Amount
from dedupe.coverage_views import TapeSummary
from dedupe.intervals import parse_segments_text
from dedupe.pair_match import audio_match_offset
from dedupe.playable import READ_ERRORS, TapeHashes, UnreadableTapes, total_s
from dedupe.settings import (
    ANCHOR_HAMMING_THRESH,
    ANCHOR_MAX_MAD_S,
    ANCHOR_MIN_FRACTION,
    TIMELINE_COVERAGE_FULL_MIN_PCT,
    TIMELINE_POSTFIT_MAX_MATCHES,
    TIMELINE_POSTFIT_SEED_GAP_S,
)
from dedupe.timeline_fit import timeline_postfit_details
from dedupe.tuning import timeline_match_params
from dedupe.video_files import normalize_path


@dataclass
class TapeGroup:
    group_id: str
    b_tapes: list[TapeSummary]
    a_tapes: list[TapeSummary]
    # One line per other B tape in the group, by normalised path.
    b_notes: dict[str, list[str]] = field(default_factory=dict)

    @property
    def kind(self) -> str:
        if self.a_tapes and self.b_tapes:
            return "matched_group"
        return "unmatched_a" if self.a_tapes else "unmatched_b"

    def depends_on(self, unreadable: UnreadableTapes) -> bool:
        return any(path in unreadable for t in self.a_tapes + self.b_tapes for path in (t.path, *t.match_paths))


def build_groups(a_tapes: list[TapeSummary], b_tapes: list[TapeSummary], matches: pd.DataFrame) -> list[TapeGroup]:
    """Connect tapes that share a match, directly or through another tape."""
    tapes = {(t.side, normalize_path(t.path)): t for t in b_tapes + a_tapes}
    links: dict[tuple[str, str], set[tuple[str, str]]] = {node: set() for node in tapes}
    for file_a, file_b in zip(matches["file_a"], matches["file_b"]):
        node_a, node_b = ("a", normalize_path(file_a)), ("b", normalize_path(file_b))
        if node_a in tapes and node_b in tapes:
            links[node_a].add(node_b)
            links[node_b].add(node_a)

    groups: list[TapeGroup] = []
    seen: set[tuple[str, str]] = set()
    # B tapes first, so that groups are numbered by their first B tape.
    in_order = sorted(tapes, key=lambda node: (node[0] == "a", node[1]))
    for first in in_order:
        if first in seen:
            continue
        members, waiting = {first}, [first]
        while waiting:
            for node in links[waiting.pop()] - members:
                members.add(node)
                waiting.append(node)
        seen |= members
        groups.append(TapeGroup(
            group_id=f"G{len(groups) + 1:03d}",
            b_tapes=[tapes[node] for node in sorted(members) if node[0] == "b"],
            a_tapes=[tapes[node] for node in sorted(members) if node[0] == "a"],
        ))
    return groups


def _relation(pct_1: float, pct_2: float, timeline_ok: bool) -> str:
    full = TIMELINE_COVERAGE_FULL_MIN_PCT
    if pct_1 >= full and pct_2 >= full:
        return "full_duplicate"
    if pct_1 >= full:
        return "file_b_1_within_file_b_2"
    if pct_2 >= full:
        return "file_b_2_within_file_b_1"
    if timeline_ok and max(pct_1, pct_2) >= 30.0:
        return "partial_overlap"
    return "no_clear_overlap"


def _compare_pair(group_id: str, tape_1: TapeSummary, tape_2: TapeSummary, hashes: TapeHashes, params: dict) -> dict:
    anchors = compare_anchors(
        hashes.anchors(tape_1.path), hashes.anchors(tape_2.path), hamming_thresh=ANCHOR_HAMMING_THRESH
    )
    anchor_ok, anchor_relation = decide_subset_match(
        anchors, min_fraction=ANCHOR_MIN_FRACTION, max_mad_s=ANCHOR_MAX_MAD_S
    )

    seq_1, seq_2 = hashes.timeline(tape_1.path), hashes.timeline(tape_2.path)
    timeline_ok, details = False, {}
    if seq_1 and seq_2:
        timeline_ok = bool(audio_match_offset(seq_1, seq_2, **params)[0])
        shared = (
            "total_bits", "bin_s", "lsh_chunks", "brute_limit", "speed_ratio_min", "speed_ratio_max",
            "speed_steps", "max_candidates_per_frame", "run_gap_mult", "strict_hamming_thresh",
        )
        details = timeline_postfit_details(
            seq_1,
            seq_2,
            **{name: params[name] for name in shared},
            loose_hamming_thresh=params["hamming_thresh"],
            step_s=params["hop_s"],
            max_matches=TIMELINE_POSTFIT_MAX_MATCHES,
            seed_gap_s=TIMELINE_POSTFIT_SEED_GAP_S,
            return_debug=False,
        )

    segments_2 = str(details.get("segments_b_strict") or "")
    overlap_1 = Amount(float(details.get("overlap_strict_s") or 0.0), tape_1.playable_s)
    overlap_2 = Amount(total_s(parse_segments_text(segments_2)), tape_2.playable_s)
    relation = _relation(overlap_1.pct, overlap_2.pct, timeline_ok)
    return {
        "group_id": group_id,
        "file_b_1": tape_1.path,
        "file_b_2": tape_2.path,
        "timeline_relation": relation,
        "timeline_match_ok": timeline_ok,
        "timeline_overlap_b1_pct": round(overlap_1.pct, 1),
        "timeline_overlap_b2_pct": round(overlap_2.pct, 1),
        "timeline_overlap_b1_s": round(overlap_1.covered_s, 1),
        "timeline_overlap_b2_s": round(overlap_2.covered_s, 1),
        "timeline_segment_count": int(details.get("segment_count_strict") or 0),
        "timeline_segments_b1": str(details.get("segments_a_strict") or ""),
        "timeline_segments_b2": segments_2,
        "anchor_relation": anchor_relation if anchor_ok else "ambiguous",
        "anchor_start_fraction": round(float(anchors["start_fraction"]), 3),
        "anchor_end_fraction": round(float(anchors["end_fraction"]), 3),
        "summary": (
            f"{relation}; {os.path.basename(tape_1.path)}={overlap_1.pct:.1f}%, "
            f"{os.path.basename(tape_2.path)}={overlap_2.pct:.1f}%"
        ),
    }


def _load_readable(tapes: list[TapeSummary], hashes: TapeHashes, unreadable: UnreadableTapes) -> None:
    """Load each tape's hashes, so that a tape that cannot be read is known before it is compared."""
    for tape in tapes:
        try:
            hashes.anchors(tape.path)
            hashes.timeline(tape.path)
        except READ_ERRORS as e:
            unreadable.add(tape.path, e)


def _unreadable_pair(group_id: str, tape_1: TapeSummary, tape_2: TapeSummary) -> dict:
    return {
        "group_id": group_id,
        "file_b_1": tape_1.path,
        "file_b_2": tape_2.path,
        "timeline_relation": "unreadable",
        "timeline_match_ok": False,
        "timeline_overlap_b1_pct": 0.0,
        "timeline_overlap_b2_pct": 0.0,
        "summary": "not compared, because a tape could not be read",
    }


def compare_b_tapes(groups: list[TapeGroup], hashes: TapeHashes, unreadable: UnreadableTapes) -> list[dict]:
    """Compare every two B tapes in a group, and leave a note about each on the other."""
    params = timeline_match_params()
    rows = []
    for group in groups:
        if len(group.b_tapes) > 1:
            _load_readable(group.b_tapes, hashes, unreadable)
        for tape_1, tape_2 in combinations(group.b_tapes, 2):
            if tape_1.path in unreadable or tape_2.path in unreadable:
                rows.append(_unreadable_pair(group.group_id, tape_1, tape_2))
                continue
            row = _compare_pair(group.group_id, tape_1, tape_2, hashes, params)
            rows.append(row)
            pct_1, pct_2 = row["timeline_overlap_b1_pct"], row["timeline_overlap_b2_pct"]
            for tape, other, own_pct, other_pct in ((tape_1, tape_2, pct_1, pct_2), (tape_2, tape_1, pct_2, pct_1)):
                group.b_notes.setdefault(normalize_path(tape.path), []).append(
                    f"{os.path.basename(other.path)}: {row['timeline_relation']} "
                    f"({own_pct:.1f}% of this, {other_pct:.1f}% of other)"
                )
    return rows
