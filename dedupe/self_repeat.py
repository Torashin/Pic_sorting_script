"""Find footage that repeats within one tape."""

from __future__ import annotations

import math

from dedupe.hashing import build_audio_lsh, collect_lsh_candidates, hamming_int, iter_hash_matches
from dedupe.intervals import merge_intervals_simple
from dedupe.settings import (
    TIMELINE_A_SELF_REPEAT_BIN_NEIGHBOR_BINS,
    TIMELINE_A_SELF_REPEAT_CACHE_VERSION,
    TIMELINE_A_SELF_REPEAT_HAMMING_THRESH,
    TIMELINE_A_SELF_REPEAT_MAX_SEQ_POINTS,
    TIMELINE_A_SELF_REPEAT_MIN_BIN_VOTES,
    TIMELINE_A_SELF_REPEAT_MIN_OFFSET_S,
    TIMELINE_A_SELF_REPEAT_MIN_SEGMENT_S,
    TIMELINE_BIN_S,
    TIMELINE_BRUTE_MAX,
    TIMELINE_HAMMING_THRESH,
    TIMELINE_LSH_CHUNKS,
    TIMELINE_MAX_CANDIDATES_PER_FRAME,
    TIMELINE_RUN_GAP_MULT,
    TIMELINE_STEP_S,
)


def self_repeat_params() -> dict:
    """Return the settings that a cached result depends on."""
    return {
        "version": int(TIMELINE_A_SELF_REPEAT_CACHE_VERSION),
        "hamming_thresh": int(TIMELINE_A_SELF_REPEAT_HAMMING_THRESH),
        "min_segment_s": float(TIMELINE_A_SELF_REPEAT_MIN_SEGMENT_S),
        "min_bin_votes": int(TIMELINE_A_SELF_REPEAT_MIN_BIN_VOTES),
        "neighbor_bins": int(TIMELINE_A_SELF_REPEAT_BIN_NEIGHBOR_BINS),
        "min_offset_s": float(TIMELINE_A_SELF_REPEAT_MIN_OFFSET_S),
        "max_seq_points": int(TIMELINE_A_SELF_REPEAT_MAX_SEQ_POINTS),
        "step_s": float(TIMELINE_STEP_S),
        "bin_s": float(TIMELINE_BIN_S),
        "lsh_chunks": int(TIMELINE_LSH_CHUNKS),
        "brute_limit": None if TIMELINE_BRUTE_MAX is None else int(TIMELINE_BRUTE_MAX),
        "max_candidates_per_frame": (
            None if TIMELINE_MAX_CANDIDATES_PER_FRAME is None else int(TIMELINE_MAX_CANDIDATES_PER_FRAME)
        ),
        "run_gap_mult": float(TIMELINE_RUN_GAP_MULT),
    }


def detect_self_repeat_segments_from_timeline_hashes(
    seq: list[tuple[float, int]],
    *,
    total_bits: int = 64,
    hamming_thresh: int = TIMELINE_HAMMING_THRESH,
    bin_s: float = TIMELINE_BIN_S,
    step_s: float = TIMELINE_STEP_S,
    lsh_chunks: int = TIMELINE_LSH_CHUNKS,
    brute_limit: int | None = TIMELINE_BRUTE_MAX,
    max_candidates_per_frame: int | None = TIMELINE_MAX_CANDIDATES_PER_FRAME,
    run_gap_mult: float = TIMELINE_RUN_GAP_MULT,
    min_segment_s: float = TIMELINE_A_SELF_REPEAT_MIN_SEGMENT_S,
    min_bin_votes: int = TIMELINE_A_SELF_REPEAT_MIN_BIN_VOTES,
    neighbor_bins: int = TIMELINE_A_SELF_REPEAT_BIN_NEIGHBOR_BINS,
    min_offset_s: float = TIMELINE_A_SELF_REPEAT_MIN_OFFSET_S,
    max_seq_points: int = TIMELINE_A_SELF_REPEAT_MAX_SEQ_POINTS,
) -> dict:
    """
    Find repeated timeline regions within a single file.

    We only keep positive non-trivial offsets (later playback matching earlier
    playback). This gives an approximate "redundant later playback" mask and a
    way to project coverage from a later repeated section back onto the earlier
    canonical content interval.
    """
    out = {
        "repeat_pairs": [],
        "canonical_segments": [],
        "repeated_segments": [],
        "bin_count": 0,
        "notes": "",
    }
    if not seq:
        return out
    if int(max_seq_points) > 0 and len(seq) > int(max_seq_points):
        stride = max(1, int(math.ceil(len(seq) / float(max_seq_points))))
        seq = seq[::stride]
        # One kept point now stands for stride samples: widen runs and expect fewer votes.
        step_s = float(step_s) * stride
        min_bin_votes = int(math.ceil(int(min_bin_votes) / stride))

    matches = [
        (float(t_a), float(t_b), hd)
        for t_a, t_b, hd in iter_hash_matches(
            seq,
            seq,
            total_bits=total_bits,
            hamming_thresh=hamming_thresh,
            lsh_chunks=lsh_chunks,
            brute_limit=brute_limit,
            max_candidates_per_frame=max_candidates_per_frame,
            later_only=True,
        )
        if (float(t_b) - float(t_a)) >= float(min_offset_s)
    ]
    if not matches:
        return out

    offset_hist: dict[int, int] = {}
    for t_a, t_b, _hd in matches:
        k = int(round((float(t_b) - float(t_a)) / max(1e-6, float(bin_s))))
        if k <= 0:
            continue
        offset_hist[k] = offset_hist.get(k, 0) + 1
    if not offset_hist:
        return out

    candidate_bins = [k for k, v in sorted(offset_hist.items(), key=lambda kv: (-kv[1], kv[0])) if v >= int(min_bin_votes)]
    if not candidate_bins:
        return out

    def _segments_from_points(points: list[float]) -> list[tuple[float, float]]:
        pts = sorted(set(float(p) for p in points))
        if not pts:
            return []
        gap_a = max(float(step_s), float(step_s) * max(1.0, float(run_gap_mult)))
        segs: list[tuple[float, float]] = []
        start_a = pts[0]
        prev_a = pts[0]
        for t_a in pts[1:]:
            if (float(t_a) - float(prev_a)) <= gap_a:
                prev_a = float(t_a)
                continue
            segs.append((float(start_a), float(prev_a + float(step_s))))
            start_a = float(t_a)
            prev_a = float(t_a)
        segs.append((float(start_a), float(prev_a + float(step_s))))
        segs = merge_intervals_simple(segs, gap_tolerance_s=0.0)
        return [(s, e) for s, e in segs if (float(e) - float(s)) >= float(min_segment_s)]

    repeat_pairs: list[dict[str, object]] = []
    keep_delta = int(max(0, neighbor_bins))
    all_canonical: list[tuple[float, float]] = []
    all_repeated: list[tuple[float, float]] = []
    accepted_bins: list[int] = []
    for k in candidate_bins:
        rows = [
            m for m in matches
            if abs(int(round((float(m[1]) - float(m[0])) / max(1e-6, float(bin_s)))) - int(k)) <= keep_delta
        ]
        if len(rows) < int(min_bin_votes):
            continue
        offset_s = float(k) * float(bin_s)
        earlier = _segments_from_points([t_a for t_a, _t_b, _hd in rows])
        later = _segments_from_points([t_b for _t_a, t_b, _hd in rows])
        if not earlier or not later:
            continue
        repeat_pairs.append({
            "offset_s": offset_s,
            "earlier_segments": earlier,
            "later_segments": later,
        })
        accepted_bins.append(int(k))
        all_canonical.extend(earlier)
        all_repeated.extend(later)

    out["repeat_pairs"] = repeat_pairs
    out["canonical_segments"] = merge_intervals_simple(all_canonical, gap_tolerance_s=0.0)
    out["repeated_segments"] = merge_intervals_simple(all_repeated, gap_tolerance_s=0.0)
    out["bin_count"] = len(accepted_bins)
    if accepted_bins:
        out["notes"] = f"self-repeat bins={len(accepted_bins)}"
    return out


def detect_edge_repeat_segments_by_similarity(
    seq: list[tuple[float, int]],
    *,
    edge_intervals: list[tuple[float, float]],
    total_bits: int = 64,
    hamming_thresh: int = TIMELINE_A_SELF_REPEAT_HAMMING_THRESH,
    step_s: float = TIMELINE_STEP_S,
    lsh_chunks: int = TIMELINE_LSH_CHUNKS,
    max_candidates_per_frame: int | None = TIMELINE_MAX_CANDIDATES_PER_FRAME,
    run_gap_mult: float = TIMELINE_RUN_GAP_MULT,
    min_segment_s: float = TIMELINE_A_SELF_REPEAT_MIN_SEGMENT_S,
    min_offset_s: float = TIMELINE_A_SELF_REPEAT_MIN_OFFSET_S,
    min_match_fraction: float = 0.90,
) -> list[tuple[float, float]]:
    """
    Fallback for repeated tail/head snippets without a single stable offset.
    Marks edge-region points as repeated when they strongly resemble earlier content.
    """
    if not seq or not edge_intervals:
        return []
    seq_sorted = sorted((float(t), int(h)) for t, h in seq)
    all_repeat: list[tuple[float, float]] = []
    run_gap = max(float(step_s), float(step_s) * max(1.0, float(run_gap_mult)))
    min_points = max(3, int(math.ceil(float(min_segment_s) / max(1e-6, float(step_s)))))

    for edge_s, edge_e in edge_intervals:
        edge_s = float(edge_s)
        edge_e = float(edge_e)
        if edge_e <= edge_s:
            continue
        earlier = [(t, h) for t, h in seq_sorted if t < (edge_s - float(min_offset_s))]
        later = [(t, h) for t, h in seq_sorted if edge_s <= t <= edge_e]
        if len(earlier) < min_points or len(later) < min_points:
            continue

        tables, layout = build_audio_lsh(earlier, total_bits, lsh_chunks)
        matched_times: list[float] = []
        for t_later, h_later in later:
            hit = False
            for j in collect_lsh_candidates(
                hash_value=h_later,
                tables=tables,
                layout=layout,
                max_candidates_per_frame=max_candidates_per_frame,
            ):
                if hamming_int(h_later, earlier[j][1]) <= int(hamming_thresh):
                    hit = True
                    break
            if hit:
                matched_times.append(float(t_later))
        if not matched_times:
            continue
        if (len(matched_times) / max(1, len(later))) < float(min_match_fraction):
            continue

        start_t = matched_times[0]
        prev_t = matched_times[0]
        segs: list[tuple[float, float]] = []
        for t in matched_times[1:]:
            if (float(t) - float(prev_t)) <= run_gap:
                prev_t = float(t)
                continue
            segs.append((float(start_t), float(prev_t + float(step_s))))
            start_t = float(t)
            prev_t = float(t)
        segs.append((float(start_t), float(prev_t + float(step_s))))
        segs = merge_intervals_simple(segs, gap_tolerance_s=0.0)
        segs = [(s, e) for s, e in segs if (float(e) - float(s)) >= float(min_segment_s)]
        all_repeat.extend(segs)

    return merge_intervals_simple(all_repeat, gap_tolerance_s=0.0)


def serialize_self_repeat_info(repeat_info: dict) -> dict:
    def _round_seg_list(items: list[tuple[float, float]]) -> list[list[float]]:
        out: list[list[float]] = []
        for s, e in items or []:
            try:
                s_f = float(s)
                e_f = float(e)
            except Exception:
                continue
            if e_f > s_f:
                out.append([round(s_f, 1), round(e_f, 1)])
        return out

    pairs_out: list[dict[str, object]] = []
    for pair in (repeat_info or {}).get("repeat_pairs", []) or []:
        if not isinstance(pair, dict):
            continue
        try:
            offset_s = float(pair.get("offset_s", 0.0) or 0.0)
        except Exception:
            offset_s = 0.0
        pairs_out.append(
            {
                "offset_s": round(offset_s, 1),
                "earlier_segments": _round_seg_list(pair.get("earlier_segments", []) or []),
                "later_segments": _round_seg_list(pair.get("later_segments", []) or []),
            }
        )
    return {
        "repeat_pairs": pairs_out,
        "canonical_segments": _round_seg_list((repeat_info or {}).get("canonical_segments", []) or []),
        "repeated_segments": _round_seg_list((repeat_info or {}).get("repeated_segments", []) or []),
        "bin_count": int((repeat_info or {}).get("bin_count", 0) or 0),
        "notes": str((repeat_info or {}).get("notes", "") or ""),
    }


def deserialize_self_repeat_info(payload: dict | None) -> dict:
    def _seg_list(items: object) -> list[tuple[float, float]]:
        out: list[tuple[float, float]] = []
        if not isinstance(items, list):
            return out
        for item in items:
            if not isinstance(item, (list, tuple)) or len(item) < 2:
                continue
            try:
                s = float(item[0])
                e = float(item[1])
            except Exception:
                continue
            if e > s:
                out.append((s, e))
        return out

    payload = payload if isinstance(payload, dict) else {}
    pairs_out: list[dict[str, object]] = []
    for pair in payload.get("repeat_pairs", []) or []:
        if not isinstance(pair, dict):
            continue
        try:
            offset_s = float(pair.get("offset_s", 0.0) or 0.0)
        except Exception:
            offset_s = 0.0
        pairs_out.append(
            {
                "offset_s": offset_s,
                "earlier_segments": _seg_list(pair.get("earlier_segments", [])),
                "later_segments": _seg_list(pair.get("later_segments", [])),
            }
        )
    return {
        "repeat_pairs": pairs_out,
        "canonical_segments": _seg_list(payload.get("canonical_segments", [])),
        "repeated_segments": _seg_list(payload.get("repeated_segments", [])),
        "bin_count": int(payload.get("bin_count", 0) or 0),
        "notes": str(payload.get("notes", "") or ""),
    }
