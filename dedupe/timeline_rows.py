"""Turn a timeline pair match into a report row."""

from __future__ import annotations

import math

from dedupe.scan_config import TimelineConfig
from dedupe.settings import (
    TIMELINE_POSTFIT_ENABLE,
    TIMELINE_POSTFIT_MAX_MATCHES,
    TIMELINE_POSTFIT_SEED_GAP_S,
    TIMELINE_STEP_S,
)
from dedupe.timeline_fit import timeline_postfit_details

TOTAL_BITS = 64

COLUMNS = [
    "file_a", "file_b",
    "duration_a (s)", "duration_b (s)",
    "size_a (MB)", "size_b (MB)",
    "timeline_offset_s", "timeline_votes", "timeline_overlap_s",
    "match_confidence",
    "timeline_seq_a", "timeline_seq_b",
    "timeline_unique_ratio_a", "timeline_unique_ratio_b",
    "timeline_drift_ratio",
    "timeline_overlap_raw_s", "timeline_overlap_strict_s",
    "timeline_overlap_strict_unbridged_s",
    "timeline_segment_count_raw", "timeline_segment_count_strict", "timeline_segment_count_strict_unbridged",
    "timeline_segments_a_raw", "timeline_segments_b_raw",
    "timeline_segments_a_strict", "timeline_segments_b_strict",
    "drift_ratio", "overlap_raw_s", "overlap_strict_s", "segment_count_strict",
]


class TimelineScorer:
    """
    Builds result rows and rescues near misses: a strong pair rejected by the
    offset vote is accepted if the detailed postfit evidence is clearly strong.
    """

    def __init__(self, entries: list[dict], cfg: TimelineConfig, speeds: tuple[float, float, int]):
        self.entries = entries
        self.cfg = cfg
        self.speeds = speeds
        self.rows: list[dict] = []
        self.rescue_attempted = 0
        self.rescue_accepted = 0
        self.rescue_votes_min = max(150, int(math.ceil(float(cfg.min_votes) * 3.0)))
        self.rescue_overlap_min = max(60.0, float(cfg.min_overlap_s) * 0.75)
        self.rescue_strict_overlap_min = max(float(cfg.strict_min_overlap_s), float(cfg.min_overlap_s) * 0.75)
        self.rescue_strict_votes_min = max(12, int(math.ceil(float(cfg.min_votes) * 0.35)))

    def add(self, i: int, j: int, ok: bool, offset_s: float | None, votes: int, overlap_s: float) -> None:
        a, b = self.entries[i], self.entries[j]
        if ok:
            self.rows.append(self.row(a, b, offset_s, int(votes), float(overlap_s)))
        elif (TIMELINE_POSTFIT_ENABLE
              and int(votes) >= self.rescue_votes_min
              and float(overlap_s) >= self.rescue_overlap_min):
            self.rescue_attempted += 1
            row = self.row(a, b, offset_s, int(votes), float(overlap_s))
            if self.passes_rescue(row):
                self.rows.append(row)
                self.rescue_accepted += 1

    def passes_rescue(self, row: dict) -> bool:
        return (
            row["timeline_segment_count_strict"] > 0
            and row["timeline_overlap_strict_s"] >= self.rescue_strict_overlap_min
            and row["timeline_votes"] >= self.rescue_strict_votes_min
        )

    def confidence(self, a: dict, b: dict, votes: int, overlap_s: float) -> float:
        cfg = self.cfg
        votes_score = min(1.0, float(votes) / max(1.0, cfg.min_votes * 2.0))
        overlap_score = min(1.0, float(overlap_s) / max(1.0, cfg.min_overlap_s * 2.0))
        seq_score = min(1.0, float(min(a["seq_len"], b["seq_len"])) / max(1.0, cfg.min_filtered_frames * 2.0))
        uniq_floor = max(1e-6, cfg.min_unique_ratio * 3.0)
        uniq_score = min(1.0, float(min(a["timeline_unique_ratio"], b["timeline_unique_ratio"])) / uniq_floor)
        return round(0.45 * votes_score + 0.45 * overlap_score + 0.05 * seq_score + 0.05 * uniq_score, 3)

    def _details(self, a: dict, b: dict) -> dict:
        if not TIMELINE_POSTFIT_ENABLE:
            return {}
        cfg = self.cfg
        ratio_min, ratio_max, steps = self.speeds
        try:
            return timeline_postfit_details(
                a["seq"],
                b["seq"],
                total_bits=TOTAL_BITS,
                loose_hamming_thresh=cfg.hamming_thresh,
                strict_hamming_thresh=cfg.strict_hamming_thresh,
                bin_s=cfg.bin_s,
                step_s=TIMELINE_STEP_S,
                lsh_chunks=cfg.lsh_chunks,
                brute_limit=cfg.brute_max,
                speed_ratio_min=ratio_min,
                speed_ratio_max=ratio_max,
                speed_steps=steps,
                max_candidates_per_frame=cfg.max_candidates_per_frame,
                run_gap_mult=cfg.run_gap_mult,
                max_matches=TIMELINE_POSTFIT_MAX_MATCHES,
                seed_gap_s=TIMELINE_POSTFIT_SEED_GAP_S,
            )
        except Exception as ex:
            print(f"[timeline-postfit] warning: failed for pair: {a['path']} | {b['path']} "
                  f"({ex.__class__.__name__}: {ex})", flush=True)
            return {}

    def row(self, a: dict, b: dict, offset_raw: float | None, votes_raw: int, overlap_raw: float) -> dict:
        details = self._details(a, b)
        drift_ratio = float(details.get("drift_ratio", 1.0) or 1.0)
        refined_offset = details.get("offset_s", None)
        offset_final = float(offset_raw or 0.0) if refined_offset is None else float(refined_offset)
        overlap_strict = float(details.get("overlap_strict_s", 0.0) or 0.0)
        overlap_final = overlap_strict if overlap_strict > 0.0 else float(overlap_raw)
        overlap_loose = max(float(details.get("overlap_raw_s", 0.0) or 0.0), overlap_final)
        votes_final = int(votes_raw)
        if details:
            votes_final = max(votes_final, int(details.get("votes_strict", 0) or 0))

        return {
            "file_a": a["path"],
            "file_b": b["path"],
            "duration_a (s)": round(a["duration"], 1),
            "duration_b (s)": round(b["duration"], 1),
            "size_a (MB)": round(a["size"] / (1024 * 1024), 2),
            "size_b (MB)": round(b["size"] / (1024 * 1024), 2),
            "timeline_offset_s": round(offset_final, 1),
            "timeline_votes": int(votes_final),
            "timeline_overlap_s": round(float(overlap_final), 1),
            "match_confidence": self.confidence(a, b, int(votes_final), float(overlap_final)),
            "timeline_seq_a": int(a["seq_len"]),
            "timeline_seq_b": int(b["seq_len"]),
            "timeline_unique_ratio_a": round(float(a["timeline_unique_ratio"]), 3),
            "timeline_unique_ratio_b": round(float(b["timeline_unique_ratio"]), 3),
            # Timeline-specific diagnostics.
            "timeline_drift_ratio": round(drift_ratio, 4),
            "timeline_overlap_raw_s": round(float(overlap_loose), 1),
            "timeline_overlap_strict_unbridged_s": round(float(details.get("overlap_strict_unbridged_s", overlap_final)), 1),
            "timeline_overlap_strict_s": round(float(overlap_final), 1),
            "timeline_segment_count_raw": int(details.get("segment_count_raw", 0) or 0),
            "timeline_segment_count_strict_unbridged": int(details.get("segment_count_strict_unbridged", 0) or 0),
            "timeline_segment_count_strict": int(details.get("segment_count_strict", 0) or 0),
            "timeline_segments_a_raw": str(details.get("segments_a_raw", "") or ""),
            "timeline_segments_b_raw": str(details.get("segments_b_raw", "") or ""),
            "timeline_segments_a_strict": str(details.get("segments_a_strict", "") or ""),
            "timeline_segments_b_strict": str(details.get("segments_b_strict", "") or ""),
            # Shared normalized fields for cross-mode consolidation.
            "drift_ratio": round(drift_ratio, 4),
            "overlap_raw_s": round(float(overlap_loose), 1),
            "overlap_strict_s": round(float(overlap_final), 1),
            "segment_count_strict": int(details.get("segment_count_strict", 0) or 0),
        }
