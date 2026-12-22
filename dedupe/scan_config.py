"""What one duplicate scan was asked to do."""

from __future__ import annotations

from dataclasses import dataclass, field, fields


@dataclass
class ScanRun:
    tasks: list[tuple[str, int]]
    self_compare: bool
    prefer_folder: int | None
    focus_a: set[str] | None
    focus_b: set[str] | None
    t0: float
    report_path: str
    export_report: bool
    open_report: bool
    # path -> first path listed for the same file on disk
    same_file: dict[str, str]
    # File or folder -> why it could not be read.
    unreadable: dict[str, str] = field(default_factory=dict)
    # Pairs left unjudged for lack of memory.
    skipped_pairs: list[list[str]] = field(default_factory=list)

    def skip_file(self, path: str, reason: object) -> None:
        print(f"[find_video_duplicates] Skipping unreadable {path}: {reason}", flush=True)
        self.unreadable[path] = str(reason)

    def is_same_file(self, a: str, b: str) -> bool:
        return self.same_file.get(a, a) == self.same_file.get(b, b)


@dataclass
class MatchConfig:
    """Settings shared by the two offset-voting modes."""
    hamming_thresh: int
    strict_hamming_thresh: int | None
    bin_s: float
    min_votes: int
    min_vote_fraction: float
    min_overlap_s: float
    strict_min_overlap_s: float
    peak_ratio_min: float
    peak_margin: int
    lsh_chunks: int
    brute_max: int
    min_bitcount: int
    max_bitcount: int
    min_filtered_frames: int
    min_unique_ratio: float
    duration_ratio_min: float
    speed_ratio_min: float
    speed_ratio_max: float
    speed_steps: int
    max_candidates_per_frame: int
    long_overlap_override_s: float | None
    long_overlap_vote_mult: float
    run_gap_mult: float
    pair_workers: int | None

    def matcher_params(self, *, total_bits: int, hop_s: float, speeds: tuple[float, float, int]) -> dict:
        """Keyword arguments for audio_match_offset."""
        ratio_min, ratio_max, steps = speeds
        return {
            "total_bits": total_bits,
            "hamming_thresh": self.hamming_thresh,
            "bin_s": self.bin_s,
            "min_votes": self.min_votes,
            "min_overlap_s": self.min_overlap_s,
            "hop_s": hop_s,
            "lsh_chunks": self.lsh_chunks,
            "brute_limit": self.brute_max,
            "strict_hamming_thresh": self.strict_hamming_thresh,
            "strict_min_overlap_s": self.strict_min_overlap_s,
            "min_vote_fraction": self.min_vote_fraction,
            "peak_ratio_min": self.peak_ratio_min,
            "peak_margin": self.peak_margin,
            "speed_ratio_min": ratio_min,
            "speed_ratio_max": ratio_max,
            "speed_steps": steps,
            "max_candidates_per_frame": self.max_candidates_per_frame,
            "long_overlap_override_s": self.long_overlap_override_s,
            "long_overlap_vote_mult": self.long_overlap_vote_mult,
            "run_gap_mult": self.run_gap_mult,
        }


@dataclass
class AudioConfig(MatchConfig):
    rms_thresh_db: float | None
    min_hashset_intersect_ratio: float
    mutual_overlap_ratio_min: float
    debug_pairs: list[tuple[str, str]] | None


@dataclass
class TimelineConfig(MatchConfig):
    enable_speed_sweep: bool


def from_prefixed(cls, prefix: str, arguments: dict):
    """Build a config from the keyword arguments named <prefix><field>."""
    return cls(**{f.name: arguments[prefix + f.name] for f in fields(cls)})
