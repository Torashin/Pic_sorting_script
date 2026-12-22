"""Paths and tuning values for the video dedupe pipeline."""

import os

RESOURCES_DIR = os.path.join("resources")
CACHE_DIR     = os.path.join(RESOURCES_DIR, "cache")
REPORTS_DIR   = os.path.join("reports")


# Unified cache file: legacy avg/seq AND anchor hashes live here.
VIDEO_HASH_STORE_PATH   = os.path.join(CACHE_DIR, "video_cache.json")
DEFAULT_REPORT_PATH     = os.path.join(REPORTS_DIR, "video_duplicates.xlsx")


# Settings
#
# How to tune (high level):
# - More recall: loosen thresholds (higher Hamming), lower min votes/overlap, increase sampling density.
# - Fewer false positives: tighten thresholds, raise min votes/overlap, reduce sampling density.
# - HDDs: keep worker counts low and avoid small step sizes.
#
# Legacy sparse sampler & FAISS coarse gate
MAX_SAMPLES          = 40    # max sparse frames per video (legacy); raise for recall, slower.
MIN_SAMPLES          = 5     # min sparse frames per video (legacy); raise to stabilize short clips.
FAISS_THRESHOLD      = 12    # L2 distance on 64-bit avg hash; raise for noisy analog.
ALIGN_THRESHOLD      = 20.0  # mean Hamming over 60 s; lower = stricter.
ALIGN_OFFSET_LIMIT_S = 60.0  # max allowed time offset (s); raise if trims drift.
TOP_K                = 5     # FAISS neighbours per video; increase if matches are missed.
EXTS                 = {'.mp4', '.mov', '.avi', '.m4v', '.mpg', '.mkv'}  # file extensions to scan.
SAVE_EVERY           = 5     # save cache every N new legacy entries.
CACHE_AUTOSAVE_SECONDS = 30  # flush dirty cache periodically during long runs.
MAX_WORKERS          = 8     # workers for metadata/legacy; keep low for HDDs.

# Anchor mode (subset-aware)
ANCHOR_WINDOW_S       = 120.0   # seconds sampled at start and end; raise for long clips.
ANCHOR_STEP_S         = 1.0     # seconds between frames; lower = more accurate, slower.
ANCHOR_HAMMING_THRESH = 18      # per-frame pHash Hamming; higher tolerates noise.
ANCHOR_MIN_FRACTION   = 0.25    # min fraction of frames that must match; lower = more permissive.
ANCHOR_MAX_MAD_S      = 5.0     # max allowed offset scatter (s); higher = looser alignment.
DURATION_RATIO_MIN    = 0.20    # skip if min/max duration < this; lower allows bigger mismatches.
SHORT_CLIP_DURATION_RELAX_MAX_S = 180.0  # for very short clips, relax duration-ratio gating instead of hard-blocking.
SHORT_CLIP_DURATION_RATIO_MIN   = 0.03   # lets ~2 min clips still compare against long transfers when evidence is strong.

# FFmpeg settings (anchors/timeline)
FFMPEG_THREADS        = 1       # 0 = auto; use 1 for HDDs.
ANCHOR_WORKERS        = 1       # concurrent FFmpeg readers for anchors.

# Audio fingerprinting (offset voting)
AUDIO_TARGET_SR       = 8000    # decode sample rate (Hz).
AUDIO_WIN_S           = 1.0     # window size (s).
AUDIO_HOP_S           = 1.0     # hop size (s); lower = denser hashes.
AUDIO_N_BANDS         = 16      # spectral bands; raise for more detail.
AUDIO_MIN_FREQ        = 200.0   # low cutoff (Hz).
AUDIO_MAX_FREQ        = 3400.0  # high cutoff (Hz).
AUDIO_RMS_THRESH_DB   = -65.0   # keep quiet sections, but still drop near-silence floor.
AUDIO_HAMMING_THRESH  = 13      # loose pass threshold for offset voting.
AUDIO_STRICT_HAMMING_THRESH = 10  # strict pass threshold for contiguous verification.
AUDIO_BIN_S           = 1.0     # offset histogram bin width; larger = more forgiving.
AUDIO_MIN_VOTES       = 8       # minimum loose votes in best bin.
AUDIO_MIN_VOTE_FRACTION = 0.018 # dynamic min votes relative to shorter sequence length.
AUDIO_MIN_OVERLAP_S   = 45.0    # minimum loose contiguous overlap (s).
AUDIO_STRICT_MIN_OVERLAP_S = 45.0  # strict contiguous overlap gate (s).
AUDIO_PEAK_RATIO_MIN  = 1.06    # best offset-bin votes must dominate second-best by this ratio.
AUDIO_PEAK_MARGIN     = 1       # and exceed second-best by this many votes.
AUDIO_LSH_CHUNKS      = 7       # balance collisions and recall.
AUDIO_BRUTE_MAX       = 2_000_000  # avoid expensive O(N*M) on long clips.
AUDIO_PAIR_WORKERS    = 0       # 0 = auto; audio pair-eval is CPU-only, so use a few workers.
AUDIO_PAIR_WORKERS_AUTO_MAX = 6  # cap auto worker count to avoid memory blowups on large pair sets.
AUDIO_MIN_BITCOUNT    = 3       # drop low-information hashes.
AUDIO_MAX_BITCOUNT    = 28      # drop low-information hashes.
AUDIO_MIN_FILTERED_FRAMES = 15  # skip clips with too few usable fingerprints.
AUDIO_MIN_UNIQUE_RATIO = 0.05   # skip clips dominated by repetitive hashes.
AUDIO_DURATION_RATIO_MIN = 0.10 # skip pair if min/max duration ratio is below this.
AUDIO_MIN_HASHSET_INTERSECT_RATIO = 0.08  # coarse gate on shared unique hashes (faster + fewer random pairs).
# Playback-speed drift tolerance (consumer camcorder vs pro deck transfers).
AUDIO_SPEED_RATIO_MIN = 0.881
AUDIO_SPEED_RATIO_MAX = 1.041
AUDIO_SPEED_STEPS     = 13
AUDIO_MAX_CANDIDATES_PER_FRAME = 2000  # downsample overly-colliding hashes instead of skipping.
# Rescue true long overlaps when offset peak is ambiguous (repetitive audio can split votes).
AUDIO_LONG_OVERLAP_OVERRIDE_S = 380.0      # seconds of strict contiguous overlap to bypass peak-dominance gate.
AUDIO_LONG_OVERLAP_VOTE_MULT  = 1.0        # strict votes must be at least this x dynamic min-votes.
AUDIO_MUTUAL_OVERLAP_RATIO_MIN = 0.55      # require overlap support on both A/B timelines, not one-sided only.

# Timeline video fingerprints (offset voting)
TIMELINE_STEP_S         = 1.0   # sampling interval (s); lower = more accurate, slower.
TIMELINE_HAMMING_THRESH = 16    # loose per-frame threshold for offset voting.
TIMELINE_STRICT_HAMMING_THRESH = 13  # strict threshold for contiguous verification.
TIMELINE_BIN_S          = 1.0   # offset histogram bin width.
TIMELINE_MIN_VOTES      = 50    # minimum loose votes in best bin.
TIMELINE_MIN_VOTE_FRACTION = 0.03  # dynamic min votes relative to shorter sequence length.
TIMELINE_MIN_OVERLAP_S  = 120.0 # required loose contiguous overlap length (s); capped per pair for short clips.
TIMELINE_STRICT_MIN_OVERLAP_S = 95.0  # strict contiguous overlap gate (also capped per pair for short clips).
TIMELINE_PEAK_RATIO_MIN = 1.15  # best bin votes must dominate second-best by this ratio.
TIMELINE_PEAK_MARGIN    = 1     # and by at least this many votes.
TIMELINE_LSH_CHUNKS     = 8    # more chunks = fewer collisions, potentially fewer candidates.
TIMELINE_BRUTE_MAX      = 15_000_000     # brute-force if pair size <= this.
TIMELINE_MAX_CANDIDATES_PER_FRAME = 1500  # downsample huge LSH candidate sets instead of skipping.
# Speed-ratio search (consumer/pro playback drift). Use explicit toggle.
TIMELINE_ENABLE_SPEED_SWEEP = False  # if False, timeline uses fixed ratio only.
TIMELINE_SPEED_RATIO_FIXED = 1.0
TIMELINE_SPEED_RATIO_MIN = 0.997
TIMELINE_SPEED_RATIO_MAX = 1.003
TIMELINE_SPEED_STEPS     = 7
TIMELINE_LONG_OVERLAP_OVERRIDE_S = 139.7  # accept very long strict overlap even if peak is split.
TIMELINE_LONG_OVERLAP_VOTE_MULT  = 1.0
TIMELINE_MIN_BITCOUNT   = 6     # filter low-information hashes (black/static).
TIMELINE_MAX_BITCOUNT   = 58     # filter overexposed/flat hashes.
TIMELINE_MIN_FILTERED_FRAMES = 30  # skip clips with too few usable timeline hashes.
TIMELINE_MIN_UNIQUE_RATIO = 0.05   # skip clips dominated by repetitive timeline hashes.
TIMELINE_DURATION_RATIO_MIN = 0.10 # min/max duration sanity gate for timeline candidates.
TIMELINE_PAIR_WORKERS   = 0     # 0 = auto (cpu_count-2). Use 1 to disable multiprocessing.
TIMELINE_POSTFIT_ENABLE = True  # refine accepted timeline pairs with drift fit + segment extraction.
TIMELINE_POSTFIT_MAX_MATCHES = 250_000  # cap detailed match points per pair to bound CPU/memory.
TIMELINE_POSTFIT_SEED_GAP_S = 60.0  # small fixed merge before gaussian smoothing creates the seed mask.
TIMELINE_POSTFIT_GAUSS_SIGMA_S = 60.0  # Broad smoothing to bridge long noisy valleys between true segments.
TIMELINE_POSTFIT_GAUSS_SEED_BLEND = 0.0  # 0=only evidence, 1=only seed prior.
TIMELINE_POSTFIT_GAUSS_SCORE_MIN = 0.02  # Lower threshold for continuity; raise (~0.03-0.05) to be stricter.
TIMELINE_POSTFIT_GAUSS_RAW_CLAMP_MIN = 0.04  # Clamp final segment ends to bins with at least this raw evidence.
TIMELINE_POSTFIT_LOCAL_SEARCH_TOL_S = 18.0  # Allow local time wobble around the fitted line when building dense support.
TIMELINE_POSTFIT_ALT_MAX_LINES = 8  # Probe a few strong secondary offset lines for piecewise overlaps.
TIMELINE_POSTFIT_ALT_OFFSET_SEP_S = 5.0  # Ignore alternative lines that are effectively the same offset regime.
TIMELINE_POSTFIT_ALT_MIN_STRICT_S = 90.0  # Secondary line must contribute meaningful strict overlap.
TIMELINE_POSTFIT_ALT_MIN_ADDED_S = 45.0  # Secondary line must add this much new A-side coverage.
TIMELINE_POSTFIT_ALT_MAX_B_OVERLAP_FRAC = 0.20  # Reject secondary lines that mostly re-explain the same B region.

# Contiguous-run tolerance for overlap estimation.
# Higher values are more tolerant to dropped/noisy frames but may raise false links if too high.
AUDIO_RUN_GAP_MULT = 3.0
TIMELINE_RUN_GAP_MULT = 4.21

# Consolidated timeline-coverage estimate knobs (reporting only; does not affect match detection).
# For each file_b, coverage intervals are merged if the gap is <= gap_tol_s, where:
#   gap_tol_s = clamp(TIMELINE_COVERAGE_BRIDGE_FRAC_OF_B * duration_b_s,
#                     TIMELINE_COVERAGE_BRIDGE_MIN_S,
#                     TIMELINE_COVERAGE_BRIDGE_MAX_S)
# This lets us treat short "holes" between nearby matched sections as continuous coverage.
TIMELINE_COVERAGE_BRIDGE_MIN_S = 90.0   # floor on bridge tolerance, even for short file_b clips.
TIMELINE_COVERAGE_BRIDGE_FRAC_OF_B = 0.20  # main scaler: allow bridging up to 20% of file_b duration.
TIMELINE_COVERAGE_BRIDGE_MAX_S = 900.0  # cap on bridge tolerance for very long file_b clips.
TIMELINE_HASH_EDGE_TRIM_MIN_S = 20.0  # infer trim from timeline-hash support only if edge gap is at least this long.
# Coverage labeling/flags:
# Treat as "fully covered" if either:
# - coverage percent is at least this threshold, OR
# - unmatched tail/head leftovers are at most this many seconds.
TIMELINE_COVERAGE_FULL_MIN_PCT = 97
TIMELINE_COVERAGE_FULL_MAX_MISSING_S = 10.0
TIMELINE_COVERAGE_MOSTLY_MIN_PCT = 94.0
# Create remux-planning rows only for unmatched A-side unique segments at or above
# this duration. Shorter leftovers are usually not worth preserving as standalone clips.
REMUX_PLAN_MIN_UNIQUE_SEGMENT_S = 30.0
REMUX_PLAN_SHORT_MIN_UNIQUE_SEGMENT_S = 5.0
# Exclude long internal dead sections (typically black + near-silent tape gaps)
# from coverage denominators. Derived from long gaps in cached audio fingerprints.
TIMELINE_INTERNAL_DEAD_ENABLE = True
TIMELINE_INTERNAL_DEAD_AUDIO_GAP_MIN_S = 5.0
TIMELINE_INTERNAL_DEAD_EDGE_GUARD_S = 30.0
TIMELINE_INTERNAL_DEAD_VISUAL_SAMPLE_COUNT = 3  # start / middle / end sparse frame checks per candidate gap.
TIMELINE_INTERNAL_DEAD_VISUAL_FRAME_W = 320
TIMELINE_INTERNAL_DEAD_VISUAL_FRAME_H = 240
TIMELINE_INTERNAL_DEAD_BLACK_MEAN_MAX = 18.0  # near-black frame brightness threshold.
TIMELINE_INTERNAL_DEAD_BLACK_STD_MAX = 18.0  # near-black frame variation threshold.
TIMELINE_INTERNAL_DEAD_NOISE_SAT_MAX = 35.0  # tape snow is usually near-monochrome.
TIMELINE_INTERNAL_DEAD_NOISE_STD_MIN = 20.0  # tape snow still has visible luminance variation.
TIMELINE_INTERNAL_DEAD_NOISE_NEIGHBOR_CORR_MAX = 0.35  # random noise has weak pixel-to-pixel correlation.
TIMELINE_INTERNAL_DEAD_STRIPED_SAT_MAX = 12.0  # monochrome striped tape static has very low saturation.
TIMELINE_INTERNAL_DEAD_STRIPED_STD_MIN = 25.0  # but still carries substantial luminance variation.
TIMELINE_INTERNAL_DEAD_STRIPED_CORR_HIGH_MIN = 0.55  # one axis keeps noticeable line continuity.
TIMELINE_INTERNAL_DEAD_STRIPED_CORR_LOW_MAX = 0.35  # the orthogonal axis remains weakly correlated.
TIMELINE_INTERNAL_DEAD_STRIPED_ANISOTROPY_MIN = 0.40  # require a strong directional imbalance to avoid live footage.
TIMELINE_INTERNAL_DEAD_CACHE_VERSION = 2
# Targeted reconciliation for anchor-full<->full vs timeline-partial conflicts.
# We do not blindly trust anchors. When timeline placement looks too rigid, we
# optionally recover extra A-side coverage from cached timeline hashes, without
# expanding B-side coverage semantics.
TIMELINE_GAP_VERIFY_ENABLE = True
TIMELINE_GAP_VERIFY_MIN_GAP_S = 10.0      # only probe substantial uncovered gaps.
TIMELINE_GAP_VERIFY_PROBES_PER_GAP = 3    # evenly spaced probes per uncovered gap.
TIMELINE_GAP_VERIFY_SEARCH_RADIUS_S = 4.0 # search near predicted B time to absorb seek/drift jitter.
TIMELINE_GAP_VERIFY_SEARCH_STEP_S = 1.0   # B-side search step within the local window.
TIMELINE_GAP_VERIFY_SCORE_MIN = 0.84      # frame-descriptor similarity needed to treat a probe as matched.
TIMELINE_GAP_VERIFY_MIN_PASS_FRACTION = 0.67  # fraction of probes in a gap that must pass.
TIMELINE_GAP_VERIFY_MAX_ROWS = 4          # cap slow pair-level verification during consolidation.
REMUX_BORDERLINE_SEARCH_STEP_S = 1.0
REMUX_BORDERLINE_REFINE_RADIUS_S = 4.0
REMUX_BORDERLINE_REFINE_STEP_S = 0.5
REMUX_BORDERLINE_PROBE_COUNT = 3
REMUX_BORDERLINE_SCORE_MIN = 0.50
REMUX_BORDERLINE_SCORE_MARGIN = 0.05
REMUX_BORDERLINE_MAX_SEGMENT_S = 30.0
# Approximate self-repeat detection for file_a unique-content preservation.
# Later repeated playback in file_a is treated as redundant when estimating
# whether unique content from A is preserved somewhere in B.
TIMELINE_A_SELF_REPEAT_ENABLE = True
TIMELINE_A_SELF_REPEAT_MIN_OFFSET_S = 20.0
TIMELINE_A_SELF_REPEAT_MIN_SEGMENT_S = 30.0
TIMELINE_A_SELF_REPEAT_MIN_BIN_VOTES = 18
TIMELINE_A_SELF_REPEAT_BIN_NEIGHBOR_BINS = 1
# Self-repeat matching can be looser than cross-file matching.
TIMELINE_A_SELF_REPEAT_HAMMING_THRESH = 20
# Trigger only when most of A is already covered and leftover edge gap is suspicious.
TIMELINE_A_SELF_REPEAT_TRIGGER_MIN_COVERAGE_PCT = 70.0
# Downsample very long timeline sequences for self-repeat detection to bound runtime.
TIMELINE_A_SELF_REPEAT_MAX_SEQ_POINTS = 1800
TIMELINE_A_SELF_REPEAT_CACHE_VERSION = 1
# If both A and B have unresolved edge gaps (start/end) on a strong match, credit
# the shared edge gaps as unresolved common content (timeline under-detection),
# not A-unique loss.
TIMELINE_A_COMMON_EDGE_RECOVERY_ENABLE = True
TIMELINE_A_COMMON_EDGE_RECOVERY_MIN_CONF = 90.0
TIMELINE_A_COMMON_EDGE_RECOVERY_FULL_IF_RESIDUAL_LE_S = 90.0

# Camcorder on-screen timestamp OCR scan (optional).
# This is independent of dedupe matching and can be run standalone or with other scans.
TIMESTAMP_SCAN_STEP_S = 9.0     # sample every N seconds across trimmed video.
TIMESTAMP_SCAN_FRAME_W = 768      # decode width before ROI extraction.
TIMESTAMP_SCAN_FRAME_H = 576      # decode height before ROI extraction.
TIMESTAMP_SCAN_WORKERS = 0        # CPU OCR workers for timestamp pipeline (I/O stage is always 1 sequential reader).
TIMESTAMP_SCAN_WORKERS_AUTO_MAX = 16  # cap auto CPU workers to avoid excessive memory pressure.
TIMESTAMP_OCR_BATCH_FRAMES = 0     # 0 = auto from inflight budget; higher = less overhead, more memory.
TIMESTAMP_OCR_MAX_INFLIGHT_BATCHES = 0  # 0 = auto (2x workers) to bound queued-frame memory.
TIMESTAMP_PROGRESS_HEARTBEAT_S = 20.0  # concise status heartbeat interval for timestamp pipeline.
TIMESTAMP_PROGRESS_FILE_TICK = 5      # print additional read progress every N files per stage.
TIMESTAMP_YEAR_MIN = 1980         # clamp parsed years to plausible camcorder range.
TIMESTAMP_YEAR_MAX = 2035
TIMESTAMP_MIN_REPEAT_FOR_ROBUST = 3  # prefer month-year values seen at least this many times.
TIMESTAMP_MONTH_ONLY_INFER_NEARBY_S = 1800.0  # infer year for month-only OCR hits from nearby full-date hits.
TIMESTAMP_EDGE_SINGLETON_MAX_MONTH_JUMP = 3  # allow a single edge month to extend the range by up to this many months.
TIMESTAMP_SUMMARY_CLUSTER_MAX_GAP_MONTHS = 2  # split sparse OCR month-years into clusters if separated by larger gaps.
TIMESTAMP_SUMMARY_MIN_CLUSTER_SHARE = 0.35  # keep a distant month-year cluster only if it has a meaningful share of support.
TIMESTAMP_SUMMARY_MIN_DISTINCT_MONTHS_FOR_ALT_CLUSTER = 2  # keep distant clusters with multiple corroborating months.
TIMESTAMP_SUMMARY_MIN_EVENT_SPAN_S_FOR_ALT_CLUSTER = 120.0  # keep distant single-month clusters only if they recur over a meaningful span.
TIMESTAMP_SUMMARY_VERSION = 4  # bump when timestamp candidate summarization logic changes without requiring rescans.
TIMESTAMP_CACHE_VERSION = 9       # bump when OCR / ROI / timestamp parsing logic changes.
TIMESTAMP_BURST_ENABLE = True     # after coarse pass, densify locally around text hits.
TIMESTAMP_BURST_WINDOW_S = 3.0    # scan this much before/after each coarse hit.
TIMESTAMP_BURST_STEP_S = 1.0      # local dense sampling interval in seconds.
TIMESTAMP_BURST_MAX_WINDOWS = 120 # cap local windows per file to bound runtime.
TIMESTAMP_BURST_MERGE_GAP_S = 12.0  # merge nearby burst windows to avoid lots of tiny FFmpeg seeks.
TIMESTAMP_BURST_DRAIN_EVERY_WINDOWS = 4  # let several burst windows queue before forcing a drain.

TIMESTAMP_SUMMARY_FIELDS = (
    "osd_month_year_start",
    "osd_month_year_end",
    "osd_month_year_first_in_video",
    "osd_month_year_last_in_video",
    "osd_month_year_span_months",
    "osd_out_of_order_in_video",
    "osd_unique_month_year_count",
    "osd_top_month_year_counts",
)
