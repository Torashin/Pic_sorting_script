"""Find duplicates by matching full-length picture fingerprints."""

from __future__ import annotations

import os
import time
from collections import Counter

import pandas as pd

from audio_processing import ffprobe_duration_seconds
from dedupe.cpu import auto_worker_count
from dedupe.hash_store import VideoHashStore
from dedupe.hashing import bytes_to_int64, filter_hash_seq
from dedupe.pair_eval import iter_pair_results
from dedupe.pair_match import resolve_timeline_speed_search
from dedupe.pairs import build_pairs
from dedupe.progress import eta_text, miss_reason, percent, print_cache_plan, reasons_text
from dedupe.scan_config import ScanRun, TimelineConfig
from dedupe.scan_report import Sheet, write_report
from dedupe.settings import (
    CACHE_AUTOSAVE_SECONDS,
    TIMELINE_PAIR_WORKERS,
    TIMELINE_SPEED_RATIO_FIXED,
    TIMELINE_STEP_S,
)
from dedupe.timeline_rows import COLUMNS, TOTAL_BITS, TimelineScorer


def _resolve_workers(cfg: TimelineConfig) -> int:
    workers = TIMELINE_PAIR_WORKERS if cfg.pair_workers is None else cfg.pair_workers
    return workers if workers > 0 else auto_worker_count()


def _load_entry(path: str, fid: int, timeline: list, cfg: TimelineConfig, low_info: list) -> dict:
    try:
        duration = float(ffprobe_duration_seconds(path))
    except Exception:
        duration = 0.0
    try:
        size = os.path.getsize(path)
    except Exception:
        size = 0
    raw = [(t, bytes_to_int64(h)) for t, h in timeline]
    bounds = {"min_bitcount": cfg.min_bitcount, "max_bitcount": cfg.max_bitcount}
    # Match on the full timeline: collapsing runs under-estimates contiguous overlap on
    # repetitive footage. The collapsed view only judges how much information there is.
    seq = filter_hash_seq(raw, collapse_runs=False, **bounds)
    compact = filter_hash_seq(raw, collapse_runs=True, **bounds)
    unique_ratio = float(len({h for _t, h in compact}) / max(1, len(compact))) if compact else 0.0
    if seq and (len(compact) < cfg.min_filtered_frames or unique_ratio < cfg.min_unique_ratio):
        low_info.append([path, len(compact), round(unique_ratio, 3)])
        seq = []
    return {
        "path": path,
        "fid": fid,
        "duration": duration,
        "size": size,
        "seq": seq,
        "seq_len": len(seq),
        "timeline_unique_ratio": unique_ratio,
    }


def _load_entries(run: ScanRun, cfg: TimelineConfig):
    """Return (entries, files without hashes, low-information files)."""
    vhs = VideoHashStore()
    entries: list[dict] = []
    no_timeline: list[list] = []
    low_info: list[list] = []
    total = len(run.tasks)

    def inspect(path):
        return vhs.inspect_timeline_cache(path, step_s=TIMELINE_STEP_S)

    print(f"[stage] inspecting timeline cache for {total} file(s)", flush=True)
    to_compute = print_cache_plan("timeline", [path for path, _fid in run.tasks], inspect)
    print(f"[stage] loading metadata + timeline fingerprints for {total} file(s) ({to_compute} to compute)",
          flush=True)
    tick = max(1, total // 10)
    t0 = last_status_t = time.time()
    next_save_t = t0 + float(CACHE_AUTOSAVE_SECONDS)
    hits = 0
    reasons: Counter = Counter()
    for done, (path, fid) in enumerate(run.tasks, 1):
        try:
            state = inspect(path)
            timeline, _trim = vhs.get_timeline(path, step_s=TIMELINE_STEP_S)
        except (RuntimeError, OSError) as e:
            run.skip_file(path, e)
            continue
        if state.get("cache_hit"):
            hits += 1
        else:
            reasons[miss_reason(state)] += 1
        if not timeline:
            no_timeline.append([path])
        entries.append(_load_entry(path, fid, timeline, cfg, low_info))
        now = time.time()
        if now >= next_save_t:
            vhs.save_if_dirty()
            next_save_t = now + float(CACHE_AUTOSAVE_SECONDS)
        if done % tick == 0 or done == total or (now - last_status_t) >= 10.0:
            last_status_t = now
            print(f"[progress] timeline fingerprints {done}/{total} ({percent(done, total)}%) - "
                  f"{eta_text(done, total, now - t0)}", flush=True)

    print(f"[timeline-cache] actual: hits={hits}, rebuilt={len(entries) - hits}", flush=True)
    if reasons:
        print(f"[timeline-cache] rebuild reasons: {reasons_text(reasons)}", flush=True)
    vhs.save_if_dirty()
    if low_info:
        print(f"[timeline] {len(low_info)} file(s) skipped due to low-information fingerprints.", flush=True)
    return entries, no_timeline, low_info


def _speeds(cfg: TimelineConfig) -> tuple[float, float, int]:
    ratio_min, ratio_max, steps = resolve_timeline_speed_search(
        cfg.enable_speed_sweep,
        cfg.speed_ratio_min,
        cfg.speed_ratio_max,
        cfg.speed_steps,
        fixed_ratio=TIMELINE_SPEED_RATIO_FIXED,
    )
    if steps > 1:
        print(f"[timeline] speed sweep: on ({ratio_min:.3f}..{ratio_max:.3f}, steps={steps})", flush=True)
    else:
        print(f"[timeline] speed sweep: off (fixed={ratio_min:.3f})", flush=True)
    return ratio_min, ratio_max, steps


def _evaluate(entries: list[dict], run: ScanRun, pairs: list, cfg: TimelineConfig, workers: int) -> TimelineScorer:
    speeds = _speeds(cfg)
    params = cfg.matcher_params(total_bits=TOTAL_BITS, hop_s=TIMELINE_STEP_S, speeds=speeds)
    scorer = TimelineScorer(entries, cfg, speeds)
    total = len(pairs)
    tick = max(1, total // 10)
    chunksize = max(1, total // (workers * 8))
    t0 = last_status_t = time.time()
    results = iter_pair_results("timeline", pairs, entries, params, workers=workers, chunksize=chunksize)
    for n, (result, _seconds) in enumerate(results, 1):
        i, j, _ok, _offset_s, votes, _overlap_s = result
        if votes < 0:
            run.skipped_pairs.append([entries[i]["path"], entries[j]["path"]])
        scorer.add(*result)
        now = time.time()
        if n % tick == 0 or n == total or (now - last_status_t) >= 10.0:
            found = len(scorer.rows)
            print(f"[progress] timeline {n}/{total} ({percent(n, total)}%) - {eta_text(n, total, now - t0)}"
                  f" - accepted {found} ({100.0 * found / n:.1f}%)", flush=True)
            last_status_t = now
    if scorer.rescue_attempted > 0:
        print(f"[timeline] postfit rescue: accepted {scorer.rescue_accepted}/{scorer.rescue_attempted} "
              f"near-miss pair(s)", flush=True)
    if run.skipped_pairs:
        print(f"[timeline] memory-limited pairs skipped: {len(run.skipped_pairs)}", flush=True)
    return scorer


def run_timeline(run: ScanRun, cfg: TimelineConfig) -> pd.DataFrame:
    workers = _resolve_workers(cfg)
    print(f"[timeline] pair workers: {workers}", flush=True)
    entries, no_timeline, low_info = _load_entries(run, cfg)
    pairs, skipped = build_pairs(entries, run, duration_ratio_min=cfg.duration_ratio_min)
    print(f"[timeline] candidate pairs: {len(pairs)} "
          f"(skipped empty={skipped['empty']}, ratio={skipped['ratio']}, "
          f"focus={skipped['focus_b']}, focus_a={skipped['focus_a']})", flush=True)
    scorer = _evaluate(entries, run, pairs, cfg, workers)
    df = pd.DataFrame(scorer.rows, columns=COLUMNS)
    return write_report(df, run, label="timeline", sheets=(
        Sheet("No Timeline", ["file_path"], sorted(no_timeline),
              "file(s) have no timeline hashes; listed in 'No Timeline' sheet."),
        Sheet("Low Timeline Info", ["file_path", "usable_fingerprints", "unique_ratio"], sorted(low_info),
              "file(s) listed in 'Low Timeline Info' sheet.", {"B": 22, "C": 14}),
    ))
