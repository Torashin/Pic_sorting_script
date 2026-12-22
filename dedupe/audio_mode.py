"""Find duplicates by matching audio fingerprints."""

from __future__ import annotations

import os
import time
from collections import Counter

import pandas as pd

from audio_processing import ffprobe_duration_seconds
from dedupe.hash_store import VideoHashStore
from dedupe.hashing import filter_hash_seq
from dedupe.pair_eval import iter_pair_results
from dedupe.pairs import build_pairs
from dedupe.progress import eta_text, miss_reason, percent, print_cache_plan, reasons_text
from dedupe.scan_config import AudioConfig, ScanRun
from dedupe.scan_report import Sheet, write_report
from dedupe.settings import (
    AUDIO_HOP_S,
    AUDIO_N_BANDS,
    AUDIO_PAIR_WORKERS,
    AUDIO_PAIR_WORKERS_AUTO_MAX,
    CACHE_AUTOSAVE_SECONDS,
)

COLUMNS = [
    "file_a", "file_b",
    "duration_a (s)", "duration_b (s)",
    "size_a (MB)", "size_b (MB)",
    "audio_offset_s", "audio_votes", "audio_overlap_s",
    "audio_seq_a", "audio_seq_b",
    "audio_unique_ratio_a", "audio_unique_ratio_b",
]


def _resolve_workers(cfg: AudioConfig) -> int:
    workers = AUDIO_PAIR_WORKERS if cfg.pair_workers is None else cfg.pair_workers
    if workers <= 0:
        auto_workers = max(1, (os.cpu_count() or 1) - 1)
        workers = min(auto_workers, max(1, int(AUDIO_PAIR_WORKERS_AUTO_MAX)))
    return 1 if cfg.debug_pairs else workers


def _load_entry(path: str, fid: int, audio_data: list, cfg: AudioConfig, low_info: list) -> dict:
    try:
        duration = float(ffprobe_duration_seconds(path))
    except Exception:
        duration = 0.0
    try:
        size = os.path.getsize(path)
    except Exception:
        size = 0
    seq = filter_hash_seq(
        audio_data,
        min_bitcount=cfg.min_bitcount,
        max_bitcount=cfg.max_bitcount,
        collapse_runs=True,
    )
    hash_set = {h for _t, h in seq}
    unique_ratio = float(len(hash_set) / max(1, len(seq))) if seq else 0.0
    if seq and (len(seq) < cfg.min_filtered_frames or unique_ratio < cfg.min_unique_ratio):
        low_info.append([path, len(seq), round(unique_ratio, 3)])
        seq = []
    return {
        "path": path,
        "fid": fid,
        "duration": duration,
        "size": size,
        "seq": seq,
        "seq_len": len(seq),
        "hash_set": hash_set,
        "audio_unique_ratio": unique_ratio,
    }


def _load_entries(run: ScanRun, cfg: AudioConfig, debug_paths: set[str]):
    """Return (entries, files without audio, low-information files)."""
    vhs = VideoHashStore()
    entries: list[dict] = []
    no_audio: list[list] = []
    low_info: list[list] = []
    total = len(run.tasks)
    print(f"[stage] inspecting audio cache for {total} file(s)", flush=True)
    to_compute = print_cache_plan(
        "audio",
        [path for path, _fid in run.tasks],
        lambda path: vhs.inspect_audio_fingerprint_cache(path, rms_thresh_db=cfg.rms_thresh_db),
    )
    print(f"[stage] loading metadata + audio fingerprints for {total} file(s) ({to_compute} to compute)", flush=True)
    tick = max(1, total // 10)
    t0 = last_status_t = time.time()
    next_save_t = t0 + float(CACHE_AUTOSAVE_SECONDS)
    hits = 0
    reasons: Counter = Counter()
    for done, (path, fid) in enumerate(run.tasks, 1):
        try:
            audio = vhs.get_audio_fingerprint(path, rms_thresh_db=cfg.rms_thresh_db)
        except (RuntimeError, OSError) as e:
            run.skip_file(path, e)
            continue
        if audio.get("cache_hit"):
            hits += 1
        else:
            reasons[miss_reason(audio)] += 1
        if not audio["data"]:
            no_audio.append([path])
        entries.append(_load_entry(path, fid, audio["data"], cfg, low_info))
        now = time.time()
        if done % tick == 0 or done == total or (now - last_status_t) >= 10.0:
            print(f"[progress] audio fingerprints {done}/{total} ({percent(done, total)}%) - "
                  f"{eta_text(done, total, now - t0)}", flush=True)
            last_status_t = now
        if now >= next_save_t:
            vhs.save_if_dirty()
            next_save_t = now + float(CACHE_AUTOSAVE_SECONDS)
        if os.path.normpath(path) in debug_paths and not entries[-1]["seq"]:
            print(f"[audio-debug] Empty audio fingerprints for {path}", flush=True)

    print(f"[audio-cache] actual: hits={hits}, rebuilt={len(entries) - hits}", flush=True)
    if reasons:
        print(f"[audio-cache] rebuild reasons: {reasons_text(reasons)}", flush=True)
    # Persist rebuilt fingerprints before the long pair-evaluation stage.
    vhs.save_if_dirty()
    if low_info:
        print(f"[audio] {len(low_info)} file(s) skipped due to low-information fingerprints.", flush=True)
    return entries, no_audio, low_info


def _row(a: dict, b: dict, offset_s: float | None, votes: int, overlap_s: float) -> dict:
    return {
        "file_a": a["path"],
        "file_b": b["path"],
        "duration_a (s)": round(a["duration"], 1),
        "duration_b (s)": round(b["duration"], 1),
        "size_a (MB)": round(a["size"] / (1024 * 1024), 2),
        "size_b (MB)": round(b["size"] / (1024 * 1024), 2),
        "audio_offset_s": round(float(offset_s or 0.0), 1),
        "audio_votes": int(votes),
        "audio_overlap_s": round(float(overlap_s), 1),
        "audio_seq_a": int(a["seq_len"]),
        "audio_seq_b": int(b["seq_len"]),
        "audio_unique_ratio_a": round(float(a["audio_unique_ratio"]), 3),
        "audio_unique_ratio_b": round(float(b["audio_unique_ratio"]), 3),
    }


def _evaluate(entries: list[dict], run: ScanRun, pairs: list, cfg: AudioConfig, workers: int, debug: set) -> list[dict]:
    params = cfg.matcher_params(
        total_bits=2 * AUDIO_N_BANDS - 1,
        hop_s=AUDIO_HOP_S,
        speeds=(cfg.speed_ratio_min, cfg.speed_ratio_max, cfg.speed_steps),
    )
    params["mutual_overlap_ratio_min"] = cfg.mutual_overlap_ratio_min
    params["rank_candidates"] = True
    total = len(pairs)
    tick = max(1, total // 10)
    chunksize = 8 if total <= 5_000 else 16 if total <= 20_000 else 32
    rows: list[dict] = []
    t0 = last_status_t = time.time()
    results = iter_pair_results("audio", pairs, entries, params, workers=workers, chunksize=chunksize)
    for n, ((i, j, ok, offset_s, votes, overlap_s), seconds) in enumerate(results, 1):
        a, b = entries[i], entries[j]
        if votes < 0:
            run.skipped_pairs.append([a["path"], b["path"]])
            continue
        if (a["path"], b["path"]) in debug:
            print(f"[audio-debug] {a['path']} | {b['path']} seqs={len(a['seq'])}/{len(b['seq'])} "
                  f"offset={offset_s} votes={votes} overlap_s={overlap_s} ok={ok}", flush=True)
        if ok:
            rows.append(_row(a, b, offset_s, votes, overlap_s))
        now = time.time()
        if n % tick == 0 or n == total or (now - last_status_t) >= 10.0:
            print(f"[progress] audio {n}/{total} ({percent(n, total)}%) - {eta_text(n, total, now - t0)}", flush=True)
            last_status_t = now
        elif seconds is not None and seconds > 8.0:
            print(f"[progress] audio {n}/{total} - slow pair {seconds:.1f}s - "
                  f"{eta_text(n, total, now - t0)}", flush=True)
    if run.skipped_pairs:
        print(f"[audio] memory-limited pairs skipped: {len(run.skipped_pairs)}", flush=True)
    return rows


def run_audio(run: ScanRun, cfg: AudioConfig) -> pd.DataFrame:
    debug: set[tuple[str, str]] = set()
    for a, b in cfg.debug_pairs or ():
        debug.add((os.path.normpath(a), os.path.normpath(b)))
        debug.add((os.path.normpath(b), os.path.normpath(a)))
    workers = _resolve_workers(cfg)
    print(f"[audio] pair workers: {workers}", flush=True)

    entries, no_audio, low_info = _load_entries(run, cfg, {a for a, _b in debug})
    pairs, skipped = build_pairs(
        entries,
        run,
        duration_ratio_min=cfg.duration_ratio_min,
        min_hashset_intersect_ratio=cfg.min_hashset_intersect_ratio,
    )
    print(f"[audio] candidate pairs: {len(pairs)} "
          f"(skipped empty={skipped['empty']}, ratio={skipped['ratio']}, hashset={skipped['hashset']}, "
          f"focus_a={skipped['focus_a']}, focus_b={skipped['focus_b']})", flush=True)
    rows = _evaluate(entries, run, pairs, cfg, workers, debug)
    df = pd.DataFrame(rows, columns=COLUMNS)
    return write_report(df, run, label="audio", sheets=(
        Sheet("No Audio", ["file_path"], sorted(no_audio), "file(s) have no audio; listed in 'No Audio' sheet."),
        Sheet("Low Audio Info", ["file_path", "usable_fingerprints", "unique_ratio"], sorted(low_info),
              "file(s) listed in 'Low Audio Info' sheet.", {"B": 22, "C": 14}),
    ))
