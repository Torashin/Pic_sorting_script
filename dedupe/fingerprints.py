"""What the audio and timeline scans share: loading one fingerprint per file."""

from __future__ import annotations

import os
import time
from collections import Counter

from audio_processing import ffprobe_duration_seconds
from dedupe.progress import eta_text, miss_reason, percent, print_cache_plan, reasons_text
from dedupe.scan_config import ScanRun
from dedupe.settings import CACHE_AUTOSAVE_SECONDS


def media_entry(path: str, fid: int, seq: list) -> dict:
    """The part of a scan entry that does not depend on the kind of fingerprint."""
    try:
        duration = float(ffprobe_duration_seconds(path))
    except Exception:
        duration = 0.0
    try:
        size = os.path.getsize(path)
    except Exception:
        size = 0
    return {"path": path, "fid": fid, "duration": duration, "size": size, "seq": seq, "seq_len": len(seq)}


def pair_cells(a: dict, b: dict) -> dict:
    """The report columns that describe the two files of a pair."""
    return {
        "file_a": a["path"],
        "file_b": b["path"],
        "duration_a (s)": round(a["duration"], 1),
        "duration_b (s)": round(b["duration"], 1),
        "size_a (MB)": round(a["size"] / (1024 * 1024), 2),
        "size_b (MB)": round(b["size"] / (1024 * 1024), 2),
    }


def load_entries(run: ScanRun, label: str, *, vhs, inspect, read, build) -> list[dict]:
    """
    Read every file's fingerprint and turn it into a scan entry.
    read(path) returns (cache state, data); build(path, fid, data) returns the entry.
    A file that cannot be read is skipped and listed in the report.
    """
    total = len(run.tasks)
    print(f"[stage] inspecting {label} cache for {total} file(s)", flush=True)
    to_compute = print_cache_plan(label, [path for path, _fid in run.tasks], inspect)
    print(f"[stage] loading metadata + {label} fingerprints for {total} file(s) ({to_compute} to compute)",
          flush=True)
    entries: list[dict] = []
    tick = max(1, total // 10)
    t0 = last_status_t = time.time()
    next_save_t = t0 + float(CACHE_AUTOSAVE_SECONDS)
    hits = 0
    reasons: Counter = Counter()
    for done, (path, fid) in enumerate(run.tasks, 1):
        try:
            state, data = read(path)
        except (RuntimeError, OSError) as e:
            run.skip_file(path, e)
            continue
        if state.get("cache_hit"):
            hits += 1
        else:
            reasons[miss_reason(state)] += 1
        entries.append(build(path, fid, data))
        now = time.time()
        if done % tick == 0 or done == total or (now - last_status_t) >= 10.0:
            print(f"[progress] {label} fingerprints {done}/{total} ({percent(done, total)}%) - "
                  f"{eta_text(done, total, now - t0)}", flush=True)
            last_status_t = now
        if now >= next_save_t:
            vhs.save_if_dirty()
            next_save_t = now + float(CACHE_AUTOSAVE_SECONDS)

    print(f"[{label}-cache] actual: hits={hits}, rebuilt={len(entries) - hits}", flush=True)
    if reasons:
        print(f"[{label}-cache] rebuild reasons: {reasons_text(reasons)}", flush=True)
    # Persist rebuilt fingerprints before the long pair-evaluation stage.
    vhs.save_if_dirty()
    return entries
