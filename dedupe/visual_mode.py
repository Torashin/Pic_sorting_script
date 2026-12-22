"""Find duplicates by picture: anchors, legacy average hashes, or both."""

from __future__ import annotations

import concurrent.futures
import contextlib
import os
import time
from dataclasses import dataclass

import cv2
import faiss
import numpy as np
import pandas as pd

from dedupe.hash_store import VideoHashStore
from dedupe.hashing import hex_to_vec
from dedupe.pair_match import effective_duration_ratio_min, order_pair
from dedupe.progress import eta_text, percent, print_cache_plan
from dedupe.scan_config import ScanRun
from dedupe.scan_report import write_report
from dedupe.settings import (
    ANCHOR_STEP_S,
    ANCHOR_WINDOW_S,
    ANCHOR_WORKERS,
    CACHE_AUTOSAVE_SECONDS,
    DURATION_RATIO_MIN,
    MAX_WORKERS,
)
from dedupe.text import format_duration_auto
from dedupe.visual_score import COLUMNS, VisualFile, score_pair


@dataclass
class VisualConfig:
    mode: str
    faiss_threshold: float
    align_threshold: float
    align_offset_limit_s: float
    top_k: int
    use_gpu: bool


@contextlib.contextmanager
def _cancel_on_interrupt(pool: concurrent.futures.ThreadPoolExecutor):
    """On Ctrl+C, drop the queued files and keep what has been computed."""
    try:
        yield
    except KeyboardInterrupt:
        pool.shutdown(wait=False, cancel_futures=True)
        VideoHashStore().save_if_dirty()
        raise


def _process_video(task: tuple[str, int], run: ScanRun, *, need_legacy: bool) -> VisualFile | None:
    """Read one file's duration and size, plus its legacy hashes when the mode needs them."""
    path, fid = task
    try:
        cap = cv2.VideoCapture(path)
        if not cap.isOpened():
            run.skip_file(path, "cannot open the video")
            return None
        fps = cap.get(cv2.CAP_PROP_FPS) or 30.0
        cnt = cap.get(cv2.CAP_PROP_FRAME_COUNT) or 1
        cap.release()
        size = os.path.getsize(path)
        avg_hex, seq = VideoHashStore().get(path) if need_legacy else (None, None)
        return VisualFile(path, fid, size, cnt / fps, avg_hex, seq)
    except Exception as e:
        run.skip_file(path, e)
        return None


def _load_files(run: ScanRun, need_legacy: bool) -> list[VisualFile]:
    tasks = run.tasks
    total = len(tasks)
    tick = max(1, total // 10)
    print(f"[stage] metadata scan - need_legacy={need_legacy} - {total} file(s)")
    t0 = time.time()
    files = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool, _cancel_on_interrupt(pool):
        # Keep file order: matching and report order must not depend on which file finishes first.
        results = pool.map(lambda t: _process_video(t, run, need_legacy=need_legacy), tasks)
        for done, found in enumerate(results, 1):
            if found:
                files.append(found)
            if done % tick == 0 or done == total:
                print(f"[progress] metadata {done}/{total} ({percent(done, total)}%) - "
                      f"{format_duration_auto(time.time() - t0)} elapsed", flush=True)
    return files


def _precompute_anchors(files: list[VisualFile], run: ScanRun) -> tuple[list[VisualFile], dict[int, dict]]:
    """Return the files whose anchors could be read, and their anchors by index."""
    vhs = VideoHashStore()
    paths = [f.path for f in files]
    total = len(paths)
    print(f"[stage] inspecting anchors cache for {total} file(s)", flush=True)
    to_compute = print_cache_plan(
        "anchors",
        paths,
        lambda p: vhs.inspect_anchor_cache(p, window_s=ANCHOR_WINDOW_S, step_s=ANCHOR_STEP_S),
    )
    print(f"[stage] anchors precompute - {total} file(s) ({to_compute} to compute)", flush=True)
    t0 = time.time()
    next_save_t = t0 + float(CACHE_AUTOSAVE_SECONDS)
    anchors: dict[int, dict] = {}

    def build(path):
        return vhs.get_anchors(path, window_s=ANCHOR_WINDOW_S, step_s=ANCHOR_STEP_S)[0]

    with concurrent.futures.ThreadPoolExecutor(max_workers=ANCHOR_WORKERS) as pool, _cancel_on_interrupt(pool):
        futures = {pool.submit(build, p): idx for idx, p in enumerate(paths)}
        done_count = 0
        last_print = 0.0
        pending = set(futures)
        while pending:
            # Wait up to 10s for completions, so a heartbeat still prints.
            done, pending = concurrent.futures.wait(pending, timeout=10.0,
                                                    return_when=concurrent.futures.FIRST_COMPLETED)
            for fut in done:
                try:
                    anchors[futures[fut]] = fut.result()
                except (RuntimeError, OSError) as e:
                    run.skip_file(paths[futures[fut]], e)
                done_count += 1
            now = time.time()
            if now >= next_save_t:
                vhs.save_if_dirty()
                next_save_t = now + float(CACHE_AUTOSAVE_SECONDS)
            if (now - last_print) >= 10.0 or not pending:
                avg = ((now - t0) / done_count) if done_count else 0.0
                print(f"[progress] anchors {done_count}/{total} ({percent(done_count, total)}%) - "
                      f"{eta_text(done_count, total, now - t0)} - ~{format_duration_auto(avg)}/file",
                      flush=True)
                last_print = now
    vhs.save_if_dirty()
    read = sorted(anchors)
    return [files[i] for i in read], {new: anchors[old] for new, old in enumerate(read)}


def _all_pairs(files: list[VisualFile], run: ScanRun) -> set[tuple[int, int]]:
    """Every pair that passes a very cheap duration gate (anchors mode)."""
    folder_ids = [f.fid for f in files]
    paths = [f.path for f in files]
    pairs = set()
    for i in range(len(files)):
        for j in range(i + 1, len(files)):
            if run.is_same_file(paths[i], paths[j]):
                continue
            if not run.self_compare and folder_ids[i] == folder_ids[j]:
                continue
            longer = max(files[i].duration, files[j].duration)
            shorter = min(files[i].duration, files[j].duration)
            if longer <= 0 or shorter / longer < effective_duration_ratio_min(shorter, DURATION_RATIO_MIN):
                continue
            pairs.add(order_pair(i, j, folder_ids, paths, run.prefer_folder))
    print(f"[find_video_duplicates] (anchors) {len(pairs)} candidate pairs (no FAISS)", flush=True)
    return pairs


def _neighbours(files: list[VisualFile], self_compare: bool, cfg: VisualConfig):
    """
    Yield (i, j, distance) for each file's nearest average hashes. Without
    self-compare only other folders are searched, so look-alikes in a file's own
    folder cannot crowd out its match.
    """
    if not files:
        return
    mat = np.stack([hex_to_vec(f.avg_hex) for f in files]).astype("float32")
    everyone = list(range(len(files)))
    if self_compare:
        searches = [(everyone, everyone)]
    else:
        searches = [
            ([i for i in everyone if files[i].fid == fid], [i for i in everyone if files[i].fid != fid])
            for fid in sorted({f.fid for f in files})
        ]
    for queries, targets in searches:
        if not targets:
            continue
        index = faiss.IndexFlatL2(mat.shape[1])
        if cfg.use_gpu and hasattr(faiss, "StandardGpuResources"):  # absent from faiss-cpu
            res = faiss.StandardGpuResources()
            index = faiss.index_cpu_to_gpu(res, 0, index)
        index.add(mat[targets])
        D, I = index.search(mat[queries], min(cfg.top_k + 1, len(targets)))
        for i, drow, idxrow in zip(queries, D, I):
            for dist, k in zip(drow, idxrow):
                yield i, targets[k], float(dist)


def _faiss_pairs(files: list[VisualFile], run: ScanRun, cfg: VisualConfig):
    """Shortlist pairs whose legacy average hashes are close: (pairs, distance by index pair)."""
    print(f"[stage] FAISS shortlist (legacy avg hash) - {len(files)} vector(s)")
    folder_ids = [f.fid for f in files]
    paths = [f.path for f in files]
    pairs = set()
    distances = {}
    for i, j, dist in _neighbours(files, run.self_compare, cfg):
        if i == j:
            continue
        distances[(i, j)] = dist
        if run.is_same_file(paths[i], paths[j]) or dist > cfg.faiss_threshold:
            continue
        pairs.add(order_pair(i, j, folder_ids, paths, run.prefer_folder))
    print("[find_video_duplicates] FAISS search done", flush=True)
    print(f"[find_video_duplicates] {len(pairs)} candidate pairs", flush=True)
    return pairs, distances


def _evaluate(files: list[VisualFile], pairs, distances: dict, anchors: dict, cfg: VisualConfig) -> list[dict]:
    total = len(pairs)
    tick = max(1, total // 10)
    print(f"[stage] evaluating candidates - {total} pair(s)")
    t0 = last_status_t = time.time()
    rows: list[dict] = []
    seen: set[tuple[str, str]] = set()
    for n, (i, j) in enumerate(sorted(pairs), 1):
        key = (files[i].path, files[j].path)
        if key in seen:
            continue
        seen.add(key)
        row = score_pair(
            files[i],
            files[j],
            mode=cfg.mode,
            anchors=(anchors[i], anchors[j]) if anchors else None,
            faiss_distance=distances.get((i, j), distances.get((j, i))),
            align_threshold=cfg.align_threshold,
            align_offset_limit_s=cfg.align_offset_limit_s,
        )
        if row:
            rows.append(row)
        now = time.time()
        if n % tick == 0 or n == total or (now - last_status_t) >= 10.0:
            print(f"[progress] evaluate {n}/{total} ({percent(n, total)}%) - {eta_text(n, total, now - t0)}"
                  f" - accepted {len(rows)} ({100.0 * len(rows) / n:.1f}%)", flush=True)
            last_status_t = now
    return rows


def run_visual(run: ScanRun, cfg: VisualConfig) -> pd.DataFrame:
    files = _load_files(run, need_legacy=cfg.mode in ("legacy", "both"))
    anchors = {}
    if cfg.mode in ("anchors", "both"):
        files, anchors = _precompute_anchors(files, run)
    if cfg.mode == "anchors":
        pairs, distances = _all_pairs(files, run), {}
    else:
        pairs, distances = _faiss_pairs(files, run, cfg)
    rows = _evaluate(files, pairs, distances, anchors, cfg)
    columns = COLUMNS.get(cfg.mode, COLUMNS["both"])
    df = pd.DataFrame([{k: r.get(k) for k in columns} for r in rows], columns=columns)
    return write_report(df, run)
