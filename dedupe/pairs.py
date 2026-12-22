"""Choose which pairs of fingerprinted files are worth comparing."""

from __future__ import annotations

from collections import Counter

from dedupe.pair_match import effective_duration_ratio_min, order_pair
from dedupe.scan_config import ScanRun
from dedupe.video_files import normalize_path


def focus_set(paths: list[str] | None, side: str, n_folders: int) -> set[str] | None:
    """Paths a two-folder scan is limited to on one side, or None for no limit."""
    if not paths or n_folders != 2:
        return None
    wanted = {normalize_path(p) for p in paths if isinstance(p, str) and p.strip()}
    print(f"[focus] limiting pair evaluation to {len(wanted)} {side} path(s)", flush=True)
    return wanted


def _outside_focus(a: dict, b: dict, fid: int, wanted: set[str] | None) -> bool:
    if wanted is None:
        return False
    for entry in (a, b):
        if int(entry["fid"]) == fid:
            return normalize_path(entry["path"]) not in wanted
    return True


def build_pairs(
    entries: list[dict],
    run: ScanRun,
    *,
    duration_ratio_min: float,
    min_hashset_intersect_ratio: float = 0.0,
) -> tuple[list[tuple[int, int]], Counter]:
    """Return (a, b) index pairs that pass the cheap gates, and counts of the skipped ones."""
    folder_ids = [e["fid"] for e in entries]
    paths = [e["path"] for e in entries]
    pairs: list[tuple[int, int]] = []
    skipped: Counter = Counter()
    for i in range(len(entries)):
        for j in range(i + 1, len(entries)):
            a, b = entries[i], entries[j]
            if not run.self_compare and folder_ids[i] == folder_ids[j]:
                continue
            if run.is_same_file(paths[i], paths[j]):
                continue
            if _outside_focus(a, b, 0, run.focus_a):
                skipped["focus_a"] += 1
                continue
            if _outside_focus(a, b, 1, run.focus_b):
                skipped["focus_b"] += 1
                continue
            if not a["seq"] or not b["seq"]:
                skipped["empty"] += 1
                continue
            longer = max(a["duration"], b["duration"])
            shorter = min(a["duration"], b["duration"])
            if longer <= 0 or shorter / longer < effective_duration_ratio_min(shorter, duration_ratio_min):
                skipped["ratio"] += 1
                continue
            if min_hashset_intersect_ratio > 0.0:
                small, big = sorted((a["hash_set"], b["hash_set"]), key=len)
                if small and len(small & big) / len(small) < float(min_hashset_intersect_ratio):
                    skipped["hashset"] += 1
                    continue
            pairs.append(order_pair(i, j, folder_ids, paths, run.prefer_folder))
    return pairs, skipped
