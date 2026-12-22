"""Find videos and compare their paths."""

from __future__ import annotations

import os
from pathlib import Path

from dedupe.settings import EXTS


def _in_folder(path: str, folder: str) -> bool:
    try:
        path_norm = os.path.normcase(os.path.normpath(path))
        folder_norm = os.path.normcase(os.path.normpath(folder))
        if path_norm == folder_norm:
            return True
        return path_norm.startswith(folder_norm + os.path.sep)
    except Exception:
        return False


def canonicalize_pair(
    file_a: str,
    file_b: str,
    folder_a: str | None,
    folder_b: str | None,
) -> tuple[str, str]:
    """
    Canonicalize ordering of a pair. Prefer A/B folders when provided; fallback
    to stable lexicographic ordering (case-insensitive).
    """
    if folder_a and folder_b:
        if _in_folder(file_a, folder_a) and _in_folder(file_b, folder_b):
            return file_a, file_b
        if _in_folder(file_a, folder_b) and _in_folder(file_b, folder_a):
            return file_b, file_a
    elif folder_a:
        if _in_folder(file_a, folder_a) and not _in_folder(file_b, folder_a):
            return file_a, file_b
        if _in_folder(file_b, folder_a) and not _in_folder(file_a, folder_a):
            return file_b, file_a

    a_key = os.path.normcase(os.path.normpath(file_a))
    b_key = os.path.normcase(os.path.normpath(file_b))
    return (file_a, file_b) if a_key <= b_key else (file_b, file_a)


def list_videos_in_folder(folder: str) -> list[str]:
    from funcs import get_list_of_files  # local import avoids circularity
    all_files = get_list_of_files(folder)
    out = []
    for f in all_files:
        if Path(f).suffix.lower() in EXTS and '_gsdata_' not in f and not Path(f).name.startswith("._"):
            out.append(f)
    return sorted(out)


def normalize_path(path: str) -> str:
    return os.path.normcase(os.path.normpath(path))


def collect_video_tasks(directories: list[str]) -> list[tuple[str, int]]:
    from funcs import get_list_of_files  # local import avoids circularity
    tasks: list[tuple[str, int]] = []
    for fid, folder in enumerate(directories):
        all_files = get_list_of_files(folder)
        video_paths = [
            f for f in all_files
            if Path(f).suffix.lower() in EXTS
            and "_gsdata_" not in f
            and not Path(f).name.startswith("._")
        ]
        tasks.extend((p, fid) for p in video_paths)
    return tasks
