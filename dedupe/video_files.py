"""Find videos and compare their paths."""

from __future__ import annotations

import os
from pathlib import Path

from dedupe.settings import EXTS


def list_videos(folder: str, unreadable: dict[str, str] | None = None) -> list[str]:
    """
    Every video under folder, in directory-walk order. A missing or unreadable
    folder is an error. Unreadable subfolders are printed and added to unreadable.
    """
    def report(error: OSError) -> None:
        if error.filename == folder:
            raise error
        print(f"[files] Cannot read folder {error.filename}: {error.strerror}", flush=True)
        if unreadable is not None:
            unreadable[error.filename] = error.strerror

    videos = []
    for root, _dirs, names in os.walk(folder, onerror=report):
        for name in names:
            path = os.path.normpath(os.path.join(root, name))
            if Path(name).suffix.lower() in EXTS and "_gsdata_" not in path and not name.startswith("._"):
                videos.append(path)
    return videos


def list_videos_in_folder(folder: str) -> list[str]:
    return sorted(list_videos(folder))


def _same_file(a: str, b: str) -> bool:
    if normalize_path(a) == normalize_path(b):
        return True
    try:
        return os.path.samefile(a, b)
    except OSError:
        return False


def file_identities(paths: list[str]) -> dict[str, str]:
    """
    Map each path to the first listed path that is the same file on disk, however
    it is spelled: overlapping folders, different letter case, junctions.
    """
    # Only files of equal size and time can be one file, so most need no further check.
    by_stat: dict[tuple[int, float], list[str]] = {}
    identities = {}
    for path in paths:
        try:
            key = (os.path.getsize(path), os.path.getmtime(path))
        except OSError:
            identities[path] = path
            continue
        firsts = by_stat.setdefault(key, [])
        first = next((f for f in firsts if _same_file(f, path)), None)
        if first is None:
            firsts.append(path)
        identities[path] = first or path
    return identities


def normalize_path(path: str) -> str:
    return os.path.normcase(os.path.normpath(path))


def collect_video_tasks(directories: list[str], unreadable: dict[str, str] | None = None) -> list[tuple[str, int]]:
    """(path, folder number) for every video in the directories."""
    return [(path, fid) for fid, folder in enumerate(directories) for path in list_videos(folder, unreadable)]
