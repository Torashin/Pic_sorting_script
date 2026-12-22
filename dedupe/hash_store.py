"""The on-disk cache of everything computed from a video."""

from __future__ import annotations

import atexit
import json
import os
import threading
from typing import Dict

from dedupe.settings import VIDEO_HASH_STORE_PATH
from dedupe.store_analysis import AnalysisBlocks
from dedupe.store_timestamps import TimestampBlocks
from dedupe.store_visual import VisualBlocks


class VideoHashStore(VisualBlocks, AnalysisBlocks, TimestampBlocks):
    """
    Caches per-file:
       legacy 'avg' (64-bit hex) and 'seq' (sparse [(hex, t), ...])
       anchors: {'trim':(head, tail), 'data':{'start':[(t,hex)], 'end':[...]} , 'params', 'mtime'}
    Key: absolute file path.
    Each record also keeps the file size; records written without one match any size.
    """
    _inst = None
    _inst_lock = threading.Lock()

    def __new__(cls, path=VIDEO_HASH_STORE_PATH):
        # Scan threads ask for the store at the same time; none may see it half loaded.
        with cls._inst_lock:
            if cls._inst is None:
                inst = super().__new__(cls)
                inst._init(path)
                cls._inst = inst
        return cls._inst

    def _init(self, path: str):
        self.path = path
        self._data: Dict[str, Dict] = {}
        self._dirty = False
        self._new_count = 0
        self._lock = threading.RLock()

        if os.path.exists(path):
            try:
                with open(path) as f:
                    data = json.load(f)
                if not isinstance(data, dict):
                    raise ValueError("the cache is not a JSON object")
                self._data = data
                print(f"[HashStore] Loaded {len(self._data)} cached item(s).", flush=True)
            except ValueError as e:
                self._recover(e)
        atexit.register(self.save_if_dirty)

    def _recover(self, error: ValueError) -> None:
        """Move a damaged cache aside and keep whatever complete entries it holds."""
        path = self.path
        recovered = _salvage_entries(path, error)

        base, ext = os.path.splitext(path)
        backup_path = f"{base}-corrupt{ext}"
        i = 2
        while os.path.exists(backup_path):
            backup_path = f"{base}-corrupt_{i}{ext}"
            i += 1
        try:
            os.replace(path, backup_path)
        except OSError as e:
            raise RuntimeError(
                f"Cache file is corrupt and could not be backed up, so it was left as it is: {path}"
            ) from e
        print(f"[HashStore] Cache file corrupt. Backed up to {backup_path}.", flush=True)

        if recovered is not None:
            self._data = recovered
            self._dirty = True
            try:
                self.save_if_dirty()
            except OSError:
                print(f"[HashStore] Could not write recovered cache to {path}.", flush=True)
            print(f"[HashStore] Recovered {len(self._data)} cached item(s) from corrupted file.", flush=True)

    def save_if_dirty(self):
        """Persist cache to disk if changed."""
        with self._lock:
            if not self._dirty:
                return
            os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
            tmp_path = f"{self.path}.{os.getpid()}.tmp"
            with open(tmp_path, "w") as f:
                json.dump(self._data, f, indent=2)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, self.path)
            self._dirty = False
            print(f"[HashStore] cache saved -> {self.path} ({len(self._data)} items)", flush=True)

    def inspect_block(
        self,
        path: str,
        block_name: str,
        label: str,
        params: dict,
        *,
        required: tuple[str, ...] = ("data",),
        mtime: float | None = None,
    ) -> dict:
        """
        Say whether one cached block can be reused without recomputing it.
        Returns: {"cache_hit": bool, "cache_miss_reason": str|None, "params": dict, "mtime": float}
        """
        if mtime is None:
            mtime = float(os.path.getmtime(path))
        entry = self._data.get(path)
        reason = "missing_entry"
        if isinstance(entry, dict):
            block = entry.get(block_name)
            reason = _miss_reason(block, label, params, required, mtime)
            if reason is None and self.size_changed(block, "size", path):
                reason = "size_changed"
        return {"cache_hit": reason is None, "cache_miss_reason": reason, "params": params, "mtime": mtime}

    @staticmethod
    def size_changed(record: dict, key: str, path: str) -> bool:
        """A restore or sync can replace a file and keep its modification time."""
        return key in record and record[key] != os.path.getsize(path)

    def put_block(self, path: str, block_name: str, block: dict) -> None:
        try:
            block["size"] = os.path.getsize(path)
        except OSError:
            pass
        with self._lock:
            self._data.setdefault(path, {})[block_name] = block
            self._dirty = True

    def rename_path_key(
        self,
        old_path: str,
        new_path: str,
        *,
        overwrite_existing: bool = False,
    ) -> bool:
        """Move one cache entry to a new absolute-path key."""
        old_key = str(old_path or "").strip()
        new_key = str(new_path or "").strip()
        if not old_key or not new_key:
            raise ValueError("Both old_path and new_path are required.")
        with self._lock:
            if old_key == new_key:
                return bool(self._data.get(old_key))
            entry = self._data.get(old_key)
            if not isinstance(entry, dict):
                return False
            if (new_key in self._data) and (not overwrite_existing):
                raise KeyError(f"Destination cache key already exists: {new_key}")
            # A rename keeps the modification times, so the records move as they are.
            self._data[new_key] = self._data.pop(old_key)
            self._dirty = True
        return True


def _salvage_entries(path: str, error: ValueError) -> dict | None:
    """The entries before the point where a half-written cache stops parsing."""
    if not isinstance(error, json.JSONDecodeError):
        return None
    try:
        with open(path) as f:
            raw = f.read()
        cut = raw.rfind('\n  "', 0, error.pos)
        if cut == -1:
            return None
        recovered = json.loads(raw[:cut].rstrip().removesuffix(",").rstrip() + "\n}")
    except (OSError, ValueError):
        return None
    print("[HashStore] Cache file partially recovered; truncated after last complete entry.", flush=True)
    return recovered


def _miss_reason(block, label: str, params: dict, required: tuple[str, ...], mtime: float) -> str | None:
    if block is None:
        return f"missing_{label}_cache"
    if not isinstance(block, dict):
        return f"invalid_{label}_cache"
    if block.get("params") != params:
        return "params_changed"
    try:
        if float(block.get("mtime", 0.0)) != mtime:
            return "mtime_changed"
    except (TypeError, ValueError):
        return f"invalid_{label}_cache"
    for key in required:
        if key not in block:
            return f"missing_{label}_{key}"
    return None
