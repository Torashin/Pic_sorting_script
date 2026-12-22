"""The on-disk cache of everything computed from a video."""

from __future__ import annotations

import atexit
import json
import os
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
    """
    _inst = None

    def __new__(cls, path=VIDEO_HASH_STORE_PATH):
        if cls._inst is None:
            cls._inst = super().__new__(cls)
            cls._inst._init(path)
        return cls._inst

    def _init(self, path: str):
        self.path = path
        self._data: Dict[str, Dict] = {}
        self._dirty = False
        self._new_count = 0

        # Load new cache, or migrate old root-level cache if present.
        if os.path.exists(path):
            try:
                with open(path) as f:
                    self._data = json.load(f)
                print(f"[HashStore] Loaded {len(self._data)} cached item(s).", flush=True)
            except json.JSONDecodeError as e:
                recovered = None
                raw = None
                try:
                    with open(path) as f:
                        raw = f.read()
                    cut = raw.rfind('\n  "', 0, e.pos)
                    if cut != -1:
                        truncated = raw[:cut].rstrip()
                        if truncated.endswith(','):
                            truncated = truncated[:-1].rstrip()
                        recovered_text = truncated + '\n}'
                        recovered = json.loads(recovered_text)
                        print(f"[HashStore] Cache file partially recovered; truncated after last complete entry.", flush=True)
                except Exception:
                    recovered = None

                base, ext = os.path.splitext(path)
                backup_path = f"{base}-corrupt{ext}"
                if os.path.exists(backup_path):
                    i = 2
                    while os.path.exists(f"{base}-corrupt_{i}{ext}"):
                        i += 1
                    backup_path = f"{base}-corrupt_{i}{ext}"
                try:
                    os.replace(path, backup_path)
                    print(f"[HashStore] Cache file corrupt. Backed up to {backup_path}.", flush=True)
                except OSError:
                    print(f"[HashStore] Cache file corrupt and could not be backed up: {path}", flush=True)

                if recovered is None:
                    self._data = {}
                else:
                    self._data = recovered
                    try:
                        tmp_path = f"{path}.tmp"
                        with open(tmp_path, "w") as f:
                            json.dump(recovered, f, indent=2)
                        os.replace(tmp_path, path)
                        print(f"[HashStore] Wrote recovered cache to {path}.", flush=True)
                    except OSError:
                        print(f"[HashStore] Could not write recovered cache to {path}.", flush=True)
                    print(f"[HashStore] Recovered {len(self._data)} cached item(s) from corrupted file.", flush=True)
        atexit.register(self.save_if_dirty)

    def save_if_dirty(self):
        """Persist cache to disk if changed."""
        if self._dirty:
            os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
            tmp_path = f"{self.path}.tmp"
            with open(tmp_path, "w") as f:
                json.dump(self._data, f, indent=2)
            os.replace(tmp_path, self.path)
            self._dirty = False
            print(f"[HashStore] cache saved -> {self.path} ({len(self._data)} items)", flush=True)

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
        if old_key == new_key:
            return bool(self._data.get(old_key))
        entry = self._data.get(old_key)
        if not isinstance(entry, dict):
            return False
        if (new_key in self._data) and (not overwrite_existing):
            raise KeyError(f"Destination cache key already exists: {new_key}")
        merged = dict(self._data.get(new_key) or {}) if overwrite_existing else {}
        merged.update(entry)
        try:
            file_mtime = float(os.path.getmtime(new_key))
            merged["mtime"] = file_mtime
            for block_name in ("anchors", "timeline", "audio"):
                block = merged.get(block_name)
                if isinstance(block, dict) and ("mtime" in block):
                    block["mtime"] = file_mtime
        except Exception:
            pass
        self._data[new_key] = merged
        del self._data[old_key]
        self._dirty = True
        return True
