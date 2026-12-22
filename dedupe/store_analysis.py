"""Cached audio fingerprints, blank regions and self-repeats."""

from __future__ import annotations

import os
from pathlib import Path

from audio_processing import compute_audio_fingerprints
from dedupe.dead_regions import (
    candidate_internal_dead_regions_from_audio_cache,
    confirm_internal_dead_regions_with_streaming,
)
from dedupe.self_repeat import (
    deserialize_self_repeat_info,
    detect_self_repeat_segments_from_timeline_hashes,
    self_repeat_params,
    serialize_self_repeat_info,
)
from dedupe.settings import (
    AUDIO_HOP_S,
    AUDIO_MAX_FREQ,
    AUDIO_MIN_FREQ,
    AUDIO_N_BANDS,
    AUDIO_RMS_THRESH_DB,
    AUDIO_TARGET_SR,
    AUDIO_WIN_S,
    TIMELINE_A_SELF_REPEAT_HAMMING_THRESH,
    TIMELINE_INTERNAL_DEAD_AUDIO_GAP_MIN_S,
    TIMELINE_INTERNAL_DEAD_BLACK_MEAN_MAX,
    TIMELINE_INTERNAL_DEAD_BLACK_STD_MAX,
    TIMELINE_INTERNAL_DEAD_CACHE_VERSION,
    TIMELINE_INTERNAL_DEAD_NOISE_NEIGHBOR_CORR_MAX,
    TIMELINE_INTERNAL_DEAD_NOISE_SAT_MAX,
    TIMELINE_INTERNAL_DEAD_NOISE_STD_MIN,
    TIMELINE_INTERNAL_DEAD_VISUAL_FRAME_H,
    TIMELINE_INTERNAL_DEAD_VISUAL_FRAME_W,
    TIMELINE_INTERNAL_DEAD_VISUAL_SAMPLE_COUNT,
)


class AnalysisBlocks:
    """Part of VideoHashStore; uses its _data, inspect_block, put_block and get_timeline_seq."""

    def inspect_internal_dead_cache(self, path: str) -> dict:
        try:
            mtime = float(os.path.getmtime(path))
        except OSError:
            mtime = 0.0
        params = {
            "version": int(TIMELINE_INTERNAL_DEAD_CACHE_VERSION),
            "min_gap_s": float(TIMELINE_INTERNAL_DEAD_AUDIO_GAP_MIN_S),
            "sample_count": int(TIMELINE_INTERNAL_DEAD_VISUAL_SAMPLE_COUNT),
            "frame_w": int(TIMELINE_INTERNAL_DEAD_VISUAL_FRAME_W),
            "frame_h": int(TIMELINE_INTERNAL_DEAD_VISUAL_FRAME_H),
            "black_mean_max": float(TIMELINE_INTERNAL_DEAD_BLACK_MEAN_MAX),
            "black_std_max": float(TIMELINE_INTERNAL_DEAD_BLACK_STD_MAX),
            "noise_sat_max": float(TIMELINE_INTERNAL_DEAD_NOISE_SAT_MAX),
            "noise_std_min": float(TIMELINE_INTERNAL_DEAD_NOISE_STD_MIN),
            "noise_neighbor_corr_max": float(TIMELINE_INTERNAL_DEAD_NOISE_NEIGHBOR_CORR_MAX),
        }
        return self.inspect_block(path, "internal_dead", "internal_dead", params, mtime=mtime)

    def get_confirmed_internal_dead_regions(
        self,
        path: str,
        *,
        audio_entry: dict | None = None,
    ) -> tuple[list[tuple[float, float]], bool]:
        status = self.inspect_internal_dead_cache(path)
        if status["cache_hit"]:
            out = []
            for item in self._data[path]["internal_dead"].get("data", []) or []:
                if not isinstance(item, (list, tuple)) or len(item) < 2:
                    continue
                try:
                    s = float(item[0])
                    e = float(item[1])
                except (TypeError, ValueError):
                    continue
                if e > s:
                    out.append((s, e))
            return out, True

        if audio_entry is None:
            audio_entry = (self._data.get(path) or {}).get("audio")
        # Without the file or its fingerprints there is nothing to judge, so keep what is stored.
        if not os.path.exists(path) or not (audio_entry or {}).get("data"):
            return [], False
        candidate_gaps = candidate_internal_dead_regions_from_audio_cache(audio_entry)
        try:
            confirmed = confirm_internal_dead_regions_with_streaming(path, candidate_gaps)
        except RuntimeError as e:
            # One unreadable tape must not stop a consolidation run.
            print(f"[warn] blank-region check failed, not cached ({Path(path).name}): {e}", flush=True)
            return [], False
        self.put_block(path, "internal_dead", {
            "mtime": status["mtime"],
            "params": status["params"],
            "data": [[round(float(s), 1), round(float(e), 1)] for s, e in confirmed],
        })
        return confirmed, False

    def inspect_a_self_repeat_cache(self, path: str) -> dict:
        return self.inspect_block(path, "a_self_repeat", "a_self_repeat", self_repeat_params())

    def get_a_self_repeat_analysis(
        self,
        path: str,
        *,
        seq: list[tuple[float, int]] | None = None,
    ) -> tuple[dict, bool]:
        status = self.inspect_a_self_repeat_cache(path)
        if status["cache_hit"]:
            return deserialize_self_repeat_info(self._data[path]["a_self_repeat"].get("data")), True

        if seq is None:
            seq = self.get_timeline_seq(path)
        repeat_info = detect_self_repeat_segments_from_timeline_hashes(
            seq, hamming_thresh=TIMELINE_A_SELF_REPEAT_HAMMING_THRESH,
        )
        self.put_block(path, "a_self_repeat", {
            "mtime": status["mtime"],
            "params": status["params"],
            "data": serialize_self_repeat_info(repeat_info),
        })
        return repeat_info, False

    def inspect_audio_fingerprint_cache(
        self, path: str, *, rms_thresh_db: float | None = AUDIO_RMS_THRESH_DB,
    ) -> dict:
        params = {
            "version": 1,
            "sr": int(AUDIO_TARGET_SR),
            "win_s": float(AUDIO_WIN_S),
            "hop_s": float(AUDIO_HOP_S),
            "bands": int(AUDIO_N_BANDS),
            "min_freq": float(AUDIO_MIN_FREQ),
            "max_freq": float(AUDIO_MAX_FREQ),
            "rms_thresh_db": rms_thresh_db if rms_thresh_db is None else float(rms_thresh_db),
        }
        return self.inspect_block(path, "audio", "audio", params)

    def get_audio_fingerprint(
        self, path: str, *, rms_thresh_db: float | None = AUDIO_RMS_THRESH_DB,
    ) -> dict:
        status = self.inspect_audio_fingerprint_cache(path, rms_thresh_db=rms_thresh_db)
        if not status["cache_hit"]:
            data = compute_audio_fingerprints(
                path,
                target_sr=AUDIO_TARGET_SR,
                win_s=AUDIO_WIN_S,
                hop_s=AUDIO_HOP_S,
                n_bands=AUDIO_N_BANDS,
                min_freq=AUDIO_MIN_FREQ,
                max_freq=AUDIO_MAX_FREQ,
                rms_thresh_db=rms_thresh_db,
            )
            self.put_block(path, "audio", {
                "mtime": status["mtime"],
                "params": status["params"],
                "data": [[float(t), int(h)] for t, h in data],
            })

        return {
            "params": status["params"],
            "data": [(float(t), int(h)) for t, h in self._data[path]["audio"].get("data", [])],
            "cache_hit": status["cache_hit"],
            "cache_miss_reason": status["cache_miss_reason"],
        }
