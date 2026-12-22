"""Cached audio fingerprints, blank regions and self-repeats."""

from __future__ import annotations

import os

from audio_processing import compute_audio_fingerprints
from dedupe.dead_regions import (
    candidate_internal_dead_regions_from_audio_cache,
    confirm_internal_dead_regions_with_streaming,
)
from dedupe.hashing import bytes_to_int64, filter_hash_seq
from dedupe.self_repeat import (
    deserialize_self_repeat_info,
    detect_self_repeat_segments_from_timeline_hashes,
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
    TIMELINE_A_SELF_REPEAT_BIN_NEIGHBOR_BINS,
    TIMELINE_A_SELF_REPEAT_CACHE_VERSION,
    TIMELINE_A_SELF_REPEAT_HAMMING_THRESH,
    TIMELINE_A_SELF_REPEAT_MAX_SEQ_POINTS,
    TIMELINE_A_SELF_REPEAT_MIN_BIN_VOTES,
    TIMELINE_A_SELF_REPEAT_MIN_OFFSET_S,
    TIMELINE_A_SELF_REPEAT_MIN_SEGMENT_S,
    TIMELINE_BIN_S,
    TIMELINE_BRUTE_MAX,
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
    TIMELINE_LSH_CHUNKS,
    TIMELINE_MAX_BITCOUNT,
    TIMELINE_MAX_CANDIDATES_PER_FRAME,
    TIMELINE_MIN_BITCOUNT,
    TIMELINE_RUN_GAP_MULT,
    TIMELINE_STEP_S,
)


class AnalysisBlocks:
    """Part of VideoHashStore; uses its _data and _dirty."""

    def inspect_internal_dead_cache(
        self,
        path: str,
        *,
        force: bool = False,
    ) -> dict:
        try:
            mtime = float(os.path.getmtime(path))
        except Exception:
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
        if force:
            return {
                "cache_hit": False,
                "cache_miss_reason": "forced_rebuild",
                "params": params,
                "mtime": mtime,
            }
        entry = self._data.get(path)
        if not isinstance(entry, dict):
            return {
                "cache_hit": False,
                "cache_miss_reason": "missing_entry",
                "params": params,
                "mtime": mtime,
            }
        cached = entry.get("internal_dead")
        if cached is None:
            return {
                "cache_hit": False,
                "cache_miss_reason": "missing_internal_dead_cache",
                "params": params,
                "mtime": mtime,
            }
        try:
            if not isinstance(cached, dict):
                return {
                    "cache_hit": False,
                    "cache_miss_reason": "invalid_internal_dead_cache",
                    "params": params,
                    "mtime": mtime,
                }
            if cached.get("params") != params:
                return {
                    "cache_hit": False,
                    "cache_miss_reason": "params_changed",
                    "params": params,
                    "mtime": mtime,
                }
            if float(cached.get("mtime", 0.0)) != float(mtime):
                return {
                    "cache_hit": False,
                    "cache_miss_reason": "mtime_changed",
                    "params": params,
                    "mtime": mtime,
                }
            if "data" not in cached:
                return {
                    "cache_hit": False,
                    "cache_miss_reason": "missing_internal_dead_data",
                    "params": params,
                    "mtime": mtime,
                }
        except Exception:
            return {
                "cache_hit": False,
                "cache_miss_reason": "invalid_internal_dead_cache",
                "params": params,
                "mtime": mtime,
            }
        return {
            "cache_hit": True,
            "cache_miss_reason": None,
            "params": params,
            "mtime": mtime,
        }

    def get_confirmed_internal_dead_regions(
        self,
        path: str,
        *,
        audio_entry: dict | None = None,
        force: bool = False,
    ) -> tuple[list[tuple[float, float]], bool]:
        status = self.inspect_internal_dead_cache(path, force=force)
        entry = self._data.get(path)
        if entry is None:
            entry = {}
            self._data[path] = entry

        cached = entry.get("internal_dead")
        if status["cache_hit"] and isinstance(cached, dict):
            data = cached.get("data", []) or []
            out = []
            for item in data:
                if not isinstance(item, (list, tuple)) or len(item) < 2:
                    continue
                try:
                    s = float(item[0])
                    e = float(item[1])
                except Exception:
                    continue
                if e > s:
                    out.append((s, e))
            return out, True

        if audio_entry is None and isinstance(entry, dict):
            audio_entry = entry.get("audio")
        candidate_gaps = candidate_internal_dead_regions_from_audio_cache(audio_entry)
        confirmed = confirm_internal_dead_regions_with_streaming(path, candidate_gaps)
        entry["internal_dead"] = {
            "mtime": float(status["mtime"]),
            "params": status["params"],
            "data": [[round(float(s), 1), round(float(e), 1)] for s, e in confirmed],
        }
        self._data[path] = entry
        self._dirty = True
        return confirmed, False

    def inspect_a_self_repeat_cache(
        self,
        path: str,
        *,
        force: bool = False,
    ) -> dict:
        mtime = os.path.getmtime(path)
        params = {
            "version": int(TIMELINE_A_SELF_REPEAT_CACHE_VERSION),
            "hamming_thresh": int(TIMELINE_A_SELF_REPEAT_HAMMING_THRESH),
            "min_segment_s": float(TIMELINE_A_SELF_REPEAT_MIN_SEGMENT_S),
            "min_bin_votes": int(TIMELINE_A_SELF_REPEAT_MIN_BIN_VOTES),
            "neighbor_bins": int(TIMELINE_A_SELF_REPEAT_BIN_NEIGHBOR_BINS),
            "min_offset_s": float(TIMELINE_A_SELF_REPEAT_MIN_OFFSET_S),
            "max_seq_points": int(TIMELINE_A_SELF_REPEAT_MAX_SEQ_POINTS),
            "step_s": float(TIMELINE_STEP_S),
            "bin_s": float(TIMELINE_BIN_S),
            "lsh_chunks": int(TIMELINE_LSH_CHUNKS),
            "brute_limit": None if TIMELINE_BRUTE_MAX is None else int(TIMELINE_BRUTE_MAX),
            "max_candidates_per_frame": (
                None if TIMELINE_MAX_CANDIDATES_PER_FRAME is None else int(TIMELINE_MAX_CANDIDATES_PER_FRAME)
            ),
            "run_gap_mult": float(TIMELINE_RUN_GAP_MULT),
        }
        if force:
            return {"cache_hit": False, "cache_miss_reason": "force", "params": params, "mtime": mtime}
        entry = self._data.get(path)
        if not isinstance(entry, dict):
            return {"cache_hit": False, "cache_miss_reason": "missing_entry", "params": params, "mtime": mtime}
        cached = entry.get("a_self_repeat")
        if cached is None:
            return {
                "cache_hit": False,
                "cache_miss_reason": "missing_a_self_repeat_cache",
                "params": params,
                "mtime": mtime,
            }
        try:
            if not isinstance(cached, dict):
                raise TypeError
            if cached.get("params") != params:
                return {"cache_hit": False, "cache_miss_reason": "params_changed", "params": params, "mtime": mtime}
            if float(cached.get("mtime", 0.0)) != float(mtime):
                return {"cache_hit": False, "cache_miss_reason": "mtime_changed", "params": params, "mtime": mtime}
            if "data" not in cached:
                return {
                    "cache_hit": False,
                    "cache_miss_reason": "missing_a_self_repeat_data",
                    "params": params,
                    "mtime": mtime,
                }
        except Exception:
            return {
                "cache_hit": False,
                "cache_miss_reason": "invalid_a_self_repeat_cache",
                "params": params,
                "mtime": mtime,
            }
        return {"cache_hit": True, "cache_miss_reason": None, "params": params, "mtime": mtime}

    def get_a_self_repeat_analysis(
        self,
        path: str,
        *,
        seq: list[tuple[float, int]] | None = None,
        force: bool = False,
    ) -> tuple[dict, bool]:
        status = self.inspect_a_self_repeat_cache(path, force=force)
        entry = self._data.get(path)
        if entry is None:
            entry = {}
            self._data[path] = entry

        cached = entry.get("a_self_repeat")
        if status["cache_hit"] and isinstance(cached, dict):
            return deserialize_self_repeat_info(cached.get("data")), True

        if seq is None:
            timeline_raw, _trim = self.get_timeline(path, step_s=TIMELINE_STEP_S)
            seq = filter_hash_seq(
                [(t, bytes_to_int64(h)) for t, h in timeline_raw],
                min_bitcount=TIMELINE_MIN_BITCOUNT,
                max_bitcount=TIMELINE_MAX_BITCOUNT,
                collapse_runs=False,
            )
        repeat_info = detect_self_repeat_segments_from_timeline_hashes(
            seq,
            total_bits=64,
            hamming_thresh=TIMELINE_A_SELF_REPEAT_HAMMING_THRESH,
            bin_s=TIMELINE_BIN_S,
            step_s=TIMELINE_STEP_S,
            lsh_chunks=TIMELINE_LSH_CHUNKS,
            brute_limit=TIMELINE_BRUTE_MAX,
            max_candidates_per_frame=TIMELINE_MAX_CANDIDATES_PER_FRAME,
            run_gap_mult=TIMELINE_RUN_GAP_MULT,
            min_segment_s=TIMELINE_A_SELF_REPEAT_MIN_SEGMENT_S,
            min_bin_votes=TIMELINE_A_SELF_REPEAT_MIN_BIN_VOTES,
            neighbor_bins=TIMELINE_A_SELF_REPEAT_BIN_NEIGHBOR_BINS,
            min_offset_s=TIMELINE_A_SELF_REPEAT_MIN_OFFSET_S,
            max_seq_points=TIMELINE_A_SELF_REPEAT_MAX_SEQ_POINTS,
        )
        entry["a_self_repeat"] = {
            "mtime": float(status["mtime"]),
            "params": status["params"],
            "data": serialize_self_repeat_info(repeat_info),
        }
        self._data[path] = entry
        self._dirty = True
        return repeat_info, False

    def inspect_audio_fingerprint_cache(
        self,
        path: str,
        *,
        target_sr: int = AUDIO_TARGET_SR,
        win_s: float = AUDIO_WIN_S,
        hop_s: float = AUDIO_HOP_S,
        n_bands: int = AUDIO_N_BANDS,
        min_freq: float = AUDIO_MIN_FREQ,
        max_freq: float = AUDIO_MAX_FREQ,
        rms_thresh_db: float | None = AUDIO_RMS_THRESH_DB,
        force: bool = False,
    ) -> dict:
        """
        Inspect whether audio fingerprints can be reused from cache without recomputation.
        Returns: {"cache_hit": bool, "cache_miss_reason": str|None, "params": dict, "mtime": float}
        """
        mtime = os.path.getmtime(path)
        params = {
            "version": 1,
            "sr": int(target_sr),
            "win_s": float(win_s),
            "hop_s": float(hop_s),
            "bands": int(n_bands),
            "min_freq": float(min_freq),
            "max_freq": float(max_freq),
            "rms_thresh_db": rms_thresh_db if rms_thresh_db is None else float(rms_thresh_db),
        }
        if force:
            return {
                "cache_hit": False,
                "cache_miss_reason": "forced_rebuild",
                "params": params,
                "mtime": float(mtime),
            }

        entry = self._data.get(path)
        if entry is None:
            return {
                "cache_hit": False,
                "cache_miss_reason": "missing_entry",
                "params": params,
                "mtime": float(mtime),
            }

        cached = entry.get("audio")
        if cached is None:
            return {
                "cache_hit": False,
                "cache_miss_reason": "missing_audio_cache",
                "params": params,
                "mtime": float(mtime),
            }

        try:
            if not isinstance(cached, dict):
                return {
                    "cache_hit": False,
                    "cache_miss_reason": "invalid_audio_cache",
                    "params": params,
                    "mtime": float(mtime),
                }
            if cached.get("params") != params:
                return {
                    "cache_hit": False,
                    "cache_miss_reason": "params_changed",
                    "params": params,
                    "mtime": float(mtime),
                }
            if float(cached.get("mtime", 0.0)) != float(mtime):
                return {
                    "cache_hit": False,
                    "cache_miss_reason": "mtime_changed",
                    "params": params,
                    "mtime": float(mtime),
                }
            if "data" not in cached:
                return {
                    "cache_hit": False,
                    "cache_miss_reason": "missing_audio_data",
                    "params": params,
                    "mtime": float(mtime),
                }
        except Exception:
            return {
                "cache_hit": False,
                "cache_miss_reason": "invalid_audio_cache",
                "params": params,
                "mtime": float(mtime),
            }

        return {
            "cache_hit": True,
            "cache_miss_reason": None,
            "params": params,
            "mtime": float(mtime),
        }

    def get_audio_fingerprint(
        self,
        path: str,
        *,
        target_sr: int = AUDIO_TARGET_SR,
        win_s: float = AUDIO_WIN_S,
        hop_s: float = AUDIO_HOP_S,
        n_bands: int = AUDIO_N_BANDS,
        min_freq: float = AUDIO_MIN_FREQ,
        max_freq: float = AUDIO_MAX_FREQ,
        rms_thresh_db: float | None = AUDIO_RMS_THRESH_DB,
        force: bool = False,
    ) -> dict:
        cache_status = self.inspect_audio_fingerprint_cache(
            path,
            target_sr=target_sr,
            win_s=win_s,
            hop_s=hop_s,
            n_bands=n_bands,
            min_freq=min_freq,
            max_freq=max_freq,
            rms_thresh_db=rms_thresh_db,
            force=force,
        )
        mtime = float(cache_status["mtime"])
        params = cache_status["params"]
        valid = bool(cache_status["cache_hit"])
        miss_reason = str(cache_status.get("cache_miss_reason") or "unknown")

        entry = self._data.get(path)
        if entry is None:
            entry = {}
            self._data[path] = entry

        cached = entry.get("audio")
        if valid and not (isinstance(cached, dict) and ("data" in cached)):
            valid = False
            miss_reason = "invalid_audio_cache"

        if not valid:
            data = compute_audio_fingerprints(
                path,
                target_sr=target_sr,
                win_s=win_s,
                hop_s=hop_s,
                n_bands=n_bands,
                min_freq=min_freq,
                max_freq=max_freq,
                rms_thresh_db=rms_thresh_db,
            )
            cached = {
                "mtime": mtime,
                "params": params,
                "data": [[float(t), int(h)] for t, h in data],
            }
            entry["audio"] = cached
            self._data[path] = entry
            self._dirty = True

        runtime_seq = [(float(t), int(h)) for t, h in cached.get("data", [])]
        return {
            "params": params,
            "data": runtime_seq,
            "cache_hit": bool(valid),
            "cache_miss_reason": None if valid else miss_reason,
        }
