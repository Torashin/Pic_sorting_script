"""Choose timeline settings by replaying cached hashes against a reviewed workbook."""

from __future__ import annotations

import math
import os
import time

import numpy as np
import pandas as pd
from pandas import ExcelWriter

from audio_processing import ffprobe_duration_seconds
from dedupe.hash_store import VideoHashStore
from dedupe.hashing import bytes_to_int64, filter_hash_seq
from dedupe.pair_match import audio_match_offset, resolve_timeline_speed_search
from dedupe.report_files import format_excel_sheet
from dedupe.settings import (
    AUDIO_MAX_BITCOUNT,
    AUDIO_MIN_BITCOUNT,
    AUDIO_MIN_FILTERED_FRAMES,
    AUDIO_MIN_UNIQUE_RATIO,
    AUDIO_RMS_THRESH_DB,
    TIMELINE_BIN_S,
    TIMELINE_BRUTE_MAX,
    TIMELINE_DURATION_RATIO_MIN,
    TIMELINE_ENABLE_SPEED_SWEEP,
    TIMELINE_HAMMING_THRESH,
    TIMELINE_LONG_OVERLAP_OVERRIDE_S,
    TIMELINE_LONG_OVERLAP_VOTE_MULT,
    TIMELINE_LSH_CHUNKS,
    TIMELINE_MAX_BITCOUNT,
    TIMELINE_MAX_CANDIDATES_PER_FRAME,
    TIMELINE_MIN_BITCOUNT,
    TIMELINE_MIN_FILTERED_FRAMES,
    TIMELINE_MIN_OVERLAP_S,
    TIMELINE_MIN_UNIQUE_RATIO,
    TIMELINE_MIN_VOTES,
    TIMELINE_MIN_VOTE_FRACTION,
    TIMELINE_PEAK_MARGIN,
    TIMELINE_PEAK_RATIO_MIN,
    TIMELINE_RUN_GAP_MULT,
    TIMELINE_SPEED_RATIO_FIXED,
    TIMELINE_SPEED_RATIO_MAX,
    TIMELINE_SPEED_RATIO_MIN,
    TIMELINE_SPEED_STEPS,
    TIMELINE_STEP_S,
    TIMELINE_STRICT_HAMMING_THRESH,
    TIMELINE_STRICT_MIN_OVERLAP_S,
)
from dedupe.text import format_duration_auto
from dedupe.video_files import collect_video_tasks, normalize_path


def _build_silver_truth_from_consolidated(
    consolidated_path: str,
    *,
    expected_parts_per_b: int = 2,
    min_confidence: float = 70.0,
    min_mode_votes: int = 2,
) -> tuple[dict[str, set[str]], set[tuple[str, str]], set[tuple[str, str]]]:
    """
    Build a pragmatic "silver truth" set from a consolidated report.
    Returns:
      - positives_by_b: {norm(file_b): {norm(file_a), ...}}
      - positive_pairs: {(norm(file_a), norm(file_b)), ...}
      - hard_negative_pairs: competing low-confidence pairs for known file_b groups
    """
    positives_by_b: dict[str, set[str]] = {}
    positive_pairs: set[tuple[str, str]] = set()
    hard_negative_pairs: set[tuple[str, str]] = set()

    if not os.path.exists(consolidated_path):
        print(f"[tune] truth report not found: {consolidated_path}", flush=True)
        return positives_by_b, positive_pairs, hard_negative_pairs

    try:
        df = pd.read_excel(consolidated_path, sheet_name="Consolidated")
    except Exception as e:
        print(f"[tune] failed reading truth report: {e}", flush=True)
        return positives_by_b, positive_pairs, hard_negative_pairs

    if df.empty or ("file_a" not in df.columns) or ("file_b" not in df.columns):
        print("[tune] truth report has no usable pair rows.", flush=True)
        return positives_by_b, positive_pairs, hard_negative_pairs

    if "matched_by_count" not in df.columns:
        mode_cols = [c for c in df.columns if c.startswith("matched_by_") and c != "matched_by_count"]
        if mode_cols:
            df["matched_by_count"] = df[mode_cols].fillna(False).astype(bool).sum(axis=1).astype(int)
        else:
            df["matched_by_count"] = 1

    if "confidence_score" not in df.columns:
        df["confidence_score"] = np.where(df["matched_by_count"] >= 2, 80.0, 60.0)
    df["confidence_score"] = pd.to_numeric(df["confidence_score"], errors="coerce").fillna(0.0)
    df["matched_by_count"] = pd.to_numeric(df["matched_by_count"], errors="coerce").fillna(0).astype(int)

    for file_b, grp in df.groupby("file_b", dropna=True):
        if not isinstance(file_b, str):
            continue
        b_key = normalize_path(file_b)
        g = grp.copy().sort_values(
            by=["confidence_score", "matched_by_count"],
            ascending=[False, False],
        ).reset_index(drop=True)
        if g.empty:
            continue

        strong = g[
            (g["matched_by_count"] >= int(min_mode_votes))
            | (g["confidence_score"] >= float(min_confidence))
        ]
        if strong.empty:
            # Fallback: keep top-ranked pair so every represented file_b contributes.
            strong = g.head(1)

        selected_a: list[str] = []
        top_conf = float(strong.iloc[0]["confidence_score"])
        for _, row in strong.iterrows():
            if len(selected_a) >= max(1, int(expected_parts_per_b)):
                break
            a = row.get("file_a")
            if not isinstance(a, str):
                continue
            a_key = normalize_path(a)
            if a_key in selected_a:
                continue
            conf = float(row.get("confidence_score", 0.0))
            mode_n = int(row.get("matched_by_count", 0))
            # Keep second split part if confidence is not wildly behind, or if multi-mode.
            if selected_a and conf < (top_conf - 18.0) and mode_n < min_mode_votes:
                continue
            selected_a.append(a_key)

        if not selected_a:
            a = g.iloc[0].get("file_a")
            if isinstance(a, str):
                selected_a = [normalize_path(a)]
        if not selected_a:
            continue

        positives_by_b[b_key] = set(selected_a)
        for a_key in selected_a:
            positive_pairs.add((a_key, b_key))

        # Hard negatives: competing rows in same file_b group, clearly weaker.
        for _, row in g.iterrows():
            a = row.get("file_a")
            if not isinstance(a, str):
                continue
            a_key = normalize_path(a)
            if a_key in positives_by_b[b_key]:
                continue
            conf = float(row.get("confidence_score", 0.0))
            mode_n = int(row.get("matched_by_count", 0))
            if mode_n <= 1 and conf <= (top_conf - 10.0):
                hard_negative_pairs.add((a_key, b_key))

    print(
        "[tune] silver truth: "
        f"{len(positive_pairs)} positive pair(s), "
        f"{len(hard_negative_pairs)} hard negative pair(s), "
        f"{len(positives_by_b)} file_b group(s)",
        flush=True,
    )
    return positives_by_b, positive_pairs, hard_negative_pairs


def _load_cached_entries_for_tuning(
    directories: list[str],
    *,
    mode: str,
    audio_rms_thresh_db: float | None = AUDIO_RMS_THRESH_DB,
) -> list[dict]:
    """
    Load per-file sequences from unified cache for tuning replay.
    No report files are touched; cache misses may compute and store entries.
    """
    tasks = collect_video_tasks(directories)
    vhs = VideoHashStore()
    entries: list[dict] = []
    kept = 0
    empty = 0
    for path, fid in tasks:
        try:
            duration = float(ffprobe_duration_seconds(path))
        except Exception:
            duration = 0.0

        if mode == "audio":
            cache = vhs.get_audio_fingerprint(path, rms_thresh_db=audio_rms_thresh_db)
            seq_raw = cache.get("data", [])
            seq = filter_hash_seq(
                seq_raw,
                min_bitcount=AUDIO_MIN_BITCOUNT,
                max_bitcount=AUDIO_MAX_BITCOUNT,
                collapse_runs=True,
            )
            unique_ratio = (
                float(len({h for _t, h in seq}) / max(1, len(seq)))
                if seq else 0.0
            )
            if seq and (len(seq) < AUDIO_MIN_FILTERED_FRAMES or unique_ratio < AUDIO_MIN_UNIQUE_RATIO):
                seq = []
            hash_set = {h for _t, h in seq}
        elif mode == "timeline":
            timeline_bytes, _trim = vhs.get_timeline(path, step_s=TIMELINE_STEP_S)
            seq_raw = [(t, bytes_to_int64(h)) for t, h in timeline_bytes]
            seq = filter_hash_seq(
                seq_raw,
                min_bitcount=TIMELINE_MIN_BITCOUNT,
                max_bitcount=TIMELINE_MAX_BITCOUNT,
                collapse_runs=False,
            )
            seq_compact = filter_hash_seq(
                seq_raw,
                min_bitcount=TIMELINE_MIN_BITCOUNT,
                max_bitcount=TIMELINE_MAX_BITCOUNT,
                collapse_runs=True,
            )
            unique_ratio = (
                float(len({h for _t, h in seq_compact}) / max(1, len(seq_compact)))
                if seq_compact else 0.0
            )
            if seq and (len(seq_compact) < TIMELINE_MIN_FILTERED_FRAMES or unique_ratio < TIMELINE_MIN_UNIQUE_RATIO):
                seq = []
            hash_set = {h for _t, h in seq}
        else:
            raise ValueError(f"Unsupported tuning mode: {mode}")

        if seq:
            kept += 1
        else:
            empty += 1
        entries.append({
            "path": path,
            "fid": int(fid),
            "duration": float(duration),
            "seq": seq,
            "hash_set": hash_set,
        })

    vhs.save_if_dirty()
    print(
        f"[tune] loaded {len(entries)} {mode} entries "
        f"(usable={kept}, empty_or_low_info={empty})",
        flush=True,
    )
    return entries


def _build_tuning_dataset(
    entries: list[dict],
    positives_by_b: dict[str, set[str]],
    hard_negative_pairs: set[tuple[str, str]],
    *,
    max_negatives_per_b: int = 8,
) -> list[dict]:
    """
    Build labeled tuning pairs:
      label=1 for silver positives,
      label=0 for hard negatives and near-duration competitors.
    """
    if not entries:
        return []

    fids = sorted({int(e["fid"]) for e in entries})
    if len(fids) < 2:
        return []
    fid_a, fid_b = fids[0], fids[1]

    idx_a = [i for i, e in enumerate(entries) if int(e["fid"]) == fid_a and e["seq"]]
    idx_b = [j for j, e in enumerate(entries) if int(e["fid"]) == fid_b and e["seq"]]

    positives: list[dict] = []
    forced_negatives: list[dict] = []
    negatives_by_b: dict[str, list[dict]] = {}

    for j in idx_b:
        b_key = normalize_path(entries[j]["path"])
        pos_as = positives_by_b.get(b_key)
        if not pos_as:
            continue
        dur_b = float(entries[j]["duration"])
        for i in idx_a:
            dur_a = float(entries[i]["duration"])
            dur_max = max(dur_a, dur_b)
            if dur_max <= 0:
                ratio = 0.0
            else:
                ratio = min(dur_a, dur_b) / dur_max
            a_key = normalize_path(entries[i]["path"])
            rec = {
                "i": int(i),
                "j": int(j),
                "ratio": float(ratio),
                "key": (a_key, b_key),
                "dur_delta": abs(dur_a - dur_b),
            }
            if a_key in pos_as:
                rec["label"] = 1
                positives.append(rec)
            else:
                rec["label"] = 0
                if (a_key, b_key) in hard_negative_pairs:
                    rec["priority"] = 2
                    forced_negatives.append(rec)
                else:
                    negatives_by_b.setdefault(b_key, []).append(rec)

    selected_negatives: list[dict] = []
    seen_keys: set[tuple[str, str]] = set()
    for rec in forced_negatives:
        if rec["key"] in seen_keys:
            continue
        seen_keys.add(rec["key"])
        selected_negatives.append(rec)

    per_b = max(1, int(max_negatives_per_b))
    for b_key, rows in negatives_by_b.items():
        rows_sorted = sorted(rows, key=lambda r: (-float(r["ratio"]), float(r["dur_delta"])))
        added = 0
        for rec in rows_sorted:
            if rec["key"] in seen_keys:
                continue
            seen_keys.add(rec["key"])
            selected_negatives.append(rec)
            added += 1
            if added >= per_b:
                break

    dataset = positives + selected_negatives
    n_pos = sum(1 for r in dataset if int(r["label"]) == 1)
    n_neg = len(dataset) - n_pos
    print(f"[tune] dataset: positives={n_pos}, negatives={n_neg}, total={len(dataset)}", flush=True)
    return dataset


def _evaluate_tuning_combo(
    *,
    entries: list[dict],
    dataset: list[dict],
    matcher_params: dict,
    duration_ratio_min: float,
    min_hashset_intersect_ratio: float = 0.0,
    overlap_targets: dict[tuple[str, str], dict] | None = None,
    overlap_target_weight: float = 0.0,
) -> dict:
    tp = fp = tn = fn = 0
    accepted = 0
    target_overlap_score_sum = 0.0
    target_overlap_score_n = 0
    for rec in dataset:
        label = int(rec["label"])
        ratio = float(rec["ratio"])
        i = int(rec["i"])
        j = int(rec["j"])
        if ratio < float(duration_ratio_min):
            ok = False
            overlap_s = 0.0
        elif min_hashset_intersect_ratio > 0.0:
            hs_i = entries[i].get("hash_set") or set()
            hs_j = entries[j].get("hash_set") or set()
            if hs_i and hs_j:
                small, big = (hs_i, hs_j) if len(hs_i) <= len(hs_j) else (hs_j, hs_i)
                common = 0
                for h in small:
                    if h in big:
                        common += 1
                shared_ratio = float(common) / float(max(1, len(small)))
                if shared_ratio < float(min_hashset_intersect_ratio):
                    ok = False
                    overlap_s = 0.0
                else:
                    seq_a = entries[i]["seq"]
                    seq_b = entries[j]["seq"]
                    ok, _off, _votes, overlap_s = audio_match_offset(seq_a, seq_b, **matcher_params)
            else:
                ok = False
                overlap_s = 0.0
        else:
            seq_a = entries[i]["seq"]
            seq_b = entries[j]["seq"]
            ok, _off, _votes, overlap_s = audio_match_offset(seq_a, seq_b, **matcher_params)

        if ok:
            accepted += 1
            if label == 1:
                tp += 1
                if overlap_targets:
                    target = overlap_targets.get(rec["key"])
                    target_ov = None if target is None else target.get("overlap_s")
                    if target_ov is not None:
                        t = float(target_ov)
                        if t > 0.0:
                            # 1.0 is perfect overlap agreement with timeline; decays smoothly with log-ratio error.
                            ratio_ov = max(1e-6, float(overlap_s) / t)
                            err = abs(math.log(ratio_ov))
                            agreement = math.exp(-err)
                            target_overlap_score_sum += float(agreement)
                            target_overlap_score_n += 1
            else:
                fp += 1
        else:
            if label == 1:
                fn += 1
            else:
                tn += 1

    recall = tp / max(1, tp + fn)
    precision = tp / max(1, tp + fp)
    fpr = fp / max(1, fp + tn)
    overlap_agreement = target_overlap_score_sum / max(1, target_overlap_score_n)
    score = (0.68 * recall) + (0.24 * precision) - (0.14 * fpr) + (float(overlap_target_weight) * overlap_agreement)
    return {
        "tp": tp,
        "fp": fp,
        "tn": tn,
        "fn": fn,
        "accepted": accepted,
        "recall": recall,
        "precision": precision,
        "false_positive_rate": fpr,
        "overlap_agreement": overlap_agreement,
        "score": score,
    }


def _choose_best_tuning_combo(rows: list[dict]) -> dict:
    if not rows:
        return {}
    baseline = next((r for r in rows if str(r.get("combo_id")) == "baseline"), rows[0])
    baseline_prec = float(baseline.get("precision", 0.0))
    min_prec = max(0.55, baseline_prec - 0.05)
    eligible = [r for r in rows if float(r.get("precision", 0.0)) >= min_prec]
    if not eligible:
        eligible = rows
    eligible_sorted = sorted(
        eligible,
        key=lambda r: (
            float(r.get("recall", 0.0)),
            float(r.get("score", 0.0)),
            float(r.get("precision", 0.0)),
        ),
        reverse=True,
    )
    return eligible_sorted[0]


def _tune_timeline_from_cache(
    directories: list[str],
    positives_by_b: dict[str, set[str]],
    hard_negative_pairs: set[tuple[str, str]],
) -> tuple[dict, pd.DataFrame]:
    entries = _load_cached_entries_for_tuning(directories, mode="timeline")
    dataset = _build_tuning_dataset(
        entries,
        positives_by_b,
        hard_negative_pairs,
        max_negatives_per_b=5,
    )
    if not dataset:
        print("[tune][timeline] empty tuning dataset; using defaults.", flush=True)
        return {}, pd.DataFrame()

    speed_min_eff, speed_max_eff, speed_steps_eff = resolve_timeline_speed_search(
        TIMELINE_ENABLE_SPEED_SWEEP,
        TIMELINE_SPEED_RATIO_MIN,
        TIMELINE_SPEED_RATIO_MAX,
        TIMELINE_SPEED_STEPS,
        fixed_ratio=TIMELINE_SPEED_RATIO_FIXED,
    )

    base_params = {
        "total_bits": 64,
        "hamming_thresh": TIMELINE_HAMMING_THRESH,
        "bin_s": TIMELINE_BIN_S,
        "min_votes": TIMELINE_MIN_VOTES,
        "min_overlap_s": TIMELINE_MIN_OVERLAP_S,
        "hop_s": TIMELINE_STEP_S,
        "lsh_chunks": TIMELINE_LSH_CHUNKS,
        "brute_limit": TIMELINE_BRUTE_MAX,
        "strict_hamming_thresh": TIMELINE_STRICT_HAMMING_THRESH,
        "strict_min_overlap_s": TIMELINE_STRICT_MIN_OVERLAP_S,
        "min_vote_fraction": TIMELINE_MIN_VOTE_FRACTION,
        "peak_ratio_min": TIMELINE_PEAK_RATIO_MIN,
        "peak_margin": TIMELINE_PEAK_MARGIN,
        "speed_ratio_min": speed_min_eff,
        "speed_ratio_max": speed_max_eff,
        "speed_steps": speed_steps_eff,
        "max_candidates_per_frame": TIMELINE_MAX_CANDIDATES_PER_FRAME,
        "long_overlap_override_s": TIMELINE_LONG_OVERLAP_OVERRIDE_S,
        "long_overlap_vote_mult": TIMELINE_LONG_OVERLAP_VOTE_MULT,
        "run_gap_mult": TIMELINE_RUN_GAP_MULT,
    }

    combos: list[dict] = [{
        "combo_id": "baseline",
        "timeline_duration_ratio_min": TIMELINE_DURATION_RATIO_MIN,
        "timeline_strict_min_overlap_s": TIMELINE_STRICT_MIN_OVERLAP_S,
        "timeline_long_overlap_override_s": TIMELINE_LONG_OVERLAP_OVERRIDE_S,
        "timeline_peak_ratio_min": TIMELINE_PEAK_RATIO_MIN,
        "timeline_peak_margin": TIMELINE_PEAK_MARGIN,
        "timeline_strict_hamming_thresh": TIMELINE_STRICT_HAMMING_THRESH,
    }]
    combos.extend([
        {
            "combo_id": "dr0.08",
            "timeline_duration_ratio_min": 0.08,
            "timeline_strict_min_overlap_s": TIMELINE_STRICT_MIN_OVERLAP_S,
            "timeline_long_overlap_override_s": TIMELINE_LONG_OVERLAP_OVERRIDE_S,
            "timeline_peak_ratio_min": TIMELINE_PEAK_RATIO_MIN,
            "timeline_peak_margin": TIMELINE_PEAK_MARGIN,
            "timeline_strict_hamming_thresh": TIMELINE_STRICT_HAMMING_THRESH,
        },
        {
            "combo_id": "dr0.12",
            "timeline_duration_ratio_min": 0.12,
            "timeline_strict_min_overlap_s": TIMELINE_STRICT_MIN_OVERLAP_S,
            "timeline_long_overlap_override_s": TIMELINE_LONG_OVERLAP_OVERRIDE_S,
            "timeline_peak_ratio_min": TIMELINE_PEAK_RATIO_MIN,
            "timeline_peak_margin": TIMELINE_PEAK_MARGIN,
            "timeline_strict_hamming_thresh": TIMELINE_STRICT_HAMMING_THRESH,
        },
        {
            "combo_id": "strict90",
            "timeline_duration_ratio_min": TIMELINE_DURATION_RATIO_MIN,
            "timeline_strict_min_overlap_s": 90.0,
            "timeline_long_overlap_override_s": TIMELINE_LONG_OVERLAP_OVERRIDE_S,
            "timeline_peak_ratio_min": TIMELINE_PEAK_RATIO_MIN,
            "timeline_peak_margin": TIMELINE_PEAK_MARGIN,
            "timeline_strict_hamming_thresh": TIMELINE_STRICT_HAMMING_THRESH,
        },
        {
            "combo_id": "strict110",
            "timeline_duration_ratio_min": TIMELINE_DURATION_RATIO_MIN,
            "timeline_strict_min_overlap_s": 110.0,
            "timeline_long_overlap_override_s": TIMELINE_LONG_OVERLAP_OVERRIDE_S,
            "timeline_peak_ratio_min": TIMELINE_PEAK_RATIO_MIN,
            "timeline_peak_margin": TIMELINE_PEAK_MARGIN,
            "timeline_strict_hamming_thresh": TIMELINE_STRICT_HAMMING_THRESH,
        },
        {
            "combo_id": "long180",
            "timeline_duration_ratio_min": TIMELINE_DURATION_RATIO_MIN,
            "timeline_strict_min_overlap_s": TIMELINE_STRICT_MIN_OVERLAP_S,
            "timeline_long_overlap_override_s": 180.0,
            "timeline_peak_ratio_min": TIMELINE_PEAK_RATIO_MIN,
            "timeline_peak_margin": TIMELINE_PEAK_MARGIN,
            "timeline_strict_hamming_thresh": TIMELINE_STRICT_HAMMING_THRESH,
        },
        {
            "combo_id": "long240",
            "timeline_duration_ratio_min": TIMELINE_DURATION_RATIO_MIN,
            "timeline_strict_min_overlap_s": TIMELINE_STRICT_MIN_OVERLAP_S,
            "timeline_long_overlap_override_s": 240.0,
            "timeline_peak_ratio_min": TIMELINE_PEAK_RATIO_MIN,
            "timeline_peak_margin": TIMELINE_PEAK_MARGIN,
            "timeline_strict_hamming_thresh": TIMELINE_STRICT_HAMMING_THRESH,
        },
        {
            "combo_id": "peak1.06",
            "timeline_duration_ratio_min": TIMELINE_DURATION_RATIO_MIN,
            "timeline_strict_min_overlap_s": TIMELINE_STRICT_MIN_OVERLAP_S,
            "timeline_long_overlap_override_s": TIMELINE_LONG_OVERLAP_OVERRIDE_S,
            "timeline_peak_ratio_min": 1.06,
            "timeline_peak_margin": 1,
            "timeline_strict_hamming_thresh": TIMELINE_STRICT_HAMMING_THRESH,
        },
        {
            "combo_id": "strict_h13",
            "timeline_duration_ratio_min": TIMELINE_DURATION_RATIO_MIN,
            "timeline_strict_min_overlap_s": TIMELINE_STRICT_MIN_OVERLAP_S,
            "timeline_long_overlap_override_s": TIMELINE_LONG_OVERLAP_OVERRIDE_S,
            "timeline_peak_ratio_min": TIMELINE_PEAK_RATIO_MIN,
            "timeline_peak_margin": TIMELINE_PEAK_MARGIN,
            "timeline_strict_hamming_thresh": 13,
        },
        {
            "combo_id": "recall_a",
            "timeline_duration_ratio_min": 0.08,
            "timeline_strict_min_overlap_s": 90.0,
            "timeline_long_overlap_override_s": 180.0,
            "timeline_peak_ratio_min": 1.06,
            "timeline_peak_margin": 1,
            "timeline_strict_hamming_thresh": TIMELINE_STRICT_HAMMING_THRESH,
        },
        {
            "combo_id": "recall_b",
            "timeline_duration_ratio_min": 0.10,
            "timeline_strict_min_overlap_s": 90.0,
            "timeline_long_overlap_override_s": 200.0,
            "timeline_peak_ratio_min": 1.06,
            "timeline_peak_margin": 1,
            "timeline_strict_hamming_thresh": TIMELINE_STRICT_HAMMING_THRESH,
        },
        {
            "combo_id": "balanced_a",
            "timeline_duration_ratio_min": 0.10,
            "timeline_strict_min_overlap_s": 100.0,
            "timeline_long_overlap_override_s": 180.0,
            "timeline_peak_ratio_min": 1.06,
            "timeline_peak_margin": 1,
            "timeline_strict_hamming_thresh": TIMELINE_STRICT_HAMMING_THRESH,
        },
        {
            "combo_id": "strict_combo",
            "timeline_duration_ratio_min": 0.12,
            "timeline_strict_min_overlap_s": 110.0,
            "timeline_long_overlap_override_s": 240.0,
            "timeline_peak_ratio_min": 1.10,
            "timeline_peak_margin": 3,
            "timeline_strict_hamming_thresh": 13,
        },
    ])

    rows: list[dict] = []
    print(f"[tune][timeline] evaluating {len(combos)} combo(s)...", flush=True)
    t0 = time.time()
    for n, combo in enumerate(combos, 1):
        matcher_params = dict(base_params)
        matcher_params["strict_min_overlap_s"] = combo["timeline_strict_min_overlap_s"]
        matcher_params["long_overlap_override_s"] = combo["timeline_long_overlap_override_s"]
        matcher_params["peak_ratio_min"] = combo["timeline_peak_ratio_min"]
        matcher_params["peak_margin"] = combo["timeline_peak_margin"]
        matcher_params["strict_hamming_thresh"] = combo["timeline_strict_hamming_thresh"]

        metrics = _evaluate_tuning_combo(
            entries=entries,
            dataset=dataset,
            matcher_params=matcher_params,
            duration_ratio_min=combo["timeline_duration_ratio_min"],
        )
        row = dict(combo)
        row.update(metrics)
        rows.append(row)
        if (n == len(combos)) or (n % max(1, len(combos) // 5) == 0):
            elapsed = time.time() - t0
            print(
                f"[tune][timeline] {n}/{len(combos)} combos - {format_duration_auto(elapsed)} elapsed",
                flush=True,
            )

    best = _choose_best_tuning_combo(rows)
    if not best:
        return {}, pd.DataFrame(rows)

    tuned_kwargs = {
        "timeline_duration_ratio_min": float(best["timeline_duration_ratio_min"]),
        "timeline_strict_min_overlap_s": float(best["timeline_strict_min_overlap_s"]),
        "timeline_long_overlap_override_s": float(best["timeline_long_overlap_override_s"]),
        "timeline_peak_ratio_min": float(best["timeline_peak_ratio_min"]),
        "timeline_peak_margin": int(best["timeline_peak_margin"]),
        "timeline_strict_hamming_thresh": int(best["timeline_strict_hamming_thresh"]),
    }
    print(
        "[tune][timeline] selected "
        f"{best.get('combo_id')} "
        f"(recall={float(best.get('recall', 0.0)):.3f}, "
        f"precision={float(best.get('precision', 0.0)):.3f}, "
        f"fpr={float(best.get('false_positive_rate', 0.0)):.3f})",
        flush=True,
    )
    return tuned_kwargs, pd.DataFrame(rows)


def auto_tune_timeline_from_reports(
    *,
    directories: list[str],
    truth_report_path: str,
    tuning_report_path: str,
    expected_parts_per_b: int = 2,
    enable_timeline: bool = True,
) -> dict:
    """
    Replay cached timeline fingerprints against a silver-truth set to pick better
    timeline gates. Writes a tuning workbook and returns kwargs for
    `find_video_duplicates`.
    """
    timeline_kwargs: dict = {}
    timeline_table = pd.DataFrame()
    summary_df = pd.DataFrame()

    positives_by_b, _positive_pairs, hard_negative_pairs = _build_silver_truth_from_consolidated(
        truth_report_path,
        expected_parts_per_b=expected_parts_per_b,
    )
    if not positives_by_b:
        print("[tune] no silver truth available; using default mode parameters.", flush=True)
        return {"timeline": {}}
    if enable_timeline:
        timeline_kwargs, timeline_table = _tune_timeline_from_cache(
            directories,
            positives_by_b,
            hard_negative_pairs,
        )
    summary_df = pd.DataFrame([{
        "truth_report": truth_report_path,
        "positive_file_b_groups": len(positives_by_b),
        "positive_pairs": sum(len(v) for v in positives_by_b.values()),
        "hard_negative_pairs": len(hard_negative_pairs),
        "tuning_mode": "cache_replay",
    }])

    try:
        os.makedirs(os.path.dirname(tuning_report_path) or ".", exist_ok=True)
        with ExcelWriter(tuning_report_path, engine="openpyxl") as writer:
            chosen_rows = []
            if timeline_kwargs:
                chosen_rows.append({"mode": "timeline", **timeline_kwargs})
            chosen_df = pd.DataFrame(chosen_rows if chosen_rows else [{"mode": "timeline"}])
            chosen_df.to_excel(writer, index=False, sheet_name="Chosen")
            format_excel_sheet(chosen_df, writer.sheets["Chosen"])

            if summary_df.empty:
                summary_df = pd.DataFrame([{"truth_report": truth_report_path}])
            summary_df.to_excel(writer, index=False, sheet_name="TruthSummary")
            format_excel_sheet(summary_df, writer.sheets["TruthSummary"])

            if not timeline_table.empty:
                timeline_sorted = timeline_table.sort_values(
                    by=["recall", "score", "precision"],
                    ascending=[False, False, False],
                ).reset_index(drop=True)
                timeline_sorted.to_excel(writer, index=False, sheet_name="TimelineCombos")
                format_excel_sheet(timeline_sorted, writer.sheets["TimelineCombos"])
        print(f"[tune] wrote tuning report: {tuning_report_path}", flush=True)
    except Exception as e:
        print(f"[tune] failed writing tuning report: {e}", flush=True)

    return {"timeline": timeline_kwargs}
