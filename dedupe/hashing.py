"""Perceptual-hash helpers: conversion, filtering and candidate lookup."""

from __future__ import annotations

import math
from itertools import chain
from typing import List, Tuple

import cv2
import numpy as np

from dedupe.settings import MAX_SAMPLES, MIN_SAMPLES


def hex_to_vec(hex_str: str) -> np.ndarray:
    """Convert a 64-bit hex string into a 64-dim 0/1 float32 vector (legacy FAISS embedding)."""
    ba   = bytes.fromhex(hex_str)
    bits = np.unpackbits(np.frombuffer(ba, dtype=np.uint8))
    return bits.astype("float32")


def calculate_target_samples(duration: float) -> int:
    """Legacy: choose sparse sample count via log curve; clamp to [MIN_SAMPLES, MAX_SAMPLES]."""
    if duration <= 0:
        return MIN_SAMPLES
    samples = int(math.log(duration + 1, 10) * 12)
    return max(MIN_SAMPLES, min(samples, MAX_SAMPLES))


def average_hex(pairs: List[Tuple[str, float]]) -> str:
    """Legacy: average many 64-bit pHashes (hex) into one 64-bit hex by bit-wise majority."""
    hexes = [h for (h, _) in pairs]
    if not hexes:
        return "0" * 16
    bits = np.stack([hex_to_vec(h) for h in hexes])
    avg_bits = (bits.mean(axis=0) >= 0.5).astype(np.uint8)
    return np.packbits(avg_bits).tobytes().hex()


def hamming_hex(a: str, b: str) -> int:
    """Legacy: Hamming distance between two 64-bit pHashes stored as hex strings."""
    return bin(int(a, 16) ^ int(b, 16)).count("1")


def hamming_int(a: int, b: int) -> int:
    return (a ^ b).bit_count()


def bytes_to_int64(h: bytes) -> int:
    return int.from_bytes(h, byteorder="big", signed=False)


def filter_hash_seq(
    seq: list[tuple[float, int]],
    *,
    min_bitcount: int | None = None,
    max_bitcount: int | None = None,
    collapse_runs: bool = True,
) -> list[tuple[float, int]]:
    """
    Remove low-information hashes and optionally collapse consecutive duplicate hashes.
    This reduces repeated false votes from steady hum/silence-like segments.
    """
    out: list[tuple[float, int]] = []
    last_h: int | None = None
    for t, h in seq:
        bc = h.bit_count()
        if min_bitcount is not None and bc < min_bitcount:
            continue
        if max_bitcount is not None and bc > max_bitcount:
            continue
        if collapse_runs and last_h == h:
            continue
        out.append((t, h))
        last_h = h
    return out


def longest_time_run(times: list[float], hop_s: float, *, gap_mult: float = 1.5) -> float:
    if not times:
        return 0.0
    # Unique-and-sort to avoid double-counting duplicate t_a hits.
    seq = sorted(set(times))
    run_start = seq[0]
    run_last = seq[0]
    longest = 0.0
    max_gap = max(float(hop_s), float(hop_s) * max(1.0, float(gap_mult)))
    for t in seq[1:]:
        if t - run_last <= max_gap:
            run_last = t
        else:
            longest = max(longest, run_last - run_start)
            run_start = t
            run_last = t
    longest = max(longest, run_last - run_start)
    return longest + hop_s


def build_audio_lsh(
    seq: list[tuple[float, int]], total_bits: int, chunks: int
) -> tuple[list[dict[int, list[int]]], list[tuple[int, int]]]:
    """Index seq by each chunk of the hash. Returns (tables, (shift, mask) per table)."""
    # Spread the bits evenly: a short last chunk (1 bit for 31 bits in 7) buckets half of everything.
    width, extra = divmod(total_bits, chunks)
    layout: list[tuple[int, int]] = []
    shift = 0
    for c in range(chunks):
        bits = width + (c < extra)
        layout.append((shift, (1 << bits) - 1))
        shift += bits
    tables: list[dict[int, list[int]]] = [dict() for _ in range(chunks)]
    for idx, (_t, h) in enumerate(seq):
        for table, (shift, mask) in zip(tables, layout):
            table.setdefault((h >> shift) & mask, []).append(idx)
    return tables, layout


def _most_shared(shared: np.ndarray, count: int) -> list[int]:
    """
    The count indices found in the most buckets (shared[i] is how many hold i), so
    near-identical hashes are never the ones dropped. The last, tied group is
    sampled evenly along the sequence.
    """
    at_level = np.bincount(shared)
    level = len(at_level) - 1
    taken = 0
    while level > 1 and taken + at_level[level] < count:
        taken += at_level[level]
        level -= 1
    chosen = shared > level
    tied = np.flatnonzero(shared == level)
    need = count - int(taken)
    chosen[tied[np.arange(need) * len(tied) // need]] = True
    return np.flatnonzero(chosen).tolist()


def collect_lsh_candidates(
    *,
    hash_value: int,
    tables: list[dict[int, list[int]]],
    layout: list[tuple[int, int]],
    max_candidates_per_frame: int | None,
    rank_candidates: bool = False,
) -> list[int]:
    """
    Collect candidate indices from LSH buckets with bounded memory.
    For very hot buckets, sample deterministically instead of materializing giant unions.
    rank_candidates keeps the most-shared indices rather than a sample when there are
    too many. Audio needs it; timeline results are tuned on the sample.
    """
    bucket_lists: list[list[int]] = []
    total_bucket_items = 0
    for table, (shift, mask) in zip(tables, layout):
        bucket = table.get((hash_value >> shift) & mask)
        if not bucket:
            continue
        bucket_lists.append(bucket)
        total_bucket_items += len(bucket)

    if not bucket_lists:
        return []

    max_cands = None if max_candidates_per_frame is None else max(1, int(max_candidates_per_frame))
    if max_cands is None:
        candidates: set[int] = set()
        for bucket in bucket_lists:
            candidates.update(bucket)
        return list(candidates)

    # Small enough: build the exact union, then cut it down if needed.
    if total_bucket_items <= max(20_000, max_cands * 20):
        if rank_candidates and total_bucket_items > max_cands:
            shared = np.bincount(np.fromiter(chain.from_iterable(bucket_lists), np.intp, total_bucket_items))
            if np.count_nonzero(shared) > max_cands:
                return _most_shared(shared, max_cands)
        candidates_exact: set[int] = set()
        for bucket in bucket_lists:
            candidates_exact.update(bucket)
        if len(candidates_exact) <= max_cands:
            return list(candidates_exact)
        cand_list = sorted(candidates_exact)
        step = max(1, len(cand_list) // max_cands)
        return cand_list[::step][:max_cands]

    # Hot-bucket path: deterministic sampling without giant unions.
    picked: set[int] = set()
    per_bucket_target = max(1, max_cands // len(bucket_lists))
    for bucket in bucket_lists:
        blen = len(bucket)
        step = max(1, blen // per_bucket_target)
        start = (blen // 3) % step
        for idx in range(start, blen, step):
            picked.add(bucket[idx])
            if len(picked) >= max_cands:
                break
        if len(picked) >= max_cands:
            break

    if len(picked) < max_cands:
        # Top-up with simple edge picks.
        for bucket in bucket_lists:
            if len(picked) >= max_cands:
                break
            if bucket:
                picked.add(bucket[0])
                if len(picked) >= max_cands:
                    break
                picked.add(bucket[-1])

    if len(picked) > max_cands:
        return sorted(picked)[:max_cands]
    return list(picked)


def iter_hash_matches(
    seq_a: list[tuple[float, int]],
    seq_b: list[tuple[float, int]],
    *,
    total_bits: int,
    hamming_thresh: int,
    lsh_chunks: int,
    brute_limit: int | None,
    max_candidates_per_frame: int | None,
    later_only: bool = False,
    rank_candidates: bool = False,
):
    """
    Yield (t_a, t_b, hamming) for every near-identical hash pair.
    Small inputs are compared exhaustively, large ones through LSH buckets.
    later_only is for matching a sequence with itself: each pair is visited once.
    """
    if brute_limit is not None and len(seq_a) * len(seq_b) <= brute_limit:
        for i, (t_a, h_a) in enumerate(seq_a):
            for t_b, h_b in (seq_b[i + 1:] if later_only else seq_b):
                hd = (h_a ^ h_b).bit_count()
                if hd <= hamming_thresh:
                    yield t_a, t_b, hd
        return
    tables, layout = build_audio_lsh(seq_b, total_bits, lsh_chunks)
    for i, (t_a, h_a) in enumerate(seq_a):
        for j in collect_lsh_candidates(
            hash_value=h_a,
            tables=tables,
            layout=layout,
            max_candidates_per_frame=max_candidates_per_frame,
            rank_candidates=rank_candidates,
        ):
            if later_only and j <= i:
                continue
            t_b, h_b = seq_b[j]
            hd = (h_a ^ h_b).bit_count()
            if hd <= hamming_thresh:
                yield t_a, t_b, hd


def phash64_from_gray(gray: np.ndarray) -> bytes:
    # Input is already 3232 gray from FFmpeg
    g32 = gray.astype(np.float32)
    dct = cv2.dct(g32)
    low = dct[:8, :8]
    med = float(np.median(low))
    bits = (low > med).astype(np.uint8).flatten()
    out = bytearray()
    byte = 0
    for i, b in enumerate(bits):
        byte = (byte << 1) | int(b)
        if (i % 8) == 7:
            out.append(byte & 0xFF)
            byte = 0
    return bytes(out)


def hamming64(a: bytes, b: bytes) -> int:
    """Hamming distance between two 8-byte pHashes (64 bits)."""
    if len(a) != 8 or len(b) != 8:
        raise ValueError("Expected 8-byte hashes")
    return (int.from_bytes(a, "big") ^ int.from_bytes(b, "big")).bit_count()


def hash_bytes_to_hex_list(seq: list[tuple[float, bytes]]) -> list[tuple[float, str]]:
    """JSON cant store bytes; store each 8-byte pHash as hex. Timestamps already rounded to 0.1 s."""
    return [(float(t), h.hex()) for t, h in seq]


def hash_hex_to_bytes_list(seq: list[tuple[float, str]]) -> list[tuple[float, bytes]]:
    """Decode JSON-stored [(t, 'hex'), ] to [(t, bytes), ] for runtime matching."""
    return [(float(t), bytes.fromhex(hx)) for t, hx in seq]
