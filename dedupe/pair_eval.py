"""Run the offset matcher over candidate pairs, in worker processes when asked."""

from __future__ import annotations

import multiprocessing as mp
import time

from dedupe.pair_match import eval_pair_worker, init_pair_worker, spawn_pool_supported_in_this_launch


def iter_pair_results(
    label: str,
    pairs: list[tuple[int, int]],
    entries: list[dict],
    params: dict,
    *,
    workers: int,
    chunksize: int,
):
    """
    Yield ((i, j, ok, offset_s, votes, overlap_s), seconds) per pair.
    seconds is the time the pair took, or None when a pool evaluated it.
    votes is -1 for a pair skipped for lack of memory.
    """
    # Report rows follow this order, so it must not depend on which worker finishes first.
    pairs = sorted(pairs)
    use_pool = workers > 1 and len(pairs) > 0
    if use_pool:
        spawn_ok, launch_desc = spawn_pool_supported_in_this_launch()
        if not spawn_ok:
            print(
                f"[{label}] multiprocessing disabled for this launch context ({launch_desc}); "
                "falling back to single worker.",
                flush=True,
            )
            use_pool = False
    print(f"[stage] evaluating {label} candidates - {len(pairs)} pair(s)", flush=True)
    if use_pool:
        with mp.get_context("spawn").Pool(
            processes=workers,
            initializer=init_pair_worker,
            initargs=(entries, params),
        ) as pool:
            for result in pool.imap(eval_pair_worker, pairs, chunksize=chunksize):
                yield result, None
        return
    init_pair_worker(entries, params)
    for pair in pairs:
        t0 = time.time()
        result = eval_pair_worker(pair)
        yield result, time.time() - t0
