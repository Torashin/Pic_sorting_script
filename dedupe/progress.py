"""Progress and cache-plan lines printed by the scans."""

from __future__ import annotations

from collections import Counter

from dedupe.text import format_duration_auto


def eta_text(done: int, total: int, elapsed: float) -> str:
    eta = max(0.0, (total - done) * (elapsed / done)) if done else 0.0
    return f"{format_duration_auto(elapsed)} elapsed - ETA {format_duration_auto(eta)}"


def percent(done: int, total: int) -> int:
    return int(round(100 * done / total)) if total else 100


def reasons_text(reasons: Counter) -> str:
    return ", ".join(f"{k}={reasons[k]}" for k in sorted(reasons))


def miss_reason(state: dict) -> str:
    return str(state.get("cache_miss_reason") or "unknown")


def print_cache_plan(label: str, paths: list[str], inspect) -> int:
    """Say how many files are already cached; return how many must be computed."""
    states = []
    for path in paths:
        try:
            states.append(inspect(path))
        except OSError:
            pass  # reported when the scan reads the file
    reasons = Counter(miss_reason(s) for s in states if not s.get("cache_hit"))
    to_compute = sum(reasons.values())
    print(f"[{label}-cache] plan: cached={len(states) - to_compute}, to_compute={to_compute}", flush=True)
    if reasons:
        print(f"[{label}-cache] plan reasons: {reasons_text(reasons)}", flush=True)
    return to_compute
