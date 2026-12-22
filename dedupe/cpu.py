"""Size worker pools so the machine stays usable during a long scan."""

from __future__ import annotations

import os


def auto_worker_count(cap: int | None = None) -> int:
    """Workers to use when the setting is automatic: one core (two threads) stays free."""
    workers = max(1, (os.cpu_count() or 1) - 2)
    return workers if cap is None else min(workers, max(1, int(cap)))
