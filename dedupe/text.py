"""Text and cell formatting shared by the scans and reports."""

from __future__ import annotations

import math

import numpy as np


def format_mmss(seconds: float | None) -> str | None:
    """Pretty mm:ss for subset offsets; returns None if value is None/NaN/inf."""
    if seconds is None or not math.isfinite(seconds):
        return None
    s = int(round(seconds))
    m, s = divmod(abs(s), 60)
    sign = "-" if seconds < 0 else ""
    return f"{sign}{m:d}:{s:02d}"


def format_duration_auto(seconds: float | None) -> str:
    """
    Human-readable duration for logs:
      - < 60 s: seconds
      - < 60 min: minutes
      - otherwise: hours
    """
    if seconds is None:
        return "n/a"
    try:
        s = float(seconds)
    except Exception:
        return "n/a"
    if not math.isfinite(s):
        return "n/a"
    s = max(0.0, s)
    if s < 60.0:
        return f"{s:.1f}s"
    if s < 3600.0:
        return f"{(s / 60.0):.1f}m"
    return f"{(s / 3600.0):.1f}h"


def safe_text_cell(value: object) -> str:
    """Normalize missing-ish values to empty text for Excel-facing string cells."""
    if value is None:
        return ""
    if isinstance(value, float) and np.isnan(value):
        return ""
    text = str(value).strip()
    if text.lower() in {"", "nan", "none", "null", "nat"}:
        return ""
    return str(value)


def month_year_str(year: int | None, month: int | None) -> str:
    if year is None or month is None:
        return ""
    y = int(year)
    m = int(month)
    if y <= 0 or m < 1 or m > 12:
        return ""
    return f"{y:04d}-{m:02d}"


def month_year_index(year: int, month: int) -> int:
    return int(year) * 12 + int(month)


def normalize_col_name(col: str) -> str:
    return col.strip().lower().replace(" ", "_")


def unique_in_order(items: list[str]) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for item in items:
        if item not in seen:
            seen.add(item)
            out.append(item)
    return out
