"""Turning workbook cell values into text, numbers and file names."""

from __future__ import annotations

import math
import os

from dedupe.settings import EXTS

EXECUTE_STATUS_VALUES = {"run", "ready", "queued", "queue", "selected", "go", "yes", "approved"}


def safe_text(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        text = value.strip()
        return "" if text.lower() in {"nan", "nat", "none"} else text
    return str(value).strip()


def coerce_seconds(value: object) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if hasattr(value, "total_seconds"):
        try:
            return float(value.total_seconds())
        except Exception:
            return None
    if isinstance(value, (int, float)):
        if math.isnan(float(value)):
            return None
        return float(value)
    text = safe_text(value)
    if not text:
        return None
    try:
        return float(text)
    except Exception:
        pass
    # "0 days 00:01:30" is how a duration column mixed with text gets rewritten.
    days, _, clock = text.rpartition(" day")
    parts = clock.lstrip("s ").split(":")
    if len(parts) not in (2, 3):
        return None
    try:
        seconds = 0.0
        for part in parts:
            seconds = seconds * 60.0 + float(part)
        return seconds + 86400.0 * float(days or 0)
    except ValueError:
        return None


def path_key(path: str) -> str:
    """Two spellings of one file give the same key."""
    return os.path.normcase(os.path.abspath(path))


def normalize_keyframe_mode(value: object) -> str:
    inside = safe_text(value).lower() in {"inside", "inward", "exclude", "trim"}
    return "inside" if inside else "cover"


def should_execute(status: str) -> bool:
    return "".join(ch for ch in safe_text(status).lower() if ch.isalpha()) in EXECUTE_STATUS_VALUES


def sanitize_filename(name: str) -> str:
    bad = '<>:"/\\|?*'
    out = "".join("_" if ch in bad else ch for ch in safe_text(name))
    return out.strip().rstrip(". ")


def split_ext(name: str, default_ext: str) -> tuple[str, str]:
    """A dot is part of the name ("Xmas 12.05.1998") unless what follows is a video extension."""
    raw = sanitize_filename(name)
    base, ext = os.path.splitext(raw)
    if base and ext.lower() in EXTS | {".ts", ".webm"}:
        return base, ext
    return raw, default_ext


def format_hms(seconds: float) -> str:
    total = max(0, int(round(float(seconds))))
    h = total // 3600
    m = (total % 3600) // 60
    s = total % 60
    return f"{h:02d}-{m:02d}-{s:02d}"
