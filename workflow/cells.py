"""Turning workbook cell values into text, numbers and file names."""

from __future__ import annotations

import math
import os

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
    parts = text.split(":")
    if len(parts) == 3:
        try:
            return (float(parts[0]) * 3600.0) + (float(parts[1]) * 60.0) + float(parts[2])
        except Exception:
            return None
    return None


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
    raw = sanitize_filename(name)
    base, ext = os.path.splitext(raw)
    if ext:
        return base or raw, ext
    return raw, default_ext


def format_hms(seconds: float) -> str:
    total = max(0, int(round(float(seconds))))
    h = total // 3600
    m = (total % 3600) // 60
    s = total % 60
    return f"{h:02d}-{m:02d}-{s:02d}"
