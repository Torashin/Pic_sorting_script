"""Arithmetic on lists of (start_s, end_s) intervals."""

from __future__ import annotations




def merge_intervals_simple(intervals: list[tuple[float, float]], *, gap_tolerance_s: float = 0.0) -> list[tuple[float, float]]:
    """Merge [start,end] intervals with optional gap tolerance."""
    if not intervals:
        return []
    segs = sorted((float(a), float(b)) for a, b in intervals if b > a)
    if not segs:
        return []
    out: list[tuple[float, float]] = []
    cur_s, cur_e = segs[0]
    gap = max(0.0, float(gap_tolerance_s))
    for s, e in segs[1:]:
        if s <= (cur_e + gap):
            if e > cur_e:
                cur_e = e
        else:
            out.append((cur_s, cur_e))
            cur_s, cur_e = s, e
    out.append((cur_s, cur_e))
    return out


def segments_to_text(segments: list[tuple[float, float]], *, max_items: int = 64) -> str:
    """Compact segment serializer for Excel cells."""
    if not segments:
        return ""
    parts: list[str] = []
    for i, (s0, s1) in enumerate(segments):
        if i >= max_items:
            parts.append("...")
            break
        parts.append(f"{float(s0):.1f}-{float(s1):.1f}")
    return "; ".join(parts)


def parse_segments_text(text: str) -> list[tuple[float, float]]:
    if not isinstance(text, str) or not text.strip():
        return []
    out: list[tuple[float, float]] = []
    for part in text.split(";"):
        part = part.strip()
        if not part or "-" not in part:
            continue
        left, right = part.split("-", 1)
        try:
            s = float(left.strip())
            e = float(right.strip())
        except Exception:
            continue
        if e > s:
            out.append((s, e))
    return merge_intervals_simple(out, gap_tolerance_s=0.0)


def interval_complement(
    intervals: list[tuple[float, float]],
    *,
    start_s: float,
    end_s: float,
) -> list[tuple[float, float]]:
    lo = float(start_s)
    hi = float(end_s)
    if hi <= lo:
        return []
    segs = merge_intervals_simple(
        [(max(lo, float(s)), min(hi, float(e))) for s, e in intervals if float(e) > float(s)],
        gap_tolerance_s=0.0,
    )
    out: list[tuple[float, float]] = []
    cursor = lo
    for s, e in segs:
        if s > cursor:
            out.append((cursor, s))
        cursor = max(cursor, e)
    if cursor < hi:
        out.append((cursor, hi))
    return [(s, e) for s, e in out if e > s]


def intersect_intervals_simple(
    left: list[tuple[float, float]],
    right: list[tuple[float, float]],
) -> list[tuple[float, float]]:
    """Return intersection of two interval lists."""
    if not left or not right:
        return []
    a = merge_intervals_simple(left, gap_tolerance_s=0.0)
    b = merge_intervals_simple(right, gap_tolerance_s=0.0)
    out: list[tuple[float, float]] = []
    i = 0
    j = 0
    while i < len(a) and j < len(b):
        a0, a1 = a[i]
        b0, b1 = b[j]
        x0 = max(float(a0), float(b0))
        x1 = min(float(a1), float(b1))
        if x1 > x0:
            out.append((x0, x1))
        if a1 <= b1:
            i += 1
        else:
            j += 1
    return out
