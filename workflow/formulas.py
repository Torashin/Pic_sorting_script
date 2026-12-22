"""Just enough of Excel's IF() to read a status formula that has no saved value."""

from __future__ import annotations

import re

from workflow.cells import safe_text


def _split_excel_args(text: str) -> list[str]:
    parts: list[str] = []
    current: list[str] = []
    depth = 0
    in_string = False
    i = 0
    while i < len(text):
        ch = text[i]
        if ch == '"':
            in_string = not in_string
            current.append(ch)
        elif not in_string and ch == '(':
            depth += 1
            current.append(ch)
        elif not in_string and ch == ')':
            depth = max(0, depth - 1)
            current.append(ch)
        elif not in_string and depth == 0 and ch == ',':
            parts.append("".join(current).strip())
            current = []
        else:
            current.append(ch)
        i += 1
    parts.append("".join(current).strip())
    return parts


def _excel_col_letters_to_index(letters: str) -> int | None:
    letters = "".join(ch for ch in letters.upper() if "A" <= ch <= "Z")
    if not letters:
        return None
    out = 0
    for ch in letters:
        out = (out * 26) + (ord(ch) - ord("A") + 1)
    return out - 1


def _eval_excel_condition(expr: str, row_values: list[object]) -> bool | None:
    expr = expr.strip()
    m_eq = re.fullmatch(r'([A-Z]+)\d+\s*=\s*"([^"]*)"', expr, flags=re.IGNORECASE)
    if m_eq:
        idx = _excel_col_letters_to_index(m_eq.group(1))
        if idx is None or idx >= len(row_values):
            return None
        return safe_text(row_values[idx]) == m_eq.group(2)
    m_neq = re.fullmatch(r'([A-Z]+)\d+\s*<>\s*"([^"]*)"', expr, flags=re.IGNORECASE)
    if m_neq:
        idx = _excel_col_letters_to_index(m_neq.group(1))
        if idx is None or idx >= len(row_values):
            return None
        return safe_text(row_values[idx]) != m_neq.group(2)
    return None


def _eval_excel_text_formula(formula: str, row_values: list[object]) -> str | None:
    text = safe_text(formula)
    if not text.startswith("="):
        return None
    body = text[1:].strip()
    m_if = re.fullmatch(r'IF\((.*)\)', body, flags=re.IGNORECASE)
    if not m_if:
        return None
    args = _split_excel_args(m_if.group(1))
    if len(args) != 3:
        return None
    cond_expr, true_expr, false_expr = args
    cond_expr = cond_expr.strip()
    cond_result: bool | None = None
    m_and = re.fullmatch(r'AND\((.*)\)', cond_expr, flags=re.IGNORECASE)
    m_or = re.fullmatch(r'OR\((.*)\)', cond_expr, flags=re.IGNORECASE)
    if m_and:
        conds = _split_excel_args(m_and.group(1))
        vals = [_eval_excel_condition(c, row_values) for c in conds]
        if all(v is not None for v in vals):
            cond_result = all(bool(v) for v in vals)
    elif m_or:
        conds = _split_excel_args(m_or.group(1))
        vals = [_eval_excel_condition(c, row_values) for c in conds]
        if all(v is not None for v in vals):
            cond_result = any(bool(v) for v in vals)
    else:
        cond_result = _eval_excel_condition(cond_expr, row_values)
    if cond_result is None:
        return None

    def _parse_text_literal(expr: str) -> str | None:
        expr = expr.strip()
        m = re.fullmatch(r'"([^"]*)"', expr)
        if m:
            return m.group(1)
        return None

    return _parse_text_literal(true_expr) if cond_result else _parse_text_literal(false_expr)


def resolve_execution_status(raw_value: object, value_value: object, row_values: list[object]) -> str:
    resolved = safe_text(value_value)
    if resolved:
        return resolved
    raw_text = safe_text(raw_value)
    if raw_text.startswith("="):
        evaluated = _eval_excel_text_formula(raw_text, row_values)
        if evaluated is not None:
            return evaluated
    return raw_text
