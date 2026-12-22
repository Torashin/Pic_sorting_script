"""Carry the user's entries in the consolidated workbook over to the next one."""

from __future__ import annotations

import datetime
import os
import re
from dataclasses import dataclass, field

import pandas as pd
from openpyxl import Workbook, load_workbook
from openpyxl.formula.translate import Translator
from openpyxl.utils import get_column_letter

from dedupe.report_files import archived_copies
from dedupe.text import normalize_col_name, safe_text_cell
from dedupe.video_files import normalize_path
from dedupe.workbook_state import (
    CARRIED_OVER_SHEET_COLUMNS,
    EDIT_PLAN_SHEET_COLUMNS,
    REMUX_USER_COLUMNS,
    RENAME_USER_COLUMNS,
)

QUEUE_SHEETS = ("Rename_Queue", "Rename_Done")
REMUX_SHEETS = ("Remux_Plan", "Remux_Short")

Entries = dict[str, object]
SegmentKey = tuple[str, float, float]


@dataclass(frozen=True)
class TypedFormula:
    """A formula the user typed, the cell it was in, and the result Excel stored for it."""
    text: str
    cell: str
    result: object = None

    def __str__(self) -> str:
        return safe_text_cell(self.result)

    def text_at(self, cell: str, *, rows_moved: bool = True) -> str:
        """
        The formula for the cell it goes in now, adjusted the way Excel adjusts one that is copied.

        A formula that uses other rows becomes its result if rows_moved, because those
        rows may hold other tapes now.
        """
        if cell == self.cell and not rows_moved:
            return self.text
        outside_quotes = re.sub(r'"[^"]*"', "", self.text)
        own_row = re.search(r"\d+", self.cell).group()
        rows = set(re.findall(r"(?<![A-Za-z0-9_$])\$?[A-Z]{1,3}(\d+)", outside_quotes))
        only_own_row = rows <= {own_row} and "!" not in outside_quotes and not re.search(r"\$\d", outside_quotes)
        if rows_moved and not only_own_row:
            if self.result is None:
                print(f"[consolidate] warning: dropped the formula {self.text} from {self.cell}. It uses other rows, "
                      "and Excel had not saved its result. The backup of the workbook still has it.", flush=True)
            return str(self)
        return Translator(self.text, origin=self.cell).translate_formula(cell)


def _entry(value: object) -> object:
    return value if isinstance(value, TypedFormula) else safe_text_cell(value)


def _merge(first: Entries | None, second: Entries) -> Entries:
    """Filled-in cells of the second row win over the first."""
    return {name: second[name] or (first or {}).get(name, "") for name in second}


def _seconds(value: object) -> float | None:
    if isinstance(value, TypedFormula):
        value = value.result
    if isinstance(value, datetime.time):
        value = datetime.timedelta(hours=value.hour, minutes=value.minute, seconds=value.second,
                                   microseconds=value.microsecond)
    if isinstance(value, (datetime.timedelta, str)):
        number = pd.to_numeric(value, errors="coerce") if isinstance(value, str) else float("nan")
        value = pd.to_timedelta(value, errors="coerce").total_seconds() if pd.isna(number) else number
    number = pd.to_numeric(value, errors="coerce")
    return None if number is None or pd.isna(number) else float(number)


def _segment_key(path: str, start_s: float, end_s: float) -> SegmentKey:
    return normalize_path(path), round(start_s, 1), round(end_s, 1)


@dataclass
class PriorEdits:
    """What the user entered, by tape and by segment. Entries that get used are ticked off."""
    queue: dict[str, Entries] = field(default_factory=dict)
    remux: dict[SegmentKey, Entries] = field(default_factory=dict)
    edit_plan: pd.DataFrame = field(default_factory=lambda: pd.DataFrame(columns=EDIT_PLAN_SHEET_COLUMNS))
    # Entries are found by normalised path. These are the paths as the user saw them.
    shown_paths: dict[str, str] = field(default_factory=dict)
    _used: set = field(default_factory=set)

    def for_tape(self, path: str) -> Entries:
        key = normalize_path(path)
        self._used.add(key)
        return self.queue.get(key) or dict.fromkeys(RENAME_USER_COLUMNS, "")

    def for_segment(self, path: str, start_s: float, end_s: float) -> Entries:
        """
        The entries for this segment. A segment with changed ends gets only the notes of
        the old one: "done" or "run" was decided for other footage.
        """
        key = _segment_key(path, start_s, end_s)
        self._used.add(key)
        blank = dict.fromkeys(REMUX_USER_COLUMNS, "")
        return self.remux.get(key) or {**blank, "notes": self._similar_notes(*key)}

    def _similar_notes(self, path: str, start_s: float, end_s: float) -> object:
        scored = []
        for (old_path, old_start, old_end), entries in self.remux.items():
            shared = min(end_s, old_end) - max(start_s, old_start)
            if old_path == path and shared > 0.0:
                fraction = shared / (max(end_s, old_end) - min(start_s, old_start))
                scored.append((fraction, -abs(start_s - old_start) - abs(end_s - old_end), entries["notes"]))
        if not scored:
            return ""
        fraction, minus_shift_s, notes = max(scored, key=lambda item: item[:2])
        return notes if fraction >= 0.60 or minus_shift_s >= -30.0 else ""

    def unused_sheet(self) -> pd.DataFrame:
        """Entries for tapes and segments that are not in the new workbook."""
        rows = []
        for path, entries in self.queue.items():
            if path not in self._used and any(entries.values()):
                rows.append({"from_sheet": "Rename_Queue", "file_path": self.shown_paths[path],
                             "proposed_name": entries["proposed_new_name"], **entries})
        for key, entries in self.remux.items():
            if key not in self._used and any(entries.values()):
                path, start_s, end_s = key
                rows.append({"from_sheet": "Remux_Plan", "file_path": self.shown_paths[path],
                             "segment_start_s": start_s, "segment_end_s": end_s,
                             "proposed_name": entries["proposed_output_name"], **entries})
        if rows:
            print(
                f"[consolidate] kept {len(rows)} of your entries on the Carried_Over sheet, because their "
                "tape or segment is not in this workbook.",
                flush=True,
            )
        df = pd.DataFrame(rows, columns=CARRIED_OVER_SHEET_COLUMNS)
        # A formula makes no sense away from its own row.
        return df.map(lambda v: (str(v) or v.text.lstrip("=")) if isinstance(v, TypedFormula) else v)


def place_formulas(df: pd.DataFrame, *, rows_moved: bool = True) -> pd.DataFrame:
    """Turn carried formulas into text for the cells they will be written to. Call this last."""
    out = df.copy()
    for column_number, column in enumerate(out.columns, 1):
        if not out[column].map(lambda v: isinstance(v, TypedFormula)).any():
            continue
        letter = get_column_letter(column_number)
        out[column] = [
            v.text_at(f"{letter}{row}", rows_moved=rows_moved) if isinstance(v, TypedFormula) else v
            for row, v in enumerate(out[column], 2)
        ]
    return out


def _read_rows(values: Workbook, formulas: Workbook, sheet: str) -> tuple[list[str], list[Entries]]:
    """The header and the rows of a sheet, or nothing if the workbook has no such sheet."""
    if sheet not in values.sheetnames:
        return [], []
    result_rows = list(values[sheet].iter_rows(values_only=True))
    header = [safe_text_cell(name) for name in result_rows[0]] if result_rows else []
    rows = []
    for results, cells in zip(result_rows[1:], formulas[sheet].iter_rows(min_row=2)):
        row: Entries = {}
        for name, result, cell in zip(header, results, cells):
            if cell.data_type == "f":
                text = getattr(cell.value, "text", cell.value)  # array formulas come as objects
                result = TypedFormula("=" + text.removeprefix("="), cell.coordinate, result)
            if name:
                row[name] = result
        rows.append(row)
    return header, rows


def _read_queue(values: Workbook, formulas: Workbook, shown_paths: dict[str, str]) -> dict[str, Entries]:
    queue: dict[str, Entries] = {}
    for sheet in QUEUE_SHEETS:
        for row in _read_rows(values, formulas, sheet)[1]:
            path = safe_text_cell(row.get("file_path"))
            if path:
                key = normalize_path(path)
                shown_paths[key] = path
                queue[key] = _merge(queue.get(key), {name: _entry(row.get(name)) for name in RENAME_USER_COLUMNS})
    return queue


def _read_remux(values: Workbook, formulas: Workbook, shown_paths: dict[str, str]) -> dict[SegmentKey, Entries]:
    remux: dict[SegmentKey, Entries] = {}
    for sheet in REMUX_SHEETS:
        for row in _read_rows(values, formulas, sheet)[1]:
            path = safe_text_cell(row.get("source_file_path"))
            start_s, end_s = _seconds(row.get("segment_start_s")), _seconds(row.get("segment_end_s"))
            if path and start_s is not None and end_s is not None:
                key = _segment_key(path, start_s, end_s)
                shown_paths[key[0]] = path
                remux[key] = _merge(remux.get(key), {name: _entry(row.get(name)) for name in REMUX_USER_COLUMNS})
    return remux


def _read_carried_over(values: Workbook, formulas: Workbook) -> PriorEdits:
    edits = PriorEdits()
    for row in _read_rows(values, formulas, "Carried_Over")[1]:
        path = safe_text_cell(row.get("file_path"))
        entries = {name: _entry(row.get(name)) for name in ("workflow_status", "execution_status", "notes")}
        name = _entry(row.get("proposed_name"))
        start_s, end_s = _seconds(row.get("segment_start_s")), _seconds(row.get("segment_end_s"))
        edits.shown_paths[normalize_path(path)] = path
        if path and start_s is not None and end_s is not None:
            edits.remux[_segment_key(path, start_s, end_s)] = {**entries, "proposed_output_name": name}
        elif path:
            edits.queue[normalize_path(path)] = {**entries, "proposed_new_name": name}
    return edits


def _read_edit_plan(values: Workbook, formulas: Workbook) -> pd.DataFrame:
    """The user's own sheet, in the user's own order and with any columns they added."""
    header, rows = _read_rows(values, formulas, "Edit_Plan")
    known = {normalize_col_name(name) for name in header}
    columns = [name for name in header if name] + [c for c in EDIT_PLAN_SHEET_COLUMNS if c not in known]
    while rows and not any(value is not None for value in rows[-1].values()):
        rows.pop()
    df = pd.DataFrame(rows, columns=columns)
    for name in columns:
        if name not in header:
            df[name] = ""
        elif normalize_col_name(name).endswith("_s"):
            # Excel shows these as times, and every other sheet holds seconds.
            df[name] = [_seconds(v) if isinstance(v, (datetime.timedelta, datetime.time)) else v for v in df[name]]
    return df


def _read_workbook(path: str) -> PriorEdits | None:
    """The entries in one workbook, or None if it is damaged or has none of the sheets."""
    try:
        values, formulas = load_workbook(path, data_only=True), load_workbook(path)
    except PermissionError:
        raise
    except Exception as e:
        print(f"[consolidate] warning: cannot read {path}: {e}", flush=True)
        return None
    if not {*QUEUE_SHEETS, *REMUX_SHEETS, "Edit_Plan"} & set(values.sheetnames):
        return None
    edits = _read_carried_over(values, formulas)
    edits.queue |= _read_queue(values, formulas, edits.shown_paths)
    edits.remux |= _read_remux(values, formulas, edits.shown_paths)
    edits.edit_plan = _read_edit_plan(values, formulas)
    return edits


def load_prior_edits(workbook_path: str) -> PriorEdits:
    """
    Read the user's entries from the current workbook, else from its newest usable backup.

    Entries come from one file only. Filling gaps from an older one would bring back
    decisions the user has since changed or cleared.
    """
    for path in [workbook_path, *archived_copies(workbook_path)]:
        edits = _read_workbook(path) if os.path.exists(path) else None
        if edits is not None:
            print(
                f"[consolidate] your entries come from {path}: {len(edits.queue)} tape(s), "
                f"{len(edits.remux)} segment(s), {len(edits.edit_plan)} Edit_Plan row(s)",
                flush=True,
            )
            return edits
    return PriorEdits()
