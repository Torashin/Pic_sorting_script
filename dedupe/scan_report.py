"""Write the report of a duplicate scan."""

from __future__ import annotations

import os
import time
from dataclasses import dataclass, field

import pandas as pd
from openpyxl import load_workbook

from dedupe.report_files import export_excel, open_excel_file
from dedupe.scan_config import ScanRun
from dedupe.text import format_duration_auto


@dataclass
class Sheet:
    """An extra sheet listing files the scan could not fully judge."""
    title: str
    header: list[str]
    rows: list[list]
    note: str
    widths: dict[str, int] = field(default_factory=dict)


def append_sheets(report_path: str, sheets: list[Sheet], label: str) -> None:
    filled = [sheet for sheet in sheets if sheet.rows]
    if not filled:
        return
    try:
        wb = load_workbook(report_path)
        for sheet in filled:
            ws = wb.create_sheet(sheet.title)
            ws.append(sheet.header)
            for row in sheet.rows:
                ws.append(row)
            ws.freeze_panes = "A2"
            ws.column_dimensions["A"].width = min(max(len(str(row[0])) for row in sheet.rows) + 2, 120)
            for column, width in sheet.widths.items():
                ws.column_dimensions[column].width = width
        unfinished = f"{report_path}.unfinished"
        wb.save(unfinished)
        os.replace(unfinished, report_path)
        for sheet in filled:
            print(f"[{label}] {len(sheet.rows)} {sheet.note}", flush=True)
    except Exception as e:
        print(f"[{label}] Failed to write {label} diagnostics sheets: {e}", flush=True)


def unreadable_sheet(unreadable: dict[str, str]) -> Sheet:
    return Sheet("Unreadable", ["path", "reason"], [list(item) for item in sorted(unreadable.items())],
                 "file(s) or folder(s) could not be read; listed in 'Unreadable' sheet.", {"B": 60})


def write_report(df: pd.DataFrame, run: ScanRun, *, label: str = "find_video_duplicates", sheets: tuple[Sheet, ...] = ()) -> pd.DataFrame:
    if run.export_report:
        export_excel(df, run.report_path)
        skipped = Sheet("Skipped Pairs", ["file_a", "file_b"], run.skipped_pairs,
                        "pair(s) skipped for lack of memory; listed in 'Skipped Pairs' sheet.", {"B": 80})
        append_sheets(run.report_path, [*sheets, unreadable_sheet(run.unreadable), skipped], label)
    df.attrs["unreadable"] = dict(run.unreadable)
    print(f"[find_video_duplicates] Done in {format_duration_auto(time.time() - run.t0)} - "
          f"{len(df)} pairs {'saved' if run.export_report else 'found'}", flush=True)
    if run.export_report and run.open_report:
        open_excel_file(run.report_path)
    return df
