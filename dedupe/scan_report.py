"""Write the report of a duplicate scan."""

from __future__ import annotations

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
        wb.save(report_path)
        for sheet in filled:
            print(f"[{label}] {len(sheet.rows)} {sheet.note}", flush=True)
    except Exception as e:
        print(f"[{label}] Failed to write {label} diagnostics sheets: {e}", flush=True)


def write_report(df: pd.DataFrame, run: ScanRun, *, label: str = "", sheets: tuple[Sheet, ...] = ()) -> pd.DataFrame:
    if run.export_report:
        export_excel(df, run.report_path)
        append_sheets(run.report_path, list(sheets), label)
    print(f"[find_video_duplicates] Done in {format_duration_auto(time.time() - run.t0)} - "
          f"{len(df)} pairs {'saved' if run.export_report else 'found'}", flush=True)
    if run.export_report and run.open_report:
        open_excel_file(run.report_path)
    return df
