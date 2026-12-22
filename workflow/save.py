"""Replacing a workbook without ever leaving it half written or without a backup."""

from __future__ import annotations

import os
import shutil
import time
from pathlib import Path

import openpyxl
import PySimpleGUI as sg

from dedupe.settings import REPORTS_DIR


def _copy_to_backups(path: Path, label: str) -> None:
    backup_dir = Path(REPORTS_DIR) / "archive" / "backups"
    backup_dir.mkdir(parents=True, exist_ok=True)
    stem = f"{path.stem}__{time.strftime('%Y%m%d_%H%M%S')}__{label}"
    copy = backup_dir / f"{stem}{path.suffix}"
    number = 2
    while copy.exists():
        copy = backup_dir / f"{stem}__{number}{path.suffix}"
        number += 1
    shutil.copy2(path, copy)
    print(f"[reports] backup: {path} -> {copy}", flush=True)


def save_workbook(path: Path, wb: openpyxl.Workbook, *, backup_label: str = "workflow") -> None:
    """Write beside the original, copy the original to the backups, then swap. Raises if any step fails."""
    temp = path.with_name(f"{path.stem}.tmp{path.suffix}")
    try:
        while True:
            try:
                wb.save(temp)
                if path.exists():
                    _copy_to_backups(path, backup_label)
                os.replace(temp, path)
                return
            except PermissionError as exc:
                choice = sg.popup_yes_no(
                    f"Can't write to file:\n{path}\n\nIt might be open in Excel.\n\nRetry?",
                    title="Workflow Save Failed",
                    keep_on_top=True,
                )
                if choice != "Yes":
                    raise PermissionError(f"Can't write workbook {path}. It may be open in Excel.") from exc
    finally:
        temp.unlink(missing_ok=True)
