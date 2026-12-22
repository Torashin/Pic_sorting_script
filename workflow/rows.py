"""Reading the rename, remux and edit rows that are marked to run."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

import openpyxl

from workflow.cells import (
    coerce_seconds,
    format_hms,
    normalize_keyframe_mode,
    safe_text,
    should_execute,
    split_ext,
)
from workflow.formulas import resolve_execution_status
from workflow.media import ffprobe_duration_seconds


@dataclass
class RenameAction:
    sheet_name: str
    row_index: int
    source_path: str
    target_path: str


@dataclass
class RemuxAction:
    sheet_name: str
    row_index: int
    source_path: str
    output_path: str
    start_s: float
    end_s: float
    start_keyframe_mode: str
    end_keyframe_mode: str


@dataclass
class EditAction(RemuxAction):
    edit_group: str
    part_index: int


def apply_path_maps(path: str, mappings: list[tuple[str, str]]) -> str:
    raw = str(path)
    norm_raw = os.path.normcase(os.path.normpath(raw))
    best: tuple[int, str] | None = None
    for src, dst in mappings:
        norm_src = os.path.normcase(os.path.normpath(src))
        if norm_raw == norm_src or norm_raw.startswith(norm_src + os.sep):
            suffix = raw[len(src):].lstrip("\\/")
            candidate = os.path.join(dst, suffix) if suffix else dst
            rank = len(norm_src)
            if best is None or rank > best[0]:
                best = (rank, candidate)
    return best[1] if best else raw


def _iter_action_rows(workbook_path: str, sheet_names: list[str]) -> Iterator[tuple[str, int, dict[str, object], str]]:
    """Yield (sheet, row number, raw cells by header, execution status)."""
    wb_raw = openpyxl.load_workbook(workbook_path, data_only=False)
    wb_values = openpyxl.load_workbook(workbook_path, data_only=True)
    for sheet_name in sheet_names:
        if sheet_name not in wb_raw.sheetnames or sheet_name not in wb_values.sheetnames:
            continue
        ws_raw = wb_raw[sheet_name]
        ws_values = wb_values[sheet_name]
        headers = [safe_text(c.value) for c in ws_raw[1]]
        for row_idx in range(2, ws_raw.max_row + 1):
            raw_values = [ws_raw.cell(row=row_idx, column=i + 1).value for i in range(len(headers))]
            row = dict(zip(headers, raw_values, strict=False))
            value_status = None
            if "execution_status" in headers:
                value_status = ws_values.cell(row=row_idx, column=headers.index("execution_status") + 1).value
            status = resolve_execution_status(row.get("execution_status"), value_status, raw_values)
            yield sheet_name, row_idx, row, status


def collect_rename_actions(workbook_path: str, *, path_maps: list[tuple[str, str]]) -> list[RenameAction]:
    actions: list[RenameAction] = []
    for sheet_name, row_idx, row, status in _iter_action_rows(workbook_path, ["Rename_Queue", "Rename_Done"]):
        source_path = safe_text(row.get("file_path"))
        proposed = safe_text(row.get("proposed_new_name"))
        if not source_path or not proposed or not should_execute(status):
            continue
        mapped_source = apply_path_maps(source_path, path_maps)
        base_name, ext = split_ext(proposed, Path(source_path).suffix or ".mkv")
        actions.append(RenameAction(
            sheet_name=sheet_name,
            row_index=row_idx,
            source_path=mapped_source,
            target_path=str(Path(mapped_source).with_name(base_name + ext)),
        ))
    return actions


def _segment_bound(value: object, *, source_path: str, duration_cache: dict[str, float]) -> float | None:
    text = safe_text(value).lower()
    if text == "start":
        return 0.0
    if text == "end":
        if source_path not in duration_cache:
            duration_cache[source_path] = ffprobe_duration_seconds(source_path)
        return duration_cache[source_path]
    return coerce_seconds(value)


def _segment_rows(
    workbook_path: str,
    sheet_names: list[str],
    path_maps: list[tuple[str, str]],
) -> Iterator[tuple[str, int, dict[str, object], str, str, float, float]]:
    """Rows marked to run that have a source file and a readable, non-empty time range."""
    duration_cache: dict[str, float] = {}
    for sheet_name, row_idx, row, status in _iter_action_rows(workbook_path, sheet_names):
        source_path = safe_text(row.get("source_file_path"))
        mapped_source = apply_path_maps(source_path, path_maps) if source_path else ""
        start_s = _segment_bound(row.get("segment_start_s"), source_path=mapped_source, duration_cache=duration_cache)
        end_s = _segment_bound(row.get("segment_end_s"), source_path=mapped_source, duration_cache=duration_cache)
        if not source_path or start_s is None or end_s is None or end_s <= start_s:
            continue
        if should_execute(status):
            yield sheet_name, row_idx, row, source_path, mapped_source, float(start_s), float(end_s)


def _output_path(output_root: str, output_name: str) -> str:
    base_name, ext = split_ext(output_name, ".mkv")
    return str(Path(output_root) / f"{base_name}{ext}")


def collect_remux_actions(
    workbook_path: str,
    *,
    path_maps: list[tuple[str, str]],
    output_root: str,
    include_short: bool,
) -> list[RemuxAction]:
    actions: list[RemuxAction] = []
    sheet_names = ["Remux_Plan"] + (["Remux_Short"] if include_short else [])
    for sheet_name, row_idx, row, source_path, mapped_source, start_s, end_s in _segment_rows(
            workbook_path, sheet_names, path_maps):
        segment = safe_text(row.get("segment_index")) or "seg"
        output_name = safe_text(row.get("proposed_output_name")) or (
            f"{Path(source_path).stem}__seg{segment}__{format_hms(start_s)}__{format_hms(end_s)}"
        )
        actions.append(RemuxAction(
            sheet_name=sheet_name,
            row_index=row_idx,
            source_path=mapped_source,
            output_path=_output_path(output_root, output_name),
            start_s=start_s,
            end_s=end_s,
            start_keyframe_mode=normalize_keyframe_mode(row.get("start_keyframe_mode")),
            end_keyframe_mode=normalize_keyframe_mode(row.get("end_keyframe_mode")),
        ))
    return actions


def collect_edit_actions(
    workbook_path: str,
    *,
    path_maps: list[tuple[str, str]],
    output_root: str,
) -> list[EditAction]:
    actions: list[EditAction] = []
    for sheet_name, row_idx, row, source_path, mapped_source, start_s, end_s in _segment_rows(
            workbook_path, ["Edit_Plan"], path_maps):
        stem = Path(source_path).stem
        group = safe_text(row.get("edit_group")) or safe_text(row.get("output_name")) or stem
        output_name = safe_text(row.get("output_name")) or f"{stem}__{safe_text(row.get('edit_group')) or 'edit'}"
        actions.append(EditAction(
            sheet_name=sheet_name,
            row_index=row_idx,
            source_path=mapped_source,
            output_path=_output_path(output_root, output_name),
            start_s=start_s,
            end_s=end_s,
            start_keyframe_mode=normalize_keyframe_mode(row.get("start_keyframe_mode")),
            end_keyframe_mode=normalize_keyframe_mode(row.get("end_keyframe_mode")),
            edit_group=group,
            part_index=int(coerce_seconds(row.get("part_index")) or 0),
        ))
    actions.sort(key=lambda a: (a.output_path.lower(), a.edit_group.lower(), a.part_index, a.start_s, a.row_index))
    return actions
