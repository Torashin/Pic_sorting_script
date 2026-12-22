"""Turning workbook rows marked to run into actions, with what is wrong with each."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

from workflow.cells import (
    coerce_seconds,
    format_hms,
    normalize_keyframe_mode,
    path_key,
    should_execute,
    split_ext,
)
from workflow.media import ffprobe_duration_seconds
from workflow.sheets import SheetRow

RENAME_SHEETS = ["Rename_Queue", "Rename_Done"]
UNMAPPED = "the source path is not under any --path-map prefix"
MAX_PAST_END_S = 5.0  # scans round, and containers disagree about lengths
TIME_HEADERS = ("segment_start_s", "segment_end_s", "start_keyframe_mode", "end_keyframe_mode")


@dataclass
class RenameAction:
    sheet_name: str
    row_index: int
    source_path: str
    target_path: str
    problem: str = ""


@dataclass
class RemuxAction:
    sheet_name: str
    row_index: int
    source_path: str
    read_path: str  # where the file is now; differs from source_path only before a planned rename
    output_path: str
    start_s: float
    end_s: float
    start_keyframe_mode: str
    end_keyframe_mode: str
    problem: str = ""


@dataclass
class EditAction(RemuxAction):
    edit_group: str = ""


@dataclass
class Renames:
    """What the rename step did, or on a dry run would do."""

    new_paths: dict[str, str] = field(default_factory=dict)  # key of old path -> new path
    still_at: dict[str, str] = field(default_factory=dict)  # key of new path -> where a dry run left it

    def current_name(self, path: str) -> str:
        return self.new_paths.get(path_key(path), path)

    def on_disk(self, path: str) -> str:
        return self.still_at.get(path_key(path), path)


def apply_path_maps(path: str, mappings: list[tuple[str, str]]) -> str | None:
    """Redirect by the longest matching prefix. With maps given, None for a path none of them covers."""
    if not mappings or not path:
        return path
    norm_path = os.path.normpath(path)
    best: tuple[int, str] | None = None
    for src, dst in mappings:
        # A drive root already ends in a separator.
        prefix = os.path.normpath(src).rstrip(os.sep)
        if os.path.normcase(f"{norm_path}{os.sep}").startswith(os.path.normcase(prefix) + os.sep):
            suffix = norm_path[len(prefix):].lstrip(os.sep)
            if best is None or len(prefix) > best[0]:
                best = (len(prefix), os.path.join(dst, suffix) if suffix else dst)
    return best[1] if best else None


def collect_rename_actions(
    sheets: dict[str, list[SheetRow]],
    *,
    path_maps: list[tuple[str, str]],
) -> list[RenameAction]:
    actions: list[RenameAction] = []
    for row in (row for name in RENAME_SHEETS for row in sheets[name]):
        problem = row.why_unreadable("execution_status")
        if not problem and not should_execute(row.text("execution_status")):
            continue
        source_path = row.text("file_path")
        proposed = row.text("proposed_new_name")
        problem = problem or row.why_unreadable("file_path", "proposed_new_name")
        if not problem and not (source_path and proposed):
            problem = "file_path and proposed_new_name are both needed"
        mapped_source = apply_path_maps(source_path, path_maps)
        if mapped_source is None:
            problem, mapped_source = problem or UNMAPPED, source_path
        target_path = ""
        if not problem:
            base_name, ext = split_ext(proposed, Path(source_path).suffix or ".mkv")
            if base_name:
                target_path = str(Path(mapped_source).with_name(base_name + ext))
            else:
                problem = f"proposed_new_name {proposed!r} is not a usable file name"
        actions.append(RenameAction(row.sheet, row.index, mapped_source, target_path, problem))
    return actions


def _bound(row: SheetRow, header: str, duration: float | None) -> float | None:
    text = row.text(header).lower()
    if text == "start":
        return 0.0
    if text == "end":
        return duration
    return coerce_seconds(row.cells.get(header))


class _SegmentReader:
    """Builds cut actions; keeps each source's duration."""

    def __init__(self, path_maps: list[tuple[str, str]], renames: Renames):
        self.path_maps = path_maps
        self.renames = renames
        self.durations: dict[str, float] = {}

    def action(self, row: SheetRow) -> RemuxAction:
        source = row.text("source_file_path")
        problem = row.why_unreadable("execution_status", "source_file_path", *TIME_HEADERS)
        mapped = apply_path_maps(source, self.path_maps)
        if mapped is None:
            problem = problem or UNMAPPED
        elif mapped:
            source = self.renames.current_name(mapped)
        read_path = self.renames.on_disk(source) if source and mapped else ""
        if not source:
            problem = problem or "source_file_path is empty"
        start, end, time_problem = self._times(row, read_path if os.path.isfile(read_path) else "")
        return RemuxAction(
            sheet_name=row.sheet,
            row_index=row.index,
            source_path=source,
            read_path=read_path,
            output_path="",
            start_s=start,
            end_s=end,
            start_keyframe_mode=normalize_keyframe_mode(row.cells.get("start_keyframe_mode")),
            end_keyframe_mode=normalize_keyframe_mode(row.cells.get("end_keyframe_mode")),
            problem=problem or time_problem,
        )

    def _times(self, row: SheetRow, existing_path: str) -> tuple[float, float, str]:
        duration = None
        if existing_path:
            if existing_path not in self.durations:
                try:
                    self.durations[existing_path] = ffprobe_duration_seconds(existing_path)
                except RuntimeError as exc:
                    return 0.0, 0.0, str(exc)
            duration = self.durations[existing_path]
        start, end = _bound(row, "segment_start_s", duration), _bound(row, "segment_end_s", duration)
        for header, value in (("segment_start_s", start), ("segment_end_s", end)):
            # "end" cannot be resolved for a missing file, which is reported as such.
            if value is None and not (row.text(header).lower() == "end" and not existing_path):
                return 0.0, 0.0, f"cannot read {header} {row.text(header)!r} (use seconds, m:ss or h:mm:ss)"
        if start is None or end is None:
            return start or 0.0, end or 0.0, ""
        if end <= start:
            return start, end, "segment_end_s is not after segment_start_s"
        if duration is not None and start >= duration:
            return start, end, f"segment_start_s {start:g} is past the end of the video ({duration:g}s)"
        if duration is not None and end > duration + MAX_PAST_END_S:
            # A damaged copy can be shorter than the tape that was scanned.
            return start, end, (f"segment_end_s {end:g} is past the end of the video ({duration:g}s). Check that the "
                                'file is complete, or write "end"')
        return start, end, ""


def _output_path(output_root: str, output_name: str) -> str:
    base_name, ext = split_ext(output_name, ".mkv")
    return str(Path(output_root) / f"{base_name}{ext}")


def collect_remux_actions(
    sheets: dict[str, list[SheetRow]],
    *,
    path_maps: list[tuple[str, str]],
    renames: Renames,
    output_root: str,
    include_short: bool,
) -> list[RemuxAction]:
    reader = _SegmentReader(path_maps, renames)
    actions: list[RemuxAction] = []
    for name in ["Remux_Plan"] + (["Remux_Short"] if include_short else []):
        for row in sheets[name]:
            if "execution_status" not in row.unreadable and not should_execute(row.text("execution_status")):
                continue
            action = reader.action(row)
            segment = row.text("segment_index") or "seg"
            output_name = row.text("proposed_output_name") or (
                f"{Path(action.source_path).stem}__seg{segment}"
                f"__{format_hms(action.start_s)}__{format_hms(action.end_s)}"
            )
            action.problem = action.problem or row.why_unreadable("proposed_output_name", "segment_index")
            action.output_path = _output_path(output_root, output_name)
            actions.append(action)
    return actions


def _edit_groups(rows: list[SheetRow]) -> list[list[SheetRow]]:
    """Rows that together make one output: by edit_group, else by output_name or source."""
    groups: dict[tuple[str, str], list[SheetRow]] = {}
    for row in rows:
        if row.text("edit_group"):
            key = ("group", row.text("edit_group"))
        else:
            source = row.text("source_file_path")
            key = ("name", row.text("output_name") or (path_key(source) if source else f"row {row.index}"))
        groups.setdefault(key, []).append(row)
    out: list[list[SheetRow]] = []
    for members in groups.values():
        names = {row.text("output_name") for row in members}
        if "" in names:
            out.append(members)
        else:
            out += [[row for row in members if row.text("output_name") == name] for name in sorted(names)]
    return out


def reject_shared_outputs(remux: list[RemuxAction], edits: list[EditAction]) -> None:
    """No two rows or edit groups may write one file, and none may write over a source."""
    users: dict[str, set[object]] = {}
    for action in remux:
        users.setdefault(path_key(action.output_path), set()).add((action.sheet_name, action.row_index))
    for part in edits:
        users.setdefault(path_key(part.output_path), set()).add(("edit", part.edit_group, part.output_path))
    sources = {path_key(p) for a in [*remux, *edits] for p in (a.source_path, a.read_path) if p}
    for action in [*remux, *edits]:
        name = Path(action.output_path).name
        if len(users[path_key(action.output_path)]) > 1:
            action.problem = action.problem or f"more than one row or edit group writes {name}"
        elif path_key(action.output_path) in sources:
            action.problem = action.problem or f"output {name} would overwrite a source file"


def _part_index(row: SheetRow) -> float | None:
    return 0 if not row.text("part_index") else coerce_seconds(row.cells.get("part_index"))


def collect_edit_actions(
    sheets: dict[str, list[SheetRow]],
    *,
    path_maps: list[tuple[str, str]],
    renames: Renames,
    output_root: str,
) -> list[EditAction]:
    """Every row of each group with a row marked to run; any fault stops the whole group."""
    reader = _SegmentReader(path_maps, renames)
    actions: list[EditAction] = []
    for members in _edit_groups(sheets["Edit_Plan"]):
        marked = ["execution_status" in r.unreadable or should_execute(r.text("execution_status")) for r in members]
        if not any(marked):
            continue
        members = sorted(members, key=lambda r: (_part_index(r) or 0, r.index))
        group = members[0].text("edit_group")
        shared = members[0].text("output_name") or path_key(members[0].text("source_file_path"))
        parts: list[EditAction] = []
        for row in members:
            # Without a group, what the rows share tells this edit from another with the same output.
            part = EditAction(**vars(reader.action(row)), edit_group=group or shared)
            part.problem = part.problem or row.why_unreadable("output_name", "edit_group", "part_index")
            if not part.problem and _part_index(row) is None:
                part.problem = f"cannot read part_index {row.text('part_index')!r}"
            parts.append(part)

        names = {row.text("output_name") for row in members}
        stem = Path(parts[0].source_path).stem
        output_name = max(names) or f"{stem}__{group or 'edit'}"
        if len(names) > 1:
            group_problem = f"give every row of edit_group {group!r} the same output_name"
        elif not all(marked):
            unmarked = ", ".join(str(r.index) for r, m in zip(members, marked, strict=True) if not m)
            group_problem = f"only part of this edit is marked to run (not row {unmarked})"
        else:
            faulty = ", ".join(str(p.row_index) for p in parts if p.problem)
            group_problem = f"row {faulty} of this edit cannot be used" if faulty else ""
        for part in parts:
            part.output_path = _output_path(output_root, output_name)
            part.problem = part.problem or group_problem
        actions += parts
    return actions
