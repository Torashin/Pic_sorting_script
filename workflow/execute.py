"""Carrying out (or, on a dry run, checking) the collected actions."""

from __future__ import annotations

import functools
import os
import tempfile
from dataclasses import asdict
from pathlib import Path

from dedupe.hash_store import VideoHashStore
from dedupe.settings import VIDEO_HASH_STORE_PATH
from workflow.media import (
    KeyframeAlignedClip,
    align_clip_to_keyframes,
    concat_clips_lossless,
    ffprobe_stream_signatures,
    remux_clip_lossless,
    stream_signature_key,
    stream_signature_summary,
)
from workflow.cells import path_key
from workflow.rows import EditAction, RemuxAction, RenameAction


def _open_hash_store(cache_path: str | None) -> VideoHashStore:
    desired = os.path.abspath(cache_path or VIDEO_HASH_STORE_PATH)
    current = getattr(VideoHashStore, "_inst", None)
    if current is not None and os.path.abspath(getattr(current, "path", "")) != desired:
        VideoHashStore._inst = None
    return VideoHashStore(desired)


def execute_rename_actions(
    actions: list[RenameAction],
    results: list[dict[str, object]],
    *,
    cache_path: str | None,
    apply_changes: bool,
) -> None:
    """Append one result per action, so the caller keeps them if the run is interrupted."""
    vhs = _open_hash_store(cache_path) if apply_changes else None
    # Names given up and taken so far, so that a dry run predicts the same clashes as apply.
    freed: set[str] = set()
    taken: set[str] = set()

    def exists(path: Path) -> bool:
        key = path_key(str(path))
        return key in taken or (key not in freed and path.exists())

    try:
        for action in actions:
            status = "planned"
            message = ""
            source = Path(action.source_path)
            target = Path(action.target_path)
            if action.problem:
                status, message = "invalid_row", action.problem
            elif not exists(source):
                status = "missing_source"
                message = "source file does not exist"
            elif str(source) == str(target):
                status = "noop"
                message = "source already has target name"
            elif path_key(str(source)) != path_key(str(target)) and exists(target):
                status = "target_exists"
                message = "target already exists (a rename never overwrites)"
            elif apply_changes:
                try:
                    status, message = _rename(vhs, source, target)
                except OSError as exc:
                    status, message = "error", str(exc)
            if status in {"planned", "renamed"}:
                freed.add(path_key(str(source)))
                taken.discard(path_key(str(source)))
                freed.discard(path_key(str(target)))
                taken.add(path_key(str(target)))
            results.append({
                "sheet": action.sheet_name,
                "row": action.row_index,
                "source_path": action.source_path,
                "target_path": action.target_path,
                "status": status,
                "message": message,
            })
    finally:
        # Also after Ctrl+C: the files renamed so far have their new names.
        if vhs is not None:
            vhs.save_if_dirty()


def _rename(vhs: VideoHashStore, source: Path, target: Path) -> tuple[str, str]:
    source.rename(target)
    # Nothing was at the new name, so any cache entry under it is left over from a deleted file.
    moved = vhs.rename_path_key(str(source), str(target), overwrite_existing=True)
    return "renamed", "cache entry moved" if moved else "no cache entry to move"


def _partial_path(target: Path) -> Path:
    # ffmpeg picks the container from the extension, so it has to stay last.
    return target.with_name(f"{target.stem}.partial{target.suffix}")


def _write_whole(target: Path, build):
    """Call build(path) and give the file its real name only once it is complete."""
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = _partial_path(target)
    try:
        built = build(partial)
        os.replace(partial, target)
        return built
    finally:
        partial.unlink(missing_ok=True)


def _plan_cut(action: RemuxAction) -> KeyframeAlignedClip:
    """Where the cut would start and end; only reads the source."""
    return align_clip_to_keyframes(
        action.read_path,
        start_s=action.start_s,
        end_s=action.end_s,
        start_keyframe_mode=action.start_keyframe_mode,
        end_keyframe_mode=action.end_keyframe_mode,
    )


def _cut(action: RemuxAction, output_path: str | Path) -> KeyframeAlignedClip:
    return remux_clip_lossless(
        action.read_path,
        output_path,
        start_s=action.start_s,
        end_s=action.end_s,
        start_keyframe_mode=action.start_keyframe_mode,
        end_keyframe_mode=action.end_keyframe_mode,
    )


def _segment_result(
    action: RemuxAction,
    status: str,
    message: str,
    aligned: KeyframeAlignedClip | None,
) -> dict[str, object]:
    return {
        "sheet": action.sheet_name,
        "row": action.row_index,
        "source_path": action.source_path,
        "output_path": action.output_path,
        "start_s": action.start_s,
        "end_s": action.end_s,
        "status": status,
        "message": message,
        "aligned": asdict(aligned) if aligned else None,
    }


def execute_remux_actions(
    actions: list[RemuxAction],
    results: list[dict[str, object]],
    *,
    apply_changes: bool,
    overwrite: bool,
) -> None:
    for action in actions:
        target = Path(action.output_path)
        status = "planned"
        message = ""
        aligned: KeyframeAlignedClip | None = None
        if action.problem:
            status, message = "invalid_row", action.problem
        elif not Path(action.read_path).exists():
            status = "missing_source"
            message = "source file does not exist"
        elif target.exists() and not overwrite:
            status = "target_exists"
            message = "target already exists"
        else:
            try:
                if apply_changes:
                    aligned = _write_whole(target, functools.partial(_cut, action))
                    status = "remuxed"
                else:
                    aligned = _plan_cut(action)
            except Exception as exc:
                status, message = "error", str(exc)
        results.append(_segment_result(action, status, message, aligned))


def _signature_mismatch(source_paths: list[str]) -> str:
    """Describe how the sources' streams differ; "" if they can be joined."""
    signatures = {p: ffprobe_stream_signatures(p) for p in dict.fromkeys(source_paths)}
    if len({tuple(stream_signature_key(s) for s in sigs) for sigs in signatures.values()}) == 1:
        return ""
    parts = [f"{Path(src).name}: {stream_signature_summary(sigs)}" for src, sigs in signatures.items()]
    return "stream signatures differ: " + " | ".join(parts)


def _build_edit(parts: list[EditAction], target: Path, aligned: list[KeyframeAlignedClip]) -> None:
    if len(parts) == 1:
        aligned.append(_write_whole(target, functools.partial(_cut, parts[0])))
        return
    with tempfile.TemporaryDirectory(prefix="video_edit_parts_") as tmp_dir:
        cut_paths: list[str] = []
        for idx, action in enumerate(parts, start=1):
            part_path = str(Path(tmp_dir) / f"part_{idx:03d}.mkv")
            aligned.append(_cut(action, part_path))
            cut_paths.append(part_path)
        _write_whole(target, lambda path: concat_clips_lossless(cut_paths, str(path)))


def execute_edit_actions(
    actions: list[EditAction],
    results: list[dict[str, object]],
    *,
    apply_changes: bool,
    overwrite: bool,
) -> None:
    grouped: dict[tuple[str, str], list[EditAction]] = {}
    for action in actions:
        grouped.setdefault((action.output_path, action.edit_group), []).append(action)

    for parts in grouped.values():
        target = Path(parts[0].output_path)
        source_paths = [a.read_path for a in parts]
        status = "planned"
        message = ""
        aligned: list[KeyframeAlignedClip] = []

        missing = [p for p in source_paths if not Path(p).exists()]
        if any(a.problem for a in parts):
            status = "invalid_row"
        elif missing:
            status = "missing_source"
            message = f"missing source file(s): {len(missing)}"
        elif target.exists() and not overwrite:
            status = "target_exists"
            message = "target already exists"
        else:
            try:
                message = _signature_mismatch(source_paths)
                if message:
                    status = "codec_mismatch"
                elif apply_changes:
                    _build_edit(parts, target, aligned)
                    status = "edited"
                    message = f"built from {len(parts)} part(s)"
                else:
                    aligned += [_plan_cut(a) for a in parts]
            except Exception as exc:
                status = "error"
                message = str(exc)

        for idx, action in enumerate(parts):
            row_message = action.problem if status == "invalid_row" else message
            result = _segment_result(action, status, row_message, aligned[idx] if idx < len(aligned) else None)
            results.append({**result, "edit_group": action.edit_group})
