"""Carrying out (or, on a dry run, checking) the collected actions."""

from __future__ import annotations

import os
import tempfile
from dataclasses import asdict
from pathlib import Path

from dedupe.hash_store import VideoHashStore
from dedupe.settings import VIDEO_HASH_STORE_PATH
from workflow.media import (
    KeyframeAlignedClip,
    concat_clips_lossless,
    ffprobe_stream_signatures,
    remux_clip_lossless,
    stream_signature_key,
    stream_signature_summary,
)
from workflow.rows import EditAction, RemuxAction, RenameAction


def _open_hash_store(cache_path: str | None) -> VideoHashStore:
    desired = os.path.abspath(cache_path or VIDEO_HASH_STORE_PATH)
    current = getattr(VideoHashStore, "_inst", None)
    if current is not None and os.path.abspath(getattr(current, "path", "")) != desired:
        VideoHashStore._inst = None
    return VideoHashStore(desired)


def execute_rename_actions(
    actions: list[RenameAction],
    *,
    cache_path: str | None,
    apply_changes: bool,
    overwrite: bool,
) -> list[dict[str, object]]:
    vhs = _open_hash_store(cache_path)
    results: list[dict[str, object]] = []
    for action in actions:
        status = "planned"
        message = ""
        source = Path(action.source_path)
        target = Path(action.target_path)
        if not source.exists():
            status = "missing_source"
            message = "source file does not exist"
        elif source.resolve() == target.resolve():
            status = "noop"
            message = "source already has target name"
        elif target.exists() and not overwrite:
            status = "target_exists"
            message = "target already exists"
        elif apply_changes:
            target.parent.mkdir(parents=True, exist_ok=True)
            if target.exists():
                raise FileExistsError(f"Refusing to overwrite existing rename target: {target}")
            source.rename(target)
            moved = vhs.rename_path_key(str(source), str(target), overwrite_existing=False)
            status = "renamed"
            message = "cache entry moved" if moved else "no cache entry to move"
        results.append({
            "sheet": action.sheet_name,
            "row": action.row_index,
            "source_path": str(source),
            "target_path": str(target),
            "status": status,
            "message": message,
        })
    if apply_changes:
        vhs.save_if_dirty()
    return results


def _cut(action: RemuxAction, output_path: str, *, overwrite: bool) -> KeyframeAlignedClip:
    return remux_clip_lossless(
        action.source_path,
        output_path,
        start_s=action.start_s,
        end_s=action.end_s,
        start_keyframe_mode=action.start_keyframe_mode,
        end_keyframe_mode=action.end_keyframe_mode,
        overwrite=overwrite,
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
        "source_path": str(Path(action.source_path)),
        "output_path": str(Path(action.output_path)),
        "start_s": action.start_s,
        "end_s": action.end_s,
        "status": status,
        "message": message,
        "aligned": asdict(aligned) if aligned else None,
    }


def execute_remux_actions(
    actions: list[RemuxAction],
    *,
    apply_changes: bool,
    overwrite: bool,
) -> list[dict[str, object]]:
    results: list[dict[str, object]] = []
    for action in actions:
        target = Path(action.output_path)
        status = "planned"
        message = ""
        aligned: KeyframeAlignedClip | None = None
        if not Path(action.source_path).exists():
            status = "missing_source"
            message = "source file does not exist"
        elif target.exists() and not overwrite:
            status = "target_exists"
            message = "target already exists"
        elif apply_changes:
            aligned = _cut(action, str(target), overwrite=overwrite)
            status = "remuxed"
        results.append(_segment_result(action, status, message, aligned))
    return results


def _signature_mismatch(source_paths: list[str]) -> str:
    """Describe how the sources' streams differ; "" if they can be joined."""
    signatures = {p: ffprobe_stream_signatures(p) for p in dict.fromkeys(source_paths)}
    if len({tuple(stream_signature_key(s) for s in sigs) for sigs in signatures.values()}) == 1:
        return ""
    parts = [f"{Path(src).name}: {stream_signature_summary(sigs)}" for src, sigs in signatures.items()]
    return "stream signatures differ: " + " | ".join(parts)


def _build_edit(parts: list[EditAction], target: Path, *, overwrite: bool, aligned: list[KeyframeAlignedClip]) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="video_edit_parts_") as tmp_dir:
        cut_paths: list[str] = []
        for idx, action in enumerate(parts, start=1):
            part_path = str(Path(tmp_dir) / f"part_{idx:03d}.mkv")
            aligned.append(_cut(action, part_path, overwrite=True))
            cut_paths.append(part_path)
        if len(cut_paths) == 1:
            if target.exists():
                raise FileExistsError(f"Refusing to overwrite existing edit target: {target}")
            Path(cut_paths[0]).replace(target)
        else:
            concat_clips_lossless(cut_paths, str(target), overwrite=overwrite)


def execute_edit_actions(
    actions: list[EditAction],
    *,
    apply_changes: bool,
    overwrite: bool,
) -> list[dict[str, object]]:
    results: list[dict[str, object]] = []
    grouped: dict[tuple[str, str], list[EditAction]] = {}
    for action in actions:
        grouped.setdefault((action.output_path, action.edit_group), []).append(action)

    for group in grouped.values():
        parts = sorted(group, key=lambda a: (a.part_index, a.start_s, a.row_index))
        target = Path(parts[0].output_path)
        source_paths = [str(Path(a.source_path)) for a in parts]
        status = "planned"
        message = ""
        aligned: list[KeyframeAlignedClip] = []

        missing = [p for p in source_paths if not Path(p).exists()]
        if missing:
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
                    _build_edit(parts, target, overwrite=overwrite, aligned=aligned)
                    status = "edited"
                    message = f"built from {len(parts)} part(s)"
            except Exception as exc:
                status = "error"
                message = str(exc)

        for idx, action in enumerate(parts):
            result = _segment_result(action, status, message, aligned[idx] if idx < len(aligned) else None)
            results.append({**result, "edit_group": action.edit_group,
                            "source_path": action.source_path, "output_path": action.output_path})
    return results
