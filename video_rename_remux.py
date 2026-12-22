"""Carry out the rows marked to run in the consolidated workbook. Dry run unless --apply."""

from __future__ import annotations

import argparse
import functools
import json
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path

from dedupe.settings import VIDEO_HASH_STORE_PATH
from run_settings import load_run_settings
from workflow.cells import path_key
from workflow.execute import execute_edit_actions, execute_remux_actions, execute_rename_actions
from workflow.rows import (
    RENAME_SHEETS,
    Renames,
    collect_edit_actions,
    collect_remux_actions,
    collect_rename_actions,
    reject_shared_outputs,
)
from workflow.sheets import read_sheets
from workflow.update import ensure_edit_plan_sheet, mark_done, update_after_renames

DEFAULT_MANIFEST = str(Path("reports") / "workflow_run_manifest.json")
FAILED_STATUSES = {"error", "invalid_row", "missing_source", "target_exists", "codec_mismatch"}


def _parse_path_map(values: list[str]) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    for raw in values:
        if "=" not in raw:
            raise ValueError(f"Invalid --path-map value: {raw}")
        src, dst = raw.split("=", 1)
        src = src.strip().strip('"')
        dst = dst.strip().strip('"')
        if not src or not dst:
            raise ValueError(f"Invalid --path-map value: {raw}")
        out.append((src, dst))
    return out


def _write_manifest(path: str | None, payload: dict[str, object]) -> None:
    if not path or not payload["apply"]:
        return
    out_path = Path(path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2)


def _note_renames(renames: Renames, results: list[dict[str, object]]) -> None:
    for row in results:
        if row["status"] in {"renamed", "planned"}:
            old, new = row["source_path"], row["target_path"]
            renames.new_paths[path_key(old)] = new
            if row["status"] == "planned":
                renames.still_at[path_key(new)] = old


def _describe(row: dict[str, object]) -> str:
    target = row.get("target_path") or row.get("output_path")
    line = f"  {row['sheet']} row {row['row']}: {row['status']} {row['source_path']} -> {target}"
    aligned = row.get("aligned")
    if aligned:
        line += (f" [{aligned['remux_start_s']:.2f}-{aligned['remux_end_s']:.2f}s,"
                 f" {aligned['padded_head_s']:.2f}s extra at the start]")
    return f"{line} ({row['message']})" if row["message"] else line


def _print_summary(payload: dict[str, object]) -> int:
    """Print each row and how many ended in each status; return the number that failed."""
    failed = 0
    for kind in ("rename", "remux", "edit"):
        for row in payload[f"{kind}_results"]:
            print(_describe(row), flush=True)
        counts = Counter(row["status"] for row in payload[f"{kind}_results"])
        failed += sum(n for status, n in counts.items() if status in FAILED_STATUSES)
        text = " ".join(f"{status}={n}" for status, n in sorted(counts.items())) or "nothing marked to run"
        print(f"[workflow] {kind} mode={payload['mode']} apply={'yes' if payload['apply'] else 'no'}: {text}",
              flush=True)
    return failed


def run_workflow(
    *,
    workbook: str = str(Path("reports") / "dedupe_consolidated.xlsx"),
    mode: str = "all",
    apply: bool = False,
    overwrite: bool = False,
    include_short: bool = False,
    output_root: str = str(Path("Other") / "remux_output"),
    cache_path: str = VIDEO_HASH_STORE_PATH,
    manifest: str | None = DEFAULT_MANIFEST,
    path_map: list[str] | None = None,
) -> int:
    workbook = Path(workbook)
    if not workbook.exists():
        raise FileNotFoundError(f"Workbook not found: {workbook}")
    if mode not in {"rename", "remux", "edit", "all"}:
        raise ValueError(f"Unsupported mode: {mode}")

    path_maps = _parse_path_map(list(path_map or []))
    if manifest == DEFAULT_MANIFEST:
        # The manifest is the only record of old and new names, so no run may replace an earlier one.
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
        manifest = str(Path(manifest).with_name(f"{Path(manifest).stem}_{stamp}.json"))
    payload: dict[str, object] = {
        "workbook": str(workbook),
        "mode": mode,
        "apply": bool(apply),
        "path_maps": path_maps,
        "rename_results": [],
        "remux_results": [],
        "edit_results": [],
    }

    # Everything is read before the first save, which would drop saved formula values.
    sheets = read_sheets(str(workbook), [*RENAME_SHEETS, "Remux_Plan", "Remux_Short", "Edit_Plan"])
    # A dry run changes nothing, and a mapped run works on copies the workbook must not record.
    record = apply and not path_maps
    if record and mode in {"edit", "all"}:
        ensure_edit_plan_sheet(str(workbook))

    # The manifest is written before each workbook save: it is the record of what changed
    # on disk if that save fails.
    save_manifest = functools.partial(_write_manifest, manifest, payload)
    renames = Renames()
    try:
        if mode in {"rename", "all"}:
            try:
                execute_rename_actions(
                    collect_rename_actions(sheets, path_maps=path_maps),
                    payload["rename_results"],
                    cache_path=cache_path,
                    apply_changes=bool(apply),
                    overwrite=bool(overwrite),
                )
            finally:
                save_manifest()
                if record:
                    update_after_renames(str(workbook), payload["rename_results"])
            _note_renames(renames, payload["rename_results"])

        # Both kinds are collected whatever the mode, so that shared output names are seen.
        remux_actions = collect_remux_actions(sheets, path_maps=path_maps, renames=renames,
                                              output_root=output_root, include_short=bool(include_short))
        edit_actions = collect_edit_actions(sheets, path_maps=path_maps, renames=renames, output_root=output_root)
        reject_shared_outputs(remux_actions, edit_actions)

        if mode in {"remux", "all"}:
            try:
                execute_remux_actions(
                    remux_actions,
                    payload["remux_results"],
                    apply_changes=bool(apply),
                    overwrite=bool(overwrite),
                )
            finally:
                save_manifest()
                if record:
                    mark_done(str(workbook), payload["remux_results"], "remuxed")

        if mode in {"edit", "all"}:
            try:
                execute_edit_actions(
                    edit_actions,
                    payload["edit_results"],
                    apply_changes=bool(apply),
                    overwrite=bool(overwrite),
                )
            finally:
                save_manifest()
                if record:
                    mark_done(str(workbook), payload["edit_results"], "edited")
    finally:
        save_manifest()

    failed = _print_summary(payload)
    if manifest and apply:
        print(f"[workflow] manifest: {manifest}", flush=True)
    return 1 if failed else 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Execute workbook-driven rename and remux actions.")
    parser.add_argument("--workbook", default=str(Path("reports") / "dedupe_consolidated.xlsx"))
    parser.add_argument("--mode", choices=["rename", "remux", "edit", "all"], default="all")
    parser.add_argument("--apply", action="store_true", help="Perform filesystem changes. Default is dry-run.")
    parser.add_argument("--overwrite", action="store_true", help="Allow remux and edit outputs to overwrite existing files.")
    parser.add_argument("--include-short", action="store_true", help="Include Remux_Short rows as well as Remux_Plan.")
    parser.add_argument("--output-root", default=str(Path("Other") / "remux_output"))
    parser.add_argument("--cache-path", default=VIDEO_HASH_STORE_PATH)
    parser.add_argument("--manifest", default=DEFAULT_MANIFEST,
                        help="Record of an applied run. The default name gets a time stamp.")
    parser.add_argument("--path-map", action="append", default=[], help="Prefix remap OLD=NEW for safe test runs. Rows outside every OLD are refused "
                             "and the workbook is left alone.")
    args = parser.parse_args()
    return run_workflow(
        workbook=args.workbook,
        mode=args.mode,
        apply=bool(args.apply),
        overwrite=bool(args.overwrite),
        include_short=bool(args.include_short),
        output_root=args.output_root,
        cache_path=args.cache_path,
        manifest=args.manifest,
        path_map=list(args.path_map),
    )


if __name__ == "__main__":
    # With no arguments, as when run from an IDE, the options come from local_settings.json.
    if len(sys.argv) > 1:
        raise SystemExit(main())
    raise SystemExit(run_workflow(**load_run_settings("video_rename_remux")))
