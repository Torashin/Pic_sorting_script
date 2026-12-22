"""Carry out the rows marked to run in the consolidated workbook. Dry run unless --apply."""

from __future__ import annotations

import argparse
import functools
import json
import sys
from pathlib import Path

from dedupe.settings import VIDEO_HASH_STORE_PATH
from run_settings import load_run_settings
from workflow.execute import execute_edit_actions, execute_remux_actions, execute_rename_actions
from workflow.rows import collect_edit_actions, collect_remux_actions, collect_rename_actions
from workflow.update import ensure_edit_plan_sheet, mark_done, update_after_renames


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
    if not path:
        return
    out_path = Path(path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2)


def run_workflow(
    *,
    workbook: str = str(Path("reports") / "dedupe_consolidated.xlsx"),
    mode: str = "all",
    apply: bool = False,
    overwrite: bool = False,
    include_short: bool = False,
    output_root: str = str(Path("Other") / "remux_output"),
    cache_path: str = VIDEO_HASH_STORE_PATH,
    manifest: str | None = str(Path("reports") / "workflow_run_manifest.json"),
    path_map: list[str] | None = None,
) -> int:
    workbook = Path(workbook)
    if not workbook.exists():
        raise FileNotFoundError(f"Workbook not found: {workbook}")
    ensure_edit_plan_sheet(str(workbook))

    if mode not in {"rename", "remux", "edit", "all"}:
        raise ValueError(f"Unsupported mode: {mode}")

    path_maps = _parse_path_map(list(path_map or []))
    payload: dict[str, object] = {
        "workbook": str(workbook),
        "mode": mode,
        "apply": bool(apply),
        "path_maps": path_maps,
        "rename_results": [],
        "remux_results": [],
        "edit_results": [],
    }

    # The manifest is written before each workbook save: it is the record of what changed
    # on disk if that save fails.
    save_manifest = functools.partial(_write_manifest, manifest, payload)
    try:
        if mode in {"rename", "all"}:
            try:
                execute_rename_actions(
                    collect_rename_actions(str(workbook), path_maps=path_maps),
                    payload["rename_results"],
                    cache_path=cache_path,
                    apply_changes=bool(apply),
                    overwrite=bool(overwrite),
                )
            finally:
                save_manifest()
                if apply:
                    update_after_renames(str(workbook), payload["rename_results"])

        if mode in {"remux", "all"}:
            try:
                execute_remux_actions(
                    collect_remux_actions(str(workbook), path_maps=path_maps, output_root=output_root,
                                          include_short=bool(include_short)),
                    payload["remux_results"],
                    apply_changes=bool(apply),
                    overwrite=bool(overwrite),
                )
            finally:
                save_manifest()
                if apply:
                    mark_done(str(workbook), payload["remux_results"], "remuxed")

        if mode in {"edit", "all"}:
            try:
                execute_edit_actions(
                    collect_edit_actions(str(workbook), path_maps=path_maps, output_root=output_root),
                    payload["edit_results"],
                    apply_changes=bool(apply),
                    overwrite=bool(overwrite),
                )
            finally:
                save_manifest()
                if apply:
                    mark_done(str(workbook), payload["edit_results"], "edited")
    finally:
        save_manifest()

    rename_done = sum(1 for row in payload["rename_results"] if row.get("status") == "renamed")
    remux_done = sum(1 for row in payload["remux_results"] if row.get("status") == "remuxed")
    edit_done = sum(1 for row in payload["edit_results"] if row.get("status") == "edited")
    print(
        f"[workflow] mode={mode} apply={'yes' if apply else 'no'} "
        f"rename_actions={len(payload['rename_results'])} renamed={rename_done} "
        f"remux_actions={len(payload['remux_results'])} remuxed={remux_done} "
        f"edit_parts={len(payload['edit_results'])} edited={edit_done}",
        flush=True,
    )
    if manifest:
        print(f"[workflow] manifest: {manifest}", flush=True)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Execute workbook-driven rename and remux actions.")
    parser.add_argument("--workbook", default=str(Path("reports") / "dedupe_consolidated.xlsx"))
    parser.add_argument("--mode", choices=["rename", "remux", "edit", "all"], default="all")
    parser.add_argument("--apply", action="store_true", help="Perform filesystem changes. Default is dry-run.")
    parser.add_argument("--overwrite", action="store_true", help="Allow remux outputs to overwrite existing files.")
    parser.add_argument("--include-short", action="store_true", help="Include Remux_Short rows as well as Remux_Plan.")
    parser.add_argument("--output-root", default=str(Path("Other") / "remux_output"))
    parser.add_argument("--cache-path", default=VIDEO_HASH_STORE_PATH)
    parser.add_argument("--manifest", default=str(Path("reports") / "workflow_run_manifest.json"))
    parser.add_argument("--path-map", action="append", default=[], help="Prefix remap OLD=NEW for safe test runs.")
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
