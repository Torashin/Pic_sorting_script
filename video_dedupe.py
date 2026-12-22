"""Find duplicate and unique footage across two folders of home videos."""

from __future__ import annotations

import os
import sys

from dedupe.pipeline import run_dedupe_pipeline
from run_settings import load_run_settings


def main() -> None:
    settings = load_run_settings("video_dedupe")
    folder_a, folder_b = settings.pop("folder_a", None), settings.pop("folder_b", None)
    if len(sys.argv) > 1:
        if len(sys.argv) != 3:
            raise SystemExit("Usage: python video_dedupe.py [FOLDER_A FOLDER_B]")
        folder_a, folder_b = sys.argv[1:]
    if not folder_a or not folder_b:
        raise SystemExit("Give two folders, or set folder_a and folder_b in local_settings.json.")
    # Settings may use forward slashes; cache keys use the native form.
    run_dedupe_pipeline(directories=[os.path.normpath(folder_a), os.path.normpath(folder_b)], **settings)


if __name__ == "__main__":
    main()
