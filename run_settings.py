"""Read machine-specific run options from local_settings.json."""

import json
from pathlib import Path

SETTINGS_PATH = Path(__file__).with_name("local_settings.json")


def load_run_settings(section: str) -> dict:
    """Return one script's options, or {} if there is no settings file."""
    if not SETTINGS_PATH.exists():
        return {}
    settings = json.loads(SETTINGS_PATH.read_text(encoding="utf-8"))
    return dict(settings.get(section, {}))
