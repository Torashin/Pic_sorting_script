"""Shared setup for the workflow tests: a temp folder, tiny clips and a workbook."""

import io
import os
import shutil
import subprocess
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

import numpy as np
import openpyxl

import video_rename_remux as rr

HAS_FFMPEG = bool(shutil.which("ffmpeg") and shutil.which("ffprobe"))
needs_ffmpeg = unittest.skipUnless(HAS_FFMPEG, "Requires FFmpeg and ffprobe on PATH")

WIDTH, HEIGHT, BITS = 192, 64, 12


def _ffmpeg(args, data=None):
    proc = subprocess.run(["ffmpeg", "-v", "error", "-y", *args], input=data, capture_output=True, timeout=60)
    if proc.returncode != 0:
        raise AssertionError(proc.stderr.decode(errors="replace"))
    return proc.stdout


def make_clip(path, *, frames=90, rate="30", gop=30, bframes=0, codec="libx264", audio=1):
    """A clip whose frames carry their own number as black and white bars."""
    raw = bytearray()
    for index in range(frames):
        frame = np.full((HEIGHT, WIDTH), 30, np.uint8)
        for bit in range(BITS):
            if index >> bit & 1:
                frame[:, bit * 16:(bit + 1) * 16] = 220
        raw += frame.tobytes()
    num, _, den = rate.partition("/")
    seconds = frames * int(den or 1) / int(num)
    args = ["-f", "rawvideo", "-pix_fmt", "gray", "-s", f"{WIDTH}x{HEIGHT}", "-r", rate, "-i", "-"]
    for tone in range(audio):
        args += ["-f", "lavfi", "-i", f"sine=frequency={440 + 200 * tone}:duration={seconds}"]
    args += ["-map", "0"] + [a for i in range(audio) for a in ("-map", str(i + 1))]
    args += ["-c:v", codec, "-pix_fmt", "yuv420p", "-g", str(gop), "-bf", str(bframes)]
    args += ["-sc_threshold", "0" if codec == "libx264" else "1000000000"]
    if audio:
        args += ["-c:a", "mp2" if Path(path).suffix in (".mpg", ".ts") else "aac"]
    _ffmpeg([*args, str(path)], bytes(raw))
    return str(path)


def frame_numbers(path):
    """The source frame numbers of every video frame a file decodes to."""
    out = _ffmpeg(["-i", str(path), "-map", "0:v:0", "-fps_mode", "passthrough",
                   "-f", "rawvideo", "-pix_fmt", "gray", "-"])
    frames = np.frombuffer(out, np.uint8).reshape(-1, HEIGHT, WIDTH)
    return [sum(int(f[20:40, b * 16 + 4:b * 16 + 12].mean() > 125) << b for b in range(BITS)) for f in frames]


class WorkflowCase(unittest.TestCase):
    """Runs in a temp folder, so reports/ and its backups land there."""

    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="workflow_test_")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        previous = Path.cwd()
        os.chdir(self.root)
        self.addCleanup(os.chdir, previous)
        (self.root / "reports").mkdir()
        self.book = self.root / "reports" / "w.xlsx"
        self.out = self.root / "out"

    def file(self, name, data=b"x"):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return str(path)

    def workbook(self, path=None, **sheets):
        """Each sheet is a list of dicts; the headers are the union of their keys."""
        wb = openpyxl.Workbook()
        wb.remove(wb.active)
        for name, rows in sheets.items():
            ws = wb.create_sheet(name)
            headers = list(dict.fromkeys(key for row in rows for key in row))
            ws.append(headers)
            for row in rows:
                ws.append([row.get(h) for h in headers])
        wb.save(path or self.book)

    def rows(self, sheet, path=None):
        ws = openpyxl.load_workbook(path or self.book)[sheet]
        values = list(ws.values)
        return [dict(zip(values[0], row, strict=True)) for row in values[1:]]

    def run_workflow(self, **options):
        """Return (exit code, result rows by kind, printed text)."""
        options.setdefault("apply", True)
        manifest = self.root / "reports" / "m.json"
        printed = io.StringIO()
        # A dry run writes no manifest, so the results are taken from the summary step.
        with redirect_stdout(printed), mock.patch.object(rr, "_print_summary", wraps=rr._print_summary) as summary:
            code = rr.run_workflow(workbook=str(self.book), output_root=str(self.out),
                                   cache_path=str(self.root / "cache.json"), manifest=str(manifest), **options)
        return code, summary.call_args.args[0], printed.getvalue()
