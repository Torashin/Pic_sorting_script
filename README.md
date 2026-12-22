# Pic Sorting Script

Two tools for tidying a family media library on Windows:

- **Photo sorter** (`main.py`): a small window that copies or moves photos and videos into `YYYY-MM` folders by the date they were taken.
- **Home-video de-duplicator** (`video_dedupe.py` and `video_rename_remux.py`): compares two folders of digitised tapes, writes an Excel workbook showing what overlaps and what is unique, then renames files and cuts out the unique parts without re-encoding.

Back up your files before you use *Move*, or `--apply`.

## Setup

You need:

- Windows and Python 3.14 with Tcl/Tk. FAISS had no Python 3.15 wheel as of 18 October 2026.
- `ffmpeg` and `ffprobe` on PATH, for the video tools.
- ExifTool is included in `resources/`.

In PowerShell, from the repository root:

```powershell
py -3.14 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --only-binary=:all: -r requirements.txt
```

Run every command below from the repository root. Reports and the cache are written to folders relative to it.

## Sort photos

```powershell
.\.venv\Scripts\python.exe main.py
```

Choose a source folder, a destination folder and the options, then press *Go!*.

The sorter reads up to four dates for each file: its metadata, the file date, the file name and the folder name. It uses the metadata or file date when it agrees with another one. If the dates disagree too much, it does not guess. A name like `03-04-1994` is read day first, as 3 April.

| Destination folder | What goes there |
|---|---|
| `YYYY-MM/` | Files with a date the sorter trusts |
| `Duplicates/` | Files whose name is taken by a file with the same bytes, or with matching metadata and exactly the same picture or video data |
| `Couldn't Sort/` | Files with no trustworthy date |
| `Unsupported/` | Files that are not `.jpg`, `.jpeg`, `.heic`, `.png`, `.mov`, `.mp4`, `.m4v`, `.mpg` or `.avi` |

An existing file is never overwritten. A different file with the same name gets a number, such as `IMG_1 (2).jpg`. Files that failed are listed when the run ends.

With *Update metadata date* on, formats ExifTool cannot write, such as `.avi`, are listed as failed.

`photos/tools.py` has extra helpers to run from Python, such as converting HEIC to JPEG.

## De-duplicate home videos

Folder A holds the tapes you may want to retire. Folder B holds the versions you want to keep.

### 1. Choose the folders

Copy `local_settings.example.json` to `local_settings.json` and edit it. Git ignores that file.

- `video_dedupe` takes `folder_a`, `folder_b` and any option of `run_dedupe_pipeline` in `dedupe/pipeline.py`.
- `video_rename_remux` takes any option of `run_workflow` in `video_rename_remux.py`.

### 2. Scan and build the workbook

```powershell
.\.venv\Scripts\python.exe video_dedupe.py
```

You can also give the two folders on the command line. The first scan reads every video and takes a long time. Later scans reuse `resources/cache/video_cache.json`.

| Option | What it compares |
|---|---|
| `run_timeline_scan` (on by default) | Picture hashes along the whole tape. Finds partial overlaps. |
| `run_anchors_scan` | Picture hashes at the start and end only |
| `run_audio_scan` | Sound |
| `run_legacy_scan` | A few frames per video |
| `run_timestamp_scan` | Reads the camcorder's on-screen dates with Windows text recognition |

Automatic worker counts leave one processor core free, so the computer stays usable.

### 3. Review `reports/dedupe_consolidated.xlsx`

| Sheet | Use |
|---|---|
| `Rename_Queue`, `Rename_Done` | Every tape, grouped by match. Type new names in `proposed_new_name`. |
| `Remux_Plan`, `Remux_Short` | Stretches found only on an A tape. `Remux_Short` holds the brief ones. |
| `Edit_Plan` | Your own list of clips to cut and join |
| `Carried_Over` | Your entries for tapes or stretches that are no longer listed |
| `Consolidated`, `A_Coverage`, `B_Coverage`, `Unmatched_A`, `Unmatched_B`, `B_Group_Compare` | The evidence |

To mark a row for step 4, put `run` in `execution_status`. A rebuild keeps what you typed.

The matching is an estimate. Gaps between two matched stretches can be counted as matched. A silent stretch at the end of a tape is treated as blank and is not compared. An A tape that is at least 97% covered has no stretches listed. Watch a tape before you delete it.

### 4. Rename and cut

See what would happen first. This changes nothing:

```powershell
.\.venv\Scripts\python.exe video_rename_remux.py --mode all
```

Then add `--apply` to do it. With no arguments at all, the script uses `local_settings.json` instead.

- `--mode` is `rename`, `remux` (the two remux sheets), `edit` (`Edit_Plan`) or `all`.
- `--include-short` adds the `Remux_Short` rows.
- Cut files go to `Other/remux_output/`. The source tapes are not changed.
- Cuts can only start on a keyframe, so an output may begin slightly before the time you gave.
- Joined clips can show a few wrong frames at the join. That is the price of not re-encoding.
- For a clip that runs to the end of a tape, write `end` in `segment_end_s`.
- Each applied run writes a record of old and new names to `reports/`.
- The exit code is 1 if any row failed.

Save the workbook in Excel after an applied run if it contains formulas. Until then, their values are missing and those rows are refused.

Before a workbook is replaced, the old one is copied to `reports/archive/backups/`.

## Code layout

| Path | Contents |
|---|---|
| `main.py`, `photos/` | Photo sorter window, and the sorting code |
| `video_dedupe.py`, `dedupe/` | Video scans, cache, matching and the review workbook. Thresholds are in `dedupe/settings.py`. |
| `video_rename_remux.py`, `workflow/` | Carrying out the workbook rows |
| `audio_processing.py`, `camcorder_timestamp_ocr.py` | Sound fingerprints and on-screen date reading |
| `run_settings.py` | Reads `local_settings.json` |
| `Other/` | Two standalone helpers and an old PySimpleGUI wheel. Don't install the wheel: it does not work with Tcl/Tk 9. |
| `tests/` | Tests, which use generated files in temporary folders |

Run the tests with:

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests
```

They take about a minute. One of them briefly opens a window.

## Local and public branches

`master` is public and holds no personal paths. Personal settings live in `local_settings.json`, which is committed only on the local `private` branch.

Apart from that file and the task notes in `task_list/`, the two branches have the same content. Copy shared changes to `master` with cherry-picks, never a merge. Push with `git push origin master`. Never use `--all` or `--mirror`.

## Decisions

- 2026-12-22: `private` is never pushed to GitHub. `master` follows it without the personal files.
- 2026-12-22: Heavy scans leave one processor core free.
- 2026-12-22: Numeric dates in file and folder names are read day first, unless the year comes first.
- 2026-12-22: The rules for which leftover stretches are listed for cutting stay as they are.

## License

GNU General Public License v3.0. See `COPYING`.
