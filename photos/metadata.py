# Copyright (C) 2024 Torashin
# SPDX-License-Identifier: GPL-3.0-or-later

"""Read and write file metadata and dates through ExifTool."""

import json
import os
import pathlib
import shutil
import subprocess
import threading

import exifread
import filetype

if os.name == "nt":
    exiftool_path = str(pathlib.Path(__file__).resolve().parents[1] / "resources" / "exiftool.exe")
else:
    exiftool_path = shutil.which("exiftool")
    if not exiftool_path:
        print('Please install exiftool for full compatibility')
exiftool_supported = exiftool_path is not None

_unpack_lock = threading.Lock()
_unpacked = False


def _start_exiftool(args, text=""):
    return subprocess.run([exiftool_path, *args], input=text, capture_output=True, encoding="utf-8", errors="replace",
                          creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))


def run_exiftool(*args):
    """Run ExifTool and return what it prints. Raises if it reports an error."""
    global _unpacked
    with _unpack_lock:
        # exiftool.exe unpacks itself on first use. Several copies doing that at once break each other.
        if not _unpacked:
            _start_exiftool(["-ver"])
            _unpacked = True
    # On the command line, names outside the Windows code page are not found.
    done = _start_exiftool(["-charset", "filename=utf8", "-@", "-"], "\n".join(["-G", "-n", *args]))
    if done.returncode != 0:
        raise RuntimeError(f"ExifTool: {done.stderr.strip() or f'exit code {done.returncode}'}")
    return done.stdout


def get_media_type(path):
    try:
        kind = filetype.guess(path)
        mime = kind.mime
        media_type = mime.split('/')[0]
        return media_type
    except:
        return None


def get_metadata(files):
    if isinstance(files, str):
        files = [files]
    metadata = []
    if exiftool_supported:
        try:
            return json.loads(run_exiftool("-j", *files))
        except Exception as e:
            print(f'Error reading metadata: \n{e}')
    else:
        print('OS is not Windows - using fallback metadata read function, which will be less extensive')
        for file in files:
            if get_media_type(file) == 'image':
                try:
                    with open(file, 'rb') as image_file:
                        tags = exifread.process_file(image_file)
                        # Create a dictionary to store all available metadata fields
                        metadata_entry = {}
                        for tag in tags:
                            tag_name = str(tag)
                            tag_value = str(tags[tag])
                            metadata_entry[tag_name] = tag_value
                        metadata.append(metadata_entry)
                except (IOError, FileNotFoundError, IsADirectoryError) as e:
                    print(f'Error reading metadata for {file}: \n{e}')
            else:
                print('Unsupported file format for this OS')
    return metadata


def set_creation_date(file, newcdate):
    newcdate = newcdate.replace("-", ":")
    run_exiftool(f"-FileCreateDate={newcdate}", file)


def get_data_hash(file):
    """A checksum of the picture or video itself, which metadata edits do not change. None if there is none."""
    if not exiftool_supported:
        return None
    tags = json.loads(run_exiftool("-j", "-api", "ImageHashType=SHA256", "-ImageDataHash", file))[0]
    return tags.get("File:ImageDataHash")


def edit_metadata(image_path, metadata_changes):
    if exiftool_supported:
        print('Starting metadata edit...')
        # -P keeps the file's modified date, which sorting falls back on.
        run_exiftool("-overwrite_original", "-P", *[f"-{k}={v}" for k, v in metadata_changes.items()], image_path)
        print("Metadata edited successfully.")
    else:
        print('Exiftool needs to be installed to do that')
