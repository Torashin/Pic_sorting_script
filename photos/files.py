# Copyright (C) 2024 Torashin
# SPDX-License-Identifier: GPL-3.0-or-later

"""List, name, copy and move files."""

import errno
import os
import pathlib
import shutil
import stat
import uuid

from photos.duplicates import are_duplicates
from photos.metadata import edit_metadata, get_media_type, set_creation_date


def get_list_of_files(directory, folder_depth=None, onerror=None):
    all_files = []
    for root, dirs, files in os.walk(directory, onerror=onerror):
        depth = root[len(directory) + len(os.path.sep):].count(os.path.sep)
        if folder_depth is None or depth <= folder_depth:
            for file in files:
                all_files.append(os.path.normpath(os.path.join(root, file)))
    return all_files


def case_insensitive_exists(path):
    directory, filename = os.path.split(path)
    filename_lower = filename.lower()
    for file in os.listdir(directory):
        if file.lower() == filename_lower:
            return directory + '/' + file
    # Windows can treat two names as one that the comparison above does not, such as short 8.3 names.
    return path if os.path.lexists(path) else False


def update_file_meta_date(fileobj):
    new_date = fileobj.decided_date.replace("-", ":")
    metadata_changes = {}
    # Read from the new path: after a move there is nothing left at the old one.
    media_type = get_media_type(fileobj.new_abs_path)
    if media_type == 'image':
        metadata_changes['DateTimeOriginal'] = new_date
    elif media_type == 'video':
        metadata_changes['CreateDate'] = new_date
        metadata_changes['MediaCreateDate'] = new_date
    else:
        print('Can\'t change exif date')
        return  # Return if media type is not recognized
    edit_metadata(fileobj.new_abs_path, metadata_changes)


def rename_no_replace(source, target):
    # os.rename refuses an existing target on Windows only.
    if os.name != 'nt' and os.path.lexists(target):
        raise FileExistsError(errno.EEXIST, 'File exists', target)
    os.rename(source, target)


def publish(source, target, move):
    """
    Put source at target, never replacing a file. A copy is written under a temporary
    name first, so an interrupted copy cannot pass for the photo later.
    Returns True if source still has to be removed to complete a move.
    """
    if move:
        try:
            rename_no_replace(source, target)
            return False
        except OSError as e:
            if e.errno != errno.EXDEV:
                raise
    partial = f'{target}.{uuid.uuid4().hex[:8]}.partial'
    try:
        shutil.copy2(source, partial)
        rename_no_replace(partial, target)
    finally:
        if os.path.lexists(partial):
            os.remove(partial)
    return move


def make_writable(path):
    """Clear the read-only flag. Returns the old mode, or None if nothing had to change."""
    mode = os.stat(path).st_mode
    if mode & stat.S_IWRITE:
        return None
    os.chmod(path, mode | stat.S_IWRITE)
    return mode


def set_dates(fileobj, creation_date):
    path = fileobj.new_abs_path
    # Protected camera files are read-only, and ExifTool cannot change those.
    old_mode = make_writable(path)
    try:
        set_creation_date(path, creation_date)
        if fileobj.update_meta_date:
            update_file_meta_date(fileobj)
    finally:
        if old_mode is not None:
            os.chmod(path, old_mode)


def place_file(fileobj, filemanager, move, duplicate_check=True):
    """Copy or move a file to its new path, numbering it if the name is taken."""
    desired_basename = fileobj.new_basename
    creation_date = fileobj.updated_creation_date or fileobj.creation_date
    n = 2
    # Same-named files take turns, so each duplicate check sees finished files.
    with filemanager.name_lock(fileobj.new_abs_path):
        while True:
            pathlib.Path(fileobj.dest_dir + fileobj.problem_path + fileobj.new_rel_dir).mkdir(parents=True, exist_ok=True)
            existing = case_insensitive_exists(fileobj.new_abs_path)
            if not existing:
                try:
                    print(f'{"Moving" if move else "Copying"} {fileobj.abs_path} to {fileobj.new_abs_path}')
                    remove_source = publish(fileobj.abs_path, fileobj.new_abs_path, move)
                    break
                except FileExistsError:
                    continue
            if os.path.samefile(fileobj.abs_path, existing):
                print(f'{fileobj.abs_path} is already in place')
                return existing
            if (duplicate_check and fileobj.problem_path != '/Duplicates/'
                    and are_duplicates(fileobj.abs_path, existing, filemanager)):
                print(f'{fileobj.abs_path} has been recognised as a duplicate of {existing}')
                fileobj.problem_path = '/Duplicates/'
            else:
                fileobj.new_basename = f'{desired_basename} ({n})'
                n += 1

        try:
            set_dates(fileobj, creation_date)
        except Exception:
            # The original of a move to another drive is still there. A copy left here would become a duplicate.
            if remove_source:
                make_writable(fileobj.new_abs_path)
                os.remove(fileobj.new_abs_path)
            raise
        # Last, so that a failure above leaves the original where it was.
        if remove_source:
            make_writable(fileobj.abs_path)
            os.remove(fileobj.abs_path)
    return fileobj.new_abs_path
