
# Copyright (C) 2024 Torashin
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.

"""List, name, copy and move files."""

import errno
import os
import pathlib
import shutil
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
        # Get the directory containing the file
        directory, filename = os.path.split(path)
        # List all files in the directory
        files = os.listdir(directory)
        # Convert the target filename to lowercase
        filename_lower = filename.lower()
        # Check if a file with the same lowercase filename exists
        for file in files:
            if file.lower() == filename_lower:
                return directory + '/' + file
        return False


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

        set_creation_date(fileobj.new_abs_path, creation_date)
        if fileobj.update_meta_date:
            update_file_meta_date(fileobj)
        # Last, so that a failure above leaves the original where it was.
        if remove_source:
            os.remove(fileobj.abs_path)
    return fileobj.new_abs_path
