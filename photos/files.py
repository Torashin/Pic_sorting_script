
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

import os
import pathlib
import shutil

from photos.duplicates import are_duplicates_OS_dependent
from photos.metadata import edit_metadata, set_creation_date


def get_list_of_files(directory, folder_depth=None):
    all_files = []
    for root, dirs, files in os.walk(directory):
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
    if fileobj.media_type == 'image':
        metadata_changes['DateTimeOriginal'] = new_date
    elif fileobj.media_type == 'video':
        metadata_changes['CreateDate'] = new_date
        metadata_changes['MediaCreateDate'] = new_date
    else:
        print('Can\'t change exif date')
        return  # Return if media type is not recognized
    edit_metadata(fileobj.new_abs_path, metadata_changes)


def copyfile(fileobj, filemanager, duplicate_check=True):
    desired_basename = fileobj.new_basename
    n = 2
    # check if file exist in destination & rename if so
    while True:
        pathlib.Path(fileobj.dest_dir + fileobj.problem_path + fileobj.new_rel_dir).mkdir(parents=True, exist_ok=True)
        existing_file_path = case_insensitive_exists(fileobj.new_abs_path)
        if existing_file_path:
            if duplicate_check and are_duplicates_OS_dependent(fileobj.abs_path, existing_file_path, filemanager) and fileobj.problem_path != '/Duplicates/':
                print(f'{fileobj.abs_path} has been recognised as a duplicate of {existing_file_path}')
                fileobj.problem_path = '/Duplicates/'
            else:
                fileobj.new_basename = f'{desired_basename} ({n})'
                n += 1
        else:
            break
    # copy file
    print(f'Copying {fileobj.abs_path} to {fileobj.new_abs_path}')
    shutil.copy2(fileobj.abs_path, fileobj.new_abs_path)

    if fileobj.updated_creation_date:
        creation_date = fileobj.updated_creation_date
    else:
        creation_date = fileobj.creation_date
    set_creation_date(fileobj.new_abs_path, creation_date)

    if fileobj.update_meta_date:
        update_file_meta_date(fileobj)
    return fileobj.new_abs_path


def movefile(fileobj, filemanager, duplicate_check=True):
    desired_basename = fileobj.new_basename
    n = 2
    # check if file exist in destination & rename if so
    while True:
        pathlib.Path(fileobj.dest_dir + fileobj.problem_path + fileobj.new_rel_dir).mkdir(parents=True, exist_ok=True)
        existing_file_path = case_insensitive_exists(fileobj.new_abs_path)
        if existing_file_path:
            if duplicate_check and are_duplicates_OS_dependent(fileobj.abs_path, existing_file_path, filemanager) and fileobj.problem_path != '/Duplicates/':
                print(f'{fileobj.abs_path} has been recognised as a duplicate of {existing_file_path}')
                fileobj.problem_path = '/Duplicates/'
            else:
                fileobj.new_basename = f'{desired_basename} ({n})'
            n += 1
        else:
            break

    # Then move the file
    shutil.move(fileobj.abs_path, fileobj.new_abs_path)
    set_creation_date(fileobj.new_abs_path, fileobj.updated_creation_date or fileobj.creation_date)

    if fileobj.update_meta_date:
        update_file_meta_date(fileobj)
    return fileobj.new_abs_path
