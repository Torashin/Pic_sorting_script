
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

"""Helpers run by hand, for example: python -c "from photos import tools; tools.change_extension_case('folder')"."""

import concurrent.futures
import os
import re
import time

from PIL import Image

from photos.dates import daysbetween
from photos.duplicates import IMG_META_TAGS, VID_META_TAGS, compare_exif
from photos.fileinfo import FileManager
from photos.files import get_list_of_files, place_file, update_file_meta_date
# edit_metadata is imported to be run by hand from here.
from photos.metadata import edit_metadata, get_media_type, get_metadata, set_creation_date  # noqa: F401
from photos.sorting import SortOptions, bulkprocess

def run_on_files(function, paths, threads, *args):
    """Run function(path, *args) on every path. Returns the failures as (path, error)."""
    t0 = time.time()
    failed = []
    with concurrent.futures.ThreadPoolExecutor(threads) as executor:
        futures = {executor.submit(function, path, *args): path for path in paths}
        for future in concurrent.futures.as_completed(futures):
            try:
                future.result()
            except Exception as e:
                failed.append((futures[future], str(e)))
    print(f'\nFinished in {round(time.time() - t0)} seconds with {len(failed)} failures')
    for path, error in failed:
        print(f'  {path}: {error}')
    return failed


def fixcreationdate(path, source_dir, filemanager):
    print ('Processing ' + path)
    fileobj = filemanager.get_file(path, source_dir)
    if daysbetween(fileobj.creation_date, fileobj.modified_date) < 0:
        print ('Fixing creation date from ' + fileobj.creation_date + ' to ' + fileobj.modified_date)
        fileobj.updated_creation_date = fileobj.modified_date
        set_creation_date(fileobj.abs_path, fileobj.updated_creation_date)


def bulkfixcreationdates(directory):
    return run_on_files(fixcreationdate, get_list_of_files(directory), 48, directory, FileManager())


def find_similar_fnames(input_path):
    directory = os.path.dirname(input_path)
    input_filename, input_extension = os.path.splitext(os.path.basename(input_path))
    matching_files = []
    # Create a regular expression pattern to match the format "filename (integer).extension"
    pattern = re.compile(rf'{re.escape(input_filename)}(\s*\(\d+\))?(\.jpg|\.jpeg|{re.escape(input_extension)})', re.IGNORECASE)
    for filename in os.listdir(directory):
        full_path = os.path.join(directory, filename)
        if os.path.isfile(full_path):
            match = pattern.fullmatch(filename)
            if match:
                matching_files.append(filename)
    return matching_files


def generate_unique_filename(base_filename, existing_filenames):
    if not existing_filenames:
        return base_filename
    filename, ext = os.path.splitext(base_filename)
    n = 2
    new_filename = base_filename
    while any(new_filename.lower() == name.lower() for name in existing_filenames):
        new_filename = f"{filename} ({n}){ext}"
        n += 1
    return new_filename


def convert_heic_to_jpeg(orig_file_path, jpeg_path, filemanager, quality=90):
    origfileobj = filemanager.get_file(orig_file_path, os.path.dirname(orig_file_path))
    with Image.open(orig_file_path) as img:  # Open the image file
        icc_profile = img.info.get('icc_profile')
        exif_data = img.getexif()
        # Save the image with appropriate parameters
        img.save(jpeg_path, format='JPEG', quality=quality, icc_profile=icc_profile, exif=exif_data)
    set_creation_date(jpeg_path, origfileobj.creation_date)


def check_for_matching_jpeg(heic_path, existing_jpeg_names, filemanager):    #check if jpeg with the same name and metadata exits
    dir = os.path.dirname(heic_path)
    heic_fileobj = filemanager.get_file(heic_path)
    for jpeg_filename in existing_jpeg_names:
        jpeg_path = os.path.join(dir, jpeg_filename)
        meta_comp_result = compare_exif(heic_fileobj, filemanager.get_file(jpeg_path), 'image')  # Compare metadata
        if meta_comp_result in ['same']:
            print(f'A matching JPEG for {heic_path} already exists: {jpeg_filename}')
            return True
    return False


def smart_heic_to_jpeg(heic_path, source_dir, filemanager, QUALITY=90):
    print(f'Smart conversion  of {heic_path}')
    if heic_path.lower().endswith('.heic'):
        dir = os.path.dirname(heic_path)
        jpeg_path = os.path.splitext(heic_path)[0] + '.jpg'
        existing_jpeg_names = find_similar_fnames(jpeg_path)
        if existing_jpeg_names:
            print(f'There are already some jpegs similar to {heic_path}')
            if check_for_matching_jpeg(heic_path, existing_jpeg_names, filemanager):  # if there's a matching jpeg (using metadata)
                print(f'Found a jpeg match for {heic_path} with the same name. Skipping.')
                return
            else:
                jpeg_name = os.path.basename(jpeg_path)
                jpeg_name = generate_unique_filename(jpeg_name, existing_jpeg_names)
                jpeg_path = os.path.join(dir, jpeg_name)
                convert_heic_to_jpeg(heic_path, jpeg_path, filemanager, QUALITY)
        else:
            print(f'No existing jpegs similar to {heic_path}. Creating jpeg.')
            convert_heic_to_jpeg(heic_path, jpeg_path, filemanager, QUALITY)


def bulk_convert_heic(dir_path, QUALITY=90):
    paths = [path for path in get_list_of_files(dir_path) if path.lower().endswith('.heic')]
    return run_on_files(smart_heic_to_jpeg, paths, 12, dir_path, FileManager(), QUALITY)


def copy_to_date_dir_format(source_dir, destination):
    bulkprocess(source_dir, destination, SortOptions(only_use_folderdate=True))


def sort_by_exif_quality(abs_path, source_dir, dest_dir, filemanager):
    print ('Processing ' + abs_path)
    supported_extensions = ('.jpg', '.jpeg', '.heic', '.mov', '.png', '.mp4', '.m4v', '.mpg')
    fileobj = filemanager.get_file(abs_path, source_dir)
    fileobj.new_basename = fileobj.basename
    if fileobj.extension not in supported_extensions:
        print(abs_path + ' does not have an accepted extension; `skipping...')
    else:
        filetype = get_media_type(abs_path)
        all_meta = get_metadata([abs_path])[0]
        if filetype == 'image':
            meta_tags = IMG_META_TAGS
        elif filetype == 'video':
            meta_tags = VID_META_TAGS
        else:
            print(f'File {abs_path} is not an image or a video - can not get metadata')
            meta_tags = []
        missing_keys = set()
        for key in meta_tags:  # Use the central list of relevant metadata
            value = all_meta.get(key)
            if value is None:
                missing_keys.add(key)
        if len(missing_keys) == len(meta_tags):
            print("Missing all metadata keys.")
            folder = 'Missing_all_meta'
        elif not missing_keys:
            print("Has all metadata keys.")
            folder = 'Full_metadata'
        else:
            print(f"Missing {len(missing_keys)} metadata keys: {missing_keys}")
            folder = 'Missing_some_meta'
        fileobj.dest_dir = f'{dest_dir}/{folder}/'
        fileobj.new_rel_dir = fileobj.rel_dir + '/'
        place_file(fileobj, filemanager, move=False)


def bulkprocess_sort_by_exif_quality(source_dir, dest):
    return run_on_files(sort_by_exif_quality, get_list_of_files(source_dir), 16, source_dir, dest, FileManager())


def change_extension_case(folder_path, case='l'):
    # Convert case to either uppercase or lowercase
    case = case.lower()
    # Traverse through the directory tree
    for root, directories, files in os.walk(folder_path):
        # Iterate over each file in the current directory
        for file_name in files:
            # Split the file name and extension
            base_name, old_extension = os.path.splitext(file_name)
            # Construct the new file name with the new extension
            new_extension_formatted = old_extension.upper() if case == 'u' else old_extension.lower()
            new_file_name = f"{base_name}{new_extension_formatted}"
            if new_file_name != file_name:
                # Rename the file
                print(f'Renaming {file_name} to {new_file_name}')
                os.rename(os.path.join(root, file_name), os.path.join(root, new_file_name))


def mirror_cdate_to_video_file(dest_file, source_dir, dest_dir, filemanager):
    dest_fileobj = filemanager.get_file(dest_file, dest_dir, is_in_dest=True)
    if dest_fileobj.media_type != 'video':
        return
    source_file = os.path.join(source_dir, dest_fileobj.rel_path)
    if not os.path.exists(source_file):
        print(f"File {dest_fileobj.rel_path} does not exist in source directory.")
        return
    source_fileobj = filemanager.get_file(source_file, source_dir)
    set_creation_date(dest_file, source_fileobj.creation_date)
    dest_fileobj.decided_date = source_fileobj.creation_date
    update_file_meta_date(dest_fileobj)


def mirror_cdate_to_video_files(source_dir, dest_dir, folder_depth=1):
    # Written to batch copy file creation metadata to the new optimised versions of video files
    return run_on_files(mirror_cdate_to_video_file, get_list_of_files(dest_dir, folder_depth), 1,
                        source_dir, dest_dir, FileManager())
