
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

"""Decide whether two files are the same photo or video."""

import filecmp

from photos.dates import secondsbetween
from photos.metadata import exiftool_supported, get_media_type


IMG_META_TAGS = [
    'EXIF:ExifImageWidth',
    'EXIF:ExifImageHeight',
    'EXIF:Make',
    'EXIF:Model',
    'EXIF:DateTimeOriginal',
    'EXIF:ExposureTime',
    'EXIF:FNumber',
    'EXIF:ISO',
    'EXIF:FocalLength',
    'EXIF:GPSLatitude',
    'EXIF:GPSLongitude'
]


VID_META_TAGS = [
    'QuickTime:CreateDate',
    'QuickTime:MediaCreateDate',
    'QuickTime:ContentCreateDate',
    'QuickTime:Duration',
    'QuickTime:ImageWidth',
    'QuickTime:ImageHeight'
]


def is_numeric(input_str):
    try:
        float(input_str)
        return True
    except:
        return False


def compare_exif(fileobj1, fileobj2, filetype):
    metadata1 = fileobj1.metadata
    metadata2 = fileobj2.metadata
    if filetype == 'image':
        meta_tags = IMG_META_TAGS
    elif filetype == 'video':
        meta_tags = VID_META_TAGS
    else:
        print(f'File {fileobj1} is not an image or a video - can not get metadata')
        meta_tags = []
    missing_keys = set()
    for key in meta_tags:  # Use the central list of relevant metadata
        try:
            value1 = metadata1.get(key)
            value2 = metadata2.get(key)
        except Exception as e:
                print(f"An error occurred: {e}")
                return None
        if value1 is None and value2 is None:
            missing_keys.add(key)
        elif value1 is None:
            if key == 'EXIF:DateTimeOriginal' and fileobj1.decided_date:
                value1 = fileobj1.decided_date.replace("-", ":")
            else:
                return 'missing'
        elif value2 is None:
            if key == 'EXIF:DateTimeOriginal' and fileobj2.decided_date:
                value2 = fileobj2.decided_date.replace("-", ":")
            else:
                return 'missing'
        if is_numeric(value1) and is_numeric(value2):
            value1 = round(float(value1), 5)
            value2 = round(float(value2), 5)
        if value1 != value2:
            if (key == 'EXIF:ExifImageWidth' or key == 'EXIF:ExifImageHeight') and metadata1.get('EXIF:Orientation') != metadata2.get('EXIF:Orientation'):
                pass
            elif key == 'EXIF:DateTimeOriginal':
                # A date chosen for one file may stand in for the other's capture time.
                chosen = ((fileobj1, value2), (fileobj2, value1))
                if abs(secondsbetween(value1, value2)) > 1 and not any(
                        f.decided_date and f.decided_date.replace("-", ":") == other for f, other in chosen):
                    return 'different'
            else:
                return 'different'
    if len(missing_keys) == len(meta_tags):
        print("Both files are missing all metadata keys.")
        return 'all missing'
    return 'same'


def imgcomp(fileobj1, fileobj2):
    try:
        similarity = 1.0 - (fileobj1.image_hash - fileobj2.image_hash) / len(fileobj1.image_hash.hash) ** 2
        #print(f"Similarity between the images: {similarity:.1%}")
        return similarity
    except:
        return 0


def are_hash_duplicates(fileobj1, fileobj2, SIMILARITY_THRESHOLD=0.99):
    if not fileobj1.image_hash or not fileobj2.image_hash:
        print(f"Skipping hash compare because one or both files lacked a hash: {fileobj1.abs_path}, {fileobj2.abs_path}")
        return False
    if imgcomp(fileobj1, fileobj2) >= SIMILARITY_THRESHOLD:
        return True
    else:
        return False


def are_duplicates(path1, path2, filemanager):
    """Matching metadata is not enough: the pictures or the bytes must match as well."""
    media_type = get_media_type(path1)
    if not media_type:
        return False
    if filecmp.cmp(path1, path2, shallow=False):
        return True
    fileobj1 = filemanager.get_file(path1)
    fileobj2 = filemanager.get_file(path2)
    if exiftool_supported and compare_exif(fileobj1, fileobj2, media_type) not in ('same', 'all missing'):
        return False
    return are_hash_duplicates(fileobj1, fileobj2)
