# Copyright (C) 2024 Torashin
# SPDX-License-Identifier: GPL-3.0-or-later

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


# The tags that "Update metadata date" writes.
CHOSEN_DATE_TAGS = ('EXIF:DateTimeOriginal', 'QuickTime:CreateDate', 'QuickTime:MediaCreateDate')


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
            elif key in CHOSEN_DATE_TAGS:
                # A date chosen for one file may stand in for the other's capture time.
                chosen = ((fileobj1, value2), (fileobj2, value1))
                if not any(f.decided_date and f.decided_date.replace("-", ":") == other for f, other in chosen):
                    try:
                        if abs(secondsbetween(value1, value2)) > 1:
                            return 'different'
                    except ValueError:  # such as 0000:00:00 00:00:00
                        return 'different'
            else:
                return 'different'
    if len(missing_keys) == len(meta_tags):
        print("Both files are missing all metadata keys.")
        return 'all missing'
    return 'same'


def are_duplicates(path1, path2, filemanager):
    """
    The bytes match, or both the metadata and the picture or video data do. Looking alike is
    not enough: burst shots, edits and smaller copies do that.
    """
    media_type = get_media_type(path1)
    if not media_type:
        return False
    if filecmp.cmp(path1, path2, shallow=False):
        return True
    if not exiftool_supported:
        return False
    fileobj1, fileobj2 = filemanager.get_file(path1), filemanager.get_file(path2)
    if compare_exif(fileobj1, fileobj2, media_type) not in ('same', 'all missing'):
        return False
    return fileobj1.data_hash is not None and fileobj1.data_hash == fileobj2.data_hash
