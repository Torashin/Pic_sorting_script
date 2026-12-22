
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

"""What is known about one file: paths, dates, camera and image hash."""

import os
import threading
import time

import filetype
import imagehash
from PIL import Image
from pillow_heif import register_heif_opener

from photos.dates import analyse_date, parentdirname
from photos.metadata import get_metadata

# Lets image_hash read HEIC photos.
register_heif_opener()


class FileObject:
    def __init__(
            self,
            abs_path: str,
            base_dir: str | None = None,
            is_in_dest: bool = False,
            known_year: int | None = None,
            known_month: int | None = None
    ):

        # Default base_dir to the file's directory so rel paths still work when none is provided.
        self.base_dir = base_dir or os.path.dirname(abs_path)
        self.abs_path = abs_path
        self.abs_dir, self.filename = os.path.split(abs_path)
        self.basename, extension = os.path.splitext(self.filename)
        self.extension = extension.lower()
        self._rel_path = None
        self._rel_dir = None
        self._media_type = None
        self._creation_date = None
        self.updated_creation_date = None
        self._modified_date = None
        self._filename_date = None
        self._folder_date = None
        self._meta_date = None
        self._camera_model = None
        self._metadata = None
        self._image_hash = None
        self.decided_date = None
        self.new_basename = None
        self.new_filename = None
        self.new_rel_dir = None
        self.problem_path = '/'
        self.update_meta_date = False
        self.known_year = known_year
        self.known_month = known_month
        self.is_in_dest = is_in_dest
        if is_in_dest:
            self.dest_dir = base_dir
        else:
            self.dest_dir = None

    @property
    def rel_path(self):
        if self._rel_path is None:
            self._rel_path = os.path.relpath(self.abs_path, self.base_dir)
        return self._rel_path

    @property
    def rel_dir(self):
        if self._rel_dir is None:
            self._rel_dir = os.path.relpath(self.abs_dir, self.base_dir)
        return self._rel_dir

    @property
    def media_type(self):
        if self._media_type is None:
            kind = filetype.guess(self.abs_path)
            if kind is None:
                self._media_type = None
            else:
                mime = kind.mime
                self._media_type = mime.split('/')[0]
        return self._media_type

    @property
    def creation_date(self):
        if self._creation_date is None:
            # get creation time in seconds
            ct_sec = os.path.getctime(self.abs_path)
            # convert to date (in wrong format)
            ct_stamp_wrong = time.ctime(ct_sec)
            # Using the timestamp string to create a
            # time object/structure
            ct_obj = time.strptime(ct_stamp_wrong)
            # Transforming the time object to a timestamp
            # of ISO 8601 format
            self._creation_date = time.strftime("%Y-%m-%d %H-%M-%S", ct_obj)
        return self._creation_date

    @property
    def modified_date(self):
        if self._modified_date is None:
            # get modification time in seconds
            mt_sec = os.path.getmtime(self.abs_path)
            # convert to date (in wrong format)
            mt_stamp_wrong = time.ctime(mt_sec)
            # Using the timestamp string to create a
            # time object/structure
            mt_obj = time.strptime(mt_stamp_wrong)
            # Transforming the time object to a timestamp
            # of ISO 8601 format
            self._modified_date = time.strftime("%Y-%m-%d %H-%M-%S", mt_obj)
        return self._modified_date

    @property
    def filename_date(self):
        if self._filename_date is None:
            filename_date = analyse_date(self.basename[:10])
            self._filename_date = filename_date
        return self._filename_date

    @property
    def folder_date(self):
        if self._folder_date is None:
            folderdate = analyse_date(parentdirname(self.abs_path, 1))
            n = 1
            while folderdate == False:
                if n == 4:
                    folderdate = False
                    break
                else:
                    n = n + 1
                folderdate = analyse_date(parentdirname(self.abs_path, n))
            self._folder_date = folderdate
        return self._folder_date

    @property
    def meta_date(self):
        if self._meta_date is None:
            try:
                tag_priority = [
                    'EXIF:DateTimeOriginal',  # Common for images
                    'QuickTime:CreateDate',  # Videos
                    'QuickTime:MediaCreateDate'  # Videos
                ]
                tagdata = None

                for tag in tag_priority:
                    value = self.metadata.get(tag)
                    if value:
                        tagdata = str(value).replace(":", "-")
                        break

                if not tagdata:
                    print(f"Can't get meta date taken for {self.abs_path}")
                    return False

                if tagdata == '0000-00-00 00-00-00':
                    print(f"Can't get meta date taken for {self.abs_path}")
                    return False

                self._meta_date = tagdata
            except Exception as e:
                print(f"Error getting meta date taken for {self.abs_path}: \n{e}")
                return False

        return self._meta_date

    @property
    def camera_model(self):
        if self._camera_model is None:
            try:
                value = self.metadata.get('Image Model') or self.metadata.get('EXIF:Model')
                if not value:
                    print(f"Can't get camera model for {self.abs_path}")
                    value = ''
                self._camera_model = str(value).replace(":", "-")
            except Exception as e:
                print(f"Error getting camera model for {self.abs_path}: \n{e}")
                self._camera_model = ''
        return self._camera_model

    @property
    def metadata(self):
        if self._metadata is None:
            self._metadata = get_metadata(self.abs_path)[0]
        return self._metadata

    @property
    def new_abs_path(self):
        if self.is_in_dest:
            return self.abs_path
        else:
            return str(self.dest_dir + self.problem_path + self.new_rel_dir + self.new_basename + self.extension)

    @property
    def no_of_tags(self):
        return len(self.metadata)

    @property
    def image_hash(self):
        if not self._image_hash:
            try:
                with Image.open(self.abs_path) as img:  # Open the image file
                    self._image_hash = imagehash.average_hash(img)  # Pass the Image object
            except Exception as e:
                print(f"Error processing image hash for {self.abs_path}: {e}")
                self._image_hash = None  # Handle errors gracefully
        return self._image_hash


class FileManager:
    def __init__(self):
        self.file_objects_dict = {}
        self.name_locks = {}

    def name_lock(self, path):
        return self.name_locks.setdefault(path.lower(), threading.Lock())

    def add_file(self, abs_path, base_dir=None, is_in_dest=False, known_year=None, known_month=None):
        if abs_path not in self.file_objects_dict:
            self.file_objects_dict[abs_path] = FileObject(abs_path, base_dir, is_in_dest, known_year, known_month)

    def get_file(self, abs_path, base_dir=None, is_in_dest=False, known_year=None, known_month=None):
        if abs_path not in self.file_objects_dict:
            print(f"Creating FileObject for {abs_path}")
            self.add_file(abs_path, base_dir, is_in_dest, known_year, known_month)
        return self.file_objects_dict.get(abs_path)
