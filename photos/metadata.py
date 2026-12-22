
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

"""Read and write file metadata and dates through ExifTool."""

import pathlib
import platform

import exifread
import filetype

exiftool_path = None
if platform.system() == "Windows":
    import exiftool                     # Install PyExifTool
    exiftool_path = str(pathlib.Path(__file__).resolve().parents[1] / "resources" / "exiftool.exe")
    exiftool_supported = True
else:
    try:
        import exiftool
        with exiftool.ExifToolHelper(executable=exiftool_path) as et:
            version = et.execute("-ver")
            exiftool_supported = True
    except Exception as e:
        exiftool_supported = False
        print('Please install exiftool for full compatibility')


def get_media_type(path):
    try:
        kind = filetype.guess(path)
        mime = kind.mime
        media_type = mime.split('/')[0]
        return media_type
    except:
        return None


def get_metadata(files):
    metadata = []
    if exiftool_supported:
        try:
            with exiftool.ExifToolHelper(executable=exiftool_path) as et:
                metadata = et.get_metadata(files)
                return metadata
        except Exception as e:
            print(f'Error reading metadata: \n{e}')
    else:
        print('OS is not Windows - using fallback metadata read function, which will be less extensive')
        if isinstance(files, str):
            files = [files]  # Ensure files is a list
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
    # set creation date
    filebytes = file.encode('utf_8')
    newcdate = newcdate.replace("-", ":")
    etcommand = b"-FileCreateDate=" + newcdate.encode('utf_8')
    with exiftool.ExifToolHelper(executable=exiftool_path) as et:
        et.execute(etcommand, filebytes)


def edit_metadata(image_path, metadata_changes):
    if exiftool_supported:
        print('Starting metadata edit...')
        with exiftool.ExifToolHelper(executable=exiftool_path) as et:
            try:
                et.execute("-overwrite_original", *[f"-{k}={v}" for k, v in metadata_changes.items()], image_path)
                print("Metadata edited successfully.")
            except Exception as e:
                print(f"An error occurred while editing metadata: {e}")
    else:
        print('Exiftool needs to be installed to do that')
