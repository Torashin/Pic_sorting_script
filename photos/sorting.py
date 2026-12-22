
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

"""Sort a folder of photos and videos into a destination by date."""

import concurrent.futures
import threading
import time
from dataclasses import dataclass

from photos.dates import daysbetween, datelogic
from photos.fileinfo import FileManager
from photos.files import get_list_of_files, place_file


@dataclass(frozen=True)
class SortOptions:
    rename: bool = False
    movefiles: bool = False
    need_folderdate_match: bool = False
    filedate_beats_metadata: bool = False
    update_file_date: bool = False
    update_meta_date: bool = False
    only_use_folderdate: bool = False
    rename_folders: bool = True
    known_year: int | None = None
    known_month: int | None = None


def processfile(abs_path, source_dir, dest_dir, options, manager, gui_obj=None):
    if gui_obj and gui_obj.stop_event and gui_obj.stop_event.is_set():
        return

    print(f'Processing {abs_path}')

    supported_extensions = (
        '.jpg', '.jpeg', '.heic', '.mov',
        '.png', '.mp4', '.m4v', '.mpg', '.avi'
    )

    fileobj = manager.get_file(abs_path, source_dir, known_year=options.known_year, known_month=options.known_month)
    fileobj.dest_dir = dest_dir

    is_supported = fileobj.extension in supported_extensions

    # Determine fallback creation date
    fileobj.updated_creation_date = (
        fileobj.modified_date if daysbetween(fileobj.creation_date, fileobj.modified_date) < 0
        else fileobj.creation_date
    )

    if not is_supported:
        print(f"{abs_path} has an unsupported extension; placing in /Unsupported/")
        fileobj.problem_path = '/Unsupported/'
        fileobj.new_basename = fileobj.basename
        fileobj.new_rel_dir = fileobj.rel_dir + '/'
        place_file(fileobj, manager, options.movefiles)
        if gui_obj:
            with gui_obj.files_processed_lock:
                gui_obj.files_processed += 1
        return  # Skip rest of processing

    # Now run your existing date logic
    fileobj.decided_date = datelogic(
        fileobj,
        options.need_folderdate_match,
        options.filedate_beats_metadata,
        options.only_use_folderdate
    )

    # If no date found, place in "Couldn't Sort"
    if fileobj.decided_date is False:
        print("Couldn't sort " + abs_path + " due to failing to get an accurate date")
        fileobj.problem_path = '/Couldn\'t Sort/'
        fileobj.new_basename = fileobj.basename
        # We still preserve original subfolders
        fileobj.new_rel_dir = fileobj.rel_dir + '/'
    else:
        # Possibly update the file date
        if options.update_file_date:
            fileobj.updated_creation_date = fileobj.decided_date

        # Possibly overwrite metadata
        fileobj.update_meta_date = options.update_meta_date

        # Decide subfolder name
        if options.rename_folders and fileobj.decided_date:
            # For example: YYYY-MM
            fileobj.new_rel_dir = fileobj.decided_date[:7] + '/'
        else:
            # Keep original subfolder
            fileobj.new_rel_dir = fileobj.rel_dir + '/'

        # Rename file or not
        if options.rename and fileobj.decided_date:
            if fileobj.camera_model:
                fileobj.new_basename = f"{fileobj.decided_date} - {fileobj.camera_model}"
            else:
                fileobj.new_basename = fileobj.decided_date
        else:
            fileobj.new_basename = fileobj.basename

    finalfilepath = place_file(fileobj, manager, options.movefiles)

    if gui_obj and finalfilepath:
        with gui_obj.files_processed_lock:
            gui_obj.files_processed += 1


def bulkprocess(source_dir, dest, options=SortOptions(), gui_obj=None):
    t0 = time.time()
    # Cached dates and metadata must not outlive the run that read them.
    filemanager = FileManager()
    failed_items = []
    failed_lock = threading.Lock()
    listoffiles = get_list_of_files(
        source_dir, onerror=lambda e: failed_items.append((e.filename, str(e))))
    if gui_obj:
        gui_obj.total_files = len(listoffiles)
        # Shared before the run ends, so it is complete when finish_event is seen.
        gui_obj.failed_items = failed_items

    def safe_process(abs_path):
        try:
            return processfile(abs_path, source_dir, dest, options, filemanager, gui_obj)
        except Exception as e:
            print(f"Error processing file {abs_path}: {e}")
            with failed_lock:
                failed_items.append((abs_path, str(e)))
            if gui_obj:
                with gui_obj.files_processed_lock:
                    gui_obj.files_processed += 1
            return False

    # Start concurrency
    with concurrent.futures.ThreadPoolExecutor(8) as executor:
        futures = [
            executor.submit(
                safe_process,
                abs_path
            )
            for abs_path in listoffiles
        ]

        # Iterate over completed futures and print exceptions if any
        for future in concurrent.futures.as_completed(futures):
            try:
                # This will re-raise any exception that occurred in the worker
                future.result()
            except Exception as e:
                print(f"Error processing file: {e}")  # Should be rare because safe_process catches most

            # Check for early stop signal
            if gui_obj and gui_obj.stop_event and gui_obj.stop_event.is_set():
                print('\nStarting shut down of ThreadPoolExecutor...\n')
                executor.shutdown(wait=False, cancel_futures=True)
                break

    t1 = time.time()
    totaltime = round(t1 - t0)

    if gui_obj and gui_obj.stop_event and gui_obj.stop_event.is_set():
        print('\nStopped by user after ' + str(totaltime) + ' seconds')
    else:
        print('\nFinished in ' + str(totaltime) + ' seconds')

    if failed_items:
        print(f"\nCompleted with {len(failed_items)} failures:")
        for path, error in failed_items:
            print(f"  {path}: {error}")
    if gui_obj and gui_obj.finish_event:
        gui_obj.finish_event.set()  # Indicate that the process has completed
