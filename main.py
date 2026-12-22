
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
#
# For the full license text, see the COPYING file at the root directory of this project.

import PySimpleGUI as sg
from photos.sorting import SortOptions, bulkprocess
import os
import sys
import threading


DEFAULT_SOURCE_DIR = os.path.expanduser('~/Desktop/test')
DEFAULT_DEST_DIR = os.path.expanduser('~/Desktop/dest')


class PicSortingScriptGUI:
    def __init__(self):
        self.working_directory = os.getcwd()
        self.statusbar_color = ('#1c1c1c', '#ffffff')
        self.status = 'Not ready'
        self.total_files = 0
        self.files_processed = 0
        self.files_processed_lock = threading.Lock()
        self.failed_items = []
        self.notice = None  # Shown in the status bar instead of the progress
        self.is_running = False  # Flag to track if process is running
        self.stop_event = threading.Event()  # Event to signal stop
        self.finish_event = threading.Event()  # Event to signal finish
        self.window = self.create_window()


    @property
    def percent_processed(self):
        if self.total_files > 0 and self.files_processed > 0:
            return (self.files_processed / self.total_files) * 100
        else:
            return 0


    def create_window(self):
        sg.theme('DarkBlue')
        main_layout = [
            [sg.Text('Select source directory:', pad=(5, (5, 0)))],
            [sg.InputText(DEFAULT_SOURCE_DIR, size=(50, 1), key='-sourcedir-'),
             sg.FolderBrowse('Browse', initial_folder=self.working_directory)],
            [sg.Text('Select destination directory:', pad=(5, (10, 0)))],
            [sg.InputText(DEFAULT_DEST_DIR, size=(50, 1), key='-destdir-'),
             sg.FolderBrowse('Browse', initial_folder=self.working_directory)],
            [sg.Frame('Options', [
                [sg.Text('File Move Type:')],
                [sg.Radio('Copy', 'file_move_type', key='-copy-', default=True),
                 sg.Radio('Move', 'file_move_type', key='-move-')],
                [sg.Text('File Naming:')],
                [sg.Radio('Use Original', 'file_naming', key='-use_original-', default=True),
                 sg.Radio('Generate from Metadata', 'file_naming', key='-generate-')],
                [sg.Text('File date priority:')],
                [sg.Radio('Prioritise metadata date', 'file_date_priority', key='-metadate-', default=True),
                 sg.Radio('Prioritise file date', 'file_date_priority', key='-filedate-')],
                [sg.Text('Require folder date match?')],
                [sg.Radio('No', 'need_folderdate', key='-folderdate_false-', default=True),
                 sg.Radio('Yes', 'need_folderdate', key='-folderdate_true-')],
                [sg.Text('Update file creation date?')],
                [sg.Radio('No', 'update_file_date', key='-update_file_date_false-', default=True),
                 sg.Radio('Yes', 'update_file_date', key='-update_file_date_true-')],
                [sg.Text('Update metadata date?')],
                [sg.Radio('No', 'update_meta_date', key='-update_meta_date_false-', default=True),
                 sg.Radio('Yes', 'update_meta_date', key='-update_meta_date_true-')],
            ], pad=(5, (15, 5)))],
            [sg.Push(), sg.Button('Go!', key='-go-', size=(10, 1), pad=((5, 5), (20, 15))),
             sg.Button('Stop', key='-stop-', size=(10, 1), pad=((5, 5), (20, 15)), visible=False)]  # Stop button initially hidden
        ]

        status_bar_layout = [
            [sg.StatusBar(f'Status: {self.status}', key='-statusbar-', size=(50, 1), pad=(5, 5),
                          relief=sg.RELIEF_FLAT, text_color=self.statusbar_color[1],
                          background_color=self.statusbar_color[0], font=('Any', 10, 'bold'))]
        ]

        layout = main_layout + status_bar_layout
        return sg.Window('Pic Sorting Script', layout, finalize=True)


    def update_status(self, status_msg=None):
        if status_msg:
            self.status = status_msg
        elif self.notice:
            self.status = self.notice
        elif self.total_files > 0:
            self.status = f'Processed {self.files_processed} of {self.total_files} files ({self.percent_processed:.1f}% complete)'
        else:
            self.status = 'Ready'
        if self.window:
            self.window['-statusbar-'].update(f'Status: {self.status}', text_color=self.statusbar_color[1],
                                              background_color=self.statusbar_color[0])


    def start_process(self, values):
        sourcedir = values['-sourcedir-']
        destdir = values['-destdir-']
        # An empty destination would sort into the root of the current drive.
        if not os.path.isdir(sourcedir) or not destdir.strip():
            self.notice = 'Choose an existing source folder and a destination folder'
            self.update_status()
            return
        options = SortOptions(
            movefiles=values['-move-'],
            rename=values['-generate-'],
            filedate_beats_metadata=values['-filedate-'],
            need_folderdate_match=values['-folderdate_true-'],
            update_file_date=values['-update_file_date_true-'],
            update_meta_date=values['-update_meta_date_true-'],
        )

        # Update status bar
        self.total_files = 0  # Set the total number of files (replace with actual count)
        self.files_processed = 0
        self.failed_items = []
        self.notice = None
        self.update_status()

        # Set flags
        self.is_running = True

        # Update button states
        self.window['-go-'].update(visible=False)
        self.window['-stop-'].update(visible=True)

        # Start processing in a separate thread
        self.process_thread = threading.Thread(
            target=bulkprocess,
            args=(sourcedir, destdir, options, self)
        )
        self.process_thread.start()


    def stop_process(self):
        # Not joined: files in progress can take minutes. finish_run follows.
        self.stop_event.set()


    def finish_run(self):
        self.is_running = False
        self.finish_event.clear()
        self.stop_event.clear()
        # Update button states
        self.window['-go-'].update(visible=True)
        self.window['-stop-'].update(visible=False)
        if self.failed_items:
            self.notice = f'Finished with {len(self.failed_items)} failures'
            sg.popup_scrolled('\n'.join(f'{path}: {error}' for path, error in self.failed_items),
                              title=self.notice, non_blocking=True)


    def run(self):
        while True:
            self.update_status()
            event, values = self.window.read(timeout=100)  # Increase the timeout for smoother status bar updates
            if event == sg.WIN_CLOSED:
                # Otherwise a Move would carry on with no window.
                if self.is_running:
                    self.stop_process()
                    self.process_thread.join()
                break
            elif event == '-go-':
                if not self.is_running:
                    self.start_process(values)
            elif event == '-stop-':
                if self.is_running:
                    self.stop_process()
            elif self.finish_event.is_set():
                self.finish_run()

        self.window.close()


# Instantiate and run the GUI
if __name__ == '__main__':
    # With output sent to a file, printing a name outside the Windows code page would stop that photo.
    if sys.stdout:
        sys.stdout.reconfigure(errors='replace')
    gui = PicSortingScriptGUI()
    gui.run()

