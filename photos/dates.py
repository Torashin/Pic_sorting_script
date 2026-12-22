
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

"""Parse dates from names and choose the date a file is sorted by."""

import os
from datetime import datetime

import datefinder


def daysbetween(d1, d2):
    # earlier date goes first to return positive number
    try:
        d1 = datetime.strptime(d1, "%Y-%m-%d %H-%M-%S")
        d2 = datetime.strptime(d2, "%Y-%m-%d %H-%M-%S")
        secondsapart = (d2 - d1).total_seconds()
        daysapart = secondsapart / 86400
        return daysapart
    except:
        return 9999


def secondsbetween(d1, d2):
    # earlier date goes first
    d1 = d1.replace(':', '-')
    d2 = d2.replace(':', '-')
    d1 = datetime.strptime(d1, "%Y-%m-%d %H-%M-%S")
    d2 = datetime.strptime(d2, "%Y-%m-%d %H-%M-%S")
    secondsapart = (d2 - d1).total_seconds()
    return secondsapart


def parentdirname(pathstr, levels=1):
    i = 0
    while i < levels:
        pathstr = os.path.split(pathstr)[0]
        i = i + 1
    dirname = os.path.split(pathstr)[1]
    dirname = dirname.replace("_1", "")
    return dirname


def analyse_date(date_input):
    # checks if string is a date and if so returns it in standard format
    try:
        # noinspection PyTypeChecker
        date_as_list = list(datefinder.find_dates(date_input, base_date=datetime(2000, 1, 1)))
        if len(date_as_list) != 1:
            # Found zero or multiple dates
            return False
        out_check_a = date_as_list[0]
        # noinspection PyTypeChecker
        out_check_b = list(datefinder.find_dates(date_input, base_date=datetime(2001, 2, 2)))[0]
        if (out_check_a.year != out_check_b.year) or (out_check_a.month != out_check_b.month):
            return False
        else:
            datewrongformat = str(out_check_a)
            daterightformat = datewrongformat.replace(":", "-")
            return daterightformat
    except ValueError:
        return False


def datelogic(
    fileobj,
    need_folderdate_match,
    cdate_beats_mdate,
    only_use_folderdate,
):
    """
    Decide which date to adopt, prioritizing folder/filename/meta/file date
    according to your existing logic. If known_year or known_month are provided,
    then we first discard any date fields that don't match that year/month.
    """

    # We'll create local variables for each date field so we can selectively
    # set them to False if they don't match known_year/month:
    cdate = fileobj.updated_creation_date  # This is the "file date" (creation/mod)
    mdate = fileobj.meta_date
    fdate = fileobj.filename_date
    flddate = fileobj.folder_date
    known_year = fileobj.known_year
    known_month = fileobj.known_month

    # A helper to check if a date string "YYYY-MM-DD HH-MM-SS" matches known year/month
    def matches_year_month(date_str):
        if not date_str or date_str is False:
            return False
        if known_year is None and known_month is None:
            return True  # not forcing any year/month, accept
        try:
            dt = datetime.strptime(date_str, "%Y-%m-%d %H-%M-%S")
        except ValueError:
            return False
        if known_year is not None and dt.year != known_year:
            return False
        if known_month is not None and dt.month != known_month:
            return False
        return True

    # Filter out date fields that do NOT match the forced year/month (if any)
    if not matches_year_month(cdate):
        cdate = False
    if not matches_year_month(mdate):
        mdate = False
    if not matches_year_month(fdate):
        fdate = False
    if not matches_year_month(flddate):
        flddate = False

    # Now the main logic:

    # First, see if we can unify folder_date and filename_date:
    filename_or_folder_date = None
    if flddate and fdate:
        # If they're within 32 days, prefer filename date, else folder date
        if abs(daysbetween(flddate, fdate)) <= 32:
            filename_or_folder_date = fdate
        else:
            filename_or_folder_date = flddate
    elif fdate:
        filename_or_folder_date = fdate
    else:
        filename_or_folder_date = flddate

    # If both folder_date and filename_date are False (meaning no match or none exist):
    if filename_or_folder_date is False:
        # If the user requires folderdate:
        if need_folderdate_match or only_use_folderdate:
            print(f"Failed to get folder date for {fileobj.abs_path}, - not allowed to proceed (need_folderdate_match=True)")
            return False
        else:
            # If meta_date is close to file date, pick whichever has priority
            days_mdate_to_cdate = daysbetween(mdate, cdate)
            if days_mdate_to_cdate < 0:        # cdate is earlier than mdate
                return cdate
            elif days_mdate_to_cdate < 62:    # mdate is less than 62 days before cdate
                    return mdate
            # mdate is more than 62 days before cdate
            elif known_year:
                if cdate_beats_mdate or not mdate:
                    return cdate
                else:
                    return mdate
            else:
                print(f"Failed to get folder date and metadata date for {fileobj.abs_path}")
                return False

    # If we have some folder/filename date:
    days_mdate_to_cdate = daysbetween(mdate, cdate)                         # If negative, cdate is earlier than mdate.
    days_c_to_f_or_f_date = daysbetween(cdate, filename_or_folder_date)     # If negative, filename_or_folder_date is earlier than cdate.
    days_m_to_f_or_f_date = daysbetween(mdate, filename_or_folder_date)     # If negative, filename_or_folder_date is earlier than mdate.

    if days_mdate_to_cdate < 0:
        cdate_beats_mdate = True

    if cdate_beats_mdate:
        # Check if cdate is close (within 62 days) to folder/filename date
        if abs(days_c_to_f_or_f_date) < 62:
            print(f"Using file date for {fileobj.abs_path} (which matches folder/filename date)")
            return cdate
        elif abs(days_m_to_f_or_f_date) < 62:
            print(f"Using metadata date for {fileobj.abs_path} (which matches folder/filename date)")
            return mdate
        else:
            # If we're forced to match folderdate but neither cdate nor mdate is close:
            if need_folderdate_match:
                print(f"Failed to get an accurate date for {fileobj.abs_path} because none agreed with folderdate")
                return False
            elif abs(days_mdate_to_cdate) < 62:
                print(f"Using file date for {fileobj.abs_path} (it does not match folder date, but is close to meta date)")
                return cdate
            else:
                print(f"Failed to get an accurate date for {fileobj.abs_path} because none agreed")
                return False
    else:
        # Meta date has priority
        if mdate and abs(days_m_to_f_or_f_date) < 62:
            print(f"Using metadata date for {fileobj.abs_path}, which matches folder/filename date")
            return mdate
        elif cdate and abs(days_c_to_f_or_f_date) < 62:
            print(f"Using file date for {fileobj.abs_path}, which matches folder/filename date")
            return cdate
        else:
            if need_folderdate_match:
                print(f"Failed to get an accurate date for {fileobj.abs_path} because none matched folderdate")
                return False
            elif abs(days_mdate_to_cdate) < 62:
                print(f"Using metadata date for {fileobj.abs_path} (it does not match folder date, but is close to file date)")
                return mdate
            else:
                print(f"Failed to get an accurate date for {fileobj.abs_path} because none of them agreed")
                return False
