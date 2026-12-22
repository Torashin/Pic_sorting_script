"""The helpers that are run by hand."""

import os
import unittest
from unittest import mock

from PIL import Image

from photo_helpers import TempFolderTest, make_photo, names
from photos import tools


class ToolsTest(TempFolderTest):
    def test_errors_from_worker_threads_are_reported(self):
        make_photo(self.source / "a.jpg")
        (self.source / "a.heic").write_bytes(b"broken")
        boom = mock.Mock(side_effect=OSError("boom"))
        for helper, target, args in (
            (tools.bulkfixcreationdates, "fixcreationdate", (str(self.source),)),
            (tools.bulk_convert_heic, "smart_heic_to_jpeg", (str(self.source),)),
            (tools.bulkprocess_sort_by_exif_quality, "sort_by_exif_quality", (str(self.source), str(self.dest))),
        ):
            with self.subTest(target), mock.patch.object(tools, target, boom):
                self.assertIn("boom", [error for _, error in helper(*args)])

    def test_mirroring_dates_reports_only_videos_without_a_source(self):
        (self.dest / "new.mp4").write_bytes(b"\0\0\0\x18ftypisom\0\0\0\0isomiso2")
        make_photo(self.dest / "still.jpg")
        tools.mirror_cdate_to_video_files(str(self.source), str(self.dest))
        self.assertIn("new.mp4 does not exist", self.output.getvalue())
        self.assertNotIn("still.jpg does not exist", self.output.getvalue())

    @unittest.skipUnless(os.name == "nt", "Uses the bundled Windows ExifTool")
    def test_helpers_still_place_and_convert_photos(self):
        make_photo(self.source / "a.jpg", taken="2024:02:19 12:00:00")
        self.assertEqual(tools.bulkprocess_sort_by_exif_quality(str(self.source), str(self.dest)), [])
        self.assertEqual(names(self.dest), ["Missing_some_meta/a.jpg"])
        Image.new("RGB", (64, 64), "red").save(self.source / "b.heic", format="HEIF")
        self.assertEqual(tools.bulk_convert_heic(str(self.source)), [])
        self.assertIn("b.jpg", names(self.source))


if __name__ == "__main__":
    unittest.main()
