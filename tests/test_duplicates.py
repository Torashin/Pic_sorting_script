"""Only files that really match are put in Duplicates."""

import os
import shutil
import subprocess
import unittest

from PIL import Image

from photo_helpers import TempFolderTest, make_photo, names, set_modified
from photos.sorting import SortOptions, bulkprocess

SAVED = "2024-02-20 10:00:00"


@unittest.skipUnless(os.name == "nt", "Uses the bundled Windows ExifTool")
class DuplicateTest(TempFolderTest):
    def sort_against(self, existing, incoming):
        """Sort one photo into a destination that already holds another of the same name."""
        (self.dest / "2024-02").mkdir()
        shutil.copy2(existing, self.dest / "2024-02" / "IMG_2.jpg")
        shutil.copy2(incoming, self.source / "IMG_2.jpg")
        bulkprocess(str(self.source), str(self.dest))
        return names(self.dest)

    def photo(self, name, seed, taken="2024:02:19 12:00:00"):
        return make_photo(self.root / name, seed=seed, taken=taken, model="CamX", modified=SAVED)

    def test_different_pictures_with_matching_metadata_are_both_kept(self):
        result = self.sort_against(self.photo("a.jpg", 1), self.photo("b.jpg", 2))
        self.assertEqual(result, ["2024-02/IMG_2 (2).jpg", "2024-02/IMG_2.jpg"])

    def test_same_picture_saved_differently_is_a_duplicate(self):
        existing = self.photo("a.jpg", 1)
        incoming = self.photo("b.jpg", 1)
        with open(incoming, "ab") as f:
            f.write(b"\0")
        set_modified(incoming, SAVED)
        result = self.sort_against(existing, incoming)
        self.assertEqual(result, ["2024-02/IMG_2.jpg", "Duplicates/2024-02/IMG_2.jpg"])

    def test_pictures_that_only_look_alike_are_both_kept(self):
        gradient = Image.radial_gradient("L").resize((1200, 900))
        scene = Image.merge("RGB", (gradient, gradient.rotate(90), gradient.rotate(180)))
        scene.paste((20, 90, 200), (0, 600, 1200, 900))
        next_shot = scene.copy()
        next_shot.paste((200, 20, 30), (400, 350, 440, 390))
        others = {"burst": next_shot, "grey": scene.convert("L").convert("RGB"), "small": scene.resize((600, 450))}
        exif = Image.Exif()
        exif[36867] = "2024:02:19 12:00:00"
        for name, picture in {"first": scene, **others}.items():
            picture.save(self.root / f"{name}.jpg", exif=exif)
            set_modified(self.root / f"{name}.jpg", SAVED)
        for name in others:
            with self.subTest(name):
                shutil.rmtree(self.dest)
                self.dest.mkdir()
                result = self.sort_against(self.root / "first.jpg", self.root / f"{name}.jpg")
                self.assertEqual(result, ["2024-02/IMG_2 (2).jpg", "2024-02/IMG_2.jpg"])

    @unittest.skipUnless(shutil.which("ffmpeg"), "Requires FFmpeg on PATH")
    def test_repeated_copy_of_a_redated_video_is_a_duplicate(self):
        video = self.source / "2024-02-19.mp4"
        subprocess.run(["ffmpeg", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc2=size=160x120:rate=10:duration=1",
                        "-metadata", "creation_time=2024-02-25T12:00:00Z", str(video)], check=True, timeout=30)
        set_modified(video, SAVED)
        for _ in range(2):
            bulkprocess(str(self.source), str(self.dest),
                        SortOptions(update_meta_date=True, filedate_beats_metadata=True))
        self.assertEqual(names(self.dest), ["2024-02/2024-02-19.mp4", "Duplicates/2024-02/2024-02-19.mp4"])

    def test_unreadable_capture_time_is_not_a_failure(self):
        result = self.sort_against(self.photo("a.jpg", 1, "0000:00:00 00:00:00"), self.photo("b.jpg", 1))
        self.assertEqual(result, ["2024-02/IMG_2 (2).jpg", "2024-02/IMG_2.jpg"])

    def test_same_name_with_another_capture_time_is_kept(self):
        result = self.sort_against(self.photo("a.jpg", 1), self.photo("b.jpg", 1, "2024:02:20 12:00:00"))
        self.assertEqual(result, ["2024-02/IMG_2 (2).jpg", "2024-02/IMG_2.jpg"])


if __name__ == "__main__":
    unittest.main()
