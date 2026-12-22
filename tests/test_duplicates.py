"""Only files that really match are put in Duplicates."""

import os
import shutil
import unittest

from PIL import Image

from photo_helpers import TempFolderTest, make_photo, names, set_modified
from photos.sorting import bulkprocess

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

    def test_two_shots_of_a_burst_are_both_kept(self):
        shots = []
        for name, x in (("a.jpg", 400), ("b.jpg", 430)):
            scene = Image.radial_gradient("L").resize((1200, 900)).convert("RGB")
            scene.paste((200, 20, 30), (x, 350, x + 90, 600))
            exif = Image.Exif()
            exif[36867] = "2024:02:19 12:00:00"
            scene.save(self.root / name, exif=exif)
            set_modified(self.root / name, SAVED)
            shots.append(self.root / name)
        self.assertEqual(self.sort_against(*shots), ["2024-02/IMG_2 (2).jpg", "2024-02/IMG_2.jpg"])

    def test_same_name_with_another_capture_time_is_kept(self):
        result = self.sort_against(self.photo("a.jpg", 1), self.photo("b.jpg", 1, "2024:02:20 12:00:00"))
        self.assertEqual(result, ["2024-02/IMG_2 (2).jpg", "2024-02/IMG_2.jpg"])


if __name__ == "__main__":
    unittest.main()
