"""Which source frames a lossless cut actually contains."""

import math
import unittest
from pathlib import Path

from test_workflow_support import WorkflowCase, frame_numbers, make_clip, needs_ffmpeg
from workflow.media import remux_clip_lossless

# (extension, codec, B-frames, frame rate)
SOURCES = [
    (ext, "mpeg2video" if ext == "mpg" else "libx264", bframes, rate)
    for ext in ("mp4", "mkv", "ts", "mpg")
    for bframes in (0, 2)
    # Tape captures are 29.97 fps, where keyframes do not fall on whole seconds.
    for rate in ("30000/1001",)
]
# (start seconds, end seconds): on a keyframe, between keyframes, and from the beginning
RANGES = [(3.0, 6.0), (3.5, 5.5), (0.0, 2.5)]


@needs_ffmpeg
class CutTests(WorkflowCase):
    def test_every_container_keeps_the_request_and_reports_the_extra_head(self):
        for ext, codec, bframes, rate in SOURCES:
            num, _, den = rate.partition("/")
            fps = int(num) / int(den or 1)
            source = make_clip(self.root / f"s.{ext}", frames=210, rate=rate, codec=codec, bframes=bframes)
            for start, end in RANGES:
                with self.subTest(source=ext, bframes=bframes, rate=rate, start=start):
                    out = self.root / "o.mkv"
                    aligned = remux_clip_lossless(source, str(out), start_s=start, end_s=end)
                    got = frame_numbers(out)
                    first = math.ceil(start * fps - 0.5)
                    wanted = set(range(first, math.floor(end * fps - 0.5)))
                    self.assertEqual(sorted(wanted - set(got)), [], f"got {got[0]}..{got[-1]}")
                    # padded_head_s says where the output starts, to within one frame.
                    self.assertAlmostEqual((start - aligned.padded_head_s) * fps, got[0], delta=1.0)
                    # No more than one keyframe interval of extra head.
                    self.assertGreaterEqual(got[0], first - 31)

    def test_parts_split_at_a_keyframe_share_no_frame(self):
        for ext in ("mp4", "mkv"):
            source = make_clip(self.root / f"s.{ext}", frames=175, rate="25", gop=25)
            out = self.root / f"o.{ext}"
            for start, end in ((1.0, 4.0), (4.0, 6.0)):
                with self.subTest(source=ext, start=start):
                    remux_clip_lossless(source, str(out), start_s=start, end_s=end)
                    self.assertEqual(frame_numbers(out), list(range(int(start * 25), int(end * 25))))

    def test_damaged_source_is_an_error(self):
        source = Path(make_clip(self.root / "s.mkv", frames=300))
        source.write_bytes(source.read_bytes()[:source.stat().st_size // 2])
        with self.assertRaisesRegex(RuntimeError, "damaged"):
            remux_clip_lossless(str(source), str(self.root / "o.mkv"), start_s=1.0, end_s=9.0)

    def test_the_end_of_a_joined_file_whose_timestamps_start_again(self):
        half = Path(make_clip(self.root / "half.mpg", frames=90, codec="mpeg2video"))
        joined = self.root / "joined.mpg"
        joined.write_bytes(half.read_bytes() * 2)
        out = self.root / "o.mkv"
        remux_clip_lossless(str(joined), str(out), start_s=0.0, end_s=1000.0)
        self.assertEqual(len(frame_numbers(out)), len(frame_numbers(joined)))


if __name__ == "__main__":
    unittest.main()
