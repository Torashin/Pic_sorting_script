"""Which source frames a lossless cut actually contains."""

import math
import unittest

from test_workflow_support import WorkflowCase, frame_numbers, make_clip, needs_ffmpeg
from workflow.media import remux_clip_lossless

# (extension, codec, B-frames, frame rate)
SOURCES = [
    (ext, "mpeg2video" if ext == "mpg" else "libx264", bframes, rate)
    for ext in ("mp4", "mkv", "ts", "mpg")
    for bframes in (0, 2)
    for rate in ("30", "30000/1001")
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
                for out_ext in ("mkv", ext):
                    with self.subTest(source=ext, bframes=bframes, rate=rate, start=start, out=out_ext):
                        out = self.root / f"o.{out_ext}"
                        aligned = remux_clip_lossless(source, str(out), start_s=start, end_s=end)
                        got = frame_numbers(out)
                        first = math.ceil(start * fps - 0.5)
                        wanted = set(range(first, math.floor(end * fps - 0.5)))
                        self.assertEqual(sorted(wanted - set(got)), [], f"got {got[0]}..{got[-1]}")
                        # padded_head_s says where the output starts, to within one frame.
                        self.assertAlmostEqual((start - aligned.padded_head_s) * fps, got[0], delta=1.0)
                        # No more than one keyframe interval of extra head.
                        self.assertGreaterEqual(got[0], first - 31)


if __name__ == "__main__":
    unittest.main()
