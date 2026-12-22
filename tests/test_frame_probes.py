"""Finding a short segment in another tape by its picture."""

import unittest
from unittest import mock

import numpy as np

from dedupe import frame_probes


def picture(t_s):
    """A different picture for every whole second."""
    return np.random.default_rng(int(round(t_s))).integers(0, 255, (72, 96), dtype=np.uint8)


def stream(shift_s):
    def frames(_path, start_s, duration_s, *, fps, w, h):
        for n in range(int(duration_s * fps)):
            t_s = round(start_s + n / fps, 1)
            yield t_s, picture(t_s + shift_s)
    return frames


class SegmentSearchTests(unittest.TestCase):
    def test_every_segment_length_lines_up_with_the_grid(self):
        with mock.patch.object(frame_probes.os.path, "exists", return_value=True):
            with mock.patch.object(frame_probes, "stream_gray_frames_ffmpeg", stream(shift_s=0)):
                grid = frame_probes.build_timeline_descriptor_grid("tape_b.mkv", duration_s=60.0)
            for length_s in range(5, 31):
                with (
                    self.subTest(length_s=length_s),
                    mock.patch.object(frame_probes, "stream_gray_frames_ffmpeg", stream(shift_s=-90)),
                ):
                    # The segment starts at 100 s in tape A and at 10 s in tape B.
                    probes = frame_probes.sample_segment_probe_descriptors("tape_a.mkv", 100.0, 100.0 + length_s)
                    score, used = frame_probes.score_segment_against_descriptor_grid(probes, grid, 10.0)
                    self.assertEqual(used, 3)
                    self.assertAlmostEqual(score, 1.0, places=5)


if __name__ == "__main__":
    unittest.main()
