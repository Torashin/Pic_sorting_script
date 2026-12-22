"""Automatic worker counts leave a core free."""

import unittest
from unittest import mock

from dedupe.cpu import auto_worker_count


class AutoWorkerCountTests(unittest.TestCase):
    def count(self, threads, cap=None):
        with mock.patch("os.cpu_count", return_value=threads):
            return auto_worker_count(cap)

    def test_two_threads_stay_free_up_to_the_cap(self):
        self.assertEqual(self.count(8), 6)
        self.assertEqual(self.count(32, cap=16), 16)

    def test_small_or_unknown_machines_still_get_one_worker(self):
        self.assertEqual(self.count(2), 1)
        self.assertEqual(self.count(None), 1)


if __name__ == "__main__":
    unittest.main()
