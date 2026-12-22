"""The cache survives threads, damage, replaced files and renames."""

import json
import os
import threading
import time
import unittest
from unittest import mock

from dedupe.hash_store import VideoHashStore
from tests.store_helpers import MTIME, StoreTestCase


class ReplacedAndRenamedFileTests(StoreTestCase):
    def setUp(self):
        super().setUp()
        self.video = self.make_video()
        self.store = self.open_store()
        self.store.put_timestamp_scan(self.video, data={"duration_s": 5.0})

    def test_new_content_under_the_old_mtime_is_a_miss(self):
        self.make_video(size=200)
        self.assertEqual(self.store.inspect_timestamp_cache(self.video)["cache_miss_reason"], "size_changed")
        self.assertEqual(self.store.get_cached_trim_bounds(self.video), (None, None, None))

    def test_legacy_hashes_notice_a_new_size(self):
        samples = [("f0f0f0f0f0f0f0f0", 0.0)]
        with mock.patch("dedupe.store_visual.sample_hashes_with_times", return_value=samples) as sample:
            self.store.get(self.video)
            self.store.get(self.video)
            self.make_video(size=200)
            self.store.get(self.video)
        self.assertEqual(sample.call_count, 2)

    def test_rename_does_not_make_a_stale_record_fresh(self):
        os.utime(self.video, (MTIME + 60, MTIME + 60))
        renamed = str(self.root / "tape_b.mkv")
        os.rename(self.video, renamed)
        self.store.rename_path_key(self.video, renamed)
        self.assertEqual(self.store.inspect_timestamp_cache(renamed)["cache_miss_reason"], "mtime_changed")

    def test_overwriting_rename_replaces_the_leftover_entry(self):
        target = str(self.root / "tape_b.mkv")
        self.store.put_block(target, "audio", {"data": []})
        self.assertTrue(self.store.rename_path_key(self.video, target, overwrite_existing=True))
        self.assertEqual(list(self.store._data[target]), ["osd_dates"])
        self.assertNotIn(self.video, self.store._data)


class DamagedCacheTests(StoreTestCase):
    def test_unreadable_contents_are_backed_up(self):
        for n, contents in enumerate((b"null", b"[1]", b"\xff\xfe\x81\x8d"), 1):
            with self.subTest(contents):
                self.cache.write_bytes(contents)
                self.assertEqual(self.open_store()._data, {})
                self.assertEqual(len(list(self.root.glob("video_cache-corrupt*"))), n)

    def test_half_written_cache_keeps_the_complete_entries(self):
        self.cache.write_text(json.dumps({"a.mkv": {"mtime": 1}, "b.mkv": {"mtime": 2}}, indent=2)[:-12])
        self.assertEqual(self.open_store()._data, {"a.mkv": {"mtime": 1}})
        self.assertEqual(json.loads(self.cache.read_text()), {"a.mkv": {"mtime": 1}})

    def test_cache_is_left_alone_when_the_backup_fails(self):
        self.cache.write_bytes(b'{"a.mkv": ')
        with mock.patch("os.replace", side_effect=PermissionError), self.assertRaises(RuntimeError):
            self.open_store()
        self.assertEqual(self.cache.read_bytes(), b'{"a.mkv": ')


class ThreadTests(StoreTestCase):
    def test_a_write_during_a_save_waits_and_is_saved_next_time(self):
        store = self.open_store()
        store.put_block("a.mkv", "audio", {"data": []})
        writer = threading.Thread(target=store.put_block, args=("b.mkv", "audio", {"data": []}))
        real_dump = json.dump

        def dump_while_writing(*args, **kwargs):
            writer.start()
            writer.join(0.2)
            real_dump(*args, **kwargs)

        with mock.patch("json.dump", side_effect=dump_while_writing):
            store.save_if_dirty()
        writer.join()
        store.save_if_dirty()
        self.assertEqual(set(json.loads(self.cache.read_text())), {"a.mkv", "b.mkv"})

    def test_no_thread_gets_the_store_before_it_has_loaded(self):
        self.cache.write_text('{"a.mkv": {}}')
        real_load = json.load

        def slow_load(f):
            time.sleep(0.2)
            return real_load(f)

        seen = []
        VideoHashStore._inst = None
        with mock.patch("json.load", side_effect=slow_load):
            threads = [threading.Thread(target=lambda: seen.append(list(VideoHashStore(str(self.cache))._data)))
                       for _ in range(2)]
            for thread in threads:
                thread.start()
                time.sleep(0.05)
            for thread in threads:
                thread.join()
        self.assertEqual(seen, [["a.mkv"], ["a.mkv"]])


if __name__ == "__main__":
    unittest.main()
