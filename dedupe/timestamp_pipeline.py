"""The two-stage date scan: one sequential video reader feeding parallel OCR workers."""

from __future__ import annotations

import concurrent.futures
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path

from dedupe.frames import stream_bgr_frames_ffmpeg
from dedupe.hash_store import VideoHashStore
from dedupe.settings import (
    CACHE_AUTOSAVE_SECONDS,
    TIMESTAMP_BURST_DRAIN_EVERY_WINDOWS,
    TIMESTAMP_PROGRESS_FILE_TICK,
    TIMESTAMP_PROGRESS_HEARTBEAT_S,
)
from dedupe.text import format_duration_auto
from dedupe.timestamp_state import FileScanState, init_file_state
from dedupe.timestamps import (
    build_timestamp_burst_windows,
    timestamp_ocr_batch_worker,
    timestamp_scan_row_from_data,
)


@dataclass
class ScanSettings:
    step_s: float
    frame_w: int
    frame_h: int
    workers: int
    batch_frames: int
    max_inflight_batches: int


class ScanProgress:
    """Overall files-done count, shared by cached and rescanned files."""

    def __init__(self, total: int):
        self.total = total
        self.done = 0
        self.t0 = time.time()
        self.tick = max(1, total // 10)
        self.last_status_t = self.t0

    def file_done(self) -> None:
        self.done += 1
        now = time.time()
        if (self.done % self.tick == 0) or (self.done == self.total) or ((now - self.last_status_t) >= 10.0):
            elapsed = now - self.t0
            eta = max(0.0, (self.total - self.done) * (elapsed / self.done))
            pct = int(round(100 * self.done / self.total))
            print(
                f"[progress] timestamp scan {self.done}/{self.total} ({pct}%) - "
                f"{format_duration_auto(elapsed)} elapsed - ETA {format_duration_auto(eta)}",
                flush=True,
            )
            self.last_status_t = now


@dataclass
class StageStats:
    files_read: int = 0
    io_time_s: float = 0.0
    backpressure_wait_s: float = 0.0
    ocr_time_s: float = 0.0
    ocr_frames: int = 0


class TimestampPipeline:
    def __init__(self, vhs: VideoHashStore, settings: ScanSettings, progress: ScanProgress):
        self.vhs = vhs
        self.settings = settings
        self.progress = progress
        self.states: dict[str, FileScanState] = {}
        self.order: list[tuple[str, int]] = []
        self.stats = {"coarse": StageStats(), "burst": StageStats()}
        self.active_stage = "coarse"
        self.pending: dict[concurrent.futures.Future, tuple[str, str]] = {}
        self.pending_highwater = 0
        self.idle_wait_s = 0.0
        self.prep_total = 0
        self.coarse_files_total = 0
        self.burst_files_budget_total = 0
        self.burst_files_with_windows = 0
        self.estimated_frame_total = 0
        self.heartbeat_s = max(1.0, float(TIMESTAMP_PROGRESS_HEARTBEAT_S))
        self.file_tick = max(1, int(TIMESTAMP_PROGRESS_FILE_TICK))
        self.last_heartbeat_t = time.time()
        self.next_cache_save_t = progress.t0 + float(CACHE_AUTOSAVE_SECONDS)
        self.ocr_pool: concurrent.futures.ThreadPoolExecutor | None = None

    def run(self, tasks: list[tuple[str, int]]) -> list[dict]:
        """Scan every (path, folder id) task, cache the results and return one report row per file."""
        self.prep_total = len(tasks)
        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, self.settings.workers)) as ocr_pool, \
                concurrent.futures.ThreadPoolExecutor(max_workers=1) as prep_pool:
            self.ocr_pool = ocr_pool
            try:
                self._run_coarse(prep_pool, tasks)
                self._plan_burst_windows()
                self._run_burst()
            except KeyboardInterrupt:
                print("[scan_timestamps] Interrupt received - saving completed timestamp progress.", flush=True)
                self._drain(timeout_s=0.0)
                for path, _fid in self.order:
                    for stage in ("coarse", "burst"):
                        self._commit_if_complete(path, stage)
        return self._finalize()

    def _run_coarse(self, prep_pool, tasks: list[tuple[str, int]]) -> None:
        """Read the coarse frames while the next file's state is prepared in the background."""
        prep_t0 = last_prep_status_t = time.time()
        prep_tick = max(1, self.prep_total // 10)
        task_iter = iter(enumerate(tasks, 1))

        def submit_next_prep():
            task = next(task_iter, None)
            if task is None:
                return None
            idx, (path, fid) = task
            if idx == 1 or idx == self.prep_total or (idx % self.file_tick) == 0:
                print(f"[pipeline] state prep file {idx}/{self.prep_total}: {Path(path).name}", flush=True)
            cached_trim, cached_duration_s, _source = self.vhs.get_cached_trim_bounds(path)
            future = prep_pool.submit(
                init_file_state,
                path,
                step_s=self.settings.step_s,
                cached_trim=cached_trim,
                cached_duration_s=cached_duration_s,
            )
            return idx, path, fid, future

        print("[stage] timestamp pipeline: streaming state prep + coarse read -> OCR queue", flush=True)
        prepared = submit_next_prep()
        while prepared is not None:
            idx, path, fid, future = prepared
            if not future.done():
                if self.pending:
                    self._drain()
                else:
                    wait_t0 = time.time()
                    try:
                        future.result(timeout=self.heartbeat_s)
                    except concurrent.futures.TimeoutError:
                        self.idle_wait_s += max(0.0, time.time() - wait_t0)
                        self._heartbeat()
                        self._autosave()
                        continue

            st = future.result()
            self._record_prepared(path, fid, st)
            now = time.time()
            if (idx % prep_tick == 0) or (idx == self.prep_total) or ((now - last_prep_status_t) >= self.heartbeat_s):
                elapsed = now - prep_t0
                eta = max(0.0, (self.prep_total - idx) * (elapsed / idx))
                print(
                    f"[progress] timestamp state prep {idx}/{self.prep_total} "
                    f"({int(round(100 * idx / self.prep_total))}%) - "
                    f"{format_duration_auto(elapsed)} elapsed - ETA {format_duration_auto(eta)}",
                    flush=True,
                )
                last_prep_status_t = now
            prepared = submit_next_prep()
            if not st.ready_for_io:
                continue

            stats = self.stats["coarse"]
            stats.files_read += 1
            read_n = stats.files_read
            if read_n == 1 or (read_n % self.file_tick) == 0 or len(self.order) == self.prep_total:
                print(
                    f"[pipeline] coarse read file {read_n}/{max(self.coarse_files_total, read_n)}: {Path(path).name}",
                    flush=True,
                )
            self._queue_frames(
                path,
                "coarse",
                start_s=st.scan_start_s,
                duration_s=st.scan_span_s,
                fps=st.coarse_fps,
                limit_new_frames=st.coarse_target_frames,
            )
            st.stages["coarse"].submit_finished = True
            self._commit_if_complete(path, "coarse")
            self._drain()
        self._drain(wait_all=True)

    def _record_prepared(self, path: str, fid: int, st: FileScanState) -> None:
        self.states[path] = st
        self.order.append((path, fid))
        if st.ready_for_io:
            self.coarse_files_total += 1
            self.estimated_frame_total += st.estimated_total_frames
            if st.data.get("burst_enabled", False):
                self.burst_files_budget_total += 1

    def _plan_burst_windows(self) -> None:
        """Dense windows around the coarse frames that showed text."""
        for path, _fid in self.order:
            st = self.states[path]
            if not st.ready_for_io or not st.data.get("burst_enabled", False):
                continue
            hits = sorted(set(round(float(t), 1) for t in st.coarse_text_hit_times))
            if not hits:
                continue
            st.burst_windows = build_timestamp_burst_windows(
                hits,
                scan_start_s=st.scan_start_s,
                scan_end_s=st.scan_end_s,
                coarse_step_s=float(st.data.get("scan_step_s", self.settings.step_s) or self.settings.step_s),
            )
            if st.burst_windows:
                self.burst_files_with_windows += 1

    def _run_burst(self) -> None:
        self.active_stage = "burst"
        print("[stage] timestamp pipeline: burst read -> OCR queue", flush=True)
        drain_every = max(1, int(TIMESTAMP_BURST_DRAIN_EVERY_WINDOWS))
        for path, _fid in self.order:
            st = self.states[path]
            if not st.ready_for_io or not st.burst_windows:
                continue
            stats = self.stats["burst"]
            stats.files_read += 1
            total = self._burst_file_total()
            if stats.files_read == 1 or stats.files_read == total or (stats.files_read % self.file_tick) == 0:
                print(f"[pipeline] burst read file {stats.files_read}/{total}: {Path(path).name}", flush=True)
            for n, (lo, hi) in enumerate(st.burst_windows, 1):
                added = self._queue_frames(
                    path,
                    "burst",
                    start_s=float(lo),
                    duration_s=max(0.0, float(hi) - float(lo)),
                    fps=st.burst_fps,
                    limit_new_frames=None,
                )
                if added > 0:
                    st.burst_windows_used += 1
                if n % drain_every == 0:
                    self._drain()
            st.stages["burst"].submit_finished = True
            self._commit_if_complete(path, "burst")
            self._drain()
        self._drain(wait_all=True)

    def _burst_file_total(self) -> int:
        return self.burst_files_with_windows or self.burst_files_budget_total

    def _queue_frames(
        self,
        path: str,
        stage: str,
        *,
        start_s: float,
        duration_s: float,
        fps: float,
        limit_new_frames: int | None,
    ) -> int:
        """Read frames not yet queued for this file into OCR batches; return how many."""
        if duration_s <= 0.0:
            return 0
        st = self.states[path]
        queued_before = len(st.queued_keys)
        batch: list = []
        io_t0 = time.time()
        waited = 0.0
        frames = stream_bgr_frames_ffmpeg(
            path,
            start_s,
            duration_s,
            fps=fps,
            w=self.settings.frame_w,
            h=self.settings.frame_h,
        )
        while True:
            try:
                item = next(frames, None)
            except (RuntimeError, subprocess.TimeoutExpired) as e:
                self._mark_failed(path, f"video read failed: {e}")
                break
            if item is None:
                break
            t_s, frame_bgr = item
            key = int(round(float(t_s) * 10.0))
            if key in st.queued_keys:
                continue
            st.queued_keys.add(key)
            batch.append((float(t_s), frame_bgr))
            if len(batch) >= self.settings.batch_frames:
                self._submit(path, stage, batch)
                batch = []
            while len(self.pending) >= self.settings.max_inflight_batches:
                wait_t0 = time.time()
                self._drain()
                waited += max(0.0, time.time() - wait_t0)
            if limit_new_frames is not None and len(st.queued_keys) - queued_before >= limit_new_frames:
                break
        frames.close()
        if batch:
            self._submit(path, stage, batch)
        stats = self.stats[stage]
        stats.backpressure_wait_s += waited
        stats.io_time_s += max(0.0, time.time() - io_t0 - waited)
        return len(st.queued_keys) - queued_before

    def _submit(self, path: str, stage: str, frames: list) -> None:
        fut = self.ocr_pool.submit(timestamp_ocr_batch_worker, frames)
        self.pending[fut] = (path, stage)
        self.states[path].stages[stage].submitted += 1
        self.pending_highwater = max(self.pending_highwater, len(self.pending))

    def _drain(self, *, wait_all: bool = False, timeout_s: float = 10.0) -> None:
        """Merge finished OCR batches, waiting for the first one (or all of them)."""
        if not self.pending:
            return

        if wait_all:
            completed = list(self.pending)
        else:
            wait_t0 = time.time()
            completed, _ = concurrent.futures.wait(
                list(self.pending),
                timeout=float(timeout_s),
                return_when=concurrent.futures.FIRST_COMPLETED,
            )
            if not completed:
                self.idle_wait_s += max(0.0, time.time() - wait_t0)

        for fut in completed:
            path, stage = self.pending.pop(fut)
            try:
                rows, elapsed_s = fut.result()
            except Exception as e:
                self._mark_failed(path, f"OCR batch failed: {e}")
                rows, elapsed_s = [], 0.0
            st = self.states[path]
            st.merge(stage, rows)
            st.stages[stage].done += 1
            self.stats[stage].ocr_time_s += elapsed_s
            self.stats[stage].ocr_frames += len(rows)
            self._commit_if_complete(path, stage)

        self._heartbeat()
        self._autosave()

    def _mark_failed(self, path: str, reason: str) -> None:
        st = self.states[path]
        if not st.failed:
            st.failed = True
            print(f"[warn] timestamp scan not cached ({Path(path).name}): {reason}", flush=True)

    def _commit_if_complete(self, path: str, stage: str) -> None:
        st = self.states[path]
        progress = st.stages[stage]
        if not st.ready_for_io or not st.cacheable or progress.committed or not progress.complete:
            return
        progress.committed = True
        self._put(path, st.build_data())
        self._save()

    def _put(self, path: str, data: dict) -> None:
        self.vhs.put_timestamp_scan(
            path,
            data=data,
            step_s=self.settings.step_s,
            frame_w=self.settings.frame_w,
            frame_h=self.settings.frame_h,
        )

    def _save(self) -> None:
        self.vhs.save_if_dirty()
        self.next_cache_save_t = time.time() + float(CACHE_AUTOSAVE_SECONDS)

    def _autosave(self) -> None:
        if time.time() >= self.next_cache_save_t:
            self._save()

    def _heartbeat(self) -> None:
        now = time.time()
        if (now - self.last_heartbeat_t) < self.heartbeat_s:
            return
        self.last_heartbeat_t = now
        coarse, burst = self.stats["coarse"], self.stats["burst"]
        frames = sum(len(st.processed_keys) for st in self.states.values())
        expected = f"/{self.estimated_frame_total}" if self.estimated_frame_total > 0 else ""
        prep_done = len(self.order)
        burst_total = self._burst_file_total()
        burst_pct = (100.0 * burst.files_read / burst_total) if burst_total > 0 else 100.0
        print(
            f"[pipeline] stage={self.active_stage} "
            f"| prep={prep_done}/{self.prep_total} ({100.0 * prep_done / self.prep_total:.1f}%) "
            f"| frames={frames}{expected} "
            f"| coarse={coarse.files_read}/{max(self.coarse_files_total, coarse.files_read)} "
            f"| burst={burst.files_read}/{burst_total} ({burst_pct:.1f}%) "
            f"| pending={len(self.pending)} "
            f"| io={format_duration_auto(coarse.io_time_s + burst.io_time_s)} "
            f"| ocr={format_duration_auto(coarse.ocr_time_s + burst.ocr_time_s)}",
            flush=True,
        )

    def _finalize(self) -> list[dict]:
        rows = []
        for path, fid in self.order:
            st = self.states[path]
            data = st.build_data()
            if st.cacheable:
                self._put(path, data)
            rows.append(timestamp_scan_row_from_data(path, fid, data))
            self.progress.file_done()
            self._autosave()
        return rows

    def print_profile(self) -> None:
        coarse, burst = self.stats["coarse"], self.stats["burst"]
        ocr_s = coarse.ocr_time_s + burst.ocr_time_s
        frames = coarse.ocr_frames + burst.ocr_frames
        print(
            "[timestamps] profile: "
            f"io={format_duration_auto(coarse.io_time_s + burst.io_time_s)} "
            f"(coarse={format_duration_auto(coarse.io_time_s)}, burst={format_duration_auto(burst.io_time_s)}) | "
            f"ocr_batch_wall={format_duration_auto(ocr_s)} "
            f"(frames={frames}, avg={(1000.0 * ocr_s / frames) if frames else 0.0:.1f}ms/frame) | "
            f"backpressure_wait={format_duration_auto(coarse.backpressure_wait_s + burst.backpressure_wait_s)} | "
            f"idle_wait={format_duration_auto(self.idle_wait_s)} | "
            f"pending_highwater={self.pending_highwater}",
            flush=True,
        )
