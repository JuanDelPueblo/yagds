"""
Unit and integration tests for filesystem watching, ignore matching, name sanitization,
coalescing, and deletion/move tracking.
"""

from __future__ import annotations

import asyncio
import os
import shutil
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import List
from unittest.mock import patch

from yagds.core.db import AccountSyncDB
from yagds.sync.fswatcher import (
    hash_regular_file,
    DeletionTracker,
    FSEvent,
    LocalFSWatcher,
    MoveTracker,
    TopFolderContentDeletionNotice,
    scan_tree,
)
from yagds.core.ignore import (
    IgnoreMatcher,
    index_rule_ignored_trees,
    MAX_NAME_BYTES,
    resolve_collision_name,
    sanitize_fs_name,
    truncate_utf8_name,
)
from yagds.core.models import (
    CloudItem,
    FSFlag,
    FSItem,
    FSItemType,
    LocalAdd,
    LocalDelete,
    LocalModify,
    LocalMove,
    SpecialRootID,
    SyncFlag,
)


async def _steps_until(pred, limit: int = 100000, what: str = "the condition") -> None:
    """Run the event loop one step at a time until pred() holds, so the test
    acts between two given steps (no clock involved)."""
    for _ in range(limit):
        if pred():
            return
        await asyncio.sleep(0)
    raise AssertionError(f"{what} did not happen within {limit} steps of the loop")


async def _until(pred, backstop: float = 60.0, what: str = "the condition") -> None:
    """Poll pred() on the loop until it holds; fail after `backstop` seconds
    (long: a loaded machine is slow, and only a result that never comes fails)."""
    deadline = time.monotonic() + backstop
    while not pred():
        if time.monotonic() > deadline:
            raise AssertionError(f"{what} did not happen within {backstop:g}s")
        await asyncio.sleep(0.01)


class TestIgnoreMatcherAndNaming(unittest.TestCase):
    """Test gitignore wildcards, negation, naming rules, collision resolution, and truncation."""

    def setUp(self) -> None:
        self.temp_dir = tempfile.mkdtemp()
        self.db_path = Path(self.temp_dir) / "test_ignore.db"
        self.db = AccountSyncDB("acc_ignore_test", self.db_path)

    def tearDown(self) -> None:
        self.db.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_gitignore_wildcards_and_negation(self) -> None:
        rules = "\n".join([
            "*.log",
            "!important.log",
            "build/**",
            "dist/",
            "docs/*.md",
        ])
        matcher = IgnoreMatcher(rules_text=rules, db=self.db)

        # Standard wildcard
        self.assertTrue(matcher.is_ignored("app.log"))
        self.assertTrue(matcher.is_ignored("var/log/app.log"))

        # Negation rule
        self.assertFalse(matcher.is_ignored("important.log"))

        # Directory-only rule: dist/ should ignore directory but not a file named dist
        self.assertTrue(matcher.is_ignored("dist", is_dir=True))
        self.assertFalse(matcher.is_ignored("dist", is_dir=False))

        # Recursive wildcard build/**
        self.assertTrue(matcher.is_ignored("build/bundle.js"))
        self.assertTrue(matcher.is_ignored("build/static/css/main.css"))

        # Nested path rule
        self.assertTrue(matcher.is_ignored("docs/readme.md"))

    def test_default_excluded_patterns(self) -> None:
        matcher = IgnoreMatcher(rules_text="", db=self.db)

        # Default system and temp download patterns
        self.assertTrue(matcher.is_ignored(".~abc12345-abcdef.yagdsdl"))
        self.assertTrue(matcher.is_ignored(".~abc12345-link.yagdsdl"))
        # A user's own file that only ends in .yagdsdl is not a partial download.
        self.assertFalse(matcher.is_ignored("report.yagdsdl"))
        self.assertFalse(matcher.is_ignored(".~nodash.yagdsdl"))
        self.assertTrue(matcher.is_ignored("file.swp"))
        self.assertTrue(matcher.is_ignored("thumbs.db"))
        self.assertTrue(matcher.is_ignored(".ds_store"))
        self.assertTrue(matcher.is_ignored("tempfile.tmp"))
        self.assertFalse(matcher.is_ignored("regular_file.txt"))

    def test_symlink_rejection(self) -> None:
        matcher = IgnoreMatcher(rules_text="", db=self.db, show_symlink_prompts=True)

        target_file = Path(self.temp_dir) / "target.txt"
        target_file.write_text("content")
        link_file = Path(self.temp_dir) / "link_to_target.txt"
        os.symlink(target_file, link_file)

        # Symlinks should be ignored and trigger an error notice
        is_ign = matcher.is_ignored(link_file, full_path=link_file)
        self.assertTrue(is_ign)

        notices = self.db.list_notices()
        self.assertEqual(len(notices), 1)
        self.assertEqual(notices[0].error_type, "SYMLINK_NOT_SUPPORTED")

    def test_sanitize_fs_name(self) -> None:
        # Native Linux (ext4)
        self.assertEqual(sanitize_fs_name("hello/world.txt", fs_type="ext4"), "hello_world.txt")
        self.assertEqual(sanitize_fs_name("trailing space ", fs_type="ext4"), "trailing space")
        self.assertEqual(sanitize_fs_name(".", fs_type="ext4"), "_.")
        self.assertEqual(sanitize_fs_name("..", fs_type="ext4"), "_..")

        # Windows-compatible mount (ntfs/vfat)
        self.assertEqual(
            sanitize_fs_name('file:with*invalid?chars<in>it|"pipe".txt', fs_type="ntfs"),
            "file_with_invalid_chars_in_it__pipe_.txt",
        )

    def test_truncate_utf8_name(self) -> None:
        # Short name within limit
        short_name = "normal_document.docx"
        self.assertEqual(truncate_utf8_name(short_name), short_name)

        # Exceeding 241 UTF-8 bytes
        long_stem = "a" * 250
        long_name = f"{long_stem}.pdf"
        truncated = truncate_utf8_name(long_name, max_bytes=MAX_NAME_BYTES)

        self.assertLessEqual(len(truncated.encode("utf-8")), MAX_NAME_BYTES)
        self.assertTrue(truncated.endswith(".pdf"))
        self.assertIn("...", truncated)

        # Multibyte UTF-8 characters (e.g. 3-byte characters)
        multibyte_name = "日本語テスト" * 30 + ".txt"
        truncated_mb = truncate_utf8_name(multibyte_name, max_bytes=MAX_NAME_BYTES)
        self.assertLessEqual(len(truncated_mb.encode("utf-8")), MAX_NAME_BYTES)
        self.assertTrue(truncated_mb.endswith(".txt"))

        # Exact form: name[:119] + '...' + name[-119:], extension not split off.
        ascii_name = "x" * 100 + "y" * 200 + ".pdf"
        self.assertEqual(truncate_utf8_name(ascii_name), ascii_name[:119] + "..." + ascii_name[-119:])
        # n decreases (slices from the original name) until the bytes fit.
        mb = "é" * 140 + ".md"
        out = truncate_utf8_name(mb)
        n = next(k for k in range(119, 0, -1) if len((mb[:k] + "..." + mb[-k:]).encode()) <= 241)
        self.assertEqual(out, mb[:n] + "..." + mb[-n:])
        # A name of exactly 241 bytes is kept.
        self.assertEqual(truncate_utf8_name("z" * 241), "z" * 241)

    def test_resolve_collision_name(self) -> None:
        folder = Path(self.temp_dir) / "collision_dir"
        folder.mkdir()

        (folder / "document.txt").write_text("v1")
        # 1st collision: the counter starts at 2
        res1 = resolve_collision_name(folder, "document.txt")
        self.assertEqual(res1, "document (2).txt")

        (folder / "document (2).txt").write_text("v2")
        res2 = resolve_collision_name(folder, "document.txt")
        self.assertEqual(res2, "document (3).txt")

        # An entry never collides with itself
        st = (folder / "document.txt").stat()
        self.assertEqual(resolve_collision_name(folder, "document.txt", own_ino=(st.st_dev, st.st_ino)),
                         "document.txt")

        # Pre-supplied existing names set
        existing = {"report.pdf", "report (2).pdf", "report (3).pdf"}
        res_set = resolve_collision_name(folder, "report.pdf", existing_names=existing)
        self.assertEqual(res_set, "report (4).pdf")


class TestDeletionAndMoveTrackers(unittest.TestCase):
    """Test DeletionTracker buffering/reclaiming and MoveTracker registration."""

    def _deleted(self, tracker: DeletionTracker, node_id: int = 7, ino: str = "64768/555",
                 moved_out: bool = False, fs_type: str = FSItemType.REG.value) -> None:
        tracker.track(node_id=node_id, name="a1.txt", fs_type=fs_type, size=10, mtime=1700000000.0, ino=ino,
                      moved_out=moved_out)

    def test_inode_match_requires_size_and_mtime(self) -> None:
        tracker = DeletionTracker(remove_delay=10.0)
        self._deleted(tracker)
        for size, mtime in ((99, 1700000000.0), (10, 1700000002.0)):
            self.assertIsNone(tracker.reclaim(ino="64768/555", fs_type=FSItemType.REG.value,
                                              size=size, mtime=mtime))
        self.assertEqual(tracker.reclaim(ino="64768/555", fs_type=FSItemType.REG.value,
                                         size=10, mtime=1700000000.0), 7)

    def test_inode_of_a_file_renamed_away_is_still_the_file(self) -> None:
        """An unpaired MOVED_FROM leaves the inode alive: the number, type,
        size and mtime of the file coming back are enough, with no read."""
        tracker = DeletionTracker(remove_delay=10.0)
        self._deleted(tracker, moved_out=True)
        self.assertIsNone(tracker.reclaim(ino="64768/555", fs_type=FSItemType.REG.value, size=11,
                                          mtime=1700000000.0), "another size")
        self.assertEqual(tracker.reclaim(ino="64768/555", fs_type=FSItemType.REG.value, size=10,
                                         mtime=1700000000.0), 7)

    def test_a_rename_to_a_left_out_name_keeps_its_inode_alive(self) -> None:
        tracker = DeletionTracker(remove_delay=10.0)
        tracker.track(node_id=7, name="a1.txt", fs_type=FSItemType.REG.value, size=10, mtime=1700000000.0,
                      ino="64768/555", ino_alive=True)
        self.assertEqual(tracker.record_for_ino("64768/555").node_id, 7)
        self.assertFalse(tracker.was_deleted_under("64768/555"))
        self.assertEqual(tracker.reclaim(ino="64768/555", fs_type=FSItemType.REG.value, size=10,
                                         mtime=1700000000.0), 7)

    def test_only_a_renamed_away_item_is_evidence_for_its_inode(self) -> None:
        """record_for_ino is what the move matching of an add (scan_identity)
        asks: a deleted item's inode number is free, so it gives none."""
        tracker = DeletionTracker(remove_delay=10.0)
        self._deleted(tracker, node_id=1, ino="64768/1")
        self._deleted(tracker, node_id=2, ino="64768/2", moved_out=True)
        self.assertIsNone(tracker.record_for_ino("64768/1"))
        self.assertEqual(tracker.record_for_ino("64768/2").node_id, 2)
        self.assertTrue(tracker.has_record_for_ino("64768/1"))
        self.assertTrue(tracker.was_deleted_under("64768/1"))
        self.assertEqual(tracker.node_for_ino("64768/1"), 1)
        self.assertFalse(tracker.was_deleted_under("64768/2"))
        self.assertFalse(tracker.was_deleted_under("64768/3"))

    def test_a_record_of_a_row_synced_again_is_ignored(self) -> None:
        """The validator is what makes a record stale: the row of its item
        records another inode now (a replacement was saved and uploaded)."""
        tracker = DeletionTracker(remove_delay=10.0)
        self._deleted(tracker)
        row = {"ino": "64768/555"}
        tracker.validator = lambda rec: row["ino"] == rec.ino
        self.assertTrue(tracker.was_deleted_under("64768/555"))
        row["ino"] = "64768/777"
        self.assertFalse(tracker.was_deleted_under("64768/555"))
        self.assertFalse(tracker.has_record_for_ino("64768/555"))
        self.assertIsNone(tracker.reclaim(ino="64768/555", fs_type=FSItemType.REG.value, size=10,
                                          mtime=1700000000.0))

    def test_nothing_holds_a_delete_record_past_its_window(self) -> None:
        """The watcher compares content in the inotify handler, in one step:
        no read is outstanding while a record waits, so nothing can hold a
        record or release it later. After an event-queue overflow clears the
        records, a new delete of the same item runs on its own timer, once."""
        self.assertFalse(hasattr(DeletionTracker, "hold") or hasattr(DeletionTracker, "release"),
                         "a record is never held for a read")

        async def go() -> list:
            fired: list = []
            loop = asyncio.get_running_loop()
            tracker = DeletionTracker(remove_delay=0.05)
            tracker.track(node_id=7, name="a", fs_type=FSItemType.REG.value, size=1, mtime=1.0, ino="1/2",
                          callback=fired.append)
            first = tracker._by_node_id[7].timer_handle
            tracker.clear()  # an event-queue overflow
            self.assertTrue(first.cancelled(), "the cleared record's timer is cancelled")
            t0 = loop.time()
            tracker.track(node_id=7, name="a", fs_type=FSItemType.REG.value, size=1, mtime=1.0, ino="1/2",
                          callback=fired.append)
            # The new record waits for its own window: its timer runs out a full window after it was
            # tracked (read from the timer, against a time taken before the track, so a pause of the
            # process in between cannot fail it).
            self.assertGreaterEqual(tracker._by_node_id[7].timer_handle.when(), t0 + 0.05)
            await asyncio.sleep(0)
            self.assertEqual(fired, [], "the new record waits for its own window")
            await _until(lambda: fired, what="the expiry of the new record")
            # Its record is gone with it: nothing is left that could fire again.
            self.assertEqual(tracker._by_node_id, {})
            return fired

        self.assertEqual(asyncio.run(go()), [7])

    def test_one_read_of_the_event_queue_takes_a_bounded_part_of_it(self) -> None:
        """Each read of the inotify queue takes at most READ_SIZE bytes of
        events, so one step of the event loop handles about 500 of them
        (an rm -r of 5,000 files queues more than 5,000); the rest stay
        queued, in order, for the next reads. (Before: 64 KiB, about 2,000
        events, held the loop for 0.4 s each.)"""
        from yagds.sync.fswatcher import IN_CREATE, INotifyBinding

        d = Path(tempfile.mkdtemp())
        binding = INotifyBinding()
        try:
            binding.add_watch(d, IN_CREATE)
            n = 3000  # 32 bytes each (a 16-byte header, the name padded to 16): several READ_SIZE worth
            for i in range(n):
                (d / f"f{i:05d}").touch()
            first = binding.read_events()
            self.assertGreater(len(first), 0)
            self.assertLessEqual(len(first), 512)  # 16 KiB: the measured hold of a read is about 0.1 s
            names = [e.name for e in first]
            while True:
                more = binding.read_events()
                if not more:
                    break
                names += [e.name for e in more]
            self.assertEqual(names, [f"f{i:05d}" for i in range(n)])
        finally:
            os.close(binding.fd)
            shutil.rmtree(d, ignore_errors=True)

    def test_records_that_run_out_together_are_handed_out_a_slice_per_loop_step(self) -> None:
        """An rm -r of 1,000 files: their records share one delay, so their
        timers run out in one step of the loop. Their expiries are handed out
        EXPIRY_SLICE at a time, with the loop running other callbacks between
        two slices (IPC is answered meanwhile), in the order the timers ran.
        (Before: all 1,000 ran in that one step; with 5,000 files the loop
        was held for 5 s.) A record tracked again before its turn waits for
        its own timer and fires once."""
        from yagds.sync.fswatcher import EXPIRY_SLICE

        n = 1000

        async def go() -> tuple:
            loop = asyncio.get_running_loop()
            fired: list = []
            steps = [0]

            def probe() -> None:  # one call per step of the loop while the expiries are being handed out
                steps[0] += 1
                if len(fired) < n:
                    loop.call_soon(probe)

            tracker = DeletionTracker(remove_delay=0.0)
            for i in range(n):
                tracker.track(node_id=i, name=f"f{i}", ino=f"1/{i}", callback=lambda nid: fired.append((nid, steps[0])))
            loop.call_soon(probe)
            await _steps_until(lambda: len(fired) >= EXPIRY_SLICE, what="the first slice")
            self.assertIn(n - 1, [nid for nid, _ in tracker._expired])
            retracked = []
            tracker.track(node_id=n - 1, name=f"f{n - 1}", ino=f"1/{n - 1}",
                          callback=lambda nid: retracked.append(nid) or fired.append((nid, steps[0])))
            await _until(lambda: len(fired) >= n and not tracker._by_node_id, what="every expiry")
            self.assertEqual(retracked, [n - 1])
            return fired

        fired = asyncio.run(go())
        per_step: dict = {}
        for _, step in fired:
            per_step[step] = per_step.get(step, 0) + 1
        self.assertLessEqual(max(per_step.values()), EXPIRY_SLICE, "too many expiries in one step of the loop")
        self.assertGreaterEqual(len(per_step), n // EXPIRY_SLICE)
        self.assertEqual([nid for nid, _ in fired], list(range(n)))

    def test_a_copy_that_settles_while_the_delete_waits_for_its_slice_is_the_item_moved(self) -> None:
        """A copy-then-delete move inside an rm -r: the item's timer has run
        out, but its expiry waits in the queue behind the burst's. A copy of
        it that settles meanwhile is still that item (reclaimed: a move),
        and its delete never runs (before: the record counted as expired by
        the clock, the copy was taken for a new file, and the item's delete
        went out when its slice came: a trash and a new Drive id)."""
        from yagds.sync.fswatcher import EXPIRY_SLICE

        burst = 3 * EXPIRY_SLICE

        async def go() -> tuple:
            fired: list = []
            tracker = DeletionTracker(remove_delay=0.0)
            for i in range(burst):
                tracker.track(node_id=i, name=f"f{i}", ino=f"1/{i}", callback=fired.append)
            tracker.track(node_id=999, name="a.txt", fs_type=FSItemType.REG.value, size=5, mtime=1700000000.0,
                          ino="1/999", callback=fired.append)
            await _steps_until(lambda: len(fired) >= EXPIRY_SLICE, what="the first slice")
            self.assertNotIn(999, fired)
            self.assertIn(999, [nid for nid, _ in tracker._expired], "the item's expiry waits in the queue")
            got = tracker.reclaim(ino="1/12345", name="a.txt", fs_type=FSItemType.REG.value, size=5,
                                  mtime=1700000000.0)
            await _until(lambda: len(fired) >= burst and not tracker._expired, what="every expiry")
            return got, fired

        got, fired = asyncio.run(go())
        self.assertEqual(got, 999, "the copy was not taken for the item")
        self.assertNotIn(999, fired, "the item's delete went out")
        self.assertEqual(sorted(fired), list(range(burst)))

    def test_clear_during_a_drain_leaves_nothing_scheduled(self) -> None:
        """An event-queue overflow (clear) while expiries are being handed
        out: the queue, its scheduled drain and its flag go, and a record
        tracked afterwards starts a drain of its own and fires once."""
        from yagds.sync.fswatcher import EXPIRY_SLICE

        async def go() -> list:
            fired: list = []
            tracker = DeletionTracker(remove_delay=0.0)
            for i in range(3 * EXPIRY_SLICE):
                tracker.track(node_id=i, name=f"f{i}", ino=f"1/{i}", callback=fired.append)
            await _steps_until(lambda: len(fired) >= EXPIRY_SLICE, what="the first slice")
            handle = getattr(tracker, "_drain_handle", None)
            tracker.clear()
            self.assertFalse(tracker._draining, "a drain is still marked as running")
            self.assertTrue(handle.cancelled(), "the scheduled drain was not cancelled")
            self.assertIsNone(tracker._drain_handle)
            n = len(fired)
            tracker.track(node_id=5000, name="late", ino="1/5000", callback=fired.append)
            await _until(lambda: 5000 in fired, what="the record tracked after the clear")
            self.assertEqual(fired[n:], [5000])
            return fired

        asyncio.run(go())

    def _expiring(self, claim, fs_type: str = FSItemType.REG.value) -> tuple:
        """Track item 7 (its own window, 60 s, is not waited for) and run its
        expiry as its timer would, with `claim` as the watcher's
        claim_on_expiry (called with the tracker and the record). Returns
        (callbacks fired, tracker)."""
        async def go() -> tuple:
            fired: list = []
            tracker = DeletionTracker(remove_delay=60.0)
            tracker.claim_on_expiry = lambda rec: claim(tracker, rec)
            tracker.track(node_id=7, name="a1.txt", fs_type=fs_type, size=10, mtime=1700000000.0, ino="64768/555",
                          callback=fired.append)
            tracker._on_expired(7)
            tracker.clear()
            return fired, tracker
        return asyncio.run(go())

    def test_a_window_that_ends_with_no_copy_claimed_is_a_delete_once(self) -> None:
        fired, _tracker = self._expiring(lambda tracker, rec: None)
        self.assertEqual(fired, [7])

        def broken(tracker, rec):
            raise RuntimeError("boom")

        with self.assertLogs("yagds.sync.fswatcher", level="ERROR"):
            fired, _tracker = self._expiring(broken)
        self.assertEqual(fired, [7], "an error never swallows the delete")

        asked: list = []
        fired, _tracker = self._expiring(lambda tracker, rec: asked.append(rec), fs_type=FSItemType.DIR.value)
        self.assertEqual((asked, fired), ([], [7]), "a folder is never claimed")

    def test_a_file_that_grows_while_read_is_not_read_past_its_size(self) -> None:
        """The watcher reads a file of at most WATCHER_READ_LIMIT on the event
        loop: 2 MiB appended once the first 1 MiB is read are not read; one
        byte past the size the file was opened with says it changed."""
        from unittest import mock

        from yagds.sync.fswatcher import WATCHER_READ_LIMIT
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "growing"
            path.write_bytes(b"x" * WATCHER_READ_LIMIT)
            st = os.lstat(path)
            real_read = os.read
            read = [0]
            with path.open("ab", buffering=0) as writer:
                def growing_read(fd: int, n: int) -> bytes:
                    block = real_read(fd, n)
                    read[0] += len(block)
                    if read[0] == WATCHER_READ_LIMIT and block:
                        writer.write(b"y" * (2 * WATCHER_READ_LIMIT))
                    return block

                with mock.patch("os.read", growing_read):
                    result = hash_regular_file(path, st)
            self.assertEqual(result, ("changed", None))
            self.assertLessEqual(read[0], WATCHER_READ_LIMIT + 1)

    def test_only_a_regular_file_is_ever_read(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            reg = d / "reg"
            reg.write_bytes(b"abc")
            st = os.lstat(reg)
            self.assertEqual(hash_regular_file(reg, st), ("ok", "900150983cd24fb0d6963f7d28e17f72"))
            fifo = d / "fifo"
            os.mkfifo(fifo)
            self.assertEqual(hash_regular_file(fifo, os.lstat(fifo)), ("changed", None), "never opened")
            # a pipe put where the regular file was: the lstat of the file no longer describes it
            os.unlink(reg)
            os.mkfifo(reg)
            self.assertEqual(hash_regular_file(reg, st)[0], "changed")
            link = d / "link"
            os.symlink(reg, link)
            self.assertEqual(hash_regular_file(link, os.lstat(link)), ("changed", None), "a symlink is not followed")
            self.assertEqual(hash_regular_file(d / "none", st)[0], "gone")
            # another file with the same name since the lstat
            other = d / "other"
            other.write_bytes(b"abcd")
            self.assertEqual(hash_regular_file(other, st)[0], "changed")
            if os.geteuid() != 0:
                locked = d / "locked"
                locked.write_bytes(b"abc")
                lst = os.lstat(locked)
                locked.chmod(0)
                self.assertEqual(hash_regular_file(locked, lst), ("unknown", None))
                locked.chmod(0o600)

    def test_deletion_tracker_unexpired_vs_expired(self) -> None:
        tracker = DeletionTracker(remove_delay=0.05)
        tracker.track(node_id=99, name="expiring.txt", ino="111222")

        # Past the delay window: the time passing is what is tested (no loop runs here, so no timer fires).
        time.sleep(0.1)

        # Should not be reclaimable once expired
        self.assertIsNone(tracker.reclaim(ino="111222"))

    def test_move_tracker(self) -> None:
        tracker = MoveTracker()
        self.assertFalse(tracker.is_moving(10))

        tracker.track(node_id=10, new_parent_id=5, new_name="relocated.txt")
        self.assertTrue(tracker.is_moving(10))
        self.assertEqual(tracker.get_moved_location(10), (5, "relocated.txt"))

        tracker.untrack(10)
        self.assertFalse(tracker.is_moving(10))
        self.assertIsNone(tracker.get_moved_location(10))


class TestLocalFSWatcherAndScan(unittest.IsolatedAsyncioTestCase):
    """Test real Linux INotifyBinding, LocalFSWatcher, scan_tree, and Empty-Root guard."""

    async def test_ignored_index_matches_relative_to_mapped_folder(self) -> None:
        matcher = IgnoreMatcher("projects/scratch/")
        matcher.bases = lambda: [self.watch_root]
        watcher = LocalFSWatcher(ignore_matcher=matcher)
        watcher.start()
        self.addCleanup(watcher.stop)
        for name in ("projects", "other"):
            parent = self.watch_root / name
            (parent / "scratch").mkdir(parents=True)
            (parent / "scratch/file").write_bytes(b"saved")
            watcher.watch_directory(parent)
        index = await watcher.ignored_index()
        self.assertEqual(list(index.values()), [(self.watch_root / "projects/scratch/file", False)])

    async def test_move_during_ignored_scan_requires_a_new_snapshot(self) -> None:
        watcher = LocalFSWatcher(ignore_matcher=IgnoreMatcher("ignored/"))
        watcher.start()
        self.addCleanup(watcher.stop)
        ignored = self.watch_root / "ignored"
        ignored.mkdir()
        source = self.watch_root / "file"
        source.write_text("saved")
        watcher.watch_directory(self.watch_root)
        loop = asyncio.get_running_loop()
        scanned = asyncio.Event()
        release = threading.Event()

        def scan(dirs, matcher):
            result = index_rule_ignored_trees(dirs, matcher)
            loop.call_soon_threadsafe(scanned.set)
            if not release.wait(5):
                raise AssertionError("The event loop did not run during the scan")
            return result

        with patch("yagds.sync.fswatcher.index_rule_ignored_trees", side_effect=scan) as walk:
            first = asyncio.create_task(watcher.ignored_index())
            try:
                await asyncio.wait_for(scanned.wait(), 3)
                target = source.rename(ignored / "file")
                seen = time.monotonic()
                later = asyncio.create_task(watcher.ignored_index(seen))
            finally:
                release.set()
            self.assertEqual(await first, {})
            fresh = await later
            self.assertIs(await watcher.ignored_index(seen), fresh)
            self.assertEqual(walk.call_count, 2)
            st = target.stat()
            ino = f"{st.st_dev}/{st.st_ino}"
            self.assertEqual(watcher.find_in_ignored(ino), (target, False))
            target.unlink()
            self.assertIsNone(watcher.find_in_ignored(ino))

    def setUp(self) -> None:
        self.temp_dir = tempfile.mkdtemp()
        self.watch_root = Path(self.temp_dir) / "sync_root"
        self.watch_root.mkdir()

        self.db_path = Path(self.temp_dir) / "test_watcher.db"
        self.db = AccountSyncDB("acc_watcher_test", self.db_path)
        self.root_node_id = SpecialRootID.MAIN.value
        self.db.add_synced_item(
            node_id=self.root_node_id,
            fs_item=FSItem(
                node_id=self.root_node_id,
                fs_name=str(self.watch_root),
                fs_type=FSItemType.DIR.value,
                fs_flags=FSFlag.TOP,
            ),
        )

    def tearDown(self) -> None:
        self.db.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    async def test_realtime_inotify_events(self) -> None:
        """Verify real-time LocalAdd, LocalModify, LocalMove, and LocalDelete via inotify."""
        events: List[FSEvent] = []

        def on_event(ev: FSEvent) -> None:
            events.append(ev)

        watcher = LocalFSWatcher(
            db=self.db,
            deletion_tracker=DeletionTracker(remove_delay=0.05),
            on_event=on_event,
        )
        watcher.start()
        watcher.add_synced_root(self.watch_root, top_node_id=self.root_node_id)

        try:
            # 1. LocalAdd
            file1 = self.watch_root / "test1.txt"
            file1.write_text("initial contents")
            # A new file is added only once it has settled: its events, read here with no step of the
            # loop in between (so its settle timer cannot have run, however slow the machine), leave it
            # held as settling, and nothing is added yet.
            t0 = asyncio.get_running_loop().time()
            watcher.process_pending_events()
            self.assertIn(file1, watcher._pending_creates)
            self.assertEqual([e for e in events if isinstance(e.op, LocalAdd)], [])
            # Its settle timer is set a real delay ahead (1 s by default), counted from before the read.
            timer = watcher._pending_creates[file1][1]
            assert timer is not None
            self.assertGreaterEqual(timer.when(), t0 + 0.5)
            await _until(lambda: [e for e in events if isinstance(e.op, LocalAdd) and e.path.name == "test1.txt"],
                         what="the add of test1.txt")

            # Record file1 into DB so modify/move/delete have a synced node
            node_file1 = self.db.add_node(parent_id=self.root_node_id, sync_flags=SyncFlag.SYNCED)
            st1 = file1.stat()
            self.db.add_synced_item(
                node_id=node_file1,
                fs_item=FSItem(
                    node_id=node_file1,
                    fs_name="test1.txt",
                    fs_size=st1.st_size,
                    fs_mtime=st1.st_mtime,
                    fs_ino=str(st1.st_ino),
                ),
            )

            # 2. LocalModify
            file1.write_text("modified contents that are longer")
            await _until(lambda: [e for e in events if isinstance(e.op, LocalModify) and e.path.name == "test1.txt"],
                         what="the modify of test1.txt")

            # 3. LocalMove (rename test1.txt -> test1_renamed.txt)
            target_renamed = self.watch_root / "test1_renamed.txt"
            os.rename(file1, target_renamed)
            await _until(lambda: [e for e in events if isinstance(e.op, LocalMove) and e.op.name == "test1_renamed.txt"],
                         what="the move of test1.txt")

            # Update DB for rename
            self.db.update_synced_item(
                node_id=node_file1,
                fs={"fs_name": "test1_renamed.txt"},
            )

            # 4. LocalDelete
            target_renamed.unlink()
            await _until(lambda: [e for e in events
                                  if isinstance(e.op, LocalDelete) and e.path.name == "test1_renamed.txt"],
                         what="the delete of test1_renamed.txt")

        finally:
            watcher.stop()

    def _synced(self, rel: str, content: bytes = b"a1 content", sparse: int = 0, checksum: bool = True) -> int:
        """A synced file at `rel` (its folders made and synced as needed),
        mtime 1700000000, with its MD5 as last synced checksum (a sparse file
        of `sparse` bytes gets a made-up one; none with checksum=False).
        Returns its node."""
        import hashlib
        parent = self.root_node_id
        here = self.watch_root
        for part in Path(rel).parts[:-1]:
            here = here / part
            node = self.db.find_node_by_fs_name(parent, part)
            if node is None:
                here.mkdir()
                nid = self.db.add_node(parent_id=parent, sync_flags=SyncFlag.SYNCED)
                self.db.add_synced_item(node_id=nid, fs_item=FSItem(node_id=nid, fs_name=part,
                                                                    fs_type=FSItemType.DIR.value))
                parent = nid
            else:
                parent = node.node_id
        path = self.watch_root / rel
        if sparse:
            with path.open("wb") as f:
                f.truncate(sparse)
        else:
            path.write_bytes(content)
        os.utime(path, (1700000000.0, 1700000000.0))
        st = os.lstat(path)
        nid = self.db.add_node(parent_id=parent, sync_flags=SyncFlag.SYNCED)
        md5 = ("f" * 32 if sparse else hashlib.md5(content).hexdigest()) if checksum else None
        self.db.add_synced_item(
            node_id=nid,
            fs_item=FSItem(node_id=nid, fs_name=path.name, fs_size=st.st_size, fs_mtime=st.st_mtime,
                           fs_ino=f"{st.st_dev}/{st.st_ino}"),
            cl_item=CloudItem(node_id=nid, cl_id=f"cl-{nid}", cl_name=path.name, cl_size=st.st_size,
                              cl_checksum=md5))
        return nid

    def _watcher(self) -> tuple:
        """A started watcher whose timers do not fire by themselves here (a
        60 s delete window and settle time): the test runs them. Any read of
        a file's content for a match fails the test unless `self.reads_ok`.
        Returns (watcher, events)."""
        from unittest import mock

        import yagds.sync.fswatcher as fsw
        for d in ("A", "B", "C", "D"):
            (self.watch_root / d).mkdir(exist_ok=True)
        env = mock.patch.dict(os.environ, {"YAGDS_ADD_SETTLE": "60"})
        env.start()
        self.addCleanup(env.stop)
        self.reads: list = []
        real = fsw.hash_regular_file

        def counted(path, st):
            self.reads.append((Path(path).relative_to(self.watch_root).as_posix(), st.st_size))
            return real(path, st)

        read = mock.patch.object(fsw, "hash_regular_file", counted)
        read.start()
        self.addCleanup(read.stop)
        events: List[FSEvent] = []
        watcher = LocalFSWatcher(db=self.db, deletion_tracker=DeletionTracker(remove_delay=60.0),
                                 on_event=events.append)
        watcher.start()
        self.addCleanup(watcher.stop)
        watcher.add_synced_root(self.watch_root, top_node_id=self.root_node_id)
        return watcher, events

    def _ops(self, events: List[FSEvent]) -> list:
        return [(type(e.op).__name__, e.path.relative_to(self.watch_root).as_posix()) for e in events]

    def _write(self, rel: str, content: bytes, sparse: int = 0) -> Path:
        path = self.watch_root / rel
        if sparse:
            with path.open("wb") as f:
                f.truncate(sparse)
        else:
            path.write_bytes(content)
        os.utime(path, (1700000000.0, 1700000000.0))
        return path

    async def test_other_content_still_settling_when_the_delete_window_ends_is_an_add_and_a_delete(self) -> None:
        nid = self._synced("A/a1.txt")
        watcher, events = self._watcher()
        new = self._write("B/a1.txt", b"XX content")
        (self.watch_root / "A/a1.txt").unlink()
        watcher.process_pending_events()
        watcher.deletion_tracker._on_expired(nid)
        self.assertEqual(self._ops(events), [("LocalDelete", "A/a1.txt")])
        watcher._check_pending_create(new)
        self.assertEqual(self._ops(events), [("LocalDelete", "A/a1.txt"), ("LocalAdd", "B/a1.txt")])

    async def test_of_two_copies_the_one_held_first_is_the_move(self) -> None:
        nid = self._synced("A/a1.txt")
        watcher, events = self._watcher()
        first = self._write("C/a1.txt", b"a1 content")
        watcher.process_pending_events()
        second = self._write("B/a1.txt", b"a1 content")
        (self.watch_root / "A/a1.txt").unlink()
        watcher.process_pending_events()
        watcher.deletion_tracker._on_expired(nid)
        self.assertEqual(self._ops(events), [("LocalMove", "C/a1.txt")])
        self.assertEqual(list(watcher._pending_creates), [second])
        watcher._check_pending_create(second)
        self.assertEqual(self._ops(events), [("LocalMove", "C/a1.txt"), ("LocalAdd", "B/a1.txt")])
        self.assertNotIn(first, watcher._pending_creates)

    async def test_the_bytes_read_when_a_window_ends_are_bounded_for_all_files_together(self) -> None:
        """Many settling files with the deleted file's name, size and mtime
        and other content: the check reads at most the read limit in all,
        not the limit for each (it runs on the event loop)."""
        import yagds.sync.fswatcher as fsw
        size = fsw.WATCHER_READ_LIMIT // 2 + 1  # two of these are over the limit together
        nid = self._synced("A/a1.txt", content=b"s" * size)
        watcher, events = self._watcher()
        for d in ("B", "C", "D"):
            self._write(f"{d}/a1.txt", b"o" * size)
        (self.watch_root / "A/a1.txt").unlink()
        watcher.process_pending_events()
        watcher.deletion_tracker._on_expired(nid)
        self.assertEqual(self._ops(events), [("LocalDelete", "A/a1.txt")])
        self.assertEqual(len(self.reads), 1, self.reads)
        self.assertLessEqual(sum(n for _p, n in self.reads), fsw.WATCHER_READ_LIMIT)

    async def test_a_path_replaced_while_it_was_read_is_not_claimed(self) -> None:
        """The copy's content matches, but when the reading is done the path
        holds another file (it was replaced meanwhile): that file is not the
        copy, and the delete goes out."""
        from unittest import mock

        import yagds.sync.fswatcher as fsw
        nid = self._synced("A/a1.txt")
        watcher, events = self._watcher()
        copy = self._write("B/a1.txt", b"a1 content")
        other = self.watch_root / "other.tmp"
        other.write_bytes(b"XX content")
        os.utime(other, (1700000000.0, 1700000000.0))
        (self.watch_root / "A/a1.txt").unlink()
        watcher.process_pending_events()
        counted = fsw.hash_regular_file

        def read_then_replaced(path, st):
            result = counted(path, st)
            os.replace(other, path)  # after the bytes were read, before the answer is used
            return result

        with mock.patch.object(fsw, "hash_regular_file", read_then_replaced):
            watcher.deletion_tracker._on_expired(nid)
        self.assertEqual(self._ops(events), [("LocalDelete", "A/a1.txt")])
        self.assertEqual(copy.read_bytes(), b"XX content")

    async def test_hard_link_under_another_name_is_never_claimed_by_its_inode(self) -> None:
        nid = self._synced("A/a1.txt")
        watcher, events = self._watcher()
        os.link(self.watch_root / "A/a1.txt", self.watch_root / "B/other.txt")
        (self.watch_root / "A/a1.txt").unlink()
        watcher.process_pending_events()
        watcher.deletion_tracker._on_expired(nid)
        self.assertEqual(self._ops(events), [("LocalDelete", "A/a1.txt")])
        self.assertEqual(self.reads, [])

    async def test_an_item_with_no_checksum_is_never_claimed(self) -> None:
        """Nothing to compare the content with (a Google Docs link file):
        name, size and mtime alone never make a move here."""
        nid = self._synced("A/a1.txt", checksum=False)
        watcher, events = self._watcher()
        self._write("B/a1.txt", b"a1 content")
        (self.watch_root / "A/a1.txt").unlink()
        watcher.process_pending_events()
        watcher.deletion_tracker._on_expired(nid)
        self.assertEqual(self._ops(events), [("LocalDelete", "A/a1.txt")])
        self.assertEqual(self.reads, [])

    async def test_large_file_by_name_is_never_read_when_the_delete_window_ends(self) -> None:
        """A file above WATCHER_READ_LIMIT with the deleted file's name, size
        and mtime on another inode (a 2 GiB sparse file): nothing is read,
        the delete goes out on time, and the file is added once settled."""
        size = 2 << 30
        nid = self._synced("A/a1.txt", sparse=size)
        watcher, events = self._watcher()
        new = self._write("B/a1.txt", b"", sparse=size)
        (self.watch_root / "A/a1.txt").unlink()
        watcher.process_pending_events()
        watcher.deletion_tracker._on_expired(nid)
        self.assertEqual(self._ops(events), [("LocalDelete", "A/a1.txt")])
        watcher._check_pending_create(new)
        self.assertEqual(self._ops(events), [("LocalDelete", "A/a1.txt"), ("LocalAdd", "B/a1.txt")])
        self.assertEqual(self.reads, [])

    async def test_large_file_settling_after_a_hard_link_is_never_read(self) -> None:
        """A hard link of the deleted 2 GiB file settles under another name,
        and a 2 GiB file with its name, size and mtime on another inode
        settles next: the window ends on time and nothing is read."""
        size = 2 << 30
        nid = self._synced("A/a1.txt", sparse=size)
        watcher, events = self._watcher()
        link = self.watch_root / "B/other.txt"
        os.link(self.watch_root / "A/a1.txt", link)
        new = self._write("C/a1.txt", b"", sparse=size)
        (self.watch_root / "A/a1.txt").unlink()
        watcher.process_pending_events()
        watcher.deletion_tracker._on_expired(nid)
        watcher._check_pending_create(link)
        watcher._check_pending_create(new)
        self.assertEqual(self._ops(events), [("LocalDelete", "A/a1.txt"), ("LocalAdd", "B/other.txt"),
                                             ("LocalAdd", "C/a1.txt")])
        self.assertEqual(self.reads, [])

    async def test_file_back_at_the_deleted_items_own_place_is_not_claimed(self) -> None:
        """A new file at the deleted item's own place (here its own inode,
        linked back) is not claimed: the window ends as on main, and the file
        is taken as at its name (its add goes first)."""
        nid = self._synced("A/a1.txt")
        watcher, events = self._watcher()
        a1 = self.watch_root / "A/a1.txt"
        held = Path(self.temp_dir) / "held"
        os.link(a1, held)
        a1.unlink()
        os.link(held, a1)
        held.unlink()
        watcher.process_pending_events()
        self.assertIn(a1, watcher._pending_creates)
        watcher.deletion_tracker._on_expired(nid)
        self.assertNotIn(nid, watcher.deletion_tracker._by_node_id)
        self.assertEqual([op for op, _p in self._ops(events)], ["LocalAdd", "LocalDelete"])

    def test_stale_partial_download_cleanup_during_scan_tree(self) -> None:
        """Verify scan_tree deletes partial downloads (.~*.yagdsdl) older than 1 hour."""
        stale_file = self.watch_root / ".~123456-abcdef.yagdsdl"
        stale_file.write_text("partial downloaded data")

        stale_time = time.time() - 7200
        os.utime(stale_file, (stale_time, stale_time))

        self.assertTrue(stale_file.exists())
        scan_tree(self.watch_root, self.root_node_id, self.db)

        self.assertFalse(stale_file.exists())

    def test_empty_root_unmount_safety_guard(self) -> None:
        """
        Verify that if the synced root folder is empty on disk but the database
        has active synced children, TopFolderContentDeletionNotice is raised
        and an ErrorNotice is saved in DB to guard against deleting remote files.
        """
        # Register a synced file in the database
        child_node = self.db.add_node(parent_id=self.root_node_id, sync_flags=SyncFlag.SYNCED)
        self.db.add_synced_item(
            node_id=child_node,
            fs_item=FSItem(
                node_id=child_node,
                fs_name="missing_doc.pdf",
                fs_size=5000,
                fs_mtime=1700000000.0,
            ),
        )

        # watch_root is physically empty on disk
        self.assertEqual(len(list(self.watch_root.iterdir())), 0)

        # Running scan_tree should detect empty root and raise safety notice
        with self.assertRaises(TopFolderContentDeletionNotice):
            scan_tree(self.watch_root, self.root_node_id, self.db)

        # DB must record the TOP_FOLDER_CONTENT_DELETION notice
        notices = self.db.list_notices()
        self.assertEqual(len(notices), 1)
        self.assertEqual(notices[0].error_type, "TOP_FOLDER_CONTENT_DELETION")


if __name__ == "__main__":
    unittest.main()
