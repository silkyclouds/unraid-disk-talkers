"""History samples are kept in RAM and written to the history file once per flush interval."""

from __future__ import annotations

import os
import pathlib
import sqlite3
import sys
import tempfile
import unittest
from unittest import mock

SCRIPTS = pathlib.Path(__file__).resolve().parents[1] / "source/usr/local/emhttp/plugins/disk.talkers/scripts"
sys.path.insert(0, str(SCRIPTS))

import collector  # noqa: E402

BASE = 1_765_000_800  # a bucket start (multiple of 3600)


def payload(step: int) -> dict:
    talkers = [
        {"id": "container:plex", "name": "plex", "kind": "container", "icon": None, "history_share": 0.6},
        {"id": "service:mover", "name": "Mover", "kind": "service", "icon": None, "history_share": 0.4},
    ]
    return {
        "disks": [
            {"id": "disk1", "kind": "disk", "status": {"state": "spun_up"}, "temperature_c": 30 + step % 5, "talkers": talkers},
            {"id": "disk2", "kind": "disk", "status": {"state": "spun_up" if step % 2 else "spun_down"}, "temperature_c": 25},
            {"id": "cache", "kind": "pool", "status": {"state": "active"}, "temperature_c": 40 + step % 3, "talkers": talkers[:1]},
        ]
    }


def session(step: int) -> dict:
    return {
        "disk_id": "disk1",
        "started_at": BASE + step * 300,
        "ended_at": BASE + step * 300 + 120 if step % 2 else None,
        "duration_seconds": 120.0,
        "trigger_talker": {"id": "container:plex", "name": "plex", "kind": "container", "icon": None},
        "trigger_paths": [f"/mnt/disk1/f{step}"],
    }


def table_rows(path: str) -> dict:
    conn = sqlite3.connect(path)
    out = {}
    for table in collector.HISTORY_TABLES:
        rows = conn.execute(f"SELECT * FROM {table} ORDER BY 1, 2, 3").fetchall()
        out[table] = [tuple(round(v, 6) if isinstance(v, float) else v for v in row) for row in rows]
    conn.close()
    return out


class FrozenDateTime(collector.dt.datetime):
    frozen: collector.dt.datetime | None = None

    @classmethod
    def now(cls, tz=None):  # type: ignore[override]
        return cls.frozen if tz is None else cls.frozen.astimezone(tz)


def frozen_summary(store: collector.HistoryStore, disks: list, at: float) -> dict:
    # build_summary reads the clock several times; freeze it so two summaries can be compared.
    FrozenDateTime.frozen = collector.dt.datetime.fromtimestamp(at)
    with mock.patch.object(collector.time, "time", return_value=at), mock.patch.object(collector.dt, "datetime", FrozenDateTime):
        return store.build_summary(disks)


class HistoryBatchingTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = pathlib.Path(self.tmp.name)
        # The real code refuses unmounted /mnt and /boot paths; the temp dir is neither.
        self.direct = collector.HistoryStore(str(self.dir / "direct.sqlite3"))
        self.pending_path = str(self.dir / "pending.sqlite3")
        self.batched = collector.HistoryStore(str(self.dir / "batched.sqlite3"), pending_path=self.pending_path)
        disks = payload(0)["disks"]
        self.disks = disks
        # build_summary reads "now"; pin the samples near the present so every period includes them.
        global BASE
        now = int(collector.time.time())
        BASE = now - (now % 3600) - 3 * 3600

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def feed(self, store: collector.HistoryStore, steps: range) -> None:
        for step in steps:
            store.record_payload(payload(step), sample_seconds=300, timestamp=BASE + step * 300)
            store.record_spinup_session(session(step))

    def test_flushed_history_equals_direct_writes(self) -> None:
        # 3 hours of samples, flushed at uneven points (mid-bucket too), so rows merge across flushes.
        self.feed(self.direct, range(36))
        for chunk in (range(0, 7), range(7, 20), range(20, 36)):
            self.feed(self.batched, chunk)
            self.assertTrue(self.batched.flush())
        self.assertEqual(table_rows(self.direct.path), table_rows(self.batched.path))
        self.assertEqual(sum(len(v) for v in table_rows(self.pending_path).values()), 0)

    def test_history_file_untouched_until_flush(self) -> None:
        self.batched.flush()  # nothing pending: must not create or write the file
        self.assertFalse(os.path.exists(self.batched.path))
        self.feed(self.batched, range(12))
        self.assertFalse(os.path.exists(self.batched.path))
        self.assertTrue(self.batched.flush())
        mtime = os.stat(self.batched.path).st_mtime_ns
        self.assertTrue(self.batched.flush())  # empty pending: no second write
        self.assertEqual(os.stat(self.batched.path).st_mtime_ns, mtime)

    def test_summary_includes_pending_samples(self) -> None:
        self.feed(self.direct, range(30))
        self.feed(self.batched, range(0, 10))
        self.batched.flush()
        self.feed(self.batched, range(10, 30))  # 20 samples only in RAM
        at = collector.time.time()
        expected = frozen_summary(self.direct, self.disks, at)
        before_flush = frozen_summary(self.batched, self.disks, at)
        self.batched.flush()
        after_flush = frozen_summary(self.batched, self.disks, at)
        self.assertEqual(expected, before_flush)
        self.assertEqual(expected, after_flush)
        self.assertTrue(expected["periods"]["daily"]["disks"])  # control: the summary is not empty

    def test_failed_flush_keeps_samples(self) -> None:
        self.feed(self.batched, range(5))
        broken = collector.HistoryStore("/mnt/disk-talkers-test-not-mounted/history.sqlite3", pending_path=self.pending_path)
        self.assertFalse(broken.flush())
        self.assertIn("is not mounted", broken.last_error)
        self.assertFalse(os.path.exists("/mnt/disk-talkers-test-not-mounted"))
        self.assertTrue(self.batched.flush())  # the same samples are still there for a working target
        self.assertEqual(len(table_rows(self.batched.path)["disk_spinup_sessions"]), 5)


class HistoryTargetTest(unittest.TestCase):
    def test_unmounted_mount_points_are_refused(self) -> None:
        with self.assertRaises(collector.HistoryUnavailable):
            collector.check_history_target("/mnt/disk-talkers-test-not-mounted/appdata/history.sqlite3")

    def test_other_paths_pass(self) -> None:
        collector.check_history_target("/tmp/disk.talkers/history.sqlite3")
        collector.check_history_target("/mnt")


if __name__ == "__main__":
    unittest.main()
