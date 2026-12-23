"""Exercise isolated GEE failures and the on-disk retry contract."""
import sqlite3
import unittest
from contextlib import closing
from unittest.mock import Mock, patch

from batch_dispatch import ready_queues
from core import MONTH_SCHEMA
from gee.gee_local import WorkerError
from gee_backend import BatchCandidate, GeePool, GeeReadError
from gee_batch import BatchGeeScene
from independent import gee_error
from pixels import Journal
from test_gee import KEY, PRODUCT, PROJECT


class WorkerRecovery(unittest.TestCase):
    def setUp(self):
        self.first, self.second = Mock(), Mock()
        factory = Mock(side_effect=[self.first, self.second])
        self.pool = GeePool({PROJECT: (PROJECT, 4, "highvolume", 90)}, client_factory=factory, batch=True)
        self.addCleanup(self.pool.close)
        self.provider = BatchGeeScene(self.pool, BatchCandidate(KEY, PRODUCT, PROJECT))
        self.addCleanup(self.provider.close)

    def test_single_failure_replays_same_request_without_project_pause(self):
        self.first.call.side_effect = WorkerError("test", "worker_error")
        self.second.call.return_value = "ok"
        reply = self.provider._call("read_batch", system_version=17, cells=[[7, 3]])
        self.assertEqual(reply, "ok")
        self.first.close.assert_called_once()
        self.assertEqual(self.first.call.call_args, self.second.call.call_args)
        self.assertFalse(self.pool.is_paused(PROJECT))

    def test_repeated_failure_cools_down_and_pixel_probe_recovers(self):
        self.first.call.side_effect = self.second.call.side_effect = WorkerError("test")
        with patch("gee_backend.monotonic", return_value=100):
            with self.assertRaisesRegex(GeeReadError, "worker_error"):
                self.provider._call("read_batch")
            self.assertTrue(self.pool.is_paused(PROJECT))
            self.assertNotIn(PROJECT, self.pool.paused)
        with patch("gee_backend.monotonic", return_value=146):
            with self.pool.request(PROJECT, pixel_read=True):
                self.assertTrue(self.pool.is_paused(PROJECT))
            self.assertFalse(self.pool.is_paused(PROJECT))
            self.assertNotIn(PROJECT, self.pool.cooldowns)

    def test_hard_failures_still_pause(self):
        for category in ("authentication", "permission", "quota", "initialization"):
            pool = GeePool({PROJECT: (PROJECT, 4, "highvolume", 90)}, batch=True)
            with self.assertRaises(WorkerError), pool.request(PROJECT, pixel_read=True):
                raise WorkerError("fixture", category)
            self.assertIn(PROJECT, pool.paused)

    def test_failed_bands_become_due_without_losing_block_identity(self):
        with closing(sqlite3.connect(":memory:")) as db:
            db.executescript(MONTH_SCHEMA)
            db.execute("INSERT INTO scene(id,asset,instant,item_id,product,physical,identity,item) "
                       "VALUES(1,'a','2023-01-20','i',?,'p','k',X'00')", (PRODUCT,))
            db.execute("INSERT INTO scene_dispatch VALUES(1,'both','same_product',?,'gee')", (PRODUCT,))
            journal = Journal(db, 1)
            for band, terminal in (("QA_PIXEL", "unreadable"), ("SR_B3", "review")):
                key = (band, "block", 9, 44)
                journal.write(key, "retry", error=gee_error(GeeReadError("worker_error")), terminal=terminal)
                self.assertEqual(journal.get(key)[0], "retry")
            self.assertEqual(journal.update_scene(), "waiting")
            def due():
                return list(ready_queues(db, "2023-01-11", "2023-01-21", False)["gee_owned"])
            self.assertFalse(due())
            db.execute("UPDATE work SET next_at=0")
            self.assertEqual([row[0] for row in due()], [1])
            db.execute("UPDATE scene SET state='complete'")
            self.assertFalse(due())
