"""Offline regression tests for durable scene completion and lock recovery."""
import io
import sqlite3
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stderr
from pathlib import Path
from threading import Barrier, get_ident
from unittest.mock import Mock

from batch_dispatch import dispatch_batch, ready_queues
from core import MONTH_SCHEMA, open_read, open_write, unpacked
from month_writer import MonthWriter, SceneWrites, WriteBusy
from pixels import Journal, attach_inputs


class MonthWriterTests(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.path = Path(scratch.name) / '2023-09.sqlite'
        with closing(open_write(self.path)) as db, db:
            db.executescript(MONTH_SCHEMA)
            for scene in range(1, 9):
                db.execute("INSERT INTO scene(id,asset,instant,item_id,product,physical,identity,item) "
                           "VALUES(?,?,'2023-09-12',?,'product','physical','identity',X'00')",
                           (scene, str(scene), str(scene)))
                db.execute("INSERT INTO scene_dispatch VALUES(?,?,'test',NULL,NULL)",
                           (scene, 'gee' if scene <= 4 else 'mpc'))

    def test_parallel_blocks_and_durable_ack(self):
        barrier = Barrier(8)
        threads = set()
        with MonthWriter(self.path, interval=0.02, capacity=16) as writer:
            def worker(scene):
                with closing(open_read(self.path)) as db, SceneWrites(db, scene, writer) as writes:
                    self.assertEqual(db.execute("PRAGMA query_only").fetchone(), (1,))
                    journal = Journal(db, scene, writes)
                    barrier.wait(timeout=8)
                    writes.add(lambda conn: threads.add(get_ident()))
                    for i in range(65):
                        journal.write(('B', 'block', i, 0), 'done', values=[(scene, i, 12, 'read')],
                                      source='test', evidence={'backend': 'test'})
                    self.assertEqual(journal.update_scene(), 'complete')
                    self.assertEqual(db.execute("SELECT count(*) FROM work WHERE scene_id=?", (scene,)).fetchone(), (65,))
            with ThreadPoolExecutor(8) as pool:
                list(pool.map(worker, range(1, 9)))
            self.assertEqual(threads, {writer.thread.ident})
            self.assertLess(writer.commits, 520)
        with closing(open_read(self.path)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM attempt").fetchone(), (520,))
            self.assertEqual(db.execute("SELECT count(*) FROM scene WHERE state='complete'").fetchone(), (8,))
            for scene, i, data in db.execute("SELECT scene_id,block_row,cells FROM work"):
                self.assertEqual(unpacked(data), [[scene, i, 12, 'read']])

    def test_actual_busy_then_release(self):
        with MonthWriter(self.path, interval=0.001, busy_ms=10, delays=(0.04,0.08,0.1,0.2)) as writer:
            with closing(open_write(self.path)) as blocker:
                blocker.execute("BEGIN IMMEDIATE")
                pending = writer.submit(lambda db: db.execute("UPDATE scene SET grid='done' WHERE id=1").rowcount, 1)
                deadline = time.monotonic() + 3
                while writer.retries == 0 and time.monotonic() < deadline:
                    time.sleep(0.005)
                self.assertGreater(writer.retries, 0)
                self.assertFalse(pending.done())
                blocker.rollback()
                self.assertEqual(pending.result(timeout=5), 1)

    def test_rollback_snapshot_replays_transaction_once(self):
        seen = []
        def insert(db):
            db.execute("INSERT INTO month_setting VALUES('test', 'ok')")
            seen.append(1)
            if len(seen) == 1:
                error = sqlite3.OperationalError("database is locked")
                error.sqlite_errorcode = sqlite3.SQLITE_BUSY_SNAPSHOT
                error.sqlite_errorname = "SQLITE_BUSY_SNAPSHOT"
                raise error
        with MonthWriter(self.path, delays=(0.01,)) as writer:
            writer.call(insert)
            self.assertEqual(len(seen), 2)
            self.assertEqual(writer.commits, 1)

    def test_failed_block_prevents_completion(self):
        with redirect_stderr(io.StringIO()), MonthWriter(self.path, interval=0.005) as writer:
            with closing(open_read(self.path)) as db, SceneWrites(db, 1, writer) as writes:
                job = Journal(db, 1, writes)
                job.write(('B', 'block', 1, 1), 'done', source='x', evidence={'v':1})
                job.write(('B', 'block', 2, 1), 'done', source='x', evidence={'v':2})
                with self.assertRaisesRegex(ValueError, "evidence changed"):
                    job.update_scene()
                self.assertEqual(db.execute("SELECT state FROM scene WHERE id=1").fetchone(), ('pending',))
                self.assertEqual(db.execute("SELECT count(*) FROM attempt").fetchone(), (1,))
                self.assertEqual(db.execute("SELECT count(*) FROM work").fetchone(), (1,))

    def test_defer_one_scene_and_keep_dispatching(self):
        tried = []
        def work(lane, row):
            tried.append(row[0])
            if row[0] == 1 and tried.count(1) == 1:
                raise WriteBusy("simulated persistent busy")
            with closing(open_read(self.path)) as reader, SceneWrites(reader, row[0], writer) as writes:
                return Journal(reader, row[0], writes).update_scene()
        with redirect_stderr(io.StringIO()), MonthWriter(self.path) as writer, closing(open_read(self.path)) as db:
            jobs = ready_queues(db, "2023-09-11", "2023-09-21", True)
            with ThreadPoolExecutor(2) as pool:
                dispatch_batch(db, jobs, {'gee':pool,'mpc':pool}, {'gee':1,'mpc':1}, work, Mock(), None, False,
                               writer=writer)
            self.assertEqual(tried.count(1),2)
            self.assertEqual(len(tried),9)
            self.assertEqual(db.execute("SELECT count(*) FROM scene WHERE state='complete'").fetchone(),(8,))
