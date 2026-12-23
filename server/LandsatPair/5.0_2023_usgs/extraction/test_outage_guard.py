"""Outage and same-product recovery regression tests."""
import sqlite3
import unittest
from threading import Event
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock, patch

from asset_recovery import move_404, move_network, recover_mpc
from batch_dispatch import acquisition_batches, dispatch_batch, ready_queues, prepare_batch
from core import MONTH_SCHEMA
from gee.gee_local import WorkerError
from gee_backend import GeePool, GeeReadError
from independent import gee_error
from outage_guard import OutageGuard
from pixels import RemoteFailure

PRODUCT = "LE07_L2SP_035038_20230223_20230321_02_T1"
PROJECT = "test-project"
START, END = "2023-02-21", "2023-03-01"


class OutageTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.executescript(MONTH_SCHEMA)
        self.pool = GeePool({PROJECT: (PROJECT,4,"highvolume",90)}, batch=True, batch_missions=("LE07",))
        self.guard = OutageGuard(self.pool, PROJECT, None, None)
        self.db.execute("INSERT INTO scene(id,asset,instant,item_id,product,physical,identity,item) "
                        "VALUES (1,'asset','2023-02-23','id',?,'p','h',X'00')", (PRODUCT,))

    def add_404(self, other=PRODUCT):
        self.db.execute("INSERT INTO scene_dispatch VALUES(1,'both','same_product',?,'mpc')", (other,))
        self.db.execute("UPDATE scene SET state='review',grid='old-grid'")
        self.db.execute("INSERT INTO work(scene_id,band,operation,block_row,block_col,state,attempts,code,http_status) "
                        "VALUES(1,'ST_B6','grid',0,0,'review',1,'http_404',404)")
        self.db.execute("INSERT INTO work(scene_id,band,operation,block_row,block_col,state,attempts,cells) "
                        "VALUES(1,'SR_B1','block',0,0,'done',0,X'01')")
        self.db.commit()

    def test_landsat7_shared_preference_does_not_change_ownership(self):
        self.add_404()
        self.db.execute("UPDATE scene SET state='pending'")
        self.db.execute("UPDATE scene_dispatch SET owner=NULL")
        jobs = ready_queues(self.db,START,END,False)
        self.assertEqual(len(jobs["gee_preferred"]),1)
        self.assertEqual(self.db.execute("SELECT owner,eligibility FROM scene_dispatch").fetchone(),(None,"both"))

    def test_404_transfers_once_with_no_mixed_cells(self):
        self.add_404()
        self.assertTrue(move_404(self.db,1))
        self.assertFalse(move_404(self.db,1))
        self.assertEqual(self.db.execute("SELECT count(*) FROM work").fetchone(), (0,))
        self.assertEqual(self.db.execute("SELECT count(*) FROM mpc_failover_work").fetchone(), (2,))
        self.assertEqual(self.db.execute("SELECT state,grid FROM scene").fetchone(), ("pending",None))
        self.assertEqual(self.db.execute("SELECT owner,eligibility FROM scene_dispatch").fetchone(), ("gee","gee"))

    def test_mismatched_asset_cannot_take_over(self):
        self.add_404(PRODUCT.replace("20230321","20230325"))
        self.assertFalse(move_404(self.db,1))
        self.assertEqual(self.db.execute("SELECT count(*) FROM work").fetchone(), (2,))

    def test_preflight_never_mass_assigns_on_failure(self):
        self.db.execute("INSERT INTO dispatch_probe VALUES (?,5,0,'network')", (START,))
        with patch("batch_dispatch.classify_products",side_effect=WorkerError("offline","network")):
            prepare_batch(self.db, START, END, self.pool, PROJECT)
        self.assertIsNone(self.db.execute("SELECT owner FROM scene_dispatch").fetchone())
        self.assertEqual(self.db.execute("SELECT attempts FROM dispatch_probe").fetchone(), (6,))

    def test_both_down_probe_failure_waits_until_verified_recovery(self):
        self.guard.trip("mpc","a","connection_failure")
        self.guard.trip("gee","b","gee_network")
        self.assertFalse(self.guard.ready("mpc",0))
        self.assertFalse(self.guard.ready("gee",0))
        with patch.object(self.guard,"probe_mpc",side_effect=[RemoteFailure("timeout"),None]) as probe:
            self.guard.deadline["mpc"]=0
            self.assertFalse(self.guard.ready("mpc",0))
            self.assertFalse(self.guard.ready("mpc",0))
            self.guard.deadline["mpc"]=0
            self.assertTrue(self.guard.ready("mpc",0))
            self.assertEqual(probe.call_count,2)
            self.assertIn("gee",self.guard.deadline)
        self.assertEqual(self.db.execute("SELECT count(*) FROM work").fetchone(), (0,))

    def test_cooldown_never_claims_gee_only_scene(self):
        self.db.execute("INSERT INTO scene_dispatch VALUES(1,'gee','usgs_latest_gee',?,NULL)",(PRODUCT,))
        self.pool.cool_down(PROJECT,False)
        self.assertTrue(gee_error(GeeReadError("project_paused")).deferred)
        def resume(_):
            self.assertIsNone(self.db.execute("SELECT owner FROM scene_dispatch").fetchone()[0])
            self.pool.cooldowns.clear()
        jobs = ready_queues(self.db,START,END,True)
        work = Mock(return_value="complete")
        with patch("batch_dispatch.time.sleep",side_effect=resume) as sleep, ThreadPoolExecutor(1) as ex:
            dispatch_batch(self.db,jobs,{"gee":ex,"mpc":ex},{"gee":1,"mpc":1},work,self.guard,None,False)
            sleep.assert_called_once()
        work.assert_called_once()
        self.assertEqual(work.call_args.args[0],"gee")

    def network_job(self):
        self.add_404()
        self.db.execute("CREATE TABLE version_info(scene_id INTEGER PRIMARY KEY,actual_product_id TEXT,mpc_product TEXT)")
        self.db.execute("INSERT INTO version_info VALUES(1,?,?)", (PRODUCT, PRODUCT))
        self.db.execute("UPDATE scene SET state='waiting'")
        self.db.execute("UPDATE work SET state='retry',code='timeout',http_status=NULL,next_at=0 WHERE code='http_404'")
        self.db.commit()

    def test_network_restart_and_single_owner(self):
        self.network_job()
        self.assertEqual(recover_mpc(self.db), [1])
        self.assertEqual(recover_mpc(self.db), [])
        self.assertEqual(self.db.execute("SELECT owner,eligibility,reason FROM scene_dispatch").fetchone(),
                         ("gee","gee","mpc_network_same_product"))
        self.assertEqual(self.db.execute("SELECT state,grid FROM scene").fetchone(), ("pending",None))
        self.assertEqual(self.db.execute("SELECT count(*) FROM work").fetchone(), (0,))
        self.assertEqual(self.db.execute("SELECT count(*) FROM mpc_failover_work").fetchone(), (2,))
        self.assertEqual(self.db.execute("SELECT cells FROM mpc_failover_work WHERE state='done'").fetchone(), (b'\x01',))
        queues = ready_queues(self.db, START, END, True)
        self.assertEqual([k for k,q in queues.items() if q], ["gee_owned"])

    def test_network_rejects_unsafe_transfers(self):
        self.network_job()
        for sql in ("UPDATE scene SET state='complete'", "UPDATE scene SET state='pending'",
                    "UPDATE scene_dispatch SET eligibility='mpc'", "UPDATE scene_dispatch SET owner='gee'",
                    "UPDATE scene_dispatch SET gee_product='other'", "UPDATE version_info SET actual_product_id='other'",
                    "UPDATE version_info SET mpc_product='other'", "INSERT INTO scene_asset_version VALUES(1,'pinned')",
                    "UPDATE work SET code='http_403' WHERE state='retry'",
                    "UPDATE work SET code='expected_asset_missing' WHERE state='retry'"):
            with self.subTest(sql=sql):
                with closing(sqlite3.connect(":memory:")) as other:
                    self.db.backup(other)
                    other.execute(sql)
                    other.commit()
                    self.assertFalse(move_network(other, 1))
                    self.assertEqual(other.execute("SELECT count(*) FROM work").fetchone(), (2,))
        self.assertEqual(self.db.execute("SELECT count(*) FROM work").fetchone(), (2,))

    def test_network_transfer_rolls_back_on_write_failure(self):
        self.network_job()
        self.db.execute("CREATE TRIGGER no_change BEFORE UPDATE ON scene_dispatch "
                        "BEGIN SELECT RAISE(ABORT,'injected'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            move_network(self.db, 1)
        self.assertEqual(self.db.execute("SELECT count(*) FROM work").fetchone(), (2,))
        self.assertEqual(self.db.execute("SELECT owner FROM scene_dispatch").fetchone(), ("mpc",))

    def test_live_network_failure_goes_to_gee(self):
        self.network_job()
        self.guard.observe = Mock()
        jobs = ready_queues(self.db, START, END, True)
        lanes = []
        def work(lane, row):
            lanes.append(lane)
            return "waiting" if lane == "mpc" else "complete"
        with ThreadPoolExecutor(2) as ex:
            dispatch_batch(self.db,jobs,{"gee":ex,"mpc":ex},{"gee":1,"mpc":1},work,self.guard,None,False)
        self.assertEqual(lanes, ["mpc", "gee"])

    def test_overlapping_windows_without_duplicate_claims(self):
        self.db.execute("UPDATE scene SET instant='2023-02-03'")
        self.db.execute("INSERT INTO scene_dispatch VALUES(1,'mpc','exclusive',NULL,NULL)")
        self.db.execute("INSERT INTO scene(id,asset,instant,item_id,product,physical,identity,item) "
                        "VALUES (2,'second','2023-02-12','id2',?,'p2','h2',X'00')", (PRODUCT,))
        self.db.execute("INSERT INTO scene_dispatch VALUES(2,'both','same_product',?,NULL)", (PRODUCT,))
        self.db.commit()
        started = Event()
        jobs = []
        def work(lane, row):
            jobs.append((lane,row[0]))
            if lane == "mpc":
                self.assertTrue(started.wait(8), "GEE was blocked by an active MPC job")
            else:
                started.set()
            return "complete"
        with ThreadPoolExecutor(2) as ex:
            count = dispatch_batch(self.db,None,{"gee":ex,"mpc":ex},{"gee":1,"mpc":1},work,
                                   self.guard,None,False,windows=acquisition_batches("2023-02"))
        self.assertEqual(count,2)
        self.assertCountEqual(jobs,[("mpc",1),("gee",2)])

    def test_mpc_cooldown_does_not_block_next_window(self):
        self.db.execute("UPDATE scene SET instant='2023-02-01'")
        self.db.execute("INSERT INTO scene_dispatch VALUES(1,'mpc','exclusive',NULL,NULL)")
        self.db.execute("INSERT INTO scene(id,asset,instant,item_id,product,physical,identity,item) "
                        "VALUES (2,'later','2023-02-25','id2',?,'p2','h2',X'00')", (PRODUCT,))
        self.db.execute("INSERT INTO scene_dispatch VALUES(2,'gee','only_gee',?,NULL)", (PRODUCT,))
        self.db.commit()
        self.guard.trip("mpc","sample","connection_failure")
        work = Mock(return_value="complete")
        with patch("batch_dispatch.time.sleep", side_effect=[None,None,None]), ThreadPoolExecutor(2) as ex:
            count = dispatch_batch(self.db,None,{"gee":ex,"mpc":ex},{"gee":1,"mpc":1},work,
                                   self.guard,1,False,windows=acquisition_batches("2023-02"))
        self.assertEqual(count,1)
        self.assertEqual(work.call_args.args[0],"gee")
        self.assertIsNone(self.db.execute("SELECT owner FROM scene_dispatch WHERE scene_id=1").fetchone()[0])
