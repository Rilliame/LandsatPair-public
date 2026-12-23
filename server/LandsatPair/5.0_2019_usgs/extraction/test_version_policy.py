"""Regression coverage for catalogue reconciliation and routing."""
from contextlib import closing
import sqlite3
import unittest

from core import MONTH_SCHEMA
from batch_dispatch import ready_queues
from gee.gee_worker import batch_bands
from version_plan import decide
from version_probes import item_id, key

OLD = "LC09_L2SP_043027_20230107_20230109_02_T2"
TARGET = "LC09_L2SP_043027_20230107_20230314_02_T1"
ALT = "LC09_L2SP_043027_20230107_20230310_02_T2"


class VersionPolicyTests(unittest.TestCase):
    def test_shared_exact_match(self):
        self.assertEqual(decide(TARGET, TARGET, TARGET), (TARGET, "both", None))

    def test_choose_exact_match_on_one_provider(self):
        self.assertEqual(decide(TARGET, TARGET, OLD), (TARGET, "mpc", None))
        self.assertEqual(decide(TARGET, OLD, TARGET), (TARGET, "gee", None))

    def test_fallback_when_both_outdated(self):
        self.assertEqual(decide(TARGET, OLD, ALT)[:2], (ALT, "gee"))
        self.assertEqual(decide(TARGET, OLD, OLD)[:2], (OLD, "gee"))
        self.assertEqual(decide(TARGET, ALT, OLD)[:2], (ALT, "mpc"))
        self.assertTrue(decide(TARGET, None, ALT)[2])

    def test_missing_is_not_complete(self):
        self.assertEqual(decide(TARGET, None, None)[:2], (None, None))
        self.assertEqual(decide(None, OLD, None)[:2], (OLD, "mpc"))

    def test_distinguish_physical_acquisitions(self):
        self.assertEqual(key(OLD), key(TARGET))
        for a, b in [("LC09", "LC08"), ("043027", "043026"), ("20230107", "20230108")]:
            self.assertNotEqual(key(OLD), key(OLD.replace(a, b)))
        self.assertEqual(item_id(TARGET), "LC09_L2SP_043027_20230107_02_T1")

    def test_gee_exclusive_never_shared(self):
        with closing(sqlite3.connect(":memory:")) as db:
            db.executescript(MONTH_SCHEMA)
            db.execute("INSERT INTO scene(id,asset,instant,item_id,product,physical,identity,item) "
                       "VALUES(1,'a','2023-01-07','i',?,'p','hash',X'00')", (TARGET,))
            db.execute("INSERT INTO scene_dispatch VALUES(1,'gee','test',?,NULL)", (TARGET,))
            queues = ready_queues(db, "2023-01-01", "2023-01-11", False)
            self.assertEqual(len(queues["gee_owned"]), 1)
            self.assertFalse(queues["shared"])

    def test_legacy_sensor_band_boundary(self):
        allowed = batch_bands(TARGET.replace("LC09", "LE07"))
        self.assertTrue({"ST_B6", "QA_PIXEL", "SR_CLOUD_QA", "SR_ATMOS_OPACITY"} <= allowed)
        self.assertTrue({"ST_B10", "SR_B6", "SR_QA_AEROSOL"}.isdisjoint(allowed))
