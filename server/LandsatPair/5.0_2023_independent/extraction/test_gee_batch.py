"""Regression checks for live sample qualification and pooled native reads."""
import sqlite3
import unittest
from contextlib import closing
from types import SimpleNamespace
from unittest.mock import patch

from core import MONTH_SCHEMA
from gee_backend import BatchCandidate, GeePool
from gee_batch import BatchGeeScene
from gee.gee_worker import EarthEngine, asset_id, batch_bands
from pixels import Journal, read_band
from test_gee import FakeMpc, NativeGrid, PROJECT, PRODUCT, KEY, TRANSFORM


LANDSAT5 = PRODUCT.replace("LC08_", "LT05_")
BANDS = ("QA_PIXEL", "SR_B2", "SR_CLOUD_QA")
CELLS = {(0, 0), (0, 64), (1, 65)}
BAND_META = {"crs": "EPSG:32636", "crs_transform": TRANSFORM, "dimensions": [128, 128]}


class BatchClient:
    def __init__(self, spec, *, python, mismatch=False, product=LANDSAT5, bands=BANDS):
        self.mismatch = mismatch
        self.product = product
        self.bands = bands
        self.calls = []

    def call(self, op, **kw):
        self.calls.append(op)
        identity = {
            "product_id": self.product, "asset_id": asset_id(self.product), "system_version": 42,
        }
        if op == "inspect":
            return dict(identity, bands={band: BAND_META for band in self.bands})
        assert op == "read_batch" and kw["system_version"] == 42
        assert set(kw["bands"]) == batch_bands(self.product).intersection(self.bands)
        values = {
            band: [[r, c, None if self.mismatch and band == "QA_PIXEL" and c == 0 else 9]
                   for r, c in kw["cells"]]
            for band in kw["bands"]
        }
        return dict(identity, grid=kw["grid"], window=kw["window"], bands=values)

    def close(self):
        pass


class GeeBatchTests(unittest.TestCase):
    def read_scene(self, mismatch=False, product=LANDSAT5, bands=BANDS, batch_missions=("LT05",)):
        def fake_client(spec, *, python):
            return BatchClient(spec, python=python, mismatch=mismatch, product=product, bands=bands)

        pool = GeePool({PROJECT: (PROJECT, 4, "highvolume", 30)},
                       client_factory=fake_client, batch=True, batch_missions=batch_missions)
        self.assertEqual(pool.capacity, 4)
        proposal = pool.choose(KEY, product, {PROJECT: 0})
        self.assertIsInstance(proposal, BatchCandidate)
        self.assertIsNone(pool.choose(KEY, PRODUCT.replace("LC08_", "LE07_"), {PROJECT: 0}))
        self.assertIsNone(pool.choose(KEY, product, {PROJECT: 4}))
        scene = BatchGeeScene(pool, proposal)
        scene.register_cells(CELLS)
        reader = FakeMpc()
        with closing(sqlite3.connect(":memory:")) as db, patch("gee_batch.equivalent_grid", lambda a,b: a == b):
            db.executescript(MONTH_SCHEMA)
            db.execute("INSERT INTO scene(id,asset,instant,item_id,product,physical,identity,item) "
                       "VALUES (1,'asset','time','item','product','scene','x',X'00')")
            db.commit()
            journal = Journal(db, 1)
            reuse = SimpleNamespace(pack_grid=lambda grid: grid.transform)
            for band in bands:
                read_band(journal, reuse, reader, band, "asset", True, NativeGrid(),
                          CELLS, {}, {}, lambda: None, provider=scene)
            events = db.execute(
                """SELECT band,state,code,source FROM attempt
                   WHERE operation='block' ORDER BY id"""
            ).fetchall()
            evidence = db.execute("SELECT count(*) FROM provider_evidence").fetchone()[0]
            calls = scene.client.calls
        scene.close()
        pool.close()
        return events, evidence, calls, reader.reads

    def test_batches_multiple_bands_after_mpc_sample(self):
        events,evidence,calls,mpc_reads = self.read_scene()
        gee = [band for band,state,_,source in events if state == "done" and source.startswith("gee:")]
        self.assertEqual(gee, ["QA_PIXEL", "SR_B2"])
        self.assertEqual((evidence, calls, mpc_reads), (2, ["inspect", "read_batch"], 4))

    def test_landsat_8_and_9_batch_visible_swir_thermal_and_qa(self):
        bands = ("QA_PIXEL", "SR_B2", "SR_B6", "ST_B10", "SR_QA_AEROSOL", "ST_B6")
        for mission in ("LC08", "LC09"):
            with self.subTest(mission=mission):
                product = PRODUCT.replace("LC08_", mission + "_")
                events, evidence, calls, reads = self.read_scene(
                    product=product, bands=bands, batch_missions=("LC08", "LC09"),
                )
                gee = [band for band, state, _, source in events
                       if state == "done" and source.startswith("gee:")]
                self.assertEqual(gee, list(bands[:-1]))
                self.assertEqual((evidence, calls, reads), (5, ["inspect", "read_batch"], 7))

    def test_default_batch_scope_stays_landsat_5(self):
        pool = GeePool({PROJECT: (PROJECT, 4, "highvolume", 30)}, batch=True)
        self.assertIsNone(pool.choose(KEY, PRODUCT, {PROJECT: 0}))
        self.assertIsInstance(pool.choose(KEY, LANDSAT5, {PROJECT: 0}), BatchCandidate)

    def test_worker_rejects_cross_sensor_or_unqualified_batch_bands(self):
        service = EarthEngine.__new__(EarthEngine)
        with patch.object(service, "inspect") as inspect:
            with self.assertRaisesRegex(ValueError, "Unsupported batch"):
                service.read_batch({"product_id": PRODUCT, "bands": ["ST_B6"]})
            with self.assertRaisesRegex(ValueError, "Unsupported batch"):
                service.read_batch({"product_id": PRODUCT.replace("LC08_", "LE07_"),
                                    "bands": ["QA_PIXEL"]})
            inspect.assert_not_called()

    def test_mask_mismatch_is_local_to_one_band(self):
        events,evidence,calls,mpc_reads = self.read_scene(mismatch=True)
        self.assertIn(("QA_PIXEL", "fallback", "gee_batch_mpc_sample_mask_or_dn_mismatch", "gee:"+PROJECT), events)
        gee = [band for band,state,_,source in events if state == "done" and source.startswith("gee:")]
        self.assertEqual(gee, ["SR_B2"])
        self.assertEqual((evidence, calls, mpc_reads), (1, ["inspect", "read_batch"], 5))


if __name__ == "__main__":
    unittest.main()
