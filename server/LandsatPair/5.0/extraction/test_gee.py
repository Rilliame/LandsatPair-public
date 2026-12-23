"""Offline regression tests for the approved GEE path and MPC fallback."""
import json
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from core import MONTH_SCHEMA, digest, open_write
from gee_backend import (
    NETWORK_COOLDOWN_SECONDS, Approval, GeePool, GeeReadError, GeeScene, load_approvals, load_pool,
)
from gee.gee_local import WorkerError, digest as job_hash, open_local, publish
from gee.gee_worker import asset_id
from pixels import Journal, read_band


PROJECT = "project-example"
PRODUCT = "LC08_L2SP_010020_20230101_20230120_02_T1"
BAND = "QA_PIXEL"
KEY = "a" * 64
TRANSFORM = [30, 0, 300000, 0, -30, 5000000]
GRID = {"crs": "EPSG:32636", "transform": TRANSFORM, "height": 128, "width": 128}
PACKED = ["fake wkt", TRANSFORM, 128, 128, [64, 64], True]


class NativeGrid:
    crs = SimpleNamespace(to_string=lambda: GRID["crs"])
    transform = TRANSFORM
    height = width = 128
    blocks = (64, 64)


class FakeClient:
    def __init__(self, spec, python=None, fail=None):
        self.project = spec[0]
        self.fail = fail
        self.calls = []
        self.closed = False

    def call(self, op, **kw):
        self.calls.append(op)
        if self.fail and op == "read":
            raise WorkerError("fixture", self.fail)
        response = {"asset_id": asset_id(PRODUCT), "product_id": PRODUCT, "system_version": 13}
        if op == "inspect":
            return dict(response, bands={BAND: {"crs": GRID["crs"], "crs_transform": TRANSFORM,
                                             "dimensions": [128, 128]}})
        if self.fail == "bad_identity":
            response["system_version"] = 11
        return dict(response, band=BAND, grid=GRID,
                    rows=[[r, c, None if c else 0] for r, c in kw["cells"]])

    def close(self):
        self.closed = True


class FakeMpc:
    def __init__(self):
        self.reads = 0

    def grid_for(self, href, band):
        return NativeGrid()

    def cells_for(self, href, band, grid, address, remaining):
        self.reads += 1
        return [(r, c, 9, "read") for r, c in remaining]


def matching_grid(a, b):
    return a == b


class GeeTests(unittest.TestCase):
    def test_disabled_pool_and_approval_only_routing(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "gee.json"
            path.write_text('{"enabled":false,"approvals":"absent"}', encoding="utf-8")
            self.assertEqual(load_pool(path).capacity, 0)
        entry = Approval(KEY, PRODUCT, PROJECT, 13, {BAND: {}}, "fixture")
        pool = GeePool({PROJECT: (PROJECT, 1, "standard", 10)}, {KEY: {PROJECT: entry}})
        self.assertEqual(pool.choose(KEY, PRODUCT, {PROJECT: 0}), entry)
        self.assertIsNone(pool.choose(KEY, PRODUCT, {PROJECT: 1}))
        self.assertIsNone(pool.choose("b" * 64, PRODUCT, {PROJECT: 0}))
        pool.pause(PROJECT)
        self.assertIsNone(pool.choose(KEY, PRODUCT, {PROJECT: 0}))

    def test_saved_evidence_requires_exact_values_and_checksum(self):
        with tempfile.TemporaryDirectory() as tmp, patch("gee_backend.equivalent_grid", matching_grid):
            root = Path(tmp)
            proof = root / "gee.sqlite"
            db = open_local(proof)
            job = {"scene_key": KEY, "product_id": PRODUCT, "band": BAND, "mpc_grid": GRID,
                   "native_grid": PACKED, "expected": [[0, 0, 0], [0, 1, None]]}
            h = job_hash(job)
            report = {"job_sha256": h, "sample_cells": 2, "project_id": PROJECT,
                      "product_id": PRODUCT, "band": BAND, "grid": GRID, "mismatches": 0,
                      "status": "sample_equal", "asset_id": asset_id(PRODUCT), "system_version": 13}
            publish(db, job, report, [[0, 0, 0, 0], [0, 1, None, None]])
            db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            db.close()
            entry = {"scene_key": KEY, "project_id": PROJECT, "product_id": PRODUCT, "system_version": 13,
                     "approved": True, "approval_reference": "offline fixture",
                     "bands": {BAND: {"mask_equivalent": True, "evidence_file": proof.name,
                                     "evidence_sha256": digest(proof), "job_sha256": h}}}
            approval_file = root / "approvals.json"
            approval_file.write_text(json.dumps({"schema": 1, "approvals": [entry]}), encoding="utf-8")
            loaded = load_approvals(approval_file, {PROJECT})
            self.assertEqual(loaded[KEY][PROJECT].bands[BAND]["grid"], GRID)
            entry["bands"][BAND]["evidence_sha256"] = "f" * 64
            approval_file.write_text(json.dumps({"schema": 1, "approvals": [entry]}), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "checksum"):
                load_approvals(approval_file, {PROJECT})

    def checked_read(self, category):
        with tempfile.TemporaryDirectory() as tmp, patch("gee_backend.equivalent_grid", matching_grid):
            a = Approval(KEY, PRODUCT, PROJECT, 13, {
                BAND: {"job_sha256": "b" * 64, "evidence_sha256": "c" * 64, "grid": GRID, "native_grid": PACKED}
            }, "fixture")
            client = FakeClient((PROJECT,), fail=category)
            pool = GeePool({PROJECT: (PROJECT, 1, "standard", 10)}, client_factory=lambda *args, **kw: client)
            provider = GeeScene(pool, a)
            reuse = SimpleNamespace(pack_grid=lambda _: PACKED, unpack_grid=lambda _: NativeGrid())
            reader = FakeMpc()
            with closing(open_write(Path(tmp) / "month.sqlite")) as db:
                db.executescript(MONTH_SCHEMA)
                db.execute("INSERT INTO scene(id,asset,instant,item_id,product,physical,identity,item) "
                           "VALUES (1,'asset','time','item','product','scene','x',X'00')")
                db.commit()
                args = (reuse, reader, BAND, "asset", True, NativeGrid(),
                        {(0, 0), (0, 1)}, {}, {}, lambda: None)
                read_band(Journal(db, 1), *args, provider=provider)
                read_band(Journal(db, 1), *args, provider=provider)
                events = db.execute("SELECT state,code,source FROM attempt WHERE operation='block' ORDER BY id").fetchall()
                evidence = db.execute("SELECT count(*) FROM provider_evidence").fetchone()[0]
            provider.close()
            pool.close()
            return reader.reads, events, evidence, pool.is_paused(PROJECT), client.calls

    def test_gee_success_is_committed_once(self):
        reads, events, count, paused, calls = self.checked_read(None)
        self.assertEqual(reads, 0)
        self.assertEqual(count, 1)
        self.assertEqual(calls, ["inspect", "read"])
        self.assertEqual([event[0] for event in events], ["done"])
        self.assertTrue(events[0][2].startswith("gee:"))
        self.assertFalse(paused)

    def test_network_failure_falls_back_to_mpc_without_disabling_project(self):
        reads, events, count, paused, _ = self.checked_read("network")
        self.assertEqual((reads, count, paused), (1, 0, True))
        self.assertEqual(events, [
            ("fallback", "gee_network", "gee:" + PROJECT), ("done", None, "cog"),
        ])

    def test_network_cooldown_single_probe_backoff_and_resume(self):
        entry = Approval(KEY, PRODUCT, PROJECT, 13, {BAND: {}}, "fixture")
        pool = GeePool({PROJECT: (PROJECT, 4, "standard", 10)}, {KEY: {PROJECT: entry}})
        delay = NETWORK_COOLDOWN_SECONDS
        with patch("gee_backend.monotonic", return_value=100) as clock:
            with pool.request(PROJECT, pixel_read=True):
                with self.assertRaises(WorkerError), pool.request(PROJECT, pixel_read=True):
                    raise WorkerError("initial timeout", "network")
            self.assertIsNone(pool.choose(KEY, PRODUCT, {PROJECT: 0}))
            clock.return_value = 100 + delay
            self.assertEqual(pool.choose(KEY, PRODUCT, {PROJECT: 0}), entry)
            self.assertIsNone(pool.choose(KEY, PRODUCT, {PROJECT: 1}))
            with pool.request(PROJECT, pixel_read=False):
                with self.assertRaises(GeeReadError), pool.request(PROJECT, pixel_read=True):
                    self.fail("A concurrent recovery request was admitted")
            self.assertIsNone(pool.choose(KEY, PRODUCT, {PROJECT: 1}))
            with self.assertRaises(WorkerError), pool.request(PROJECT, pixel_read=True):
                raise WorkerError("probe timed out", "network")
            clock.return_value = 100 + 3 * delay - 1
            self.assertIsNone(pool.choose(KEY, PRODUCT, {PROJECT: 0}))
            clock.return_value += 1
            with pool.request(PROJECT, pixel_read=True):
                self.assertTrue(pool.is_paused(PROJECT))
            self.assertFalse(pool.is_paused(PROJECT))
            self.assertEqual(pool.choose(KEY, PRODUCT, {PROJECT: 3}), entry)

    def test_same_block_routes_to_mpc_after_quota(self):
        reads, events, count, paused, calls = self.checked_read("quota")
        self.assertEqual((reads, count, paused), (1, 0, True))
        self.assertEqual(calls, ["inspect", "read"])
        self.assertEqual(events, [("fallback", "gee_quota", "gee:" + PROJECT), ("done", None, "cog")])


if __name__ == "__main__":
    unittest.main()

