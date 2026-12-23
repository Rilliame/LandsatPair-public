"""Regression tests for durable block results and catalog states."""
import hashlib
import json
import sqlite3
import tempfile
import unittest
import zlib
from dataclasses import asdict, dataclass
from pathlib import Path
from types import SimpleNamespace

from core import APP_ID, SCOPES, MONTH_SCHEMA, Catalog, CatalogError, open_write
from pixels import Journal, RemoteFailure, read_band


@dataclass
class Grid:
    crs: str = "EPSG:4326"
    transform: tuple = (1, 0, 0, 0, -1, 0)
    height: int = 4
    width: int = 4
    blocks: tuple = (2, 2)


def grid_from(value):
    return Grid(**{**value, "blocks": tuple(value["blocks"]), "transform": tuple(value["transform"])})


class FakeCog:
    def __init__(self):
        self.fail = True
        self.reads = []

    def grid_for(self, href, band):
        return Grid()

    def cells_for(self, href, band, grid, address, cells):
        self.reads.append(address)
        if self.fail and address == (1, 0):
            raise RemoteFailure("http_503", 503)
        return [(y, x, 55, "read") for y, x in cells]


class RecoveryTest(unittest.TestCase):
    def test_resume_only_reads_failed_blocks(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "month.sqlite"
            db = open_write(path)
            db.executescript(MONTH_SCHEMA)
            with db:
                db.execute("INSERT INTO scene VALUES (1,'asset','time','item','product','scene','x',?,?,?,?)",
                           (b"item", "pending", None, None))
            reference = Grid()
            reuse = SimpleNamespace(pack_grid=asdict, unpack_grid=grid_from)
            reader = FakeCog()
            band = "SR_B1"
            # An inherited cell, an uncached cell in its block and a second block with a failure.
            cells = {(0, 0), (0, 1), (2, 0), (4, 0)}
            args = (reuse, reader, band, "asset", True, reference, cells, {band: reference}, {(0, 0): {band: 7}}, lambda: None)
            read_band(Journal(db, 1), *args)
            self.assertEqual(reader.reads, [(0, 0), (1, 0)])
            self.assertEqual(Journal(db, 1).update_scene(), "waiting")
            db.close()

            db = open_write(path)
            with db:
                db.execute("UPDATE work SET next_at=0 WHERE state='retry'")
            reader.fail = False
            read_band(Journal(db, 1), *args)
            self.assertEqual(reader.reads, [(0, 0), (1, 0), (1, 0)])
            self.assertEqual(Journal(db, 1).update_scene(), "complete")
            self.assertEqual(db.execute(
                "SELECT ordinal,state,http_status FROM attempt WHERE operation='block' AND block_row=1 ORDER BY id"
            ).fetchall(), [(1, "retry", 503), (2, "done", None)])
            self.assertEqual(db.execute(
                "SELECT count(*) FROM work WHERE source='legacy'"
            ).fetchone()[0], 2)
            db.close()

    def test_empty_corrupt_and_unplanned_catalog_scopes(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / "scopes.csv").write_text("x,y,month\n5,8,2000-01\n5,8,2000-02\n", encoding="utf-8")
            (root / "run_manifest.json").write_text(json.dumps({
                "state": "complete", "kind": "landsat-mpc-catalog-query", "version": 1,
                "grid_degrees": 5, "window_days": 10, "collection": "landsat-c2-l2",
                "scopes_requested": 2, "inputs": {"scopes": "scopes.csv"},
            }), encoding="utf-8")
            db = sqlite3.connect(root / "catalog.sqlite")
            db.executescript(f"""
               PRAGMA application_id={APP_ID};
               PRAGMA user_version=1;
               CREATE TABLE tiles(key TEXT PRIMARY KEY, items BLOB);
               CREATE TABLE tile_status(key TEXT PRIMARY KEY, state TEXT, item_count INTEGER,
                                        payload_sha256 TEXT, source TEXT, snapshot_id TEXT);
            """)
            keys = [f"{SCOPES}/5/8/2000-{i:02d}" for i in range(1, 4)]
            with db:
                for key, checksum in zip(keys, [hashlib.sha256(b"[]").hexdigest(), "bad"]):
                    db.execute("INSERT INTO tiles VALUES (?,?)", (key, zlib.compress(b"[]")))
                    db.execute("INSERT INTO tile_status VALUES (?,'complete',0,?,'stac',NULL)", (key, checksum))
            db.close()
            catalog = Catalog(root)
            try:
                self.assertEqual(catalog.items(keys[0])[0], [])
                with self.assertRaisesRegex(CatalogError, "checksum"):
                    catalog.items(keys[1])
                with self.assertRaisesRegex(CatalogError, "outside_manifest"):
                    catalog.items(keys[2])
            finally:
                catalog.close()


if __name__ == "__main__":
    unittest.main()

