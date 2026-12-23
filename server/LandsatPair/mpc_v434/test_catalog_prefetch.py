"""Verify concurrent fetches, durable completed partitions and correct resume."""
from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
import runpy
import sqlite3
from tempfile import TemporaryDirectory
from threading import Lock
from time import sleep
from types import SimpleNamespace
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
runpy.run_path(str(HERE / "landsat_mpc_v434_complete.py"), run_name="catalog_fault_test")
import landsat_mpc_pipeline as mpc
from catalog_prefetch import ParallelCatalog


def test_catalog_prefetch():
    mpc.load_backend()
    stamp = datetime(2020, 5, 12, tzinfo=timezone.utc)
    rows = [
        dict(record_id=str(i), longitude=i*5., latitude=30., search_start_utc=stamp,
             search_end_utc_exclusive=stamp+timedelta(days=2))
        for i in range(6)
    ]
    rows.append({**rows[0], "record_id": "duplicate-partition"})
    calls = Counter()
    running = peak = 0
    lock = Lock()
    fail = mpc.tile_months(rows[1], 5)[0]
    def fetch(reader, tile):
        nonlocal running, peak
        with lock:
            running += 1
            peak = max(peak, running)
            calls[tile] += 1
        try:
            sleep(.2)
            if tile == fail and calls[tile] == 1:
                raise TimeoutError("synthetic transport fault")
            reader.metrics["index_downloaded_partitions"] += 1
            return []
        finally:
            with lock:
                running -= 1
    with TemporaryDirectory(prefix="v434_prefetch_") as temp, closing(sqlite3.connect(Path(temp)/"catalog.sqlite")) as db, patch.object(mpc.SceneIndex,"fetch",fetch):
        args = SimpleNamespace(include_tier2=True, missions=mpc.MISSIONS)
        with ParallelCatalog(db, 5, 100, True, workers=16, data_dir=Path(temp), min_free_gib=0) as cat:
            try:
                cat.candidates(rows, args)
            except TimeoutError:
                pass
            else:
                raise AssertionError("Failed partition was treated as successful")
            assert len(calls) == 6 and set(calls.values()) == {1} and peak > 1
            assert db.execute("SELECT count(*) FROM tiles").fetchone() == (5,)
            found, _, _ = cat.candidates(rows, args)
            assert len(found) == 7 and all(v == [] for v in found.values())
            assert calls[fail] == 2 and all(count == 1 for tile,count in calls.items() if tile != fail)
            assert db.execute("SELECT count(*) FROM tiles").fetchone() == (6,)
    print("Parallel prefetch distinct tiles, failed-tile retry, warm cache resume and result parity passed")


if __name__ == "__main__":
    test_catalog_prefetch()
