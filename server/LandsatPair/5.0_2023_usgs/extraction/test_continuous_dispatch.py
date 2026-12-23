"""Coverage for continuous dispatch of both provider pools."""
import sqlite3
import tempfile
import time
import unittest
from collections import Counter
from contextlib import closing, nullcontext
from pathlib import Path
from threading import Barrier, Event, Lock
from types import SimpleNamespace
from unittest.mock import patch

from core import MONTH_SCHEMA
from gee_backend import GeePool
from pixels import run_scenes


PROJECT = "example-gee-project"
MPC = SimpleNamespace(rasterio=SimpleNamespace(Env=lambda **_: nullcontext()), GDAL_CONFIG={})


def product(sensor):
    return f"{sensor}_L2SP_038030_19980301_20200909_02_T1"


class DispatcherTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "month.sqlite"

    def seed(self, sensors, states=None):
        records = [
            (i, f"asset-{i:03d}", "1998-03-01T09:00:00+00:00", f"item-{i:03d}",
             product(sensor), "physical", f"identity-{i}", b"", states[i-1] if states else "pending")
            for i, sensor in enumerate(sensors, 1)
        ]
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript(MONTH_SCHEMA)
            db.execute("INSERT INTO month_setting VALUES ('sealed','true')")
            db.executemany(
                "INSERT INTO scene(id,asset,instant,item_id,product,physical,identity,item,state) "
                "VALUES (?,?,?,?,?,?,?,?,?)", records,
            )

    def run_dispatch(self, fake, mpc=1, gee=1, limit=None, retry=False):
        pool = GeePool({PROJECT: (PROJECT, gee, "highvolume", 30)} if gee else {}, batch=True)
        with patch("pixels.extract_scene", fake):
            return run_scenes(self.path, None, None, None, MPC, None, None, None, mpc,
                              lambda: None, limit, retry=retry, gee_pool=pool)

    def test_each_provider_refills_while_the_other_is_still_running(self):
        for slow, sensors in ((1, ["LT05", "LC08", "LC08"]), (2, ["LT05", "LC08", "LT05"])):
            with self.subTest(slow=slow):
                self.path = Path(self.temp.name) / f"cohort-{slow}.sqlite"
                self.seed(sensors)
                started = Counter()
                lock = Lock()
                both = Barrier(2, timeout=5)
                later = Event()

                def extract(scene, *, provider, **kwargs):
                    with lock:
                        started[scene, provider is not None] += 1
                    if scene <= 2:
                        both.wait()
                    if scene == slow and not later.wait(timeout=5):
                        raise AssertionError("Free provider waited for the other provider")
                    if scene == 3:
                        later.set()
                    return "complete"

                self.assertEqual(self.run_dispatch(extract), 3)
                self.assertEqual(started, {(1, True): 1, (2, False): 1, (3, slow == 2): 1})

    def test_pages_limit_and_committed_scenes_on_resume(self):
        self.seed(["LT05" if i % 2 else "LC08" for i in range(41)])
        active, peaks, calls = Counter(), Counter(), Counter()
        lock = Lock()

        def extract(scene, *, path, provider, **kwargs):
            lane = "gee" if provider else "mpc"
            with lock:
                calls[scene] += 1
                active[lane] += 1
                peaks[lane] = max(peaks[lane], active[lane])
            time.sleep(0.01)
            with closing(sqlite3.connect(path, timeout=5)) as db, db:
                db.execute("UPDATE scene SET state='complete' WHERE id=?", (scene,))
            with lock:
                active[lane] -= 1
            return "complete"

        self.assertEqual(self.run_dispatch(extract, mpc=4, gee=4, limit=17), 17)
        self.assertEqual(calls, dict.fromkeys(range(1, 18), 1))
        self.assertEqual(self.run_dispatch(extract, mpc=4, gee=4), 24)
        self.assertEqual(calls, dict.fromkeys(range(1, 42), 1))
        self.assertLessEqual(peaks["mpc"], 4)
        self.assertLessEqual(peaks["gee"], 4)
        self.assertGreater(peaks["gee"], 0)

    def test_retry_only_dispatches_due_work(self):
        self.seed(["LC08"] * 4, ["waiting", "waiting", "review", "pending"])
        now = time.time()
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executemany(
                "INSERT INTO work(scene_id,band,operation,block_row,block_col,state,attempts,next_at) "
                "VALUES (?,'QA_PIXEL','block',0,0,'retry',1,?)",
                [(1, now-10), (2, now+3600), (3, now-10), (4, now-10)],
            )
        seen = []

        def extract(scene, **kwargs):
            seen.append(scene)
            return "complete"

        self.assertEqual(self.run_dispatch(extract, gee=0, retry=True), 2)
        self.assertEqual(seen, [1, 3])


if __name__ == "__main__":
    unittest.main()
