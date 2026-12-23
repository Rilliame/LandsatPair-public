"""V3: compatible V2 sparse pixel cache, parallel reads and durable batched writes."""
from concurrent.futures import Future
from contextlib import closing
from dataclasses import replace
from queue import Queue, Empty
from threading import Lock, Thread, local
from time import perf_counter
import json
import sqlite3
import zlib

import landsat_mpc_pipeline as mpc
from landsat_mpc_optimized_io import BandCache, timed
from landsat_mpc_scene_reuse import group_cells, pack_grid


class BatchedBandCache:
    def __init__(self, path, transaction_size=16, flush_seconds=0.05):
        self.path = path
        self.transaction_size = transaction_size
        self.flush_seconds = flush_seconds
        self.queue = Queue()
        self.local = local()
        self.connections = []
        self.lock = Lock()
        with closing(sqlite3.connect(path, timeout=30)) as db:
            BandCache(db)  # Use exactly the existing V2 table schema.
        self.thread = Thread(target=self._writer, name="pixel-cache-writer")
        self.thread.start()

    def _reader(self):
        if not hasattr(self.local, "reader"):
            db = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True,
                                 timeout=30, check_same_thread=False)
            proxy = object.__new__(BandCache)
            proxy.db, proxy.lock = db, Lock()
            self.local.reader = proxy
            with self.lock:
                self.connections.append(db)
        return self.local.reader

    def all_grids(self, key, metrics):
        return self._reader().all_grids(key, metrics)

    def values(self, key, cells, reference, legacy, metrics):
        return self._reader().values(key, cells, reference, legacy, metrics)

    def store(self, key, reference, grids, delta, metrics):
        if not delta:
            return
        # Prepare per-scene payload outside the SQLite writer.
        with timed(metrics, "pixel_cache_prepare_seconds"):
            packed = {band: json.loads(mpc.json_text(pack_grid(grid)))
                      for band, grid in grids.items()}
            blocks = [(address, {label: delta[cell] for label, cell in wanted.items()})
                      for address, wanted in group_cells(
                          delta, replace(reference, blocks=(256, 256))).items()]
        ack = Future()
        with timed(metrics, "pixel_cache_write_seconds"):
            self.queue.put((key, packed, blocks, ack))
            ack.result()  # Never publish a scene before its cache transaction commits.
        metrics["pixel_cache_scene_commits"] += 1

    @staticmethod
    def _merge(db, key, packed, blocks):
        row = db.execute("SELECT grids FROM band_cache_grids WHERE scene_key=?",
                         (key,)).fetchone()
        grids = json.loads(row[0]) if row else {}
        for band, grid in packed.items():
            if grids.setdefault(band, grid) != grid:
                raise RuntimeError(f"Native grid changed: {key}/{band}")
        db.execute("INSERT OR REPLACE INTO band_cache_grids VALUES (?,?)",
                   (key, mpc.json_text(grids)))
        for address, wanted in blocks:
            block = (key, *address)
            row = db.execute("SELECT cells FROM band_cache_cells WHERE scene_key=? "
                             "AND block_row=? AND block_col=?", block).fetchone()
            cached = json.loads(zlib.decompress(row[0])) if row else {}
            for label, bands in wanted.items():
                values = cached.setdefault(label, {})
                for band, value in bands.items():
                    if values.setdefault(band, value) != value:
                        raise RuntimeError(f"Native DN changed: {key}/{label}/{band}")
            payload = zlib.compress(mpc.json_text(cached).encode("utf-8"), 3)
            db.execute("INSERT OR REPLACE INTO band_cache_cells VALUES (?,?,?,?)",
                       (*block, payload))

    def _writer(self):
        db, failure = None, None
        try:
            db = sqlite3.connect(self.path, timeout=30)
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA synchronous=FULL")
        except BaseException as error:
            failure = error
        try:
            while True:
                first = self.queue.get()
                if first is None:
                    return
                jobs = [first]
                deadline = perf_counter() + self.flush_seconds
                closing_requested = False
                while len(jobs) < self.transaction_size:
                    try:
                        item = self.queue.get(timeout=max(0, deadline - perf_counter()))
                    except Empty:
                        break
                    if item is None:
                        closing_requested = True
                        break
                    jobs.append(item)
                if failure is None:
                    try:
                        with db:
                            db.execute("BEGIN IMMEDIATE")
                            for key, packed, blocks, _ in jobs:
                                self._merge(db, key, packed, blocks)
                    except BaseException as error:
                        failure = error
                for _, _, _, ack in jobs:
                    if failure is None:
                        ack.set_result(None)
                    else:
                        ack.set_exception(failure)
                if closing_requested:
                    return
        finally:
            if db is not None:
                db.close()

    def close(self):
        # Call only after all extraction workers have joined.
        self.queue.put(None)
        self.thread.join()
        for db in self.connections:
            db.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
