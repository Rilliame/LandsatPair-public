"""Bounded STAC prefetch with one Catalog database writer."""
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from collections import Counter
from itertools import islice
from threading import Lock, local
from time import perf_counter
from types import SimpleNamespace
import zlib

import landsat_mpc_pipeline as mpc
from landsat_mpc_optimized_io import Catalog
from storage_v42 import require_space


class ParallelCatalog(Catalog):
    def __init__(self, db, width, max_pages, allow_fetch, *, workers, data_dir, min_free_gib):
        super().__init__(db, width, max_pages, allow_fetch, lazy=True)
        self.workers = workers
        self.data_dir = data_dir
        self.min_free_gib = min_free_gib
        self._threads = local()
        self._clients = []
        self._clients_lock = Lock()
        self._pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="mpc-catalog")

    def __enter__(self):
        return self

    def __exit__(self, *_exception):
        self._pool.shutdown(wait=True, cancel_futures=True)
        for reader in self._clients:
            transport = getattr(reader.catalog, "_stac_io", None)
            if getattr(transport, "session", None) is not None:
                transport.session.close()

    def candidates(self, records, args):
        if self.allow_fetch:
            addresses = dict.fromkeys(address for row in records for address in mpc.tile_months(row, self.width))
            self._prefetch(addresses)
        return super().candidates(records, args)

    def _missing(self, addresses):
        keys = {
            f"{mpc.PIPELINE_VERSION}/{mpc.COLLECTION}/{self.width}/{x}/{y}/{month:%Y-%m}": (x, y, month)
            for x, y, month in addresses
        }
        remaining = iter(keys)
        while chunk := list(islice(remaining, 500)):
            placeholders = ",".join("?" for _ in chunk)
            cached = {key for (key,) in self.db.execute(
                f"SELECT key FROM tiles WHERE key IN ({placeholders})", chunk,
            )}
            for key in chunk:
                if key not in cached:
                    yield key, keys[key]

    def _fetch_partition(self, address):
        if not hasattr(self._threads, "reader"):
            reader = SimpleNamespace(catalog=None, width=self.width, max_pages=self.max_pages)
            self._threads.reader = reader
            with self._clients_lock:
                self._clients.append(reader)
        reader = self._threads.reader
        reader.metrics = Counter()
        start = perf_counter()
        raw = mpc.SceneIndex.fetch(reader, address)
        reader.metrics["stac_query_seconds"] += perf_counter() - start
        return zlib.compress(mpc.json_text(raw).encode("utf-8"), 4), reader.metrics

    def _prefetch(self, addresses):
        remaining = iter(self._missing(addresses))
        pending = {
            self._pool.submit(self._fetch_partition, address): key
            for key, address in islice(remaining, self.workers)
        }
        if not pending:
            return
        started = perf_counter()
        error = None
        try:
            while pending:
                done, _ = wait(pending, return_when=FIRST_COMPLETED)
                for future in done:
                    key = pending.pop(future)
                    try:
                        payload, metrics = future.result()
                    except Exception as exc:
                        # Commit other complete partitions and stop submitting work.
                        if error is None:
                            error = exc
                        self.metrics["stac_prefetch_failures"] += 1
                        continue
                    require_space(self.data_dir, self.min_free_gib, len(payload) + 4 * 1024**2)
                    with self.db:
                        self.db.execute("INSERT OR IGNORE INTO tiles VALUES (?,?)", (key, payload))
                    self.metrics.update(metrics)
                    self.metrics["stac_prefetched_partitions"] += 1
                if error is None:
                    for key, address in islice(remaining, self.workers - len(pending)):
                        pending[self._pool.submit(self._fetch_partition, address)] = key
            if error is not None:
                raise error
        finally:
            self.metrics["stac_prefetch_wall_seconds"] += perf_counter() - started
