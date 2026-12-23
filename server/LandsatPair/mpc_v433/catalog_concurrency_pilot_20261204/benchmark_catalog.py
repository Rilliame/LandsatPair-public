"""Compare MPC STAC directory prefetch at 8 and 16 workers on real request partitions."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing
import hashlib
import json
from pathlib import Path
from random import Random
import runpy
import sqlite3
from tempfile import TemporaryDirectory
from threading import Lock, local
from time import perf_counter
from types import SimpleNamespace
import zlib

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
BUNDLE = HERE.parent / "landsat_mpc_v433_complete.py"
ENV = runpy.run_path(str(BUNDLE), run_name="mpc_catalog_benchmark")
import landsat_mpc_pipeline as mpc
from landsat_mpc_optimized_io import Catalog

mpc.load_backend()
mpc.progress = lambda *_args, **_kwargs: None
WIDTH = mpc.INDEX_TILE_DEGREES
SOURCE_FILE = ENV["V32"] / "catalog.sqlite"
BASE_RETRY = mpc.Retry
COLD_PER_QUEUE = 20


def key_for(address):
    x, y, month = address
    return f"{mpc.PIPELINE_VERSION}/{mpc.COLLECTION}/{WIDTH}/{x}/{y}/{month:%Y-%m}"


def sample_cohorts(cached):
    rng = Random(43316)
    reserved = set()
    cohorts = []
    options = (*mpc.REQUIRED_INPUT, "sample_timestamp_utc", "date_precision", "coordinate_crs", "sample_phase")
    indexes = {}
    for queue in ENV["QUEUES"]:
        paths = sorted((ENV["REQUESTS"] / queue).glob("source-*.parquet"))
        rng.shuffle(paths)
        indexes[queue] = iter(paths)
    for _ in range(2):
        addresses = set()
        cold = set()
        records = []
        record_ids = set()
        queue_counts = {}
        for queue, paths in indexes.items():
            first_count = len(cold)
            for path in paths:
                with closing(pq.ParquetFile(path)) as parquet:
                    columns = [k for k in options if k in parquet.schema_arrow.names]
                    table = next(parquet.iter_batches(batch_size=512, columns=columns), None)
                    if table is None:
                        continue
                    sample = mpc.prepare_observations(table, mpc.SEARCH_DAYS, set())
                rng.shuffle(sample)
                accepted = 0
                for row in sample:
                    if row["record_id"] in record_ids:
                        continue
                    needed = set(mpc.tile_months(row, WIDTH))
                    uncached = {a for a in needed if key_for(a) not in cached}
                    if uncached & reserved or not uncached - cold:
                        continue
                    addresses.update(needed)
                    cold.update(uncached)
                    records.append(row)
                    record_ids.add(row["record_id"])
                    accepted += 1
                    if accepted == 4 or len(cold) - first_count >= COLD_PER_QUEUE:
                        break
                if len(cold) - first_count >= COLD_PER_QUEUE:
                    break
            queue_counts[queue] = len(cold) - first_count
            if queue_counts[queue] < COLD_PER_QUEUE:
                raise RuntimeError(f"Too few uncached sample partitions for {queue}")
        reserved.update(cold)
        cohorts.append((records, sorted(cold), sorted(addresses - cold), queue_counts))
    return cohorts


def run_trial(folder, source, cohort, workers):
    records, cold, warm, queue_counts = cohort
    lock = Lock()
    thread_state = local()
    network = Counter()
    failures = Counter()
    states = []
    per_tile_seconds = []
    hashes = {}
    in_flight = 0
    peak = 0

    class MeasuredRetry(BASE_RETRY):
        def increment(self, method=None, url=None, response=None, error=None, **kwargs):
            with lock:
                if response is not None:
                    network[f"http_{response.status}"] += 1
                if error is not None:
                    network[type(error).__name__] += 1
            return super().increment(method, url, response, error, **kwargs)

    def fetch(address):
        nonlocal in_flight, peak
        if not hasattr(thread_state, "catalog"):
            thread_state.catalog = SimpleNamespace(
                width=WIDTH, max_pages=mpc.MAX_INDEX_PAGES, catalog=None, metrics=Counter(),
            )
            with lock:
                states.append(thread_state.catalog)
        state = thread_state.catalog
        start = perf_counter()
        with lock:
            in_flight += 1
            peak = max(peak, in_flight)
        try:
            rows = mpc.SceneIndex.fetch(state, address)
        finally:
            with lock:
                in_flight -= 1
        elapsed = perf_counter() - start
        return rows, elapsed

    with TemporaryDirectory(prefix="stac-", dir=folder) as temp:
        path = Path(temp) / "catalog.sqlite"
        with closing(sqlite3.connect(path)) as db:
            catalog = Catalog(db, WIDTH, mpc.MAX_INDEX_PAGES, False, lazy=True)
            with db:
                for address in warm:
                    key = key_for(address)
                    old = source.execute("SELECT items FROM tiles WHERE key=?", (key,)).fetchone()
                    if old is None:
                        raise RuntimeError("The chosen source cache no longer contains a sampled warm partition")
                    db.execute("INSERT INTO tiles VALUES (?,?)", (key, old[0]))
            started = perf_counter()
            mpc.Retry = MeasuredRetry
            try:
                with ThreadPoolExecutor(max_workers=workers) as pool:
                    futures = {pool.submit(fetch, address): address for address in cold}
                    for future in as_completed(futures):
                        key = key_for(futures[future])
                        try:
                            rows, elapsed = future.result()
                        except Exception as error:
                            failures[type(error).__name__] += 1
                            continue
                        per_tile_seconds.append(elapsed)
                        raw = [mpc.json_text(row) for row in rows]
                        # Canonical ordering for comparison, original ordering for the cache.
                        hashes[key] = hashlib.sha256("\n".join(sorted(raw)).encode("utf-8")).hexdigest()
                        payload = zlib.compress(("[" + ",".join(raw) + "]").encode("utf-8"), 4)
                        with db:
                            db.execute("INSERT INTO tiles VALUES (?,?)", (key, payload))
            finally:
                mpc.Retry = BASE_RETRY
            wall = perf_counter() - started
            metrics = sum((state.metrics for state in states), Counter())
            for state in states:
                http = getattr(state.catalog, "_stac_io", None)
                if getattr(http, "session", None) is not None:
                    http.session.close()
            candidate_hash = None
            candidate_pairs = None
            candidate_seconds = None
            if not failures:
                start = perf_counter()
                args = SimpleNamespace(include_tier2=True, missions=mpc.MISSIONS)
                found, _, _ = catalog.candidates(records, args)
                candidate_seconds = perf_counter() - start
                candidate_pairs = sum(map(len, found.values()))
                candidate_hash = hashlib.sha256(mpc.json_text(found).encode("utf-8")).hexdigest()
    sorted_times = sorted(per_tile_seconds)
    return {
        "workers": workers, "peak_concurrent": peak,
        "cold_partitions": len(cold), "warm_partitions": len(warm), "cold_by_queue": queue_counts,
        "records": len(records), "completed": len(hashes), "failed": sum(failures.values()),
        "errors": dict(failures), "wall_s": round(wall, 3),
        "partition_p95_s": round(sorted_times[(95 * len(sorted_times) + 99) // 100 - 1], 3) if sorted_times else None,
        "pages": metrics["stac_pages"], "retry_events": dict(network),
        "candidate_pairs": candidate_pairs, "candidate_hash": candidate_hash,
        "local_candidate_seconds": round(candidate_seconds, 3) if candidate_seconds is not None else None,
        "catalog_hashes": hashes,
    }


def main():
    report_path = HERE / "results.json"
    if report_path.exists():
        raise FileExistsError(report_path)
    report = {"scope": "Counterbalanced cold-cache comparison; server-side caches and shared network are uncontrolled.",
              "production_cache_read_only": True, "cohorts": []}
    with closing(sqlite3.connect(SOURCE_FILE.as_uri() + "?mode=ro", uri=True, timeout=15)) as source:
        cached = {key for (key,) in source.execute("SELECT key FROM tiles")}
        cohorts = sample_cohorts(cached)
        for number, (cohort, order) in enumerate(zip(cohorts, ((8, 16), (16, 8))), start=1):
            trials = []
            for workers in order:
                print(f"START cohort={number} workers={workers} cold={len(cohort[1])} warm={len(cohort[2])}", flush=True)
                result = run_trial(HERE, source, cohort, workers)
                hashes = result.pop("catalog_hashes")
                trials.append((result, hashes))
                print("TRIAL", json.dumps(result, sort_keys=True), flush=True)
            left, right = trials
            common = left[1].keys() & right[1].keys()
            checked = {
                "cohort": number, "trials": [left[0], right[0]],
                "common_partitions": len(common),
                "catalog_equal": sum(left[1][key] == right[1][key] for key in common),
                "candidate_equal": (left[0]["candidate_hash"] is not None
                                    and left[0]["candidate_hash"] == right[0]["candidate_hash"]),
            }
            report["cohorts"].append(checked)
            mpc.save_json(report_path, report)
            print("COMPARE", json.dumps(checked, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
