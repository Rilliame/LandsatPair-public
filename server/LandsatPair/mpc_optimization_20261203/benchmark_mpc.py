"""Reproduce the isolated MPC configuration and accuracy comparison."""

import argparse
from collections import Counter
from contextlib import closing, contextmanager, redirect_stdout
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import sys
from time import perf_counter, sleep
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

PROJECT = Path(__file__).resolve().parents[1]
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT))
import landsat_mpc_pipeline as mpc
import landsat_mpc_optimized as opt


def psutil_module():
    try:
        import psutil
    except ModuleNotFoundError:
        # This workstation's matching venv and monitoring runtime use the same Python ABI.
        import site
        site.addsitedir(str(Path(sys.base_prefix) / "Lib" / "site-packages"))
        import psutil
    return psutil


def fixture(destination, real_only=False):
    destination.mkdir(parents=True, exist_ok=True)
    path = destination / "observations.parquet"
    catalog = destination / "catalog.sqlite"
    previous = PROJECT / "mpc_scene_reuse_live_trial_20261201"
    sparse = pq.read_table(PROJECT / "switched_node_speed_test_20261201" / "observations.parquet")
    if real_only:
        shutil.copyfile(PROJECT / "switched_node_speed_test_20261201" / "observations.parquet", path)
        shutil.copyfile(previous / "catalog.sqlite", catalog)
        return path, catalog
    overlap_root = PROJECT / "mpc_group_gee_test_20261201"
    overlap = pq.read_table(overlap_root / "observations.parquet")
    fields = ("record_id", "longitude", "latitude", "date_label")
    compressed = [64 + i * 112 for i in range(24)] + [2048 + 64 + i * 74 for i in range(24)]
    pq.write_table(pa.concat_tables([sparse.select(fields), overlap.select(fields).take(compressed)]), path)
    shutil.copyfile(previous / "catalog.sqlite", catalog)
    with closing(sqlite3.connect(catalog)) as conn, conn, closing(sqlite3.connect(overlap_root / "catalog.sqlite")) as extra:
        conn.executemany("INSERT OR IGNORE INTO tiles VALUES (?,?)", extra.execute("SELECT key,items FROM tiles"))
    return path, catalog


def fault_fixture(root):
    import zlib
    mpc.load_backend()
    root.mkdir()
    metadata = json.loads(zlib.decompress((HERE / "public_faults.zlib").read_bytes()))
    source = PROJECT / "hourly_tables_20261202" / "requests" / "ph_alk" / "source-1.parquet"
    with closing(pq.ParquetFile(source)) as reader:
        table = pa.Table.from_batches([next(reader.iter_batches(batch_size=4096))])
    indices = sorted({entry["source_row_0"] for entry in metadata})
    table = table.select(["record_id", "longitude", "latitude", "date_label"]).take(indices)
    path, catalog = root / "observations.parquet", root / "catalog.sqlite"
    pq.write_table(table, path)
    rows = mpc.prepare_observations(table, 10, set())
    indexed = {}
    for row in rows:
        for x, y, month in mpc.tile_months(row, 5):
            key = f"{mpc.PIPELINE_VERSION}/{mpc.COLLECTION}/5/{x}/{y}/{month:%Y-%m}"
            indexed[key] = [entry["stac"] for entry in metadata
                            if entry["stac"]["properties"]["datetime"][:7] == key[-7:]]
    with closing(sqlite3.connect(catalog)) as db, db:
        mpc.SceneIndex(db, 5, 99, False)
        db.executemany("INSERT INTO tiles VALUES (?,?)", [(key, zlib.compress(mpc.json_text(items).encode()))
                                                         for key, items in indexed.items()])
    mpc.save_json(root / "sample_provenance.json",
                  {"source": str(source), "source_rows_one_based": [i + 1 for i in indices],
                   "product_ids": [item["product"] for item in metadata], "catalog_support": "target products only"})
    return path, catalog


class ReplayRaster(opt.RasterAccess):
    """Latency-controlled adapter. Uses real STAC geometry and deterministic substitute DN."""

    metadata = {}

    @contextmanager
    def reader(self, href, band, metrics):
        from landsat_mpc_optimized_io import BandFailure, timed
        from requests import HTTPError, Response
        import numpy as np

        product = url_product(href)
        self.touched = getattr(self, "touched", Counter())
        expected = self.metadata[product]
        code = int(sha256(product.encode()).hexdigest()[:6], 16)
        with timed(metrics, "sas_sign_seconds"), self.sign_lock:
            if not self.tokens:
                with timed(metrics, "sas_request_seconds"):
                    sleep(0.012)
                    metrics["sas_requests"] += 1
                self.tokens["replay"] = True
            else:
                metrics["sas_token_hits"] += 1
        with timed(metrics, "cog_open_seconds"):
            metrics["cog_open_attempts"] += 1
            sleep(0.008)
            if code % 7 == 0 and band in mpc.ST:
                response = Response()
                response.status_code = 404
                raise BandFailure(band, "open", HTTPError("fixture status 404", response=response))
        metrics["cog_opens"] += 1

        class Reader:
            crs, transform, height, width = expected
            block_shapes, nodata = [(256, 256)], None

            def block_window(self, _, block_y, block_x):
                return mpc.rasterio.windows.Window(block_x * 256, block_y * 256,
                                                    min(256, self.width - block_x * 256),
                                                    min(256, self.height - block_y * 256))

            def read(self, _, window, masked):
                sleep(0.013)
                self_key = (href, window.row_off, window.col_off)
                if code % 19 == 0 and band == "QA_PIXEL" and not adapter.touched[self_key]:
                    adapter.touched[self_key] += 1
                    raise mpc.RasterioIOError("fixture timed out")
                value = 128 if band == "QA_PIXEL" else 0 if band in mpc.QA else 17000 + code % 1000
                return np.full((int(window.height), int(window.width)), value, dtype="uint16")

        adapter = self
        yield Reader()


def url_product(href):
    return re.search(r"(L[A-Z]\d\d_L2\w+_\d+_\d+_\d+_\d+_T\d)_", href)[1]


def install_replay_catalog(catalog):
    import zlib
    with closing(sqlite3.connect(catalog)) as conn:
        for payload, in conn.execute("SELECT items FROM tiles"):
            for item in json.loads(zlib.decompress(payload)):
                try:
                    manifest = item["properties"]
                    expected = (mpc.rasterio.crs.CRS.from_epsg(manifest["proj:epsg"]),
                                mpc.rasterio.Affine(*manifest["proj:transform"][:6]), *manifest["proj:shape"])
                    for asset in item["assets"].values():
                        if re.search(r"_SR_B\d\.TIF$", asset["href"], re.I):
                            ReplayRaster.metadata[url_product(asset["href"])] = expected
                            break
                except (KeyError, TypeError):
                    continue


def artifacts(output):
    products, failures, raw_nonnull, spatial = Counter(), Counter(), Counter(), Counter()
    identities, pixels, failed_cells = [], [], set()
    for batch in sorted((output / "batches").glob("batch_*")):
        pair_table = pq.read_table(batch / "candidate_scenes.parquet")
        identities.extend(pair_table["pair_id"].to_pylist())
        for raw in pair_table.select(["spacecraft", "product_id", "acquisition_utc"]).to_pylist():
            products[(raw["spacecraft"], raw["product_id"], raw["acquisition_utc"].year)] += 1
        table = pq.read_table(batch / "native_pixels.parquet")
        pixels.extend(table.select(["pixel_id", "row", "col", *opt.RAW_COLUMNS.values()]).to_pylist())
        for column in opt.RAW_COLUMNS.values():
            raw_nonnull[column] += table.num_rows - table[column].null_count
        spatial["unresolved_grid_rows"] += table["row"].null_count
        issues = batch / opt.ISSUES
        if issues.exists():
            for line in issues.read_text(encoding="utf-8").splitlines():
                entry = json.loads(line)
                error = entry["error"]
                failures[error["reason"]] += 1
                if error["operation"] is not None:
                    failed_cells.update((error["band"], px) for pair in entry["pairs"] for px in pair["pixel_ids"])
    assert len(set(identities)) == len(identities)
    assert len({p["pixel_id"] for p in pixels}) == len(pixels)
    coverage = {"raw_nonnull": dict(raw_nonnull), "footprint_rows": dict(spatial),
                "band_issue_entries": dict(failures), "failed_pixel_band_values": len(failed_cells),
                "missions": sorted({key[0] for key in products}), "years": sorted({key[2] for key in products}),
                "distinct_products": len(products),
                "pairs_sha256": sha256(mpc.json_text(sorted(identities)).encode()).hexdigest(),
                "values_sha256": sha256(mpc.json_text(sorted(pixels, key=lambda px: px["pixel_id"])).encode()).hexdigest()}
    return coverage


def child(config):
    payload = json.loads(config.read_text(encoding="utf-8"))
    argv = payload["argv"]
    mpc.load_backend()
    if payload["replay"]:
        install_replay_catalog(Path(argv[argv.index("--index") + 1]))
    sys.argv = ["landsat_mpc_optimized.py", *argv]
    full_scene = opt.scene

    def anchor_only(key, job, records, args, reader, cache, targets=None):
        anchor = next(band for band in mpc.SR if band in job.bands)
        return full_scene(key, job, records, args, reader, cache, {anchor})

    with (patch.object(opt, "RasterAccess", ReplayRaster if payload["replay"] else opt.RasterAccess),
          patch.object(opt, "scene", anchor_only if payload.get("anchor_only") else full_scene)):
        opt.main()
    process = psutil_module().Process()
    resident = process.memory_info()
    usage = process.io_counters()
    mpc.save_json(config.with_suffix(".resources.json"),
                  {"peak_rss_bytes": getattr(resident, "peak_wset", resident.rss),
                   "process_io_read_counter": usage.read_bytes, "process_io_write_counter": usage.write_bytes})


def run_case(root, name, path, catalog, cache, *, group, workers, batch, replay=False, anchor_only=False, extra=()):
    psutil = psutil_module()
    output = root / name
    config = root / f"{name}.json"
    settings = {"group": group, "workers": workers, "batch": batch, "replay": replay,
                "anchor_only": anchor_only, "extra": list(map(str, extra))}
    argv = ["--input", str(path), "--output", str(output), "--index", str(catalog), "--pixel-cache", str(cache),
            "--group-batches", str(group), "--workers", str(workers), "--attempts", "2",
            "--batch-size", str(batch), "--cache-mb", "128", *map(str, extra)]
    mpc.save_json(config, {"argv": argv, "replay": replay, "anchor_only": anchor_only})
    started = perf_counter()
    with (root / f"{name}.log").open("w", encoding="utf-8") as log:
        net0 = psutil.net_io_counters()
        process = subprocess.Popen([sys.executable, str(Path(__file__).resolve()), "child", str(config)],
                                   stdout=log, stderr=subprocess.STDOUT,
                                   env={**os.environ, "PYTHONIOENCODING": "utf-8"})
        monitor = psutil.Process(process.pid)
        peak_rss = disk_read = disk_write = 0
        cpu = 0
        while process.poll() is None:
            try:
                for worker in [monitor, *monitor.children(recursive=True)]:
                    with worker.oneshot():
                        peak_rss = max(peak_rss, worker.memory_info().rss)
                        usage = worker.cpu_times()
                        cpu = max(cpu, usage.user + usage.system)
                        io = worker.io_counters()
                        disk_read, disk_write = max(disk_read, io.read_bytes), max(disk_write, io.write_bytes)
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass
            sleep(0.1)
        net1 = psutil.net_io_counters()
    wall = perf_counter() - started
    summary = {"case": name, "settings": settings, "exit": process.returncode, "wall_external_s": wall,
               "peak_rss_bytes": peak_rss, "sampled_cpu_s": cpu, "process_io_read_counter": disk_read,
               "process_io_write_counter": disk_write, "host_network_rx_bytes": net1.bytes_recv - net0.bytes_recv,
               "host_network_tx_bytes": net1.bytes_sent - net0.bytes_sent}
    measured = config.with_suffix(".resources.json")
    if measured.exists():
        summary.update(json.loads(measured.read_text(encoding="utf-8")))
    if process.returncode == 0:
        summary.update(json.loads((output / "run_summary.json").read_text(encoding="utf-8")))
        summary.update(artifacts(output))
        summary["output_bytes"] = sum(f.stat().st_size for f in output.rglob("*") if f.is_file())
        summary["pixel_cache_bytes"] = sum(f.stat().st_size for f in cache.parent.glob(f"{cache.name}*"))
        summary["pairs_per_second"] = summary["rows"].get("candidate_scenes", 0) / summary["wall_seconds"]
    mpc.save_json(root / f"{name}_metrics.json", summary)
    print(name, process.returncode, round(wall, 2), summary.get("rows", {}), flush=True)
    if process.returncode:
        raise RuntimeError(f"Benchmark {name} failed; see {root}/{name}.log")
    return summary


def benchmark(mode, root):
    if root.exists():
        raise ValueError(f"Use a fresh benchmark directory: {root}")
    path, catalog = fault_fixture(root) if mode == "faults" else fixture(root, real_only=mode in ("live", "sweep"))
    if mode == "faults":
        full = run_case(root, "faults_integrated", path, catalog, root / "integrated.sqlite",
                        group=2, workers=12, batch=1)
        split = root / "split.sqlite"
        primary = run_case(root, "faults_primary", path, catalog, split, group=2, workers=12, batch=1,
                           extra=("--bands", "primary"))
        repair = run_case(root, "faults_repair", path, catalog, split, group=2, workers=12, batch=1,
                          extra=("--repair-from", root / "faults_primary"))
        import landsat_mpc_postprocess as post
        post.postprocess(root / "faults_primary", [root / "faults_repair"], root / "repaired")
        repaired = artifacts(root / "repaired")
        mpc.save_json(root / "repaired_comparison.json",
                      {"repaired": repaired, "same_pair_ids": repaired["pairs_sha256"] == full["pairs_sha256"],
                       "same_raw_values_this_run": repaired["values_sha256"] == full["values_sha256"]})
        summaries = [full, primary, repair]
    elif mode == "sweep":
        summaries = [run_case(root, f"anchor_w{workers}", path, catalog, root / f"anchor_w{workers}.sqlite",
                              group=8, workers=workers, batch=2, anchor_only=True, extra=("--lazy-catalog",))
                     for workers in (12, 24, 48)]
    elif mode == "live":
        cache = root / "pixels.sqlite"
        summaries = [run_case(root, name, path, catalog, cache, group=4, workers=12, batch=2)
                     for name in ("real_cold", "real_warm")]
    else:
        summaries = []
        for group in (() if mode == "variants" else (2, 4, 8)):
            for workers in (12, 24, 48):
                cache = root / f"g{group}_w{workers}.sqlite"
                for phase in ("cold", "warm"):
                    summaries.append(run_case(root, f"g{group}_w{workers}_{phase}", path, catalog, cache,
                                              group=group, workers=workers, batch=4, replay=True,
                                              extra=("--attempts", "1") if phase == "warm" else ()))
        integration = (summaries[6] if summaries else
                       run_case(root, "integrated", path, catalog, root / "g4_w12.sqlite",
                                group=4, workers=12, batch=4, replay=True))
        if not summaries:
            summaries.append(integration)
        shared = root / "primary.sqlite"
        summaries.append(run_case(root, "primary", path, catalog, shared,
                                  group=4, workers=12, batch=4, replay=True, extra=("--bands", "primary")))
        summaries.append(run_case(root, "repair_temperature", path, catalog, shared,
                                  group=4, workers=12, batch=4, replay=True,
                                  extra=("--repair-from", root / "primary", "--repair-band", "ST_B6", "ST_B10", "ST_QA")))
        summaries.append(run_case(root, "derive_later", path, catalog, root / "g4_w12.sqlite",
                                  group=4, workers=12, batch=4, replay=True, extra=("--derive", "later")))
        import landsat_mpc_postprocess as post
        mpc.load_backend()
        with (root / "postprocess.log").open("w", encoding="utf-8") as log, redirect_stdout(log):
            post.postprocess(root / "primary", [root / "repair_temperature"], root / "repaired")
            post.postprocess(root / "derive_later", [], root / "derived")
        # Temporary QA failures on the replay warm runs are resolved by the cold pass.
        compare = [integration, artifacts(root / "repaired"), artifacts(root / "derived")]
        assert len({row["pairs_sha256"] for row in compare}) == 1
        assert len({row["values_sha256"] for row in compare}) == 1
    mpc.save_json(root / "benchmark_summary.json", {"mode": mode, "input_sha256": mpc.file_sha256(path),
                                                    "configurations": summaries})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("live", "sweep", "replay", "variants", "faults", "child"))
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.mode == "child":
        child(args.output)
    else:
        benchmark(args.mode, args.output.resolve())
