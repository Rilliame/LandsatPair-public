"""Prepared GEE alternative to MPC V2. No cloud request without --execute."""
from __future__ import annotations

import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter, sleep
import json
import os
import sqlite3
import threading

import pyarrow as pa
import landsat_mpc_pipeline as mpc
import landsat_mpc_scene_reuse as legacy
import landsat_mpc_optimized as optimized

ROOT = Path(__file__).resolve().parent
REQUESTS = ROOT / "hourly_tables_20261202" / "hourly_tables_20261202" / "requests"
OUTPUT = ROOT / "gee_prepared_outputs"
MISSIONS = ("LT04", "LT05", "LE07", "LC08", "LC09")
NULL_DN = -99999
VERSION = 1
ee = None


class Checkpoint:
    """Separate, transactional cache for complete GEE responses only."""
    def __init__(self, db, cache_mb):
        self.db = db
        self.lock = threading.Lock()
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=FULL")
        db.execute(f"PRAGMA cache_size={-1024 * cache_mb}")
        db.execute("CREATE TABLE IF NOT EXISTS responses (key TEXT PRIMARY KEY, payload TEXT NOT NULL)")
        db.commit()

    def get(self, key, call, attempts):
        with self.lock:
            hit = self.db.execute("SELECT payload FROM responses WHERE key=?", (key,)).fetchone()
        if hit:
            return json.loads(hit[0])
        for attempt in range(attempts):
            try:
                value = call()
                break
            except Exception:
                if attempt + 1 == attempts:
                    raise
                sleep(2 ** attempt)
        payload = mpc.json_text(value)
        with self.lock, self.db:
            self.db.execute("INSERT OR IGNORE INTO responses VALUES (?,?)", (key, payload))
        return value


def compute(fc):
    """Paginated interactive GEE table computation; keep only properties."""
    out, token = [], None
    while True:
        request = {"expression": fc, "pageSize": 1000}
        if token:
            request["pageToken"] = token
        result = ee.data.computeFeatures(request)
        out.extend(f.get("properties", {}) for f in result.get("features", []))
        token = result.get("nextPageToken")
        if not token:
            return out


def catalog(args, records):
    """One server-side spatial and temporal join per bounded query shard."""
    features = [
        ee.Feature(ee.Geometry.Point([r["longitude"], r["latitude"]]), {
            "query_id": r["query_id"],
            "start_ms": int(r["search_start_utc"].timestamp() * 1000),
            "end_ms": int(r["search_end_utc_exclusive"].timestamp() * 1000),
        }) for r in records
    ]
    points = ee.FeatureCollection(features)
    start = min(r["search_start_utc"] for r in records)
    end = max(r["search_end_utc_exclusive"] for r in records)
    images = ee.ImageCollection([])
    for mission in args.missions:
        for tier in ("T1", "T2") if args.include_tier2 else ("T1",):
            cid = f"LANDSAT/{mission}/C02/{tier}_L2"
            def tagged(image, collection_id=cid):
                return image.set("gee_asset", ee.String(collection_id).cat("/").cat(
                    ee.String(image.get("system:index"))))
            collection = (ee.ImageCollection(cid).filterDate(start.isoformat(), end.isoformat())
                          .filterBounds(points.geometry()).map(tagged))
            images = images.merge(collection)
    condition = ee.Filter.And(
        ee.Filter.intersects(leftField=".geo", rightField=".geo", maxError=1),
        ee.Filter.lessThanOrEquals(leftField="start_ms", rightField="system:time_start"),
        ee.Filter.greaterThan(leftField="end_ms", rightField="system:time_start"),
    )
    joined = ee.Join.inner().apply(points, images, condition)
    def compact(match):
        point = ee.Feature(match.get("primary"))
        image = ee.Image(match.get("secondary"))
        return ee.Feature(None, {"query_id": point.get("query_id"),
                                 "asset": image.get("gee_asset")})
    return compute(ee.FeatureCollection(joined).map(compact))


def discover(args, records, cache):
    found = {r["record_id"]: [] for r in records}
    by_query = defaultdict(list)
    for r in records:
        if r["search_start_utc"] is None:
            continue
        key = (r["longitude"], r["latitude"], r["search_start_utc"].isoformat(),
               r["search_end_utc_exclusive"].isoformat())
        by_query[key].append(r)
    keys = sorted(by_query, key=lambda k: (int(k[0] // 5), int(k[1] // 5), k[2], k[0], k[1]))
    for first in range(0, len(keys), args.query_chunk):
        chunk = keys[first:first + args.query_chunk]
        query = [dict(by_query[k][0], query_id=str(i)) for i, k in enumerate(chunk)]
        key = mpc.stable_id("catalog", VERSION, args.snapshot, args.missions,
                            args.include_tier2, chunk)
        matches = cache.get(key, lambda: catalog(args, query), args.attempts)
        for item in matches:
            for r in by_query[chunk[int(item["query_id"])]]:
                found[r["record_id"]].append(item["asset"])
    return found


def scene_info(asset, args, cache):
    key = mpc.stable_id("metadata", VERSION, args.snapshot, asset)
    return cache.get(key, lambda: ee.Image(asset).getInfo(), args.attempts)


def metadata(asset, info):
    props = info["properties"]
    available = {b["id"]: b for b in info["bands"] if b["id"] in mpc.SAMPLE_BANDS}
    anchor = next(b for b in mpc.SR if b in available)
    ref = available[anchor]
    # GEE metadata must explicitly expose the native grid. Never invent an affine.
    crs, affine = ref["crs"], ref["crs_transform"]
    dims = ref.get("dimensions", [0, 0])
    aligned = [b for b, meta in available.items()
               if meta.get("crs") == crs and meta.get("crs_transform") == affine]
    raw = {"gee_asset": asset, "gee_version": info.get("version"),
           "available_bands": sorted(available), "properties": {
               k: props.get(k) for k in ("LANDSAT_PRODUCT_ID", "LANDSAT_SCENE_ID",
                   "SPACECRAFT_ID", "SENSOR_ID", "COLLECTION_CATEGORY",
                   "PROCESSING_LEVEL", "system:time_start", "WRS_PATH", "WRS_ROW")}}
    if not props.get("LANDSAT_PRODUCT_ID") or not props.get("system:time_start"):
        raise ValueError(f"Required GEE product metadata missing: {asset}")
    grid = mpc.BandGrid(mpc.rasterio.crs.CRS.from_user_input(crs),
                       mpc.rasterio.Affine(*affine), int(dims[1]), int(dims[0]), (256, 256), False)
    return (raw, props, {"crs": crs, "crs_transform": affine}, aligned), grid, available


def sample_cells(asset, grid, bands, cells, version):
    """Sample all aligned bands at explicitly computed native pixel centers."""
    image = ee.Image(asset)
    projection = ee.Projection(grid.crs.to_string(), list(grid.transform)[:6])
    stack = image.select(bands).toInt32().unmask(NULL_DN, sameFootprint=False)
    stack = stack.addBands(ee.Image.pixelCoordinates(projection).rename(["gee_col", "gee_row"]))
    features = []
    for row, col in cells:
        x, y = grid.transform * (col + 0.5, row + 0.5)
        features.append(ee.Feature(ee.Geometry.Point([x, y], grid.crs.to_string()),
                                  {"cell": f"{row}:{col}"}))
    sampled = stack.sampleRegions(collection=ee.FeatureCollection(features),
                                  properties=["cell"], projection=projection,
                                  tileScale=4, geometries=False)
    rows = compute(sampled)
    expected = {f"{r}:{c}" for r, c in cells}
    if len(rows) != len(expected) or {x.get("cell") for x in rows} != expected:
        raise RuntimeError(f"GEE returned incomplete or duplicate native cells: {asset}")
    for row in rows:
        r, c = map(int, row["cell"].split(":"))
        if row.get("gee_col") != c or row.get("gee_row") != r:
            raise RuntimeError(f"GEE native pixel index differs: {asset} {row['cell']}")
        for band in bands:
            if band not in row:
                raise RuntimeError(f"GEE response omitted {band}: {asset}")
    return rows


def extract_scene(asset, pairs, records, info, args, cache):
    meta, grid, available = metadata(asset, info)
    raw, _, _, bands = meta
    slots, _, centers = mpc.scene_slots(grid, pairs, records, args.size)
    values = {}
    cells = sorted(centers)
    for first in range(0, len(cells), args.pixel_chunk):
        chunk = cells[first:first + args.pixel_chunk]
        key = mpc.stable_id("cells", VERSION, args.snapshot, asset,
                            raw["gee_version"], grid.crs.to_string(),
                            list(grid.transform)[:6], bands, chunk)
        result = cache.get(key, lambda: sample_cells(asset, grid, bands, chunk,
                                                    raw["gee_version"]), args.attempts)
        for r in result:
            coord = tuple(map(int, r["cell"].split(":")))
            values[coord] = {b: None if r[b] == NULL_DN else int(r[b]) for b in bands}
    output, issues = {}, []
    for pair in pairs:
        pair.update(grid_crs=grid.crs.to_string(), grid_transform=list(grid.transform)[:6],
                    bands=bands, unaligned_bands=sorted(set(available) - set(bands)))
        output[pair["pair_id"]] = [
            optimized.raw_pixel(slot, pair, values[slot["row"], slot["col"]], True)
            for slot in slots[pair["pair_id"]]
        ]
    for band in mpc.SAMPLE_BANDS:
        # Sensor-specific absent bands are not called errors; record only advertised but
        # incompatible grids, and masked cells remain distinguishable in raw output.
        if band in available and band not in bands:
            issues.append({"product_id": pairs[0]["product_id"], "asset_id": asset,
                           "error": optimized.reason(band, "unaligned_native_grid"),
                           "pairs": [{"record_id": p["record_id"], "pair_id": p["pair_id"],
                                      "pixel_ids": [x["pixel_id"] for x in output[p["pair_id"]]]}
                                     for p in pairs]})
    return output, issues


def plan(table, locator, target, run_id, duplicates, args, cache):
    started = perf_counter()
    if "sample_timestamp_utc" not in table.column_names:
        table = table.append_column("sample_timestamp_utc", pa.nulls(table.num_rows, mpc.STAMP))
    records = mpc.prepare_observations(table, args.search_days, duplicates)
    anomalies = mpc.anomalies_table(table, records, Path(locator["file"]),
                                    locator["first_row"], range(len(records)))
    keep = [i for i, r in enumerate(records) if r["has_unique_id"]]
    table = table.take(pa.array(keep, type=mpc.INT))
    records = [records[i] for i in keep]
    found = discover(args, records, cache)
    assets = sorted({a for hits in found.values() for a in hits})
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        infos = dict(zip(assets, pool.map(lambda a: scene_info(a, args, cache), assets)))
    meta = {asset: metadata(asset, info)[0] for asset, info in infos.items()}
    pairs = mpc.make_pairs([r for r in records if r["search_start_utc"] is not None], found, meta)
    for pair in pairs:
        pair["match_backend"] = "gee"
    manifest = {"batch": target.name, "run_id": run_id, "backend": "Google Earth Engine",
                "extractor": "gee_prepared", "source": locator, "neighborhood_size": args.size,
                "discovery_seconds": perf_counter() - started}
    return legacy.Batch(target, table, records, pairs, infos, anomalies, manifest, started)


def extract_group(group, args, cache):
    jobs, records, by_batch = defaultdict(list), {}, defaultdict(list)
    infos = {}
    for batch in group:
        records.update({r["record_id"]: r for r in batch.records})
        infos.update(batch.assets)
        for pair in batch.pairs:
            jobs[pair["asset_id"]].append(pair)
    def task(asset):
        return asset, extract_scene(asset, jobs[asset], records, infos[asset], args, cache)
    owners = {p["pair_id"]: b for b in group for p in b.pairs}
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        for number, (asset, (pixels, issues)) in enumerate(pool.map(task, jobs), 1):
            for pid, rows in pixels.items():
                owners[pid].pixels[pid] = rows
            for issue in issues:
                for affected in issue["pairs"]:
                    batch = owners[affected["pair_id"]]
                    by_batch[batch.target.name].append({**issue, "pairs": [affected]})
            if number % 100 == 0 or number == len(jobs):
                print(f"[GEE] scenes {number}/{len(jobs)}", flush=True)
    # Publish only after all remote responses are complete and verified.
    for batch in group:
        optimized.publish(batch, by_batch[batch.target.name], args)


def run_queue(args, queue):
    source = args.requests / queue
    output = args.output / queue
    planned, errors = mpc.input_plan(source)
    settings = {"backend": "gee", "version": VERSION, "snapshot": args.snapshot,
                "source_files": [{"path": str(p), **d} for p, d in planned],
                "batch_size": args.batch_size, "search_days": args.search_days,
                "size": args.size, "missions": args.missions, "include_tier2": args.include_tier2,
                "water_rule": args.water_rule, "min_mndwi": args.min_mndwi,
                "max_distance_m": args.max_distance_m}
    # Normalize tuples before comparison with JSON.
    settings = json.loads(mpc.json_text(settings))
    run_id = mpc.stable_id(settings)
    output.mkdir(parents=True, exist_ok=True)
    folders = output / "batches"
    folders.mkdir(exist_ok=True)
    with (closing(sqlite3.connect(output / "writer.sqlite", timeout=0)) as writer,
          closing(sqlite3.connect(output / "gee_cache.sqlite", timeout=30,
                                  check_same_thread=False)) as db):
        writer.execute("BEGIN IMMEDIATE")
        marker = output / "run.json"
        expected = {"run_id": run_id, "settings": settings}
        if marker.exists():
            if json.loads(marker.read_text(encoding="utf-8")) != expected:
                raise ValueError("Science settings/input changed; use a new GEE output directory.")
        else:
            mpc.save_json(marker, expected)
        accepted, duplicates = mpc.reuse_or_scan_ids(planned, errors, output)
        numbers = {p: i for i, (p, _) in enumerate(planned, 1)}
        cache = Checkpoint(db, args.cache_mb)
        group, new = [], 0
        for path, detail in accepted:
            for first, table in mpc.iter_input_file(path, detail, args.batch_size, errors):
                number = (first - 1) // args.batch_size + 1
                name = f"batch_{numbers[path]:06d}_{number:06d}"
                target = folders / name
                locator = {**detail, "first_row": first, "input_rows": table.num_rows}
                if target.exists():
                    manifest = optimized.verify_optimized_batch(target, run_id)
                    if manifest["source"] != locator:
                        raise ValueError(f"Batch locator mismatch: {name}")
                    continue
                if args.max_batches and new >= args.max_batches:
                    break
                print(f"[GEE] planning {queue}/{name}", flush=True)
                group.append(plan(table, locator, target, run_id, duplicates, args, cache))
                new += 1
                if len(group) == args.group_batches:
                    extract_group(group, args, cache)
                    group.clear()
            if args.max_batches and new >= args.max_batches:
                break
        if group:
            extract_group(group, args, cache)
        mpc.save_json(output / "input_file_anomalies.json", errors)
        print(f"[GEE] {queue}: {new} new batches published", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--requests", type=Path, default=REQUESTS)
    parser.add_argument("--output", type=Path, default=OUTPUT)
    parser.add_argument("--queue", choices=("ph_alk", "other_only", "both"), default="ph_alk")
    parser.add_argument("--project", default=os.getenv("EE_PROJECT"))
    parser.add_argument("--snapshot", default="20261203")
    parser.add_argument("--execute", action="store_true", help="Explicit authorization to call GEE")
    parser.add_argument("--max-batches", type=int, default=1, help="New batches per queue; 0=all")
    parser.add_argument("--batch-size", type=int, default=2048)
    parser.add_argument("--group-batches", type=int, default=4)
    parser.add_argument("--workers", type=int, default=24)
    parser.add_argument("--cache-mb", type=int, default=1024, help="SQLite page-cache budget, not GDAL cache")
    parser.add_argument("--attempts", type=int, default=2)
    parser.add_argument("--query-chunk", type=int, default=128)
    parser.add_argument("--pixel-chunk", type=int, default=512)
    parser.add_argument("--search-days", type=int, default=10)
    parser.add_argument("--size", type=int, choices=(3, 5), default=3)
    parser.add_argument("--missions", nargs="+", choices=MISSIONS, default=list(MISSIONS))
    parser.add_argument("--include-tier2", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--water-rule", choices=("qa_water", "mndwi", "and", "or"))
    parser.add_argument("--min-mndwi", type=float)
    parser.add_argument("--max-distance-m", type=float)
    args = parser.parse_args()
    args.requests, args.output = args.requests.resolve(), args.output.resolve()
    if min(args.batch_size, args.group_batches, args.workers, args.cache_mb, args.attempts,
           args.query_chunk, args.pixel_chunk) < 1 or args.max_batches < 0 or args.search_days < 0:
        parser.error("Invalid nonpositive configuration")
    if args.water_rule in ("mndwi", "and", "or") and args.min_mndwi is None:
        parser.error("--min-mndwi required with MNDWI-based screening")
    if args.output.is_relative_to(args.requests) or any(
            args.output.is_relative_to(ROOT / name) for name in
            ("mpc_hourly_ph_alk", "mpc_hourly_other", "mpc_hourly_ph_alk_v2", "mpc_hourly_other_v2")):
        parser.error("GEE output must be isolated from input and MPC output")
    print(json.dumps(vars(args), default=str, indent=2, ensure_ascii=False), flush=True)
    if not args.execute:
        print("DRY RUN: no credentials, network requests, output or cache changes.")
        return
    if not args.project:
        parser.error("--project or EE_PROJECT required for GEE execution")
    global ee
    import ee as earth_engine
    ee = earth_engine
    ee.Initialize(project=args.project)
    mpc.load_backend()  # Reuse verified local affine, QA, SR, MNDWI and schema helpers.
    queues = ("ph_alk", "other_only") if args.queue == "both" else (args.queue,)
    for queue in queues:
        run_queue(args, queue)


if __name__ == "__main__":
    main()
