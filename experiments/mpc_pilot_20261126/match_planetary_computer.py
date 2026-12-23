"""用 Microsoft Planetary Computer 查找 Landsat 影像并逐景提取原生邻域。"""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
import json
from math import asin, cos, floor, isfinite, radians, sin, sqrt
from pathlib import Path
from time import perf_counter
from urllib.parse import unquote, urlsplit

import numpy as np
import planetary_computer
from pystac_client import Client
from pystac_client.stac_api_io import StacApiIO
import rasterio
from rasterio.enums import MaskFlags
from rasterio.errors import RasterioIOError
from rasterio.warp import transform
from shapely.geometry import MultiPoint, Point, mapping, shape

from landsat_common import (
    MISSIONS, QA, SR, batches, load_observations, make_pairs, pixel_row, screen,
    search_bounds, write_result,
)


STAC_URL = "https://planetarycomputer.microsoft.com/api/stac/v1"
COLLECTION = "landsat-c2-l2"
PLATFORMS = dict(zip(("landsat-4", "landsat-5", "landsat-7", "landsat-8", "landsat-9"), MISSIONS))
SENSORS = {"LT04": "TM", "LT05": "TM", "LE07": "ETM", "LC08": "OLI_TIRS", "LC09": "OLI_TIRS"}
RESULT_TABLES = {"observations", "candidate_scenes", "native_pixels", "selection"}
GDAL_CONFIG = {
    "GDAL_DISABLE_READDIR_ON_OPEN": "EMPTY_DIR", "GDAL_HTTP_CONNECTTIMEOUT": "15",
    "GDAL_HTTP_TIMEOUT": "45", "GDAL_HTTP_MAX_RETRY": "2", "GDAL_HTTP_RETRY_DELAY": "2",
}


def discover(catalog, observations, missions, tiers):
    groups = defaultdict(list)
    for obs in observations:
        start = obs["search_start_utc"].astimezone(timezone.utc)
        # 用相近的范围联合检索，之后逐条应用原有的时间窗与空间条件。
        groups[(floor(obs["longitude"]), floor(obs["latitude"]), start.year, start.month)].append(obs)

    items = {}
    found = {obs["record_id"]: [] for obs in observations}
    for group in groups.values():
        coords = [(obs["longitude"], obs["latitude"]) for obs in group]
        distinct = list(dict.fromkeys(coords))
        geometry = Point(distinct[0]) if len(distinct) == 1 else MultiPoint(distinct)
        start = min(obs["search_start_utc"] for obs in group).astimezone(timezone.utc)
        end = max(obs["search_end_utc_exclusive"] for obs in group).astimezone(timezone.utc)
        points = {coordinate: Point(coordinate) for coordinate in distinct}
        search = catalog.search(
            collections=[COLLECTION], intersects=mapping(geometry), datetime=(start, end), limit=100,
            query={
                "platform": {"in": [platform for platform, mission in PLATFORMS.items() if mission in missions]},
                "landsat:collection_category": {"in": tiers},
            },
        )
        for item in search.items():
            mission = PLATFORMS.get(item.properties.get("platform"))
            if mission not in missions or item.properties.get("landsat:collection_category") not in tiers:
                continue
            if item.datetime is None or item.geometry is None:
                raise ValueError(f"Incomplete STAC acquisition time or footprint for {item.id}")
            footprint = shape(item.geometry)
            asset_id = f"{STAC_URL}/collections/{COLLECTION}/items/{item.id}"
            for obs, coordinate in zip(group, coords):
                if (obs["search_start_utc"] <= item.datetime < obs["search_end_utc_exclusive"]
                        and footprint.covers(points[coordinate])):
                    found[obs["record_id"]].append(asset_id)
                    items[asset_id] = item

    return {record_id: sorted(set(assets)) for record_id, assets in found.items()}, items, len(groups)


def scene_metadata(item):
    original = item.properties
    mission = PLATFORMS[original["platform"]]
    modern = mission in {"LC08", "LC09"}
    files = {unquote(urlsplit(asset.href).path).rsplit("/", 1)[-1]: asset.href
             for asset in item.assets.values()}
    # 依 USGS 文件后缀识别波段。相同 STAC 资产名在不同卫星对应的波段号可能不同。
    reference = [name[:-len("_SR_B1.TIF")] for name in files if name.upper().endswith("_SR_B1.TIF")]
    if len(reference) != 1:
        raise ValueError(f"{item.id}: expected one SR_B1 product file")
    product_id = reference[0]
    upper_files = {name.upper(): href for name, href in files.items()}
    bands = {band: upper_files[f"{product_id}_{band}.TIF".upper()] for band in SR + QA
             if f"{product_id}_{band}.TIF".upper() in upper_files}
    required = set(SR if modern else (band for band in SR if band != "SR_B6"))
    required.update(("QA_PIXEL", "QA_RADSAT"))
    if required - bands.keys():
        raise ValueError(f"{item.id}: missing required bands {sorted(required - bands.keys())}")

    # 产品名中的第二个日期来自 USGS；STAC created 可能表示入库时间。
    generated = datetime.strptime(product_id.split("_")[4], "%Y%m%d").replace(tzinfo=timezone.utc)
    properties = {
        "LANDSAT_SCENE_ID": original.get("landsat:scene_id"),
        "LANDSAT_PRODUCT_ID": product_id, "DATE_PRODUCT_GENERATED": int(generated.timestamp() * 1000),
        "SPACECRAFT_ID": original["platform"].upper().replace("-", "_"),
        "SENSOR_ID": SENSORS[mission], "COLLECTION_CATEGORY": original["landsat:collection_category"],
        "PROCESSING_LEVEL": original.get("landsat:correction") or product_id.split("_")[1],
        "WRS_PATH": int(original["landsat:wrs_path"]), "WRS_ROW": int(original["landsat:wrs_row"]),
        "system:time_start": item.datetime.timestamp() * 1000,
    }
    raw = {"stac_item_id": item.id, "stac_properties": original, "product_generation_date_precision": "day"}
    return (raw, properties, {"crs": None, "crs_transform": None}, list(bands)), bands


def distance_m(lon, lat, pixel_lon, pixel_lat):
    latitude_a, latitude_b = radians(lat), radians(pixel_lat)
    half_lon = radians(pixel_lon - lon) / 2
    h = sin((latitude_b - latitude_a) / 2) ** 2 + cos(latitude_a) * cos(latitude_b) * sin(half_lon) ** 2
    return 2 * 6371008.8 * asin(sqrt(min(1.0, max(h, 0.0))))


def scene_slots(reference, pairs, observations, size):
    lons = [observations[pair["record_id"]]["longitude"] for pair in pairs]
    lats = [observations[pair["record_id"]]["latitude"] for pair in pairs]
    point_x, point_y = transform("EPSG:4326", reference.crs, lons, lats)
    radius = size // 2
    offsets = [(row, col) for row in range(-radius, radius + 1) for col in range(-radius, radius + 1)]
    pair_cells = []
    centers = {}
    for x, y in zip(point_x, point_y):
        row, col = reference.index(x, y)
        cells = [(row + dr, col + dc) for dr, dc in offsets]
        pair_cells.append(cells)
        for r, c in cells:
            if (r, c) not in centers:
                centers[(r, c)] = reference.transform * (c + 0.5, r + 0.5)
    center_x, center_y = zip(*centers.values())
    center_lons, center_lats = transform(reference.crs, "EPSG:4326", center_x, center_y)
    centers_lonlat = dict(zip(centers, zip(center_lons, center_lats)))
    inverse = ~reference.transform
    offsets_by_pair = {}
    for pair, lon, lat, cells in zip(pairs, lons, lats, pair_cells):
        slots = []
        for index, (cell, (dr, dc)) in enumerate(zip(cells, offsets), 1):
            y, x = cell
            cx, cy = centers[cell]
            pixel_lon, pixel_lat = centers_lonlat[cell]
            grid_col, grid_row = inverse * (cx, cy)
            slots.append({
                "pair_id": pair["pair_id"], "pixel_number": index, "col_offset": dc, "row_offset": dr,
                "col": x, "row": y, "grid_col": grid_col, "grid_row": grid_row, "center_x": cx, "center_y": cy,
                "longitude": pixel_lon, "latitude": pixel_lat, "distance_m": distance_m(lon, lat, pixel_lon, pixel_lat),
            })
        offsets_by_pair[pair["pair_id"]] = slots
    return offsets_by_pair, pair_cells, centers


def read_band(source, band, cells, pair_cells, values):
    block_height, block_width = source.block_shapes[0]
    blocks = defaultdict(list)
    for row, col in cells:
        if 0 <= row < source.height and 0 <= col < source.width:
            blocks[(row // block_height, col // block_width)].append((row, col))

    # 质量位字段（例如 QA_RADSAT）允许原值 0。保留该原值和独立的有效掩膜。
    mask_is_nodata_zero = (band in QA and source.nodata == 0
                           and set(source.mask_flag_enums[0]) == {MaskFlags.nodata})
    for block_key, block_cells in blocks.items():
        window = source.block_window(1, *block_key)
        data = source.read(1, window=window, masked=not mask_is_nodata_zero)
        base_row, base_col = int(window.row_off), int(window.col_off)
        for row, col in block_cells:
            value = data[row - base_row, col - base_col]
            if not np.ma.is_masked(value):
                values[(row, col)][band] = int(value)

    without_sharing = sum(len({(r // block_height, c // block_width) for r, c in group
                               if 0 <= r < source.height and 0 <= c < source.width})
                          for group in pair_cells)
    return len(blocks), without_sharing


def read_scene(bands, pairs, observations, size):
    product = pairs[0]["product_id"]
    active_band = "SR_B1"
    try:
        with rasterio.Env(**GDAL_CONFIG), rasterio.open(planetary_computer.sign(bands[active_band])) as reference:
            slots, pair_cells, cells = scene_slots(reference, pairs, observations, size)
            values = defaultdict(dict)
            counts = Counter(unique_native_cells=len(cells))
            aligned = []
            for active_band, href in bands.items():
                if active_band == "SR_B1":
                    read, separate = read_band(reference, active_band, cells, pair_cells, values)
                else:
                    with rasterio.open(planetary_computer.sign(href)) as source:
                        if (source.crs != reference.crs or source.transform != reference.transform
                                or source.shape != reference.shape):
                            if active_band == "ST_QA":
                                counts["unaligned_st_qa_scenes"] += 1
                                continue
                            raise ValueError(f"{product}: {active_band} differs from the SR_B1 native grid")
                        read, separate = read_band(source, active_band, cells, pair_cells, values)
                aligned.append(active_band)
                counts["cog_blocks_read"] += read
                counts["cog_blocks_without_pair_sharing"] += separate

            output = {}
            for pair in pairs:
                pair.update(grid_crs=reference.crs.to_string(), grid_transform=list(reference.transform)[:6],
                            bands=aligned)
                rows = slots[pair["pair_id"]]
                output[pair["pair_id"]] = [
                    pixel_row({**row, **values[(row["row"], row["col"])]}, pair) for row in rows
                ]
            return output, counts
    except RasterioIOError as exc:
        # GDAL 错误原文可能包含带临时签名的 URL。
        error_text = str(exc).lower()
        detail = next((value for value in ("403", "404", "429", "500", "502", "503", "timeout",
                                            "timed out", "ssl", "connection reset") if value in error_text), None)
        raise RuntimeError(f"{product} {active_band}: COG read failed"
                           + (f" ({detail})" if detail else "")) from None


def run_batch(args, catalog, source_schema, records, settings, output, phase, number, pool):
    started = perf_counter()
    observations = [row.copy() for row in records]
    for obs in observations:
        obs["search_start_utc"], obs["search_end_utc_exclusive"] = search_bounds(obs, args.search_days)
    found, items, query_groups = discover(catalog, observations, args.missions, settings["tiers"])
    metadata = {}
    bands = {}
    for key, item in items.items():
        metadata[key], bands[key] = scene_metadata(item)
    pairs = make_pairs(observations, found, metadata)
    discovered = perf_counter()
    grouped = defaultdict(list)
    for pair in pairs:
        grouped[pair["asset_id"]].append(pair)
    print(f"{phase} batch {number}: {len(observations)} observations, {len(pairs)} pairs, "
          f"{len(grouped)} scenes, {query_groups} STAC searches", flush=True)
    indexed = {obs["record_id"]: obs for obs in observations}

    def read_group(asset_id):
        return read_scene(bands[asset_id], grouped[asset_id], indexed, args.neighborhood_size)

    pixels = {}
    counters = Counter()
    for result, metrics in pool.map(read_group, grouped):
        pixels.update(result)
        counters.update(metrics)
    extracted = perf_counter()

    rules = []
    if args.water_rule:
        for pair in pairs:
            rules.extend(screen(pair, pixels[pair["pair_id"]], args.min_mndwi, args.water_rule,
                                args.neighborhood_size, args.max_distance_m))
    manifest = {
        **settings, "phase": phase, "batch": number, "stac_search_groups": query_groups,
        "unique_scenes": len(grouped), "raster_metrics": dict(counters),
        "discovery_seconds": round(discovered - started, 3),
        "extraction_seconds": round(extracted - discovered, 3),
        "elapsed_seconds_before_parquet": round(perf_counter() - started, 3),
    }
    write_result(output, source_schema, observations, pairs,
                 [pixel for pair in pairs for pixel in pixels[pair["pair_id"]]], rules, manifest)
    print(f"  {sum(map(len, pixels.values()))} pixels, batch wall time {perf_counter() - started:.2f}s", flush=True)


def run(args):
    source_schema, phases = load_observations(args.samples)
    selected = [(name, rows) for name, rows in sorted(phases.items()) if args.phase in {"all", name}]
    if not selected:
        raise ValueError("No observations in the selected phase")
    settings = {
        "backend": "Microsoft Planetary Computer", "stac_collection": COLLECTION,
        "sample_sha256": hashlib.sha256(args.samples.read_bytes()).hexdigest(),
        "batch_size": args.batch_size, "search_days": args.search_days, "missions": args.missions,
        "tiers": ["T1", "T2"] if args.include_tier2 else ["T1"], "neighborhood_size": args.neighborhood_size,
        "water_rule": args.water_rule, "min_mndwi": args.min_mndwi, "max_distance_m": args.max_distance_m,
        "qa_scheme": "USGS-C2-L2/pilot-v1",
    }
    for path in args.output.glob("*/batch_*/run_manifest.json"):
        manifest = json.loads(path.read_text(encoding="utf-8"))
        if any(manifest.get(key) != value for key, value in settings.items()):
            raise ValueError(f"{path} has different inputs or settings. Use another --output.")

    catalog = None
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        for phase, records in selected:
            ordered = sorted(records, key=lambda row: row["sample_order"])
            for number, batch in enumerate(batches(ordered, args.batch_size), 1):
                output = args.output / phase / f"batch_{number:03d}"
                if output.exists():
                    manifest = json.loads((output / "run_manifest.json").read_text(encoding="utf-8"))
                    hashes = manifest["sha256"]
                    if (manifest["phase"] != phase or manifest["batch"] != number or set(hashes) != RESULT_TABLES
                            or any(hashlib.sha256((output / f"{name}.parquet").read_bytes()).hexdigest() != digest
                                   for name, digest in hashes.items())):
                        raise ValueError(f"Corrupt or misidentified completed batch: {output}")
                    print(f"{phase} batch {number}: verified, skipped", flush=True)
                    continue
                if catalog is None:
                    catalog = Client.open(STAC_URL, stac_io=StacApiIO(timeout=40, max_retries=2))
                run_batch(args, catalog, source_schema, batch, settings, output, phase, number, pool)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    parser.add_argument("--samples", type=Path, required=True, help="Input observations Parquet")
    parser.add_argument("--output", type=Path, required=True, help="Batch output folder")
    parser.add_argument("--phase", choices=("all", "diagnostic", "comparison"), default="all")
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--workers", type=int, default=4, help="Maximum scenes read concurrently")
    parser.add_argument("--search-days", type=int, default=10)
    parser.add_argument("--missions", nargs="+", choices=MISSIONS, default=list(MISSIONS))
    parser.add_argument("--include-tier2", action="store_true")
    parser.add_argument("--neighborhood-size", type=int, choices=(3, 5), default=3)
    parser.add_argument("--water-rule", choices=("mndwi", "qa_water", "and", "or"))
    parser.add_argument("--min-mndwi", type=float)
    parser.add_argument("--max-distance-m", type=float)
    args = parser.parse_args()
    if args.batch_size < 1 or args.workers < 1 or args.search_days < 0:
        parser.error("Batch size and workers must be positive. Search days must be nonnegative.")
    uses_mndwi = args.water_rule in {"mndwi", "and", "or"}
    if uses_mndwi != (args.min_mndwi is not None) or (uses_mndwi and not isfinite(args.min_mndwi)):
        parser.error("--min-mndwi must be finite and supplied only with mndwi, and, or.")
    if args.max_distance_m is not None and (
        not args.water_rule or not isfinite(args.max_distance_m) or args.max_distance_m < 0
    ):
        parser.error("--max-distance-m requires a selection rule and a finite nonnegative distance.")
    started = perf_counter()
    run(args)
    print(f"Total wall time: {perf_counter() - started:.2f}s", flush=True)


if __name__ == "__main__":
    main()
