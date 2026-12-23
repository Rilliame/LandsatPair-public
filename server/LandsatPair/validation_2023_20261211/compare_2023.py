import json
import math
import random
import sys
from collections import Counter, defaultdict
from contextlib import closing
from pathlib import Path

root = Path(r"D:\example\LandsatPair\LandsatPair")
version = root / "5.0_2023"
output = Path(__file__).resolve().parent
sys.path[:0] = [str(version), str(version / "extraction")]
from core import Catalog, SCOPES, load_legacy, open_read, scene_rows
from gee.gee_local import Client, WorkerError, config_read, equivalent_grid
from gee.gee_worker import asset_id, batch_bands, check_grid
from gee_backend import normalized_grid
from landsat_monthly import DEFAULT_CATALOG, DEFAULT_LEGACY
from pixels import ServiceGate, expected_bands, native_reader
from rasterio import Affine
from rasterio.warp import transform

def log(value):
    print(json.dumps(value, sort_keys=True), flush=True)

def reason(error):
    return getattr(error, "category", getattr(error, "code", type(error).__name__))

def sample(mpc):
    rng = random.Random(20231211)
    groups = defaultdict(list)
    picked = set()
    inputs = root / "5.0/runs/joint_1998_20261209/inputs.sqlite"
    with closing(open_read(inputs)) as db, closing(Catalog(DEFAULT_CATALOG)) as catalog:
        for number in range(1, 13):
            month = f"2023-{number:02}"
            quarter = (number - 1) // 3 + 1
            tiles = db.execute(
                "SELECT DISTINCT x,y FROM route WHERE month=?", (month,)
            ).fetchall()
            rng.shuffle(tiles)
            found = set()
            for x, y in tiles:
                if len(found) == 3:
                    break
                key = f"{SCOPES}/{x}/{y}/{month}"
                raw, _ = catalog.items(key)
                scenes = scene_rows(mpc, raw, month)
                if not scenes:
                    continue
                observations = db.execute(
                    "SELECT o.lon,o.lat,o.start,o.end FROM route r JOIN observation o ON o.id=r.obs "
                    "WHERE r.month=? AND r.x=? AND r.y=? AND o.status='valid' LIMIT 600",
                    (month, x, y),
                ).fetchall()
                rng.shuffle(scenes)
                rng.shuffle(observations)
                for instant, item, product, _, _, _, geometry, raw_item in scenes:
                    mission = product.split("_")[0]
                    if mission in found or product in picked:
                        continue
                    matches = [(lon, lat) for lon, lat, start, end in observations
                               if start <= instant < end and geometry.covers(mpc.Point(lon, lat))]
                    if matches:
                        groups[(quarter, mission)].append((product, raw_item, matches[0]))
                        picked.add(product)
                        found.add(mission)
            log({"sample_month": month, "missions": sorted(found)})
    return groups

def center(grid, xy):
    x, y = transform("EPSG:4326", grid["crs"], [xy[0]], [xy[1]])
    col, row = ~Affine(*grid["transform"]) * (x[0], y[0])
    return math.floor(row), math.floor(col)

def read_gee(client, meta, product, bands, grid, cells, window):
    base = dict(product_id=product, grid=grid, cells=cells, window=window)
    if len(bands) > 1:
        r = client.call("read_batch", **base, bands=bands, system_version=meta["system_version"])
        rows = r["bands"]
    else:
        b = bands[0]
        r = client.call("read", **base, band=b)
        rows = {b: r["rows"]}
    if (r["system_version"], r["asset_id"], r["product_id"], r["grid"]) != (
        meta["system_version"], asset_id(product), product, grid
    ):
        raise ValueError("GEE source changed")
    expected = {tuple(cell) for cell in cells}
    if set(rows) != set(bands) or any({tuple(row[:2]) for row in rr} != expected or len(rr) != len(expected) for rr in rows.values()):
        raise ValueError("GEE cell set changed")
    return {b: {(r, c): v for r, c, v in rr} for b, rr in rows.items()}

def compare(mpc, reader, client, product, raw, xy, meta):
    parts = product.split("_")
    mission, level = parts[:2]
    _, assets = mpc.scene_metadata(mpc.Item.from_dict(raw))
    spacecraft = {"LC08": "LANDSAT_8", "LC09": "LANDSAT_9", "LE07": "LANDSAT_7"}[mission]
    bands = sorted(expected_bands(mpc, {"spacecraft": spacecraft, "processing_level": level}))
    ref = next(b for b in mpc.SR if b in assets and b in meta["bands"])
    ref_mpc = normalized_grid(reader.grid_for(assets[ref], ref))
    ref_gee = check_grid(meta["bands"][ref])
    rm, cm = center(ref_mpc, xy)
    rg, cg = center(ref_gee, xy)
    mpc_cells = [(r, c) for r in range(rm-1, rm+2) for c in range(cm-1, cm+2)]
    gee_cells = [[r, c] for r in range(rg-1, rg+2) for c in range(cg-1, cg+2)]
    window = [rg-1, cg-1, 3, 3]
    grid_eq = equivalent_grid(ref_mpc, ref_gee)
    report = {"version": meta["system_version"], "reference_grid_equal": grid_eq,
              "center_equal": (rm, cm) == (rg, cg), "bands": {}}
    same_grid = defaultdict(list)
    gee_grids = {}
    mpc_values = {}
    for band in bands:
        b = report["bands"][band] = {}
        try:
            if band not in assets or band not in meta["bands"]:
                b.update(status="missing_band", mpc=band in assets, gee=band in meta["bands"])
                continue
            mgrid = reader.grid_for(assets[band], band)
            mnorm = normalized_grid(mgrid)
            ggrid = check_grid(meta["bands"][band])
            b["grid_equal"] = equivalent_grid(mnorm, ggrid)
            if not (grid_eq and b["grid_equal"] and (rm, cm) == (rg, cg) and
                    equivalent_grid(mnorm, ref_mpc) and equivalent_grid(ggrid, ref_gee)):
                b["status"] = "grid_mismatch"
                continue
            if not all(0 <= r < mnorm["height"] and 0 <= c < mnorm["width"] for r, c in mpc_cells):
                b["status"] = "edge_window"
                continue
            addresses = defaultdict(list)
            for r, c in mpc_cells:
                addresses[r // mgrid.blocks[0], c // mgrid.blocks[1]].append((r, c))
            mpc_values[band] = {}
            for address, coords in addresses.items():
                rows = reader.cells_for(assets[band], band, mgrid, address, coords)
                mpc_values[band].update({(r, c): v for r, c, v, _ in rows})
            k = (ggrid["crs"], tuple(ggrid["transform"]), ggrid["width"], ggrid["height"])
            gee_grids[k] = ggrid
            same_grid[k].append(band)
        except Exception as e:
            b.update(status="mpc_or_grid_error", reason=reason(e))
    for k, candidates in same_grid.items():
        allowed = sorted(set(candidates) & batch_bands(product))
        jobs = ([allowed] if allowed else []) + [[b] for b in candidates if b not in allowed]
        for group in jobs:
            try:
                actual = read_gee(client, meta, product, group, gee_grids[k], gee_cells, window)
            except Exception as e:
                for band in group:
                    report["bands"][band].update(status="gee_read_error", reason=reason(e))
                if isinstance(e, WorkerError):
                    return report, False
                continue
            for band in group:
                pairs = [(mpc_values[band][r,c], actual[band][r,c]) for r,c in mpc_cells]
                masks = sum((a is None) != (b is None) for a,b in pairs)
                dns = sum(a is not None and b is not None and a != b for a,b in pairs)
                report["bands"][band].update(
                    status="mismatch" if masks or dns else "equal", cells=len(pairs),
                    mask_mismatches=masks, dn_mismatches=dns, both_valid=sum(a is not None and b is not None for a,b in pairs),
                    both_masked=sum(a is None and b is None for a,b in pairs),
                    mpc_only_valid=sum(a is not None and b is None for a,b in pairs),
                    gee_only_valid=sum(a is None and b is not None for a,b in pairs),
                    both_zero=sum(a == 0 and b == 0 for a,b in pairs),
                    differing_values=[[a,b] for a,b in pairs if a!=b][:3])
    return report, True

def main():
    mpc, io, _ = load_legacy(DEFAULT_LEGACY)
    groups = sample(mpc)
    log({"sample_counts": {f"{q}:{m}": len(v) for (q,m),v in sorted(groups.items())}})
    config = version / "config/gee_2023.json"
    active = json.loads(config.read_text(encoding="utf-8-sig"))["active_project"]
    spec = config_read(config, validation_project=active)
    if spec is None:
        raise ValueError("Validation project is disabled")
    spec = (spec[0], 1, spec[2], min(spec[3], 25))
    reader = native_reader(mpc, io, ServiceGate(output/"cooldown.json"))
    client = None
    done = []
    try:
        with mpc.rasterio.Env(**{**mpc.GDAL_CONFIG, "GDAL_HTTP_MAX_RETRY":0, "GDAL_HTTP_TIMEOUT":25}):
            for (quarter, mission), scenes in sorted(groups.items()):
                compared = False
                for product, raw, xy in scenes:
                    row = {"quarter":quarter,"mission":mission,"product":product}
                    try:
                        if client is None:
                            client = Client(spec)
                        meta = client.call("inspect", product_id=product)
                        row["asset"] = "exact"
                    except WorkerError as e:
                        row["asset"] = reason(e)
                        if client is not None:
                            client.close()
                        client = None
                    if row["asset"] == "exact" and not compared:
                        try:
                            result, healthy = compare(mpc, reader, client, product, raw, xy, meta)
                            row["pixel"] = result
                            compared = any("cells" in b for b in result["bands"].values())
                            if not healthy:
                                client.close()
                                client = None
                        except Exception as e:
                            row["pixel_error"] = reason(e)
                    done.append(row)
                    log(row)
                    (output/"results.json").write_text(json.dumps(done, indent=2), encoding="utf-8")
                    if row["asset"] in ("quota", "permission", "authentication", "initialization"):
                        return
    finally:
        if client is not None:
            client.close()
    log({"finished":len(done)})

if __name__ == "__main__":
    main()

