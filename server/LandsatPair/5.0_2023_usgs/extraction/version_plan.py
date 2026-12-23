"""Resolve one product per acquisition before spatial and temporal matching."""
from contextlib import closing
from datetime import datetime, timezone
import sqlite3

from core import MONTH_SCHEMA, open_read, plan_month, unpacked, utcnow
from gee.gee_worker import asset_id
from version_probes import item_id, key, prepare, raw_product


def rank(product):
    return product[26:34], product.endswith("T1"), product[5:9] == "L2SP"


def decide(target, mpc, gee):
    """Return selected product, permitted backend(s), and fallback reason."""
    if target and mpc == target and gee == target:
        return target, "both", None
    if target and gee == target:
        return gee, "gee", None
    if target and mpc == target:
        return mpc, "mpc", None
    reason = "latest_unavailable" if target else "usgs_unlisted"
    if not mpc and not gee:
        return None, None, reason + "_both_missing"
    if not gee:
        return mpc, "mpc", reason + "_only_mpc"
    if not mpc:
        return gee, "gee", reason + "_only_gee"
    if rank(mpc) > rank(gee):
        return mpc, "mpc", reason + "_mpc_newer"
    return gee, "gee", reason + "_gee_preferred"


def best(rows, target, product):
    return max((r for r in rows if r), key=lambda r: (product(r) == target, rank(product(r))), default=None)


def resolve(original, reference, mpc_rows, gee_rows, date):
    target, physical, software, start, stop = reference or (None,)*5
    selection = dict(original_product_id=original, latest_product_id=target, catalog_snapshot_date=date)
    if original == target:
        # The normal batch probe will admit GEE only on an exact match.
        return dict(selection, actual_product_id=original, processing_version=software,
                    version_fallback_reason=None, eligibility=None), None
    ids = {p for p in (target, original) if p}
    m = best((mpc_rows[item_id(p)] for p in sorted(ids)), target, raw_product)
    g = best((gee_rows[asset_id(p)] for p in sorted(ids)), target, lambda v: v["product"])
    mp, gp = m and raw_product(m), g and g["product"]
    for candidate in (mp, gp):
        if candidate and key(candidate) != key(original):
            raise ValueError(f"Acquisition mismatch: {original} against {candidate}")
    actual, lane, fallback = decide(target, mp, gp)
    if actual is None:
        return None, None
    if actual == target:
        actual_physical = g.get("physical") if lane == "gee" else m["properties"].get("landsat:scene_id")
        if actual_physical and physical and physical != actual_physical:
            raise ValueError(f"USGS scene identity mismatch {actual}: {actual_physical} vs {physical}")
    if lane == "gee":
        timestamp = datetime.fromtimestamp(g["instant"] / 1000, timezone.utc)
        if timestamp.strftime("%Y%m%d") != actual[17:25]:
            raise ValueError(f"GEE acquisition date mismatch {actual}")
        props = {"platform": "landsat-" + str(int(actual[2:4])),
                 "landsat:collection_category": actual[-2:], "landsat:correction": actual[5:9],
                 "landsat:wrs_path": actual[10:13], "landsat:wrs_row": actual[13:16],
                 "landsat:scene_id": g["physical"], "datetime": timestamp.isoformat(),
                 "landsatpair:gee_bands": g["bands"]}
        # Only verified native GEE metadata. No synthetic or stale COG links.
        selected = {"type": "Feature", "stac_version": "1.0.0", "collection": "landsat-c2-l2",
                    "id": item_id(actual), "geometry": g["geometry"], "properties": props,
                    "assets": {}, "links": []}
    else:
        selected = m
    instant = datetime.fromisoformat(selected["properties"]["datetime"]).timestamp()
    if actual == target and start and stop:
        lo, hi = (datetime.fromisoformat(t).replace(tzinfo=timezone.utc).timestamp() for t in (start, stop))
        if not lo - 1 <= instant <= hi + 1:
            raise ValueError(f"Acquisition outside USGS interval {actual}")
    version = software if actual == target else (g.get("software") if actual == gp else None)
    return dict(selection, actual_product_id=actual, processing_version=version,
                eligibility=lane, version_fallback_reason=fallback, gee_product=gp, mpc_product=mp), selected


class ResolvedCatalog:
    def __init__(self, catalog, choices):
        self.catalog = catalog
        self.choices = choices

    def items(self, scope):
        items, evidence = self.catalog.items(scope)
        selected = []
        for raw in items:
            if raw["properties"].get("landsat:collection_category") not in ("T1", "T2"):
                continue
            decision, replacement = self.choices[raw_product(raw)]
            item = replacement or raw
            if replacement:
                diff = (datetime.fromisoformat(raw["properties"]["datetime"]) -
                        datetime.fromisoformat(item["properties"]["datetime"])).total_seconds()
                if abs(diff) > 5:
                    raise ValueError(f"Ambiguous acquisition time for {raw['id']}")
            props = dict(item["properties"], **{"landsatpair:version": decision})
            selected.append(dict(item, properties=props))
        return selected, evidence


def metadata(mpc, item):
    props = item.properties
    policy = props["landsatpair:version"]
    product = policy["actual_product_id"]
    if policy["eligibility"] != "gee":
        meta, assets = mpc.scene_metadata(item)
        if meta[1]["LANDSAT_PRODUCT_ID"] != product:
            raise ValueError("Unexpected MPC asset product")
        meta[1]["PROCESSING_SOFTWARE_VERSION"] = policy["processing_version"]
        return meta, assets
    mission = product[:4]
    generated = datetime.strptime(product[26:34], "%Y%m%d").replace(tzinfo=timezone.utc)
    info = dict(LANDSAT_SCENE_ID=props["landsat:scene_id"], LANDSAT_PRODUCT_ID=product,
                DATE_PRODUCT_GENERATED=int(generated.timestamp()*1000),
                SPACECRAFT_ID=props["platform"].upper().replace("-", "_"), SENSOR_ID=mpc.SENSORS[mission],
                COLLECTION_CATEGORY=product[-2:], PROCESSING_LEVEL=product[5:9],
                PROCESSING_SOFTWARE_VERSION=policy["processing_version"],
                WRS_PATH=int(product[10:13]), WRS_ROW=int(product[13:16]))
    info["system:time_start"] = round(item.datetime.timestamp()*1000)
    bands = [band for band in mpc.SAMPLE_BANDS if band in props["landsatpair:gee_bands"]]
    raw = {"gee_asset_id": asset_id(product), "product_generation_date_precision": "day",
           "available_bands": bands, "properties": info, "version": policy}
    return (raw, info, {"crs": None, "crs_transform": None}, bands), {}


def bind_versions(db):
    db.execute("""CREATE TABLE IF NOT EXISTS version_info (
        scene_id INTEGER PRIMARY KEY REFERENCES scene(id), original_product_id TEXT NOT NULL,
        latest_product_id TEXT, actual_product_id TEXT NOT NULL, original_tier TEXT NOT NULL,
        actual_tier TEXT NOT NULL, is_latest INTEGER, version_fallback_reason TEXT,
        catalog_snapshot_date TEXT NOT NULL, processing_version TEXT, mpc_product TEXT)""")
    with db:
        for scene, product, blob in db.execute("SELECT id,product,item FROM scene"):
            decision = unpacked(blob)["properties"]["landsatpair:version"]
            original = decision["original_product_id"]
            target = decision["latest_product_id"]
            lane = decision["eligibility"]
            if product != decision["actual_product_id"]:
                raise ValueError("Mismatched selected product")
            fallback = decision["version_fallback_reason"]
            db.execute("INSERT INTO version_info VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                       (scene, original, target, product, original[-2:], product[-2:],
                        int(target == product) if target else None, fallback,
                        decision["catalog_snapshot_date"], decision["processing_version"],
                        decision.get("mpc_product", original)))
            if lane:
                db.execute("INSERT INTO scene_dispatch(scene_id,eligibility,reason,gee_product) VALUES (?,?,?,?)",
                           (scene, lane, fallback or ("usgs_latest_" + lane), decision.get("gee_product")))
        db.execute("INSERT INTO month_setting VALUES ('versions_bound',?)", (utcnow(),))
    print("USGS selected", db.execute(
        "SELECT is_latest,count(*),sum(original_product_id<>actual_product_id),sum(original_tier<>actual_tier) "
        "FROM version_info GROUP BY is_latest").fetchall(), flush=True)


def plan_versioned(inputs, db, catalog, month, mpc, check_space, output, pool):
    db.executescript(MONTH_SCHEMA)
    if db.execute("SELECT 1 FROM month_setting WHERE key='versions_bound'").fetchone():
        return True
    if not db.execute("SELECT 1 FROM month_setting WHERE key='sealed'").fetchone():
        path, info, originals, latest, duplicates = prepare(inputs, catalog, month, output, pool)
        with closing(open_read(path)) as cache:
            m = {k: unpacked(v) for k,v in cache.execute("SELECT id,payload FROM mpc")}
            g = {k: unpacked(v) for k,v in cache.execute("SELECT id,payload FROM gee")}
        choices = {p: resolve(p, latest.get(k), m, g, info["catalog_snapshot_date"])
                   for k,p in originals.items()}
        missing = [p for p, (decision, _) in choices.items() if decision is None]
        if missing:
            # Only negative entries are re-probed. Never seal an incomplete acquisition set.
            with closing(sqlite3.connect(path)) as cache, cache:
                for p in missing:
                    for q in (p, latest.get(key(p), (None,))[0]):
                        if q:
                            cache.execute("DELETE FROM mpc WHERE id=?", (item_id(q),))
                            cache.execute("DELETE FROM gee WHERE id=?", (asset_id(q),))
            with db:
                db.executemany("INSERT OR REPLACE INTO catalog_issue VALUES (?,?,?)",
                               [(p, "both_versions_missing", utcnow()) for p in missing])
            print(f"unavailable products={len(missing)} awaiting recheck", flush=True)
            return False
        with db:
            db.execute("DELETE FROM catalog_issue WHERE reason='both_versions_missing'")
        for canonical, (aliases, original_item) in duplicates.items():
            decision, selected = choices[canonical]
            decision["original_product_ids"] = aliases
            for alias in aliases:
                choices[alias] = decision, selected or original_item
        if not plan_month(inputs, db, ResolvedCatalog(catalog, choices), month, mpc, check_space):
            return False
    bind_versions(db)
    return True
