"""Frozen official catalogue and batched provider metadata for revised products."""
import re
import sqlite3
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime
from itertools import batched
from pathlib import Path
from urllib.parse import unquote, urlsplit

import requests

from core import SCOPES, digest, open_read, packed, read_json, standard_json, unpacked
from gee.gee_worker import PRODUCT, asset_id
from gee.gee_local import WorkerError

SNAPSHOT = Path(__file__).resolve().parents[1] / "runs/usgs_snapshot"
SEARCH = "https://planetarycomputer.microsoft.com/api/stac/v1/search"
SR = re.compile(r"(.+)_SR_B[1-7]\.TIF$", re.I)


def snapshot():
    info = read_json(SNAPSHOT / "snapshot.json")
    if info["sha256"] != digest(SNAPSHOT / "products.sqlite") or info["scenes"] != info["count"]:
        raise ValueError("USGS snapshot corrupted or ambiguous")
    return info


def key(p):
    if not PRODUCT.fullmatch(p):
        raise ValueError(f"Invalid Landsat product {p}")
    return p[:4] + p[10:25]


def item_id(p):
    return p[:26] + p[35:]


def raw_product(raw):
    products = {m[1] for asset in raw["assets"].values()
                if (m := SR.fullmatch(unquote(urlsplit(asset["href"]).path).rsplit("/", 1)[-1]))}
    product, = products
    if not PRODUCT.fullmatch(product) or raw["id"] != item_id(product):
        raise ValueError(f"Unverified STAC product: {raw['id']}")
    return product


def official(month):
    with closing(open_read(SNAPSHOT / "products.sqlite", frozen=True)) as db:
        return {scene: (p, physical, software, start, stop)
                for scene, p, physical, software, start, stop in db.execute(
                    "SELECT * FROM products WHERE substr(product,18,6)=?", (month.replace("-", ""),))}


def candidates(inputs, catalog, month, latest):
    rows_by_key = defaultdict(dict)
    for x, y in inputs.execute("SELECT DISTINCT x,y FROM route WHERE month=?", (month,)):
        rows, _ = catalog.items(f"{SCOPES}/{x}/{y}/{month}")
        for raw in rows:
            if raw["properties"].get("landsat:collection_category") not in ("T1", "T2"):
                continue
            product = raw_product(raw)
            group = rows_by_key[key(product)]
            if product in group:
                if group[product]["properties"]["datetime"] != raw["properties"]["datetime"]:
                    raise ValueError(f"Conflicting time on product {product}")
            else:
                group[product] = raw
    ids, duplicates = {}, {}
    for scene, group in rows_by_key.items():
        target = latest.get(scene, (None,))[0]
        chosen = target if target in group else max(group, key=lambda p: (p[26:34], p.endswith("T1"), p))
        if len(group) > 1:
            instants = [datetime.fromisoformat(r["properties"]["datetime"]) for r in group.values()]
            if (max(instants) - min(instants)).total_seconds() > 5:
                raise ValueError(f"Ambiguous repeated acquisition: {scene}")
            duplicates[chosen] = (sorted(group), group[chosen])
        ids[scene] = chosen
    return ids, duplicates


def request_gee(pool, products):
    project, = pool.projects
    client = pool.acquire(project)
    try:
        response = client.call("lookup_metadata", products=list(products))
        if set(response) != {asset_id(p) for p in products}:
            raise ValueError("GEE returned incomplete metadata")
        for asset, match in response.items():
            if match and asset != asset_id(match["product"]):
                raise ValueError("GEE returned another acquisition")
    except BaseException:
        client.close()
        raise
    pool.release(project, client)
    return response


def retry(fetch, name):
    for delay in (3, 12, 45, 120, None):
        try:
            return fetch()
        except (WorkerError, requests.RequestException, OSError) as exc:
            if delay is None:
                raise
            category = getattr(exc, "category", type(exc).__name__)
            if category in ("permission", "authentication"):
                raise
            print(f"version lookup {name} {category} retry_in={delay}", flush=True)
            time.sleep(delay)


def fetch_gee(db_path, pool, products):
    with closing(sqlite3.connect(db_path, timeout=60)) as db:
        seen = {row[0] for row in db.execute("SELECT id FROM gee")}
        groups = defaultdict(dict)
        for product in products:
            asset = asset_id(product)
            if asset not in seen:
                groups[asset.rsplit("/", 1)[0]][asset] = product
        for group in groups.values():
            for chunk in batched(group.values(), 96):
                result = retry(lambda: request_gee(pool, chunk), "gee")
                with db:
                    db.executemany("INSERT INTO gee VALUES (?,?)", [(k, packed(v)) for k,v in result.items()])
        print("GEE revisions checked", db.execute("SELECT count(*) FROM gee").fetchone()[0], flush=True)


def search_mpc(client, ids):
    r = client.get(SEARCH, params={"collections": "landsat-c2-l2", "limit": len(ids),
                                   "ids": ",".join(ids)}, timeout=(12, 60))
    r.raise_for_status()
    data = r.json()
    if any(link.get("rel") == "next" for link in data.get("links", ())):
        raise ValueError("Truncated MPC product lookup")
    results = dict.fromkeys(ids)
    for raw in data["features"]:
        i = raw["id"]
        if i not in results or results[i] is not None or raw["collection"] != "landsat-c2-l2":
            raise ValueError("MPC product lookup identity mismatch")
        raw_product(raw)
        results[i] = raw
    return results


def fetch_mpc(db_path, products):
    with closing(sqlite3.connect(db_path, timeout=60)) as db, requests.Session() as client:
        seen = {row[0] for row in db.execute("SELECT id FROM mpc")}
        remaining = sorted({item_id(p) for p in products} - seen)
        for i, chunk in enumerate(batched(remaining, 48), 1):
            result = retry(lambda: search_mpc(client, chunk), "mpc")
            with db:
                db.executemany("INSERT INTO mpc VALUES (?,?)", [(k, packed(v)) for k,v in result.items()])
            if i % 10 == 0:
                print(f"MPC revisions checked {i*48}/{len(remaining)}", flush=True)
        print("MPC revisions checked", db.execute("SELECT count(*) FROM mpc").fetchone()[0], flush=True)


def prepare(inputs, catalog, month, output, pool):
    info = snapshot()
    latest = official(month)
    originals, duplicates = candidates(inputs, catalog, month, latest)
    changed = [p for k, p in sorted(originals.items()) if latest.get(k, (None,))[0] != p]
    probes = changed + [latest[key(p)][0] for p in changed if key(p) in latest]
    print(f"USGS {month} candidates={len(originals)} revised={len(changed)} "
          f"unlisted={len(set(originals)-set(latest))}", flush=True)
    directory = output / "version_checks"
    directory.mkdir(exist_ok=True)
    path = directory / (month + ".sqlite")
    contract = standard_json([month, catalog.identity, info, sorted(originals.values())])
    with closing(sqlite3.connect(path)) as db:
        db.executescript("""
            CREATE TABLE IF NOT EXISTS settings (id INTEGER PRIMARY KEY, contract TEXT);
            CREATE TABLE IF NOT EXISTS mpc (id TEXT PRIMARY KEY, payload BLOB);
            CREATE TABLE IF NOT EXISTS gee (id TEXT PRIMARY KEY, payload BLOB);
        """)
        with db:
            db.execute("INSERT OR IGNORE INTO settings VALUES (1,?)", (contract,))
            if db.execute("SELECT contract FROM settings WHERE id=1").fetchone() != (contract,):
                raise ValueError("Version preflight inputs changed")
    with ThreadPoolExecutor(2) as pool_tasks:
        calls = [pool_tasks.submit(fetch_gee, path, pool, probes), pool_tasks.submit(fetch_mpc, path, probes)]
        for future in calls:
            future.result()
    return path, info, originals, latest, duplicates
