"""Read-only catalog and input alignment for the monthly Landsat run."""
import csv
import hashlib
import importlib.util
import json
import sqlite3
import sys
import zlib
from bisect import bisect_left
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from urllib.parse import unquote, urlsplit

APP_ID = 0x4C4D5043
SCOPES = "2/landsat-c2-l2/5"
MISSIONS = ("LT04", "LT05", "LE07", "LC08", "LC09")
QUEUES = ("ph_alk", "other_only")
OPTIONAL = ("sample_timestamp_utc", "date_precision", "coordinate_crs", "sample_phase")


def utcnow():
    return datetime.now(timezone.utc).isoformat()


def standard_json(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def packed(value):
    return zlib.compress(standard_json(value).encode("utf-8"), 4)


def unpacked(blob):
    return json.loads(zlib.decompress(blob))


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def file_stamp(path):
    stat = path.stat()
    return {"path": str(path.resolve()), "size": stat.st_size, "mtime_ns": stat.st_mtime_ns}


def open_read(path, frozen=False):
    path = path.resolve()
    wal = path.with_name(path.name + "-wal")
    if frozen and wal.exists() and wal.stat().st_size:
        raise ValueError(f"Snapshot has an uncheckpointed WAL: {path}")
    db = sqlite3.connect(path.as_uri() + ("?mode=ro&immutable=1" if frozen else "?mode=ro"), uri=True)
    db.execute("PRAGMA query_only=ON")
    return db


def open_write(path):
    db = sqlite3.connect(path, timeout=60, uri=True)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    db.execute("PRAGMA foreign_keys=ON")
    return db


@contextmanager
def writer_lock(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+b") as stream:
        stream.seek(0)
        if sys.platform == "win32":
            import msvcrt

            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            try:
                yield
            finally:
                stream.seek(0)
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            yield


@lru_cache(maxsize=1)
def load_legacy(path):
    spec = importlib.util.spec_from_file_location("legacy_v32_science", path)
    if spec is None or spec.loader is None:
        raise ValueError(f"Cannot load V3.2 science backend: {path}")
    spec.loader.exec_module(importlib.util.module_from_spec(spec))
    mpc = sys.modules["landsat_mpc_pipeline"]
    mpc.load_backend()
    return mpc, sys.modules["landsat_mpc_optimized_io"], sys.modules["landsat_mpc_scene_reuse"]


class CatalogError(ValueError):
    pass


class Catalog:
    """Pin the V1.3 artifacts. Complete empty tiles are valid results."""

    def __init__(self, directory):
        self.directory = directory.resolve()
        self.db_path = self.directory / "catalog.sqlite"
        manifest_path = self.directory / "run_manifest.json"
        manifest = read_json(manifest_path)
        if (
            manifest.get("state") != "complete"
            or manifest.get("kind") != "landsat-mpc-catalog-query"
            or manifest.get("version") != 1
            or manifest.get("grid_degrees") != 5
            or manifest.get("window_days") != 10
            or manifest.get("collection") != "landsat-c2-l2"
        ):
            raise ValueError("A complete V1.3 catalog with the production spatial/time settings is required")
        scopes_path = Path(manifest["inputs"]["scopes"])
        if not scopes_path.is_absolute():
            scopes_path = self.directory / scopes_path
        with scopes_path.open(encoding="utf-8-sig", newline="") as stream:
            self.keys = {
                f"{SCOPES}/{int(row['x'])}/{int(row['y'])}/{row['month']}"
                for row in csv.DictReader(stream)
            }
        if len(self.keys) != manifest["scopes_requested"]:
            raise ValueError("Catalog manifest and scope counts differ")
        self.identity = {
            "catalog_file": file_stamp(self.db_path),
            "manifest_sha256": digest(manifest_path),
            "scopes_sha256": digest(scopes_path),
            "scopes": len(self.keys),
        }
        self.db = open_read(self.db_path, frozen=True)
        actual = self.db.execute("PRAGMA application_id").fetchone()[0]
        version = self.db.execute("PRAGMA user_version").fetchone()[0]
        if (actual, version) != (APP_ID, 1):
            self.db.close()
            raise ValueError("Unexpected catalog schema")

    def close(self):
        self.db.close()

    def items(self, key):
        if key not in self.keys:
            raise CatalogError("scope_outside_manifest")
        hit = self.db.execute(
            "SELECT state,item_count,payload_sha256,items,source,snapshot_id "
            "FROM tile_status LEFT JOIN tiles USING(key) WHERE key=?",
            (key,),
        ).fetchone()
        if hit is None or hit[0] != "complete" or hit[3] is None:
            raise CatalogError("missing_or_incomplete_scope")
        state, count, checksum, blob, source, snapshot = hit
        try:
            raw = zlib.decompress(blob)
            if hashlib.sha256(raw).hexdigest() != checksum:
                raise CatalogError("scope_payload_checksum_mismatch")
            items = json.loads(raw)
        except (zlib.error, UnicodeError, json.JSONDecodeError) as exc:
            raise CatalogError("invalid_scope_payload") from exc
        if not isinstance(items, list) or len(items) != count:
            raise CatalogError("scope_item_count_mismatch")
        return items, {"source": source, "snapshot": snapshot, "sha256": checksum}


INPUT_SCHEMA = """
CREATE TABLE IF NOT EXISTS settings (name TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS input_file (
    id INTEGER PRIMARY KEY, queue TEXT NOT NULL, path TEXT UNIQUE NOT NULL,
    sha256 TEXT NOT NULL, rows INTEGER NOT NULL, stamp TEXT NOT NULL, scanned INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS observation (
    id INTEGER PRIMARY KEY, file_id INTEGER NOT NULL REFERENCES input_file(id),
    source_row INTEGER NOT NULL, record_id TEXT, lon REAL, lat REAL, day TEXT,
    instant TEXT, start TEXT, end TEXT, status TEXT NOT NULL, notes TEXT NOT NULL,
    UNIQUE(file_id,source_row));
CREATE INDEX IF NOT EXISTS observation_record ON observation(record_id);
CREATE TABLE IF NOT EXISTS route (
    month TEXT NOT NULL, x INTEGER NOT NULL, y INTEGER NOT NULL,
    obs INTEGER NOT NULL REFERENCES observation(id), PRIMARY KEY(month,x,y,obs)) WITHOUT ROWID;
"""

MONTH_SCHEMA = """
CREATE TABLE IF NOT EXISTS scope (
    key TEXT PRIMARY KEY, cursor INTEGER NOT NULL DEFAULT 0,
    evidence TEXT NOT NULL, done INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS catalog_issue (
    key TEXT PRIMARY KEY, reason TEXT NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS scene (
    id INTEGER PRIMARY KEY, asset TEXT UNIQUE NOT NULL, instant TEXT NOT NULL,
    item_id TEXT NOT NULL, product TEXT NOT NULL, physical TEXT NOT NULL, identity TEXT NOT NULL, item BLOB NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending', grid TEXT, error TEXT);
CREATE INDEX IF NOT EXISTS scene_order ON scene(instant,item_id,product,asset);
CREATE TABLE IF NOT EXISTS scene_dispatch (
    scene_id INTEGER PRIMARY KEY REFERENCES scene(id), eligibility TEXT NOT NULL CHECK(eligibility IN ('mpc','both')),
    reason TEXT NOT NULL, gee_product TEXT, owner TEXT CHECK(owner IN ('mpc','gee')));
CREATE TABLE IF NOT EXISTS dispatch_probe (
    batch TEXT PRIMARY KEY, attempts INTEGER NOT NULL, next_at REAL NOT NULL, reason TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS scene_asset_version (scene_id INTEGER PRIMARY KEY REFERENCES scene(id), source TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS pair (
    scene_id INTEGER NOT NULL REFERENCES scene(id), obs INTEGER NOT NULL,
    key TEXT NOT NULL UNIQUE, scope_key TEXT NOT NULL REFERENCES scope(key),
    PRIMARY KEY(scene_id,obs)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS pair_observation ON pair(obs);
CREATE TABLE IF NOT EXISTS work (
    scene_id INTEGER NOT NULL REFERENCES scene(id), band TEXT NOT NULL, operation TEXT NOT NULL,
    block_row INTEGER NOT NULL, block_col INTEGER NOT NULL, state TEXT NOT NULL,
    attempts INTEGER NOT NULL, next_at REAL, code TEXT, http_status INTEGER,
    grid TEXT, cells BLOB, source TEXT,
    PRIMARY KEY(scene_id,band,operation,block_row,block_col)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS attempt (
    id INTEGER PRIMARY KEY, scene_id INTEGER NOT NULL REFERENCES scene(id), band TEXT NOT NULL,
    operation TEXT NOT NULL, block_row INTEGER NOT NULL, block_col INTEGER NOT NULL,
    ordinal INTEGER NOT NULL, timestamp TEXT NOT NULL, state TEXT NOT NULL,
    code TEXT, http_status INTEGER, affected_cells INTEGER, source TEXT, next_at REAL,
    UNIQUE(scene_id,band,operation,block_row,block_col,ordinal));
CREATE INDEX IF NOT EXISTS work_due ON work(scene_id,state,next_at);
CREATE TABLE IF NOT EXISTS month_setting (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS provider_evidence (
    source TEXT PRIMARY KEY, evidence TEXT NOT NULL);
"""


def bind_run(db, settings, key="contract"):
    db.executescript(INPUT_SCHEMA)
    value = standard_json(settings)
    saved = db.execute("SELECT value FROM settings WHERE name=?", (key,)).fetchone()
    if saved and saved[0] != value:
        raise ValueError("Run inputs, catalog, cache or science code changed; use a new run directory")
    with db:
        db.execute("INSERT OR IGNORE INTO settings VALUES (?,?)", (key, value))


def source_specs(path):
    saved = read_json(path)
    contract = saved.get("contract", saved)
    science = contract.get("science")
    if science is not None:
        expected = {
            "search_days": 10, "tile_degrees": 5, "size": 3,
            "missions": list(MISSIONS), "include_tier2": True,
        }
        if any(science.get(k) != v for k, v in expected.items()):
            raise ValueError("Input manifest science differs from the approved matching rules")
    sources = contract["sources"]
    if set(sources) != set(QUEUES):
        raise ValueError("Input manifest must contain the two existing source queues")
    files = []
    for queue in QUEUES:
        for item in sources[queue]:
            p = Path(item["path"]).resolve()
            files.append((queue, p, item["sha256"], int(item["rows"])))
    if len({p for _, p, _, _ in files}) != len(files):
        raise ValueError("Duplicate path in source manifest")
    return files


def index_sources(db, files, mpc, limit, check_space):
    for path, stamp in db.execute("SELECT path,stamp FROM input_file WHERE scanned=1"):
        if json.loads(stamp) != file_stamp(Path(path)):
            raise ValueError(f"Previously indexed source changed: {path}")
    if db.execute("SELECT 1 FROM settings WHERE name='indexed'").fetchone():
        return
    import pyarrow as pa
    import pyarrow.parquet as pq

    remaining = dict.fromkeys(QUEUES, limit)
    for file_id, (queue, path, sha, rows) in enumerate(files, 1):
        budget = remaining[queue]
        expected = min(rows, budget) if budget is not None else rows
        if budget is not None:
            remaining[queue] -= expected
        if expected == 0 or db.execute("SELECT 1 FROM input_file WHERE id=? AND scanned=1", (file_id,)).fetchone():
            continue
        check_space()
        stamp = file_stamp(path)
        if digest(path) != sha:
            raise ValueError(f"Source checksum differs: {path}")
        parquet = pq.ParquetFile(path)
        if parquet.metadata.num_rows != rows:
            raise ValueError(f"Source row count differs: {path}")
        cols = [*mpc.REQUIRED_INPUT, *(c for c in OPTIONAL if c in parquet.schema_arrow.names)]
        with db:
            db.execute("INSERT INTO input_file VALUES (?,?,?,?,?,?,0)",
                       (file_id, queue, str(path), sha, expected, standard_json(stamp)))
            row_number = 0
            for batch in parquet.iter_batches(columns=cols, batch_size=8192):
                check_space()
                table = pa.Table.from_batches([batch]).slice(0, expected - row_number)
                for row in mpc.prepare_observations(table, 10, set()):
                    row_number += 1
                    start = row["search_start_utc"]
                    end = row["search_end_utc_exclusive"]
                    instant = row["sample_timestamp_utc"]
                    record = row["record_id"] if isinstance(row["record_id"], str) else None
                    locator = db.execute(
                        "INSERT INTO observation(file_id,source_row,record_id,lon,lat,day,instant,start,end,status,notes) "
                        "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        (file_id, row_number, record, row["longitude"], row["latitude"], str(row["date_label"]),
                         instant.isoformat() if instant else None, start.isoformat() if start else None,
                         end.isoformat() if end else None, "valid" if start else "input_anomaly",
                         standard_json(row["input_anomaly_reasons"])),
                    ).lastrowid
                    db.executemany("INSERT INTO route VALUES (?,?,?,?)", (
                        (month.strftime("%Y-%m"), x, y, locator) for x, y, month in mpc.tile_months(row, 5)
                    ))
                if row_number == expected:
                    break
            if row_number != expected or stamp != file_stamp(path):
                raise ValueError(f"Source changed during indexing: {path}")
            db.execute("UPDATE input_file SET scanned=1 WHERE id=?", (file_id,))
        print(f"indexed {queue}/{path.name}: {row_number}", flush=True)
    with db:
        db.execute(
            "UPDATE observation SET status='duplicate_record_id' WHERE record_id IN "
            "(SELECT record_id FROM observation WHERE record_id IS NOT NULL AND record_id<>'' "
            "GROUP BY record_id HAVING count(*)>1)"
        )
        db.execute("INSERT INTO settings VALUES ('indexed','true')")


def iter_months(db, month_filter=None):
    month = month_filter or db.execute("SELECT min(month) FROM route").fetchone()[0]
    while month is not None:
        if db.execute("SELECT 1 FROM route WHERE month=? LIMIT 1", (month,)).fetchone():
            yield month
        if month_filter:
            break
        month = db.execute("SELECT min(month) FROM route WHERE month>?", (month,)).fetchone()[0]


def scene_rows(mpc, raw_items, month):
    results = {}
    for raw in raw_items:
        item_id = raw.get("id", "?") if isinstance(raw, dict) else "?"
        try:
            props = raw["properties"]
            platform = props.get("platform")
            if platform not in mpc.PLATFORMS or mpc.PLATFORMS[platform] not in MISSIONS:
                continue
            if props.get("landsat:collection_category") not in ("T1", "T2"):
                continue
            item = mpc.Item.from_dict(raw)
            if not item.datetime or not item.geometry or item.collection_id != "landsat-c2-l2":
                raise ValueError("missing date, geometry or expected collection")
            instant = item.datetime.astimezone(timezone.utc)
            if instant.strftime("%Y-%m") != month:
                raise ValueError("item outside declared acquisition month")
            footprint = mpc.shape(item.geometry)
            if footprint.is_empty:
                raise ValueError("empty geometry")
            # Preserve the original covers rule, including STAC fallback footprints.
            metadata, assets = mpc.scene_metadata(item)
            product = metadata[1]["LANDSAT_PRODUCT_ID"]
            versions = mpc.product_prefixes(
                unquote(urlsplit(a.href).path).rsplit("/", 1)[-1] for a in item.assets.values()
            )
            version = next(iter(versions)) if len(versions) == 1 else ""
            asset = f"{mpc.STAC_URL}/collections/{item.collection_id}/items/{item.id}#{version}"
            identity = hashlib.sha256(standard_json({
                "geometry": item.geometry, "assets": assets, "metadata": metadata[1],
                "projection": {k: v for k, v in props.items() if k.startswith("proj:")},
            }).encode()).hexdigest()
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError) as exc:
            raise CatalogError(f"invalid_item:{item_id}:{type(exc).__name__}") from exc
        if asset in results and results[asset][5] != identity:
            raise CatalogError(f"conflicting_product_metadata:{item.id}:{product}")
        if asset not in results:
            results[asset] = (instant.isoformat(), item.id, product, asset,
                              metadata[1]["LANDSAT_SCENE_ID"], identity, mpc.prep(footprint), raw)
    return sorted(results.values(), key=lambda s: s[:4])


def plan_month(inputs, output, catalog, month, mpc, check_space):
    from shapely.errors import GEOSException

    output.executescript(MONTH_SCHEMA)
    if output.execute("SELECT 1 FROM month_setting WHERE key='sealed'").fetchone():
        return True
    tiles = inputs.execute(
        "SELECT DISTINCT x,y FROM route WHERE month=? ORDER BY x,y", (month,)
    ).fetchall()
    for x, y in tiles:
        check_space()
        key = f"{SCOPES}/{x}/{y}/{month}"
        old = output.execute("SELECT cursor,evidence,done FROM scope WHERE key=?", (key,)).fetchone()
        if old and old[2]:
            continue
        try:
            raw, evidence = catalog.items(key)
            if old and old[1] != standard_json(evidence):
                raise CatalogError("scope_changed_since_checkpoint")
            scenes = scene_rows(mpc, raw, month)
            instants = [s[0] for s in scenes]
            with output:
                output.execute("INSERT OR IGNORE INTO scope(key,evidence) VALUES (?,?)", (key, standard_json(evidence)))
            rows = inputs.execute(
                "SELECT o.id,o.record_id,o.lon,o.lat,o.start,o.end FROM route r "
                "JOIN observation o ON o.id=r.obs WHERE r.month=? AND r.x=? AND r.y=? "
                "AND r.obs>? AND o.status='valid' ORDER BY r.obs",
                (month, x, y, old[0] if old else 0),
            )
            ids = {}
            while batch := rows.fetchmany(2048):
                check_space()
                with output:
                    for obs_id, record, lon, lat, start, end in batch:
                        point = mpc.Point(lon, lat)
                        for instant, item, product, asset, physical, identity, footprint, raw in scenes[
                            bisect_left(instants, start):bisect_left(instants, end)
                        ]:
                            if not footprint.covers(point):
                                continue
                            if asset not in ids:
                                output.execute(
                                    "INSERT OR IGNORE INTO scene(asset,instant,item_id,product,physical,identity,item) "
                                    "VALUES (?,?,?,?,?,?,?)",
                                    (asset, instant, item, product, physical, identity, packed(raw)),
                                )
                                ids[asset] = output.execute(
                                    "SELECT id,identity FROM scene WHERE asset=?", (asset,)
                                ).fetchone()
                            scene_id, seen_identity = ids[asset]
                            if identity != seen_identity:
                                raise CatalogError(f"conflicting_product_metadata:{item}:{product}")
                            output.execute("INSERT INTO pair VALUES (?,?,?,?)", (scene_id, obs_id, mpc.stable_id(record, asset), key))
                    output.execute("UPDATE scope SET cursor=? WHERE key=?", (batch[-1][0], key))
            with output:
                output.execute("UPDATE scope SET done=1 WHERE key=?", (key,))
                output.execute("DELETE FROM catalog_issue WHERE key=?", (key,))
        except (CatalogError, GEOSException) as exc:
            with output:
                output.execute(
                    "INSERT OR REPLACE INTO catalog_issue VALUES (?,?,?)", (key, str(exc), utcnow())
                )
            print(f"catalog issue {key}: {exc}", flush=True)
    done = output.execute("SELECT count(*) FROM scope WHERE done=1").fetchone()[0]
    if done != len(tiles):
        return False
    with output:
        output.execute("INSERT INTO month_setting VALUES ('sealed',?)", (utcnow(),))
    return True

