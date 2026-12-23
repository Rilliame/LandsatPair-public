#!/usr/bin/env python3
"""Landsat MPC catalog preparation and query entry point."""
import argparse
from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import csv
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from functools import lru_cache
import hashlib
from itertools import groupby
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
from time import perf_counter, sleep
from urllib.parse import unquote, urlsplit
import zlib

import pyarrow.parquet as pq
from pystac_client import Client
from pystac_client.stac_api_io import StacApiIO
from shapely.errors import GEOSException
from urllib3.util.retry import Retry

from catalog_snapshot import Snapshot, json_text, local_month, prepare, unsigned_assets, utc
from geoparquet_inventory import COLLECTION, STAC, emit, ensure_space, utcnow

WIDTH = 5
CATALOG_START = datetime(1982, 8, 22, tzinfo=timezone.utc)
APP_ID = 0x4C4D5043
SCHEMA_VERSION = 1
MANIFEST_KIND = "landsat-mpc-catalog-query"
WGS84 = {"WGS 1984", "EPSG:4326 (WGS84)", "WGS1984", "WGS 84", "WGS84", "EPSG:4326"}
REFLECTANCE_SUFFIX = re.compile(r"_SR_B[1-7]\.TIF$", re.IGNORECASE)


@dataclass(frozen=True, order=True)
class Scope:
    start: datetime
    x: int
    y: int

    @classmethod
    def parse(cls, x, y, month):
        x, y = int(x), int(y)
        if not (0 <= x < 360 // WIDTH and 0 <= y < 180 // WIDTH):
            raise ValueError(f"格网超出范围 ({x}, {y})")
        if not re.fullmatch(r"[0-9]{4}-[0-9]{2}", month):
            raise ValueError(f"月份应为 YYYY-MM，收到 {month!r}")
        return cls(utc(month + "-01T00:00:00Z"), x, y)

    @property
    def end(self):
        return (self.start.replace(day=28) + timedelta(days=4)).replace(day=1)

    @property
    def month(self):
        return self.start.date().isoformat()[:7]

    @property
    def key(self):
        return f"2/{COLLECTION}/{WIDTH}/{self.x}/{self.y}/{self.month}"

    @property
    def bounds(self):
        left, bottom = self.x * WIDTH - 180, self.y * WIDTH - 90
        return left, bottom, left + WIDTH, bottom + WIDTH


@lru_cache(maxsize=16384)
def search_window(day, instant, days):
    if isinstance(instant, str):
        try:
            instant = None if instant.endswith("-00:00") else datetime.fromisoformat(instant)
        except ValueError:
            instant = None
    margin = timedelta(days=days)
    if isinstance(instant, datetime) and instant.utcoffset() is not None:
        try:
            instant = instant.astimezone(timezone.utc)
        except (OverflowError, ValueError):
            instant = None
    else:
        instant = None
    if instant is not None:
        return instant - margin, instant + margin + timedelta(milliseconds=1)
    day = day.isoformat() if type(day) is date else day
    if isinstance(day, str):
        parsed = date.fromisoformat(day)
        if parsed.isoformat() == day:
            day_start = datetime.combine(parsed, time.min, tzinfo=timezone.utc)
            uncertainty = timedelta(hours=14)
            return day_start - uncertainty - margin, day_start + timedelta(days=1) + uncertainty + margin
    raise ValueError("缺少可用的采样日期或 UTC 时刻")


def observation_scopes(row, days):
    if not isinstance(row["record_id"], str) or not row["record_id"].strip():
        raise ValueError("实测记录没有有效 ID")
    lon, lat = row["longitude"], row["latitude"]
    if not all(type(value) in (int, float) and -limit <= value <= limit for value, limit in ((lon, 180), (lat, 90))):
        raise ValueError("坐标超出经纬度范围")
    if "coordinate_crs" in row:
        crs = str(row["coordinate_crs"] or "").strip().upper()
        if crs not in WGS84 and not crs.startswith("EPSG:4326 TRANSFORMED FROM "):
            raise ValueError("坐标系不是经核实的 WGS84")
    if row.get("date_precision", "day") not in {"day", "hour", "minute", "second"}:
        raise ValueError("日期精度不受支持")
    if row.get("sample_phase", "comparison") not in {"diagnostic", "comparison"}:
        raise ValueError("记录阶段不受支持")
    start, end = search_window(row["date_label"], row.get("sample_timestamp_utc"), days)
    x = min(int((lon + 180) // WIDTH), 360 // WIDTH - 1)
    y = min(int((lat + 90) // WIDTH), 180 // WIDTH - 1)
    start = max(start, CATALOG_START).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    if end <= CATALOG_START:
        return
    while start < end:
        scope = Scope(start, x, y)
        yield scope
        start = scope.end


def discover(args):
    scopes, counts = set(), Counter()
    if args.scopes:
        with args.scopes.open(encoding="utf-8-sig", newline="") as stream:
            for line, row in enumerate(csv.DictReader(stream), 2):
                try:
                    scopes.add(Scope.parse(row["x"], row["y"], row["month"]))
                except (KeyError, TypeError, ValueError, OverflowError) as error:
                    raise ValueError(f"格网清单第 {line} 行无效，{error}") from None
                counts["csv_rows"] += 1
    inputs = set()
    for path in args.observations:
        if path.is_dir():
            found = list(path.rglob("*.parquet"))
        else:
            found = [path] if path.is_file() and path.suffix.lower() == ".parquet" else []
        if not found:
            raise ValueError(f"未找到实测 Parquet 输入 {path}")
        inputs.update(item.resolve() for item in found)
    required = ("record_id", "longitude", "latitude", "date_label")
    optional = ("sample_timestamp_utc", "date_precision", "coordinate_crs", "sample_phase")
    for path in sorted(inputs):
        with pq.ParquetFile(path) as file:
            names = set(file.schema_arrow.names)
            missing = set(required) - names
            if missing:
                raise ValueError(f"{path} 缺少实测字段 {sorted(missing)}")
            columns = list(required) + [key for key in optional if key in names]
            for batch in file.iter_batches(batch_size=65536, columns=columns):
                for row in batch.to_pylist():
                    counts["observation_rows"] += 1
                    try:
                        scopes.update(observation_scopes(row, args.window_days))
                    except (ValueError, OverflowError):
                        counts["observation_anomalies"] += 1
    counts["observation_files"] = len(inputs)
    return sorted(scopes), dict(counts)


def item_identity(item):
    versions = set()
    for asset in item["assets"].values():
        name = unquote(urlsplit(asset["href"]).path).rsplit("/", 1)[-1]
        if REFLECTANCE_SUFFIX.search(name):
            versions.add(REFLECTANCE_SUFFIX.sub("", name))
    return item["id"], tuple(sorted(versions))


def item_index(items):
    return {item_identity(item): item for item in items}


def comparable(item):
    # Retain exact geometry, asset URLs and property JSON for scene-key compatibility.
    return json_text({
        "geometry": item["geometry"], "bbox": item["bbox"], "properties": item["properties"],
        "asset_hrefs": {key: asset["href"] for key, asset in item["assets"].items()},
    })


def compare(local, online):
    left, right = item_index(local), item_index(online)
    return {
        "local_only": len(left.keys() - right.keys()),
        "online_only": len(right.keys() - left.keys()),
        "changed": sum(comparable(left[k]) != comparable(right[k]) for k in left.keys() & right.keys()),
    }


class Online:
    def __init__(self, min_interval):
        self.client = None
        self.min_interval = min_interval
        self.next_query = 0.0
        self.pages = 0

    def fetch(self, scope):
        sleep(max(0, self.next_query - perf_counter()))
        try:
            if self.client is None:
                retries = Retry(total=3, status_forcelist=(429, 500, 502, 503, 504),
                                allowed_methods=("GET", "POST"), backoff_factor=1,
                                respect_retry_after_header=True)
                self.client = Client.open(STAC, stac_io=StacApiIO(timeout=45, max_retries=retries))
            search = self.client.search(collections=[COLLECTION], bbox=list(scope.bounds),
                                        datetime=(scope.start, scope.end), limit=200)
            items = {}
            for number, page in enumerate(search.pages_as_dicts(), 1):
                self.pages += 1
                if number > 100:
                    raise RuntimeError("在线分页超过 100 页，结果未提交")
                for item in page["features"]:
                    if item.get("collection") != COLLECTION:
                        raise ValueError("在线结果包含其他集合")
                    unsigned_assets(item)
                    items[item_identity(item)] = item
            return list(items.values())
        finally:
            self.next_query = perf_counter() + self.min_interval


@contextmanager
def locked(directory):
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / ".catalog.lock").open("a+b") as lock:
        if os.name == "nt":
            import msvcrt

            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def init_db(path):
    if path.exists():
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as check:
            if (check.execute("PRAGMA application_id").fetchone()[0] != APP_ID
                    or check.execute("PRAGMA user_version").fetchone()[0] != SCHEMA_VERSION):
                raise ValueError("已有 catalog.sqlite 不是此入口的目录库，请选独立输出目录")
    db = sqlite3.connect(path)
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript(f"""
        BEGIN;
        PRAGMA application_id={APP_ID};
        PRAGMA user_version={SCHEMA_VERSION};
        CREATE TABLE IF NOT EXISTS tiles (key TEXT PRIMARY KEY, items BLOB NOT NULL);
        CREATE TABLE IF NOT EXISTS tile_status (
            key TEXT PRIMARY KEY, state TEXT NOT NULL, source TEXT,
            reason TEXT NOT NULL, snapshot_id TEXT, verified_at TEXT NOT NULL,
            item_count INTEGER, payload_sha256 TEXT, note TEXT
        );
        COMMIT;
    """)
    return db


def archived_through(snapshot, recent_days, now):
    margin = timedelta(days=recent_days)
    cutoff = now - margin
    return min(cutoff, snapshot.watermark - margin) if snapshot else cutoff


def cached(db, scope, snapshot_id, oldest, local_allowed, archive_cutoff):
    row = db.execute(
        "SELECT t.source,t.snapshot_id,t.verified_at FROM tile_status t JOIN tiles s USING (key) "
        "WHERE t.key=? AND t.state='complete'", (scope.key,)
    ).fetchone()
    if not row:
        return None
    source, pinned, verified_at = row
    if source == "legacy":
        # The previous writer recorded no per-tile query time.
        return source if scope.end <= archive_cutoff else None
    if utc(verified_at) < oldest:
        return None
    if source == "geoparquet" and (not local_allowed or pinned != snapshot_id):
        return None
    return source


def put_complete(db, key, payload, source, reason, snapshot_id, count, digest, note):
    db.execute("INSERT OR REPLACE INTO tiles(key,items) VALUES (?,?)", (key, payload))
    db.execute("INSERT OR REPLACE INTO tile_status VALUES (?,?,?,?,?,?,?,?,?)", (
        key, "complete", source, reason, snapshot_id, utcnow(), count, digest,
        json_text(note) if note is not None else None
    ))


def pack_complete(scope, items, source, reason, snapshot_id, note):
    unique = item_index(items)
    raw = json_text([unique[key] for key in sorted(unique)]).encode("utf-8")
    return (scope.key, zlib.compress(raw, 4), source, reason, snapshot_id, len(unique),
            hashlib.sha256(raw).hexdigest(), note)


def commit_completed(db, directory, pending, counts):
    if not pending:
        return 0
    ensure_space(directory, sum(len(row[1]) for row in pending) + 2**20)
    deltas = Counter()
    for _, _, source, reason, *_ in pending:
        deltas[source] += 1
        deltas[f"route_{reason}"] += 1
    with db:
        for row in pending:
            put_complete(db, *row)
    pending.clear()
    counts.update(deltas)
    return 1


def predecessor_tiles(path):
    connection = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=10)
    try:
        connection.execute("PRAGMA query_only=ON")
        identity = connection.execute("SELECT value FROM index_info WHERE key='id'").fetchone()
        columns = {row[1]: (row[2].upper(), row[5]) for row in connection.execute("PRAGMA table_info(tiles)")}
        if (not identity or not re.fullmatch(r"[0-9a-fA-F]{32}", identity[0])
                or columns.get("key") != ("TEXT", 1) or columns.get("items") != ("BLOB", 0)):
            raise ValueError(f"不支持的前序目录库格式 {path}")
        return connection, identity[0]
    except BaseException:
        connection.close()
        raise


def check_legacy_payload(payload):
    raw = zlib.decompress(payload)
    items = json.loads(raw)
    if not isinstance(items, list):
        raise ValueError("前序条目不是 STAC Item 列表")
    for item in items:
        if (item["collection"] != COLLECTION or item["type"] != "Feature" or not item["id"]
                or not isinstance(item["geometry"], dict) or len(item["bbox"]) != 4
                or not item["properties"]["datetime"] or not isinstance(item["assets"], dict)
                or not item["assets"] or any("?" in a["href"] or "#" in a["href"] for a in item["assets"].values())):
            raise ValueError("前序 STAC 条目缺少可复用信息")
    return len(items), hashlib.sha256(raw).hexdigest()


def inherit(args):
    directory = args.out.resolve()
    snapshot = Snapshot(args.snapshot_dir) if args.snapshot_dir else None
    cutoff = archived_through(snapshot, args.recent_days, datetime.now(timezone.utc))
    db_path = directory / "catalog.sqlite"
    manifest_path = directory / "inherit_manifest.json"
    ensure_space(directory, 2**20)
    totals = Counter()
    manifest = {
        "kind": "landsat-mpc-catalog-inheritance", "state": "running", "catalog": db_path.name,
        "collection": COLLECTION, "grid_degrees": WIDTH, "started_utc": utcnow(),
        "recent_days": args.recent_days, "historical_cutoff_utc": cutoff.isoformat(),
        "snapshot_inventory": str(snapshot.directory / "inventory.json") if snapshot else None,
        "sources": [], "totals": {}, "rejected_examples": [],
    }
    with closing(init_db(db_path)) as db:
        emit(manifest_path, manifest)
        so_far = {row[0] for row in db.execute(
            "SELECT t.key FROM tiles t JOIN tile_status s USING (key) WHERE s.state='complete'"
        )}
        try:
            for path in args.from_catalog:
                path = path.resolve()
                previous, archive_id = predecessor_tiles(path)
                details = {"path": str(path), "index_id": archive_id}
                source = {**details, "state": "importing", "counts": {}}
                manifest["sources"].append(source)
                counts = Counter()
                last_key = ""
                with closing(previous):
                    source["rows_before_scan"] = previous.execute("SELECT count(*) FROM tiles").fetchone()[0]
                    while True:
                        # Release the predecessor read at each batch so its live writer can checkpoint.
                        batch = previous.execute(
                            "SELECT key,items FROM tiles WHERE key > ? ORDER BY key LIMIT 64", (last_key,)
                        ).fetchall()
                        if not batch:
                            break
                        last_key = batch[-1][0]
                        validated = []
                        for key, payload in batch:
                            counts["scanned"] += 1
                            if key in so_far:
                                counts["already_present"] += 1
                                continue
                            try:
                                _, _, _, x, y, month = key.split("/")
                                scope = Scope.parse(x, y, month)
                                if key != scope.key or scope.end <= CATALOG_START:
                                    raise ValueError("目录键或格网口径不兼容")
                                if scope.end > cutoff:
                                    counts["recent_deferred"] += 1
                                    continue
                                item_count, digest = check_legacy_payload(payload)
                            except (KeyError, TypeError, ValueError, AttributeError, OverflowError, zlib.error) as error:
                                counts["unusable"] += 1
                                if len(manifest["rejected_examples"]) < 12:
                                    manifest["rejected_examples"].append({"key": key, "error": str(error)})
                                continue
                            validated.append((key, payload, item_count, digest))
                        ensure_space(directory, sum(len(row[1]) for row in validated) + 2**20)
                        with db:
                            for key, payload, item_count, digest in validated:
                                put_complete(db, key, payload, "legacy", "predecessor_catalog", None, item_count,
                                             digest, {"predecessor": details, "original_verified_at": None})
                        for key, _, item_count, _ in validated:
                            so_far.add(key)
                            counts["imported"] += 1
                            counts["item_records"] += item_count
                            counts["empty_imported"] += item_count == 0
                        source["counts"] = dict(counts)
                        if counts["scanned"] % 2048 == 0:
                            emit(manifest_path, manifest)
                            print(f"已读取 {counts['scanned']:,} 个前序分区，已继承 {counts['imported']:,}",
                                  flush=True)
                    source["rows_after_scan"] = previous.execute("SELECT count(*) FROM tiles").fetchone()[0]
                source["state"] = "scanned"
                totals.update(counts)
            db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            manifest["legacy_tiles_in_output"] = db.execute(
                "SELECT count(*) FROM tiles t JOIN tile_status s USING (key) "
                "WHERE s.state='complete' AND s.source='legacy'"
            ).fetchone()[0]
        except BaseException:
            manifest.update(state="incomplete", finished_utc=utcnow())
            emit(manifest_path, manifest)
            raise
    manifest.update(state="complete", totals=dict(totals), finished_utc=utcnow())
    emit(manifest_path, manifest)
    print(f"已继承 {totals['imported']:,} 个历史分区，近期待查 {totals['recent_deferred']:,} 个",
          flush=True)


def write_failed(db, scope, reason, snapshot_id, error):
    with db:
        db.execute("DELETE FROM tiles WHERE key=?", (scope.key,))
        db.execute("INSERT OR REPLACE INTO tile_status VALUES (?,?,?,?,?,?,?,?,?)", (
            scope.key, "failed", None, reason, snapshot_id, utcnow(), None, None,
            json_text({"error": type(error).__name__, "detail": str(error)[:350]})
        ))


def prior_evidence(path):
    if path is None:
        return {}, {}
    data = json.loads(path.read_text(encoding="utf-8"))
    metrics = ("datetime_equal", "geometry_coord_equal", "all_property_json_equal",
               "canonical_scene_metadata_equal", "all_unsigned_asset_urls_equal")
    accepted = {}
    for case in data["cases"]:
        common = case["common"]
        if (case["C_online_fallback"] is False
                and case["online_rows"] == case["local_rows"] == common
                and all(case["equality"].get(k, 0) == common for k in metrics)):
            accepted[Scope.parse(*case["tile"])] = (case["part"], common)
    return accepted, {row["part"]: row for row in data["sample_files"]}


def audit_match(scope, items, parts, snapshot, audit, audited_files):
    evidence = audit.get(scope)
    if evidence is None or len(parts) != 1 or evidence != (parts[0].number, len(item_index(items))):
        return False
    part = parts[0]
    original = audited_files.get(part.number, {})
    return part.matches(original) and original.get("sha256") == snapshot.downloads[part.number]["sha256"]


def prefetch_months(db, scopes, snapshot, cutoff, oldest, args):
    """Bound the number of resident months and yield them in query order."""
    queue = deque()
    pool = ThreadPoolExecutor(max_workers=args.local_workers, thread_name_prefix="catalog-local")
    try:
        for month, group in groupby(scopes, key=lambda scope: scope.start):
            month_scopes = list(group)
            end = month_scopes[0].end
            eligible = snapshot is not None and end <= cutoff
            parts = snapshot.parts_for(month, end) if eligible else ()
            fingerprint = snapshot.fingerprint(parts) if parts else None
            to_query, hits = [], Counter()
            for scope in month_scopes:
                hit = None
                if not args.refresh and args.cache_hours > 0:
                    hit = cached(db, scope, fingerprint, oldest, bool(parts), cutoff)
                if hit:
                    hits[f"cached_{hit}"] += 1
                else:
                    to_query.append(scope)
            future = pool.submit(local_month, snapshot, parts, to_query) if parts and to_query else None
            queue.append((month_scopes, eligible, parts, fingerprint, to_query, hits, future))
            if len(queue) == args.local_workers:
                yield queue.popleft()
        while queue:
            yield queue.popleft()
    finally:
        pool.shutdown(wait=True, cancel_futures=True)


def query(args, scopes, inputs):
    snapshot = Snapshot(args.snapshot_dir) if args.snapshot_dir else None
    audit, audited_files = prior_evidence(args.verified_evidence)
    directory = args.out
    ensure_space(directory, 2**20)
    now = datetime.now(timezone.utc)
    oldest = now - timedelta(hours=args.cache_hours)
    cutoff = archived_through(snapshot, args.recent_days, now)
    db_path = directory / "catalog.sqlite"
    manifest_path = directory / "run_manifest.json"
    if manifest_path.exists():
        existing = json.loads(manifest_path.read_text(encoding="utf-8"))
        if existing.get("kind") != MANIFEST_KIND:
            raise ValueError("已有清单属于其他程序，请选独立输出目录")
    manifest = {
        "kind": MANIFEST_KIND, "version": SCHEMA_VERSION, "collection": COLLECTION,
        "state": "running", "started_utc": utcnow(),
        "catalog": db_path.name, "grid_degrees": WIDTH, "window_days": args.window_days,
        "recent_days": args.recent_days, "cache_hours": args.cache_hours, "stac_only_after": cutoff.isoformat(),
        "scopes_requested": len(scopes), "input_counts": inputs, "totals": {}, "stac_pages": 0,
        "execution": {"stac_interval": args.stac_interval, "stac_workers": 1,
                      "local_workers": args.local_workers, "sqlite_writers": 1,
                      "commit_batch": args.commit_batch},
        "footprint_policy": "tile_scoped_fallback",
        "sqlite_commits": 0,
        "inputs": {
            "scopes": str(args.scopes.resolve()) if args.scopes else None,
            "observations": [str(path.resolve()) for path in args.observations],
            "snapshot_inventory": str(snapshot.directory / "inventory.json") if snapshot else None,
            "verified_evidence": str(args.verified_evidence.resolve()) if args.verified_evidence else None,
            "inherited_catalog_manifest": "inherit_manifest.json" if
            (directory / "inherit_manifest.json").is_file() else None,
        },
    }
    counts = Counter()
    pending = []
    online = Online(args.stac_interval)
    db = init_db(db_path)

    def flush():
        manifest["sqlite_commits"] += commit_completed(db, directory, pending, counts)

    try:
        with closing(db):
            emit(manifest_path, manifest)
            print(f"目录调度：STAC 单并发，间隔 {args.stac_interval:g} 秒，本地 {args.local_workers} 路，"
                  f"SQLite 单写入者，最多 {args.commit_batch} 个分区一批", flush=True)
            with closing(prefetch_months(db, scopes, snapshot, cutoff, oldest, args)) as months:
                try:
                    for month_scopes, eligible, parts, fingerprint, to_query, hits, future in months:
                        counts.update(hits)
                        snapshot_objects = [
                            {"part": part.number, "object": part.name, "etag": part.etag,
                             "sha256": snapshot.downloads[part.number]["sha256"]}
                            for part in parts
                        ]
                        local, affected, local_error = {}, set(), None
                        if future is not None:
                            try:
                                local, affected = future.result()
                            except (ValueError, OSError, TypeError, KeyError, GEOSException) as error:
                                local_error = type(error).__name__
                        for scope in to_query:
                            local_items = local.get(scope, [])
                            note = None
                            can_audit_local = bool(parts) and local_error is None and scope not in affected
                            if can_audit_local and audit_match(
                                scope, local_items, parts, snapshot, audit, audited_files
                            ):
                                items, source, reason = local_items, "geoparquet", "prior_verified_evidence"
                            else:
                                reason = "verify_historical" if parts else (
                                    "unverified_coverage" if eligible else "online_route"
                                )
                                if local_error:
                                    reason, note = "unreadable_local", {"local_error": local_error}
                                elif scope in affected:
                                    reason, note = "invalid_footprint", {"local_error": "InvalidFootprint"}
                                try:
                                    items, source = online.fetch(scope), "stac"
                                except Exception as error:
                                    flush()
                                    write_failed(db, scope, reason, fingerprint, error)
                                    counts["failed"] += 1
                                    print(f"{scope.key} 在线查询失败，可原命令续跑", file=sys.stderr, flush=True)
                                    raise RuntimeError(f"{scope.key} 在线查询失败") from None
                                if can_audit_local:
                                    note = compare(local_items, items)
                                    if any(note.values()):
                                        reason = "snapshot_difference"
                                    else:
                                        items, source, reason = local_items, "geoparquet", "online_verified"
                            if snapshot_objects:
                                note = {**(note or {}), "snapshot_objects": snapshot_objects}
                            pending.append(pack_complete(scope, items, source, reason, fingerprint, note))
                            if len(pending) >= args.commit_batch:
                                flush()
                        flush()
                        manifest.update(totals=dict(counts), stac_pages=online.pages)
                        emit(manifest_path, manifest)
                        print(f"{month_scopes[0].month} 已检查 {len(month_scopes)} 个格网", flush=True)
                except KeyboardInterrupt:
                    flush()
                    raise
            db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
    except BaseException:
        manifest.update(state="incomplete", totals=dict(counts), stac_pages=online.pages, finished_utc=utcnow())
        emit(manifest_path, manifest)
        raise
    manifest.update(state="complete", totals=dict(counts), stac_pages=online.pages, finished_utc=utcnow())
    emit(manifest_path, manifest)
    print(f"目录查询完成，共 {len(scopes)} 个分区，结果位于 {db_path}", flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    snapshot = commands.add_parser("prepare", help="下载固定版本的 GeoParquet 目录文件")
    snapshot.add_argument("--snapshot-dir", type=Path, required=True)
    selection = snapshot.add_mutually_exclusive_group(required=True)
    selection.add_argument("--parts", nargs="+", type=int)
    selection.add_argument("--all", action="store_true")
    migration = commands.add_parser("inherit", help="继承前序版本已经写盘的历史目录")
    migration.add_argument("--from-catalog", type=Path, action="append", required=True,
                           help="前序版本的 catalog.sqlite，只读，可重复指定，优先级按传入顺序")
    migration.add_argument("--out", type=Path, required=True)
    migration.add_argument("--snapshot-dir", type=Path, help="按与正式查询一致的快照截止期继承")
    migration.add_argument("--recent-days", type=int, default=30)
    run = commands.add_parser("query", help="查询并持久化分区目录")
    run.add_argument("--snapshot-dir", type=Path)
    run.add_argument("--verified-evidence", type=Path, help="复用既有对照结果的 JSON")
    run.add_argument("--observations", type=Path, action="append", default=[], help="实测 Parquet 文件或目录，可重复指定")
    run.add_argument("--scopes", type=Path, help="含 x,y,month 的 CSV")
    run.add_argument("--out", type=Path, required=True)
    run.add_argument("--window-days", type=int, default=10)
    run.add_argument("--recent-days", type=int, default=30)
    run.add_argument("--cache-hours", type=float, default=168)
    run.add_argument("--stac-interval", type=float, default=0.5)
    run.add_argument("--local-workers", type=int, default=1, help="本地 GeoParquet 月份并发数")
    run.add_argument("--commit-batch", type=int, default=1, help="单次 SQLite 事务的最大分区数")
    run.add_argument("--refresh", action="store_true", help="忽略本轮范围内已写出的目录缓存")
    args = parser.parse_args(argv)
    try:
        if args.command == "prepare":
            with locked(args.snapshot_dir):
                prepare(args.snapshot_dir.resolve(), args.parts, args.all)
        elif args.command == "inherit":
            if not 0 <= args.recent_days <= 36500:
                parser.error("--recent-days 参数超出范围")
            for prior in args.from_catalog:
                if not prior.is_file():
                    parser.error(f"找不到前序目录库 {prior}")
                if args.out.resolve() == prior.resolve().parent:
                    parser.error("继承目标需要使用独立输出目录")
            with locked(args.out):
                inherit(args)
        else:
            if not (args.scopes or args.observations):
                parser.error("query 需要 --scopes 或 --observations")
            if (not 0 <= args.window_days <= 366 or not 0 <= args.recent_days <= 36500
                    or not 0 <= args.cache_hours <= 87600 or not 0 <= args.stac_interval <= 3600):
                parser.error("时间窗口或查询间隔参数超出范围")
            if args.local_workers < 1 or args.commit_batch < 1:
                parser.error("本地并发数与提交批量必须为正整数")
            if args.verified_evidence and not args.snapshot_dir:
                parser.error("--verified-evidence 需要 --snapshot-dir")
            scopes, counts = discover(args)
            if not scopes and not counts.get("csv_rows") and not counts.get("observation_rows"):
                parser.error("输入中没有记录")
            if not scopes and counts.get("observation_rows") == counts.get("observation_anomalies"):
                parser.error("实测输入没有通过校验的记录")
            with locked(args.out):
                query(args, scopes, counts)
    except KeyboardInterrupt:
        print("目录查询已中断，已提交的分区可续用", file=sys.stderr)
        return 130
    except (OSError, RuntimeError, ValueError, KeyError, sqlite3.Error) as error:
        print(f"目录处理失败，{error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
