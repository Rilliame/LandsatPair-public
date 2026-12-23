"""Prepare and query a pinned MPC GeoParquet snapshot."""
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
from threading import Lock
import time
from urllib.parse import quote, urlsplit, urlunsplit

import numpy as np
import pyarrow as pa
import pyarrow.dataset as ds
import requests
import shapely
from shapely.geometry import box, mapping

from geoparquet_inventory import emit, ensure_space, list_objects, sas

TOP = {"type", "stac_version", "stac_extensions", "id", "geometry", "bbox", "links", "assets", "collection"}
COORDINATES = ("xmin", "ymin", "xmax", "ymax")


def utc(value):
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() is None:
        raise ValueError(f"目录时刻缺少 UTC 偏移，{value}")
    return parsed.astimezone(timezone.utc)


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def json_text(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def unsigned_assets(item):
    # Match the existing catalog format. Asset requests get a fresh signature later.
    for asset in item["assets"].values():
        addr = urlsplit(asset["href"])
        asset["href"] = urlunsplit((addr.scheme, addr.netloc, addr.path, "", ""))
    return item


def clean(value):
    if isinstance(value, dict):
        return {key: clean(child) for key, child in value.items() if child is not None}
    if isinstance(value, list):
        return [clean(child) for child in value]
    if isinstance(value, datetime):
        return value.isoformat(timespec="microseconds").replace("+00:00", "Z")
    return value


def parquet_item(row, geometry):
    item = {key: clean(row[key]) for key in TOP - {"bbox", "geometry"} if row.get(key) is not None}
    item["geometry"] = mapping(geometry)
    item["bbox"] = [row["bbox"][key] for key in COORDINATES]
    item["properties"] = {
        key: clean(value) for key, value in row.items()
        if key not in TOP and value is not None and not key.startswith("_")
    }
    return unsigned_assets(item)


@dataclass(frozen=True)
class Part:
    number: int
    name: str
    etag: str
    size: int
    start: datetime
    end: datetime

    @classmethod
    def from_record(cls, row):
        part = cls(row["part"], row["name"], row["etag"].strip('"'), row["bytes"],
                   utc(row["start"]), utc(row["end"]))
        if part.number < 0 or part.size <= 0 or part.start > part.end:
            raise ValueError(f"清单中的分区 {part.number} 无效")
        return part

    @property
    def filename(self):
        return f"part-{self.number:03d}.parquet"

    def matches(self, record):
        return (record.get("part"), record.get("name"), record.get("etag", "").strip('"'), record.get("bytes")) == (
            self.number, self.name, self.etag, self.size
        )


class Snapshot:
    def __init__(self, directory):
        self.directory = directory.resolve()
        self.inventory = json.loads((directory / "inventory.json").read_text(encoding="utf-8"))
        records = self.inventory["snapshot"]
        self.records = {row["part"]: row for row in records}
        if not records or len(self.records) != len(records):
            raise ValueError("快照清单缺少分区或重复列出同一分区")
        self.parts = tuple(Part.from_record(row) for row in records)
        downloads = directory / "downloads.json"
        self.downloads = {
            entry["part"]: entry for entry in json.loads(downloads.read_text(encoding="utf-8"))
        } if downloads.exists() else {}
        self.watermark = max(part.end for part in self.parts)
        self.checked = {}
        self.check_lock = Lock()

    def parts_for(self, start, end):
        # A filename's temporal range locates candidates. Only an online audit
        # can confirm that a tile really contains the complete search result.
        has_year = any(part.start.year <= start.year <= part.end.year for part in self.parts)
        if not has_year or end > self.watermark:
            return ()
        selected = tuple(p for p in self.parts if p.start <= end and start <= p.end)
        return selected if selected and all(self.record_for(p) is not None for p in selected) else ()

    def record_for(self, part):
        result = self.downloads.get(part.number)
        path = self.directory / part.filename
        if (result and part.matches(result) and result.get("file") == part.filename
                and len(result.get("sha256", "")) == 64 and path.is_file()
                and path.stat().st_size == part.size):
            return result
        return None

    def paths(self, parts):
        paths = []
        for part in parts:
            path = self.directory / part.filename
            expected = self.downloads[part.number]["sha256"]
            with self.check_lock:
                signature = path.stat()
                local = (signature.st_size, signature.st_mtime_ns, signature.st_ctime_ns, expected)
                if self.checked.get(part.number) != local:
                    if sha256(path) != expected:
                        raise ValueError(f"分区 {part.number} 的 SHA-256 不匹配")
                    self.checked[part.number] = local
            paths.append(path)
        return paths

    def fingerprint(self, parts):
        identity = [(p.name, p.etag, self.downloads[p.number]["sha256"]) for p in parts]
        return hashlib.sha256(json_text(identity).encode()).hexdigest()


def valid_bounds(bounds):
    xmin, ymin, xmax, ymax = bounds.T
    return (np.isfinite(bounds).all(axis=-1) & (xmin <= xmax) & (ymin <= ymax)
            & (xmin >= -180) & (xmax <= 180) & (ymin >= -90) & (ymax <= 90))


def envelope_hits(bounds, tile_bounds):
    left, bottom, right, top = bounds
    if not np.isfinite(bounds).all() or not (-90 <= bottom <= top <= 90) or max(abs(left), abs(right)) > 540:
        return np.ones(len(tile_bounds), dtype=bool)
    xmin, ymin, xmax, ymax = tile_bounds.T
    latitude = (ymin <= top) & (ymax >= bottom)
    width = right - left
    if abs(width) >= 360:
        return latitude
    if width < 0:
        width %= 360
    left = (left + 180) % 360 - 180
    right = left + width
    longitude = np.zeros(len(tile_bounds), dtype=bool)
    # MPC can encode a dateline footprint as 179.2..180.5 or as 179.2..-179.5.
    # Test the same envelope on either side of the seam, including the boundary.
    for offset in (-360, 0, 360):
        longitude |= (xmin <= right + offset) & (xmax >= left + offset)
    return latitude & longitude


def affected_tiles(geometry, bounds, tile_bounds):
    """Use both envelopes to locate tiles needing the authoritative STAC query."""
    hits = envelope_hits(bounds, tile_bounds)
    coords = shapely.get_coordinates(geometry)
    if len(coords):
        if not np.isfinite(coords).all():
            return np.arange(len(tile_bounds))
        raw_bounds = np.concatenate((coords.min(axis=0), coords.max(axis=0)))
        hits |= envelope_hits(raw_bounds, tile_bounds)
    return np.flatnonzero(hits)


def local_month(snapshot, parts, scopes):
    """Return local scenes and the individual tiles affected by unusable footprints."""
    paths = snapshot.paths(parts)
    tile_bounds = np.array([scope.bounds for scope in scopes])
    tiles = shapely.box(*tile_bounds.T)
    index = shapely.STRtree(tiles)
    result = defaultdict(list)
    uncertain = set()
    first = scopes[0]
    lower, upper = tile_bounds.min(axis=0), tile_bounds.max(axis=0)
    xmin, ymin, xmax, ymax = [ds.field("bbox", coord) for coord in COORDINATES]
    unknown = (xmin.is_null(nan_is_null=True) | ymin.is_null(nan_is_null=True)
               | xmax.is_null(nan_is_null=True) | ymax.is_null(nan_is_null=True)
               | (xmin > xmax) | (ymin > ymax)
               | (xmin < -180) | (xmax > 180) | (ymin < -90) | (ymax > 90))
    nearby = (xmax >= lower[0]) & (ymax >= lower[1]) & (xmin <= upper[2]) & (ymin <= upper[3])
    if lower[0] == -180:
        nearby |= (xmax == 180) & (ymax >= lower[1]) & (ymin <= upper[3])
    if upper[2] == 180:
        nearby |= (xmin == -180) & (ymax >= lower[1]) & (ymin <= upper[3])
    observed = ds.field("datetime")
    assigned = (observed >= first.start) & (observed <= first.end) & (nearby | unknown)
    for path in paths:
        source = ds.dataset(str(path), format="parquet")
        for batch in source.to_batches(filter=assigned, batch_size=4096, use_threads=False):
            geometries = shapely.from_wkb(batch.column("geometry").to_numpy(zero_copy_only=False),
                                          on_invalid="ignore")
            bbox = batch.column("bbox")
            columns = bbox.flatten()
            bounds = np.column_stack([
                columns[bbox.type.get_field_index(coord)].to_numpy(zero_copy_only=False)
                for coord in COORDINATES
            ])
            usable = shapely.is_valid(geometries) & ~shapely.is_empty(geometries) & valid_bounds(bounds)
            for invalid in np.flatnonzero(~usable):
                for tile in affected_tiles(geometries[invalid], bounds[invalid], tile_bounds):
                    uncertain.add(scopes[tile])
            eligible = np.flatnonzero(usable)
            indexes, tile_indexes = index.query(geometries[eligible], predicate="intersects")
            if not len(indexes):
                continue
            unique, positions = np.unique(indexes, return_inverse=True)
            selected = eligible[unique]
            rows = batch.take(pa.array(selected)).to_pylist()
            items = [parquet_item(row, geom) for row, geom in zip(rows, geometries[selected])]
            for position, tile_index in zip(positions.tolist(), tile_indexes.tolist()):
                result[scopes[tile_index]].append(items[position])
    return result, uncertain


def download_part(session, snapshot, part):
    root = snapshot.directory
    target = root / part.filename
    partial = root / f"{part.filename}.{part.etag}.partial"
    if target.exists():
        record = snapshot.record_for(part)
        if record and sha256(target) == record["sha256"]:
            return
        raise ValueError(f"{target.name} 与快照清单冲突，请使用新的快照目录")
    url = snapshot.inventory["base"] + "/" + quote(part.name, safe="/")
    for attempt in range(4):
        offset = partial.stat().st_size if partial.exists() else 0
        if offset > part.size:
            raise ValueError(f"{partial.name} 大于快照清单记录的长度")
        if offset == part.size:
            break
        ensure_space(root, part.size - offset)
        headers = {"If-Match": f'"{part.etag}"'}
        if offset:
            headers["Range"] = f"bytes={offset}-"
        token = sas(session, snapshot.inventory["account"], snapshot.inventory["container"])["token"]
        try:
            with session.get(url + "?" + token, headers=headers, stream=True, timeout=(15, 90)) as response:
                if response.status_code in {403, 429, 500, 502, 503, 504}:
                    if attempt == 3:
                        raise RuntimeError(f"分区 {part.number} 下载返回 HTTP {response.status_code}")
                    retry_after = response.headers.get("Retry-After", "")
                    time.sleep(int(retry_after) if retry_after.isdecimal() else 2 ** attempt)
                    continue
                expected_status = 206 if offset else 200
                if (response.status_code != expected_status or response.headers.get("ETag", "").strip('"') != part.etag
                        or int(response.headers.get("Content-Length", 0)) != part.size - offset):
                    raise RuntimeError(f"分区 {part.number} 的 HTTP 状态、ETag 或长度与固定清单不符")
                if offset and response.headers.get("Content-Range") != f"bytes {offset}-{part.size - 1}/{part.size}":
                    raise RuntimeError(f"分区 {part.number} 的下载续传范围不符")
                with partial.open("ab") as stream:
                    for chunk in response.iter_content(chunk_size=2**20):
                        if chunk:
                            ensure_space(root, len(chunk))
                            if stream.tell() + len(chunk) > part.size:
                                raise RuntimeError(f"分区 {part.number} 下载超过清单长度")
                            stream.write(chunk)
            if partial.stat().st_size == part.size:
                break
        except requests.RequestException:
            if attempt == 3:
                raise RuntimeError(f"分区 {part.number} 的传输多次中断，可续传") from None
            time.sleep(2 ** attempt)
    if not partial.exists() or partial.stat().st_size != part.size:
        raise RuntimeError(f"分区 {part.number} 未传输完整，可续传")
    record = {**snapshot.records[part.number], "file": target.name, "unsigned_url": url, "sha256": sha256(partial)}
    # Commit the manifest before rename so an interruption can recover from the intact partial file.
    snapshot.downloads[part.number] = record
    emit(root / "downloads.json", [snapshot.downloads[k] for k in sorted(snapshot.downloads)])
    partial.replace(target)
    print(f"分区 {part.number} 已就绪，{part.size:,} 字节", flush=True)


def prepare(directory: Path, numbers, include_all):
    with requests.Session() as session:
        session.headers["User-Agent"] = "Landsat-MPC-catalog-only/1.0"
        inventory_file = directory / "inventory.json"
        if not inventory_file.exists():
            try:
                inventory, _ = list_objects(session)
            except requests.RequestException:
                raise RuntimeError("未能获取 MPC 快照清单") from None
            emit(inventory_file, inventory)
        snapshot = Snapshot(directory)
        chosen = set(snapshot.records) if include_all else set(numbers)
        if not chosen <= snapshot.records.keys():
            raise ValueError(f"清单中没有以下分区 {sorted(chosen - snapshot.records.keys())}")
        parts = [part for part in snapshot.parts if part.number in chosen]
        missing = [part for part in parts if snapshot.record_for(part) is None]
        pending_bytes = 0
        for part in missing:
            partial = directory / f"{part.filename}.{part.etag}.partial"
            pending_bytes += max(0, part.size - (partial.stat().st_size if partial.exists() else 0))
        ensure_space(directory, pending_bytes)
        print(f"快照分区 {len(parts)} 个，预计还需传输 {pending_bytes / 2**30:.2f} GiB", flush=True)
        for part in parts:
            download_part(session, snapshot, part)
