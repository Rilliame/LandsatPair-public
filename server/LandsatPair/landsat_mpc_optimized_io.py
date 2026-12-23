"""Local STAC matching, resumable band cache, and instrumented native COG reads."""

from collections import Counter, OrderedDict, defaultdict
from contextlib import contextmanager
from dataclasses import replace
import json
import math
from threading import Lock
from time import perf_counter, sleep
from urllib.parse import unquote, urlsplit
import zlib

import requests

import landsat_mpc_pipeline as mpc
from landsat_mpc_scene_reuse import PixelCache, SceneAssetReadError, group_cells, pack_grid, unpack_grid


@contextmanager
def timed(metrics, key):
    start = perf_counter()
    try:
        yield
    finally:
        metrics[key] += perf_counter() - start


class Catalog(mpc.SceneIndex):
    """Reuse existing tiles and index exact footprints once per tile."""

    def __init__(self, *args, lazy=False):
        super().__init__(*args)
        from shapely import STRtree

        self.tree_type = STRtree
        self.trees = OrderedDict()
        self.lazy = lazy

    def fetch(self, address):
        with timed(self.metrics, "stac_query_seconds"):
            return super().fetch(address)

    def load(self, address):
        started, network = perf_counter(), self.metrics["stac_query_seconds"]
        try:
            return super().load(address)
        finally:
            self.metrics["catalog_sql_decode_seconds"] += max(
                0, perf_counter() - started - (self.metrics["stac_query_seconds"] - network))

    def tree(self, address):
        if address not in self.trees:
            with timed(self.metrics, "stac_spatial_index_seconds"):
                if self.lazy:
                    entries = self.lazy_tile(address)
                    tree = self.tree_type([entry[2] for entry in entries])
                else:
                    _, entries = self.get(address)
                    tree = self.tree_type([entry[2].context for entry in entries])
            self.trees[address] = (tree, entries)
            if len(self.trees) > 40:
                self.trees.popitem(last=False)
        else:
            self.trees.move_to_end(address)
            self.metrics["stac_spatial_index_hits"] += 1
        return self.trees[address]

    def lazy_tile(self, address):
        from pystac.utils import str_to_datetime

        x, y, month = address
        key = f"{mpc.PIPELINE_VERSION}/{mpc.COLLECTION}/{self.width}/{x}/{y}/{month:%Y-%m}"
        with timed(self.metrics, "catalog_sql_decode_seconds"):
            cached = self.db.execute("SELECT items FROM tiles WHERE key=?", (key,)).fetchone()
        if cached is None:
            if not self.allow_fetch:
                raise ValueError(f"Missing STAC index partition {key}")
            raw = self.fetch(address)
            with timed(self.metrics, "catalog_sql_decode_seconds"), self.db:
                self.db.execute("INSERT OR IGNORE INTO tiles VALUES (?,?)",
                                (key, zlib.compress(mpc.json_text(raw).encode("utf-8"), 4)))
                cached = self.db.execute("SELECT items FROM tiles WHERE key=?", (key,)).fetchone()
        else:
            self.metrics["index_disk_hits"] += 1
        entries = []
        with timed(self.metrics, "catalog_sql_decode_seconds"):
            for raw in json.loads(zlib.decompress(cached[0])):
                props = raw["properties"]
                if props.get("platform") not in mpc.PLATFORMS:
                    continue
                if not props.get("datetime") or raw.get("geometry") is None:
                    raise ValueError(f"STAC item lacks an acquisition time or geometry: {raw['id']}")
                entries.append((str_to_datetime(props["datetime"]), raw, mpc.shape(raw["geometry"]), None))
        return sorted(entries, key=lambda row: (row[0], row[1]["id"]))

    def candidates(self, records, args):
        tiers = {"T1", "T2"} if args.include_tier2 else {"T1"}
        found, items, lookups = {}, {}, {}
        for row in records:
            record_id = row["record_id"]
            start, end = row["search_start_utc"], row["search_end_utc_exclusive"]
            if start is None:
                found[record_id] = []
                continue
            key = (row["longitude"], row["latitude"], start, end)
            if key not in lookups:
                point = mpc.Point(*key[:2])
                assets = set()
                for address in mpc.tile_months(row, self.width):
                    tree, entries = self.tree(address)
                    with timed(self.metrics, "stac_footprint_match_seconds"):
                        for index in tree.query(point, predicate="covered_by"):
                            instant, item, _, asset = entries[index]
                            props = item["properties"] if asset is None else item.properties
                            if (start <= instant < end and mpc.PLATFORMS[props["platform"]] in args.missions
                                    and props.get("landsat:collection_category") in tiers):
                                if asset is None:
                                    item = mpc.Item.from_dict(item)
                                    versions = mpc.product_prefixes(
                                        unquote(urlsplit(band.href).path).rsplit("/", 1)[-1]
                                        for band in item.assets.values())
                                    version = next(iter(versions)) if len(versions) == 1 else ""
                                    asset = f"{mpc.STAC_URL}/collections/{mpc.COLLECTION}/items/{item.id}#{version}"
                                    entries[index] = instant, item, entries[index][2], asset
                                    self.metrics["lazy_materialized_items"] += 1
                                assets.add(asset)
                                items[asset] = item
                lookups[key] = sorted(assets)
            found[record_id] = lookups[key]
        return found, items, len(lookups)


class BandCache(PixelCache):
    """Read legacy complete cells. Store partial coverage separately, keyed by reference grid."""

    def __init__(self, db):
        super().__init__(db)
        db.executescript("""
            CREATE TABLE IF NOT EXISTS band_cache_grids (
                scene_key TEXT PRIMARY KEY, grids TEXT NOT NULL
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS band_cache_cells (
                scene_key TEXT NOT NULL, block_row INTEGER NOT NULL, block_col INTEGER NOT NULL,
                cells BLOB NOT NULL, PRIMARY KEY(scene_key, block_row, block_col)
            ) WITHOUT ROWID;
        """)

    def all_grids(self, key, metrics):
        with timed(metrics, "pixel_cache_read_seconds"), self.lock:
            old = self.db.execute("SELECT grids FROM scene_grids WHERE scene_key=?", (key,)).fetchone()
            new = self.db.execute("SELECT grids FROM band_cache_grids WHERE scene_key=?", (key,)).fetchone()
        legacy = {band: unpack_grid(grid) for band, grid in json.loads(old[0]).items()} if old else {}
        current = {band: unpack_grid(grid) for band, grid in json.loads(new[0]).items()} if new else {}
        return legacy, current

    def values(self, key, cells, reference, legacy, metrics):
        combined = defaultdict(dict)
        if legacy:
            with timed(metrics, "pixel_cache_read_seconds"):
                for cell, raw in self.load_cells(key, cells, reference).items():
                    # The legacy format omits masked values after a successful band read.
                    combined[cell].update({band: raw.get(band) for band in legacy})
                    metrics["legacy_cache_cells"] += 1
        with timed(metrics, "pixel_cache_read_seconds"), self.lock:
            for address, wanted in group_cells(cells, replace(reference, blocks=(256, 256))).items():
                hit = self.db.execute(
                    "SELECT cells FROM band_cache_cells WHERE scene_key=? AND block_row=? AND block_col=?",
                    (key, *address),
                ).fetchone()
                if hit:
                    cached = json.loads(zlib.decompress(hit[0]))
                    for label, cell in wanted.items():
                        combined[cell].update(cached.get(label, {}))
        return combined

    def store(self, key, reference, grids, delta, metrics):
        if not delta:
            return
        with timed(metrics, "pixel_cache_write_seconds"), self.lock, self.db:
            self.db.execute("BEGIN IMMEDIATE")
            hit = self.db.execute("SELECT grids FROM band_cache_grids WHERE scene_key=?", (key,)).fetchone()
            existing = json.loads(hit[0]) if hit else {}
            for band, grid in grids.items():
                packed = json.loads(mpc.json_text(pack_grid(grid)))
                if existing.setdefault(band, packed) != packed:
                    raise RuntimeError(f"Native grid changed for {key} / {band}")
            self.db.execute("INSERT OR REPLACE INTO band_cache_grids VALUES (?, ?)", (key, mpc.json_text(existing)))
            for address, wanted in group_cells(delta, replace(reference, blocks=(256, 256))).items():
                block = (key, *address)
                hit = self.db.execute(
                    "SELECT cells FROM band_cache_cells WHERE scene_key=? AND block_row=? AND block_col=?", block
                ).fetchone()
                cached = json.loads(zlib.decompress(hit[0])) if hit else {}
                for label, cell in wanted.items():
                    values = cached.setdefault(label, {})
                    for band, value in delta[cell].items():
                        if values.setdefault(band, value) != value:
                            raise RuntimeError(f"Native DN changed for {key} / {cell} / {band}")
                payload = zlib.compress(mpc.json_text(cached).encode("utf-8"), 3)
                self.db.execute("INSERT OR REPLACE INTO band_cache_cells VALUES (?,?,?,?)", (*block, payload))
        metrics["pixel_cache_scene_commits"] += 1


class BandFailure(Exception):
    def __init__(self, band, stage, original):
        self.issue = SceneAssetReadError(band, stage, original).record
        status = self.issue.get("http_status")
        self.issue["reason"] = ("asset_not_found" if status in (404, 410) and stage != "sign"
                                else "format_or_invalid_response" if "supported file format" in self.issue["message"].lower()
                                else "remote_read_error")
        self.issue["retryable"] = self.issue["reason"] != "asset_not_found"
        super().__init__(self.issue["message"])


class RasterAccess(mpc.BlockCache):
    """Cache verified grids and blocks. Keep a small number of exclusive open readers."""

    def __init__(self, args):
        super().__init__(args.cache_mb)
        self.args = args
        self.readers = OrderedDict()
        self.tokens = {}
        self.absent_assets = {}

    def close(self):
        for _, reader in self.readers.values():
            reader.close()
        self.readers.clear()

    def sign(self, href, metrics):
        from planetary_computer.sas import SASToken, Settings

        parts = urlsplit(href)
        if parts.scheme != "https" or parts.hostname != mpc.BLOB_HOST or parts.query:
            raise ValueError("Unexpected unsigned MPC blob URL")
        container = parts.path.split("/")[1]
        settings = Settings.get()
        with timed(metrics, "sas_sign_seconds"), self.sign_lock:
            token = self.tokens.get(container)
            if not token or token.ttl() < 60:
                try:
                    with timed(metrics, "sas_request_seconds"):
                        metrics["sas_requests"] += 1
                        headers = ({"Ocp-Apim-Subscription-Key": settings.subscription_key}
                                   if settings.subscription_key else None)
                        response = requests.get(f"{settings.sas_url}/{parts.hostname.split('.')[0]}/{container}",
                                                headers=headers, timeout=(10, 20))
                        response.raise_for_status()
                except requests.RequestException as error:
                    raise BandFailure(None, "sign", error) from None
                try:
                    token = SASToken(**response.json())
                except (ValueError, TypeError):
                    raise BandFailure(None, "sign", ValueError("Invalid SAS response")) from None
                self.tokens[container] = token
            else:
                metrics["sas_token_hits"] += 1
            return token.sign(href).href, perf_counter() + max(0, token.ttl() - 60)

    @contextmanager
    def reader(self, href, band, metrics):
        with self.lock:
            cached = self.readers.pop(href, None)
        if cached is not None and perf_counter() < cached[0]:
            deadline, source = cached
            metrics["reader_reuses"] += 1
        else:
            if cached is not None:
                cached[1].close()
            try:
                signed, deadline = self.sign(href, metrics)
            except BandFailure as error:
                error.issue["band"] = band
                raise
            try:
                with timed(metrics, "cog_open_seconds"):
                    metrics["cog_open_attempts"] += 1
                    source = mpc.rasterio.open(signed)
                metrics["cog_opens"] += 1
            except mpc.RasterioIOError as error:
                raise BandFailure(band, "open", error) from None
        try:
            yield source
        except BaseException:
            source.close()
            raise
        else:
            displaced = []
            if self.args.handles:
                with self.lock:
                    if previous := self.readers.get(href):
                        displaced.append(previous)
                    self.readers[href] = (deadline, source)
                    if len(self.readers) > self.args.handles:
                        _, oldest = self.readers.popitem(last=False)
                        displaced.append(oldest)
            else:
                source.close()
            for _, obsolete in displaced:
                obsolete.close()

    def grid(self, source, href, band):
        result = mpc.BandGrid(source.crs, source.transform, source.height, source.width, source.block_shapes[0],
                              band in mpc.QA and source.nodata == 0
                              and set(source.mask_flag_enums[0]) == {mpc.MaskFlags.nodata})
        if result.crs is None:
            return None
        self.put_grid(href, result)
        return result

    def band_attempt(self, href, band, grid, reference, remaining, delta, metrics):
        from contextlib import ExitStack

        with ExitStack() as stack:
            source = None
            if grid is None:
                source = stack.enter_context(self.reader(href, band, metrics))
                grid = self.grid(source, href, band)
            if grid is None or (reference is not None and geometry(grid)[:2] != geometry(reference)[:2]):
                return grid
            local = delta
            blocks = defaultdict(list)
            height, width = grid.blocks
            for row, col in remaining:
                if 0 <= row < grid.height and 0 <= col < grid.width:
                    blocks[row // height, col // width].append((row, col))
                else:
                    local[row, col][band] = None
            for address, cells in blocks.items():
                data = self.get((href, address))
                if data is None:
                    if source is None:
                        source = stack.enter_context(self.reader(href, band, metrics))
                    try:
                        with timed(metrics, "cog_block_seconds"):
                            metrics["cog_block_attempts"] += 1
                            data = source.read(1, window=source.block_window(1, *address), masked=not grid.keep_qa_zero)
                    except mpc.RasterioIOError as error:
                        raise BandFailure(band, "read", error) from None
                    metrics["cog_blocks_read"] += 1
                    metrics["decoded_bytes"] += data.nbytes
                    self.put((href, address), data)
                else:
                    metrics["block_cache_hits"] += 1
                y, x = address[0] * height, address[1] * width
                with timed(metrics, "native_value_copy_seconds"):
                    for row, col in cells:
                        value = data[row - y, col - x]
                        local[row, col][band] = None if mpc.np.ma.is_masked(value) else int(value)
            return grid

    def band(self, href, band, grid, reference, remaining, delta, metrics):
        with self.lock:
            absent = self.absent_assets.get(href)
        if absent:
            metrics["asset_not_found_reuses"] += 1
            return self.get_grid(href), dict(absent, attempts=0)
        for attempt in range(1, self.args.attempts + 1):
            try:
                result = self.band_attempt(href, band, grid or self.get_grid(href), reference,
                                           [cell for cell in remaining if band not in delta.get(cell, {})],
                                           delta, metrics)
                return result, None
            except BandFailure as error:
                issue = error.issue
                issue["attempts"] = attempt
                if not issue["retryable"]:
                    with self.lock:
                        self.absent_assets[href] = dict(issue)
                    return self.get_grid(href), issue
                if attempt == self.args.attempts:
                    return self.get_grid(href), issue
                if issue.get("http_status") in (401, 403):
                    with self.sign_lock:
                        self.tokens.pop(urlsplit(href).path.split("/")[1], None)
                metrics["band_retries"] += 1
                with timed(metrics, "retry_wait_seconds"):
                    sleep(0.5 * 2 ** (attempt - 1))


def geometry(grid):
    return grid.crs, grid.transform, grid.height, grid.width


def catalog_geometry(pair):
    props = json.loads(pair["image_properties_json"])["stac_properties"]
    shape, affine, epsg = (props.get(name) for name in ("proj:shape", "proj:transform", "proj:epsg"))
    if not shape or not affine or not epsg or len(shape) != 2 or len(affine) not in (6, 9):
        return None
    if len(affine) == 9 and affine[6:] != [0, 0, 1]:
        return None
    if min(shape) < 1 or not all(math.isfinite(item) for item in affine[:6]):
        return None
    return mpc.rasterio.crs.CRS.from_epsg(epsg), mpc.rasterio.Affine(*affine[:6]), *shape
