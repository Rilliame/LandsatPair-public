"""Native raster extraction and durable retry records."""
import json
import re
import struct
import time
from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import replace
from datetime import datetime
from email.utils import parsedate_to_datetime
from concurrent.futures import ThreadPoolExecutor
from threading import Lock
from types import SimpleNamespace
from urllib.parse import urlsplit

from core import open_read, open_write, packed, read_json, standard_json, unpacked, utcnow

RETRY_DELAYS = (5, 25, 120, 600, 3600)
TEMPORARY = {408, 425, 429, 500, 502, 503, 504}


class RemoteFailure(Exception):
    def __init__(self, code, status=None, after=None, deferred=False):
        super().__init__(code)
        self.code = code
        self.status = status
        self.after = after
        self.deferred = deferred


def retry_after(value):
    if not value:
        return None
    try:
        return max(0, float(value))
    except ValueError:
        try:
            return max(0, parsedate_to_datetime(value).timestamp() - time.time())
        except (ValueError, TypeError, OverflowError):
            return None


class ServiceGate:
    """Keep a shared cool-down between scene workers and across restarts."""

    def __init__(self, path):
        self.path = path
        self.lock = Lock()
        self.until = read_json(path) if path.exists() else {}

    def check(self, service):
        with self.lock:
            until = self.until.get(service, 0)
        if until > time.time():
            raise RemoteFailure("service_cooldown", after=until, deferred=True)

    def observe(self, service, error):
        if error.status == 429 or error.status == 503 and error.after is not None:
            delay = error.after if error.after is not None else 60
            with self.lock:
                self.until[service] = max(self.until.get(service, 0), time.time() + delay)
                temp = self.path.with_suffix(".pending")
                temp.write_text(standard_json(self.until), encoding="utf-8")
                temp.replace(self.path)


def raster_failure(exc):
    issue = getattr(exc, "issue", {})
    status = issue.get("http_status")
    detail = str(exc)
    if not status:
        match = re.search(r"\b(?:HTTP(?: response)?(?: code)?[=: ]+|status(?: code)?[=: ]+)([45]\d\d)\b", detail, re.I)
        status = int(match[1]) if match else None
    if status:
        return RemoteFailure(f"http_{status}", status)
    if isinstance(exc, TimeoutError) or "timed out" in detail.lower():
        return RemoteFailure("timeout")
    if any(s in detail.lower() for s in ("connection", "curl", "temporarily unavailable", "connection reset")):
        return RemoteFailure("connection_failure")
    return RemoteFailure("raster_read_failure")


def native_reader(mpc, io, gate):
    class Reader(io.RasterAccess):
        def sign(self, href, metrics):
            import requests
            from planetary_computer.sas import SASToken, Settings

            parts = urlsplit(href)
            if (parts.scheme != "https" or parts.netloc != mpc.BLOB_HOST or parts.query
                    or len(parts.path.split("/")) < 3):
                raise RemoteFailure("invalid_asset_address")
            container = parts.path.split("/")[1]
            with self.sign_lock:
                token = self.tokens.get(container)
                if token is None or token.ttl() < 60:
                    gate.check("sas")
                    cfg = Settings.get()
                    endpoint = f"{cfg.sas_url}/{parts.hostname.split('.')[0]}/{container}"
                    headers = {"Ocp-Apim-Subscription-Key": cfg.subscription_key} if cfg.subscription_key else None
                    try:
                        with requests.get(endpoint, headers=headers, timeout=(10, 20)) as response:
                            if not response.ok:
                                raise RemoteFailure(
                                    f"http_{response.status_code}", response.status_code,
                                    retry_after(response.headers.get("Retry-After")),
                                )
                            token = SASToken(**response.json())
                    except requests.RequestException as exc:
                        raise RemoteFailure("timeout" if isinstance(exc, requests.Timeout) else "connection_failure") from None
                    except (ValueError, TypeError):
                        raise RemoteFailure("invalid_sas_response") from None
                    except RemoteFailure as exc:
                        gate.observe("sas", exc)
                        raise
                    self.tokens[container] = token
                return token.sign(href).href, time.perf_counter() + max(0, token.ttl() - 60)

        def run_operation(self, href, band, operation):
            gate.check("blob")
            try:
                with self.reader(href, band, Counter()) as source:
                    return operation(source)
            except (mpc.RasterioIOError, io.BandFailure, OSError) as exc:
                error = raster_failure(exc)
                if error.status in (401, 403):
                    with self.sign_lock:
                        self.tokens.pop(urlsplit(href).path.split("/")[1], None)
                gate.observe("blob", error)
                raise error from None

        def grid_for(self, href, band):
            result = self.run_operation(href, band, lambda source: self.grid(source, href, band))
            if result is None:
                raise RemoteFailure("missing_native_crs")
            return result

        def cells_for(self, href, band, grid, address, cells):
            def read(source):
                if self.grid(source, href, band) != grid:
                    raise RemoteFailure("native_grid_changed")
                data = source.read(
                    1, window=source.block_window(1, *address), masked=not grid.keep_qa_zero,
                )
                top, left = address[0] * grid.blocks[0], address[1] * grid.blocks[1]
                values = []
                for row, col in cells:
                    value = data[row - top, col - left]
                    masked = mpc.np.ma.is_masked(value)
                    values.append((row, col, None if masked else int(value), "nodata" if masked else "read"))
                return values
            return self.run_operation(href, band, read)

    return Reader(SimpleNamespace(cache_mb=128, handles=12))


class Journal:
    def __init__(self, db, scene):
        self.db = db
        self.scene = scene
        self.jobs = {
            (b, op, r, c): (s, n, t, g, data)
            for b, op, r, c, s, n, t, g, data in db.execute(
                "SELECT band,operation,block_row,block_col,state,attempts,next_at,grid,cells FROM work WHERE scene_id=?",
                (scene,),
            )
        }

    def get(self, key):
        return self.jobs.get(key)

    def available(self, key):
        existing = self.get(key)
        return existing is None or existing[0] == "retry" and existing[2] <= time.time()

    def write(self, key, state, *, grid=None, values=None, error=None, affected=None, source=None):
        previous = self.get(key)
        count = previous[1] if previous else 0
        due = None
        code = status = None
        if error:
            code, status = error.code, error.status
            if error.deferred:
                state, due = "retry", error.after
            else:
                count += 1
                transient = status in TEMPORARY or status is None and code in (
                    "timeout", "connection_failure", "raster_read_failure", "invalid_sas_response",
                )
                transient = transient or status in (401, 403) and count == 1
                if transient and count <= len(RETRY_DELAYS):
                    due = time.time() + max(RETRY_DELAYS[count - 1], error.after or 0)
                    state = "retry"
                else:
                    state = "review"
        job = (state, count, due, grid, packed(values) if values is not None else None)
        args = (self.scene, *key)
        history = affected if affected is not None else len(values) if values is not None else None
        with self.db:
            ordinal = self.db.execute(
                "SELECT coalesce(max(ordinal),0)+1 FROM attempt WHERE "
                "scene_id=? AND band=? AND operation=? AND block_row=? AND block_col=?", args
            ).fetchone()[0]
            self.db.execute(
                "INSERT INTO attempt(scene_id,band,operation,block_row,block_col,ordinal,timestamp,"
                "state,code,http_status,affected_cells,source,next_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (*args, ordinal, utcnow(), state, code, status, history, source, due),
            )
            self.db.execute(
                "INSERT OR REPLACE INTO work VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (*args, state, count, due, code, status, grid, job[4], source),
            )
        self.jobs[key] = job

    def update_scene(self):
        states = {job[0] for job in self.jobs.values()}
        state = "waiting" if "retry" in states else "review" if "review" in states else "complete"
        with self.db:
            self.db.execute("UPDATE scene SET state=? WHERE id=?", (state, self.scene))
        return state


def scope_key(band, operation):
    return band, operation, -1, -1


def expected_bands(mpc, pair):
    modern = pair["spacecraft"] in ("LANDSAT_8", "LANDSAT_9")
    expected = set(mpc.SR) if modern else set(mpc.SR) - {"SR_B6"}
    expected.update(("QA_PIXEL", "QA_RADSAT"))
    expected.update(("SR_QA_AEROSOL",) if modern else ("SR_CLOUD_QA", "SR_ATMOS_OPACITY"))
    if pair["processing_level"] == "L2SP":
        expected.update(("ST_B10" if modern else "ST_B6", "ST_QA"))
    return expected


def attach_inputs(db, path):
    db.execute("ATTACH DATABASE ? AS source", (path.resolve().as_uri() + "?mode=ro",))


def load_scene(db, mpc, scene_id):
    asset, physical, raw = db.execute("SELECT asset,physical,item FROM scene WHERE id=?", (scene_id,)).fetchone()
    item = mpc.Item.from_dict(unpacked(raw))
    meta, assets = mpc.scene_metadata(item)
    records = {}
    for pair_id, rid, lon, lat, day, instant, lo, hi in db.execute(
        "SELECT p.key,o.record_id,o.lon,o.lat,o.day,o.instant,o.start,o.end FROM pair p "
        "JOIN source.observation o ON o.id=p.obs WHERE p.scene_id=? ORDER BY p.obs", (scene_id,),
    ):
        records[rid] = {
            "record_id": rid, "longitude": lon, "latitude": lat, "date_label": day,
            "sample_timestamp_utc": datetime.fromisoformat(instant) if instant else None,
            "search_start_utc": datetime.fromisoformat(lo), "search_end_utc_exclusive": datetime.fromisoformat(hi),
        }
        if pair_id != mpc.stable_id(rid, asset):
            raise ValueError(f"Candidate identity mismatch for scene {scene_id}")
    found = dict.fromkeys(records, (asset,))
    pairs = mpc.make_pairs(list(records.values()), found, {asset: meta})
    other_versions = defaultdict(list)
    for record, other in db.execute(
        "SELECT o.record_id,s.asset FROM pair p JOIN pair other ON other.obs=p.obs "
        "JOIN scene s ON s.id=other.scene_id JOIN source.observation o ON o.id=p.obs "
        "WHERE p.scene_id=? AND s.physical=? AND s.id<>? ORDER BY s.asset",
        (scene_id, physical, scene_id),
    ):
        other_versions[record].append(other)
    for pair in pairs:
        pair["other_versions"] = other_versions[pair["record_id"]]
    return pairs, records, assets


def legacy_cache(path, io):
    if path is None:
        return None, None
    conn = open_read(path, frozen=True)
    proxy = object.__new__(io.BandCache)
    proxy.db, proxy.lock = conn, Lock()
    return conn, proxy


def read_sparse_cache(directory, key, bands, reuse):
    """Read previously published MPC cells using the V4.2 sparse format."""
    if directory is None:
        return {}, {}
    path = directory / f"pixels-{key[:2]}.sqlite"
    if not path.is_file():
        return {}, {}
    with closing(open_read(path, frozen=True)) as db:
        if db.execute("PRAGMA user_version").fetchone()[0] != 43:
            raise ValueError(f"Unexpected prior sparse format: {path}")
        hit = db.execute(
            "SELECT scene_id,descriptor,cell_count FROM scene_results WHERE scene_key=?", (key,),
        ).fetchone()
        if hit is None:
            return {}, {}
        scene_id, blob, expected = hit
        descriptor = unpacked(blob)
        if descriptor.get("backend") != "mpc" or descriptor.get("status") != "complete":
            return {}, {}
        grids = {band: reuse.unpack_grid(grid) for band, grid in descriptor["grids"].items()}
        cells = {}
        for row, col, data in db.execute("SELECT row,col,raw FROM pixel_data WHERE scene_id=?", (scene_id,)):
            if data.startswith(b"P2"):
                present, nonnull = struct.unpack_from("<HH", data, 2)
                if present >> len(bands) or nonnull & ~present or len(data) != 6 + 2 * nonnull.bit_count():
                    raise ValueError("Invalid prior sparse pixel masks")
                values = iter(struct.unpack_from("<" + "H" * nonnull.bit_count(), data, 6))
                raw = {b: next(values) if nonnull & (1 << i) else None
                       for i, b in enumerate(bands) if present & (1 << i)}
            else:
                raw = unpacked(data)
            cells[row, col] = {band: value for band, value in raw.items() if band in grids}
        if len(cells) != expected:
            raise ValueError(f"Prior sparse scene is incomplete: {path}")
        return grids, cells


def extract_scene(scene_id, *, path, input_path, cache_path, sparse_path, mpc, io, reuse, reader, check_space):
    from rasterio.errors import CRSError, TransformError

    check_space()
    connection, cache = legacy_cache(cache_path, io)
    try:
        with closing(open_write(path)) as db:
            attach_inputs(db, input_path)
            pairs, records, assets = load_scene(db, mpc, scene_id)
            key = reuse.scene_key(pairs[0], assets)
            journal = Journal(db, scene_id)
            history, cached_grids = cache.all_grids(key, Counter()) if cache else ({}, {})
            inherited = {**history, **cached_grids}
            sparse_grids, sparse_cells = read_sparse_cache(sparse_path, key, mpc.SAMPLE_BANDS, reuse)
            for band, grid in sparse_grids.items():
                inherited.setdefault(band, grid)
            ref_band = next(band for band in mpc.SR if band in assets)
            grid_key = scope_key(ref_band, "grid")
            gd = journal.get(grid_key)
            if gd and gd[0] == "done":
                reference = reuse.unpack_grid(json.loads(gd[3]))
            elif journal.available(grid_key):
                try:
                    reference = inherited.get(ref_band) or reader.grid_for(assets[ref_band], ref_band)
                except RemoteFailure as exc:
                    journal.write(grid_key, "retry", error=exc, affected=len(pairs) * 9)
                    return journal.update_scene()
                reference_json = standard_json(reuse.pack_grid(reference))
                journal.write(grid_key, "done", grid=reference_json, source="legacy" if ref_band in inherited else "cog")
            else:
                return journal.update_scene()
            ref_json = standard_json(reuse.pack_grid(reference))
            with db:
                db.execute("UPDATE scene SET grid=? WHERE id=?", (ref_json, scene_id))
            locate = scope_key(ref_band, "locate")
            located = journal.get(locate)
            if located and located[0] != "done" and not journal.available(locate):
                return journal.update_scene()
            try:
                _, _, centers = mpc.scene_slots(reference, pairs, records, 3)
            except (CRSError, TransformError, ValueError, OverflowError) as exc:
                journal.write(locate, "review", error=RemoteFailure(type(exc).__name__), affected=len(pairs) * 9)
                return journal.update_scene()
            if located is None or located[0] != "done":
                journal.write(locate, "done", affected=len(centers))
            cached = cache.values(key, centers, reference, history, Counter()) if cache else {}
            sparse_hits = set()
            for cell in centers.keys() & sparse_cells.keys():
                for band, value in sparse_cells[cell].items():
                    if sparse_grids[band] == inherited.get(band):
                        current = cached.setdefault(cell, {})
                        if band not in current:
                            sparse_hits.add((*cell, band))
                        if current.setdefault(band, value) != value:
                            raise ValueError(f"Inherited pixel values differ for {key}/{band}/{cell}")
            expected = expected_bands(mpc, pairs[0])
            for band in mpc.SAMPLE_BANDS:
                check_space()
                read_band(journal, reuse, reader, band, assets.get(band), band in expected,
                          reference, centers, inherited, cached, check_space, sparse_hits)
            return journal.update_scene()
    finally:
        if connection is not None:
            connection.close()


def read_band(journal, reuse, reader, band, href, expected, reference, centers, inherited, cached, check_space,
              sparse_hits=frozenset()):
    band_key = scope_key(band, "grid")
    current = journal.get(band_key)
    if href is None:
        if current is None or journal.available(band_key):
            if expected:
                journal.write(band_key, "review", error=RemoteFailure("expected_asset_missing"), affected=len(centers))
            else:
                journal.write(band_key, "not_applicable", affected=len(centers))
        return
    if current and current[0] == "done":
        grid = reuse.unpack_grid(json.loads(current[3]))
    elif journal.available(band_key):
        try:
            grid = inherited.get(band) or reader.grid_for(href, band)
        except RemoteFailure as exc:
            journal.write(band_key, "retry", error=exc, affected=len(centers))
            return
        if (grid.crs, grid.transform) != (reference.crs, reference.transform):
            journal.write(band_key, "unaligned_grid", grid=standard_json(reuse.pack_grid(grid)), affected=len(centers))
            return
        journal.write(band_key, "done", grid=standard_json(reuse.pack_grid(grid)),
                      source="legacy" if band in inherited else "cog")
    else:
        return
    groups = defaultdict(list)
    outside = []
    height, width = grid.blocks
    for row, col in centers:
        if 0 <= row < grid.height and 0 <= col < grid.width:
            groups[row // height, col // width].append((row, col))
        else:
            outside.append((row, col, None, "outside"))
    if outside and journal.get(scope_key(band, "outside")) is None:
        journal.write(scope_key(band, "outside"), "done", values=outside)
    # An inherited value is used only with its verified asset identity and exact native grid.
    for address, cells in sorted(groups.items()):
        block_key = (band, "block", *address)
        if not journal.available(block_key):
            continue
        check_space()
        hit_cells = set()
        for source, operation in (("legacy", "cached_cells"), ("prior_sparse", "sparse_cells")):
            cache_key = (band, operation, *address)
            previous = journal.get(cache_key)
            hits = unpacked(previous[4]) if previous else [
                (r, c, cached[r, c][band], "nodata" if cached[r, c][band] is None else "read")
                for r, c in cells if inherited.get(band) == grid and band in cached.get((r, c), {})
                and ((r, c, band) in sparse_hits) == (source == "prior_sparse")
            ]
            if hits and previous is None:
                journal.write(cache_key, "done", values=hits, source=source)
            hit_cells.update((r, c) for r, c, _, _ in hits)
        remaining = [cell for cell in cells if cell not in hit_cells]
        try:
            values = reader.cells_for(href, band, grid, address, remaining) if remaining else []
        except RemoteFailure as exc:
            journal.write(block_key, "retry", error=exc, affected=len(remaining))
            continue
        journal.write(block_key, "done", values=values, source="cog" if remaining else "cached")


def run_scenes(path, input_path, cache_path, sparse_path, mpc, io, reuse, reader, workers, check_space, limit, retry=False):
    def work(scene):
        with mpc.rasterio.Env(**{**mpc.GDAL_CONFIG, "GDAL_HTTP_MAX_RETRY": 0, "GDAL_HTTP_TIMEOUT": 30}):
            return extract_scene(scene, path=path, input_path=input_path, cache_path=cache_path, sparse_path=sparse_path,
                                 mpc=mpc, io=io, reuse=reuse, reader=reader, check_space=check_space)
    with closing(open_read(path)) as db:
        if not db.execute("SELECT 1 FROM month_setting WHERE key='sealed'").fetchone():
            return 0
        selects = "state='pending'"
        parameters = ()
        if retry:
            selects = ("state IN ('waiting','review') AND EXISTS (SELECT 1 FROM work w WHERE "
                       "w.scene_id=scene.id AND w.state='retry' AND w.next_at<=?)")
            parameters = (time.time(),)
        # Use a paged cursor. Workers can commit without pinning a growing month's WAL.
        last = ("", "", "", "")
        processed = 0
        with ThreadPoolExecutor(workers) as executor:
            while limit is None or processed < limit:
                budget = workers if limit is None else min(workers, limit - processed)
                scenes = db.execute(
                    f"SELECT id,instant,item_id,product,asset FROM scene WHERE ({selects}) "
                    "AND (instant,item_id,product,asset)>(?,?,?,?) "
                    "ORDER BY instant,item_id,product,asset LIMIT ?",
                    (*parameters, *last, budget),
                ).fetchall()
                if not scenes:
                    break
                for row, state in zip(scenes, executor.map(work, (r[0] for r in scenes)), strict=True):
                    print(f"{'retry' if retry else 'extract'} {row[1]} {row[2]} {state}", flush=True)
                    processed += 1
                last = scenes[-1][1:]
        return processed

