"""MPC Landsat 水质匹配的跨批复用版。

把本文件和 landsat_mpc_pipeline.py 放在同一目录，沿用原来的 Python 依赖。
默认匹配 hourly_tables_20261202/requests/ph_alk/，按编号读取请求分片。
小时分组使用当地钟点。请求没有 UTC 采样时刻，按保守的日级 ±10 天窗口提取候选。
ph_alk/observations/ 保留原始观测。将其二进制 match_request_id 转为小写十六进制，
即可关联匹配结果的 record_id。最终窗口判断应在关联后使用原始观测的可信时刻。
少量试跑时，用 --input 和 --output 指定独立的样本及结果目录。

--mode all   补充缺失的影像目录分区，随后提取像元
--mode index 只建本地 SQLite 影像目录
--mode match 用已有目录匹配，仍按需在线读取 COG 图块

每景提取完成后，实际请求过的原生像元和原始波段值写入 SQLite。
任一波段发生远程读取错误时跳过整景，继续处理其他影像。
输出目录的 failed_scenes.jsonl 记录失败原因和受影响的原始配对，供核查和补取。
同一运行续跑时沿用已记录的跳过决定。
恢复时沿用同一输入、科学参数、输出目录和像元缓存。调整读取线程、
内存缓存或每组批数可直接续跑。变更单批条数会改变输出批次边界。
"""

from pathlib import Path

# 相对路径以本脚本所在目录为基准。优先在这里设置输入和输出。
INPUT_PARQUET = Path("hourly_tables_20261202") / "requests" / "ph_alk"
OUTPUT_DIR = Path("mpc_result_hourly_ph_alk_3x3")
INDEX_FILE = Path("mpc_landsat_catalog.sqlite")
PIXEL_CACHE = None  # None 使用输出目录下的 native_pixel_cache.sqlite。
SEARCH_DAYS = 10
BATCH_SIZE = 2048  # 每批请求数。一个请求可关联多条原始观测。
GROUP_BATCHES = 2   # 汇集相邻批次，按同一影像集中读取。
SCENE_WORKERS = 12
BLOCK_CACHE_MIB = 8192
NEIGHBORHOOD = 3

import argparse
from collections import Counter, defaultdict, deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from hashlib import sha256
from itertools import islice
import json
import math
from os import fsync
import re
import sqlite3
from threading import Lock
from time import perf_counter
import zlib

import pyarrow as pa
from requests.exceptions import RequestException

import landsat_mpc_pipeline as mpc


CACHE_VERSION = 1
FAILED_SCENES_FILE = "failed_scenes.jsonl"


class SceneAssetReadError(Exception):
    def __init__(self, band, operation, error):
        message = re.sub(r"""(https?://[^\s?'"<>]+)\?[^\s'"<>]+""", r"\1?[redacted]", str(error), flags=re.I)
        message = re.sub(r"(?i)\b(sig|se|st|sp|sv|sr|ss|srt|skoid|sktid|skt|ske|sks|skv)=[^\s&]+",
                         r"\1=[redacted]", message)
        self.record = {"band": band, "operation": operation, "type": type(error).__name__,
                       "message": message[:1600]}
        response = getattr(error, "response", None)
        http_code = re.search(r"\bHTTP(?: response| error| status)?(?: code)?\s*[:=]?\s*(\d{3})\b", message, re.I)
        if response is not None:
            self.record["http_status"] = response.status_code
        elif http_code:
            self.record["http_status"] = int(http_code[1])
        super().__init__(message[:1600])


@contextmanager
def read_asset(band, operation):
    try:
        yield
    except (mpc.RasterioIOError, RequestException, TimeoutError, ConnectionError) as error:
        raise SceneAssetReadError(band, operation, error) from None


class FailedSceneLog:
    """批次协调线程在发布 Parquet 之前记录整景跳过。"""

    def __init__(self, path, run_id):
        self.path = path
        self.run_id = run_id
        self.errors = {}
        self.recorded = set()
        with path.open("a+b") as stream:
            stream.seek(0)
            while line := stream.readline():
                if not line.endswith(b"\n"):
                    # 重启后丢弃断电或强制终止留下的半行。
                    stream.truncate(stream.tell() - len(line))
                    stream.flush()
                    fsync(stream.fileno())
                    break
                entry = json.loads(line)
                if entry["run_id"] != run_id:
                    raise ValueError(f"{path} 的运行编号与当前结果目录不一致。")
                self.errors.setdefault(entry["scene_key"], entry["error"])
                self.recorded.add((entry["scene_key"], entry["batch"]))

    def record(self, key, batch, pairs, error):
        marker = (key, batch)
        if marker in self.recorded:
            return
        entry = {"time_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"), "run_id": self.run_id,
                 "batch": batch, "scene_key": key, "product_id": pairs[0]["product_id"],
                 "asset_id": pairs[0]["asset_id"], "error": error,
                 "pairs": [{"record_id": pair["record_id"], "pair_id": pair["pair_id"]} for pair in pairs]}
        with self.path.open("ab") as stream:
            stream.write((mpc.json_text(entry) + "\n").encode("utf-8"))
            stream.flush()
            fsync(stream.fileno())
        self.errors[key] = error
        self.recorded.add(marker)


def pack_grid(grid):
    return [grid.crs.to_wkt(), list(grid.transform)[:6], grid.height, grid.width,
            list(grid.blocks), grid.keep_qa_zero]


def unpack_grid(info):
    wkt, transform, height, width, blocks, keep_qa_zero = info
    return mpc.BandGrid(mpc.rasterio.crs.CRS.from_wkt(wkt), mpc.rasterio.Affine(*transform),
                        height, width, tuple(blocks), keep_qa_zero)


def group_cells(cells, grid):
    """按参考波段的原生图块整理稀疏格位，包含应保留的边缘空格。"""
    height, width = grid.blocks
    chunks = defaultdict(dict)
    for row, col in cells:
        chunks[row // height, col // width][f"{row},{col}"] = (row, col)
    return chunks


class PixelCache:
    """以影像版本和原生图块为键保存稀疏原值，每景在一个事务内提交。"""

    def __init__(self, db):
        self.db = db
        self.lock = Lock()
        db.execute("PRAGMA journal_mode = WAL")
        db.execute("PRAGMA synchronous = FULL")
        db.executescript("""
            CREATE TABLE IF NOT EXISTS scene_grids (
                scene_key TEXT PRIMARY KEY, grids TEXT NOT NULL
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS scene_cells (
                scene_key TEXT NOT NULL, block_row INTEGER NOT NULL, block_col INTEGER NOT NULL,
                cells BLOB NOT NULL,
                PRIMARY KEY (scene_key, block_row, block_col)
            ) WITHOUT ROWID;
        """)

    def grids(self, scene_key):
        with self.lock:
            hit = self.db.execute("SELECT grids FROM scene_grids WHERE scene_key=?", (scene_key,)).fetchone()
        return {band: unpack_grid(info) for band, info in json.loads(hit[0]).items()} if hit else {}

    def load_cells(self, scene_key, cells, grid):
        values = {}
        for address, wanted in group_cells(cells, grid).items():
            with self.lock:
                hit = self.db.execute(
                    "SELECT cells FROM scene_cells WHERE scene_key=? AND block_row=? AND block_col=?",
                    (scene_key, *address),
                ).fetchone()
            if hit:
                cached = json.loads(zlib.decompress(hit[0]))
                # 空字典表示已确认的空像元；键不存在才需要重新提取。
                values.update({cell: cached[key] for key, cell in wanted.items() if key in cached})
        return values

    def save_scene(self, scene_key, grids, grid, values):
        packed = mpc.json_text({band: pack_grid(info) for band, info in grids.items()})
        with self.lock, self.db:
            self.db.execute("BEGIN IMMEDIATE")
            self.db.execute("INSERT OR IGNORE INTO scene_grids VALUES (?, ?)", (scene_key, packed))
            current = self.db.execute("SELECT grids FROM scene_grids WHERE scene_key=?", (scene_key,)).fetchone()
            if json.loads(current[0]) != json.loads(packed):
                raise RuntimeError("原生网格与缓存冲突，请使用新的像元缓存文件。")
            for address, wanted in group_cells(values, grid).items():
                key = (scene_key, *address)
                hit = self.db.execute(
                    "SELECT cells FROM scene_cells WHERE scene_key=? AND block_row=? AND block_col=?", key,
                ).fetchone()
                previous = json.loads(zlib.decompress(hit[0])) if hit else {}
                for label, cell in wanted.items():
                    if label in previous and previous[label] != values[cell]:
                        raise RuntimeError("同版本像元值与缓存冲突，请核查影像后使用新缓存文件。")
                    previous[label] = values[cell]
                payload = zlib.compress(mpc.json_text(previous).encode("utf-8"), level=3)
                self.db.execute(
                    "INSERT INTO scene_cells VALUES (?, ?, ?, ?) "
                    "ON CONFLICT(scene_key, block_row, block_col) DO UPDATE SET cells=excluded.cells",
                    (*key, payload),
                )


def scene_key(pair, bands):
    identity = [CACHE_VERSION, mpc.RETENTION_SCHEMA_VERSION, pair["asset_id"], pair["product_id"],
                pair["product_generated"], pair["processing_version"], pair["image_properties_json"], bands]
    return sha256(mpc.json_text(identity).encode("utf-8")).hexdigest()


def read_cached_scene(key, bands, pairs, records, args, block_cache, pixel_cache, metrics):
    anchor = next(band for band in mpc.SR if band in bands)
    grids = pixel_cache.grids(key)
    known_grid = bool(grids)
    new_values = defaultdict(dict)
    with mpc.rasterio.Env(**{**mpc.GDAL_CONFIG, "GDAL_HTTP_MAX_RETRY": "0"}):
        with ExitStack() as stack:
            if known_grid:
                reference, reader = grids[anchor], None
            else:
                with read_asset(anchor, "open"):
                    reference, reader = mpc.band_grid(stack, bands[anchor], anchor, block_cache, metrics)
                grids[anchor] = reference
            slots, _, centers = mpc.scene_slots(reference, pairs, records, args.size)
            cached = pixel_cache.load_cells(key, centers, reference) if known_grid else {}
            missing = [cell for cell in centers if cell not in cached]
            metrics["pixel_cache_hits"] += len(cached)
            if missing:
                with read_asset(anchor, "read"):
                    mpc.read_native_band(stack, reader, reference, bands[anchor], anchor, missing,
                                         new_values, block_cache, metrics)

        if missing:
            for band, href in bands.items():
                if band == anchor:
                    continue
                with ExitStack() as stack:
                    if known_grid:
                        grid, reader = grids.get(band), None
                    else:
                        with read_asset(band, "open"):
                            grid, reader = mpc.band_grid(stack, href, band, block_cache, metrics)
                    if grid is None or (grid.crs, grid.transform) != (reference.crs, reference.transform):
                        metrics[f"unaligned_{band.lower()}"] += 1
                        continue
                    grids[band] = grid
                    with read_asset(band, "read"):
                        mpc.read_native_band(stack, reader, grid, href, band, missing, new_values,
                                             block_cache, metrics)
            newly_read = {cell: new_values[cell] for cell in missing}
            pixel_cache.save_scene(key, grids, reference, newly_read)
            cached.update(newly_read)
            metrics["pixel_cache_new_cells"] += len(missing)
            metrics["pixel_cache_scene_commits"] += 1
        else:
            metrics["pixel_cache_full_scene_hits"] += 1

    aligned = [anchor] + [band for band in bands if band != anchor and band in grids]
    unaligned = sorted(set(bands) - set(grids))
    output = {}
    for pair in pairs:
        pair.update(grid_crs=reference.crs.to_string(), grid_transform=list(reference.transform)[:6],
                    bands=aligned, unaligned_bands=unaligned)
        output[pair["pair_id"]] = [
            mpc.pixel_row({**slot, **cached[slot["row"], slot["col"]]}, pair)
            for slot in slots[pair["pair_id"]]
        ]
    return output


def read_scene(key, job, records, args, block_cache, pixel_cache, prior_failure):
    metrics = Counter()
    if prior_failure is not None:
        metrics["scene_failure_cache_hits"] += 1
        return None, metrics, prior_failure
    try:
        pixels = read_cached_scene(key, job.bands, job.pairs, records, args, block_cache, pixel_cache, metrics)
    except SceneAssetReadError as error:
        return None, metrics, error.record
    return pixels, metrics, None


@dataclass
class Batch:
    target: Path
    table: pa.Table
    records: list
    pairs: list
    assets: dict
    anomalies: pa.Table | None
    manifest: dict
    started: float
    pending: int = 0
    pixels: dict = field(default_factory=dict)
    skipped_pair_ids: set = field(default_factory=set)
    metrics: Counter = field(default_factory=Counter)


@dataclass
class SceneJob:
    bands: dict
    pairs: list = field(default_factory=list)
    batches: list = field(default_factory=list)


def plan_batch(original, args, index, duplicates, target, locator, run_id):
    started = perf_counter()
    mpc.progress("批次", f"{target.name} 从 {locator['file']} 第 {locator['first_row']} 行开始计划。")
    table = original
    if "sample_timestamp_utc" not in table.column_names:
        table = table.append_column("sample_timestamp_utc", pa.nulls(table.num_rows, mpc.STAMP))
    rows = mpc.prepare_observations(table, args.search_days, duplicates)
    anomalies = mpc.anomalies_table(original, rows, Path(locator["file"]), locator["first_row"], range(len(rows)))
    keep = [i for i, row in enumerate(rows) if row["has_unique_id"]]
    table = table.take(pa.array(keep, type=mpc.INT))
    records = [rows[i] for i in keep]
    index_before = index.metrics.copy()
    found, items, lookups = mpc.find_candidates(index, records, args)
    metadata, assets = {}, {}
    for key, item in items.items():
        metadata[key], assets[key] = mpc.scene_metadata(item)
    valid = [row for row in records if row["search_start_utc"] is not None]
    pairs = mpc.make_pairs(valid, found, metadata)
    manifest = {
        "run_id": run_id, "batch": target.name, "backend": "Microsoft Planetary Computer",
        "extractor": "scene_reuse", "source": locator, "neighborhood_size": args.size,
        "lookup_groups": lookups, "stac_metrics": dict(index.metrics - index_before),
        "discovery_status": dict(Counter(row["discovery_status"] for row in records)),
        "discovery_seconds": round(perf_counter() - started, 3),
    }
    mpc.progress("候选", f"{target.name} 得到 {len(assets)} 个影像产品、{len(pairs)} 个实测–影像配对。")
    return Batch(target, table, records, pairs, assets, anomalies, manifest, started)


def publish(batch, args):
    pairs = [pair for pair in batch.pairs if pair["pair_id"] not in batch.skipped_pair_ids]
    pair_ids = {pair["pair_id"] for pair in pairs}
    if len(pair_ids) != len(pairs) or set(batch.pixels) != pair_ids or any(
        [pixel["pixel_number"] for pixel in rows] != list(range(1, args.size ** 2 + 1))
        or len({pixel["pixel_id"] for pixel in rows}) != args.size ** 2
        for rows in batch.pixels.values()
    ):
        raise RuntimeError(f"{batch.target.name} 的配对与原生像元未能对账。")
    selected = []
    if args.water_rule:
        for pair in pairs:
            selected.extend(mpc.screen(pair, batch.pixels[pair["pair_id"]], args.min_mndwi,
                                       args.water_rule, args.size, args.max_distance_m))
    tables = {
        "observations": mpc.observations_with_status(batch.table, batch.records),
        "candidate_scenes": pa.Table.from_pylist(pairs, schema=mpc.PAIR_SCHEMA),
        "native_pixels": pa.Table.from_pylist(
            [pixel for pair in pairs for pixel in batch.pixels[pair["pair_id"]]], schema=mpc.PIXEL_SCHEMA,
        ),
        "selection": pa.Table.from_pylist(selected, schema=mpc.RULE_SCHEMA),
    }
    if batch.anomalies is not None:
        tables["input_anomalies"] = batch.anomalies
    batch.manifest.update(
        discovered_pairs=len(batch.pairs),
        skipped_pairs=len(batch.skipped_pair_ids),
        elapsed_seconds_before_parquet=round(perf_counter() - batch.started, 3),
        raster_metrics={key: round(val, 3) for key, val in batch.metrics.items()},
    )
    mpc.publish_batch(batch.target, tables, batch.manifest)
    mpc.progress("完成", f"{batch.target.name} 已保存，{len(batch.records)} 条观测，"
                 f"{len(pairs)} 个配对，{tables['native_pixels'].num_rows} 条像元记录，"
                 f"跳过 {len(batch.skipped_pair_ids)} 个配对。")
    batch.pixels.clear()
    return batch.target, batch.manifest


def extract_group(batches, pool, args, block_cache, pixel_cache, failure_log):
    records = {row["record_id"]: row for batch in batches for row in batch.records}
    jobs = {}
    for batch in batches:
        grouped = defaultdict(list)
        for pair in batch.pairs:
            grouped[pair["asset_id"]].append(pair)
        for asset, pairs in grouped.items():
            bands = batch.assets[asset]
            key = scene_key(pairs[0], bands)
            if key not in jobs:
                jobs[key] = SceneJob(bands)
            job = jobs[key]
            job.pairs.extend(pairs)
            job.batches.append((batch, tuple(pair["pair_id"] for pair in pairs)))
            batch.pending += 1
        batch.manifest["unique_scenes"] = batch.pending
        if batch.pending == 0:
            batch.manifest["extraction_seconds"] = 0.0

    started = perf_counter()
    order = deque(batches)

    def ready_batches():
        while order and order[0].pending == 0:
            yield publish(order.popleft(), args)

    yield from ready_batches()
    total_jobs = len(jobs)
    waiting = iter(tuple(jobs))

    def submit(key):
        return pool.submit(read_scene, key, jobs[key], records, args, block_cache, pixel_cache,
                           failure_log.errors.get(key))

    pending = {submit(key): key for key in islice(waiting, args.workers)}
    finished, skipped, submitted = 0, 0, len(pending)
    last_progress = started
    if pending:
        mpc.progress("提交", f"{len(batches)} 批合计 {total_jobs} 景读取任务，已提交 {submitted} 景。")
    while pending:
        done, _ = wait(pending, timeout=15, return_when=FIRST_COMPLETED)
        if not done:
            mpc.progress("等待", f"本组已处理 {finished}/{total_jobs} 景，其中跳过 {skipped} 景，"
                         f"仍在等待 {len(pending)} 景。")
            continue
        for future in done:
            key = pending.pop(future)
            job = jobs.pop(key)
            try:
                pixels, metrics, failure = future.result()
            except Exception:
                mpc.progress("失败", f"{job.pairs[0]['product_id']} 提取中断，其他已完成的景可以续跑。")
                raise
            if failure is not None:
                pairs_by_id = {pair["pair_id"]: pair for pair in job.pairs}
                skipped += 1
            for position, (batch, pair_ids) in enumerate(job.batches):
                if failure is None:
                    batch.pixels.update({pair_id: pixels[pair_id] for pair_id in pair_ids})
                else:
                    failure_log.record(key, batch.target.name, [pairs_by_id[pair_id] for pair_id in pair_ids], failure)
                    batch.skipped_pair_ids.update(pair_ids)
                    batch.metrics["scenes_skipped_in_batch"] += 1
                batch.pending -= 1
                if batch.pending == 0:
                    # 从组内开始调度到本批最后一景返回，包含该批的组内等待。
                    batch.manifest["extraction_seconds"] = round(perf_counter() - started, 3)
                # 多批共同使用的读取量只记入第一个使用该景的批次。
                if position == 0:
                    batch.metrics.update(metrics)
                    if not metrics.get("scene_failure_cache_hits"):
                        batch.metrics["scene_tasks_executed"] += 1
                else:
                    batch.metrics["scenes_reused_from_group"] += 1
            if failure is not None:
                mpc.progress("跳过", f"{job.pairs[0]['product_id']} 的 {failure['band']} {failure['operation']} 失败，"
                             f"已记录 {len(job.pairs)} 个配对到 {FAILED_SCENES_FILE}。")
            finished += 1
            next_key = next(waiting, None)
            if next_key is not None:
                pending[submit(next_key)] = next_key
                submitted += 1
        now = perf_counter()
        if finished == len(done) or finished == total_jobs or now - last_progress >= 2:
            mpc.progress("提取", f"本组已提交 {submitted}/{total_jobs} 景，"
                         f"已处理 {finished}/{total_jobs} 景，其中跳过 {skipped} 景。")
            last_progress = now
        yield from ready_batches()


def process_inputs(args, index, accepted, source_numbers, duplicates, errors, run_id, pixel_cache, failure_log, started):
    folders = args.output / "batches"
    folders.mkdir(parents=True, exist_ok=True)
    completed = []
    totals, new_rows, raster_totals = Counter(), Counter(), Counter()
    total_batches = new_batches = skipped_pairs = 0
    group = []
    block_cache = mpc.BlockCache(args.cache_mb)

    def account(target, manifest, fresh):
        nonlocal total_batches, new_batches, skipped_pairs
        total_batches += 1
        totals.update(manifest["rows"])
        skipped_pairs += manifest.get("skipped_pairs", 0)
        if fresh:
            new_batches += 1
            new_rows.update(manifest["rows"])
            raster_totals.update(manifest["raster_metrics"])
        if args.combine:
            completed.append((target, manifest))

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        for path, detail in accepted:
            file_number = source_numbers[path]
            mpc.progress("读取", f"文件 {file_number}/{len(source_numbers)}：{path.name}，{detail['rows']} 条。")
            for first, original in mpc.iter_input_file(path, detail, args.batch_size, errors):
                number = (first - 1) // args.batch_size + 1
                name = f"batch_{file_number:06d}_{number:06d}" if args.input.is_dir() else f"batch_{number:06d}"
                target = folders / name
                locator = {**detail, "first_row": first, "input_rows": original.num_rows}
                if target.exists():
                    manifest = mpc.verify_batch(target, run_id)
                    if manifest.get("source") != locator:
                        raise ValueError(f"批次输入位置不一致：{target}")
                    account(target, manifest, False)
                    mpc.progress("续跑", f"{name} 校验通过，沿用已有结果。")
                else:
                    group.append(plan_batch(original, args, index, duplicates, target, locator, run_id))
                    if len(group) == args.group_batches:
                        for folder, manifest in extract_group(group, pool, args, block_cache, pixel_cache, failure_log):
                            account(folder, manifest, True)
                        group.clear()
        if group:
            for folder, manifest in extract_group(group, pool, args, block_cache, pixel_cache, failure_log):
                account(folder, manifest, True)

    deferred = {"parquet_read_failed", "record_id_read_failed"}
    if args.combine and completed and not any(error["reason"] in deferred for error in errors):
        # 续跑批次可能先被计入；合并时仍按原始输入分片与批次编号输出。
        mpc.merge_batches(args.output, run_id, sorted(completed, key=lambda entry: entry[0].name))
    mpc.save_json(args.output / "run_summary.json", {
        "run_id": run_id, "total_batches": total_batches, "rows": dict(totals),
        "new_batches_this_invocation": new_batches, "new_rows": dict(new_rows),
        "raster_metrics_this_invocation": dict(raster_totals),
        "failed_scenes_log": failure_log.path.name, "failed_scenes": len(failure_log.errors),
        "skipped_pairs": skipped_pairs,
        "input_file_anomalies": len(errors), "wall_seconds": round(perf_counter() - started, 3),
    })
    mpc.progress("完成", f"处理完成 {total_batches} 批，新写入 {new_batches} 批。结果在 {args.output}。")


def run(args):
    if args.mode == "index":
        mpc.run(args)
        return
    started = perf_counter()
    mpc.progress("启动", f"跨批复用版，{args.group_batches} 批一组，最多 {args.workers} 景并发。"
                 f"输入 {args.input}，输出 {args.output}。")
    mpc.progress("缓存", f"影像目录 {args.index}；原生像元 {args.pixel_cache}。")
    planned, errors = mpc.input_plan(args.input)
    args.output.mkdir(parents=True, exist_ok=True)
    args.index.parent.mkdir(parents=True, exist_ok=True)
    args.pixel_cache.parent.mkdir(parents=True, exist_ok=True)
    identity = [{"path": str(path), **detail} for path, detail in planned]
    source_numbers = {path: number for number, (path, _) in enumerate(planned, 1)}
    with (
        closing(sqlite3.connect(args.output / "writer.sqlite", timeout=0)) as writer,
        closing(sqlite3.connect(args.index, timeout=30)) as catalog_db,
        closing(sqlite3.connect(args.pixel_cache, timeout=30, check_same_thread=False)) as pixels_db,
    ):
        writer.execute("BEGIN IMMEDIATE")
        index = mpc.SceneIndex(catalog_db, mpc.INDEX_TILE_DEGREES, mpc.MAX_INDEX_PAGES,
                               allow_fetch=args.mode != "match")
        run_id = mpc.configure_run(args, identity, index)
        accepted, duplicates = mpc.reuse_or_scan_ids(planned, errors, args.output)
        failure_log = FailedSceneLog(args.output / FAILED_SCENES_FILE, run_id)
        try:
            process_inputs(args, index, accepted, source_numbers, duplicates, errors, run_id,
                           PixelCache(pixels_db), failure_log, started)
        finally:
            mpc.save_json(args.output / "input_file_anomalies.json", errors)


def main():
    root = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", choices=("all", "index", "match"), default="all")
    parser.add_argument("--input", type=Path, default=root / INPUT_PARQUET)
    parser.add_argument("--output", type=Path, default=root / OUTPUT_DIR)
    parser.add_argument("--index", type=Path, default=root / INDEX_FILE)
    parser.add_argument("--pixel-cache", type=Path, default=root / PIXEL_CACHE if PIXEL_CACHE is not None else None)
    parser.add_argument("--search-days", type=int, default=SEARCH_DAYS)
    parser.add_argument("--size", type=int, choices=(3, 5), default=NEIGHBORHOOD)
    parser.add_argument("--missions", nargs="+", choices=mpc.MISSIONS, default=mpc.MISSIONS_TO_USE)
    parser.add_argument("--include-tier2", action=argparse.BooleanOptionalAction, default=mpc.INCLUDE_TIER2)
    parser.add_argument("--water-rule", choices=("qa_water", "mndwi", "and", "or"), default=mpc.WATER_RULE)
    parser.add_argument("--min-mndwi", type=float, default=mpc.MIN_MNDWI)
    parser.add_argument("--max-distance-m", type=float, default=mpc.MAX_DISTANCE_M)
    parser.add_argument("--workers", type=int, default=SCENE_WORKERS)
    parser.add_argument("--batch-size", type=int, default=BATCH_SIZE)
    parser.add_argument("--group-batches", type=int, default=GROUP_BATCHES)
    parser.add_argument("--cache-mb", type=int, default=BLOCK_CACHE_MIB)
    parser.add_argument("--combine", action=argparse.BooleanOptionalAction, default=mpc.COMBINE_TABLES)
    args = parser.parse_args()
    args.input, args.output, args.index = (path.resolve() for path in (args.input, args.output, args.index))
    args.pixel_cache = (args.pixel_cache or args.output / "native_pixel_cache.sqlite").resolve()
    write_paths = (args.output, args.index, args.pixel_cache)
    if any(path == args.input or args.input.is_dir() and path.is_relative_to(args.input) for path in write_paths):
        parser.error("结果、影像索引和像元缓存应放在输入目录外。")
    if args.index == args.pixel_cache:
        parser.error("影像目录与像元缓存使用各自的 SQLite 文件。")
    if args.search_days < 0 or args.cache_mb < 0 or min(args.workers, args.batch_size, args.group_batches) < 1:
        parser.error("并发、每批记录数和每组批数应为正数，时间窗和内存缓存应非负。")
    uses_mndwi = args.water_rule in {"mndwi", "and", "or"}
    if uses_mndwi != (args.min_mndwi is not None) or (uses_mndwi and not math.isfinite(args.min_mndwi)):
        parser.error("使用 MNDWI 的规则必须指定有限阈值，其他规则请留空。")
    if args.max_distance_m is not None and (
        not args.water_rule or not math.isfinite(args.max_distance_m) or args.max_distance_m < 0
    ):
        parser.error("最大距离须为有限非负数，并与选格规则同时使用。")
    try:
        mpc.load_backend()
    except ModuleNotFoundError as error:
        parser.exit(2, f"缺少依赖 {error.name}，请沿用原版 MPC 的安装环境。\n")
    run(args)


if __name__ == "__main__":
    main()
