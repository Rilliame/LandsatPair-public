# -*- coding: utf-8 -*-
"""MPC/GEE V4.3.4: reliable global discovery, sparse extraction and versioned offline export.

This standalone file embeds the verified V3.2 scientific and IO backend.
Project inputs and prior outputs remain unchanged; V4.1 owns its own data directory.
No full-scene downloads. Both request queues must be sealed before extraction.
A write stage requires --execute; use --stage status for a read-only query.
"""
import linecache as _bundle_linecache
import sys as _bundle_sys
import types as _bundle_types

def _load_embedded_module(name, source):
    filename = str(__file__) + "::" + name + ".py"
    module = _bundle_types.ModuleType(name)
    module.__file__ = __file__
    module.__package__ = ""
    if name in _bundle_sys.modules:
        raise RuntimeError("Unexpected module already loaded: " + name)
    _bundle_sys.modules[name] = module
    _bundle_linecache.cache[filename] = (len(source), None, source.splitlines(keepends=True), filename)
    try:
        exec(compile(source, filename, "exec", dont_inherit=True), module.__dict__)
    except BaseException:
        _bundle_sys.modules.pop(name, None)
        raise
    return module

# ===== landsat_mpc_pipeline =====
_load_embedded_module('landsat_mpc_pipeline', r'''"""Landsat Collection 2 Level-2 水质匹配（Microsoft Planetary Computer）。

运行环境建议 Python 3.11 或 3.13。先在虚拟环境安装依赖：
    python -m pip install "rasterio>=1.4,<2" "pystac-client>=0.8,<1" "planetary-computer>=1,<2" "shapely>=2,<3" "pyarrow>=18" numpy
Windows 上虚拟环境宜放在英文路径，避免部分 GDAL 版本读取中文路径中的证书失败。

直接运行会读取脚本旁的完整编号分片目录，并使用 Windows i9-14900K、128 GB 内存的默认设置。
可从命令行覆盖输入、输出和并发数：
    python landsat_mpc_pipeline.py --input observations.parquet --output result_3x3
    python landsat_mpc_pipeline.py --input observations.parquet --output result_5x5 --size 5 --workers 4

输入至少有 record_id、longitude、latitude、date_label 四列。record_id 在整个输入中唯一，
经纬度为 WGS84 原始坐标，date_label 为 YYYY-MM-DD。可选 sample_timestamp_utc 须带时区。
目录只读名为 source-N.parquet 的直接分片，严格按整数编号和分片内物理行序处理。
异常记录写入各批 input_anomalies.parquet，含原字段、文件、1 起算的行号和原因。
缺失或重复 ID 的记录只进入异常表，其他有唯一 ID 的拒配行也在观测表保留状态。
输入文件异常存于 input_file_anomalies.json，后续可读分片继续运行。

默认一次完成索引、匹配、提取和合并。--mode index 可预建索引，--mode match 使用已有索引
跳过在线 STAC 查询。像元读取仍访问 MPC 的 COG。原参数重跑会校验并跳过已完成批次。
修改时间窗、传感器、Tier、邻域或水体规则时，请指定新的输出目录。仅调并发时可以续跑。
默认检索 Tier 1 和 Tier 2。窗口内每个候选产品独立配对并提取，同景的不同版本也保留。
QA/MNDWI 只标注筛选结果。缺格、云和九格均不通过的配对仍写入主表。
九格保存产品提供的光学 DN、地表反射率和可对齐的地表温度。异网格波段只记元数据。
pair_id / pixel_id 是源内唯一键，product_pair_id / product_pixel_id 用于匹配 GEE 同一产品。
本版新增候选和波段字段，请用新输出目录。仅复现 Tier 1 搜索时传 --no-include-tier2。

结果保存在 batches/，启用合并时也会生成 combined/ 中的四张 Parquet 表。
默认分批保存完整结果，避免全库再读写一遍。需要额外生成合并表时加 --combine。
终端实时显示分片、目录查询提交与返回、影像读取和 Parquet 写入进度。
run_manifest.json 记录每批时间与读取块数。worker_seconds 是工作线程耗时之和，
decoded_bytes 是解码后的数据量。run_summary.json 记录本次运行的实际墙钟时间。
"""

from pathlib import Path


# ===== 前置设置：通常只改这里。相对路径都以这个脚本所在目录为基准。 =====
INPUT_PARQUET = Path("master_database_parquet_v7_20261126") / "data"  # 当前的编号分片目录。
OUTPUT_DIR = Path("mpc_result_3x3_server")       # 批次大小已调整，服务器版使用独立输出目录。
INDEX_FILE = Path("mpc_landsat_catalog.sqlite") # 可在不同邻域实验间共用。换新索引时使用新输出目录。
SEARCH_DAYS = 10                                # 实测时刻/日期两侧的候选窗口。日期不明时区仍保留 ±14 小时余量。
NEIGHBORHOOD = 3                                # 3 或 5，写出全部原生格位。
MISSIONS_TO_USE = ("LT04", "LT05", "LE07", "LC08", "LC09")
INCLUDE_TIER2 = True                            # 完整留存口径默认检索 Tier 1 和 Tier 2。
WATER_RULE = None                               # None 仅提取。也可设 "qa_water"、"mndwi"、"and" 或 "or"。
MIN_MNDWI = None                                # 使用 MNDWI 规则时填阈值，如 0.0。
MAX_DISTANCE_M = None                           # 可选。仅约束邻域最近合格格，单位为米。
BATCH_SIZE = 2048                               # 每批实测记录数。大批次减少小文件及重复图块读取。
SCENE_WORKERS = 12                              # 单进程同时读取的影像数上限，受服务器网络和 MPC 限流影响。
CACHE_MB = 8192                                 # 原生图块缓存上限，按 MiB 计。内存随使用增长。
ID_SCAN_CACHE_MB = 512                          # 全量去重预检的 SQLite 页缓存上限，按 MiB 计。
INDEX_TILE_DEGREES = 5                          # 建目录索引的空间分区，时间按月。像元位置仍用原始经纬度。
MAX_INDEX_PAGES = 100                           # 单格单月分页保护。超过即停止，索引不会写入残页。
COMBINE_TABLES = False                          # 分批表保留全部数据。按需用 --combine 额外生成合并表。
# ===== 前置设置结束 =====

import argparse
from bisect import bisect_left
from collections import Counter, OrderedDict, defaultdict
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from functools import lru_cache
import hashlib
from itertools import islice
import json
import math
import re
from math import asin, cos, floor, radians, sin, sqrt
import sqlite3
import tempfile
from threading import Lock
from time import perf_counter, sleep
from urllib.parse import unquote, urlsplit, urlunsplit
from uuid import uuid4
import zlib

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


STAC_URL = "https://planetarycomputer.microsoft.com/api/stac/v1"
COLLECTION = "landsat-c2-l2"
PROGRESS_LOCK = Lock()
CATALOG_START = datetime(1982, 8, 22, tzinfo=timezone.utc)  # 官方目录公布的最早影像日期。
# 平台映射覆盖全部卫星，筛选范围由上面的 MISSIONS_TO_USE 单独控制。
PLATFORMS = {"landsat-4": "LT04", "landsat-5": "LT05", "landsat-7": "LE07", "landsat-8": "LC08", "landsat-9": "LC09"}
SENSORS = {"LT04": "TM", "LT05": "TM", "LE07": "ETM", "LC08": "OLI_TIRS", "LC09": "OLI_TIRS"}
BLOB_HOST = "landsateuwest.blob.core.windows.net"
TABLE_NAMES = ("observations", "candidate_scenes", "native_pixels", "selection")
REQUIRED_INPUT = ("record_id", "longitude", "latitude", "date_label")
PIPELINE_VERSION = 2
GDAL_CONFIG = {
    "GDAL_DISABLE_READDIR_ON_OPEN": "EMPTY_DIR", "GDAL_HTTP_CONNECTTIMEOUT": "15",
    "GDAL_HTTP_TIMEOUT": "45", "GDAL_HTTP_MAX_RETRY": "2", "GDAL_HTTP_RETRY_DELAY": "2",
}


# 由已验证的 MPC 小试代码原样复用时间、标准输出表、QA/SR 与原生像元定位。
MISSIONS = ("LT04", "LT05", "LE07", "LC08", "LC09")
SR = tuple(f"SR_B{i}" for i in range(1, 8))
QA = ("QA_PIXEL", "QA_RADSAT", "SR_CLOUD_QA", "SR_QA_AEROSOL", "SR_ATMOS_OPACITY", "ST_QA")
ST = ("ST_B6", "ST_B10")
SAMPLE_BANDS = SR + ST + QA
RETENTION_SCHEMA_VERSION = 2
INPUT_VALIDATION_VERSION = 1
ANOMALY_FIELDS = {"input_file", "input_row", "input_anomaly_reasons", "input_match_skipped"}
WGS84_LABELS = {"WGS84", "WGS 84", "WGS1984", "WGS 1984", "EPSG:4326", "EPSG:4326 (WGS84)"}
MISSING = -99999
INT, FLOAT, TEXT = pa.int64(), pa.float64(), pa.string()
STAMP = pa.timestamp("us", tz="UTC")
OBS_EXTRA = [("candidate_count", INT), ("discovery_status", TEXT),
             ("search_start_utc", STAMP), ("search_end_utc_exclusive", STAMP)]
PAIR_SCHEMA = pa.schema([
    ("pair_id", TEXT), ("record_id", TEXT), ("scene_id", TEXT), ("product_id", TEXT),
    ("asset_id", TEXT), ("spacecraft", TEXT), ("sensor", TEXT), ("tier", TEXT),
    ("processing_level", TEXT), ("processing_version", TEXT), ("product_generated", TEXT),
    ("acquisition_utc", STAMP), ("wrs_path", INT), ("wrs_row", INT), ("slc_off_era", pa.bool_()),
    ("time_basis", TEXT), ("time_diff_hours", FLOAT), ("abs_time_diff_hours", FLOAT),
    ("earliest_possible_delta_hours", FLOAT), ("latest_possible_delta_hours", FLOAT),
    ("grid_crs", TEXT), ("grid_transform", pa.list_(FLOAT)), ("bands", pa.list_(TEXT)),
    ("other_versions", pa.list_(TEXT)), ("image_properties_json", TEXT),
    ("match_backend", TEXT), ("product_pair_id", TEXT),
    ("available_bands", pa.list_(TEXT)), ("unaligned_bands", pa.list_(TEXT)),
])
PIXEL_SCHEMA = pa.schema([
    ("pair_id", TEXT), ("pixel_id", TEXT), ("pixel_number", INT), ("col_offset", INT),
    ("row_offset", INT), ("col", INT), ("row", INT), ("center_x", FLOAT), ("center_y", FLOAT),
    ("longitude", FLOAT), ("latitude", FLOAT), ("distance_m", FLOAT),
    *((f"dn_{band.lower()}", INT) for band in SR),
    *((band.lower(), FLOAT) for band in SR),
    *((band.lower(), INT) for band in QA),
    ("qa_flags_json", TEXT), ("mndwi", FLOAT), ("mndwi_status", TEXT),
    ("missing_sr_bands", pa.list_(TEXT)), ("pixel_status", TEXT),
    ("product_pixel_id", TEXT),
    *((f"dn_{band.lower()}", INT) for band in ST),
    *((f"{band.lower()}_kelvin", FLOAT) for band in ST),
])
RULE_SCHEMA = pa.schema([
    ("pair_id", TEXT), ("rule_id", TEXT), ("mode", TEXT), ("min_mndwi", FLOAT),
    ("water_rule", TEXT), ("eligible_count", INT), ("selected_pixel_id", TEXT),
    ("selected_distance_m", FLOAT), ("status", TEXT),
    ("pixel_checks", pa.list_(pa.struct([
        ("pixel_id", TEXT), ("quality_pass", pa.bool_()), ("water_pass", pa.bool_()),
        ("eligible", pa.bool_()), ("reasons", pa.list_(TEXT)),
    ]))),
])


def progress(stage, message):
    with PROGRESS_LOCK:
        print(f"[{datetime.now():%H:%M:%S}] [MPC·{stage}] {message}", flush=True)


def json_text(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def stable_id(*parts):
    return hashlib.sha256(json_text(parts).encode()).hexdigest()[:24]


def search_bounds(obs, days):
    margin = timedelta(days=days)
    instant = obs["sample_timestamp_utc"]
    if instant is not None:
        # GEE filterDate 的结束时刻不包含在范围内。延长 1 毫秒纳入恰好 +10 天等边界。
        return instant - margin, instant + margin + timedelta(milliseconds=1)
    day = datetime.combine(date.fromisoformat(obs["date_label"]), time.min, tzinfo=timezone.utc)
    # 只有当地日期时，先将整日扩为保守 UTC 区间，再向两侧加检索天数。
    # 此类配对仅记录可能时差区间，精确小时差留空。
    uncertainty = timedelta(hours=14)
    return day - uncertainty - margin, day + timedelta(days=1) + uncertainty + margin


def make_pairs(observations, found, metadata):
    pairs = []
    for obs in observations:
        by_scene = defaultdict(list)
        for asset in sorted(set(found[obs["record_id"]])):
            props = metadata[asset][1]
            scene_id = props.get("LANDSAT_SCENE_ID") or props["LANDSAT_PRODUCT_ID"]
            by_scene[scene_id].append(asset)
        obs["candidate_count"] = sum(map(len, by_scene.values()))
        obs["discovery_status"] = "candidates_found" if by_scene else "no_candidate_scene"
        # 每个服务返回的产品资产都生成配对，同一景的其他版本也各自采样。
        for scene_id, asset in sorted((scene, asset) for scene, assets in by_scene.items() for asset in assets):
            raw, props, grid, bands = metadata[asset]
            product_id = props.get("LANDSAT_PRODUCT_ID")
            product_pair_id = stable_id(obs["record_id"], product_id) if product_id else None
            acquired = datetime.fromtimestamp(props["system:time_start"] / 1000, tz=timezone.utc)
            instant = obs["sample_timestamp_utc"]
            diff = (acquired - instant).total_seconds() / 3600 if instant else None
            if instant and not (obs["search_start_utc"] <= acquired < obs["search_end_utc_exclusive"]):
                raise RuntimeError(f"Unexpected scene time for {asset}")
            # 时差定义为影像获取时间减实测时间。日期不精确时给出可能时差上下界。
            day_left, day_right = search_bounds(obs, 0)
            earliest = diff if instant else (acquired - day_right).total_seconds() / 3600
            latest = diff if instant else (acquired - day_left).total_seconds() / 3600
            pairs.append({
                "pair_id": stable_id(obs["record_id"], asset), "record_id": obs["record_id"],
                "scene_id": scene_id, "product_id": product_id, "asset_id": asset,
                "spacecraft": props["SPACECRAFT_ID"], "sensor": props.get("SENSOR_ID"),
                "tier": props.get("COLLECTION_CATEGORY"), "processing_level": props.get("PROCESSING_LEVEL"),
                "processing_version": props.get("PROCESSING_SOFTWARE_VERSION"),
                "product_generated": str(props["DATE_PRODUCT_GENERATED"]) if "DATE_PRODUCT_GENERATED" in props else None,
                "acquisition_utc": acquired, "wrs_path": props.get("WRS_PATH"), "wrs_row": props.get("WRS_ROW"),
                "slc_off_era": props["SPACECRAFT_ID"] == "LANDSAT_7" and acquired.date() >= date(2003, 6, 1),
                "time_basis": "explicit_utc_offset" if instant else "calendar_day_unknown_offset",
                "time_diff_hours": diff, "abs_time_diff_hours": abs(diff) if diff is not None else None,
                "earliest_possible_delta_hours": earliest, "latest_possible_delta_hours": latest,
                "grid_crs": grid["crs"], "grid_transform": grid["crs_transform"], "bands": bands,
                "other_versions": [other for other in by_scene[scene_id] if other != asset],
                "image_properties_json": json_text(raw), "match_backend": "mpc",
                "product_pair_id": product_pair_id, "available_bands": list(raw.get("available_bands", bands)),
                "unaligned_bands": sorted(set(raw.get("available_bands", bands)) - set(bands)),
            })
    return pairs


def decode_qa(pixels, modern):
    flags = {}
    pixel = pixels["qa_pixel"]
    if pixel is not None:
        names = ("fill", "dilated_cloud", "cirrus" if modern else "unused_bit_2",
                 "cloud", "shadow", "snow", "clear", "water")
        flags.update({name: (pixel >> bit) & 1 for bit, name in enumerate(names)})
        for bit, name in ((8, "cloud"), (10, "shadow"), (12, "snow")):
            flags[f"{name}_confidence_code"] = (pixel >> bit) & 3
        flags["cirrus_confidence_code" if modern else "bits_14_15_code"] = (pixel >> 14) & 3
    saturation = pixels["qa_radsat"]
    if saturation is not None:
        names = {bit: f"band_{bit + 1}_saturated" for bit in range(7)}
        if modern:
            names.update({8: "band_9_saturated", 11: "terrain_occlusion"})
        else:
            names.update({5: "band_6_low_saturated", 8: "band_6_high_saturated", 9: "dropped_pixel"})
        flags["radsat"] = {name: (saturation >> bit) & 1 for bit, name in names.items()}
    cloud = pixels["sr_cloud_qa"]
    if cloud is not None:
        flags["sr_cloud"] = {
            name: (cloud >> bit) & 1 for bit, name in enumerate(
                ("dark_dense_vegetation", "cloud", "cloud_shadow", "adjacent_cloud", "snow", "water")
            )
        }
    aerosol = pixels["sr_qa_aerosol"]
    if aerosol is not None:
        flags["aerosol"] = {
            "fill": aerosol & 1, "valid_retrieval": (aerosol >> 1) & 1, "water": (aerosol >> 2) & 1,
            "interpolated": (aerosol >> 5) & 1, "level_code": (aerosol >> 6) & 3,
        }
    return flags


def pixel_row(props, pair):
    grid_col, grid_row = props.get("grid_col"), props.get("grid_row")
    # 核对原生像元中心的逆仿射位置，防止落到相邻格。
    if grid_col is None or grid_row is None or not (
        math.isclose(grid_col, props["col"] + 0.5, abs_tol=1e-7, rel_tol=0)
        and math.isclose(grid_row, props["row"] + 0.5, abs_tol=1e-7, rel_tol=0)
    ):
        raise RuntimeError(
            f"Native grid mismatch for {pair['asset_id']} {props['pair_id']}: "
            f"received center ({grid_col}, {grid_row}) for pixel ({props['col']}, {props['row']})"
        )
    offsets = (props["row_offset"], props["col_offset"])
    product_pair_id = pair.get("product_pair_id")
    row = dict(props, pixel_id=stable_id(pair["pair_id"], *offsets),
               product_pixel_id=stable_id(product_pair_id, *offsets) if product_pair_id else None)
    for band in SAMPLE_BANDS:
        value = props.get(band)
        if value is not None and value != MISSING and int(value) != value:
            raise ValueError(f"Expected an unscaled integer in {band}")
        row[("dn_" if band in SR + ST else "") + band.lower()] = (
            int(value) if value is not None and value != MISSING else None
        )
    modern = pair["spacecraft"] in {"LANDSAT_8", "LANDSAT_9"}
    flags = decode_qa(row, modern)
    fill = bool(flags.get("fill"))
    # 保留原始 DN，同时按 Collection 2 Level-2 的比例系数和偏移换算地表反射率。
    for band in SR:
        dn = row[f"dn_{band.lower()}"]
        row[band.lower()] = dn * 0.0000275 - 0.2 if dn is not None and dn > 0 and not fill else None
    for band in ST:
        dn = row[f"dn_{band.lower()}"]
        row[f"{band.lower()}_kelvin"] = dn * 0.00341802 + 149 if dn is not None and dn > 0 else None
    # MNDWI 使用绿色和 SWIR1 反射率，Landsat 8/9 与 4/5/7 的波段编号不同。
    # 只要反射率有效就计算 MNDWI，QA 和水体判定在 screen() 单独执行。
    green, swir = (row["sr_b3"], row["sr_b6"]) if modern else (row["sr_b2"], row["sr_b5"])
    row["mndwi"] = None
    if green is None or swir is None:
        row["mndwi_status"] = "missing_input"
    elif abs(green + swir) < 1e-8:
        row["mndwi_status"] = "near_zero_denominator"
    else:
        row["mndwi"] = (green - swir) / (green + swir)
        row["mndwi_status"] = "computed"
    expected_sr = SR if modern else tuple(band for band in SR if band != "SR_B6")
    row["missing_sr_bands"] = [band for band in expected_sr if row[band.lower()] is None]
    row["pixel_status"] = (
        "dropped_pixel" if flags.get("radsat", {}).get("dropped_pixel") else
        "fill" if fill else "sr_missing" if row["missing_sr_bands"] else "sampled"
    )
    row["qa_flags_json"] = json_text(flags)
    return row


def screen(pair, pixels, min_mndwi, water_rule, neighborhood_size=3, max_distance_m=None):
    checks = []
    for pixel in pixels:
        flags = json.loads(pixel["qa_flags_json"])
        reasons = []
        # 先判数据质量：缺值、云及云影、雪、卷云、指定饱和位和地形遮挡等。
        if pixel["pixel_status"] != "sampled":
            reasons.append(pixel["pixel_status"])
        if pixel["qa_pixel"] is None:
            reasons.append("qa_pixel_missing")
        if pixel["qa_radsat"] is None:
            reasons.append("qa_radsat_missing")
        reasons.extend(name for name in ("cloud", "dilated_cloud", "shadow", "snow", "cirrus") if flags.get(name))
        if any(value for key, value in flags.get("radsat", {}).items()
               if key in {f"band_{band[-1]}_saturated" for band in SR} or key == "terrain_occlusion"):
            reasons.append("saturated_or_terrain_occluded")
        quality = not reasons
        # 水体判定独立于数据质量。默认试验组合通过命令传入：and 加阈值 0。
        mndwi_water = pixel["mndwi"] is not None and min_mndwi is not None and pixel["mndwi"] >= min_mndwi
        water = bool(flags.get("water")) if water_rule == "qa_water" else mndwi_water
        if water_rule == "and":
            water = mndwi_water and bool(flags.get("water"))
        if water_rule == "or":
            water = mndwi_water or bool(flags.get("water"))
        if not water:
            reasons.append("water_rule_failed")
        checks.append({"pixel_id": pixel["pixel_id"], "quality_pass": quality, "water_pass": water,
                       "eligible": quality and water, "reasons": reasons})
    settings = {"min_mndwi": min_mndwi, "water_rule": water_rule}
    rule_scope = settings.copy()
    if neighborhood_size != 3 or max_distance_m is not None:
        rule_scope.update(neighborhood_size=neighborhood_size, max_distance_m=max_distance_m)
    rule_id = "pilot-v1-" + stable_id(rule_scope)
    output = []
    center_number = (neighborhood_size ** 2 + 1) // 2
    for mode in ("center", f"nearest_{neighborhood_size}x{neighborhood_size}"):
        eligible = [pixel for pixel, check in zip(pixels, checks)
                    if check["eligible"]
                    and (mode != "center" or pixel["pixel_number"] == center_number)
                    and (mode == "center" or max_distance_m is None or pixel["distance_m"] <= max_distance_m)]
        # 优先离实测坐标最近的合格中心，距离相同按格号确定结果。
        selected = min(eligible, key=lambda pixel: (pixel["distance_m"], pixel["pixel_number"]), default=None)
        output.append({
            "pair_id": pair["pair_id"], "rule_id": rule_id, "mode": mode, **settings,
            "eligible_count": len(eligible), "selected_pixel_id": selected["pixel_id"] if selected else None,
            "selected_distance_m": selected["distance_m"] if selected else None,
            "status": "selected" if selected else "no_eligible_pixel", "pixel_checks": checks,
        })
    return output


def product_prefixes(filenames):
    suffixes = [f"_{band}.TIF" for band in SR]
    return {name[:-len(suffix)] for name in filenames for suffix in suffixes if name.upper().endswith(suffix)}


def scene_metadata(item):
    original = item.properties
    mission = PLATFORMS[original["platform"]]
    files = {unquote(urlsplit(asset.href).path).rsplit("/", 1)[-1]: asset.href
             for asset in item.assets.values()}
    # 依 USGS 文件后缀识别波段。相同 STAC 资产名在不同卫星对应的波段号可能不同。
    reference = product_prefixes(files)
    if len(reference) != 1:
        raise ValueError(f"{item.id}: expected one product with a native surface reflectance grid")
    product_id, = reference
    upper_files = {name.upper(): href for name, href in files.items()}
    bands = {band: upper_files[f"{product_id}_{band}.TIF".upper()] for band in SAMPLE_BANDS
             if f"{product_id}_{band}.TIF".upper() in upper_files}

    # 产品名中的第二个日期来自 USGS；STAC created 可能表示入库时间。
    generated = datetime.strptime(product_id.split("_")[4], "%Y%m%d").replace(tzinfo=timezone.utc)
    properties = {
        "LANDSAT_SCENE_ID": original.get("landsat:scene_id") or "_".join((mission, *product_id.split("_")[2:4])),
        "LANDSAT_PRODUCT_ID": product_id, "DATE_PRODUCT_GENERATED": int(generated.timestamp() * 1000),
        "SPACECRAFT_ID": original["platform"].upper().replace("-", "_"),
        "SENSOR_ID": SENSORS[mission], "COLLECTION_CATEGORY": original["landsat:collection_category"],
        "PROCESSING_LEVEL": original.get("landsat:correction") or product_id.split("_")[1],
        "WRS_PATH": int(original["landsat:wrs_path"]), "WRS_ROW": int(original["landsat:wrs_row"]),
        "system:time_start": item.datetime.timestamp() * 1000,
    }
    raw = {"stac_item_id": item.id, "stac_properties": original, "product_generation_date_precision": "day",
           "available_bands": list(bands)}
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


def load_backend():
    """延迟导入遥感依赖，方便直接查看 --help 或合并已有结果。"""
    global planetary_computer, rasterio, Client, StacApiIO, Item, Retry, shape, Point, prep
    global MaskFlags, RasterioIOError, transform
    import planetary_computer
    import rasterio
    from pystac import Item
    from pystac_client import Client
    from pystac_client.stac_api_io import StacApiIO
    from rasterio.enums import MaskFlags
    from rasterio.errors import RasterioIOError
    from rasterio.warp import transform
    from shapely.geometry import Point, shape
    from shapely.prepared import prep
    from urllib3.util.retry import Retry


def file_sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def save_json(path, data):
    temp = path.with_name(path.name + ".pending")
    temp.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    temp.replace(path)


def parse_instant(value):
    # 只有可靠且带偏移的采样时刻才用于 UTC 匹配。
    if isinstance(value, str):
        if value.endswith("-00:00"):
            return None
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            return None
    if isinstance(value, datetime) and value.utcoffset() is not None:
        try:
            return value.astimezone(timezone.utc)
        except (OverflowError, ValueError):
            return None
    return None


def prepare_observations(table, days, duplicates):
    optional = ("sample_timestamp_utc", "date_precision", "coordinate_crs", "sample_phase")
    columns = [*REQUIRED_INPUT, *(name for name in optional if name in table.column_names)]
    records = table.select(columns).to_pylist()
    for row in records:
        reasons = []
        key = row["record_id"]
        has_id = isinstance(key, str) and bool(key.strip())
        if not has_id:
            reasons.append("invalid_record_id")
        elif key in duplicates:
            reasons.append("duplicate_record_id")

        if not all(type(row[name]) in (int, float) and -limit <= row[name] <= limit
                   for name, limit in (("longitude", 180), ("latitude", 90))):
            reasons.append("invalid_coordinates")
        if "coordinate_crs" in row:
            crs = str(row["coordinate_crs"] or "").strip().upper()
            if crs not in WGS84_LABELS and not crs.startswith("EPSG:4326 TRANSFORMED FROM "):
                reasons.append("unverified_coordinate_crs")
        if "date_precision" in row and row["date_precision"] not in ("day", "hour", "minute", "second"):
            reasons.append("unverified_day_precision")

        raw_instant = row.get("sample_timestamp_utc")
        row["sample_timestamp_utc"] = parse_instant(raw_instant)
        day = row["date_label"]
        if isinstance(day, date) and not isinstance(day, datetime):
            day = row["date_label"] = day.isoformat()
        try:
            date_ok = isinstance(day, str) and date.fromisoformat(day).isoformat() == day
        except ValueError:
            date_ok = False
        if not date_ok and row["sample_timestamp_utc"] is None:
            reasons.append("missing_or_invalid_date")

        phase = row.get("sample_phase", "comparison")
        if phase not in ("diagnostic", "comparison"):
            reasons.append("invalid_sample_phase")
        row["input_phase"] = phase if phase in ("diagnostic", "comparison") else "comparison"
        row.update(candidate_count=0, search_start_utc=None, search_end_utc_exclusive=None)
        if not reasons:
            try:
                row["search_start_utc"], row["search_end_utc_exclusive"] = search_bounds(row, days)
            except (ValueError, OverflowError):
                reasons.append("invalid_search_window")
        row["discovery_status"] = "input_anomaly" if reasons else "no_candidate_scene"
        # 时刻或日标签可作为另一项缺失时的依据，原值及降级情况仍要留存。
        if raw_instant not in (None, "") and row["sample_timestamp_utc"] is None:
            reasons.append("invalid_sample_timestamp_utc")
        if not date_ok and row["sample_timestamp_utc"] is not None:
            reasons.append("invalid_date_label_using_utc")
        row["input_anomaly_reasons"] = reasons
        row["has_unique_id"] = has_id and key not in duplicates
    return records


def anomalies_table(table, records, path, first_row, indexes):
    indexes = [i for i in indexes if records[i]["input_anomaly_reasons"]]
    if not indexes:
        return None
    output = table.take(pa.array(indexes, type=INT))
    annotations = (
        ("input_file", [path.name] * len(indexes), TEXT),
        ("input_row", [first_row + i for i in indexes], INT),
        ("input_anomaly_reasons", [records[i]["input_anomaly_reasons"] for i in indexes], pa.list_(TEXT)),
        ("input_match_skipped", [records[i]["search_start_utc"] is None for i in indexes], pa.bool_()),
    )
    for name, values, dtype in annotations:
        output = output.append_column(name, pa.array(values, type=dtype))
    return output


def input_plan(source):
    if not source.exists():
        raise FileNotFoundError(f"找不到输入 Parquet：{source}")
    if source.is_dir():
        paths = sorted(source.glob("*.parquet"))
        numbered = [(re.fullmatch(r"source-([1-9][0-9]*)\.parquet", path.name), path) for path in paths]
        files = [path for number, path in sorted(
            (int(match[1]), path) for match, path in numbered if match and path.is_file()
        )]
        errors = [{"file": path.name, "reason": "expected_numbered_parquet"}
                  for match, path in numbered if not match or not path.is_file()]
    else:
        files, errors = [source], []
    if not files and not errors:
        raise FileNotFoundError(f"没有找到 Parquet 分片：{source}")

    progress("预检", f"发现 {len(files)} 个输入文件，开始检查结构和哈希。")
    planned, schema = [], None
    for number, path in enumerate(files, 1):
        if number == 1 or number % 100 == 0 or number == len(files):
            progress("预检", f"检查文件 {number}/{len(files)}：{path.name}")
        try:
            digest = file_sha256(path)
            with closing(pq.ParquetFile(path)) as reader:
                current = reader.schema_arrow
                rows = reader.metadata.num_rows
        except (OSError, pa.ArrowException) as error:
            errors.append({"file": path.name, "reason": "parquet_open_failed", "detail": str(error)})
            progress("跳过", f"{path.name} 预检无法读取，原因已记录。")
            continue
        detail = {"file": path.name, "sha256": digest, "rows": rows}
        missing = set(REQUIRED_INPUT) - set(current.names)
        invalid = set(current.names) & ({name for name, _ in OBS_EXTRA} | ANOMALY_FIELDS)
        if missing or invalid or (schema is not None and not current.equals(schema)):
            errors.append({**detail, "reason": "incompatible_schema",
                           "missing": sorted(missing), "reserved": sorted(invalid)})
            progress("跳过", f"{path.name} 字段结构不符合输入要求，原因已记录。")
            continue
        if rows:
            schema = current if schema is None else schema
        planned.append((path, detail))
    progress("预检", f"文件检查完成，通过 {len(planned)} 个，发现异常 {len(errors)} 个。")
    return planned, errors


def scan_duplicate_ids(planned, errors):
    # 全部重复项隔离，避免按到达顺序假定其中一个是正确记录。
    accepted = []
    with closing(sqlite3.connect("")) as db:
        db.execute(f"PRAGMA cache_size = {-ID_SCAN_CACHE_MB * 1024}")
        db.execute("CREATE TABLE ids (id TEXT PRIMARY KEY, repeated INTEGER NOT NULL) WITHOUT ROWID")
        for number, (path, detail) in enumerate(planned, 1):
            if number == 1 or number % 100 == 0 or number == len(planned):
                progress("ID 检查", f"扫描文件 {number}/{len(planned)}：{path.name}")
            try:
                with db, closing(pq.ParquetFile(path)) as source:
                    for batch in source.iter_batches(columns=["record_id"], batch_size=65536):
                        ids = batch.column(0).to_pylist()
                        db.executemany(
                            "INSERT INTO ids VALUES (?, 0) ON CONFLICT(id) DO UPDATE SET repeated=1 WHERE repeated=0",
                            ((key,) for key in ids if isinstance(key, str) and key.strip()),
                        )
            except (OSError, pa.ArrowException) as error:
                errors.append({**detail, "reason": "record_id_read_failed", "detail": str(error)})
                progress("跳过", f"{path.name} 的 ID 无法读取，原因已记录。")
            else:
                accepted.append((path, detail))
        duplicates = {key for key, in db.execute("SELECT id FROM ids WHERE repeated=1")}
    return accepted, duplicates


def iter_input_file(path, detail, batch_size, errors, columns=None):
    first_row = 1
    try:
        with closing(pq.ParquetFile(path)) as source:
            for batch in source.iter_batches(batch_size=batch_size, columns=columns):
                yield first_row, pa.Table.from_batches([batch])
                first_row += batch.num_rows
    except (OSError, pa.ArrowException) as error:
        errors.append({**detail, "reason": "parquet_read_failed", "first_unread_row": first_row,
                       "unread_rows": detail["rows"] - first_row + 1, "detail": str(error)})
        progress("读取失败", f"{path.name} 从第 {first_row} 行起未能读取，原因已记录。")


def reuse_or_scan_ids(planned, errors, output):
    # 仅在输入哈希和顺序一致时复用，百万级续跑无需再扫描全部 ID。
    path = output / "input_id_scan.json"
    signature = stable_id(INPUT_VALIDATION_VERSION, [(str(file.resolve()), detail) for file, detail in planned])
    if path.exists():
        saved = json.loads(path.read_text(encoding="utf-8"))
        plan = saved["plan"]
        if plan["signature"] != signature or stable_id(plan) != saved["signature"]:
            raise ValueError("输入 ID 预检清单已变化，请使用新的输出目录。")
        errors.extend(plan["file_errors"])
        skipped = {entry["file"] for entry in plan["file_errors"]}
        progress("ID 检查", f"沿用已校验的扫描结果，重复 ID {len(plan['duplicates'])} 个。")
        return [(file, detail) for file, detail in planned if file.name not in skipped], set(plan["duplicates"])
    if next(output.glob("*/batch_*/run_manifest.json"), None) is not None:
        raise ValueError("已有批次缺少对应的输入 ID 预检清单。")
    start = len(errors)
    files, duplicates = scan_duplicate_ids(planned, errors)
    plan = {"signature": signature, "duplicates": sorted(duplicates), "file_errors": errors[start:]}
    save_json(path, {"plan": plan, "signature": stable_id(plan)})
    progress("ID 检查", f"扫描完成，可读取 {len(files)} 个文件，重复 ID {len(duplicates)} 个。")
    return files, duplicates


def next_month(first):
    return (first.replace(day=28) + timedelta(days=4)).replace(day=1)


def tile_months(row, width):
    start, end = row["search_start_utc"], row["search_end_utc_exclusive"]
    if start is None:
        return ()
    # 东、西极限点归入实际存在的末格。跨月或跨年的查询自动读取各月份索引。
    x = min(int((row["longitude"] + 180) // width), 360 // width - 1)
    y = min(int((row["latitude"] + 90) // width), 180 // width - 1)
    month = max(start, CATALOG_START).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    if end <= CATALOG_START:
        return ()
    keys = []
    while month < end:
        keys.append((x, y, month))
        month = next_month(month)
    return tuple(keys)


class SceneIndex:
    """以格网和月份保存完整 STAC 页面。一个条目只有全部翻页成功才提交。"""

    def __init__(self, db, width, max_pages, allow_fetch):
        self.db, self.width, self.max_pages = db, width, max_pages
        self.allow_fetch = allow_fetch
        self.catalog = None
        self.metrics = Counter()
        db.execute("CREATE TABLE IF NOT EXISTS index_info (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        db.execute("CREATE TABLE IF NOT EXISTS tiles (key TEXT PRIMARY KEY, items BLOB NOT NULL)")
        db.execute("INSERT OR IGNORE INTO index_info VALUES ('id', ?)", (uuid4().hex,))
        db.commit()
        self.identity = db.execute("SELECT value FROM index_info WHERE key='id'").fetchone()[0]
        self.get = lru_cache(maxsize=40)(self.load)

    def fetch(self, address):
        started = perf_counter()
        x, y, first = address
        label = f"格网 ({x}, {y})，{first:%Y-%m}"
        progress("提交", f"正在请求 MPC 影像目录，{label}。")
        if self.catalog is None:
            retries = Retry(total=3, status_forcelist=(429, 500, 502, 503, 504),
                            allowed_methods=("GET", "POST"), backoff_factor=1,
                            respect_retry_after_header=True)
            self.catalog = Client.open(STAC_URL, stac_io=StacApiIO(timeout=45, max_retries=retries))
        left, bottom = x * self.width - 180, y * self.width - 90
        bounds = [left, bottom, left + self.width, bottom + self.width]
        request = self.catalog.search(collections=[COLLECTION], bbox=bounds,
                                      datetime=(first, next_month(first)), limit=200)
        items = {}
        for number, page in enumerate(request.pages_as_dicts(), 1):
            self.metrics["stac_pages"] += 1
            if number > self.max_pages:
                raise RuntimeError(f"STAC 分页超过上限，未缓存分区 {bounds} {first:%Y-%m}。")
            for item in page["features"]:
                # 这里只保存未签名的资产链接，签名在读取栅格前临时获取。
                filenames = []
                for asset in item.get("assets", {}).values():
                    href = urlsplit(asset["href"])
                    asset["href"] = urlunsplit((href.scheme, href.netloc, href.path, "", ""))
                    filenames.append(unquote(href.path).rsplit("/", 1)[-1])
                # MPC 的 STAC item.id 可以跨重处理版本保持不变。
                versions = tuple(sorted(product_prefixes(filenames)))
                items[item["id"], versions] = item
            if number % 10 == 0:
                progress("返回", f"目录查询 {label}，已读取 {number} 页，累计 {len(items)} 个条目。")
        self.metrics["index_downloaded_partitions"] += 1
        progress("返回", f"目录查询 {label} 完成，{len(items)} 个条目，耗时 {perf_counter() - started:.1f} 秒。")
        return list(items.values())

    def load(self, address):
        x, y, first = address
        key = f"{PIPELINE_VERSION}/{COLLECTION}/{self.width}/{x}/{y}/{first:%Y-%m}"
        cached = self.db.execute("SELECT items FROM tiles WHERE key=?", (key,)).fetchone()
        if cached is None:
            if not self.allow_fetch:
                raise ValueError(f"索引缺少分区 {key}，请先运行 --mode index。")
            items = self.fetch(address)
            payload = zlib.compress(json_text(items).encode("utf-8"), 4)
            # 另一进程若已提交同一分区，所有读者使用先提交的快照。
            self.db.execute("INSERT OR IGNORE INTO tiles VALUES (?, ?)", (key, payload))
            self.db.commit()
            cached = self.db.execute("SELECT items FROM tiles WHERE key=?", (key,)).fetchone()
        else:
            self.metrics["index_disk_hits"] += 1
        parsed = []
        for raw in json.loads(zlib.decompress(cached[0])):
            if raw["properties"].get("platform") not in PLATFORMS:
                continue
            item = Item.from_dict(raw)
            if item.datetime is None or item.geometry is None:
                raise ValueError(f"STAC 条目缺少获取时刻或影像范围：{item.id}")
            versions = product_prefixes(unquote(urlsplit(asset.href).path).rsplit("/", 1)[-1]
                                        for asset in item.assets.values())
            version = next(iter(versions)) if len(versions) == 1 else ""
            asset_id = f"{STAC_URL}/collections/{COLLECTION}/items/{item.id}#{version}"
            parsed.append((item.datetime, item, prep(shape(item.geometry)), asset_id))
        parsed.sort(key=lambda value: (value[0], value[1].id))
        return [value[0] for value in parsed], parsed


def find_candidates(index, records, args):
    found, items, by_query = {}, {}, {}
    tiers = {"T1", "T2"} if args.include_tier2 else {"T1"}
    for row in records:
        start, end = row["search_start_utc"], row["search_end_utc_exclusive"]
        if start is None:
            found[row["record_id"]] = []
            continue
        lon, lat = row["longitude"], row["latitude"]
        key = (lon, lat, start, end)
        if key not in by_query:
            point = Point(lon, lat)
            candidates = set()
            for address in tile_months(row, index.width):
                instants, scenes = index.get(address)
                for _, item, footprint, asset_id in scenes[bisect_left(instants, start):bisect_left(instants, end)]:
                    props = item.properties
                    if (PLATFORMS[props["platform"]] in args.missions
                            and props.get("landsat:collection_category") in tiers and footprint.covers(point)):
                        candidates.add(asset_id)
                        items[asset_id] = item
            by_query[key] = sorted(candidates)
        found[row["record_id"]] = by_query[key]
    return found, items, len(by_query)


class BlockCache:
    """共享的限量 LRU。缓存未缩放原值和掩码，键与短期 SAS 签名无关。"""

    def __init__(self, megabytes):
        self.budget = int(megabytes * 1024 * 1024)
        self.blocks = OrderedDict()
        self.grids = OrderedDict()
        self.bytes = 0
        self.lock = Lock()
        self.sign_lock = Lock()

    def get(self, key):
        with self.lock:
            hit = self.blocks.get(key)
            if hit is not None:
                self.blocks.move_to_end(key)
                return hit[0]
        return None

    def put(self, key, data):
        size = data.nbytes + (data.mask.nbytes if np.ma.isMaskedArray(data) else 0)
        if size > self.budget or not self.budget:
            return
        with self.lock:
            if key in self.blocks:
                return
            while self.bytes + size > self.budget:
                _, (_, removed) = self.blocks.popitem(last=False)
                self.bytes -= removed
            self.blocks[key] = data, size
            self.bytes += size

    def get_grid(self, href):
        with self.lock:
            if href in self.grids:
                self.grids.move_to_end(href)
                return self.grids[href]
        return None

    def put_grid(self, href, grid):
        with self.lock:
            self.grids[href] = grid
            self.grids.move_to_end(href)
            if len(self.grids) > 4096:
                self.grids.popitem(last=False)


@dataclass(frozen=True)
class BandGrid:
    crs: object
    transform: object
    height: int
    width: int
    blocks: tuple[int, int]
    keep_qa_zero: bool

    def index(self, x, y):
        # Rasterio 的默认取整口径为 floor，保留相同的原生格定位方式。
        col, row = (~self.transform) * (x, y)
        return floor(row), floor(col)

    @property
    def shape(self):
        return self.height, self.width


@contextmanager
def open_band(href, cache, metrics):
    parsed = urlsplit(href)
    if parsed.scheme != "https" or parsed.hostname != BLOB_HOST:
        raise ValueError("COG 资产地址不属于 MPC Landsat 数据存储。")
    before = perf_counter()
    # 不让多个景同时刷新同一存储容器的 SAS。签名地址仅在本次打开过程使用。
    with cache.sign_lock:
        signed = planetary_computer.sign(href)
    metrics["sign_worker_seconds"] += perf_counter() - before
    before = perf_counter()
    with rasterio.open(signed) as source:
        metrics["cog_opens"] += 1
        metrics["open_worker_seconds"] += perf_counter() - before
        yield source


def band_grid(stack, href, band, cache, metrics):
    grid = cache.get_grid(href)
    if grid is not None:
        metrics["grid_cache_hits"] += 1
        return grid, None
    source = stack.enter_context(open_band(href, cache, metrics))
    # QA 的零值可能是有效位掩码。只由 nodata=0 产生的掩码按小试口径保留原值。
    zero_qa = band in QA and source.nodata == 0 and set(source.mask_flag_enums[0]) == {MaskFlags.nodata}
    grid = BandGrid(source.crs, source.transform, source.height, source.width, source.block_shapes[0], zero_qa)
    if grid.crs is None:
        raise ValueError(f"{band} 缺少投影定义。")
    cache.put_grid(href, grid)
    return grid, source


def read_native_band(stack, source, grid, href, band, cells, values, cache, metrics):
    block_height, block_width = grid.blocks
    blocks = defaultdict(list)
    for row, col in cells:
        if 0 <= row < grid.height and 0 <= col < grid.width:
            blocks[row // block_height, col // block_width].append((row, col))
    for address, needed in blocks.items():
        key = (href, address)
        data = cache.get(key)
        if data is None:
            if source is None:
                source = stack.enter_context(open_band(href, cache, metrics))
            window = source.block_window(1, *address)
            before = perf_counter()
            data = source.read(1, window=window, masked=not grid.keep_qa_zero)
            metrics["read_worker_seconds"] += perf_counter() - before
            metrics["cog_blocks_read"] += 1
            metrics["decoded_bytes"] += data.nbytes
            cache.put(key, data)
        else:
            metrics["block_cache_hits"] += 1
        row0, col0 = address[0] * block_height, address[1] * block_width
        for row, col in needed:
            value = data[row - row0, col - col0]
            if not np.ma.is_masked(value):
                values[row, col][band] = int(value)


def read_scene_once(bands, pairs, observations, size, cache, metrics):
    with rasterio.Env(**GDAL_CONFIG):
        values = defaultdict(dict)
        anchor_band = next(band for band in SR if band in bands)
        aligned = [anchor_band]
        with ExitStack() as reference_stack:
            href = bands[anchor_band]
            reference, source = band_grid(reference_stack, href, anchor_band, cache, metrics)
            slots, _, cells = scene_slots(reference, pairs, observations, size)
            read_native_band(reference_stack, source, reference, href, anchor_band, cells, values, cache, metrics)
        unaligned = []
        for band, href in bands.items():
            if band == anchor_band:
                continue
            with ExitStack() as band_stack:
                grid, source = band_grid(band_stack, href, band, cache, metrics)
                if (grid.crs, grid.transform) != (reference.crs, reference.transform):
                    # 继续写出这个配对，并保留异网格波段名单，不重采样像元。
                    unaligned.append(band)
                    metrics[f"unaligned_{band.lower()}"] += 1
                    continue
                read_native_band(band_stack, source, grid, href, band, cells, values, cache, metrics)
            aligned.append(band)
        output = {}
        for pair in pairs:
            pair.update(grid_crs=reference.crs.to_string(), grid_transform=list(reference.transform)[:6],
                        bands=aligned, unaligned_bands=sorted(unaligned))
            output[pair["pair_id"]] = [pixel_row({**slot, **values[slot["row"], slot["col"]]}, pair)
                                       for slot in slots[pair["pair_id"]]]
        return output


def read_scene(bands, pairs, observations, size, cache):
    metrics = Counter()
    for attempt in range(3):
        try:
            return read_scene_once(bands, pairs, observations, size, cache, metrics), metrics
        except RasterioIOError as error:
            # 不将潜在含 SAS 的底层异常原文写入日志。整景失败保留为待重跑，避免当成无像元。
            detail = str(error).lower()
            retryable = any(mark in detail for mark in ("429", "500", "502", "503", "504", "timeout", "timed out", "connection reset"))
            if not retryable or attempt == 2:
                raise RuntimeError(f"{pairs[0]['product_id']} 的 COG 读取失败，当前批次可续跑。") from None
            metrics["scene_retries"] += 1
            delay = 2 ** (attempt + 1)
            progress("重试", f"{pairs[0]['product_id']} 第 {attempt + 1} 次读取失败，{delay} 秒后重试。")
            sleep(delay)


def observations_with_status(table, records):
    for name, dtype in OBS_EXTRA:
        table = table.append_column(name, pa.array([row[name] for row in records], type=dtype))
    return table


def publish_batch(path, tables, manifest):
    progress("写入", f"{path.name} 正在写入并校验 {len(tables)} 张 Parquet 表。")
    with tempfile.TemporaryDirectory(prefix="pending-", dir=path.parent) as pending:
        stage = Path(pending)
        started = perf_counter()
        for name, table in tables.items():
            part = stage / f"{name}.parquet"
            pq.write_table(table, part, compression="zstd")
            # Windows 上文件仍打开时无法原子发布目录，回读后先关闭文件句柄。
            with closing(pq.ParquetFile(part)) as check:
                if check.metadata.num_rows != table.num_rows or not check.schema_arrow.equals(table.schema):
                    raise RuntimeError(f"{name} 的 Parquet 回读行数或字段不一致。")
        manifest["write_seconds"] = round(perf_counter() - started, 3)
        manifest["rows"] = {name: table.num_rows for name, table in tables.items()}
        manifest["sha256"] = {name: file_sha256(stage / f"{name}.parquet") for name in tables}
        save_json(stage / "run_manifest.json", manifest)
        stage.rename(path)
    progress("写入", f"{path.name} 的 Parquet 已保存。")


def extract_scenes(by_scene, assets, by_record, pool, cache, args, label):
    metrics, pixels = Counter(), {}
    total = len(by_scene)
    if not total:
        return pixels, metrics

    scenes = iter(by_scene)

    def submit(key):
        return pool.submit(read_scene, assets[key], by_scene[key], by_record, args.size, cache)

    # 空出的线程立即补下一景，待完成的任务始终不超过配置的线程数。
    pending = {submit(key): key for key in islice(scenes, args.workers)}
    submitted, finished = len(pending), 0
    progress("提交", f"{label} 已提交 {submitted}/{total} 个影像产品。")
    last_progress = perf_counter()
    while pending:
        done, _ = wait(pending, timeout=15, return_when=FIRST_COMPLETED)
        if not done:
            progress("等待", f"{label} 已完成 {finished}/{total} 个影像产品，仍在等待 {len(pending)} 个请求。")
            continue
        for job in done:
            key = pending.pop(job)
            product = by_scene[key][0]["product_id"]
            try:
                data, details = job.result()
            except Exception as error:
                progress("失败", f"{label} 影像 {product} 提取失败（{type(error).__name__}）。")
                raise
            pixels.update(data)
            metrics.update(details)
            finished += 1
            next_scene = next(scenes, None)
            if next_scene is not None:
                pending[submit(next_scene)] = next_scene
                submitted += 1
        now = perf_counter()
        if finished == len(done) or finished == total or now - last_progress >= 2:
            progress("提取", f"{label} 已提交 {submitted}/{total}，已完成 {finished}/{total} 个影像产品。")
            last_progress = now
    return pixels, metrics


def run_batch(table, records, index, pool, cache, args, target, run_id, source, anomalies):
    started = perf_counter()
    progress("批次", f"{target.name} 开始，{source['file']} 第 {source['first_row']} 行起，"
             f"{source['input_rows']} 条输入。")
    before_metrics = index.metrics.copy()
    found, items, lookup_count = find_candidates(index, records, args)
    metadata, assets = {}, {}
    for key, item in items.items():
        metadata[key], assets[key] = scene_metadata(item)
    # 小试的 make_pairs 也会保留无候选观测。缺失坐标/时间的状态另行保留。
    valid = [row for row in records if row["search_start_utc"] is not None]
    pairs = make_pairs(valid, found, metadata)
    discovery_seconds = perf_counter() - started
    by_scene = defaultdict(list)
    for pair in pairs:
        by_scene[pair["asset_id"]].append(pair)
    progress("候选", f"{target.name} 得到 {len(by_scene)} 个影像产品、{len(pairs)} 个实测–影像配对。")
    by_record = {row["record_id"]: row for row in records}
    before = perf_counter()
    pixels, metrics = extract_scenes(by_scene, assets, by_record, pool, cache, args, target.name)
    extraction_seconds = perf_counter() - before
    pair_ids = {pair["pair_id"] for pair in pairs}
    if len(pair_ids) != len(pairs) or set(pixels) != pair_ids or any(
        len(rows) != args.size ** 2 or len({pixel["pixel_id"] for pixel in rows}) != args.size ** 2
        for rows in pixels.values()
    ):
        raise RuntimeError("候选配对和原生格位数量不一致。")
    selected = []
    if args.water_rule:
        for pair in pairs:
            selected.extend(screen(pair, pixels[pair["pair_id"]], args.min_mndwi, args.water_rule,
                                   args.size, args.max_distance_m))
    tables = {
        "observations": observations_with_status(table, records),
        "candidate_scenes": pa.Table.from_pylist(pairs, schema=PAIR_SCHEMA),
        "native_pixels": pa.Table.from_pylist([pixel for pair in pairs for pixel in pixels[pair["pair_id"]]], schema=PIXEL_SCHEMA),
        "selection": pa.Table.from_pylist(selected, schema=RULE_SCHEMA),
    }
    if anomalies is not None:
        tables["input_anomalies"] = anomalies
    manifest = {
        "run_id": run_id, "batch": target.name, "backend": "Microsoft Planetary Computer",
        "source": source,
        "neighborhood_size": args.size, "lookup_groups": lookup_count, "unique_scenes": len(by_scene),
        "discovery_status": dict(Counter(row["discovery_status"] for row in records)),
        "stac_metrics": dict(index.metrics - before_metrics),
        "raster_metrics": {key: round(value, 3) for key, value in metrics.items()},
        "discovery_seconds": round(discovery_seconds, 3), "extraction_seconds": round(extraction_seconds, 3),
        "elapsed_seconds_before_parquet": round(perf_counter() - started, 3),
    }
    publish_batch(target, tables, manifest)
    progress("完成", f"{target.name} 已保存，{len(records)} 条观测，{len(pairs)} 个配对，"
             f"{tables['native_pixels'].num_rows} 条像元记录，"
             f"{manifest['rows'].get('input_anomalies', 0)} 条异常，耗时 {perf_counter() - started:.1f} 秒。")
    return manifest


def verify_batch(path, run_id):
    manifest = json.loads((path / "run_manifest.json").read_text(encoding="utf-8"))
    files = set(manifest.get("sha256", {}))
    if (manifest.get("run_id"), manifest.get("batch")) != (run_id, path.name) or files not in (
        set(TABLE_NAMES), {*TABLE_NAMES, "input_anomalies"},
    ):
        raise ValueError(f"批次清单不匹配：{path}")
    for name in files:
        if file_sha256(path / f"{name}.parquet") != manifest["sha256"][name]:
            raise ValueError(f"批次校验和不匹配：{path / name}")
    return manifest


def configure_run(args, source_plan, index):
    # 工作者数量和缓存大小只影响执行速度，可以在同一输出内修改。科学参数和输入变化必须另开目录。
    settings = {
        "version": PIPELINE_VERSION, "index": str(args.index), "index_id": index.identity,
        "retention_schema": RETENTION_SCHEMA_VERSION,
        "tile_degrees": INDEX_TILE_DEGREES,
        "source_files": source_plan, "input_validation": INPUT_VALIDATION_VERSION,
        "batch_size": args.batch_size, "search_days": args.search_days, "size": args.size,
        "missions": list(args.missions), "include_tier2": args.include_tier2, "water_rule": args.water_rule,
        "min_mndwi": args.min_mndwi, "max_distance_m": args.max_distance_m,
    }
    run_id = stable_id(settings)
    marker = args.output / "run.json"
    if marker.exists():
        if json.loads(marker.read_text(encoding="utf-8")) != {"run_id": run_id, "settings": settings}:
            raise ValueError("输入、索引或科学设置有变化，请使用新的输出目录。")
    else:
        save_json(marker, {"run_id": run_id, "settings": settings})
    return run_id


def merge_batches(root, run_id, batches_done):
    output = root / "combined"
    if output.exists():
        summary = json.loads((output / "summary.json").read_text(encoding="utf-8"))
        if summary["run_id"] != run_id or summary["batches"] != len(batches_done):
            raise ValueError("已有合并表与本次运行范围不匹配。")
        for name in summary["sha256"]:
            if file_sha256(output / f"{name}.parquet") != summary["sha256"][name]:
                raise ValueError(f"已有合并表校验失败：{name}")
        return
    with tempfile.TemporaryDirectory(prefix="merge-", dir=root) as pending:
        stage = Path(pending)
        summary = {"run_id": run_id, "batches": len(batches_done), "rows": {}, "sha256": {}}
        names = list(TABLE_NAMES)
        if any("input_anomalies" in manifest["rows"] for _, manifest in batches_done):
            names.append("input_anomalies")
        for name in names:
            path = stage / f"{name}.parquet"
            parts = [folder / f"{name}.parquet" for folder, manifest in batches_done if name in manifest["rows"]]
            progress("合并", f"正在合并 {name}，共 {len(parts)} 个批次文件。")
            schema = pq.read_schema(parts[0])
            with pq.ParquetWriter(path, schema, compression="zstd") as writer:
                for number, part in enumerate(parts, 1):
                    with closing(pq.ParquetFile(part)) as source:
                        for batch in source.iter_batches(batch_size=65536):
                            writer.write_batch(batch)
                    if number % 1000 == 0 and number < len(parts):
                        progress("合并", f"{name} 已读取 {number}/{len(parts)} 个批次文件。")
            expected = sum(manifest["rows"].get(name, 0) for _, manifest in batches_done)
            if pq.read_metadata(path).num_rows != expected:
                raise RuntimeError(f"{name} 合并回读行数不符。")
            summary["rows"][name] = expected
            summary["sha256"][name] = file_sha256(path)
            progress("合并", f"{name} 已校验，{expected} 条记录。")
        save_json(stage / "summary.json", summary)
        stage.rename(output)


def run(args):
    if args.input.is_dir() and args.output.is_relative_to(args.input):
        raise ValueError("输出目录应与输入分片目录分开，避免下次把结果读作输入。")
    started = perf_counter()
    progress("启动", f"1 个 Python 进程，最多 {args.workers} 个影像提取线程，模式 {args.mode}。"
             f"输入 {args.input}，输出 {args.output}。")
    progress("设置", f"每批 {args.batch_size} 条，原生图块缓存 {args.cache_mb} MiB，"
             f"额外合并表 {'开启' if args.combine else '关闭'}。")
    planned, errors = input_plan(args.input)
    args.output.mkdir(parents=True, exist_ok=True)
    identity = [{"path": str(path), **detail} for path, detail in planned]
    source_numbers = {path: i for i, (path, _) in enumerate(planned, 1)}
    args.index.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(args.index, timeout=30)) as db:
        index = SceneIndex(db, INDEX_TILE_DEGREES, MAX_INDEX_PAGES, allow_fetch=args.mode != "match")
        with closing(sqlite3.connect(args.output / "writer.sqlite", timeout=0)) as writer_lock:
            writer_lock.execute("BEGIN IMMEDIATE")
            run_id = configure_run(args, identity, index) if args.mode != "index" else stable_id(
                INPUT_VALIDATION_VERSION, identity, args.search_days, args.batch_size,
            )
            accepted, duplicates = reuse_or_scan_ids(planned, errors, args.output)
            try:
                process_inputs(args, index, accepted, source_numbers, duplicates, errors, run_id, started)
            finally:
                report = "index_input_file_anomalies.json" if args.mode == "index" else "input_file_anomalies.json"
                save_json(args.output / report, errors)


def process_inputs(args, index, accepted, source_numbers, duplicates, errors, run_id, started):
    folders = args.output / ("index_input_anomalies" if args.mode == "index" else "batches")
    if args.mode == "index":
        folders /= run_id
    folders.mkdir(parents=True, exist_ok=True)
    completed, visited = [], set()
    totals, new_counts = Counter(), Counter()
    total_batches = new_batches = 0
    cache = BlockCache(args.cache_mb)
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        for path, detail in accepted:
            progress("读取", f"文件 {source_numbers[path]}/{len(source_numbers)}："
                     f"{path.name}，{detail['rows']} 条输入。")
            for first, original in iter_input_file(path, detail, args.batch_size, errors):
                table = original
                if "sample_timestamp_utc" not in table.column_names:
                    table = table.append_column("sample_timestamp_utc", pa.nulls(table.num_rows, STAMP))
                number = (first - 1) // args.batch_size + 1
                name = f"batch_{source_numbers[path]:06d}_{number:06d}" if args.input.is_dir() else f"batch_{number:06d}"
                target = folders / name
                locator = {**detail, "first_row": first, "input_rows": table.num_rows}
                if target.exists() and args.mode != "index":
                    manifest = verify_batch(target, run_id)
                    if manifest.get("source") != locator:
                        raise ValueError(f"批次输入位置不一致：{target}")
                    progress("续跑", f"{target.name} 校验通过，沿用已有结果。")
                else:
                    records = prepare_observations(table, args.search_days, duplicates)
                    anomalies = anomalies_table(original, records, path, first, range(len(records)))
                    if args.mode == "index":
                        if anomalies is not None and not target.exists():
                            publish_batch(target, {"input_anomalies": anomalies},
                                          {"run_id": run_id, "batch": target.name, "source": locator})
                        for row in records:
                            for address in tile_months(row, index.width):
                                if address not in visited:
                                    index.get(address)
                                    visited.add(address)
                        continue
                    keep = [i for i, row in enumerate(records) if row["has_unique_id"]]
                    kept_table = table.take(pa.array(keep, type=INT))
                    manifest = run_batch(kept_table, [records[i] for i in keep], index, pool, cache, args, target,
                                         run_id, locator, anomalies)
                    new_batches += 1
                    new_counts.update(manifest["rows"])
                total_batches += 1
                totals.update(manifest["rows"])
                if args.combine:
                    completed.append((target, manifest))
    if args.mode == "index":
        print(f"索引完成：{len(visited)} 个格网月份，{dict(index.metrics)}", flush=True)
        return
    deferred = {"parquet_read_failed", "record_id_read_failed"}
    if args.combine and completed and not any(e["reason"] in deferred for e in errors):
        merge_batches(args.output, run_id, completed)
    save_json(args.output / "run_summary.json", {
        "run_id": run_id, "total_batches": total_batches, "rows": dict(totals),
        "new_batches_this_invocation": new_batches, "new_rows": dict(new_counts),
        "input_file_anomalies": len(errors), "wall_seconds": round(perf_counter() - started, 3),
    })
    print(f"处理完成：{total_batches} 批，{dict(totals)}，异常文件 {len(errors)} 个", flush=True)


def main():
    root = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", choices=("all", "index", "match"), default="all",
                        help="all 建索引并提取；index 只建索引；match 用已有索引提取")
    parser.add_argument("--input", type=Path, default=root / INPUT_PARQUET)
    parser.add_argument("--output", type=Path, default=root / OUTPUT_DIR)
    parser.add_argument("--index", type=Path, default=root / INDEX_FILE)
    parser.add_argument("--search-days", type=int, default=SEARCH_DAYS)
    parser.add_argument("--size", type=int, choices=(3, 5), default=NEIGHBORHOOD)
    parser.add_argument("--missions", nargs="+", choices=MISSIONS, default=MISSIONS_TO_USE)
    parser.add_argument("--include-tier2", action=argparse.BooleanOptionalAction, default=INCLUDE_TIER2)
    parser.add_argument("--water-rule", choices=("qa_water", "mndwi", "and", "or"), default=WATER_RULE)
    parser.add_argument("--min-mndwi", type=float, default=MIN_MNDWI)
    parser.add_argument("--max-distance-m", type=float, default=MAX_DISTANCE_M)
    parser.add_argument("--workers", type=int, default=SCENE_WORKERS)
    parser.add_argument("--batch-size", type=int, default=BATCH_SIZE)
    parser.add_argument("--cache-mb", type=int, default=CACHE_MB)
    parser.add_argument("--combine", action=argparse.BooleanOptionalAction, default=COMBINE_TABLES)
    args = parser.parse_args()
    args.input, args.output, args.index = (path.resolve() for path in (args.input, args.output, args.index))
    if (args.search_days < 0 or args.batch_size < 1 or args.workers < 1 or args.cache_mb < 0
            or args.size not in (3, 5) or INDEX_TILE_DEGREES <= 0 or 180 % INDEX_TILE_DEGREES
            or MAX_INDEX_PAGES < 1 or not set(args.missions) <= set(MISSIONS)):
        parser.error("时间窗、邻域、批大小、并发、传感器或索引分区设置不合法。")
    uses_mndwi = args.water_rule in {"mndwi", "and", "or"}
    if (uses_mndwi != (args.min_mndwi is not None)
            or uses_mndwi and not math.isfinite(args.min_mndwi)):
        parser.error("使用 MNDWI 的规则必须指定有限阈值，其他规则请留空。")
    if args.max_distance_m is not None and (
            not args.water_rule or not math.isfinite(args.max_distance_m) or args.max_distance_m < 0):
        parser.error("最大距离须为有限非负数，并与选格规则同时使用。")
    try:
        load_backend()
    except ModuleNotFoundError as error:
        parser.exit(2, f"缺少依赖 {error.name}，请按文件开头的安装命令准备环境。\n")
    started = perf_counter()
    run(args)
    print(f"本次运行墙钟时间：{perf_counter() - started:.2f} 秒", flush=True)


if __name__ == "__main__":
    main()
''')

# ===== landsat_mpc_scene_reuse =====
_load_embedded_module('landsat_mpc_scene_reuse', r'''"""MPC Landsat 水质匹配的跨批复用版。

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
''')

# ===== landsat_mpc_optimized_io =====
_load_embedded_module('landsat_mpc_optimized_io', r'''"""Local STAC matching, resumable band cache, and instrumented native COG reads."""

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
''')

# ===== landsat_mpc_optimized =====
_load_embedded_module('landsat_mpc_optimized', r'''"""Isolated MPC matcher. The production launchers and the two original scripts need no changes."""

import argparse
from collections import Counter, defaultdict, deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import closing
from dataclasses import replace
from hashlib import sha256
from itertools import islice
import json
import math
from pathlib import Path
import shutil
import sqlite3
from tempfile import TemporaryDirectory
from time import perf_counter, process_time

import pyarrow as pa

import landsat_mpc_pipeline as mpc
import landsat_mpc_scene_reuse as original
from landsat_mpc_optimized_io import BandCache, Catalog, RasterAccess, catalog_geometry, geometry, timed


TEMPERATURE = {*mpc.ST, "ST_QA"}
ISSUES = "band_issues.jsonl"
CONTRACT = "mpc_output_contract.json"
RAW_COLUMNS = {band: ("dn_" if band in mpc.SR + mpc.ST else "") + band.lower() for band in mpc.SAMPLE_BANDS}


def raw_pixel(slot, pair, values, derive):
    if derive and slot["row"] is not None:
        return mpc.pixel_row({**slot, **values}, pair)
    offsets = (slot["row_offset"], slot["col_offset"])
    return {
        **slot, **{column: values.get(band) for band, column in RAW_COLUMNS.items()},
        "pixel_id": mpc.stable_id(pair["pair_id"], *offsets),
        "product_pixel_id": mpc.stable_id(pair["product_pair_id"], *offsets),
        "mndwi_status": "deferred" if slot["row"] is not None else "grid_unresolved",
        "pixel_status": "deferred" if slot["row"] is not None else "grid_unresolved",
    }


def unresolved_slots(pair, size):
    radius = size // 2
    for number, (row, col) in enumerate(((r, c) for r in range(-radius, radius + 1)
                                         for c in range(-radius, radius + 1)), 1):
        yield {"pair_id": pair["pair_id"], "pixel_number": number, "row_offset": row, "col_offset": col,
               "row": None, "col": None}


def reason(band, name, retryable=False):
    return {"band": band, "reason": name, "retryable": retryable, "operation": None,
            "type": None, "attempts": 0}


def mark_affected(issues, output, values=None):
    for band, issue in issues.items():
        issue["affected"] = {pair_id: [pixel["pixel_id"] for pixel in rows
                                      if values is None or issue["reason"] == "temperature_deferred"
                                      or band not in values[pixel["row"], pixel["col"]]]
                             for pair_id, rows in output.items()}
    return issues


def scene(key, job, records, args, reader, cache, targets=None):
    metrics = Counter()
    bands = job.bands
    wanted = set(bands) if targets is None else set(bands) & targets
    if args.bands == "primary":
        wanted -= TEMPERATURE
    issues = {band: reason(band, "temperature_deferred") for band in set(bands) - wanted
              if args.bands == "primary" and band in TEMPERATURE}
    anchor = next(band for band in mpc.SR if band in bands)
    legacy, stored = cache.all_grids(key, metrics)
    cached_reference = stored.pop("__reference__", stored.get(anchor))
    grids = {**legacy, **stored}
    delta = defaultdict(dict)
    config = {**mpc.GDAL_CONFIG, "GDAL_HTTP_MAX_RETRY": "0"}
    if args.no_head:
        config["CPL_VSIL_CURL_USE_HEAD"] = "NO"
    with mpc.rasterio.Env(**config):
        reference = grids.get(anchor) or reader.get_grid(bands[anchor])
        canonical_error = None
        if reference is None:
            reference, canonical_error = reader.band(bands[anchor], anchor, None, None, (), delta, metrics)
        if reference is None:
            declared = catalog_geometry(job.pairs[0])
            # A second, readable COG must independently confirm CRS, transform and shape.
            if declared:
                for band in (name for name in bands if name != anchor and name in mpc.SR + mpc.QA):
                    verified, error = reader.band(bands[band], band, grids.get(band), None, (), delta, metrics)
                    if error:
                        issues[band] = error
                    if verified and geometry(verified) == declared:
                        reference = grids[band] = verified
                        metrics["verified_grid_fallback"] += 1
                        break
            if canonical_error:
                issues[anchor] = canonical_error
        else:
            grids[anchor] = reference

        if reference is None:
            issues.setdefault(anchor, reason(anchor, "native_reference_unavailable", True))
            for band in wanted - set(issues):
                issues[band] = reason(band, "native_grid_unresolved", True)
            for pair in job.pairs:
                pair.update(bands=[], unaligned_bands=[])
            output = {p["pair_id"]: [raw_pixel(slot, p, {}, False) for slot in unresolved_slots(p, args.size)]
                      for p in job.pairs}
            return output, mark_affected(issues, output), metrics

        if stored and (cached_reference is None or geometry(reference) != geometry(cached_reference)):
            raise RuntimeError(f"Cached native reference differs for {job.pairs[0]['product_id']}. "
                               "Keep the published results and verify this product grid in a fresh pixel cache.")
        with timed(metrics, "native_geometry_seconds"):
            slots, _, centers = mpc.scene_slots(reference, job.pairs, records, args.size)
        values = cache.values(key, centers, reference, legacy, metrics)
        unaligned = set()
        for band, href in bands.items():
            if band not in wanted:
                continue
            grid = grids.get(band)
            remaining = [cell for cell in centers if band not in values[cell]]
            metrics["band_cells_cache_hits"] += len(centers) - len(remaining)
            if not remaining:
                continue
            if band in issues:
                continue
            grid, error = reader.band(href, band, grid, reference, remaining, delta, metrics)
            if error:
                issues[band] = error
            elif grid is None:
                issues[band] = reason(band, "band_grid_missing")
            elif geometry(grid)[:2] != geometry(reference)[:2]:
                unaligned.add(band)
                issues[band] = reason(band, "unaligned_native_grid")
            else:
                grids[band] = grid
        for cell, succeeded in delta.items():
            values[cell].update(succeeded)
        # Only successfully observed or masked cells have a key. A failed read is absent.
        cache.store(key, reference, {**grids, "__reference__": replace(reference, blocks=(256, 256), keep_qa_zero=False)},
                    delta, metrics)
        metrics["band_cells_newly_known"] += sum(map(len, delta.values()))

    usable = [band for band in bands if band in wanted and
              (band not in issues or any(band in raw for raw in values.values()))]
    with timed(metrics, "local_pixel_rows_seconds"):
        if wanted != set(bands):
            values = {cell: {band: value for band, value in raw.items() if band in wanted}
                      for cell, raw in values.items()}
        output = {}
        for pair in job.pairs:
            pair.update(grid_crs=reference.crs.to_string(), grid_transform=list(reference.transform)[:6],
                        bands=usable, unaligned_bands=sorted(unaligned))
            output[pair["pair_id"]] = [
                raw_pixel(slot, pair, values[slot["row"], slot["col"]], args.derive == "inline")
                for slot in slots[pair["pair_id"]]
            ]
    return output, mark_affected(issues, output, values), metrics


def plan(table, args, index, duplicates, target, locator, run_id, scope):
    started = perf_counter()
    if "sample_timestamp_utc" not in table.column_names:
        table = table.append_column("sample_timestamp_utc", pa.nulls(table.num_rows, mpc.STAMP))
    rows = mpc.prepare_observations(table, args.search_days, duplicates)
    anomalies = mpc.anomalies_table(table, rows, Path(locator["file"]), locator["first_row"], range(len(rows)))
    keep = [i for i, row in enumerate(rows) if row["has_unique_id"]]
    if scope is not None:
        keep = [i for i in keep if rows[i]["record_id"] in scope["records"]]
    table = table.take(pa.array(keep, type=mpc.INT))
    rows = [rows[i] for i in keep]
    lookups_before = index.metrics.copy()
    found, items, count = index.candidates(rows, args)
    discovery = {}
    if scope is not None:
        for record_id, asset_ids in found.items():
            found[record_id] = [asset for asset in asset_ids
                                if asset.rsplit("#", 1)[-1] in scope["records"][record_id]]
    for alias in {asset for ids in found.values() for asset in ids}:
        discovery[alias] = mpc.scene_metadata(items[alias])
    pairs = mpc.make_pairs([row for row in rows if row["search_start_utc"] is not None], found,
                           {key: val[0] for key, val in discovery.items()})
    if scope is not None:
        expected = set(scope["pairs"])
        if not expected.issubset(pair["pair_id"] for pair in pairs):
            raise RuntimeError(f"Could not resolve requested original product and pair IDs in {target.name}")
        pairs = [pair for pair in pairs if pair["pair_id"] in expected]
        for pair in pairs:
            version = original.scene_key(pair, discovery[pair["asset_id"]][1])
            if version != scope["scene_keys"][pair["pair_id"]]:
                raise ValueError(f"Original scene version or metadata changed for {pair['pair_id']}")
    manifest = {"batch": target.name, "run_id": run_id, "backend": "Microsoft Planetary Computer",
                "extractor": "mpc_optimized", "source": locator, "neighborhood_size": args.size,
                "lookup_groups": count, "discovery_seconds": perf_counter() - started,
                "stac_metrics": {k: v - lookups_before[k] for k, v in index.metrics.items()}}
    batch = original.Batch(target, table, rows, pairs, {key: val[1] for key, val in discovery.items()},
                           anomalies, manifest, started)
    mpc.progress("候选", f"{target.name} 候选配对 {len(pairs)} 个。")
    return batch


def publish(batch, issues, args):
    started = perf_counter()
    pairs, output = batch.pairs, batch.pixels
    if len({p["pair_id"] for p in pairs}) != len(pairs) or set(output) != {p["pair_id"] for p in pairs}:
        raise RuntimeError(f"Pair alignment failed in {batch.target.name}")
    ids = set()
    for pair_id, pixels in output.items():
        if [p["pixel_number"] for p in pixels] != list(range(1, args.size ** 2 + 1)):
            raise RuntimeError(f"Native neighbourhood incomplete for {pair_id}")
        for pixel in pixels:
            if pixel["pair_id"] != pair_id or pixel["pixel_id"] in ids:
                raise RuntimeError(f"Pixel identity mismatch for {pair_id}")
            ids.add(pixel["pixel_id"])
    selection = [mark for pair in pairs for mark in mpc.screen(
        pair, output[pair["pair_id"]], args.min_mndwi, args.water_rule, args.size, args.max_distance_m
    ) if pair["grid_crs"]] if args.water_rule else []
    tables = {"observations": mpc.observations_with_status(batch.table, batch.records),
              "candidate_scenes": pa.Table.from_pylist(pairs, schema=mpc.PAIR_SCHEMA),
              "native_pixels": pa.Table.from_pylist([pixel for p in pairs for pixel in output[p["pair_id"]]],
                                                   schema=mpc.PIXEL_SCHEMA),
              "selection": pa.Table.from_pylist(selection, schema=mpc.RULE_SCHEMA)}
    if batch.anomalies is not None:
        tables["input_anomalies"] = batch.anomalies
    batch.metrics["local_table_seconds"] += perf_counter() - started
    payload = "".join(mpc.json_text(item) + "\n" for item in
                      sorted(issues, key=lambda x: (x["product_id"], x["error"]["band"] or ""))).encode("utf-8")
    batch.manifest.update(raster_metrics=dict(batch.metrics), band_issue_rows=len(issues),
                          band_issues_sha256=sha256(payload).hexdigest())
    with TemporaryDirectory(prefix="publish-", dir=batch.target.parent) as temporary:
        ready = Path(temporary) / batch.target.name
        mpc.publish_batch(ready, tables, batch.manifest)
        (ready / ISSUES).write_bytes(payload)
        ready.rename(batch.target)
    return batch.manifest


def extract(batches, scopes, args, cache, reader, pool):
    jobs, by_batch = {}, defaultdict(list)
    records = {row["record_id"]: row for batch in batches for row in batch.records}
    for batch in batches:
        grouped = defaultdict(list)
        for pair in batch.pairs:
            grouped[pair["asset_id"]].append(pair)
        for asset, pairs in grouped.items():
            bands = batch.assets[asset]
            key = original.scene_key(pairs[0], bands)
            jobs.setdefault(key, original.SceneJob(bands))
            jobs[key].pairs.extend(pairs)
            jobs[key].batches.append((batch, pairs))
            batch.pending += 1
    order = deque(batches)
    waiting = iter(tuple(jobs))

    def schedule(key):
        job = jobs[key]
        bands = None
        if scopes is not None:
            bands = set().union(*(scopes[batch.target.name]["pairs"][pair["pair_id"]]
                                  for batch, pairs in job.batches for pair in pairs))
        return pool.submit(scene, key, job, records, args, reader, cache, bands)

    submitted_at = {}
    pending = {}
    for key in islice(waiting, args.workers):
        pending[schedule(key)] = key
        submitted_at[key] = perf_counter()
    finished, starts = 0, len(jobs)
    last = last_completion = last_diagnostic = perf_counter()
    while pending:
        done, _ = wait(pending, timeout=15, return_when=FIRST_COMPLETED)
        for future in done:
            key = pending.pop(future)
            submitted_at.pop(key)
            last_completion = perf_counter()
            job = jobs.pop(key)
            pixels, issues, metrics = future.result()
            for ordinal, (batch, pairs) in enumerate(job.batches):
                pair_ids = {p["pair_id"] for p in pairs}
                batch.pixels.update({pair_id: pixels[pair_id] for pair_id in pair_ids})
                for error in issues.values():
                    band = error["band"]
                    affected = [{"record_id": p["record_id"], "pair_id": p["pair_id"],
                                 "pixel_ids": error["affected"][p["pair_id"]]}
                                for p in pairs if error["affected"][p["pair_id"]] and
                                (scopes is None or band in scopes[batch.target.name]["pairs"][p["pair_id"]])]
                    if affected:
                        by_batch[batch.target.name].append({"scene_key": key, "product_id": pairs[0]["product_id"],
                                                           "asset_id": pairs[0]["asset_id"],
                                                           "error": {k: v for k, v in error.items() if k != "affected"},
                                                           "pairs": affected})
                if ordinal == 0:
                    batch.metrics.update(metrics)
                    batch.metrics["scenes_processed"] += 1
                    batch.metrics["scenes_with_read_error"] += any(
                        issue["operation"] is not None for issue in issues.values())
                else:
                    batch.metrics["scene_reuses_in_group"] += 1
                batch.pending -= 1
            finished += 1
            if next_key := next(waiting, None):
                pending[schedule(next_key)] = next_key
                submitted_at[next_key] = perf_counter()
        now = perf_counter()
        stall = getattr(args, "stall_seconds", 0)
        if stall and pending and now - last_completion >= stall and now - last_diagnostic >= stall:
            active = sorted(submitted_at, key=submitted_at.get)
            details = [{"product_id": jobs[key].pairs[0]["product_id"],
                        "seconds_pending":round(now-submitted_at[key],1),
                        "pairs":len(jobs[key].pairs)} for key in active]
            mpc.progress("stall", mpc.json_text({"seconds_without_completion":round(now-last_completion,1),
                "finished":finished,"total":starts,"pending":details}))
            last_diagnostic = now
        if now - last >= 15 or not pending:
            mpc.progress("提取", f"本组已完成 {finished}/{starts} 景，等待 {len(pending)} 景。")
            last = now
        while order and not order[0].pending:
            batch = order.popleft()
            yield publish(batch, by_batch.pop(batch.target.name, []), args)
    while order:
        batch = order.popleft()
        yield publish(batch, by_batch.pop(batch.target.name, []), args)


def read_scopes(source, only_bands):
    selected = {}
    source_run_id = json.loads((source / "run.json").read_text(encoding="utf-8"))["run_id"]
    old = source / original.FAILED_SCENES_FILE
    entries = [(None, old)] if old.is_file() else []
    entries.extend((p.parent.name, p) for p in sorted((source / "batches").glob(f"batch_*/{ISSUES}")))
    for batch_name, file in entries:
        data = file.read_bytes()
        if batch_name:
            manifest = json.loads((file.parent / "run_manifest.json").read_text(encoding="utf-8"))
            if (manifest["run_id"] != source_run_id or manifest["batch"] != batch_name
                    or sha256(data).hexdigest() != manifest.get("band_issues_sha256")):
                raise ValueError(f"Repair source integrity check failed: {file}")
        for line in data.splitlines(keepends=True):
            if not line.endswith(b"\n") and not batch_name:
                continue
            issue = json.loads(line)
            if not batch_name and issue["run_id"] != source_run_id:
                raise ValueError("Legacy failure ledger has an unexpected run ID")
            # A legacy skipped scene has no output rows to patch. Reconstruct all its bands.
            targets = set(mpc.SAMPLE_BANDS) if not batch_name else {issue["error"]["band"]}
            if only_bands:
                targets &= only_bands
            if not targets:
                continue
            name = batch_name or issue["batch"]
            scope = selected.setdefault(name, {"records": defaultdict(set), "pairs": defaultdict(set), "scene_keys": {}})
            for pair in issue["pairs"]:
                scope["records"][pair["record_id"]].add(issue["product_id"])
                scope["pairs"][pair["pair_id"]].update(targets)
                if scope["scene_keys"].setdefault(pair["pair_id"], issue["scene_key"]) != issue["scene_key"]:
                    raise ValueError("Conflicting scene keys found for one repair pair")
    return selected


def verify_optimized_batch(target, run_id):
    manifest = mpc.verify_batch(target, run_id)
    if sha256((target / ISSUES).read_bytes()).hexdigest() != manifest["band_issues_sha256"]:
        raise ValueError(f"Band issue checksum mismatch: {target}")
    return manifest


def adopt_legacy_batch(source, target, locator, old_run, run_id):
    manifest = mpc.verify_batch(source, old_run)
    if locator != manifest.get("source"):
        raise ValueError(f"Legacy batch input locator differs: {source}")
    with TemporaryDirectory(prefix="legacy-", dir=target.parent) as temp:
        stage = Path(temp) / target.name
        shutil.copytree(source, stage)
        if (stage / ISSUES).exists():
            raise ValueError("The continuation source must be a legacy result")
        manifest.update(run_id=run_id, legacy_source=str(source), legacy_run_id=old_run,
                        band_issue_rows=0, band_issues_sha256=sha256(b"").hexdigest())
        (stage / ISSUES).write_bytes(b"")
        mpc.save_json(stage / "run_manifest.json", manifest)
        verify_optimized_batch(stage, run_id)
        stage.rename(target)
    return manifest


def run(args):
    started, cpu = perf_counter(), process_time()
    planned, errors = mpc.input_plan(args.input)
    scopes = read_scopes(args.repair_from, set(args.repair_band or ())) if args.repair_from else None
    source_marker = None
    if args.repair_from:
        source_marker = json.loads((args.repair_from / "run.json").read_text(encoding="utf-8"))
        if not scopes:
            raise ValueError("No matching repair requests in the source directory")
    if args.continue_from:
        source_marker = json.loads((args.continue_from / "run.json").read_text(encoding="utf-8"))
    args.output.mkdir(parents=True, exist_ok=True)
    folders = args.output / "batches"
    folders.mkdir(exist_ok=True)
    args.pixel_cache.parent.mkdir(parents=True, exist_ok=True)
    args.index.parent.mkdir(parents=True, exist_ok=True)
    totals, metrics = Counter(), Counter()
    discovery_s = parquet_s = 0.0
    done, new, adopted = 0, 0, 0
    specs = [{"path": str(path), **detail} for path, detail in planned]
    numbers = {path: i for i, (path, _) in enumerate(planned, 1)}
    reader = RasterAccess(args)
    contract = {"version": 1, "bands": args.bands, "derive": args.derive,
                "repair_from": str(args.repair_from) if args.repair_from else None,
                "repair_requests_sha256": sha256(mpc.json_text({
                    name: {pair: [scope["scene_keys"][pair], sorted(bands)] for pair, bands in scope["pairs"].items()}
                    for name, scope in scopes.items()
                }).encode()).hexdigest() if scopes is not None else None}
    if args.continue_from:
        contract["continue_from"] = str(args.continue_from)
    try:
        with (closing(sqlite3.connect(args.output / "writer.sqlite", timeout=0)) as writer,
              closing(sqlite3.connect(args.index, timeout=30)) as catalog_db,
              closing(sqlite3.connect(args.pixel_cache, timeout=30, check_same_thread=False)) as pixel_db,
              ThreadPoolExecutor(max_workers=args.workers) as pool):
            writer.execute("BEGIN IMMEDIATE")
            marker = args.output / CONTRACT
            if marker.exists():
                if json.loads(marker.read_text(encoding="utf-8")) != contract:
                    raise ValueError("Output contract changed. Use a new output directory.")
            elif (args.output / "run.json").exists() or any(folders.iterdir()):
                raise ValueError("Existing production output is not an optimized output. Use a new directory.")
            else:
                mpc.save_json(marker, contract)
            index = Catalog(catalog_db, mpc.INDEX_TILE_DEGREES, mpc.MAX_INDEX_PAGES, args.mode == "all",
                            lazy=args.lazy_catalog)
            run_id = mpc.configure_run(args, specs, index)
            if source_marker and source_marker["run_id"] != run_id:
                # The same catalog snapshot may live at a different path. Its identity and all other science
                # settings, including the absolute source paths and input hashes, must still agree.
                active = json.loads((args.output / "run.json").read_text(encoding="utf-8"))["settings"]
                expected = {**source_marker["settings"], "index": active["index"]}
                if expected != active:
                    raise ValueError("Input, catalog identity or science settings differ from the original run")
            accepted, duplicates = mpc.reuse_or_scan_ids(planned, errors, args.output)
            cache = BandCache(pixel_db)
            group, compared = [], set()

            def account(manifest, fresh):
                nonlocal done, new, discovery_s, parquet_s
                totals.update(manifest["rows"])
                done += 1
                if fresh:
                    new += 1
                    discovery_s += manifest["discovery_seconds"]
                    parquet_s += manifest["write_seconds"]
                    metrics.update(manifest["raster_metrics"])

            for path, detail in accepted:
                if scopes is not None and args.input.is_dir():
                    prefix = f"batch_{numbers[path]:06d}_"
                    if not any(name.startswith(prefix) for name in scopes):
                        continue
                for first, table in mpc.iter_input_file(path, detail, args.batch_size, errors):
                    number = (first - 1) // args.batch_size + 1
                    name = f"batch_{numbers[path]:06d}_{number:06d}" if args.input.is_dir() else f"batch_{number:06d}"
                    if scopes is not None and name not in scopes:
                        continue
                    compared.add(name)
                    target = folders / name
                    locator = {**detail, "first_row": first, "input_rows": table.num_rows}
                    if target.exists():
                        manifest = verify_optimized_batch(target, run_id)
                        if manifest["source"] != locator:
                            raise ValueError(f"Batch locator changed: {name}")
                        account(manifest, False)
                    elif args.continue_from and (old_batch := args.continue_from / "batches" / name).exists():
                        manifest = adopt_legacy_batch(old_batch, target, locator, source_marker["run_id"], run_id)
                        account(manifest, False)
                        adopted += 1
                        mpc.progress("续跑", f"{name} 已复核并沿用旧版 Parquet。")
                    else:
                        mpc.progress("规划", f"{name} 从 {path.name} 第 {first} 行开始规划。")
                        group.append(plan(table, args, index, duplicates, target, locator, run_id,
                                          scopes[name] if scopes is not None else None))
                    if len(group) == args.group_batches:
                        for manifest in extract(group, scopes, args, cache, reader, pool):
                            account(manifest, True)
                        group.clear()
            if group:
                for manifest in extract(group, scopes, args, cache, reader, pool):
                    account(manifest, True)
            if scopes is not None and set(scopes) != compared:
                raise ValueError("Some source batches could not be reopened for repair")
            mpc.save_json(args.output / "input_file_anomalies.json", errors)
            summary = {"run_id": run_id, "total_batches": done, "new_batches": new,
                       "adopted_legacy_batches": adopted, "rows": dict(totals),
                       "stac_metrics": dict(index.metrics), "raster_metrics": dict(metrics),
                       "discovery_seconds": discovery_s, "parquet_write_seconds": parquet_s,
                       "wall_seconds": perf_counter() - started, "process_cpu_seconds": process_time() - cpu}
            mpc.save_json(args.output / "run_summary.json", summary)
            mpc.progress("完成", f"已校验或保存 {done} 批，本次新增 {new} 批。")
    finally:
        reader.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--index", type=Path, required=True)
    parser.add_argument("--pixel-cache", type=Path)
    parser.add_argument("--mode", choices=("match", "all"), default="match")
    parser.add_argument("--bands", choices=("all", "primary"), default="all",
                        help="primary defers ST_B6, ST_B10 and ST_QA")
    parser.add_argument("--derive", choices=("inline", "later"), default="inline")
    parser.add_argument("--repair-from", type=Path, help="Existing optimized or legacy result directory")
    parser.add_argument("--continue-from", type=Path, help="Adopt verified legacy batches from an immutable snapshot")
    parser.add_argument("--repair-band", nargs="+", choices=mpc.SAMPLE_BANDS)
    parser.add_argument("--group-batches", type=int, default=4)
    parser.add_argument("--workers", type=int, default=12)
    parser.add_argument("--handles", type=int, default=32, help="Limit idle reusable COG handles")
    parser.add_argument("--attempts", type=int, choices=(1, 2, 3), default=2)
    parser.add_argument("--cache-mb", type=int, default=512)
    parser.add_argument("--no-head", action="store_true", help="Experimental: let GDAL open COGs without HTTP HEAD")
    parser.add_argument("--lazy-catalog", action="store_true", help="Only materialize STAC Items for matched footprints")
    parser.add_argument("--size", type=int, choices=(3, 5), default=original.NEIGHBORHOOD)
    parser.add_argument("--search-days", type=int, default=original.SEARCH_DAYS)
    parser.add_argument("--batch-size", type=int, default=original.BATCH_SIZE)
    parser.add_argument("--missions", nargs="+", choices=mpc.MISSIONS, default=mpc.MISSIONS_TO_USE)
    parser.add_argument("--include-tier2", action=argparse.BooleanOptionalAction, default=mpc.INCLUDE_TIER2)
    parser.add_argument("--water-rule", choices=("qa_water", "mndwi", "and", "or"))
    parser.add_argument("--min-mndwi", type=float)
    parser.add_argument("--max-distance-m", type=float)
    args = parser.parse_args()
    for name in ("input", "output", "index", "repair_from", "continue_from"):
        if value := getattr(args, name):
            setattr(args, name, value.resolve())
    args.pixel_cache = (args.pixel_cache or args.output / "native_pixel_cache.sqlite").resolve()
    if (min(args.group_batches, args.workers, args.batch_size) < 1
            or min(args.cache_mb, args.search_days, args.handles) < 0):
        parser.error("Invalid worker, batch, handle, window or cache limit")
    if (args.derive == "later" and args.water_rule) or (bool(args.repair_band) and not args.repair_from):
        parser.error("Rules require inline derivation. Repair bands require a repair source.")
    if (args.water_rule in ("mndwi", "and", "or")) != (args.min_mndwi is not None) or (
        args.min_mndwi is not None and not math.isfinite(args.min_mndwi)
    ) or (args.max_distance_m is not None and
          (not args.water_rule or not math.isfinite(args.max_distance_m) or args.max_distance_m < 0)):
        parser.error("Invalid MNDWI or distance rule parameters")
    if args.repair_from and (args.bands != "all" or args.output == args.repair_from
                             or args.output.is_relative_to(args.repair_from)):
        parser.error("Repair requires --bands all and a separate output directory.")
    if args.continue_from and (args.repair_from or args.bands != "all" or args.derive != "inline"
                               or args.output.is_relative_to(args.continue_from)
                               or args.index.is_relative_to(args.continue_from)
                               or args.pixel_cache.is_relative_to(args.continue_from)
                               or (args.continue_from / CONTRACT).exists()):
        parser.error("Continuation requires an independent destination and a legacy result snapshot.")
    paths = (args.output, args.index, args.pixel_cache)
    if len(set(paths)) != len(paths) or any(p == args.input or p.is_relative_to(args.input) for p in paths):
        parser.error("Inputs, output, index and pixel cache must have separate paths.")
    mpc.load_backend()
    run(args)


if __name__ == "__main__":
    main()
''')

# ===== cache_v3 =====
_load_embedded_module('cache_v3', r'''"""V3: compatible V2 sparse pixel cache, parallel reads and durable batched writes."""
from concurrent.futures import Future
from contextlib import closing
from dataclasses import replace
from queue import Queue, Empty
from threading import Lock, Thread, local
from time import perf_counter
import json
import sqlite3
import zlib

import landsat_mpc_pipeline as mpc
from landsat_mpc_optimized_io import BandCache, timed
from landsat_mpc_scene_reuse import group_cells, pack_grid


class BatchedBandCache:
    def __init__(self, path, transaction_size=16, flush_seconds=0.05):
        self.path = path
        self.transaction_size = transaction_size
        self.flush_seconds = flush_seconds
        self.queue = Queue()
        self.local = local()
        self.connections = []
        self.lock = Lock()
        with closing(sqlite3.connect(path, timeout=30)) as db:
            BandCache(db)  # Use exactly the existing V2 table schema.
        self.thread = Thread(target=self._writer, name="pixel-cache-writer")
        self.thread.start()

    def _reader(self):
        if not hasattr(self.local, "reader"):
            db = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True,
                                 timeout=30, check_same_thread=False)
            proxy = object.__new__(BandCache)
            proxy.db, proxy.lock = db, Lock()
            self.local.reader = proxy
            with self.lock:
                self.connections.append(db)
        return self.local.reader

    def all_grids(self, key, metrics):
        return self._reader().all_grids(key, metrics)

    def values(self, key, cells, reference, legacy, metrics):
        return self._reader().values(key, cells, reference, legacy, metrics)

    def store(self, key, reference, grids, delta, metrics):
        if not delta:
            return
        # Prepare per-scene payload outside the SQLite writer.
        with timed(metrics, "pixel_cache_prepare_seconds"):
            packed = {band: json.loads(mpc.json_text(pack_grid(grid)))
                      for band, grid in grids.items()}
            blocks = [(address, {label: delta[cell] for label, cell in wanted.items()})
                      for address, wanted in group_cells(
                          delta, replace(reference, blocks=(256, 256))).items()]
        ack = Future()
        with timed(metrics, "pixel_cache_write_seconds"):
            self.queue.put((key, packed, blocks, ack))
            ack.result()  # Never publish a scene before its cache transaction commits.
        metrics["pixel_cache_scene_commits"] += 1

    @staticmethod
    def _merge(db, key, packed, blocks):
        row = db.execute("SELECT grids FROM band_cache_grids WHERE scene_key=?",
                         (key,)).fetchone()
        grids = json.loads(row[0]) if row else {}
        for band, grid in packed.items():
            if grids.setdefault(band, grid) != grid:
                raise RuntimeError(f"Native grid changed: {key}/{band}")
        db.execute("INSERT OR REPLACE INTO band_cache_grids VALUES (?,?)",
                   (key, mpc.json_text(grids)))
        for address, wanted in blocks:
            block = (key, *address)
            row = db.execute("SELECT cells FROM band_cache_cells WHERE scene_key=? "
                             "AND block_row=? AND block_col=?", block).fetchone()
            cached = json.loads(zlib.decompress(row[0])) if row else {}
            for label, bands in wanted.items():
                values = cached.setdefault(label, {})
                for band, value in bands.items():
                    if values.setdefault(band, value) != value:
                        raise RuntimeError(f"Native DN changed: {key}/{label}/{band}")
            payload = zlib.compress(mpc.json_text(cached).encode("utf-8"), 3)
            db.execute("INSERT OR REPLACE INTO band_cache_cells VALUES (?,?,?,?)",
                       (*block, payload))

    def _writer(self):
        db, failure = None, None
        try:
            db = sqlite3.connect(self.path, timeout=30)
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA synchronous=FULL")
        except BaseException as error:
            failure = error
        try:
            while True:
                first = self.queue.get()
                if first is None:
                    return
                jobs = [first]
                deadline = perf_counter() + self.flush_seconds
                closing_requested = False
                while len(jobs) < self.transaction_size:
                    try:
                        item = self.queue.get(timeout=max(0, deadline - perf_counter()))
                    except Empty:
                        break
                    if item is None:
                        closing_requested = True
                        break
                    jobs.append(item)
                if failure is None:
                    try:
                        with db:
                            db.execute("BEGIN IMMEDIATE")
                            for key, packed, blocks, _ in jobs:
                                self._merge(db, key, packed, blocks)
                    except BaseException as error:
                        failure = error
                for _, _, _, ack in jobs:
                    if failure is None:
                        ack.set_result(None)
                    else:
                        ack.set_exception(failure)
                if closing_requested:
                    return
        finally:
            if db is not None:
                db.close()

    def close(self):
        # Call only after all extraction workers have joined.
        self.queue.put(None)
        self.thread.join()
        for db in self.connections:
            db.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
''')

# ===== schedule_v3 =====
_load_embedded_module('schedule_v3', r'''"""Disk-backed deterministic record scheduling; original Parquet files are never rewritten."""
from collections import OrderedDict, defaultdict
from contextlib import closing
from hashlib import sha256
from pathlib import Path
import json
import math
import sqlite3

import pyarrow as pa
import pyarrow.parquet as pq
import landsat_mpc_pipeline as mpc
import landsat_mpc_optimized as v2

VERSION = 1
SCHEDULE_COLUMNS = ("record_id", "longitude", "latitude", "date_label",
                    "sample_timestamp_utc", "date_precision", "coordinate_crs", "sample_phase")


def digest(value):
    return sha256(mpc.json_text(value).encode("utf-8")).hexdigest()


def old_batches(previous, planned, active_settings, batch_size):
    """Freeze only checksum-verified, atomically published V2 batches."""
    if not previous.exists():
        return [], {}
    marker = json.loads((previous / "run.json").read_text(encoding="utf-8"))
    expected = dict(active_settings)
    old = dict(marker["settings"])
    old.pop("index", None)
    expected.pop("index", None)
    if old != expected:
        raise ValueError("V2 source or science settings differ; refuse migration.")
    inherited, covered = [], defaultdict(set)
    for path in sorted((previous / "batches").glob("batch_*")):
        if not path.is_dir():
            continue
        manifest = v2.verify_optimized_batch(path, marker["run_id"])
        locator = manifest["source"]
        parts = path.name.split("_")
        if len(parts) != 3 or parts[0] != "batch":
            raise ValueError(f"Unexpected old batch name: {path}")
        file_no, number = map(int, parts[1:])
        if not 1 <= file_no <= len(planned) or number < 1:
            raise ValueError(f"Unexpected old batch locator: {path}")
        source, detail = planned[file_no - 1]
        first = (number - 1) * batch_size + 1
        count = min(batch_size, detail["rows"] - first + 1)
        if count <= 0 or locator != {**detail, "first_row": first, "input_rows": count}:
            raise ValueError(f"Old batch source locator differs: {path}")
        if number in covered[file_no]:
            raise ValueError(f"Duplicate old batch: {path}")
        covered[file_no].add(number)
        inherited.append({"path": str(path), "run_id": marker["run_id"],
                          "manifest_sha256": mpc.file_sha256(path / "run_manifest.json"),
                          "file_no": file_no, "first_row": first, "input_rows": count,
                          "rows": manifest["rows"]})
    return inherited, dict(covered)


def verify_inherited(entries):
    for entry in entries:
        path = Path(entry["path"])
        if mpc.file_sha256(path / "run_manifest.json") != entry["manifest_sha256"]:
            raise ValueError(f"Inherited manifest changed: {path}")
        v2.verify_optimized_batch(path, entry["run_id"])


def sort_key(row, tile_degrees, time_days):
    start = row["search_start_utc"]
    if start is None:
        return (1, 0, 0, 0, 0, 0, 0)
    lon, lat = row["longitude"], row["latitude"]
    x = min(math.floor((lon + 180) / tile_degrees), math.ceil(360 / tile_degrees) - 1)
    y = min(math.floor((lat + 90) / tile_degrees), math.ceil(180 / tile_degrees) - 1)
    day = (start.date().toordinal() + row["search_end_utc_exclusive"].date().toordinal()) // 2
    # Nearby dates first within a coarse spatial tile; finer cells improve COG locality.
    return (0, x, y, day // time_days, math.floor((lon + 180) * 20),
            math.floor((lat + 90) * 20), day)


def build_schedule(db, planned, accepted, duplicates, covered, args, signature):
    db.executescript("""
        CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS done_files (file_no INTEGER PRIMARY KEY, rows INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS refs (
          file_no INTEGER NOT NULL, row_no INTEGER NOT NULL, record_id TEXT,
          invalid INTEGER NOT NULL, tile_x INTEGER NOT NULL, tile_y INTEGER NOT NULL,
          time_bin INTEGER NOT NULL, fine_x INTEGER NOT NULL, fine_y INTEGER NOT NULL,
          day INTEGER NOT NULL, PRIMARY KEY(file_no,row_no)
        ) WITHOUT ROWID;
    """)
    saved = db.execute("SELECT value FROM meta WHERE key='signature'").fetchone()
    if saved and saved[0] != signature:
        raise ValueError("Schedule identity changed. Use another output directory.")
    if not saved:
        with db:
            db.execute("INSERT INTO meta VALUES ('signature',?)", (signature,))
    allowed = {p for p, _ in accepted}
    if allowed != {p for p, _ in planned}:
        raise ValueError("Input scan excluded files. Resolve before building V3 schedule.")
    for file_no, (path, detail) in enumerate(planned, 1):
        if db.execute("SELECT 1 FROM done_files WHERE file_no=?", (file_no,)).fetchone():
            continue
        with closing(pq.ParquetFile(path)) as source:
            columns = [c for c in SCHEDULE_COLUMNS if c in source.schema_arrow.names]
            first, count = 1, 0
            # A file is atomic: no partially indexed file can survive an interruption.
            with db:
                for batch in source.iter_batches(batch_size=args.batch_size, columns=columns):
                    table = pa.Table.from_batches([batch])
                    number = (first - 1) // args.batch_size + 1
                    if number not in covered.get(file_no, set()):
                        rows = mpc.prepare_observations(table, args.search_days, duplicates)
                        entries = []
                        for offset, row in enumerate(rows):
                            record = row["record_id"]
                            entries.append((file_no, first + offset,
                                            record if isinstance(record, str) else None,
                                            *sort_key(row, args.tile_degrees, args.time_days)))
                        db.executemany("INSERT INTO refs VALUES (?,?,?,?,?,?,?,?,?,?)", entries)
                        count += len(entries)
                    first += table.num_rows
                if first - 1 != detail["rows"]:
                    raise ValueError(f"Source row count changed: {path}")
                expected = detail["rows"] - sum(
                    min(args.batch_size, detail["rows"] - (n - 1) * args.batch_size)
                    for n in covered.get(file_no, set()))
                if count != expected:
                    raise ValueError(f"Unexpected remaining row count: {path}")
                db.execute("INSERT INTO done_files VALUES (?,?)", (file_no, count))
        if file_no == 1 or file_no % 25 == 0 or file_no == len(planned):
            mpc.progress("V3 schedule", f"Indexed source {file_no}/{len(planned)}")
    with db:
        db.execute("CREATE INDEX IF NOT EXISTS schedule_order ON refs "
                   "(invalid,tile_x,tile_y,time_bin,fine_x,fine_y,day,file_no,row_no)")
        count = db.execute("SELECT count(*) FROM refs").fetchone()[0]
        if count != db.execute("SELECT coalesce(sum(rows),0) FROM done_files").fetchone()[0]:
            raise RuntimeError("Schedule row count mismatch.")
        db.execute("INSERT OR REPLACE INTO meta VALUES ('complete',?)", (str(count),))
    return count


def batches(db, batch_size):
    cursor = db.execute("SELECT file_no,row_no,record_id FROM refs ORDER BY "
                        "invalid,tile_x,tile_y,time_bin,fine_x,fine_y,day,file_no,row_no")
    number = 0
    while refs := cursor.fetchmany(batch_size):
        number += 1
        # The source list remains in the manifest; it is the authoritative original-row mapping.
        locator = {"file": "virtual", "first_row": 1, "input_rows": len(refs),
                   "refs_sha256": digest(refs), "original_refs": refs}
        yield f"batch_{number:09d}", refs, locator


class SourceReader:
    """Bounded whole-file Arrow LRU; gather by source then restore schedule order."""
    def __init__(self, planned, cache_mb):
        self.planned = planned
        self.budget = cache_mb * 1024 * 1024
        self.tables = OrderedDict()
        self.bytes = 0

    def load(self, file_no):
        if file_no in self.tables:
            self.tables.move_to_end(file_no)
            return self.tables[file_no]
        path, detail = self.planned[file_no - 1]
        table = pq.read_table(path)
        if table.num_rows != detail["rows"]:
            raise ValueError(f"Source row count changed: {path}")
        while self.tables and self.bytes + table.nbytes > self.budget:
            _, old = self.tables.popitem(last=False)
            self.bytes -= old.nbytes
        if table.nbytes <= self.budget:
            self.tables[file_no] = table
            self.bytes += table.nbytes
        return table

    def gather(self, refs):
        groups = defaultdict(list)
        for position, (file_no, row_no, record_id) in enumerate(refs):
            groups[file_no].append((position, row_no, record_id))
        chunks, positions = [], []
        for file_no, group in groups.items():
            table = self.load(file_no).take(pa.array([r - 1 for _, r, _ in group], type=pa.int64()))
            ids = table["record_id"].to_pylist()
            if any((value if isinstance(value, str) else None) != expected
                   for value, (_, _, expected) in zip(ids, group, strict=True)):
                raise ValueError("Source record ID mismatch.")
            chunks.append(table)
            positions.extend(p for p, _, _ in group)
        combined = pa.concat_tables(chunks)
        inverse = [0] * len(refs)
        for index, position in enumerate(positions):
            inverse[position] = index
        return combined.take(pa.array(inverse, type=pa.int64()))


def plan_virtual(table, refs, args, index, duplicates, target, locator, run_id, planned):
    batch = v2.plan(table, args, index, duplicates, target, locator, run_id, None)
    if batch.anomalies is not None:
        # V2 generates contiguous virtual row numbers; restore real file and row for anomalies.
        anomalies = batch.anomalies
        source_refs = [refs[n - 1] for n in anomalies["input_row"].to_pylist()]
        for name, values, dtype in (
            ("input_file", [planned[f - 1][0].name for f, _, _ in source_refs], mpc.TEXT),
            ("input_row", [r for _, r, _ in source_refs], mpc.INT),
        ):
            i = anomalies.schema.get_field_index(name)
            anomalies = anomalies.set_column(i, name, pa.array(values, type=dtype))
        batch.anomalies = anomalies
    batch.manifest["extractor"] = "mpc_v3"
    return batch
''')

# ===== v31_utilities =====
_load_embedded_module('v31_utilities', r'''"""Offline utilities for V3.1. These never request remote imagery."""
from collections import Counter, defaultdict
from contextlib import closing
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
import argparse
import json
import sqlite3
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq
import landsat_mpc_pipeline as mpc
import landsat_mpc_optimized as v2
from schedule_v3 import verify_inherited, batches

UTC = timezone.utc
TIME_RULE = "observation_time_evidence_v2"
CLOCK_STATUSES = {"raw", "field", "reported_local"}
PRECISION = {"hour": timedelta(hours=1), "minute": timedelta(minutes=1),
             "second": timedelta(seconds=1)}
OBS_TIME_COLS = ["record_id", "match_request_id", "date_label", "date_precision",
                 "sample_date_raw", "sample_time_raw", "sample_time",
                 "sample_time_status", "time_precision", "match_hour_local"]
TIME_SCHEMA = pa.schema([
    ("observation_id", pa.string()), ("request_id", pa.string()),
    ("pair_id", pa.string()), ("product_id", pa.string()),
    ("acquisition_utc", mpc.STAMP), ("time_rule", pa.string()), ("window_days", pa.int64()),
    ("time_evidence", pa.string()), ("time_precision", pa.string()),
    ("sample_time_utc_nominal", mpc.STAMP),
    ("sample_utc_start", mpc.STAMP), ("sample_utc_end_exclusive", mpc.STAMP),
    ("time_diff_hours_nominal", pa.float64()),
    ("earliest_possible_delta_hours", pa.float64()),
    ("latest_possible_delta_hours", pa.float64()),
    ("window_status", pa.string()),
])


def parse_clock(value):
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return time.fromisoformat(value.strip())
    except ValueError:
        return None


def explicit_datetime(value):
    if not isinstance(value, str) or value.strip().endswith(("-00:00", "-0000", "-00")):
        return None
    if "T" not in value and " " not in value:
        return None
    try:
        value = datetime.fromisoformat(value.strip())
        offset = value.utcoffset()
        return value if offset is not None and abs(offset) <= timedelta(hours=14) else None
    except (ValueError, OverflowError):
        return None


def observation_time(row):
    """Return nominal UTC, conservative UTC support interval, evidence and precision.
    Local wall time is never treated as an instant without explicit offset evidence.
    A minute/second/hour is represented by its full recorded precision interval.
    """
    try:
        day = date.fromisoformat(row["date_label"])
        if row.get("date_precision") not in {"day", "hour", "minute", "second"}:
            raise ValueError("Unverified date")
    except (ValueError, TypeError, KeyError):
        return None, None, None, "unverified_date", None
    start = datetime.combine(day, time.min, tzinfo=UTC)
    day_bounds = (None, start - timedelta(hours=14),
                  start + timedelta(days=1, hours=14), "calendar_day_unknown_offset", "day")
    if row.get("sample_time_status") not in CLOCK_STATUSES:
        return day_bounds
    precision = row.get("time_precision")
    clock = parse_clock(row.get("sample_time"))
    hour = row.get("match_hour_local")
    if clock is None or precision not in PRECISION:
        if not isinstance(hour, int) or not 0 <= hour <= 23:
            return day_bounds
        clock, precision = time(hour), "hour"
    if hour is not None and clock.hour != hour:
        return (*day_bounds[:3], "conflicting_clock_day_fallback", "day")
    wall = datetime.combine(day, clock.replace(tzinfo=None))
    width = PRECISION[precision]
    # Validate evidence before aligning an imprecise clock to its stated unit.
    if precision == "hour":
        aligned = wall.replace(minute=0, second=0, microsecond=0)
    elif precision == "minute":
        aligned = wall.replace(second=0, microsecond=0)
    else:
        aligned = wall.replace(microsecond=0)
    clocks = []
    raw_text = row.get("sample_date_raw")
    if row.get("sample_time_status") == "raw" and isinstance(raw_text, str) and ("T" in raw_text or " " in raw_text.strip()):
        try:
            clocks.append(datetime.fromisoformat(raw_text.strip()).replace(tzinfo=None))
        except ValueError:
            pass
    raw_clock_check = parse_clock(row.get("sample_time_raw"))
    if raw_clock_check is not None:
        clocks.append(datetime.combine(day, raw_clock_check.replace(tzinfo=None)))
    if aligned != wall:
        if not clocks or not all(aligned <= c < aligned + width for c in clocks):
            return (*day_bounds[:3], "unaligned_clock_day_fallback", "day")
        wall = aligned
    elif any(not wall <= c < wall + width for c in clocks):
        return (*day_bounds[:3], "conflicting_clock_day_fallback", "day")
    candidates = []
    raw_date = explicit_datetime(row.get("sample_date_raw"))
    if raw_date is not None and row.get("sample_time_status") == "raw":
        candidates.append(raw_date)
    raw_text = row.get("sample_time_raw")
    raw_clock = parse_clock(raw_text)
    if (raw_clock is not None and raw_clock.utcoffset() is not None
            and isinstance(raw_text, str)
            and not raw_text.strip().endswith(("-00:00", "-0000", "-00"))):
        candidates.append(datetime.combine(day, raw_clock))
    verified = []
    for raw in candidates:
        offset = raw.utcoffset()
        if (offset is None or abs(offset) > timedelta(hours=14)
                or not wall <= raw.replace(tzinfo=None) < wall + width):
            return (*day_bounds[:3], "conflicting_offset_day_fallback", "day")
        verified.append(offset)
    if verified and len(set(verified)) == 1:
        nominal = wall.replace(tzinfo=timezone(verified[0])).astimezone(UTC)
        return nominal, nominal, nominal + width, "explicit_offset", precision
    if verified:
        return (*day_bounds[:3], "conflicting_offset_day_fallback", "day")
    wall_as_label = wall.replace(tzinfo=UTC)
    return (None, wall_as_label - timedelta(hours=14),
            wall_as_label + width + timedelta(hours=14),
            "local_clock_unknown_offset", precision)


def compare_time(row, pair, days=10):
    nominal, lo, hi, evidence, precision = observation_time(row)
    instant = pair["acquisition_utc"]
    if not isinstance(instant, datetime) or instant.utcoffset() is None:
        raise ValueError("Candidate acquisition lacks UTC offset.")
    instant = instant.astimezone(UTC)
    earliest = (instant - hi).total_seconds() / 3600 if hi is not None else None
    latest = (instant - lo).total_seconds() / 3600 if lo is not None else None
    delta = (instant - nominal).total_seconds() / 3600 if nominal is not None else None
    margin = days * 24
    # Treat the bounds conservatively at equality; never silently delete candidates.
    if earliest is None:
        status = "unknown"
    elif earliest >= margin or latest < -margin:
        status = "outside"
    elif earliest >= -margin and latest <= margin:
        status = "definite_inside"
    else:
        status = "possible_inside"
    request_id = bytes(row["match_request_id"]).hex()
    if request_id != pair["record_id"]:
        raise ValueError("Observation/request identity mismatch.")
    return {"observation_id": row["record_id"], "request_id": request_id,
            "pair_id": pair["pair_id"], "product_id": pair["product_id"],
            "acquisition_utc": instant, "time_rule": TIME_RULE, "window_days": days,
            "time_evidence": evidence, "time_precision": precision,
            "sample_time_utc_nominal": nominal, "sample_utc_start": lo,
            "sample_utc_end_exclusive": hi, "time_diff_hours_nominal": delta,
            "earliest_possible_delta_hours": earliest, "latest_possible_delta_hours": latest,
            "window_status": status}


def input_manifest(paths):
    result, seen_paths, seen_hashes = [], set(), set()
    for path in paths:
        path = Path(path).resolve()
        key = str(path).casefold()
        if key in seen_paths:
            raise ValueError(f"Repeated input file: {path}")
        checksum = mpc.file_sha256(path)
        if checksum in seen_hashes:
            raise ValueError(f"Duplicate input content: {path}")
        seen_paths.add(key)
        seen_hashes.add(checksum)
        result.append({"path":str(path),"sha256":checksum,"bytes":path.stat().st_size})
    return result


def time_recheck(pair_files, observation_files, output, days=10):
    """Disk-backed candidate lookup; bounded Parquet chunks, read-only source data.
    Output is a sidecar per original observation x candidate pair, not a new image extraction.
    """
    output = Path(output).resolve()
    if output.exists():
        raise FileExistsError(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    if type(days) is not int or days < 0:
        raise ValueError("days must be a nonnegative integer.")
    if output.suffix.lower() == ".parquet":
        raise ValueError("V3.2 time-recheck --output must be a new directory (atomic table + manifest).")
    pair_specs = input_manifest(pair_files)
    obs_specs = input_manifest(observation_files)
    pair_files = [Path(s["path"]) for s in pair_specs]
    observation_files = [Path(s["path"]) for s in obs_specs]
    stats = Counter()
    with tempfile.TemporaryDirectory(prefix="time-recheck-", dir=output.parent) as temporary:
        tmp = Path(temporary)
        ready = tmp / "ready"
        ready.mkdir()
        with closing(sqlite3.connect(tmp / "pairs.sqlite")) as db:
            db.execute("CREATE TABLE pairs (request TEXT, pair TEXT PRIMARY KEY, "
                       "product TEXT, acquired TEXT NOT NULL) WITHOUT ROWID")
            for path in pair_files:
                with closing(pq.ParquetFile(path)) as pf:
                    for batch in pf.iter_batches(batch_size=16384,
                        columns=["record_id", "pair_id", "product_id", "acquisition_utc"]):
                        rows = batch.to_pylist()
                        with db:
                            db.executemany("INSERT INTO pairs VALUES (?,?,?,?)",
                                [(r["record_id"], r["pair_id"], r["product_id"],
                                  r["acquisition_utc"].isoformat()) for r in rows])
                        stats["candidate_pairs"] += len(rows)
            db.execute("CREATE INDEX pairs_request ON pairs(request)")
            # Unique matched observation and unique candidate pair imply a unique composite key.
            db.execute("CREATE TABLE joined_observations (id TEXT PRIMARY KEY NOT NULL, request TEXT NOT NULL) WITHOUT ROWID")
            db.commit()
            with pq.ParquetWriter(ready / "time_pairs.parquet", TIME_SCHEMA, compression="zstd") as writer:
                for path in observation_files:
                    with closing(pq.ParquetFile(path)) as pf:
                        for batch in pf.iter_batches(batch_size=4096, columns=OBS_TIME_COLS):
                            rows = batch.to_pylist()
                            ids = sorted({bytes(r["match_request_id"]).hex() for r in rows
                                          if r["match_request_id"] is not None})
                            by_request = defaultdict(list)
                            for i in range(0, len(ids), 500):
                                group = ids[i:i+500]
                                sql = "SELECT request,pair,product,acquired FROM pairs WHERE request IN (" + ",".join("?" for _ in group) + ")"
                                for req, pair, product, acquired in db.execute(sql, group):
                                    by_request[req].append({"record_id": req, "pair_id": pair,
                                        "product_id": product, "acquisition_utc": datetime.fromisoformat(acquired)})
                            out = []
                            for row in rows:
                                stats["observations_scanned"] += 1
                                req = bytes(row["match_request_id"]).hex() if row["match_request_id"] is not None else None
                                if not by_request.get(req):
                                    stats["no_pair_in_selected_files"] += 1
                                    continue
                                obs_id = row["record_id"]
                                if not isinstance(obs_id, str) or not obs_id.strip():
                                    raise ValueError("Matched observation lacks a valid record ID.")
                                try:
                                    db.execute("INSERT INTO joined_observations VALUES (?,?)", (obs_id, req))
                                except sqlite3.IntegrityError as error:
                                    raise ValueError(f"Duplicate or conflicting observation ID: {obs_id}") from error
                                stats["observations_joined"] += 1
                                for pair in by_request[req]:
                                    result = compare_time(row, pair, days)
                                    stats["pairs_written"] += 1
                                    stats["window:" + result["window_status"]] += 1
                                    stats["evidence:" + result["time_evidence"]] += 1
                                    out.append(result)
                                    if len(out) >= 16384:
                                        writer.write_table(pa.Table.from_pylist(out, schema=TIME_SCHEMA))
                                        out.clear()
                            if out:
                                writer.write_table(pa.Table.from_pylist(out, schema=TIME_SCHEMA))
                            db.commit()
        result_path = ready / "time_pairs.parquet"
        with closing(pq.ParquetFile(result_path)) as check:
            if check.metadata.num_rows != stats["pairs_written"] or not check.schema_arrow.equals(TIME_SCHEMA):
                raise RuntimeError("Time sidecar row count or schema mismatch.")
        for spec in pair_specs + obs_specs:
            if mpc.file_sha256(Path(spec["path"])) != spec["sha256"]:
                raise ValueError(f"Time recheck input changed during execution: {spec['path']}")
        contract = {"rule": TIME_RULE, "days":days, "candidate_inputs":pair_specs,
                    "observation_inputs":obs_specs, "unknown_offset_bound_hours":14,
                    "window": "inclusive +/- days; sample time interval half-open",
                    "unique_key":["observation_id","pair_id"]}
        from schedule_v3 import digest
        mpc.save_json(ready / "time_recheck_manifest.json", {
            "run_id":digest(contract)[:24], "contract":contract, "counts":dict(stats),
            "output":{"file":result_path.name,"rows":stats["pairs_written"],
                      "sha256":mpc.file_sha256(result_path)}})
        ready.rename(output)
    return dict(stats)


def checked_union(root):
    """Require a completed V3 queue; validate old/new manifests and schedule identity."""
    root = Path(root).resolve()
    read = lambda p: json.loads(p.read_text(encoding="utf-8"))
    marker, migration, summary = (read(root / f) for f in
        ("run.json", "migration.json", "run_summary.json"))
    if marker["run_id"] != summary["run_id"]:
        raise ValueError("Run summary identity mismatch.")
    from schedule_v3 import digest
    if marker["settings"]["migration_sha256"] != digest(migration):
        raise ValueError("Migration digest mismatch.")
    verify_inherited(migration["inherited"])
    old = [(Path(e["path"]), read(Path(e["path"]) / "run_manifest.json"))
           for e in migration["inherited"]]
    new = []
    settings = marker["settings"]["science"]
    with closing(sqlite3.connect((root / "schedule.sqlite").as_uri() + "?mode=ro", uri=True)) as db:
        complete = db.execute("SELECT value FROM meta WHERE key='complete'").fetchone()
        if not complete or int(complete[0]) != summary["v3_input_rows"]:
            raise ValueError("Schedule incomplete.")
        for name, refs, locator in batches(db, settings["batch_size"]):
            path = root / "batches" / name
            manifest = v2.verify_optimized_batch(path, marker["run_id"])
            locator["original_refs"] = [list(r) for r in refs]
            if manifest["source"] != locator:
                raise ValueError(f"Virtual batch identity differs: {name}")
            # Retain compact metadata only: original_refs may contain tens of millions of rows.
            new.append((path, {"rows": manifest["rows"], "source": {
                "input_rows": manifest["source"]["input_rows"]},
                "run_id": manifest["run_id"]}))
    if {p.name for p, _ in new} != {p.name for p in (root / "batches").glob("batch_*") if p.is_dir()}:
        raise ValueError("Unexpected or missing new batch.")
    old_count = sum(m["source"]["input_rows"] for _, m in old)
    new_count = sum(m["source"]["input_rows"] for _, m in new)
    if (old_count != summary["inherited_input_rows"] or new_count != summary["v3_input_rows"]
            or len(old) != summary["inherited_batches"] or len(new) != summary["v3_batches"]
            or old_count + new_count != sum(f["rows"] for f in settings["source_files"])):
        raise ValueError("Union coverage mismatch.")
    return marker, migration, old + new


def export_union(root, output):
    """Stream verified V2/V3 Parquet tables into a new, atomically published directory."""
    output = Path(output).resolve()
    if output.exists():
        raise FileExistsError(output)
    marker, migration, parts = checked_union(root)
    output.parent.mkdir(parents=True, exist_ok=True)
    stats = {}
    with tempfile.TemporaryDirectory(prefix="union-", dir=output.parent) as temporary:
        stage = Path(temporary) / "ready"
        stage.mkdir()
        names = sorted({name for _, m in parts for name in m["rows"]})
        for name in names:
            inputs = [(p / (name + ".parquet"), m["rows"][name])
                      for p, m in parts if name in m["rows"]]
            schema = pq.read_schema(inputs[0][0])
            expected = sum(n for _, n in inputs)
            with pq.ParquetWriter(stage / (name + ".parquet"), schema, compression="zstd") as writer:
                for path, n in inputs:
                    with closing(pq.ParquetFile(path)) as pf:
                        if pf.metadata.num_rows != n or not pf.schema_arrow.equals(schema):
                            raise ValueError(f"Schema or count mismatch: {path}")
                        for batch in pf.iter_batches(batch_size=32768):
                            writer.write_batch(batch)
            file = stage / (name + ".parquet")
            with closing(pq.ParquetFile(file)) as check:
                if check.metadata.num_rows != expected:
                    raise ValueError(f"Export count mismatch: {name}")
            stats[name] = {"rows": expected, "sha256": mpc.file_sha256(file)}
        from v32_support import export_provenance
        mapping = export_provenance(marker, migration, parts, stage)
        mpc.save_json(stage / "union_manifest.json", {"run_id": marker["run_id"],
            "tables": stats, "batches": len(parts), "migration": migration,
            "source_mapping": mapping, "run_settings":marker["settings"],
            "note": "Original candidate pairs retained; repair and time sidecars are separate."})
        stage.rename(output)
    return stats


def repair_inventory(root, output):
    """Export verifiable repair requests; does NOT execute imagery retrieval or patch data."""
    output = Path(output).resolve()
    if output.exists():
        raise FileExistsError(output)
    marker, migration, parts = checked_union(root)
    output.parent.mkdir(parents=True, exist_ok=True)
    inherited = {str(Path(e["path"]).resolve()): e for e in migration["inherited"]}
    legacy_by_batch = defaultdict(list)
    ledger = migration.get("legacy_failure_ledger")
    if ledger:
        path = Path(ledger["path"])
        if mpc.file_sha256(path) != ledger["sha256"]:
            raise ValueError("Legacy failure ledger changed.")
        old_marker = json.loads((path.parent / "run.json").read_text(encoding="utf-8"))
        for line in path.read_text(encoding="utf-8").splitlines():
            issue = json.loads(line)
            if issue["run_id"] != old_marker["run_id"]:
                raise ValueError("Legacy failure ledger run mismatch.")
            legacy_by_batch[issue["batch"]].append(issue)
    counts = Counter()
    with tempfile.TemporaryDirectory(prefix="repair-inventory-", dir=output.parent) as temporary:
        pending = Path(temporary) / "repair.jsonl"
        with pending.open("w", encoding="utf-8") as writer:
            for path, compact in parts:
                manifest = json.loads((path / "run_manifest.json").read_text(encoding="utf-8"))
                locator = manifest["source"]
                ref_by_id = {r[2]: [r[0], r[1]] for r in locator.get("original_refs", [])
                             if r[2] is not None}
                entries = [("band", json.loads(line)) for line in
                           (path / v2.ISSUES).read_text(encoding="utf-8").splitlines()]
                if str(path.resolve()) in inherited and manifest.get("legacy_source"):
                    entries.extend(("legacy_scene", issue) for issue in legacy_by_batch[path.name])
                for kind, issue in entries:
                    for pair in issue["pairs"]:
                        target = {"kind": kind, "source_batch": str(path),
                            "source_run_id": manifest["run_id"],
                            "source_locator": {k: v for k, v in locator.items() if k != "original_refs"},
                            "original_ref": ref_by_id.get(pair["record_id"]),
                            "scene_key": issue["scene_key"], "product_id": issue["product_id"],
                            "asset_id": issue["asset_id"], "record_id": pair["record_id"],
                            "pair_id": pair["pair_id"], "pixel_ids": pair.get("pixel_ids"),
                            "bands": list(mpc.SAMPLE_BANDS) if kind == "legacy_scene" else [issue["error"]["band"]],
                            "error": issue["error"]}
                        writer.write(mpc.json_text(target) + "\n")
                        counts[kind] += 1
        pending.rename(output)
    return dict(counts)


def utility_main(argv):
    parser = argparse.ArgumentParser(description="V3.1 offline utilities; no remote imagery")
    sub = parser.add_subparsers(dest="operation", required=True)
    p = sub.add_parser("time-recheck")
    p.add_argument("--pairs", type=Path, nargs="+", required=True)
    p.add_argument("--observations", type=Path, nargs="+", required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--days", type=int, default=10)
    for command in ("export-union", "repair-inventory"):
        p = sub.add_parser(command)
        p.add_argument("--queue-output", type=Path, required=True)
        p.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.operation == "time-recheck":
        if args.days < 0:
            parser.error("--days must be nonnegative")
        result = time_recheck(args.pairs, args.observations, args.output, args.days)
    elif args.operation == "export-union":
        result = export_union(args.queue_output, args.output)
    else:
        result = repair_inventory(args.queue_output, args.output)
    print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)
''')

# ===== v32_support =====
_load_embedded_module('v32_support', r'''"""V3.2 recovery and independent provenance helpers."""
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
import json
import sqlite3
import uuid

import pyarrow as pa
import pyarrow.parquet as pq
import landsat_mpc_pipeline as mpc


def check_database(path, required_tables):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=30)) as db:
        if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
            raise RuntimeError(f"SQLite integrity check failed: {path}")
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if not set(required_tables) <= tables:
            raise RuntimeError(f"Snapshot tables missing: {path}")


def quarantine(path):
    """Preserve abandoned files instead of deleting or opening incomplete snapshots."""
    tag = uuid.uuid4().hex
    for suffix in ("", "-wal", "-shm", "-journal"):
        item = Path(str(path) + suffix)
        if item.exists():
            item.rename(item.with_name(item.name + ".abandoned-" + tag))


def recover_snapshot(source, target):
    """A completion marker precedes promotion; existing live snapshots are never rebuilt."""
    source, target = Path(source).resolve(), Path(target).resolve()
    temporary = target.with_suffix(".pending.sqlite")
    marker = target.with_suffix(".snapshot.json")
    required = ("tiles", "index_info") if target.name == "catalog.sqlite" else (
        "scene_grids", "scene_cells", "band_cache_grids", "band_cache_cells")
    expected = {"source": str(source), "target": str(target), "version": 1}
    if target.exists():
        if not marker.is_file():
            raise RuntimeError(f"Existing active cache lacks snapshot marker: {target}")
        info = json.loads(marker.read_text(encoding="utf-8"))
        if any(info.get(k) != v for k, v in expected.items()):
            raise ValueError("Snapshot origin differs.")
        # The active database changes as matching proceeds, so its initial hash is not
        # a valid resume checksum. Check SQLite integrity and required schema instead.
        check_database(target, required)
        if temporary.exists():
            quarantine(temporary)
        return
    if marker.exists():
        info = json.loads(marker.read_text(encoding="utf-8"))
        if any(info.get(k) != v for k, v in expected.items()):
            raise ValueError("Interrupted snapshot origin differs.")
        if temporary.is_file() and mpc.file_sha256(temporary) == info.get("initial_sha256"):
            try:
                check_database(temporary, required)
            except (RuntimeError, sqlite3.DatabaseError):
                pass
            else:
                temporary.rename(target)
                return
        quarantine(marker)
    if temporary.exists() or any(Path(str(temporary) + s).exists() for s in ("-wal", "-shm", "-journal")):
        quarantine(temporary)
    if not source.is_file():
        raise FileNotFoundError(source)
    with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True, timeout=30)) as src:
        with closing(sqlite3.connect(temporary)) as dest:
            src.backup(dest, pages=1024, sleep=0.05)
            dest.execute("PRAGMA journal_mode=DELETE")
    check_database(temporary, required)
    mpc.save_json(marker, {**expected, "initial_sha256": mpc.file_sha256(temporary),
                           "created_utc": datetime.now(timezone.utc).isoformat()})
    temporary.rename(target)


PROVENANCE_SCHEMA = pa.schema([
    ("source_file_no", pa.int64()), ("source_file", pa.string()),
    ("source_sha256", pa.string()), ("source_row", pa.int64()),
    ("record_id", pa.string()), ("batch", pa.string()), ("run_id", pa.string()),
    ("origin", pa.string())
])


def export_provenance(marker, migration, parts, stage):
    """One row for EVERY original input row, including rejected/duplicate records.
    Verify disjoint complete coverage against the original source files, not just counts.
    All temporary mapping state is disk-backed.
    """
    specs = marker["settings"]["science"]["source_files"]
    inherited = {str(Path(e["path"]).resolve()): e for e in migration["inherited"]}
    ranges = defaultdict(list)
    path = stage / "source_mapping.parquet"
    total = 0
    db_path = stage / "provenance_work.sqlite"
    with closing(sqlite3.connect(db_path)) as db:
        db.execute("CREATE TABLE refs (file_no INTEGER, row_no INTEGER, record_id TEXT, "
                   "batch TEXT NOT NULL, run_id TEXT NOT NULL, PRIMARY KEY(file_no,row_no)) WITHOUT ROWID")
        for part, _ in parts:
            manifest = json.loads((part / "run_manifest.json").read_text(encoding="utf-8"))
            locator = manifest["source"]
            old = inherited.get(str(part.resolve()))
            if old is not None:
                f, first, count = old["file_no"], old["first_row"], old["input_rows"]
                if not 1 <= f <= len(specs) or count < 1 or first < 1 or first + count - 1 > specs[f-1]["rows"]:
                    raise ValueError("Inherited source range invalid.")
                if locator != {**{k: specs[f-1][k] for k in ("file","sha256","rows")},
                               "first_row": first, "input_rows": count}:
                    raise ValueError("Inherited locator differs from source specification.")
                ranges[f].append((first, first + count, part.name, manifest["run_id"]))
            else:
                refs = locator["original_refs"]
                if len(refs) != locator["input_rows"]:
                    raise ValueError("Virtual locator length mismatch.")
                with db:
                    for f, row, record in refs:
                        if not 1 <= f <= len(specs) or not 1 <= row <= specs[f-1]["rows"]:
                            raise ValueError("Virtual source row out of range.")
                        db.execute("INSERT INTO refs VALUES (?,?,?,?,?)",
                                   (f,row,record,part.name,manifest["run_id"]))
        with pq.ParquetWriter(path, PROVENANCE_SCHEMA, compression="zstd") as writer:
            for f, spec in enumerate(specs, 1):
                source = Path(spec["path"])
                if mpc.file_sha256(source) != spec["sha256"]:
                    raise ValueError(f"Original source changed: {source}")
                spans = sorted(ranges[f])
                for a,b in zip(spans,spans[1:]):
                    if a[1] > b[0]:
                        raise ValueError("Inherited source ranges overlap.")
                old_index = 0
                with closing(db.execute("SELECT row_no,record_id,batch,run_id FROM refs "
                                        "WHERE file_no=? ORDER BY row_no", (f,))) as cursor:
                    next_ref = next(cursor, None)
                    row_no = 0
                    with closing(pq.ParquetFile(source)) as pf:
                        for batch in pf.iter_batches(batch_size=32768, columns=["record_id"]):
                            output = []
                            for record in batch.column(0).to_pylist():
                                row_no += 1
                                record = record if isinstance(record,str) else None
                                while old_index < len(spans) and spans[old_index][1] <= row_no:
                                    old_index += 1
                                span = spans[old_index] if old_index < len(spans) else None
                                in_old = span is not None and span[0] <= row_no < span[1]
                                in_new = next_ref is not None and next_ref[0] == row_no
                                if in_old == in_new:
                                    raise ValueError(f"Missing/overlapping coverage: {source}:{row_no}")
                                if in_old:
                                    batch_name, run_id, origin = span[2], span[3], "inherited"
                                else:
                                    if next_ref[1] != record:
                                        raise ValueError(f"Source record ID differs: {source}:{row_no}")
                                    batch_name, run_id, origin = next_ref[2], next_ref[3], "virtual"
                                    next_ref = next(cursor,None)
                                output.append({"source_file_no":f,"source_file":str(source),
                                    "source_sha256":spec["sha256"],"source_row":row_no,"record_id":record,
                                    "batch":batch_name,"run_id":run_id,"origin":origin})
                            writer.write_table(pa.Table.from_pylist(output,schema=PROVENANCE_SCHEMA))
                    if row_no != spec["rows"] or next_ref is not None:
                        raise ValueError(f"Source row count differs: {source}")
                if mpc.file_sha256(source) != spec["sha256"]:
                    raise ValueError(f"Original source changed during export: {source}")
                total += row_no
    db_path.unlink()
    with closing(pq.ParquetFile(path)) as check:
        if check.metadata.num_rows != total or not check.schema_arrow.equals(PROVENANCE_SCHEMA):
            raise RuntimeError("Provenance output failed verification.")
    return {"rows":total,"sha256":mpc.file_sha256(path)}
''')

# ===== storage_v42 =====
_load_embedded_module('storage_v42', r'''"""Lossless V4.2 binary codecs and compact SQLite physical schemas.

The public SQL views retain the old text IDs and the original logical row shape.
Only internal storage keys and encodings change.
"""
import json
import struct
import zlib
import base64
import hashlib
import shutil
from pathlib import Path

BANDS=("SR_B1","SR_B2","SR_B3","SR_B4","SR_B5","SR_B6","SR_B7",
       "ST_B6","ST_B10","QA_PIXEL","QA_RADSAT","SR_CLOUD_QA","SR_QA_AEROSOL",
       "SR_ATMOS_OPACITY","ST_QA")
TIME_FIELDS=("time_diff_hours","abs_time_diff_hours","earliest_possible_delta_hours",
             "latest_possible_delta_hours")
TIME_BASES=("calendar_day_unknown_offset","explicit_utc_offset")

# Preset dictionary learned from a fixed training subset of public STAC scene
# descriptors. No observation coordinates, request IDs or water measurements.
SCENE_DICT_B85 = 'c-rlqZF8GQ635@)r$}jEu7&228F;67eK~JAaW>X%?cF*>5sV%7^mKsY%BAw%uLqEXWsqdAdMvG-N+JXU`uB7*Vt(qGncc=&?tB_fJ~`1Ojh)+Md^NevoN=7@hT-@s3-fNodc*ijJnXVwmcza<z3Szo9`!u8N0sOiEqZ4IB7-w_@jie(up=->iJ)%42qVO!G$1S((5(vw7axMx(ixooy>rwt+p6PtKIi!~^Luk;@ocZvtEKwmv-5xc6#UXZG#lo+=avkD*Y082U=%OaADRaS^Sb|j)Jeuko`l2TlabW%e=qI|THPJ2dgaxts9xpb?wNb<sPjudcz^oa$yvGiq5soGf3Om!#k>CC?fFG;{=R>FI{4S3{yr|1+@#4>5TzhyJR1&I_UCCh&aNlvXnu4WCTYk2)(NBk&XNpDPR7A3kH8_u{4Nn)>JEtVx%P#26x4|8{YZ#U2z+*!WpN%PS2g!d!8dUpreCAUXgbT|)EOmFI>{#2IrwqZ3#W<kRn+@Jd(mV#j3e`rS<R*0A?qc1Jj&L1q;SL!+j`6>{Sqd_@Y68f2S<&<n>d)JlWCmhNt^|LWRo#e;kV0GnU|pRvJ`sRIV!i<Vv8@f#9~V>wp6)gL>F6g+4DE0@OkmM^!fWc;^$W~hd;t5NWYpzd2kbt<1{Qn<_hjuFe#28h9+asec8DRzZNGNZwJPq5Gcig4Q^eYw5%dH4{9e$WB8czBH&@xC9+H00ad;bJ|_;5+~w@w#RZI@JQ>AB;r39j3ddQLCewT_{j3beSI3J0eZ^j#l`TziLOk)K;baE)+2l){!a3A+2<*Sfj5=;MlW~@(vr#<GD>vq&vi7P-uU{ZA`=Asf#Z?w179Sr(V9w1X{aVPY>ZqaEcsBY}=(+3=wo)if%R;4vQ2lp~XAwAa=^<IV##9_7>gS6-A$N-3rdcoz^Ur1VDsk^%I=L-n==;a=uhY^mr9@~la?>OgyXNgc8ORU;e}MF>viQmSi#I-JE*Hy#+2^ph*zbx`dZe^RKh6&=+B$RCgvXKj$29e{tlo5a`M+XRn4RX_EK2;VNm5!y97$Za_uf10|91ZCuf^wnN#a|7a(x|)!>hzpHkt3tX5%3IUox5%6(gC$wS)`1qFx||udJ|g1XGU31XYso@86+~7=?NC8See)Kk?YKs-tNHd%>D0&az~D6BJ)}aKQNQ?hyzhbL%bI^}F|IY_3M7=PAtuF@HMCGDQRafW~wlE5%t2kz$I(<7@(7ES<qy^KKXgrouo;$G;ATSq%H8VH8Jcc%7Te^xv7*C@}3U-0#JS=9A`O1~-@z<y#1>j<3b{?|=JNe*a|V>ub>{@9se&h9?O|sP0jsdxW#z*$Giq4G|4H0&^59MwB(AnVvsMY*{dvtF9h}mR~1_W<@D``DA_fyYHZ^Syf-_?9hX=<Tb6yXNM=B)#UTTlh14N#o@^pHTm-J<YRFPOY(6+g&iZ1Nrep~5K)C4`Okq>81uWt>rycw)ThwFla31y)~>Y1Dq1~Kv5GA{_QERmi&d<5>tk32m%dOAqf`sGfmO7J^3GU=w~<vq%k<+$TEW$x(25gPI>%HUlj`KB<F&Mc=yqDc*`sKMT0<*jBduUAJp!>CX@yd1g;ofuq)XSrieq(3`Rf)~;k4iiDm*w}awTOOu7DDZa4I>|c5sE3is@!tv3+}5#}!SXQpXi1_jv`}8Ev>iwc`q+Yq)|ld|WXZCfz(qGkBt4@aqRr@I)bdXU9a(t4YBQQ#&rWkXIYaCyFf#+F%wIO<4sOJMH7!vIDcDZ_@^>-o8y6u)6#<ZNTdH+q9wH`F9W01{Von*tDTWF`&8apL{sKI6pf~TbBB3ID?WyG^P-aL^UiLu_LtMuJoKKS=)84#W5<<VDOtY?^0g$110=y?YKfRW-tAs)e{xc*wRyf9%<~xK~_+P+W<8v*@9{;MeiD6taszq2m_)K{;~mtq98t{&{<?$dyNRAEp&H<Fg(}cas$JFcBnYnv_%_PhUYn+yB9FySeI@pyrkIKn|JGBhFSwN<fCAQelX0?3Q{kW*aS1UX%kjp1|_aq4>Qi+yngf6eNg5F1!ktW=bAWgWf{@|xWa{2Hc$rCjw@Z#j54-wN9!n~DNyPt<NWM27@U5%cu4+*UIR2#9cV~v`4^;mgt+_bh^mke0klf*WpZv=&|>}tvK5x|FEFjKn}30933mPkwtVFL3vBtw`4`yok@GLG<s;``V9U3Xe}Qa-o%{<_Bk=PtkmWy<{0jno!!Dzy$46YByN=1zmfln3U)=S`{rrn{9(&2Z*xUSz2Dd&c|AP2}JA#{DYjgfZODOLOUP!*1{0ph~DE~s0KdKWV*~a_}wFmhZ6p)3<7ubL-U}%HBpMSyrO#VfC_J!~u%SU^<4OwvRXbBuai>DtgvVC*9ntrhwDLCmD%5wTe^(>**K1(PVPs6JO6~69SqN$)oT7hhZWm<u0ja^!SYza24z?P3pE3oAw(+X_)$g~1mJ~FMqmT!etARA$aR-hVzPb-k+KNDJ^is=B#-=|$)DhKkcnJ1o-R+JuTrxi^ed!ZG3Pb+F}eK@UfeNjXwfw?M(YNiz}p}Z?vp~-G&g;x7VD`1QFFW&7xtpKe@8su)G6;!bMw1P8~(IPM`$>SPkw`k=RQaB8Fh6IFSX}E~yjBL#-S{l?AUa^RkzZ9>KYsa2SLYb_H4$KbHKK8V!phaGRY=vcBfoY9hUV&^0Hm|^zkIXBu<s<V7Z28E%0$V;ZufUdXg;yXOVTV_s8iCI%kmWxUUIE=f+GVon<as`m4u!{2s-JRpi_#<Qvs*NI?1fkC{p=Psw>~Pn0+0oC8ePUTYvvU#p}cRiTU0Z8?$zuTFycmT<Q01{yM;EhTd+sW#R<GZC=6a9VZ4Wwl)w}ht+R2uj*^<YFjm7-eg$&{*?M}5mIk$DdW%J@{57VxC>|zA?Z=Phbft5k1Fs&TbD%@+PwTz5pbcDM#Ryxp0^b-*u)>NVXsp7HdMs37M?Ds)u%jLeRM=6ExLSw>_2{dG;M;(|S_rlcxT}TWtA8Ghf+#a>At}@5m04oJJlqQL1gnLtc;wz{A!|MM!YKB2wU8#aK5DfP<rC&;m>@vNMn=&V$~zkYqIa=ch|>GBT1fRPIm|;K#6S8!+s>$v4<G*_&G-+xIio@~WK>W=cfD8$WNtVxAjyT%9d2tr1#^^3D8#;JDW5`#YSM}|tA%W8OjlM5xfdxYtA#vKJ_Ug_$Ee#QOxKV(?13Goh6GW|^;AlN!?rGHFP{S23cL9fsMc7`r@*!ZIiCVuK5jk*x_sPx3Uv9n`4s5#aq}tA<=e=oz&654J_W83==l`b@}CK-5MAiw!E%shazd{d;;$9w)P6q2sz(Y({IIRZURcGR=2JAf^)cf=BsVD%%40BHMKh~t3FVzlwW)TKPvLDj{)6G?Q<TmzRR`$@W)1?@PAi~nJFQ@P=lK*=H_-~g46WEW{)2h0yFx2qdPq<2ezpoO%~~NsXy&!j3P{9ZFg%1xVS`oxr=ZnZA#1WJHa4esvnlRJ%5JhL*j-xT)?kHMTIK%@dl19'
SCENE_DICT = zlib.decompress(base64.b85decode(SCENE_DICT_B85))
SCENE_DICT_SHA256 = 'e10f518b8a4ba232784e46dbe9e0a9dc5544ec0339c2ac9724f7d77ec621f86e'
assert hashlib.sha256(SCENE_DICT).hexdigest()==SCENE_DICT_SHA256

def codec_manifest():
    return {"format":42,"scene_codec":"zlib-dictionary-or-plain","scene_dictionary_sha256":SCENE_DICT_SHA256,
            "scene_dictionary_b85_zlib":SCENE_DICT_B85,"time_fields":list(TIME_FIELDS),"time_bases":list(TIME_BASES),
            "raw_bands":list(BANDS),"id_encoding":"canonical lowercase hex as bytes; otherwise unchanged text"}

def pack_scene(value):
    raw=json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(",",":"),
                   default=lambda v:v.isoformat()).encode()
    plain=zlib.compress(raw,3)
    compressor=zlib.compressobj(6,zlib.DEFLATED,zlib.MAX_WBITS,zdict=SCENE_DICT)
    packed=b"D2"+compressor.compress(raw)+compressor.flush()
    return packed if len(packed)<len(plain) else plain

def id_pack(value):
    if isinstance(value,str) and len(value)%2==0:
        try:
            raw=bytes.fromhex(value)
            if raw.hex()==value:return raw
        except ValueError:pass
    return value

def id_text(value):
    return value.hex() if isinstance(value,bytes) else value

def configure(db, native_id=None):
    db.create_function("id_text",1,id_text,deterministic=True)
    if native_id is not None:
        db.create_function("native_id",3,lambda k,r,c:None if r is None or c is None else native_id(k,r,c),deterministic=True)
    db.execute("PRAGMA foreign_keys=ON")
    return db

def json_pack(value):
    return zlib.compress(json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(",",":"),
                        default=lambda v:v.isoformat()).encode(),3)

def pack_relation(value):
    """Exact IEEE754 time offsets, binary product ID, variable length version list."""
    fields=set(TIME_FIELDS)|{"product_pair_id","time_basis","other_versions"}
    if set(value)!=fields:return json_pack(value)
    key=id_pack(value["product_pair_id"])
    basis=value["time_basis"]
    versions=value["other_versions"]
    if not isinstance(key,bytes) or len(key)!=12 or not isinstance(basis,str) or not isinstance(versions,list):
        return json_pack(value)
    mask=0;floats=[]
    for i,k in enumerate(TIME_FIELDS):
        v=value[k]
        if v is not None:
            if type(v) is not float:return json_pack(value)
            mask|=1<<i;floats.append(v)
    if basis in TIME_BASES:
        label=bytes([TIME_BASES.index(basis)])
    else:
        raw=basis.encode()
        if len(raw)>255:return json_pack(value)
        label=b'\xff'+bytes([len(raw)])+raw
    tail=b'' if not versions else json.dumps(versions,ensure_ascii=False,separators=(",",":")).encode()
    return b'R2'+key+bytes([mask])+label+struct.pack("<"+"d"*len(floats),*floats)+tail

def pack_raw(value):
    """Two 15-bit masks distinguish absent, known null and uint16 values.
    A lossless JSON fallback handles unusual future bands or out-of-range integers.
    """
    if any(k not in BANDS or (v is not None and (type(v) is not int or not 0<=v<=65535)) for k,v in value.items()):
        return json_pack(value)
    present=nonnull=0;values=[]
    for i,k in enumerate(BANDS):
        if k in value:
            present|=1<<i
            if value[k] is not None:
                nonnull|=1<<i;values.append(value[k])
    return b'P2'+struct.pack("<HH"+"H"*len(values),present,nonnull,*values)

def decode(value):
    if value.startswith(b"D2"):
        decompressor=zlib.decompressobj(zdict=SCENE_DICT)
        raw=decompressor.decompress(value[2:])+decompressor.flush()
        if not decompressor.eof or decompressor.unused_data or decompressor.unconsumed_tail:
            raise ValueError("Invalid dictionary scene payload")
        return json.loads(raw)
    if value.startswith(b'P2'):
        present,nonnull=struct.unpack_from("<HH",value,2)
        if (present>>len(BANDS) or nonnull&~present or len(value)!=6+2*nonnull.bit_count()):
            raise ValueError("Invalid pixel bitmap payload")
        nums=iter(struct.unpack_from("<"+"H"*nonnull.bit_count(),value,6))
        return {k:next(nums) if nonnull&(1<<i) else None for i,k in enumerate(BANDS) if present&(1<<i)}
    if value.startswith(b'R2'):
        key=value[2:14].hex();mask=value[14];tag=value[15];pos=16
        if mask>>len(TIME_FIELDS):raise ValueError("Invalid relation mask")
        if tag==255:
            size=value[pos];pos+=1
            basis=value[pos:pos+size].decode();pos+=size
        else:basis=TIME_BASES[tag]
        n=mask.bit_count()
        floats=iter(struct.unpack_from("<"+"d"*n,value,pos));pos+=8*n
        return {"product_pair_id":key,"time_basis":basis,
                **{k:next(floats) if mask&(1<<i) else None for i,k in enumerate(TIME_FIELDS)},
                "other_versions":json.loads(value[pos:]) if value[pos:] else []}
    return json.loads(zlib.decompress(value))

# These tables hold large descriptions in ordinary rowid B-trees, avoiding
# the ~1 KiB local payload threshold of WITHOUT ROWID index B-trees.
GRAPH_SCHEMA="""
CREATE TABLE IF NOT EXISTS scenes (
 scene_id INTEGER PRIMARY KEY, scene_key TEXT NOT NULL UNIQUE, descriptor BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS requests (
 request_id INTEGER PRIMARY KEY, record_key BLOB NOT NULL, lon REAL NOT NULL, lat REAL NOT NULL);
CREATE TABLE IF NOT EXISTS pair_data (
 pair_key BLOB PRIMARY KEY, batch_id INTEGER NOT NULL REFERENCES batches(batch_id),
 scene_id INTEGER NOT NULL REFERENCES scenes(scene_id),
 request_id INTEGER NOT NULL REFERENCES requests(request_id), relation BLOB NOT NULL) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS pairs_scene ON pair_data(scene_id,pair_key);
CREATE INDEX IF NOT EXISTS pairs_batch ON pair_data(batch_id,scene_id,pair_key);
CREATE VIEW IF NOT EXISTS pairs AS SELECT id_text(p.pair_key) AS pair_id,p.batch_id,s.scene_key,
 id_text(r.record_key) AS record_id,r.lon,r.lat,p.relation
 FROM pair_data p JOIN scenes s USING(scene_id) JOIN requests r USING(request_id);
CREATE TABLE IF NOT EXISTS prior_grids (
 scene_key TEXT PRIMARY KEY, grid BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS prior_pixel_data (
 scene_id INTEGER NOT NULL REFERENCES scenes(scene_id),row INTEGER NOT NULL,col INTEGER NOT NULL,raw BLOB NOT NULL,
 PRIMARY KEY(scene_id,row,col)) WITHOUT ROWID;
CREATE VIEW IF NOT EXISTS prior_values AS SELECT s.scene_key,p.row,p.col,p.raw
 FROM prior_pixel_data p JOIN scenes s USING(scene_id);
"""

SPARSE_SCHEMA="""
CREATE TABLE IF NOT EXISTS scene_results (
 scene_id INTEGER PRIMARY KEY,scene_key TEXT NOT NULL UNIQUE,descriptor BLOB NOT NULL,
 cell_count INTEGER NOT NULL,pair_count INTEGER NOT NULL,issue_count INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS pixel_data (
 scene_id INTEGER NOT NULL REFERENCES scene_results(scene_id),row INTEGER NOT NULL,col INTEGER NOT NULL,
 raw BLOB NOT NULL,PRIMARY KEY(scene_id,row,col)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS center_data (
 pair_key BLOB PRIMARY KEY,scene_id INTEGER NOT NULL REFERENCES scene_results(scene_id),
 row INTEGER,col INTEGER,CHECK((row IS NULL)=(col IS NULL))) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS centers_scene ON center_data(scene_id,pair_key);
CREATE VIEW IF NOT EXISTS sparse_pixels AS SELECT s.scene_key,p.row,p.col,
 native_id(s.scene_key,p.row,p.col) AS native_pixel_id,p.raw
 FROM pixel_data p JOIN scene_results s USING(scene_id);
CREATE VIEW IF NOT EXISTS pair_centers AS SELECT id_text(p.pair_key) AS pair_id,s.scene_key,p.row,p.col,
 native_id(s.scene_key,p.row,p.col) AS native_pixel_id
 FROM center_data p JOIN scene_results s USING(scene_id);
CREATE TABLE IF NOT EXISTS source_evidence (
 evidence_key BLOB PRIMARY KEY, evidence BLOB NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS gee_source_data (
 scene_id INTEGER NOT NULL REFERENCES scene_results(scene_id),band TEXT NOT NULL,
 block_row INTEGER NOT NULL,block_col INTEGER NOT NULL,evidence_key BLOB NOT NULL REFERENCES source_evidence(evidence_key),
 cells BLOB NOT NULL,PRIMARY KEY(scene_id,band,block_row,block_col,evidence_key)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS pending_gee_sources (
 scene_key TEXT NOT NULL,band TEXT NOT NULL,block_row INTEGER NOT NULL,block_col INTEGER NOT NULL,
 evidence_key BLOB NOT NULL REFERENCES source_evidence(evidence_key),cells BLOB NOT NULL,
 PRIMARY KEY(scene_key,band,block_row,block_col,evidence_key)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS pending_scenes (
 scene_key TEXT PRIMARY KEY,descriptor BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS pending_blocks (
 scene_key TEXT NOT NULL REFERENCES pending_scenes(scene_key),band TEXT NOT NULL,
 block_row INTEGER NOT NULL,block_col INTEGER NOT NULL,cells BLOB NOT NULL,
 PRIMARY KEY(scene_key,band,block_row,block_col)) WITHOUT ROWID;
"""

def writer_settings(db):
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    db.execute("PRAGMA wal_autocheckpoint=1024")
    db.execute("PRAGMA journal_size_limit=16777216")
    return db

class StorageReserveError(OSError):
    pass


def require_space(path,min_free_gib,estimated_bytes=0):
    free=shutil.disk_usage(path).free
    required=int(min_free_gib*1024**3)+max(0,int(estimated_bytes))
    if free<required:
        raise StorageReserveError(f"Storage guard: {free/1024**3:.2f} GiB free, need {required/1024**3:.2f} GiB before transaction")

def storage_metrics(data):
    data=Path(data)
    result={}
    for label,paths in (("graph",[data/"graph.sqlite"]),("catalog",[data/"catalog.sqlite"]),
                        ("frozen_pixels",[data/"pixels.sqlite"]),("sparse",list((data/"sparse").glob("pixels-*.sqlite"))),
                        ("writer",[data/"writer.sqlite"]),("dispatch",[data/"dispatch.sqlite"])):
        main=side=0
        for path in paths:
            for suffix in ("","-wal","-shm","-journal"):
                try:size=Path(str(path)+suffix).stat().st_size
                except FileNotFoundError:continue
                if suffix:side+=size
                else:main+=size
        result[label]={"main_bytes":main,"transaction_bytes":side}
    result["sqlite_total_bytes"]=sum(v["main_bytes"]+v["transaction_bytes"] for v in result.values())
    result["free_bytes"]=shutil.disk_usage(data).free
    return result
''')

# ===== reliability_v41 =====
_load_embedded_module('reliability_v41', r'''"""V4.1 reliability helpers. All checks are local unless the caller invokes a raster backend."""
from collections import Counter, defaultdict
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import local, Event, Thread, Lock
from time import perf_counter
import json
import os
import shutil
import sqlite3

import pyarrow.parquet as pq
import landsat_mpc_pipeline as mpc
from schedule_v3 import digest
from storage_v42 import id_pack,id_text,storage_metrics,require_space
from landsat_mpc_optimized_io import RasterAccess, geometry, timed, BandFailure

STATES = {"complete", "partial", "retryable_failed", "permanent_failed"}

def disk_bytes(path):
    return sum(p.stat().st_size for p in (path, Path(str(path)+"-wal"),
               Path(str(path)+"-shm"), Path(str(path)+"-journal")) if p.is_file())

def source_stamp(path):
    """Detect ordinary mutations during a MANUAL handoff, not a cross-version lock."""
    p=Path(path)
    result={}
    for suffix in ("","-wal","-journal"):
        f=Path(str(p)+suffix)
        if f.exists():
            stat=f.stat()
            result[suffix]={"size":stat.st_size,"mtime_ns":stat.st_mtime_ns}
    return result

def cross_queue_scan(data,planned,specs,pilot,min_free_gib):
    """Disk-backed exact cross-queue ID comparison; do not discard either input silently."""
    signature=digest({"sources":specs,"pilot_rows":pilot,"policy":"reject_cross_queue_v42"})
    marker=data/"cross_queue_ids.json"
    if marker.exists():
        result=json.loads(marker.read_text(encoding="utf-8"))
        if result.get("signature")!=signature or result.get("conflicts")!=0:
            raise ValueError("Cross-queue ID scan contract differs")
        return result
    counts=Counter()
    with TemporaryDirectory(prefix="cross-queue-",dir=data) as tmp:
        with closing(sqlite3.connect(Path(tmp)/"ids.sqlite")) as db:
            db.execute("PRAGMA journal_mode=DELETE")
            db.execute("CREATE TABLE ids(id BLOB PRIMARY KEY) WITHOUT ROWID")
            db.execute("CREATE TEMP TABLE chunk(id BLOB PRIMARY KEY) WITHOUT ROWID")
            for q,files in planned.items():
                remaining=pilot
                for number,(path,detail) in enumerate(files,1):
                    if remaining==0:break
                    if shutil.disk_usage(data).free < min_free_gib*1024**3:
                        raise OSError("Disk reserve reached during cross-queue scan")
                    with closing(pq.ParquetFile(path)) as pf:
                        for batch in pf.iter_batches(batch_size=32768,columns=["record_id"]):
                            ids=batch.column(0).to_pylist()
                            if remaining is not None:
                                ids=ids[:remaining];remaining-=len(ids)
                            valid=[(id_pack(v),) for v in ids if isinstance(v,str) and v.strip()]
                            require_space(data,min_free_gib,4*1024**2+len(valid)*128)
                            counts[q]+=len(ids)
                            with db:
                                if q=="ph_alk":
                                    db.executemany("INSERT OR IGNORE INTO ids VALUES (?)",valid)
                                else:
                                    db.execute("DELETE FROM chunk")
                                    db.executemany("INSERT OR IGNORE INTO chunk VALUES (?)",valid)
                                    collision=db.execute("SELECT chunk.id FROM chunk CROSS JOIN ids WHERE ids.id=chunk.id LIMIT 10").fetchall()
                                    if collision:
                                        raise ValueError(f"Cross-queue request ID collision; resolve upstream: {[id_text(x[0]) for x in collision]}")
                            if remaining==0:break
                    if number==1 or number%25==0:
                        mpc.progress("V4.1 IDs",f"{q} files {number}/{len(files)}, rows {counts[q]}")
    expected={q:sum(d["rows"] for _,d in files) if pilot is None else pilot for q,files in planned.items()}
    if any(counts[q]!=n for q,n in expected.items()):
        raise ValueError("Cross-queue scan row count differs from contract")
    result={"signature":signature,"conflicts":0,"rows":dict(counts)}
    mpc.save_json(marker,result)
    return result

def progress_plan(db,args,queue,expected,initial_rows,new_rows,new_pairs,start,initial_graph_bytes):
    elapsed=max(perf_counter()-start,0.001)
    rows=initial_rows+new_rows
    speed=new_rows/elapsed
    graph=Path(args.output)/"graph.sqlite"
    size=disk_bytes(graph)
    # This is a conditional projection, not an exact forecast. Shared scene metadata
    # and spatial density change over time.
    logical=db.execute("PRAGMA page_count").fetchone()[0]*db.execute("PRAGMA page_size").fetchone()[0]
    global_rows=db.execute("SELECT coalesce(sum(input_rows),0) FROM batches").fetchone()[0]
    global_total=getattr(args,"plan_total_rows",expected)
    growth=max(0,logical-initial_graph_bytes)
    projected=logical+max(0,global_total-global_rows)*growth/max(new_rows,1)
    result={"queue":queue,"queue_rows":rows,"queue_total":expected,
            "new_rows":new_rows,"new_pairs":new_pairs,"rows_per_second":round(speed,2),
            "queue_eta_seconds":round((expected-rows)/speed) if speed else None,
            "global_rows":global_rows,"global_total":global_total,
            "conditional_global_eta_seconds":round((global_total-global_rows)/speed) if speed else None,
            "graph_bytes_including_wal":size,"graph_logical_bytes":logical,"storage":storage_metrics(args.output),
            "free_bytes":shutil.disk_usage(args.output).free,
            "conditional_final_graph_bytes":round(projected),
            "incremental_graph_bytes_per_request":round(growth/max(new_rows,1),2),
            "projection_warning":"Conditional on measured growth this invocation; excludes sparse data, catalog and compatible exports."}
    mpc.save_json(Path(args.output)/"plan_live.json",result)
    mpc.progress("V4.1 plan",mpc.json_text(result))

def scene_state(reference,values,bands,issues):
    required=set(bands)
    missing=Counter()
    for raw in values.values():
        if not set(raw)<=required:
            raise ValueError("Unexpected band key in sparse cell")
        missing.update(required-set(raw))
    if reference is None:
        return ("retryable_failed" if any(e.get("retryable") for e in issues.values()) else "permanent_failed"),None
    for band in missing:
        if band not in issues:
            raise ValueError(f"Missing {band} without an explicit issue")
    known=sum(len(raw) for raw in values.values())
    if not missing:
        return "complete",{}
    if known:
        return "partial",dict(missing)
    return ("retryable_failed" if any(issues[b].get("retryable") for b in missing) else "permanent_failed"),dict(missing)

def should_attempt(result,max_attempts,include_permanent=False):
    if result is None:return True
    if result["status"]=="complete":return False
    if result["attempts"]>=max_attempts:return False
    return include_permanent or any(e.get("retryable") for e in result["issues"].values())

def memory_estimate(pair_count,band_count,size):
    """Conservative heuristic for Python dictionaries, coordinates, journals and compression."""
    cells=pair_count*size**2
    return 4*1024**2+pair_count*512+cells*(512+band_count*128)*2

class StallWatchdog:
    """Watch even while ThreadPoolExecutor waits after a worker raises.
    No unsafe thread cancellation; only this explicitly launched V4.1 run exits.
    """
    def __init__(self,seconds,scene_seconds=0):
        self.seconds=seconds
        self.scene_seconds=scene_seconds
        self.active={}
        self.stop=Event()
        self.lock=Lock()
        self.last=perf_counter()
        self.worker=None

    def start_scene(self,key):
        with self.lock:self.active[key]=perf_counter()

    def finish_scene(self,key):
        with self.lock:
            self.active.pop(key,None)
            self.last=perf_counter()

    def touch(self,key=None):
        with self.lock:
            now=perf_counter()
            self.last=now
            if key in self.active:self.active[key]=now

    def stalled_scenes(self,seconds):
        with self.lock:
            now=perf_counter()
            return {key:round(now-started,1) for key,started in self.active.items()
                    if now-started>=seconds}

    def __enter__(self):
        if self.seconds or self.scene_seconds:
            self.worker=Thread(target=self.run,name="v41-watchdog",daemon=True)
            self.worker.start()
        return self

    def run(self):
        interval=min((x for x in (self.seconds,self.scene_seconds) if x),default=5)
        while not self.stop.wait(min(5,max(0.1,interval/4))):
            with self.lock:elapsed=perf_counter()-self.last
            stalled=self.stalled_scenes(self.scene_seconds) if self.scene_seconds else {}
            if stalled:
                mpc.progress("V4.1.1 scene watchdog",mpc.json_text({"stalled_scenes":stalled,
                    "action":"exit only this V4.1.1 process; resume committed checkpoints","exit_code":76}))
                os._exit(76)
            if self.seconds and elapsed>=self.seconds:
                mpc.progress("V4.1 watchdog",f"No checkpoint or scene progress for {elapsed:.1f}s; exit 75, resume from committed transactions.")
                os._exit(75)

    def __exit__(self,*exc):
        self.stop.set()
        if self.worker is not None:self.worker.join()


class CheckpointRaster(RasterAccess):
    """MPC backend implementing the same get_grid/band interface as V4.

    A future GEE backend must implement the same verified-grid and explicit-null
    contract; no GEE calls are made by this class.
    """
    def __init__(self,args):
        super().__init__(args)
        self.checkpoint_local=local()

    @contextmanager
    def checkpoint(self,callback):
        if getattr(self.checkpoint_local,"callback",None) is not None:
            raise RuntimeError("Nested block checkpoints")
        self.checkpoint_local.callback=callback
        try:yield
        finally:self.checkpoint_local.callback=None

    def block_done(self,grid,band,cells,delta):
        callback=getattr(self.checkpoint_local,"callback",None)
        if callback is not None:
            callback(grid,band,{cell:{band:delta[cell][band]} for cell in cells})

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
                self.block_done(grid, band, cells, delta)
            return grid


def content_hash_update(h,record):
    h.update(encode_for_hash(record));h.update(b"\n")

def encode_for_hash(record):
    return mpc.json_text(record).encode("utf-8")

def audit_sparse(graph,store,*,deep=True,geometry_chunk=4096):
    """Read-only consistency audit. Manifest identity includes all published revisions."""
    from graph_v4 import open_graph,decode,get_meta
    from extract_v4 import open_shard,shard_path,native_id
    counts=Counter()
    identity=sha256()
    shards={}
    with closing(open_graph(graph,True)) as g:
        if not get_meta(g,"sealed"):
            raise RuntimeError("Cannot audit unsealed graph")
        if g.execute("PRAGMA quick_check").fetchall()!=[("ok",)] or g.execute("PRAGMA foreign_key_check").fetchone():
            raise ValueError("Graph integrity check failed")
        total=g.execute("SELECT count(*) FROM scenes").fetchone()[0]
        for path in sorted(store.glob("pixels-*.sqlite")):
            shard_identity=sha256();before=counts.copy()
            with closing(open_shard(path,True)) as db:
                if db.execute("PRAGMA quick_check").fetchall()!=[("ok",)] or db.execute("PRAGMA foreign_key_check").fetchone():
                    raise ValueError(f"Shard integrity failed: {path}")
                with closing(db.execute("SELECT scene_key,descriptor,cell_count,pair_count,issue_count FROM scene_results ORDER BY scene_key")) as cursor:
                    for key,blob,n,p,issues in cursor:
                        result=decode(blob)
                        if (shard_path(store,key)!=path or result.get("status") not in STATES
                                or type(result.get("attempts")) is not int or result["attempts"]<1
                                or result.get("backend") not in ("mpc","gee")):
                            raise ValueError(f"Invalid scene state or shard: {key}")
                        descriptor=g.execute("SELECT descriptor FROM scenes WHERE scene_key=?",(key,)).fetchone()
                        if descriptor is None:raise ValueError(f"Foreign scene: {key}")
                        expected=g.execute("SELECT count(*) FROM pairs WHERE scene_key=?",(key,)).fetchone()[0]
                        if p!=expected or issues!=len(result["issues"]):
                            raise ValueError(f"Scene count/issue discrepancy: {key}")
                        if db.execute("SELECT count(*) FROM sparse_pixels WHERE scene_key=?",(key,)).fetchone()[0]!=n or db.execute("SELECT count(*) FROM pair_centers WHERE scene_key=?",(key,)).fetchone()[0]!=p:
                            raise ValueError(f"Shard count mismatch: {key}")
                        if deep:
                            from landsat_mpc_scene_reuse import unpack_grid
                            grid=unpack_grid(result["grid"]) if result["grid"] else None
                            bands=set(decode(descriptor[0])["assets"])
                            actual_missing=Counter()
                            known=0
                            cells=set();content=sha256();raw_by_cell={}
                            with closing(db.execute("SELECT row,col,native_pixel_id,raw FROM sparse_pixels WHERE scene_key=? ORDER BY row,col",(key,))) as rows:
                                for r,c,nid,raw in rows:
                                    values=decode(raw)
                                    if nid!=native_id(key,r,c) or not set(values)<=bands or any(v is not None and type(v) is not int for v in values.values()):
                                        raise ValueError(f"Invalid sparse pixel: {key}/{r}/{c}")
                                    cells.add((r,c));raw_by_cell[r,c]=values;known+=len(values);actual_missing.update(bands-set(values))
                                    content_hash_update(content,[r,c,nid,values])
                            demand=set()
                            with closing(db.execute("SELECT id_text(p.pair_key),p.row,p.col,native_id(s.scene_key,p.row,p.col) FROM scene_results s JOIN center_data p USING(scene_id) WHERE s.scene_key=? ORDER BY p.pair_key",(key,))) as links, closing(g.execute("SELECT id_text(p.pair_key),r.lon,r.lat FROM scenes s JOIN pair_data p USING(scene_id) JOIN requests r USING(request_id) WHERE s.scene_key=? ORDER BY p.pair_key",(key,))) as pairs:
                                def verified_links():
                                    while expected_rows:=pairs.fetchmany(geometry_chunk):
                                        if grid is not None:
                                            from rasterio.warp import transform
                                            xs,ys=transform("EPSG:4326",grid.crs,[a[1] for a in expected_rows],[a[2] for a in expected_rows])
                                            expected_centers=[grid.index(x,y) for x,y in zip(xs,ys)]
                                        else:
                                            expected_centers=[(None,None)]*len(expected_rows)
                                        actual=links.fetchmany(len(expected_rows))
                                        for link,(pid,_,_),center in zip(actual,expected_rows,expected_centers,strict=True):
                                            if link[0]!=pid or tuple(link[1:3])!=center:
                                                raise ValueError(f"Original coordinate / native center mismatch: {pid}")
                                            yield link,pid
                                    if links.fetchone() is not None:raise ValueError("Unexpected extra pair center")
                                for (pid,r,c,nid),expected_id in verified_links():
                                    if pid!=expected_id:raise ValueError(f"Pair center identity mismatch: {pid}")
                                    content_hash_update(content,[pid,r,c,nid])
                                    if grid is None:
                                        if (r,c,nid)!=(None,None,None):raise ValueError("Unresolved center has coordinates")
                                    else:
                                        if r is None or c is None or nid!=native_id(key,r,c):raise ValueError("Invalid center")
                                        radius=result["neighborhood_size"]//2
                                        demand.update((r+dy,c+dx) for dy in range(-radius,radius+1) for dx in range(-radius,radius+1))
                            if demand!=cells:raise ValueError(f"Scene native coverage differs: {key}")
                            from extract_v4 import verify_sources
                            sid=db.execute("SELECT scene_id FROM scene_results WHERE scene_key=?",(key,)).fetchone()[0]
                            source_hash,source_count=verify_sources(db,sid,raw_by_cell)
                            if source_hash!=result.get("source_sha256") or source_count!=result.get("gee_band_cells"):
                                raise ValueError(f"Source attribution checksum differs: {key}")
                            if content.hexdigest()!=result.get("content_sha256"):
                                raise ValueError(f"Scene content checksum differs: {key}")
                            if (dict(actual_missing) if grid else None)!=result["missing_band_cells"]:
                                raise ValueError(f"Missing band counts disagree: {key}")
                            if grid is None:
                                if n or known:raise ValueError("Unresolved scene contains native values")
                                expected_status="retryable_failed" if any(e.get("retryable") for e in result["issues"].values()) else "permanent_failed"
                            elif not actual_missing:
                                expected_status="complete"
                            elif known:
                                expected_status="partial"
                            else:
                                expected_status="retryable_failed" if any(e.get("retryable") for e in result["issues"].values()) else "permanent_failed"
                            if result["status"]!=expected_status:
                                raise ValueError(f"False scene state: {key}")
                            if grid is not None and set(actual_missing)!=set(result["issues"]):
                                raise ValueError("Unexplained or obsolete missing band issue")
                            counts["spatially_verified_centers"]+=p if grid is not None else 0
                            counts["known_band_cells"]+=known
                            counts["missing_band_cells"]+=sum(actual_missing.values())
                        counts[result["status"]]+=1
                        counts["cells"]+=n;counts["pairs"]+=p
                        identity.update(key.encode());identity.update(blob)
                        shard_identity.update(key.encode());shard_identity.update(blob)
                counts["pending_scenes"]+=db.execute("SELECT count(*) FROM pending_scenes").fetchone()[0]
            shards[path.name]={"revision":shard_identity.hexdigest(),
                               "counts":dict(counts-before),"physical_bytes":disk_bytes(path)}
    processed=sum(counts[s] for s in STATES)
    if processed>total:raise ValueError("More published scenes than graph scenes")
    return {"total_scenes":total,"processed_scenes":processed,"unprocessed_scenes":total-processed,
            "counts":dict(counts),"all_processed":processed==total,
            "all_complete":counts["complete"]==total,"revision":identity.hexdigest(),
            "deep":deep,"shards":shards}
''')

# ===== graph_v4 =====
_load_embedded_module('graph_v4', r'''"""V4 global candidate graph. No raster reads in this module."""
from collections import defaultdict
from contextlib import closing
from datetime import datetime
from pathlib import Path
import shutil
from time import perf_counter
import json
import sqlite3
import zlib

import pyarrow as pa
import pyarrow.parquet as pq
import landsat_mpc_pipeline as mpc
import landsat_mpc_optimized as v2
import landsat_mpc_scene_reuse as reuse
from schedule_v3 import SourceReader, batches, digest, plan_virtual
from reliability_v41 import progress_plan
from storage_v42 import configure,writer_settings,GRAPH_SCHEMA,id_pack,pack_relation,pack_raw,pack_scene,codec_manifest,decode,require_space

# Per-pair fields must not be folded into the shared scene descriptor.
PAIR_FIELDS = {"pair_id", "record_id", "product_pair_id", "other_versions",
               "time_basis", "time_diff_hours", "abs_time_diff_hours",
               "earliest_possible_delta_hours", "latest_possible_delta_hours"}
POST_FIELDS = {"grid_crs", "grid_transform", "bands", "unaligned_bands"}
QUEUES = ("ph_alk", "other_only")


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def encode(value):
    return zlib.compress(json.dumps(value, ensure_ascii=False, sort_keys=True,
                                    separators=(",", ":"), default=lambda v: v.isoformat()).encode(), 3)


def pack_table(table):
    if table is None:
        return None
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema, options=pa.ipc.IpcWriteOptions(compression="zstd")) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()


def unpack_table(blob):
    if blob is None:
        return None
    with pa.ipc.open_stream(pa.py_buffer(blob)) as reader:
        return reader.read_all()


def open_graph(path, readonly=False):
    db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=30) if readonly else sqlite3.connect(path, timeout=30)
    configure(db)
    version=db.execute("PRAGMA user_version").fetchone()[0]
    if version!=42 and (readonly or db.execute("SELECT 1 FROM sqlite_master WHERE type='table' LIMIT 1").fetchone()):
        db.close();raise ValueError("Not a V4.2 compact graph")
    if version==42:
        saved=db.execute("SELECT value FROM meta WHERE key='storage_codec'").fetchone()
        if not saved or json.loads(saved[0])!=codec_manifest():
            db.close();raise ValueError("V4.2 storage codec identity differs")
    if readonly:
        db.execute("PRAGMA query_only=ON")
        return db
    writer_settings(db)
    if version==42:return db
    try:
        db.executescript("""BEGIN IMMEDIATE;
      CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY,value TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS batches (
        batch_id INTEGER PRIMARY KEY, queue TEXT NOT NULL, name TEXT NOT NULL,
        locator BLOB NOT NULL, source_refs BLOB, observations BLOB NOT NULL, anomalies BLOB,
        input_rows INTEGER NOT NULL, pair_count INTEGER NOT NULL,
        UNIQUE(queue,name));
    """+GRAPH_SCHEMA)
        db.execute("INSERT INTO meta VALUES (?,?)",("storage_codec",mpc.json_text(codec_manifest())))
        db.execute("PRAGMA user_version=42")
        db.commit()
    except BaseException:
        db.close()
        raise
    return db


def set_meta(db, key, value):
    db.execute("INSERT INTO meta VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
               (key, mpc.json_text(value)))


def get_meta(db, key):
    row = db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
    return json.loads(row[0]) if row else None


def insert_equal(db, table, key, payload):
    # Only internal constant table names are passed here.
    column = "descriptor" if table == "scenes" else "grid"
    old = db.execute(f"SELECT {column} FROM {table} WHERE scene_key=?", (key,)).fetchone()
    if old is None:
        db.execute(f"INSERT INTO {table}(scene_key,{column}) VALUES (?,?)", (key, pack_scene(payload) if table=="scenes" else encode(payload)))
    elif decode(old[0]) != decode(encode(payload)):
        raise ValueError(f"Conflicting scene identity or grid: {key}")


def scene_descriptor(pair, assets):
    static = {k: v for k, v in pair.items() if k not in PAIR_FIELDS | POST_FIELDS}
    return {"pair": static, "assets": assets,
            "initial_bands": pair["bands"], "initial_grid_crs": pair["grid_crs"],
            "initial_grid_transform": pair["grid_transform"]}


def recover_pair(descriptor, relation):
    p = dict(descriptor["pair"], **relation)
    p["acquisition_utc"] = datetime.fromisoformat(p["acquisition_utc"])
    p.update(grid_crs=descriptor["initial_grid_crs"], grid_transform=descriptor["initial_grid_transform"],
             bands=descriptor["initial_bands"], unaligned_bands=[])
    return p


def history_inventory(root, queue, specs, science):
    """Freeze existing V2 and V3.2 published results. No production files are altered."""
    old = root / ("mpc_hourly_ph_alk_v2" if queue == "ph_alk" else "mpc_hourly_other_v2")
    v32 = root / "mpc_v3" / "data_v32" / queue
    history = {}
    old_rows = []
    for base, is_virtual in ((old, False), (v32, True)):
        if not (base / "run.json").exists():
            continue
        marker = read_json(base / "run.json")
        old_science = marker["settings"]["science"] if is_virtual else marker["settings"]
        for k, v in science.items():
            if k not in {"index", "source_files"} and old_science.get(k) != v:
                raise ValueError(f"Previous science settings differ: {base}/{k}")
        if old_science["source_files"] != specs:
            raise ValueError(f"Previous inputs differ: {base}")
        for path in sorted((base / "batches").glob("batch_*")):
            if not path.is_dir():
                continue
            m = v2.verify_optimized_batch(path, marker["run_id"])
            if path.name in history:
                raise ValueError("Historical batch identity collision.")
            history[path.name] = {"path": str(path), "run_id": marker["run_id"],
                                  "manifest_sha256": mpc.file_sha256(path / "run_manifest.json"),
                                  "source": m["source"], "pairs": m["rows"]["candidate_scenes"]}
            if not is_virtual:
                old_rows.append(path.name)
    ledger = root / ("mpc_hourly_ph_alk" if queue == "ph_alk" else "mpc_hourly_other") / "failed_scenes.jsonl"
    legacy = None
    if ledger.is_file():
        legacy = {"path": str(ledger), "sha256": mpc.file_sha256(ledger)}
    schedule = None
    if (v32 / "schedule.sqlite").is_file() and (v32 / "migration.json").is_file():
        marker = read_json(v32 / "run.json")
        migration = read_json(v32 / "migration.json")
        if marker["settings"]["migration_sha256"] != digest(migration):
            raise ValueError("V3.2 migration identity mismatch.")
        inherited = migration["inherited"]
        if {Path(e["path"]).name for e in inherited} != set(old_rows):
            raise ValueError("V3.2 inherited batch inventory differs from V2.")
        for e in inherited:
            if history[Path(e["path"]).name]["manifest_sha256"] != e["manifest_sha256"]:
                raise ValueError("Inherited manifest changed.")
        path = v32 / "schedule.sqlite"
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=30)) as db:
            values = dict(db.execute("SELECT key,value FROM meta"))
            if values.get("complete") is not None:
                expected = sum(x["rows"] for x in specs) - sum(e["input_rows"] for e in inherited)
                if (values["signature"] != digest(marker["settings"]) or int(values["complete"]) != expected
                        or db.execute("SELECT count(*),sum(rows) FROM done_files").fetchone()
                        != (len(specs),expected)):
                    raise ValueError("V3.2 completed schedule identity/coverage mismatch.")
                spans=defaultdict(list)
                for entry in inherited:
                    f,first,count=entry["file_no"],entry["first_row"],entry["input_rows"]
                    if not 1<=f<=len(specs) or count<1 or first<1 or first+count-1>specs[f-1]["rows"]:
                        raise ValueError("Invalid inherited source interval.")
                    spans[f].append((first,first+count))
                actual={f:(n,lo,hi) for f,n,lo,hi in db.execute(
                    "SELECT file_no,count(*),min(row_no),max(row_no) FROM refs GROUP BY file_no")}
                if set(actual)-set(range(1,len(specs)+1)):
                    raise ValueError("Unexpected inherited schedule source.")
                for f,spec in enumerate(specs,1):
                    ranges=sorted(spans[f])
                    if any(a[1]>b[0] for a,b in zip(ranges,ranges[1:])):
                        raise ValueError("Overlapping inherited source ranges.")
                    count=spec["rows"]-sum(hi-lo for lo,hi in ranges)
                    n,lo,hi=actual.get(f,(0,None,None))
                    if n!=count or (n and not 1<=lo<=hi<=spec["rows"]):
                        raise ValueError("Inherited schedule coverage differs from original source.")
                    for lo,hi in ranges:
                        if db.execute("SELECT 1 FROM refs WHERE file_no=? AND row_no>=? AND row_no<? LIMIT 1",(f,lo,hi)).fetchone():
                            raise ValueError("Inherited schedule overlaps a published batch.")
                schedule = {"path": str(path), "signature":values["signature"], "rows":expected,
                            "inherited":inherited}
    if any(name not in old_rows for name in history) and schedule is None:
        raise RuntimeError("Published V3.2 batches require their completed source schedule.")
    return {"history":history, "schedule":schedule, "legacy_failure_ledger":legacy}


def input_batches(planned, args, inventory):
    """Reuse V3.2's existing virtual schedule, or fall back to original contiguous batches."""
    old = inventory["history"]
    schedule = inventory["schedule"]
    reader = SourceReader(planned, args.input_cache_mb)
    if schedule:
        # V2 completed rows are intentionally re-planned against the inherited catalog,
        # so legacy missing candidate pairs are not silently excluded.
        for entry in schedule["inherited"]:
            f, first, count = entry["file_no"], entry["first_row"], entry["input_rows"]
            name = Path(entry["path"]).name
            locator = old[name]["source"]
            yield name, locator, lambda f=f,first=first,count=count: reader.load(f).slice(first-1,count), None
        path = Path(schedule["path"])
        with closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=30)) as db:
            values = dict(db.execute("SELECT key,value FROM meta"))
            if values.get("signature") != schedule["signature"] or int(values.get("complete",-1)) != schedule["rows"]:
                raise ValueError("Inherited schedule changed.")
            for name, refs, locator in batches(db,args.batch_size):
                locator["original_refs"] = [list(r) for r in refs]
                yield name, locator, lambda refs=refs:reader.gather(refs), refs
    else:
        remaining=inventory.get("pilot_rows")
        for f,(path,detail) in enumerate(planned,1):
            for first in range(1,detail["rows"]+1,args.batch_size):
                if remaining==0:
                    return
                count=min(args.batch_size,detail["rows"]-first+1)
                if remaining is not None:
                    count=min(count,remaining)
                    remaining-=count
                name=f"batch_{f:06d}_{(first-1)//args.batch_size+1:06d}"
                locator={**detail,"first_row":first,"input_rows":count}
                yield name,locator,lambda f=f,first=first,count=count:reader.load(f).slice(first-1,count),None


def inherit_values(db, batch, history, pair_keys):
    if history is None:
        return
    path = Path(history["path"])
    if mpc.file_sha256(path / "run_manifest.json") != history["manifest_sha256"]:
        raise ValueError(f"Historical manifest changed: {path}")
    manifest = v2.verify_optimized_batch(path,history["run_id"])
    if manifest["source"] != batch.manifest["source"]:
        raise ValueError(f"Historical locator differs: {path}")
    old_pairs = pq.read_table(path / "candidate_scenes.parquet").to_pylist()
    new_pairs = {p["pair_id"]:p for p in batch.pairs}
    if len({p["pair_id"] for p in old_pairs}) != len(old_pairs):
        raise ValueError("Duplicate historical pair ID.")
    identity = ("record_id","asset_id","product_id","product_generated",
                "processing_version","image_properties_json","acquisition_utc")
    for p in old_pairs:
        fresh = new_pairs.get(p["pair_id"])
        if fresh is None or any(p[k] != fresh[k] for k in identity):
            raise ValueError(f"Historical product no longer resolves identically: {p['pair_id']}")
        if p["grid_crs"] is not None and p["grid_transform"] is not None:
            insert_equal(db,"prior_grids",pair_keys[p["pair_id"]],
                         {"crs":p["grid_crs"],"transform":p["grid_transform"]})
    # Only non-null original DN/QA are conclusive. Null in old outputs may be a
    # failed read, a genuine mask, or absent band; never mark it successful here.
    old_ids={p["pair_id"] for p in old_pairs}
    scene_ids={key:db.execute("SELECT scene_id FROM scenes WHERE scene_key=?",(key,)).fetchone()[0]
               for key in set(pair_keys.values())}
    columns=["pair_id","row","col",*v2.RAW_COLUMNS.values()]
    with closing(pq.ParquetFile(path/"native_pixels.parquet")) as pf:
        for arrow in pf.iter_batches(batch_size=8192,columns=columns):
            for row in arrow.to_pylist():
                if row["pair_id"] not in old_ids:
                    raise ValueError("Historical pixel lacks candidate pair.")
                if row["row"] is None or row["col"] is None:
                    continue
                raw={b:row[c] for b,c in v2.RAW_COLUMNS.items() if row[c] is not None}
                if not raw:
                    continue
                key=(scene_ids[pair_keys[row["pair_id"]]],row["row"],row["col"])
                stored=db.execute("SELECT raw FROM prior_pixel_data WHERE scene_id=? AND row=? AND col=?",key).fetchone()
                merged=decode(stored[0]) if stored else {}
                for band,value in raw.items():
                    if merged.setdefault(band,value)!=value:
                        raise ValueError(f"Historical DN conflict: {key}/{band}")
                db.execute("INSERT OR REPLACE INTO prior_pixel_data VALUES (?,?,?,?)",(*key,pack_raw(merged)))


def commit_batch(db, queue, name, locator, batch, history, source_refs=None):
    """Commit candidate graph and original observation payload together."""
    refs=locator.get("original_refs") if source_refs is None else source_refs
    if refs is None or len(refs)!=locator["input_rows"]:
        raise ValueError("Full original input row mapping is required.")
    observations=mpc.observations_with_status(batch.table,batch.records)
    record_by_id={r["record_id"]:r for r in batch.records}
    pair_keys={}
    asset_keys={}
    request_keys={}
    with db:
        batch_id=db.execute("INSERT INTO batches(queue,name,locator,source_refs,observations,anomalies,input_rows,pair_count) VALUES (?,?,?,?,?,?,?,?)",
            (queue,name,encode(locator),encode(source_refs) if source_refs is not None else None,
             pack_table(observations),pack_table(batch.anomalies),locator["input_rows"],len(batch.pairs))).lastrowid
        for pair in batch.pairs:
            asset=pair["asset_id"]
            if asset not in asset_keys:
                assets=batch.assets[asset]
                key=reuse.scene_key(pair,assets)
                descriptor=scene_descriptor(pair,assets)
                insert_equal(db,"scenes",key,descriptor)
                scene_id=db.execute("SELECT scene_id FROM scenes WHERE scene_key=?",(key,)).fetchone()[0]
                asset_keys[asset]=(key,scene_id)
            key,scene_id=asset_keys[asset]
            if pair["pair_id"] in pair_keys:
                raise ValueError("Duplicate candidate pair within batch.")
            pair_keys[pair["pair_id"]]=key
            rid=pair["record_id"]
            if rid not in request_keys:
                row=record_by_id[rid]
                request_keys[rid]=db.execute("INSERT INTO requests(record_key,lon,lat) VALUES (?,?,?)",
                    (id_pack(rid),row["longitude"],row["latitude"])).lastrowid
            relation={k:pair[k] for k in PAIR_FIELDS if k not in {"pair_id","record_id"}}
            db.execute("INSERT INTO pair_data VALUES (?,?,?,?,?)",
                (id_pack(pair["pair_id"]),batch_id,scene_id,request_keys[rid],pack_relation(relation)))
        inherit_values(db,batch,history,pair_keys)


def plan_queue(db, queue, planned, duplicates, args, catalog, inventory, run_id, max_batches=None):
    fresh=0
    seen=set()
    started=perf_counter()
    expected_rows=sum(d["rows"] for _,d in planned)
    if inventory.get("pilot_rows") is not None:expected_rows=min(expected_rows,inventory["pilot_rows"])
    initial_rows=db.execute("SELECT coalesce(sum(input_rows),0) FROM batches WHERE queue=?",(queue,)).fetchone()[0]
    new_rows=new_pairs=0
    initial_graph_bytes=db.execute("PRAGMA page_count").fetchone()[0]*db.execute("PRAGMA page_size").fetchone()[0]
    ledger=inventory.get("legacy_failure_ledger")
    file_numbers={detail["file"]:f for f,(_,detail) in enumerate(planned,1)}
    if ledger and mpc.file_sha256(Path(ledger["path"]))!=ledger["sha256"]:
        raise ValueError("Historical failure ledger changed.")
    for name,locator,load,refs in input_batches(planned,args,inventory):
        seen.add(name)
        old=db.execute("SELECT locator FROM batches WHERE queue=? AND name=?",(queue,name)).fetchone()
        if old:
            if decode(old[0]) != locator:
                raise ValueError(f"Committed plan locator changed: {queue}/{name}")
            continue
        if max_batches is not None and fresh>=max_batches:
            progress_plan(db,args,queue,expected_rows,initial_rows,new_rows,new_pairs,started,initial_graph_bytes)
            return False,fresh
        if shutil.disk_usage(args.output).free < getattr(args,"min_free_gib",0)*1024**3:
            raise OSError("Free disk below V4 planning reserve.")
        table=load()
        if table.num_rows!=locator["input_rows"]:
            raise ValueError("Source gather row count mismatch.")
        target=args.output/"plan"/queue/name  # v2.plan uses name only; does not publish.
        batch=(plan_virtual(table,refs,args,catalog,duplicates,target,locator,run_id,planned)
               if refs is not None else v2.plan(table,args,catalog,duplicates,target,locator,run_id,None))
        source_refs=None
        if refs is None:
            file_no=file_numbers[locator["file"]]
            source_refs=[[file_no,locator["first_row"]+i,r if isinstance(r,str) else None]
                         for i,r in enumerate(table["record_id"].to_pylist())]
        # Include conservative room for a batch and its WAL, beyond the guard.
        require_space(args.output,getattr(args,"min_free_gib",0),
                      4*1024**2+len(batch.pairs)*(2048+args.size**2*256))
        commit_batch(db,queue,name,locator,batch,inventory["history"].get(name),source_refs)
        fresh+=1;new_rows+=locator["input_rows"];new_pairs+=len(batch.pairs)
        if fresh==1 or fresh%getattr(args,"progress_batches",25)==0:
            progress_plan(db,args,queue,expected_rows,initial_rows,new_rows,new_pairs,started,initial_graph_bytes)
    saved={r[0] for r in db.execute("SELECT name FROM batches WHERE queue=?",(queue,))}
    count=db.execute("SELECT coalesce(sum(input_rows),0) FROM batches WHERE queue=?",(queue,)).fetchone()[0]
    expected=sum(d["rows"] for _,d in planned)
    if inventory.get("pilot_rows") is not None:
        expected=min(expected,inventory["pilot_rows"])
    if saved!=seen or count!=expected or not set(inventory["history"])<=saved:
        raise RuntimeError("Global candidate discovery coverage mismatch.")
    if ledger:
        path=Path(ledger["path"])
        old_marker=read_json(path.parent/"run.json")
        with path.open(encoding="utf-8") as lines:
            for line in lines:
                issue=json.loads(line)
                if issue["run_id"]!=old_marker["run_id"]:
                    raise ValueError("Legacy failure ledger run mismatch.")
                for pair in issue["pairs"]:
                    found=db.execute("SELECT id_text(r.record_key),s.scene_key,b.queue FROM pair_data p "
                                     "JOIN batches b USING(batch_id) JOIN scenes s USING(scene_id) "
                                     "JOIN requests r USING(request_id) WHERE p.pair_key=?",(id_pack(pair["pair_id"]),)).fetchone()
                    if found!=(pair["record_id"],issue["scene_key"],queue):
                        raise ValueError(f"Historical failed pair missing or version changed: {pair['pair_id']}")
        if mpc.file_sha256(path)!=ledger["sha256"]:
            raise ValueError("Legacy failure ledger changed during validation.")
    for path,detail in planned:
        if mpc.file_sha256(path)!=detail["sha256"]:
            raise ValueError(f"Source file changed during planning: {path}")
    with db:
        set_meta(db,"complete:"+queue,True)
    progress_plan(db,args,queue,expected_rows,initial_rows,new_rows,new_pairs,started,initial_graph_bytes)
    return True,fresh
''')

# ===== extract_v4 =====
_load_embedded_module('extract_v4', r'''"""V4 global sparse extraction. One scene task across both queues; no whole-scene download."""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from contextlib import closing, nullcontext
from dataclasses import replace
from itertools import islice
from hashlib import sha256
from threading import Lock, local
from pathlib import Path
from time import perf_counter
import sqlite3
import shutil

import landsat_mpc_pipeline as mpc
import landsat_mpc_optimized as v2
from landsat_mpc_optimized_io import geometry, catalog_geometry, timed
from landsat_mpc_scene_reuse import pack_grid, unpack_grid
from cache_v3 import BatchedBandCache
from graph_v4 import encode, decode, open_graph, get_meta
from storage_v42 import StorageReserveError, configure,writer_settings,SPARSE_SCHEMA,id_pack,pack_raw,require_space,storage_metrics
from reliability_v41 import scene_state, should_attempt, memory_estimate, STATES, content_hash_update, disk_bytes, StallWatchdog


class FrozenBandCache(BatchedBandCache):
    """Reuse V3.2's per-thread read-only cache access without duplicating new DN."""
    def __init__(self,path):
        self.path=path
        self.local=local()
        self.connections=[]
        self.lock=Lock()

    def store(self,*args,**kwargs):
        raise RuntimeError("The inherited cache is read-only; use the sparse shard journal.")

    def close(self):
        for db in self.connections:
            db.close()


def shard_path(store, scene_key):
    return store / ("pixels-" + scene_key[:2] + ".sqlite")


def native_id(scene_key,row,col):
    return mpc.stable_id("native_pixel_v1",scene_key,row,col)


def open_shard(path, readonly=False):
    db=sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=30) if readonly else sqlite3.connect(path,timeout=60)
    configure(db,native_id)
    version=db.execute("PRAGMA user_version").fetchone()[0]
    if version!=43 and (readonly or db.execute("SELECT 1 FROM sqlite_master WHERE type='table' LIMIT 1").fetchone()):
        db.close();raise ValueError("Not a V4.2 compact sparse shard")
    if readonly:
        db.execute("PRAGMA query_only=ON")
        return db
    writer_settings(db)
    if version==43:return db
    try:
        db.executescript("BEGIN IMMEDIATE;"+SPARSE_SCHEMA)
        db.execute("PRAGMA user_version=43")
        db.commit()
    except BaseException:
        db.close()
        raise
    return db


def scene_pairs(db,key,chunk):
    with closing(db.execute("SELECT id_text(p.pair_key),id_text(r.record_key),r.lon,r.lat "
                            "FROM scenes s JOIN pair_data p USING(scene_id) JOIN requests r USING(request_id) "
                            "WHERE s.scene_key=? ORDER BY p.pair_key",(key,))) as cursor:
        while rows:=cursor.fetchmany(chunk):
            yield ([{"pair_id":p,"record_id":r} for p,r,_,_ in rows],
                   {r:{"longitude":x,"latitude":y} for _,r,x,y in rows})


def reference_grid(descriptor,key,reader,cache,metrics,args,pending=None):
    """Reuse the exact V3.2 anchor/fallback and grid consistency rules."""
    bands={band:descriptor["assets"][band] for band in descriptor["initial_bands"]}
    anchor=next(b for b in mpc.SR if b in bands)
    legacy,stored=cache.all_grids(key,metrics)
    cached_reference=stored.pop("__reference__",stored.get(anchor))
    grids={**legacy,**stored}
    delta=defaultdict(dict)
    issues={}
    if pending is not None:
        reference=unpack_grid(pending["reference"])
        inherited_reference=cached_reference or grids.get(anchor)
        if inherited_reference is not None and geometry(reference)!=geometry(inherited_reference):
            raise ValueError(f"Pending reference conflicts with inherited cache: {key}")
        for band,packed in pending["grids"].items():
            grid=unpack_grid(packed)
            if band in grids and geometry(grids[band])!=geometry(grid):
                raise ValueError(f"Pending band grid conflicts: {key}/{band}")
            grids[band]=grid
        return reference,legacy,grids,issues
    reference=grids.get(anchor) or reader.get_grid(bands[anchor])
    canonical_error=None
    if reference is None:
        reference,canonical_error=reader.band(bands[anchor],anchor,None,None,(),delta,metrics)
    if reference is None:
        declared=catalog_geometry(descriptor["pair"])
        if declared:
            for band in (b for b in bands if b!=anchor and b in mpc.SR+mpc.QA):
                verified,error=reader.band(bands[band],band,grids.get(band),None,(),delta,metrics)
                if error:
                    issues[band]=error
                if verified and geometry(verified)==declared:
                    reference=grids[band]=verified
                    metrics["verified_grid_fallback"]+=1
                    break
        if canonical_error:
            issues[anchor]=canonical_error
    else:
        grids[anchor]=reference
    if reference is None:
        issues.setdefault(anchor,v2.reason(anchor,"native_reference_unavailable",True))
        for band in set(bands)-set(issues):
            issues[band]=v2.reason(band,"native_grid_unresolved",True)
    elif stored and (cached_reference is None or geometry(reference)!=geometry(cached_reference)):
        raise RuntimeError(f"Cached native reference differs: {key}")
    return reference,legacy,grids,issues


def merge_prior(db,key,reference,values,metrics):
    grid=db.execute("SELECT grid FROM prior_grids WHERE scene_key=?",(key,)).fetchone()
    if grid:
        expected=decode(grid[0])
        if (mpc.rasterio.crs.CRS.from_string(expected["crs"])!=reference.crs
                or list(reference.transform)[:6]!=expected["transform"]):
            raise ValueError(f"Published historical native grid differs: {key}")
    with closing(db.execute("SELECT row,col,raw FROM prior_values WHERE scene_key=?",(key,))) as cursor:
        for row,col,raw in cursor:
            if (row,col) not in values:
                raise ValueError(f"Historical cell absent from global demand: {key}/{row}/{col}")
            for band,value in decode(raw).items():
                if band in values[row,col]:
                    if values[row,col][band]!=value:
                        raise ValueError(f"Published historical DN conflicts with inherited cache: {key}/{row}/{col}/{band}")
                else:
                    values[row,col][band]=value
                    metrics["historical_band_cells_reused"]+=1


def pending_descriptor(path,key):
    if not path.exists():
        return None
    with closing(open_shard(path,True)) as db:
        row=db.execute("SELECT descriptor FROM pending_scenes WHERE scene_key=?",(key,)).fetchone()
        return decode(row[0]) if row else None


def merge_pending(path,key,values,metrics):
    with closing(open_shard(path,True)) as db,closing(db.execute(
            "SELECT band,cells FROM pending_blocks WHERE scene_key=?",(key,))) as cursor:
        for band,blob in cursor:
            for label,value in decode(blob).items():
                row,col=map(int,label.split(","))
                if (row,col) not in values:
                    raise ValueError(f"Pending cell outside sealed scene demand: {key}/{label}")
                raw=values[row,col]
                if band in raw and raw[band]!=value:
                    raise ValueError(f"Pending DN conflicts with inherited value: {key}/{label}/{band}")
                raw[band]=value
                metrics["journal_band_cells_reused"]+=1


def checkpoint_band(path,lock,key,reference,grids,band=None,delta=None,*,retry_permanent=False,min_free_gib=0,source=None):
    """Persist successful band cells and verified geometry until final scene commit.
    No new samples are written back to the inherited V3.2 cache.
    """
    descriptor={"reference":pack_grid(reference),"grids":{b:pack_grid(g) for b,g in grids.items()},"retry_permanent":bool(retry_permanent)}
    blocks=defaultdict(dict)
    for (row,col),raw in (delta or {}).items():
        if set(raw)!={band}:
            raise ValueError("Band journal received an unexpected value")
        blocks[row//256,col//256][f"{row},{col}"]=raw[band]
    with lock,closing(open_shard(path)) as db,db:
        require_space(path.parent,min_free_gib,1024**2+256*len(delta or {}))
        old=db.execute("SELECT descriptor FROM pending_scenes WHERE scene_key=?",(key,)).fetchone()
        if old is not None:
            saved=decode(old[0])
            if saved["reference"]!=descriptor["reference"]:
                raise ValueError("Pending reference changed")
            descriptor["retry_permanent"] |= saved.get("retry_permanent",False)
        db.execute("INSERT INTO pending_scenes VALUES (?,?) ON CONFLICT(scene_key) "
                   "DO UPDATE SET descriptor=excluded.descriptor",(key,encode(descriptor)))
        for address,raw in blocks.items():
            identity=(key,band,*address)
            old=db.execute("SELECT cells FROM pending_blocks WHERE scene_key=? AND band=? AND block_row=? AND block_col=?",identity).fetchone()
            merged=decode(old[0]) if old else {}
            for label,value in raw.items():
                if label in merged and merged[label]!=value:
                    raise ValueError(f"Journal DN conflict: {key}/{band}/{label}")
                merged[label]=value
            db.execute("INSERT INTO pending_blocks VALUES (?,?,?,?,?) ON CONFLICT(scene_key,band,block_row,block_col) "
                       "DO UPDATE SET cells=excluded.cells",(*identity,encode(merged)))
        if source is not None and blocks:
            evidence=mpc.json_text(source).encode("utf-8")
            eid=sha256(evidence).digest()
            db.execute("INSERT OR IGNORE INTO source_evidence VALUES (?,?)",(eid,encode(source)))
            if decode(db.execute("SELECT evidence FROM source_evidence WHERE evidence_key=?",(eid,)).fetchone()[0])!=source:
                raise ValueError("Source evidence hash conflict")
            for address,raw in blocks.items():
                # Out-of-grid nulls are derived locally, not fetched from GEE.
                labels={label for label in raw if 0<=int(label.split(",")[0])<source["grid"]["height"]
                        and 0<=int(label.split(",")[1])<source["grid"]["width"]}
                if not labels:continue
                identity=(key,band,*address,eid)
                old=db.execute("SELECT cells FROM pending_gee_sources WHERE scene_key=? AND band=? AND block_row=? AND block_col=? AND evidence_key=?",identity).fetchone()
                if old:labels.update(decode(old[0]))
                db.execute("INSERT INTO pending_gee_sources VALUES (?,?,?,?,?,?) ON CONFLICT(scene_key,band,block_row,block_col,evidence_key) DO UPDATE SET cells=excluded.cells",(*identity,encode(sorted(labels))))


def verify_sources(db,scene_id,values):
    h=sha256();seen=set()
    for b,br,bc,eid,blob,evidence in db.execute("SELECT p.band,p.block_row,p.block_col,p.evidence_key,p.cells,e.evidence FROM gee_source_data p JOIN source_evidence e USING(evidence_key) WHERE scene_id=? ORDER BY p.band,p.block_row,p.block_col,p.evidence_key",(scene_id,)):
        source=decode(evidence);labels=decode(blob)
        if sha256(mpc.json_text(source).encode("utf-8")).digest()!=eid or source.get("backend")!="gee":
            raise ValueError("Invalid GEE source evidence")
        if labels!=sorted(set(labels)):raise ValueError("Invalid source cell list")
        for label in labels:
            r,c=map(int,label.split(","))
            if (r//256,c//256)!=(br,bc) or b not in values.get((r,c),{}) or (r,c,b) in seen:
                raise ValueError("Source attribution not unique or outside known cells")
            seen.add((r,c,b))
        content_hash_update(h,[b,br,bc,eid.hex(),labels])
    return h.hexdigest(),len(seen)


def previous_result(path,key):
    if not path.exists():return None
    with closing(open_shard(path,True)) as db:
        row=db.execute("SELECT descriptor FROM scene_results WHERE scene_key=?",(key,)).fetchone()
        return decode(row[0]) if row else None


def merge_previous(path,key,values,metrics,previous):
    content=sha256()
    with closing(open_shard(path,True)) as db,closing(db.execute(
            "SELECT row,col,native_pixel_id,raw FROM sparse_pixels WHERE scene_key=? ORDER BY row,col",(key,))) as cursor:
        for row,col,nid,blob in cursor:
            content_hash_update(content,[row,col,nid,decode(blob)])
            if (row,col) not in values:
                raise ValueError("Previously published native cell outside new demand")
            raw=values[row,col]
            for band,value in decode(blob).items():
                if band in raw and raw[band]!=value:
                    raise ValueError(f"Previously published value conflicts: {key}/{row}/{col}/{band}")
                raw[band]=value
                metrics["published_band_cells_reused"]+=1
        with closing(db.execute("SELECT id_text(p.pair_key),p.row,p.col,native_id(s.scene_key,p.row,p.col) FROM scene_results s JOIN center_data p USING(scene_id) WHERE s.scene_key=? ORDER BY p.pair_key",(key,))) as links:
            for link in links:content_hash_update(content,list(link))
        sid=db.execute("SELECT scene_id FROM scene_results WHERE scene_key=?",(key,)).fetchone()[0]
        source_hash,source_count=verify_sources(db,sid,values)
        if source_hash!=previous.get("source_sha256") or source_count!=previous.get("gee_band_cells"):
            raise ValueError("Previously published source evidence differs")
    if content.hexdigest()!=previous["content_sha256"]:
        raise ValueError(f"Previous scene checksum differs: {key}")


class SceneLimitError(MemoryError):
    pass


def extract_scene(graph,store,key,descriptor,args,reader,cache,shard_locks):
    """Gather all required native cells, then make one block-grouped pass per band.
    Chunk only coordinate transformation; never split a scene into independent raster tasks.
    """
    if shutil.disk_usage(store).free < getattr(args,"min_free_gib",0)*1024**3:
        raise StorageReserveError("Free disk below V4 extraction reserve.")
    metrics=Counter()
    centers=set()
    pair_centers=[]
    bands={band:descriptor["assets"][band] for band in descriptor["initial_bands"]}
    unaligned=set()
    path=shard_path(store,key)
    lock=shard_locks[int(key[:2],16)]
    with lock:
        pending=pending_descriptor(path,key)
        previous=previous_result(path,key)
    retry_permanent=getattr(args,"retry_permanent",False) or bool(pending and pending.get("retry_permanent",False))
    if previous and previous["status"]=="complete":
        raise RuntimeError("Completed scene must not be scheduled again")
    if pending is None and previous and previous["grid"] is not None:
        pending={"reference":previous["grid"],"grids":previous["grids"]}
    with closing(open_graph(graph,True)) as db, mpc.rasterio.Env(**{**mpc.GDAL_CONFIG,
            "GDAL_HTTP_MAX_RETRY":"0","GDAL_HTTP_TIMEOUT":str(getattr(args,"http_timeout",45)),
            "GDAL_HTTP_CONNECTTIMEOUT":str(getattr(args,"connect_timeout",15))}):
        reference,legacy,grids,issues=reference_grid(descriptor,key,reader,cache,metrics,args,pending)
        prior_grid=db.execute("SELECT 1 FROM prior_grids WHERE scene_key=?",(key,)).fetchone()
        if reference is None and (prior_grid or (previous and previous["grid"])):
            raise RuntimeError(f"Previously verified grid could not be resolved: {key}; retry instead of losing data.")
        for pairs,records in scene_pairs(db,key,args.geometry_chunk):
            if len(pair_centers)+len(pairs)>args.max_scene_pairs:
                raise SceneLimitError(f"Scene exceeds pair safety limit: {key}; increase --max-scene-pairs after checking RAM.")
            if reference is None:
                pair_centers.extend((p["pair_id"],None,None,None) for p in pairs)
                continue
            with timed(metrics,"native_geometry_seconds"):
                slots,_,unique=mpc.scene_slots(reference,pairs,records,args.size)
            centers.update(unique)
            getattr(args,"_activity",lambda key:None)(key)
            if len(centers)>args.max_scene_cells:
                raise SceneLimitError(f"Scene exceeds cell safety limit: {key}; increase --max-scene-cells after checking RAM.")
            for p in pairs:
                center=slots[p["pair_id"]][args.size**2//2]
                row,col=center["row"],center["col"]
                pair_centers.append((p["pair_id"],row,col,native_id(key,row,col)))
        if not pair_centers:
            raise RuntimeError("Scene without global candidate pairs.")
        values={}
        if reference is not None:
            values=cache.values(key,centers,reference,legacy,metrics)
            for cell in centers:
                values.setdefault(cell,{})
            merge_prior(db,key,reference,values,metrics)
            if previous and previous["grid"] is not None:
                merge_previous(path,key,values,metrics,previous)
            if pending is not None:
                merge_pending(path,key,values,metrics)
            checkpoint_band(path,lock,key,reference,grids,retry_permanent=retry_permanent,min_free_gib=getattr(args,"min_free_gib",0))
            if previous and not retry_permanent:
                # Do not re-request a known nonretryable band just because another
                # band's failure is retryable. Only an explicit override does so.
                for band,error in previous["issues"].items():
                    if not error.get("retryable") and error.get("reason")!="native_grid_unresolved":
                        issues.setdefault(band,error)
            for band,href in bands.items():
                remaining=[cell for cell in centers if band not in values[cell]]
                metrics["band_cells_cache_hits"]+=len(centers)-len(remaining)
                if not remaining:
                    continue
                if band in issues:
                    continue
                delta=defaultdict(dict)
                buffered={}
                blocks=0
                last_commit=perf_counter()
                source=reader.source_info(band) if hasattr(reader,"source_info") else None
                def flush_blocks():
                    nonlocal blocks,last_commit
                    if buffered:
                        with timed(metrics,"block_checkpoint_seconds"):
                            checkpoint_band(path,lock,key,reference,grids,band,buffered,retry_permanent=retry_permanent,min_free_gib=getattr(args,"min_free_gib",0),source=source)
                        metrics["block_checkpoint_commits"]+=1
                        getattr(args,"_activity",lambda key:None)(key)
                        buffered.clear()
                    blocks=0;last_commit=perf_counter()
                def on_block(grid,block_band,raw):
                    nonlocal blocks
                    if block_band!=band or geometry(grid)[:2]!=geometry(reference)[:2]:
                        raise ValueError("Invalid COG block checkpoint grid/band")
                    grids[band]=grid
                    buffered.update(raw);blocks+=1
                    metrics["actual_blocks_checkpointed"]+=1
                    if blocks>=getattr(args,"checkpoint_blocks",16) or perf_counter()-last_commit>=getattr(args,"checkpoint_seconds",1.0):
                        flush_blocks()
                context=reader.checkpoint(on_block) if hasattr(reader,"checkpoint") else nullcontext()
                try:
                    with context:
                        grid,error=reader.band(href,band,grids.get(band),reference,remaining,delta,metrics)
                finally:
                    flush_blocks()
                if error:
                    issues[band]=error
                elif grid is None:
                    issues[band]=v2.reason(band,"band_grid_missing")
                elif geometry(grid)[:2]!=geometry(reference)[:2]:
                    unaligned.add(band)
                    issues[band]=v2.reason(band,"unaligned_native_grid")
                if grid is not None:
                    grids[band]=grid
                if delta and (grid is None or geometry(grid)[:2]!=geometry(reference)[:2]):
                    raise ValueError(f"Unverified native grid produced values: {key}/{band}")
                # A successful or masked value is known even when another block failed.
                # Commit at band boundaries; retries after a crash reuse the journal.
                with timed(metrics,"band_checkpoint_seconds"):
                    checkpoint_band(path,lock,key,reference,grids,band,delta,retry_permanent=retry_permanent,min_free_gib=getattr(args,"min_free_gib",0),source=source)
                for cell,raw in delta.items():
                    values[cell].update(raw)
                metrics["band_cells_newly_known"]+=sum(map(len,delta.values()))
                metrics["new_nonnull_band_cells"]+=sum(sum(v is not None for v in raw.values()) for raw in delta.values())
                getattr(args,"_activity",lambda key:None)(key)
        metrics["valid_pixels"]=sum(any(v is not None for v in raw.values()) for raw in values.values())
        metrics["valid_band_values"]=sum(sum(v is not None for v in raw.values()) for raw in values.values())
        status,missing=scene_state(reference,values,bands,issues)
        # Keep only actionable issues; fully recovered bands are no longer failures.
        if missing is not None:
            issues={b:e for b,e in issues.items() if b in missing}
        present_bands={band for raw in values.values() for band in raw}
        usable=[band for band in bands if band not in issues or band in present_bands] if reference else []
        unaligned.update(b for b,e in issues.items() if e["reason"]=="unaligned_native_grid")
        content=sha256()
        for row,col in sorted(values):
            content_hash_update(content,[row,col,native_id(key,row,col),values[row,col]])
        for pid,row,col,nid in sorted(pair_centers):
            content_hash_update(content,[pid,row,col,nid])
        result={"grid":pack_grid(reference) if reference else None,"bands":usable,
                "content_sha256":content.hexdigest(),
                "grids":{b:pack_grid(g) for b,g in grids.items()},
                "unaligned_bands":sorted(unaligned),"issues":issues,"metrics":dict(metrics),
                "neighborhood_size":args.size,"status":status,"missing_band_cells":missing,
                "attempts":1+(previous["attempts"] if previous else 0),
                "backend":getattr(args,"backend","mpc"),"task_token":getattr(args,"task_token",None),
                "default_provider":"mpc","product_id":descriptor["pair"]["product_id"]}
    # Atomically publish the sole canonical sparse dataset and retire its journal.
    # A crash before commit preserves all previously committed band checkpoints.
    with lock,closing(open_shard(path)) as db:
        require_space(store,getattr(args,"min_free_gib",0),4*1024**2+256*len(values)+128*len(pair_centers))
        with db:
            if previous:
                old=db.execute("SELECT descriptor FROM scene_results WHERE scene_key=?",(key,)).fetchone()
                if old is None or decode(old[0])!=previous:
                    raise ValueError("Concurrent scene revision")
                scene_id=db.execute("SELECT scene_id FROM scene_results WHERE scene_key=?",(key,)).fetchone()[0]
                db.execute("DELETE FROM pixel_data WHERE scene_id=?",(scene_id,))
                db.execute("DELETE FROM center_data WHERE scene_id=?",(scene_id,))
                db.execute("UPDATE scene_results SET descriptor=?,cell_count=?,pair_count=?,issue_count=? WHERE scene_id=?",
                           (encode(result),len(values),len(pair_centers),len(issues),scene_id))
            else:
                scene_id=db.execute("INSERT INTO scene_results(scene_key,descriptor,cell_count,pair_count,issue_count) VALUES (?,?,?,?,?)",
                                    (key,encode(result),len(values),len(pair_centers),len(issues))).lastrowid
            db.executemany("INSERT INTO pixel_data VALUES (?,?,?,?)",
                ((scene_id,row,col,pack_raw(raw)) for (row,col),raw in values.items()))
            db.executemany("INSERT INTO center_data VALUES (?,?,?,?)",
                ((id_pack(pid),scene_id,row,col) for pid,row,col,nid in pair_centers))
            # Provenance is moved in the SAME transaction as DN and scene state.
            for b,br,bc,eid,blob in db.execute("SELECT band,block_row,block_col,evidence_key,cells FROM pending_gee_sources WHERE scene_key=?",(key,)).fetchall():
                identity=(scene_id,b,br,bc,eid)
                prior=db.execute("SELECT cells FROM gee_source_data WHERE scene_id=? AND band=? AND block_row=? AND block_col=? AND evidence_key=?",identity).fetchone()
                cells=set(decode(blob))
                if prior:cells.update(decode(prior[0]))
                db.execute("INSERT INTO gee_source_data VALUES (?,?,?,?,?,?) ON CONFLICT(scene_id,band,block_row,block_col,evidence_key) DO UPDATE SET cells=excluded.cells",(*identity,encode(sorted(cells))))
            evidence_hash,source_count=verify_sources(db,scene_id,values)
            result["source_sha256"]=evidence_hash
            result["gee_band_cells"]=source_count
            result["providers"]=(["mpc","gee"] if source_count and sum(map(len,values.values()))>source_count else ["gee"] if source_count else ["mpc"])
            db.execute("UPDATE scene_results SET descriptor=? WHERE scene_id=?",(encode(result),scene_id))
            db.execute("DELETE FROM pending_gee_sources WHERE scene_key=?",(key,))
            db.execute("DELETE FROM pending_blocks WHERE scene_key=?",(key,))
            db.execute("DELETE FROM pending_scenes WHERE scene_key=?",(key,))
    return {"scene_key":key,"pairs":len(pair_centers),"cells":len(values),"issues":len(issues),
            "status":status,"metrics":dict(metrics)}


def existing_scene_keys(store):
    for path in sorted(store.glob("pixels-*.sqlite")):
        with closing(open_shard(path,True)) as db,closing(db.execute("SELECT scene_key FROM scene_results")) as cursor:
            for key, in cursor:
                if shard_path(store,key)!=path:
                    raise ValueError("Sparse scene stored in incorrect shard.")
                yield key


def existing_results(store):
    for path in sorted(store.glob("pixels-*.sqlite")):
        with closing(open_shard(path,True)) as db,closing(db.execute(
                "SELECT scene_key,descriptor,cell_count,pair_count,issue_count FROM scene_results")) as cursor:
            for key,blob,cells,pairs,issues in cursor:
                result=decode(blob)
                if shard_path(store,key)!=path or result.get("status") not in STATES:
                    raise ValueError(f"Invalid persisted scene: {key}")
                if len(result["issues"])!=issues:
                    raise ValueError(f"Issue count mismatch: {key}")
                if db.execute("SELECT count(*) FROM sparse_pixels WHERE scene_key=?",(key,)).fetchone()[0]!=cells:
                    raise ValueError(f"Cell count mismatch: {key}")
                if db.execute("SELECT count(*) FROM pair_centers WHERE scene_key=?",(key,)).fetchone()[0]!=pairs:
                    raise ValueError(f"Pair count mismatch: {key}")
                yield key,{"status":result["status"],"attempts":result["attempts"],
                           "issues":{b:{"retryable":e.get("retryable",False)} for b,e in result["issues"].items()},
                           "pairs":pairs}


def pending_keys(store):
    for path in sorted(store.glob("pixels-*.sqlite")):
        with closing(open_shard(path,True)) as db,closing(db.execute("SELECT scene_key FROM pending_scenes")) as cursor:
            for key, in cursor:
                if shard_path(store,key)!=path:raise ValueError("Pending scene in wrong shard")
                yield key


def extract_all(graph,store,args,reader,cache,max_scenes=None):
    shard_locks=[Lock() for _ in range(256)]
    store.mkdir(exist_ok=True)
    # An interruption during atomic schema creation can leave a valid empty file.
    # Complete its initialization under this run's own writer guard before scanning.
    for path in sorted(store.glob("pixels-*.sqlite")):
        with closing(open_shard(path)):pass
    results=dict(existing_results(store))
    recovery=set(pending_keys(store))
    metrics=Counter()
    counts=Counter(r["status"] for r in results.values())
    fresh=0
    budget=int(getattr(args,"scene_memory_gib",8)*1024**3)
    with closing(open_graph(graph,True)) as db:
        if not get_meta(db,"sealed"):
            raise RuntimeError("Both candidate queues must be fully planned before extraction.")
        total=db.execute("SELECT count(*) FROM scenes").fetchone()[0]
        for key,r in results.items():
            n=db.execute("SELECT count(*) FROM pairs WHERE scene_key=?",(key,)).fetchone()[0]
            if n!=r["pairs"] or not n:
                raise ValueError(f"Published scene coverage differs from graph: {key}")
        with closing(db.execute("SELECT s.scene_key,s.descriptor,count(p.pair_key) FROM scenes s "
                "JOIN pair_data p USING(scene_id) GROUP BY s.scene_id ORDER BY s.scene_key")) as cursor:
            def task(key,desc,n):
                descriptor=decode(desc)
                estimate=memory_estimate(n,len(descriptor["assets"]),args.size)
                if estimate>budget:
                    raise MemoryError(f"Estimated scene memory exceeds budget: {key}; {estimate/1024**3:.2f} GiB")
                return key,descriptor,estimate
            def eligible():
                # Resume an already authorized attempt before applying new-attempt policy.
                for key in sorted(recovery):
                    if results.get(key,{}).get("status")=="complete":
                        raise ValueError(f"Complete scene has an unfinished journal: {key}")
                    row=db.execute("SELECT descriptor FROM scenes WHERE scene_key=?",(key,)).fetchone()
                    n=db.execute("SELECT count(*) FROM pairs WHERE scene_key=?",(key,)).fetchone()[0]
                    if row is None or not n:raise ValueError(f"Orphan pending scene: {key}")
                    yield task(key,row[0],n)
                for key,desc,n in cursor:
                    if key in recovery:continue
                    old=results.get(key)
                    if getattr(args,"repair_only",False) and old is None:
                        continue
                    if not should_attempt(old,getattr(args,"max_scene_attempts",3),getattr(args,"retry_permanent",False)):
                        continue
                    yield task(key,desc,n)
            todo=iter(eligible())
            if max_scenes is not None:todo=islice(todo,max_scenes)
            head=next(todo,None)
            with StallWatchdog(getattr(args,"abort_stall_seconds",0),getattr(args,"scene_stall_seconds",0)) as watchdog, ThreadPoolExecutor(max_workers=args.workers) as pool:
                args._activity=watchdog.touch
                pending={}
                reserved=0
                last=last_done=last_alarm=started_at=perf_counter()
                while head is not None or pending:
                    while head is not None and len(pending)<args.workers and reserved+head[2]<=budget:
                        key,desc,estimate=head
                        free=shutil.disk_usage(store).free
                        if free < getattr(args,"min_free_gib",0)*1024**3+reserved+estimate:
                            if not pending:raise OSError("Disk reserve cannot admit next scene")
                            break
                        watchdog.start_scene(key)
                        future=pool.submit(extract_scene,graph,store,key,desc,args,reader,cache,shard_locks)
                        pending[future]=(key,perf_counter(),estimate)
                        reserved+=estimate
                        head=next(todo,None)
                    if not pending:
                        raise RuntimeError("Memory scheduler could not admit task")
                    done,_=wait(pending,timeout=15,return_when=FIRST_COMPLETED)
                    for future in done:
                        key,_,estimate=pending.pop(future)
                        watchdog.finish_scene(key)
                        reserved-=estimate
                        result=future.result()
                        if result["scene_key"]!=key:raise RuntimeError("Scene worker identity mismatch")
                        old=results.get(key)
                        if old:counts[old["status"]]-=1
                        counts[result["status"]]+=1
                        results[key]={"status":result["status"]}
                        recovery.discard(key)
                        fresh+=1;last_done=perf_counter();watchdog.touch()
                        metrics.update(result["metrics"])
                        metrics["scene_issues"]+=result["issues"]
                        metrics["unique_cells"]+=result["cells"]
                        metrics["candidate_pairs"]+=result["pairs"]
                    now=perf_counter()
                    stalled=now-last_done
                    stalled_tasks=watchdog.stalled_scenes(args.stall_seconds) if args.stall_seconds else {}
                    if stalled_tasks and now-last_alarm>=args.stall_seconds:
                        mpc.progress("V4.1 stall",mpc.json_text({"seconds_without_completion":round(stalled,1),"individual_stalls":stalled_tasks,
                          "pending":[{"scene_key":key,"seconds":round(now-started,1)} for key,started,_ in pending.values()]}))
                        last_alarm=now
                    if now-last>=15 or not pending:
                        sparse_bytes=sum(disk_bytes(p) for p in store.glob("pixels-*.sqlite"))
                        speed=fresh/max(now-started_at,0.001)
                        progress={"processed":len(results),"total":total,"states":dict(counts),
                                  "scenes_per_second":round(speed,3),
                                  "unprocessed_eta_seconds":round((total-len(results))/speed) if speed else None,
                                  "sparse_physical_bytes":sparse_bytes,
                                  "conditional_sparse_bytes":round(sparse_bytes*total/max(len(results),1)),
                                  "projection_warning":"Linear scene-count estimate; density and missing bands vary.",
                                  "new_this_invocation":fresh,"pending_recovery_scenes":len(recovery),"reserved_memory_bytes":reserved,
                                  "free_bytes":shutil.disk_usage(store).free,"storage":storage_metrics(store.parent)}
                        mpc.save_json(store.parent/"extract_live.json",progress)
                        mpc.progress("V4.1 extraction",mpc.json_text(progress))
                        last=now
    wal_results={}
    for path in sorted(store.glob("pixels-*.sqlite")):
        with closing(open_shard(path)) as shard:
            shard.execute("PRAGMA busy_timeout=1000")
            wal_results[path.name]=shard.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
    final={"wal_checkpoint_results":wal_results,"storage":storage_metrics(store.parent),"total_scenes":total,"total":total,"completed_scenes":counts["complete"],"processed_scenes":len(results),"processed":len(results),
            "new_scenes":fresh,"new_this_invocation":fresh,"complete":counts["complete"]==total and not recovery,"all_processed":len(results)==total,
            "states":dict(counts),"pending_recovery_scenes":len(recovery),"metrics_this_invocation":dict(metrics),
            "reserved_memory_bytes":0,"free_bytes":shutil.disk_usage(store).free,
            "sparse_physical_bytes":sum(disk_bytes(p) for p in store.glob("pixels-*.sqlite")),"invocation_finished":True}
    mpc.save_json(store.parent/"extract_live.json",final)
    return final
''')

# ===== compat_v4 =====
_load_embedded_module('compat_v4', r'''"""Offline V2/V3 compatible export of V4 sparse storage."""
from collections import defaultdict
from contextlib import closing
from hashlib import sha256
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import pyarrow as pa
import pyarrow.parquet as pq
import json
from v32_support import PROVENANCE_SCHEMA
import landsat_mpc_pipeline as mpc
import landsat_mpc_optimized as v2
from landsat_mpc_scene_reuse import unpack_grid
from graph_v4 import decode, unpack_table, recover_pair, get_meta, open_graph
from storage_v42 import id_pack
from extract_v4 import open_shard, shard_path, native_id, existing_scene_keys

def batch_tables(db, store, batch_id, observations, anomalies, args):
    """No raster or STAC access. Recreate the exact legacy row layout on demand."""
    records = {r["record_id"]: r for r in observations.to_pylist()}
    grouped = defaultdict(list)
    with closing(db.execute("SELECT s.scene_key,id_text(p.pair_key),id_text(r.record_key),p.relation,s.descriptor "
                             "FROM pair_data p JOIN scenes s USING(scene_id) JOIN requests r USING(request_id) "
                             "WHERE p.batch_id=? ORDER BY r.record_key,p.pair_key", (batch_id,))) as cursor:
        for key, pid, rid, relation, descriptor in cursor:
            pair = recover_pair(decode(descriptor), {**decode(relation),"pair_id":pid,"record_id":rid})
            if pid != pair["pair_id"] or pair["record_id"] not in records:
                raise ValueError("Graph relation identity mismatch")
            grouped[key].append(pair)
    all_pairs, pixels, selection, issues = [], [], [], []
    for key, pairs in grouped.items():
        path = shard_path(store,key)
        with closing(open_shard(path,True)) as shard:
            result = shard.execute("SELECT descriptor FROM scene_results WHERE scene_key=?",(key,)).fetchone()
            if result is None:
                raise RuntimeError(f"Scene is not extracted: {key}")
            result=decode(result[0])
            if result["neighborhood_size"]!=args.size:
                raise ValueError("Scene neighborhood size mismatch")
            grid=unpack_grid(result["grid"]) if result["grid"] else None
            slots = {}
            values = {}
            if grid is not None:
                slots,_,cells=mpc.scene_slots(grid,pairs,records,args.size)
                # Only requested cells are looked up. No scan of a complete scene.
                for row,col in cells:
                    entry=shard.execute("SELECT native_pixel_id,raw FROM sparse_pixels "
                                        "WHERE scene_key=? AND row=? AND col=?",(key,row,col)).fetchone()
                    if entry is None or entry[0]!=native_id(key,row,col):
                        raise ValueError(f"Missing/mismatched native cell: {key}/{row}/{col}")
                    values[row,col]=decode(entry[1])
            by_pair={}
            for pair in pairs:
                pid=pair["pair_id"]
                center=shard.execute("SELECT s.scene_key,p.row,p.col,native_id(s.scene_key,p.row,p.col) FROM center_data p JOIN scene_results s USING(scene_id) WHERE p.pair_key=?",(id_pack(pid),)).fetchone()
                if center is None or center[0]!=key:
                    raise ValueError(f"Missing pair center: {pid}")
                if grid is None:
                    if center[1:]!=(None,None,None):
                        raise ValueError("Unresolved scene has a resolved center")
                    pair.update(grid_crs=None,grid_transform=None,bands=[],unaligned_bands=[])
                    rows=[v2.raw_pixel(slot,pair,{},False) for slot in v2.unresolved_slots(pair,args.size)]
                else:
                    middle=slots[pid][args.size**2//2]
                    r,c=middle["row"],middle["col"]
                    if center[1:]!=(r,c,native_id(key,r,c)):
                        raise ValueError(f"Pair center changed: {pid}")
                    pair.update(grid_crs=grid.crs.to_string(),grid_transform=list(grid.transform)[:6],
                                bands=result["bands"],unaligned_bands=result["unaligned_bands"])
                    rows=[v2.raw_pixel(slot,pair,values[slot["row"],slot["col"]],True) for slot in slots[pid]]
                if [r["pixel_number"] for r in rows]!=list(range(1,args.size**2+1)):
                    raise ValueError(f"Neighborhood incomplete: {pid}")
                by_pair[pid]=rows
                if args.water_rule and grid is not None:
                    selection.extend(mpc.screen(pair,rows,args.min_mndwi,args.water_rule,args.size,args.max_distance_m))
            for band,error in result["issues"].items():
                affected=[]
                for pair in pairs:
                    pid=pair["pair_id"]
                    missing=[p["pixel_id"] for p in by_pair[pid] if grid is None or band not in values[p["row"],p["col"]]]
                    if missing:
                        affected.append({"record_id":pair["record_id"],"pair_id":pid,"pixel_ids":missing})
                if affected:
                    issues.append({"scene_key":key,"product_id":pairs[0]["product_id"],
                                   "asset_id":pairs[0]["asset_id"],"error":error,"pairs":affected})
            all_pairs.extend(pairs)
            pixels.extend(p for pair in pairs for p in by_pair[pair["pair_id"]])
    # Match the original ordering within each request rather than the scene task order.
    order={r:i for i,r in enumerate(observations["record_id"].to_pylist())}
    all_pairs.sort(key=lambda p:(order[p["record_id"]],p["scene_id"],p["asset_id"]))
    rank={p["pair_id"]:i for i,p in enumerate(all_pairs)}
    pixels.sort(key=lambda p:(rank[p["pair_id"]],p["pixel_number"]))
    selection.sort(key=lambda p:rank[p["pair_id"]])
    if len(rank)!=len(all_pairs) or len({p["pixel_id"] for p in pixels})!=len(pixels):
        raise ValueError("Duplicate pair or compatibility pixel identity")
    tables={"observations":observations,
            "candidate_scenes":pa.Table.from_pylist(all_pairs,schema=mpc.PAIR_SCHEMA),
            "native_pixels":pa.Table.from_pylist(pixels,schema=mpc.PIXEL_SCHEMA),
            "selection":pa.Table.from_pylist(selection,schema=mpc.RULE_SCHEMA)}
    if anomalies is not None:
        tables["input_anomalies"]=anomalies
    return tables,issues

def publish_provenance(db,output,queue,contract,run_id):
    """Self-contained original row map; bitmap proves exact coverage without a giant join."""
    specs=contract["sources"][queue]
    pilot=contract.get("pilot_rows")
    expected=sum(s["rows"] for s in specs) if pilot is None else pilot
    target=output/queue/"provenance"
    if target.exists():
        manifest=json.loads((target/"source_mapping_manifest.json").read_text(encoding="utf-8"))
        if (manifest["run_id"]!=run_id or manifest["rows"]!=expected
                or manifest["sha256"]!=mpc.file_sha256(target/"source_mapping.parquet")):
            raise ValueError("Existing provenance manifest changed")
        return manifest
    limits=[s["rows"] for s in specs]
    if pilot is not None:
        limits=[pilot]
    used=[bytearray((n+7)//8) for n in limits]
    total=0
    with TemporaryDirectory(prefix="v4-provenance-",dir=output/queue) as tmp:
        ready=Path(tmp)/"ready";ready.mkdir()
        path=ready/"source_mapping.parquet"
        with pq.ParquetWriter(path,PROVENANCE_SCHEMA,compression="zstd") as writer,closing(db.execute(
                "SELECT name,locator,source_refs,input_rows FROM batches WHERE queue=? ORDER BY batch_id",(queue,))) as cursor:
            for name,locator_blob,source_blob,count in cursor:
                loc=decode(locator_blob)
                refs=decode(source_blob) if source_blob is not None else loc.get("original_refs")
                if refs is None or len(refs)!=count:
                    raise ValueError("Original source mapping missing")
                rows=[]
                origin="inherited" if name in contract["history"][queue]["history"] else "virtual" if source_blob is None else "contiguous"
                for i,(f,row,record) in enumerate(refs):
                    if not 1<=f<=len(specs) or not 1<=row<=limits[f-1]:
                        raise ValueError("Source row outside run scope")
                    spec=specs[f-1]
                    if source_blob is not None and (spec["file"]!=loc["file"] or row!=loc["first_row"]+i):
                        raise ValueError("Contiguous source locator differs")
                    bit=row-1
                    if used[f-1][bit//8] & (1<<(bit%8)):
                        raise ValueError("Duplicate original source row")
                    used[f-1][bit//8] |= 1<<(bit%8)
                    rows.append({"source_file_no":f,"source_file":spec["path"],"source_sha256":spec["sha256"],
                                 "source_row":row,"record_id":record,"batch":name,"run_id":run_id,"origin":origin})
                writer.write_table(pa.Table.from_pylist(rows,schema=PROVENANCE_SCHEMA))
                total+=len(rows)
        if total!=expected:
            raise ValueError("Source mapping coverage mismatch")
        with closing(pq.ParquetFile(path)) as check:
            if check.metadata.num_rows!=total or not check.schema_arrow.equals(PROVENANCE_SCHEMA):
                raise ValueError("Provenance Parquet verification failed")
        manifest={"run_id":run_id,"queue":queue,"scope":"pilot" if pilot is not None else "full",
                  "rows":total,"sha256":mpc.file_sha256(path)}
        mpc.save_json(ready/"source_mapping_manifest.json",manifest)
        ready.rename(target)
    return manifest


def export_all(graph,store,output,args,run_id,max_batches=None,contract=None):
    output.mkdir(parents=True,exist_ok=True)
    fresh=0
    with closing(open_graph(graph,True)) as db:
        if not get_meta(db,"sealed"):
            raise RuntimeError("Candidate graph is not sealed")
        total=db.execute("SELECT count(*) FROM scenes").fetchone()[0]
        finished=set(existing_scene_keys(store))
        if len(finished)!=total or any(not db.execute("SELECT 1 FROM scenes WHERE scene_key=?",(k,)).fetchone() for k in finished):
            raise RuntimeError("Complete extraction is required before compatible export")
        with closing(db.execute("SELECT batch_id,queue,name,locator,observations,anomalies,input_rows,pair_count "
                                 "FROM batches ORDER BY batch_id")) as cursor:
            for batch_id,queue,name,locator,obs,anomalies,count,pair_count in cursor:
                parent=output/queue/"batches"
                parent.mkdir(parents=True,exist_ok=True)
                target=parent/name
                source=decode(locator)
                if target.exists():
                    manifest=v2.verify_optimized_batch(target,run_id)
                    if manifest["source"]!=source or manifest["rows"]["candidate_scenes"]!=pair_count:
                        raise ValueError(f"Export identity changed: {target}")
                    continue
                if max_batches is not None and fresh>=max_batches:
                    return {"complete":False,"new_batches":fresh}
                if shutil.disk_usage(output).free < getattr(args,"min_free_gib",0)*1024**3:
                    raise OSError("Free disk below V4 export reserve.")
                tables,issues=batch_tables(db,store,batch_id,unpack_table(obs),unpack_table(anomalies),args)
                if tables["candidate_scenes"].num_rows!=pair_count or tables["native_pixels"].num_rows!=pair_count*args.size**2:
                    raise ValueError("Export pair or neighborhood count mismatch")
                payload="".join(mpc.json_text(i)+"\n" for i in sorted(issues,key=lambda x:(x["product_id"],x["error"]["band"] or ""))).encode("utf-8")
                manifest={"batch":name,"run_id":run_id,"source":source,"backend":"Microsoft Planetary Computer",
                          "extractor":"mpc_v4_sparse","neighborhood_size":args.size,
                          "scope":"pilot" if contract and contract.get("pilot_rows") is not None else "full",
                          "raster_metrics":{},"band_issue_rows":len(issues),
                          "band_issues_sha256":sha256(payload).hexdigest(),"graph_batch_id":batch_id}
                with TemporaryDirectory(prefix="v4-export-",dir=parent) as tmp:
                    ready=Path(tmp)/name
                    mpc.publish_batch(ready,tables,manifest)
                    (ready/v2.ISSUES).write_bytes(payload)
                    ready.rename(target)
                fresh+=1
        if contract is not None:
            for queue in contract["sources"]:
                parent=output/queue
                parent.mkdir(parents=True,exist_ok=True)
                mapping=publish_provenance(db,output,queue,contract,run_id)
                settings={**contract["science"],"source_files":contract["sources"][queue],
                          "index":str(graph.parent/"catalog.sqlite")}
                marker={"run_id":run_id,"settings":settings,"v4_contract":contract}
                mpc.save_json(parent/"run.json",marker)
                n,rows,pairs=db.execute("SELECT count(*),coalesce(sum(input_rows),0),coalesce(sum(pair_count),0) "
                                        "FROM batches WHERE queue=?",(queue,)).fetchone()
                mpc.save_json(parent/"run_summary.json",{"run_id":run_id,"complete":True,
                    "scope":mapping["scope"],"input_rows":rows,"batches":n,"candidate_pairs":pairs,
                    "source_mapping":mapping})
    return {"complete":True,"new_batches":fresh}
''')

# ===== dispatch_v434 =====
_load_embedded_module('dispatch_v434', r'''"""V4.3.1 supervisor: persistent read-only subprocesses, parent-owned commits."""
from collections import Counter,defaultdict,deque
from concurrent.futures import ThreadPoolExecutor,wait,FIRST_COMPLETED
from contextlib import closing,contextmanager
from pathlib import Path
from queue import Empty, Full, Queue
from threading import Thread,Lock,Event
from time import monotonic
from random import Random
from types import SimpleNamespace
import hashlib,json,math,re,sqlite3,subprocess,sys,uuid,shutil,statistics,os
import landsat_mpc_pipeline as mpc
import landsat_mpc_optimized as v2
from landsat_mpc_scene_reuse import pack_grid,unpack_grid
from landsat_mpc_optimized_io import geometry
from graph_v4 import open_graph,decode,get_meta
from extract_v4 import SceneLimitError, extract_scene,existing_results,pending_descriptor,pending_keys,open_shard,shard_path,previous_result
from reliability_v41 import StallWatchdog, memory_estimate
from storage_v42 import StorageReserveError, storage_metrics

HERE=Path(__file__).resolve().parent
def canonical(x):return json.dumps(x,sort_keys=True,separators=(",",":"),allow_nan=False)
def atomic(path,value):mpc.save_json(path,value)
def hash_obj(x):return hashlib.sha256(canonical(x).encode()).hexdigest()

class BackendError(RuntimeError):
    def __init__(self,kind):self.kind=kind;super().__init__(kind)

def load_config(path):
    c=json.loads(Path(path).read_text(encoding="utf-8-sig"))
    if not isinstance(c,dict) or not isinstance(c.get("global"),dict):
        raise ValueError("Invalid global config")
    t=c["global"];errors={}
    def boolean(obj,key):
        if type(obj[key]) is not bool:raise ValueError("Invalid "+key)
    def integer(obj,key,lo,hi):
        if type(obj[key]) is not int or not lo<=obj[key]<=hi:raise ValueError("Invalid "+key)
    boolean(t,"export_enabled")
    integer(t,"max_attempts",1,10);integer(t,"checkpoint_blocks",1,1024)
    integer(t,"scene_timeout",1,86400)
    t.setdefault("catalog_workers",1)
    integer(t,"catalog_workers",1,64)
    for k in ("memory_gib","min_free_gib","disk_guard_gib","checkpoint_seconds","reload_seconds","log_seconds"):
        if type(t[k]) not in (int,float) or not math.isfinite(t[k]) or t[k]<=0:raise ValueError("Invalid "+k)
    if t["min_free_gib"]<30:raise ValueError("Minimum disk reserve is 30 GiB")
    # An unusable backend section fails closed independently, never disables the other.
    try:
        m=c["mpc"]
        if not isinstance(m,dict):raise ValueError("Invalid MPC section")
        boolean(m,"enabled")
        if m["enabled"]:
            for k,lo,hi in (("workers",1,64),("cache_mb",16,16384),("handles",1,512),("http_timeout",1,600),
                            ("connect_timeout",1,120),("attempts",1,5),("request_timeout",1,3600)):
                integer(m,k,lo,hi)
    except (KeyError,TypeError,ValueError,AttributeError):
        c["mpc"]={"enabled":False};errors["mpc"]="invalid_configuration"
    try:
        g=c["gee"]
        if not isinstance(g,dict):raise ValueError("Invalid GEE section")
        boolean(g,"enabled")
        if not g["enabled"]:
            # Disabled GEE is not parsed or initialized; ignore dormant project settings.
            c["gee"]={"enabled":False,"canonical_write_enabled":False,"projects":[]}
        else:
            boolean(g,"canonical_write_enabled")
            if not isinstance(g["projects"],list):raise ValueError("Invalid projects")
            projects, project_errors = valid_gee_projects(g["projects"])
            c["gee"] = {**g, "projects": projects}
            if project_errors:
                errors["gee_projects"] = project_errors
                if not projects:
                    c["gee"]["enabled"] = c["gee"]["canonical_write_enabled"] = False
                    errors["gee"] = "invalid_configuration"
    except (KeyError,TypeError,ValueError,AttributeError):
        c["gee"]={"enabled":False,"canonical_write_enabled":False,"projects":[]};errors["gee"]="invalid_configuration"
    c["configuration_errors"]=errors
    return c

def valid_gee_projects(specs):
    candidates = []
    errors = {}
    owners = defaultdict(list)
    for index, spec in enumerate(specs):
        try:
            if not isinstance(spec, dict) or type(spec["enabled"]) is not bool:
                raise ValueError("Invalid project")
            if not spec["enabled"]:
                continue
            name = spec["project_id"]
            if not re.fullmatch(r"[a-z][a-z0-9-]{4,62}[a-z0-9]", name):
                raise ValueError("Invalid project ID")
            for key, maximum in (("workers", 32), ("timeout_seconds", 600)):
                if type(spec[key]) is not int or not 1 <= spec[key] <= maximum:
                    raise ValueError("Invalid project limits")
            if spec["endpoint"] not in ("standard", "highvolume"):
                raise ValueError("Invalid endpoint")
            workload = spec["workload_id"]
            scenes = spec["scene_keys"]
            if not isinstance(workload, str) or not workload or not spec.get("authorization_reference"):
                raise ValueError("Project lacks independent workload authorization")
            if not isinstance(scenes, list) or not scenes or any(
                not isinstance(key, str) or not re.fullmatch(r"[a-f0-9]{64}", key) for key in scenes
            ) or len(scenes) != len(set(scenes)):
                raise ValueError("Invalid scene scope")
        except (KeyError, TypeError, ValueError):
            errors[str(index)] = "invalid_project_configuration"
            # Keep a valid ID in the collision check, even if the duplicate entry has other errors.
            if isinstance(spec, dict) and isinstance(spec.get("project_id"), str):
                owners["project", spec["project_id"]].append(index)
            continue
        candidates.append((index, spec))
        owners["project", name].append(index)
        owners["workload", workload].append(index)
        for key in scenes:
            owners["scene", key].append(index)
    for indexes in owners.values():
        if len(indexes) > 1:
            for index in indexes:
                errors[str(index)] = "conflicting_project_or_scope"
    return [spec for index, spec in candidates if str(index) not in errors], errors


class Wire:
    def __init__(self, command, timeout, *, deadline=None):
        self.timeout = timeout
        self.replies = Queue(maxsize=64)
        self.requests = Queue(maxsize=1)
        self.stop = Event()
        self.p = subprocess.Popen(
            command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            text=True, encoding="utf-8", bufsize=1,
        )
        self.reader = Thread(target=self.read, name="landsat-ipc-reader", daemon=True)
        self.writer = Thread(target=self.write, name="landsat-ipc-writer", daemon=True)
        self.reader.start()
        self.writer.start()
        try:
            end = monotonic() + timeout
            reply = self.receive(min(end, deadline) if deadline is not None else end)
            if not reply.get("ready"):
                raise BackendError(reply.get("category", "initialization"))
        except BaseException:
            self.close()
            raise

    def read(self):
        try:
            for line in self.p.stdout:
                if not self.enqueue(json.loads(line)):
                    return
        except (OSError, ValueError):
            pass
        finally:
            self.enqueue(None)

    def write(self):
        while not self.stop.is_set():
            try:
                request = self.requests.get(timeout=.1)
            except Empty:
                continue
            if request is None:
                return
            try:
                self.p.stdin.write(canonical(request) + "\n")
                self.p.stdin.flush()
            except (OSError, ValueError, TypeError):
                self.enqueue(None)
                return

    def enqueue(self, value):
        while not self.stop.is_set():
            try:
                self.replies.put(value, timeout=.1)
                return True
            except Full:
                continue
        return False

    def receive(self, deadline):
        left = deadline - monotonic()
        if left <= 0:
            raise BackendError("network_timeout")
        try:
            reply = self.replies.get(timeout=left)
        except Empty:
            raise BackendError("network_timeout") from None
        if monotonic() >= deadline:
            raise BackendError("network_timeout")
        if not isinstance(reply, dict):
            raise BackendError("worker_exit")
        return reply

    def call(self, op, callback=None, deadline=None, **payload):
        request_id = uuid.uuid4().hex
        end = monotonic() + self.timeout
        if deadline is not None:
            end = min(end, deadline)
        try:
            if self.stop.is_set():
                raise BackendError("worker_exit")
            if monotonic() >= end:
                raise BackendError("network_timeout")
            self.requests.put_nowait({"request_id": request_id, "op": op, **payload})
            while True:
                reply = self.receive(end)
                if reply.get("request_id") != request_id:
                    raise BackendError("ipc_identity")
                if reply.get("event") == "block":
                    if callback is None:
                        raise BackendError("unexpected_block")
                    callback(reply)
                    continue
                if not reply.get("ok"):
                    raise BackendError(reply.get("category", "worker_error"))
                if "result" not in reply:
                    raise BackendError("ipc_result_validation")
                return reply["result"]
        except BaseException:
            self.close()
            raise

    def close(self):
        if self.stop.is_set():
            return
        self.stop.set()
        try:
            self.requests.put_nowait(None)
        except Full:
            pass
        # Closing stdin first could wait for the blocked writer to release its stream lock.
        if self.p.poll() is None:
            try:
                self.p.terminate()
            except ProcessLookupError:
                pass
            try:
                self.p.wait(timeout=2)
            except subprocess.TimeoutExpired:
                self.p.kill()
                self.p.wait(timeout=2)
        for thread, stream in ((self.writer, self.p.stdin), (self.reader, self.p.stdout)):
            thread.join(timeout=1)
            if not thread.is_alive():
                stream.close()


class MPCReader:
    backend="mpc"
    def __init__(self,spec,args):
        config={k:v for k,v in vars(args).items() if type(v) in (int,float,bool,str,list,dict,type(None))}
        config.update({k:spec[k] for k in ("cache_mb","handles","attempts","http_timeout","connect_timeout")})
        self.wire=Wire([sys.executable,"-B","-X","utf8","-u",str(HERE/"mpc_worker.py"),canonical(config)],spec["request_timeout"], deadline=getattr(args, "_scene_deadline", None))
        self.callback=None;self.deadline=None
    def begin(self,key,descriptor,seconds):self.deadline=monotonic()+seconds
    def get_grid(self,href):
        r=self.wire.call("grid",deadline=self.deadline,href=href)
        try:return unpack_grid(r["grid"]) if r["grid"] else None
        except (KeyError,TypeError,ValueError,AttributeError):raise BackendError("ipc_grid_validation") from None
    @contextmanager
    def checkpoint(self,callback):
        self.callback=callback
        try:yield
        finally:self.callback=None
    def band(self,href,band,grid,reference,remaining,delta,metrics):
        pack=lambda g:pack_grid(g) if g is not None else None
        wanted=set(remaining)
        def checked_rows(rows):
            result={}
            try:
                for x,y,value in rows:
                    cell=(x,y)
                    if type(x) is not int or type(y) is not int or cell not in wanted or cell in result or (value is not None and type(value) is not int):
                        raise BackendError("ipc_pixel_validation")
                    if band in delta.get(cell,{}) and delta[cell][band]!=value:raise BackendError("ipc_value_conflict")
                    result[cell]={band:value}
            except (TypeError,ValueError):raise BackendError("ipc_pixel_validation") from None
            return result
        def block(r):
            try:
                g=unpack_grid(r["grid"]);raw=checked_rows(r["rows"])
                if r["band"]!=band:raise BackendError("wrong_band")
                if reference is not None and geometry(g)[:2]!=geometry(reference)[:2]:raise BackendError("ipc_grid_validation")
            except (KeyError,TypeError,ValueError,AttributeError):raise BackendError("ipc_block_validation") from None
            for cell,vals in raw.items():delta[cell].update(vals)
            if self.callback:self.callback(g,band,raw)
        started=monotonic()
        r=self.wire.call("band",callback=block,deadline=self.deadline,href=href,band=band,grid=pack(grid),
                         reference=pack(reference),cells=[list(c) for c in remaining])
        try:
            raw=checked_rows(r["rows"]);g=unpack_grid(r["grid"]) if r["grid"] else None
            if raw and (g is None or reference is not None and geometry(g)[:2]!=geometry(reference)[:2]):
                raise BackendError("ipc_grid_validation")
            metrics.update(r["metrics"]);metrics["ipc_band_seconds"]+=monotonic()-started
            for cell,values in raw.items():delta[cell].update(values)
            return g,r["error"]
        except (KeyError,TypeError,ValueError,AttributeError):raise BackendError("ipc_result_validation") from None
    def close(self):self.wire.close()

def load_approvals(path):
    raw=json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(raw,dict):raise ValueError("Approval registry must be a mapping")
    verified={}
    from gee_local import digest,equivalent_grid
    for key,a in raw.items():
        if not isinstance(a,dict) or a.get("approved") is not True:continue
        try:
            evidence=(HERE/a["validation_file"]).resolve()
            if not evidence.is_relative_to(HERE) or not evidence.is_file() or mpc.file_sha256(evidence)!=a["validation_sha256"]:
                raise ValueError("Missing or changed real validation database")
            if type(a.get("system_version")) is not int or a["system_version"]<=0:raise ValueError("Unpinned version")
            with closing(sqlite3.connect(evidence.as_uri()+"?mode=ro",uri=True)) as check:
                if check.execute("PRAGMA application_id").fetchone()[0]!=0x47454543 or check.execute("PRAGMA quick_check").fetchall()!=[("ok",)]:
                    raise ValueError("Wrong validation database")
                for band,b in a["bands"].items():
                    job_id=b["validation_job_id"]
                    row=check.execute("SELECT job,report FROM checks WHERE job_id=?",(job_id,)).fetchone()
                    if not row:raise ValueError("Missing per-band verification")
                    job,report=map(json.loads,row)
                    if (digest(job)!=job_id or job.get("scene_key")!=key or job["product_id"]!=a["product_id"]
                            or job["band"]!=band or report["job_sha256"]!=job_id or report["project_id"]!=a["project_id"]
                            or report["product_id"]!=a["product_id"] or report["band"]!=band
                            or report["system_version"]!=a["system_version"] or report["status"]!="sample_equal"
                            or report["mismatches"]!=0 or report["sample_cells"]<1):
                        raise ValueError("Validation identity or values differ")
                    rows=check.execute("SELECT row,col,expected,actual FROM values_check WHERE job_id=? ORDER BY row,col",(job_id,)).fetchall()
                    if (len(rows)!=report["sample_cells"] or any(e!=v for _,_,e,v in rows)
                        or [[r,c,e] for r,c,e,_ in rows]!=sorted(job["expected"])):
                        raise ValueError("Validation rows differ")
                    g=unpack_grid(b["mpc_grid"])
                    expected={"crs":g.crs.to_string(),"transform":list(g.transform)[:6],"width":g.width,"height":g.height}
                    if not equivalent_grid(expected,job["mpc_grid"]) or not equivalent_grid(expected,report["grid"]):
                        raise ValueError("Approval grid differs")
                    if b.get("mask_equivalent") is not True or not b.get("mask_evidence_reference"):
                        raise ValueError("Missing independent mask semantics evidence")
            verified[key]=a
        except (OSError,ValueError,TypeError,KeyError,AttributeError,sqlite3.Error,mpc.rasterio.errors.CRSError):
            continue
    return verified

def approved_scene(registry,key,descriptor,project):
    """No sample-based automatic approval. The explicit evidence binds exact asset version and grid."""
    a=registry.get(key)
    if not isinstance(a,dict) or a.get("approved") is not True:return None
    if (a.get("product_id")!=descriptor["pair"]["product_id"] or a.get("descriptor_sha256")!=hash_obj(descriptor)
        or a.get("project_id")!=project or not re.fullmatch(r"[a-f0-9]{64}",a.get("validation_sha256",""))
        or not a.get("approval_reference") or not isinstance(a.get("bands"),dict)):return None
    if not a["bands"] or not set(a["bands"])<=set(descriptor["initial_bands"]):return None
    for b,entry in a["bands"].items():
        if not isinstance(entry,dict) or not entry.get("mpc_grid") or entry.get("mask_equivalent") is not True:return None
    return a

class GEEReader:
    backend="gee"
    def __init__(self,spec,args):
        from gee_local import PYTHON,WORKER
        self.project=spec["project_id"]
        self.wire=Wire([str(PYTHON),"-B","-X","utf8","-u",str(WORKER),"--project",self.project,
                        "--endpoint",spec["endpoint"],"--timeout",str(spec["timeout_seconds"])],spec["timeout_seconds"]+15, deadline=getattr(args, "_scene_deadline", None))
        self.callback=None
    def begin(self,key,descriptor,seconds,approval):
        try:self._begin(key,descriptor,seconds,approval)
        except (ValueError,KeyError,TypeError,AttributeError,mpc.rasterio.errors.CRSError):
            raise BackendError("identity_or_data_validation") from None
    def _begin(self,key,descriptor,seconds,approval):
        from gee_worker import asset_id,check_grid
        from gee_local import equivalent_grid
        self.approval=approval;self.descriptor=descriptor;self.deadline=monotonic()+seconds
        self.product=descriptor["pair"]["product_id"]
        self.meta=self.wire.call("inspect",deadline=self.deadline,product_id=self.product)
        if (self.meta["product_id"]!=self.product or self.meta["asset_id"]!=asset_id(self.product)
                or self.meta["system_version"]!=approval.get("system_version")):raise BackendError("identity_mismatch")
        self.grids={};self.actual={}
        for b,e in approval["bands"].items():
            if b not in self.meta["bands"]:raise BackendError("asset_missing")
            actual=check_grid(self.meta["bands"][b]);g=unpack_grid(e["mpc_grid"])
            expected={"crs":g.crs.to_string(),"transform":list(g.transform)[:6],"width":g.width,"height":g.height}
            if not equivalent_grid(expected,actual):raise BackendError("grid_mismatch")
            self.grids[b]=g;self.actual[b]=actual
        self.by_href={descriptor["assets"][b]:b for b in self.grids}
    def get_grid(self,href):return self.grids.get(self.by_href.get(href))
    @contextmanager
    def checkpoint(self,callback):
        self.callback=callback
        try:yield
        finally:self.callback=None
    def source_info(self,band):
        if band not in self.actual:return None
        return {"backend":"gee","project_id":self.project,"asset_id":self.meta["asset_id"],
                "product_id":self.product,"system_version":self.meta["system_version"],
                "validation_sha256":self.approval["validation_sha256"],"grid":self.actual[band],
                "processing_version":self.descriptor["pair"].get("processing_version"),
                "product_generated":self.descriptor["pair"].get("product_generated")}
    def band(self,href,band,grid,reference,remaining,delta,metrics):
        from gee_local import windows
        if band not in self.grids:return grid,v2.reason(band,"gee_band_not_approved",True)
        g=self.grids[band]
        if reference is not None and geometry(g)[:2]!=geometry(reference)[:2]:
            return g,v2.reason(band,"unaligned_native_grid")
        inside=[]
        for r,c in remaining:
            if 0<=r<g.height and 0<=c<g.width:inside.append((r,c))
            else:delta[r,c][band]=None
        for window,cells in windows(sorted(inside)):
            start=monotonic()
            res=self.wire.call("read",deadline=self.deadline,product_id=self.product,band=band,grid=self.actual[band],
                               window=window,cells=cells)
            try:
                if (res["asset_id"]!=self.meta["asset_id"] or res["product_id"]!=self.product or res["band"]!=band
                    or res["grid"]!=self.actual[band] or res["system_version"]!=self.meta["system_version"]):
                    raise BackendError("identity_mismatch")
                raw={}
                for r,c,v in res["rows"]:
                    if type(r) is not int or type(c) is not int or (v is not None and type(v) is not int) or (r,c) in raw:
                        raise BackendError("invalid_pixel")
                    raw[r,c]={band:v}
                if set(raw)!={tuple(c) for c in cells}:raise BackendError("coverage_mismatch")
            except (KeyError,TypeError,ValueError,AttributeError):raise BackendError("identity_or_data_validation") from None
            for cell,values in raw.items():delta[cell].update(values)
            if self.callback:self.callback(g,band,raw)
            metrics["gee_windows"]+=1;metrics["gee_network_seconds"]+=monotonic()-start
        return g,None
    def close(self):self.wire.close()

class Slot:
    def __init__(self,backend,spec,args,reader_factory=None):
        self.backend=backend;self.spec=spec;self.args=args;self.reader=None;self.factory=reader_factory
    @property
    def pool(self):return "mpc" if self.backend=="mpc" else self.spec["project_id"]
    def task(self,graph,store,key,descriptor,cache,locks,conf,approval,token):
        start=monotonic()
        args=SimpleNamespace(**vars(self.args))
        args.backend=self.backend;args.task_token=token
        args._scene_deadline = start + conf["scene_timeout"]
        args.checkpoint_blocks=conf["checkpoint_blocks"];args.checkpoint_seconds=conf["checkpoint_seconds"]
        args.min_free_gib = max(getattr(args, "min_free_gib", 0), conf["min_free_gib"] + conf["disk_guard_gib"])
        try:
            if self.reader is None:
                try:self.reader=(self.factory or (MPCReader if self.backend=="mpc" else GEEReader))(self.spec,args)
                except OSError:raise BackendError("worker_start") from None
            remaining = args._scene_deadline - monotonic()
            if remaining <= 0:
                raise BackendError("network_timeout")
            if self.backend=="mpc":self.reader.begin(key,descriptor,remaining)
            else:self.reader.begin(key,descriptor,remaining,approval)
            result=extract_scene(graph,store,key,descriptor,args,self.reader,cache,locks)
            return {"ok":True,"result":result,"seconds":monotonic()-start}
        except (SceneLimitError, StorageReserveError) as error:
            kind = "scene_limit" if isinstance(error, SceneLimitError) else "disk_reserve"
            return {"ok":False,"kind":kind,"seconds":monotonic()-start}
        except BackendError as e:
            self.close();return {"ok":False,"kind":e.kind,"seconds":monotonic()-start}
        except BaseException:
            self.close();raise
    def close(self):
        if self.reader is not None:self.reader.close();self.reader=None

def sample_process(pid):
    # Read the resources of this process and its own network children on Windows.
    import ctypes
    from ctypes import wintypes
    if os.name!="nt":return None
    class Counters(ctypes.Structure):
        _fields_=[("cb",wintypes.DWORD),("faults",wintypes.DWORD)]+[(k,ctypes.c_size_t) for k in
            ("peak","rss","peak_paged","paged","peak_nonpaged","nonpaged","pagefile","peak_pagefile")]
    kernel=ctypes.windll.kernel32;psapi=ctypes.windll.psapi
    kernel.OpenProcess.argtypes=[wintypes.DWORD,wintypes.BOOL,wintypes.DWORD]
    kernel.OpenProcess.restype=wintypes.HANDLE
    kernel.CloseHandle.argtypes=[wintypes.HANDLE]
    psapi.GetProcessMemoryInfo.argtypes=[wintypes.HANDLE,ctypes.POINTER(Counters),wintypes.DWORD]
    kernel.GetProcessTimes.argtypes=[wintypes.HANDLE]+[ctypes.POINTER(wintypes.FILETIME)]*4
    h=kernel.OpenProcess(0x0410,False,pid)
    if not h:return None
    try:
        c=Counters();c.cb=ctypes.sizeof(c)
        if not psapi.GetProcessMemoryInfo(h,ctypes.byref(c),c.cb):return None
        a,b,k,u=(wintypes.FILETIME() for _ in range(4))
        cpu=None
        if kernel.GetProcessTimes(h,ctypes.byref(a),ctypes.byref(b),ctypes.byref(k),ctypes.byref(u)):
            cpu=sum((v.dwHighDateTime<<32)+v.dwLowDateTime for v in (k,u))/1e7
        return {"rss_bytes":c.rss,"peak_rss_bytes":c.peak,"cpu_seconds":cpu}
    finally:kernel.CloseHandle(h)


class AttemptLedger:
    def __init__(self, db, store):
        self.db = db
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA temp_store=FILE")
        db.execute("PRAGMA cache_size=-8192")
        db.execute("PRAGMA temp.cache_size=-8192")
        db.executescript("""
            CREATE TABLE IF NOT EXISTS attempts(
                token TEXT PRIMARY KEY, scene_key TEXT NOT NULL, pool TEXT NOT NULL,
                state TEXT NOT NULL, seconds REAL, kind TEXT, metrics TEXT);
            CREATE INDEX IF NOT EXISTS attempts_scene ON attempts(scene_key);
            CREATE INDEX IF NOT EXISTS attempts_state ON attempts(state);
            CREATE UNIQUE INDEX IF NOT EXISTS active_scene ON attempts(scene_key) WHERE state='claimed';
            CREATE TEMP TABLE published(
                scene_key TEXT PRIMARY KEY, status TEXT NOT NULL,
                attempts INTEGER NOT NULL, retryable INTEGER NOT NULL) WITHOUT ROWID;
            CREATE TEMP TABLE pending(scene_key TEXT PRIMARY KEY, was_initial INTEGER NOT NULL, resolved INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID;
            CREATE TEMP TABLE tried(
                scene_key TEXT NOT NULL, pool TEXT NOT NULL, PRIMARY KEY(scene_key, pool)) WITHOUT ROWID;
        """)
        with db:
            claims = db.execute(
                "SELECT token,scene_key FROM attempts WHERE state='claimed'"
            ).fetchall()
            for token, key in claims:
                previous = previous_result(shard_path(store, key), key)
                if previous and previous.get("task_token") == token:
                    db.execute("UPDATE attempts SET state='published',kind=? WHERE token=?",
                               (previous["status"], token))
                else:
                    db.execute("UPDATE attempts SET state='interrupted' WHERE token=?", (token,))
            db.executemany(
                "INSERT INTO published VALUES (?,?,?,?)",
                ((key, r["status"], r["attempts"], any(x["retryable"] for x in r["issues"].values()))
                 for key, r in existing_results(store)),
            )
            db.executemany("INSERT INTO pending(scene_key,was_initial) VALUES (?,1)", ((key,) for key in pending_keys(store)))
        self.processed, self.complete = db.execute(
            "SELECT count(*), coalesce(sum(status='complete'),0) FROM published"
        ).fetchone()
        self.pending = db.execute("SELECT count(*) FROM pending").fetchone()[0]

    def eligible(self, key, args):
        initial_pending, status, attempts, retryable = self.db.execute("""
            SELECT EXISTS(SELECT 1 FROM pending WHERE scene_key=? AND was_initial=1),
                   p.status, p.attempts, p.retryable
            FROM (SELECT 1) LEFT JOIN published p ON p.scene_key=?""", (key, key)).fetchone()
        if initial_pending:
            return False
        if status is None:
            return not args.repair_only or self.db.execute(
                "SELECT 1 FROM attempts WHERE scene_key=? AND state IN ('failed','interrupted') LIMIT 1",
                (key,),
            ).fetchone() is not None
        return (status != "complete" and attempts < args.max_scene_attempts
                and (args.retry_permanent or retryable))

    def can_claim(self, key, name, resume, max_attempts):
        if self.db.execute("SELECT 1 FROM tried WHERE scene_key=? AND pool=?", (key, name)).fetchone():
            return False
        attempts, interrupted = self.db.execute("""
            SELECT count(*) FILTER (WHERE state<>'interrupted'),
                   coalesce(max(state='interrupted'),0)
            FROM attempts WHERE scene_key=?""", (key,)).fetchone()
        if attempts < max_attempts:
            return True
        # An interrupted checkpoint may get one recovery attempt beyond a lowered cap.
        return bool(resume and interrupted and not self.db.execute(
            "SELECT 1 FROM tried WHERE scene_key=? LIMIT 1", (key,),
        ).fetchone())

    def claim(self, key, name):
        token = uuid.uuid4().hex
        with self.db:
            self.db.execute("INSERT INTO attempts(token,scene_key,pool,state) VALUES (?,?,?,'claimed')",
                            (token, key, name))
            self.db.execute("INSERT INTO tried VALUES (?,?)", (key, name))
        return token

    def finish(self, token, key, attempt, store, pilot):
        if attempt["ok"]:
            output = attempt["result"]
            status = output["status"]
            latest = previous_result(shard_path(store, key), key) if status != "complete" else None
            retryable = bool(latest and any(e.get("retryable") for e in latest["issues"].values()))
            metrics = canonical(output["metrics"]) if pilot else None
            with self.db:
                self.db.execute("UPDATE attempts SET state='published',seconds=?,kind=?,metrics=? WHERE token=?",
                                (attempt["seconds"], status, metrics, token))
                changed = self.db.execute("INSERT OR IGNORE INTO published VALUES (?,?,?,?)",
                                          (key, status, 0, retryable)).rowcount
                self.db.execute("UPDATE published SET status=?, attempts=attempts+1, retryable=? WHERE scene_key=?",
                                (status, retryable, key))
                recovered = self.db.execute(
                    "UPDATE pending SET resolved=1 WHERE scene_key=? AND resolved=0", (key,),
                ).rowcount
            self.processed += changed
            self.complete += int(status == "complete")
            self.pending -= recovered
            return retryable
        kind = attempt["kind"]
        with self.db:
            self.db.execute("UPDATE attempts SET state='failed',seconds=?,kind=? WHERE token=?",
                            (attempt["seconds"], kind, token))
            if pending_descriptor(shard_path(store, key), key) is not None:
                added = self.db.execute("""
                    INSERT INTO pending(scene_key,was_initial) VALUES (?,0)
                    ON CONFLICT(scene_key) DO UPDATE SET resolved=0 WHERE resolved<>0""",
                    (key,),
                ).rowcount
                self.pending += added
        return kind not in {"scene_limit", "disk_reserve"}


class PoolStats:
    """Keep exact totals and a fixed-size sample for duration quantiles."""
    sample_size = 2048

    def __init__(self):
        self.metrics = Counter()
        self.total_seconds = 0.0
        self.durations = []
        self.random = Random(0)

    def add(self, attempt):
        m = self.metrics
        m["attempted"] += 1
        seconds = attempt["seconds"]
        self.total_seconds += seconds
        if len(self.durations) < self.sample_size:
            self.durations.append(seconds)
        else:
            position = self.random.randrange(m["attempted"])
            if position < self.sample_size:
                self.durations[position] = seconds
        if attempt["ok"]:
            result = attempt["result"]
            m[result["status"]] += 1
            m.update(result["metrics"])
        else:
            m["failed"] += 1
            m["error_" + attempt["kind"]] += 1

    def report(self, elapsed):
        m = self.metrics
        sample = sorted(self.durations)
        return {
            **dict(m), "wall_elapsed_seconds": elapsed,
            "scenes_per_hour": m["complete"] * 3600 / elapsed,
            "failure_rate": m["failed"] / m["attempted"],
            "valid_pixels_per_hour": m["valid_pixels"] * 3600 / elapsed,
            "valid_band_values_per_hour": m["valid_band_values"] * 3600 / elapsed,
            "mean_scene_seconds": self.total_seconds / m["attempted"],
            "median_scene_seconds": statistics.median(sample),
            "p95_scene_seconds": sample[math.ceil(.95 * len(sample)) - 1],
            "p99_scene_seconds": sample[math.ceil(.99 * len(sample)) - 1],
            "duration_sample_size": len(sample),
        }


def schedule(graph, store, args, cache, max_scenes=None, *, reader_factory=None, registry_override=None):
    data = store.parent
    store.mkdir(exist_ok=True)
    for path in store.glob("pixels-*.sqlite"):
        with closing(open_shard(path)):
            pass
    cfgpath = Path(args.runtime_config)
    config = load_config(cfgpath)
    approval_error = None
    allow_gee = getattr(args, "allow_gee", False)
    try:
        registry = registry_override
        if registry is None:
            registry = load_approvals(HERE / "gee_approvals.json") if allow_gee else {}
    except (OSError, ValueError, TypeError, KeyError, AttributeError, sqlite3.Error):
        registry = {}
        approval_error = "invalid_approval_registry"
    with closing(sqlite3.connect(data / "dispatch.sqlite", timeout=30)) as db, closing(open_graph(graph, True)) as g:
        if not get_meta(g, "sealed"):
            raise ValueError("Unsealed graph")
        ledger = AttemptLedger(db, store)
        return run_schedule(graph, store, args, cache, max_scenes, reader_factory,
                            g, ledger, cfgpath, config, registry, approval_error)


def run_schedule(graph, store, args, cache, max_scenes, reader_factory,
                 graph_db, ledger, cfgpath, config, registry, approval_error):
    data = store.parent
    total = graph_db.execute("SELECT count(*) FROM scenes").fetchone()[0]
    watchdog = StallWatchdog(getattr(args, "abort_stall_seconds", 0), getattr(args, "scene_stall_seconds", 0))
    worker_args = SimpleNamespace(**vars(args))
    worker_args._activity = watchdog.touch
    start = monotonic()
    stats = defaultdict(PoolStats)
    resource_peaks = Counter()
    cpu_by_pid = {}
    cpu_closed = Counter()
    locks = [Lock() for _ in range(256)]
    slots = []
    active = {}
    active_keys = set()
    paused = set()
    consecutive = Counter()
    count = blocked = reserved = 0
    first = first_cog = None
    gib = 1024 ** 3
    parent = sample_process(os.getpid())
    parent_reserve = max(gib // 4, parent["rss_bytes"] if parent else 0)
    observed_rss = parent_reserve
    pilot = getattr(args, "pilot_rows_per_queue", None) is not None

    def candidate(key, blob, resume):
        descriptor = decode(blob)
        pairs = graph_db.execute("SELECT count(*) FROM pairs WHERE scene_key=?", (key,)).fetchone()[0]
        estimate = memory_estimate(pairs, len(descriptor["assets"]), args.size)
        return key, descriptor, resume, estimate

    def tasks():
        for (key,) in ledger.db.execute("SELECT scene_key FROM pending WHERE was_initial=1 ORDER BY scene_key"):
            row = graph_db.execute("SELECT descriptor FROM scenes WHERE scene_key=?", (key,)).fetchone()
            status = ledger.db.execute("SELECT status FROM published WHERE scene_key=?", (key,)).fetchone()
            if not row or status == ("complete",):
                raise ValueError("Invalid pending scene")
            yield candidate(key, row[0], True)
        for index, (key, blob) in enumerate(graph_db.execute("SELECT scene_key,descriptor FROM scenes ORDER BY scene_key")):
            if index % 4096 == 0 and not active:
                watchdog.touch()
            if ledger.eligible(key, args):
                yield candidate(key, blob, False)

    def status(reason=None):
        nonlocal observed_rss
        group_rss = Counter()
        cpus = {}
        process_ids = [("parent", os.getpid())]
        for slot in slots:
            wire = getattr(slot.reader, "wire", None)
            if wire is not None:
                process_ids.append((slot.pool, wire.p.pid))
        for name, pid in process_ids:
            sample = sample_process(pid)
            if sample:
                group_rss[name] += sample["rss_bytes"]
                cpus[name, pid] = sample["cpu_seconds"] or 0
        for identity in cpu_by_pid.keys() - cpus.keys():
            cpu_closed[identity[0]] += cpu_by_pid[identity]
        cpu_by_pid.clear()
        cpu_by_pid.update(cpus)
        cpu_total = cpu_closed.copy()
        for (name, _pid), seconds in cpus.items():
            cpu_total[name] += seconds
        for name, value in group_rss.items():
            resource_peaks[name] = max(resource_peaks[name], value)
        observed_rss = sum(group_rss.values()) or parent_reserve
        resource_peaks["combined"] = max(resource_peaks["combined"], observed_rss)
        elapsed = max(monotonic() - start, .001)
        final = reason is not None
        all_complete = ledger.complete == total
        value = {
            "total_scenes": total, "processed_scenes": ledger.processed, "complete_scenes": ledger.complete,
            "unprocessed_scenes": total - ledger.processed, "uncompleted_scenes": total - ledger.complete,
            "attempts_this_invocation": count, "first_published_seconds": first, "first_cog_scene_seconds": first_cog,
            "elapsed_seconds": elapsed, "sampled_peak_rss_bytes": dict(resource_peaks),
            "sampled_cpu_seconds": dict(cpu_total), "blocked_this_invocation": blocked,
            "pending_recovery": sum(1 for _ in pending_keys(store)) if final else ledger.pending,
            "pools": {name: pool.report(elapsed) for name, pool in stats.items()},
            "active": len(active), "paused_pools": sorted(paused), "reserved_memory_bytes": reserved,
            "storage": storage_metrics(data), "finished": final and all_complete,
            "invocation_finished": final, "all_complete": all_complete,
            "stop_reason": ("all_complete" if all_complete else reason) if final else None,
            "configuration_errors": config["configuration_errors"] if config else {"global": "invalid_configuration"},
            "approval_error": approval_error,
        }
        atomic(data / "extract_live.json", value)
        return value

    def overhead(slot):
        return (slot.spec.get("cache_mb", 0) + 256) * 1024 ** 2

    source = iter(tasks())
    backlog = deque()
    exhausted = False
    disk_stopped = False
    last_log = 0.0
    next_reload = 0.0
    config_stamp = None
    reload_seconds = config["global"]["reload_seconds"]
    with watchdog, ThreadPoolExecutor(max_workers=96) as pool:
        try:
            while True:
                try:
                    entry = cfgpath.stat()
                    stamp = entry.st_mtime_ns, entry.st_size, entry.st_ino
                except OSError:
                    stamp = None
                if stamp != config_stamp or monotonic() >= next_reload:
                    config_stamp = stamp
                    try:
                        config = load_config(cfgpath)
                    except (OSError, ValueError, KeyError, TypeError):
                        config = None
                    if config:
                        reload_seconds = config["global"]["reload_seconds"]
                    next_reload = monotonic() + reload_seconds
                controls = config["global"] if config else None
                desired = {}
                if controls and not disk_stopped:
                    if config["mpc"]["enabled"]:
                        desired["mpc"] = "mpc", config["mpc"]
                    if getattr(args, "allow_gee", False) and config["gee"]["enabled"] and config["gee"]["canonical_write_enabled"]:
                        for spec in config["gee"]["projects"]:
                            desired[spec["project_id"]] = "gee", spec
                busy = {entry[0] for entry in active.values()}
                for slot in list(slots):
                    if slot not in busy and (slot.pool not in desired or slot.spec != desired[slot.pool][1] or slot.pool in paused):
                        slot.close()
                        slots.remove(slot)
                memory = controls["memory_gib"] * gib if controls else 0
                slot_bytes = sum(map(overhead, slots))
                for name, (backend, spec) in desired.items():
                    if name in paused:
                        continue
                    current = [s for s in slots if s.pool == name]
                    if any(s.spec != spec for s in current):
                        continue  # Drain the old generation before replacing it.
                    while len(current) < spec["workers"] and len(slots) < 96:
                        slot = Slot(backend, spec, worker_args, reader_factory)
                        cost = overhead(slot)
                        if slot_bytes + cost > memory * .5 or max(parent_reserve + slot_bytes, observed_rss) + cost > memory:
                            break
                        current.append(slot)
                        slots.append(slot)
                        slot_bytes += cost
                if desired and not disk_stopped:
                    while len(backlog) < max(32, len(slots) * 2) and not exhausted:
                        item = next(source, None)
                        if item is None:
                            exhausted = True
                            break
                        backlog.append(item)
                if controls:
                    disk_reserve = max(getattr(args, "min_free_gib", 0),
                                       controls["min_free_gib"] + controls["disk_guard_gib"]) * gib
                    disk_free = shutil.disk_usage(data).free
                else:
                    disk_reserve = disk_free = 0
                for slot in sorted(slots, key=lambda s: s.backend == "mpc"):
                    if slot in busy or slot.pool not in desired or slot.pool in paused:
                        continue
                    if max_scenes is not None and count >= max_scenes:
                        break
                    selected = None
                    for item in backlog:
                        key, descriptor, resume, estimate = item
                        if key in active_keys:
                            continue
                        if max(parent_reserve + slot_bytes + reserved, observed_rss) + estimate > memory:
                            continue
                        if disk_free < disk_reserve + reserved + estimate:
                            continue
                        approval = None
                        if slot.backend == "gee":
                            if key not in slot.spec["scene_keys"]:
                                continue
                            approval = approved_scene(registry, key, descriptor, slot.pool)
                            if approval is None:
                                continue
                        if ledger.can_claim(key, slot.pool, resume, controls["max_attempts"]):
                            selected = item
                            break
                    if selected is None:
                        continue
                    backlog.remove(selected)
                    key, descriptor, resume, estimate = selected
                    token = ledger.claim(key, slot.pool)
                    watchdog.start_scene(key)
                    future = pool.submit(slot.task, graph, store, key, descriptor, cache, locks, controls, approval, token)
                    active[future] = slot, selected, token
                    active_keys.add(key)
                    reserved += estimate
                    count += 1
                if not active:
                    if max_scenes is not None and count >= max_scenes:
                        return status("scene_limit_reached")
                    if disk_stopped or controls and disk_free <= disk_reserve:
                        return status("disk_reserve")
                    if not desired:
                        return status("invalid_configuration" if not config or config["configuration_errors"] else "no_enabled_backend")
                    if all(name in paused for name in desired):
                        return status("all_pools_paused")
                    if not slots:
                        return status("memory_budget")
                    blocked += len(backlog)
                    backlog.clear()
                    if exhausted:
                        return status("no_eligible_scenes")
                    watchdog.touch()
                    continue
                done, _ = wait(active, timeout=min(2, reload_seconds), return_when=FIRST_COMPLETED)
                for future in done:
                    slot, item, token = active.pop(future)
                    key, _descriptor, resume, estimate = item
                    active_keys.remove(key)
                    reserved -= estimate
                    attempt = future.result()
                    stats[slot.pool].add(attempt)
                    retry = ledger.finish(token, key, attempt, store, pilot)
                    watchdog.finish_scene(key)
                    if attempt["ok"]:
                        consecutive[slot.pool] = 0
                        if first is None:
                            first = monotonic() - start
                        if first_cog is None and attempt["result"]["metrics"].get("cog_blocks_read", 0):
                            first_cog = monotonic() - start
                    else:
                        kind = attempt["kind"]
                        if kind == "disk_reserve":
                            disk_stopped = True
                        elif kind != "scene_limit":
                            consecutive[slot.pool] += 1
                            if (slot.backend == "gee" and kind in {"quota", "authentication", "permission", "initialization"}
                                    or consecutive[slot.pool] >= 3 and kind in {
                                        "network_timeout", "network", "worker_exit", "initialization", "worker_error", "worker_start"
                                    }):
                                paused.add(slot.pool)
                    if retry:
                        backlog.append(item if not attempt["ok"] else (key, _descriptor, False, estimate))
                if monotonic() - last_log >= (controls["log_seconds"] if controls else 5):
                    print(mpc.json_text(status()), flush=True)
                    last_log = monotonic()
        finally:
            # A fatal exception still lets already running scene transactions settle before a worker is closed.
            if active:
                wait(active)
            for slot in slots:
                slot.close()
''')

# ===== catalog_prefetch =====
_load_embedded_module('catalog_prefetch', r'''"""Bounded STAC prefetch with one Catalog database writer."""
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from collections import Counter
from itertools import islice
from threading import Lock, local
from time import perf_counter
from types import SimpleNamespace
import zlib

import landsat_mpc_pipeline as mpc
from landsat_mpc_optimized_io import Catalog
from storage_v42 import require_space


class ParallelCatalog(Catalog):
    def __init__(self, db, width, max_pages, allow_fetch, *, workers, data_dir, min_free_gib):
        super().__init__(db, width, max_pages, allow_fetch, lazy=True)
        self.workers = workers
        self.data_dir = data_dir
        self.min_free_gib = min_free_gib
        self._threads = local()
        self._clients = []
        self._clients_lock = Lock()
        self._pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="mpc-catalog")

    def __enter__(self):
        return self

    def __exit__(self, *_exception):
        self._pool.shutdown(wait=True, cancel_futures=True)
        for reader in self._clients:
            transport = getattr(reader.catalog, "_stac_io", None)
            if getattr(transport, "session", None) is not None:
                transport.session.close()

    def candidates(self, records, args):
        if self.allow_fetch:
            addresses = dict.fromkeys(address for row in records for address in mpc.tile_months(row, self.width))
            self._prefetch(addresses)
        return super().candidates(records, args)

    def _missing(self, addresses):
        keys = {
            f"{mpc.PIPELINE_VERSION}/{mpc.COLLECTION}/{self.width}/{x}/{y}/{month:%Y-%m}": (x, y, month)
            for x, y, month in addresses
        }
        remaining = iter(keys)
        while chunk := list(islice(remaining, 500)):
            placeholders = ",".join("?" for _ in chunk)
            cached = {key for (key,) in self.db.execute(
                f"SELECT key FROM tiles WHERE key IN ({placeholders})", chunk,
            )}
            for key in chunk:
                if key not in cached:
                    yield key, keys[key]

    def _fetch_partition(self, address):
        if not hasattr(self._threads, "reader"):
            reader = SimpleNamespace(catalog=None, width=self.width, max_pages=self.max_pages)
            self._threads.reader = reader
            with self._clients_lock:
                self._clients.append(reader)
        reader = self._threads.reader
        reader.metrics = Counter()
        start = perf_counter()
        raw = mpc.SceneIndex.fetch(reader, address)
        reader.metrics["stac_query_seconds"] += perf_counter() - start
        return zlib.compress(mpc.json_text(raw).encode("utf-8"), 4), reader.metrics

    def _prefetch(self, addresses):
        remaining = iter(self._missing(addresses))
        pending = {
            self._pool.submit(self._fetch_partition, address): key
            for key, address in islice(remaining, self.workers)
        }
        if not pending:
            return
        started = perf_counter()
        error = None
        try:
            while pending:
                done, _ = wait(pending, return_when=FIRST_COMPLETED)
                for future in done:
                    key = pending.pop(future)
                    try:
                        payload, metrics = future.result()
                    except Exception as exc:
                        # Commit other complete partitions and stop submitting work.
                        if error is None:
                            error = exc
                        self.metrics["stac_prefetch_failures"] += 1
                        continue
                    require_space(self.data_dir, self.min_free_gib, len(payload) + 4 * 1024**2)
                    with self.db:
                        self.db.execute("INSERT OR IGNORE INTO tiles VALUES (?,?)", (key, payload))
                    self.metrics.update(metrics)
                    self.metrics["stac_prefetched_partitions"] += 1
                if error is None:
                    for key, address in islice(remaining, self.workers - len(pending)):
                        pending[self._pool.submit(self._fetch_partition, address)] = key
            if error is not None:
                raise error
        finally:
            self.metrics["stac_prefetch_wall_seconds"] += perf_counter() - started
''')

# ===== V4 entry =====
"""V4 staged runner. Explicit authorization is required for any write stage."""
import argparse
from collections import Counter
from contextlib import closing
from pathlib import Path
import sqlite3
import shutil
import sys

import landsat_mpc_pipeline as mpc
from landsat_mpc_optimized_io import Catalog
from reliability_v41 import CheckpointRaster, cross_queue_scan, source_stamp, audit_sparse
from v32_support import recover_snapshot
from schedule_v3 import digest
from graph_v4 import (QUEUES,read_json,history_inventory,open_graph,get_meta,set_meta,plan_queue)
from extract_v4 import extract_all,existing_results,pending_keys,FrozenBandCache
from compat_v4 import export_all
from storage_v42 import storage_metrics
from dispatch_v434 import schedule,load_config
from contextlib import ExitStack
from catalog_prefetch import ParallelCatalog
import subprocess
import hashlib

HERE=Path(__file__).resolve().parent
ROOT=HERE.parent
REQUESTS=ROOT/"hourly_tables_20261202"/"hourly_tables_20261202"/"requests"
V32=ROOT/"mpc_v3"/"data_v32"
SCIENCE_SOURCE=ROOT/"mpc_hourly_ph_alk_v2"/"run.json"
VERSION="4.3.4"

def bundle_identity():
    h=hashlib.sha256()
    for name in (Path(__file__).name,"mpc_worker.py","gee_worker.py","gee_local.py"):
        h.update(name.encode());h.update(bytes.fromhex(mpc.file_sha256(HERE/name)))
    return h.hexdigest()

def old_writer_check():
    # Pilot snapshots may coexist with V3.2. Full production may not.
    cmd="Get-CimInstance Win32_Process -Filter \"Name LIKE 'python%'\" | Select-Object ProcessId,CommandLine | ConvertTo-Json -Compress"
    result=subprocess.run(["powershell.exe","-NoProfile","-Command",cmd],capture_output=True,text=True,timeout=30,check=True)
    records=__import__("json").loads(result.stdout or "[]")
    if isinstance(records,dict):records=[records]
    for item in records:
        line=item.get("CommandLine") or ""
        if "--execute" in line and ("landsat_mpc_v" in line.lower() or "landsat_mpc_optimized.py" in line.lower()) and item["ProcessId"]!=__import__("os").getpid():
            raise RuntimeError("Existing matching writer detected; manually stop production before full handoff. PID "+str(item["ProcessId"]))

def free_check(path,minimum):
    free=shutil.disk_usage(path).free
    if free<minimum*1024**3:
        raise OSError(f"Free disk {free/1024**3:.1f} GiB is below --min-free-gib={minimum}")

def preflight(pilot_rows=None):
    planned={}
    specs={}
    for queue in QUEUES:
        files,errors=mpc.input_plan(REQUESTS/queue if pilot_rows is None else REQUESTS/queue/"source-1.parquet")
        if pilot_rows is not None and (not files or files[0][1]["rows"]<pilot_rows):
            raise ValueError(f"Pilot must fit in the first source file: {queue}")
        if errors:
            raise ValueError(f"Input preflight errors: {errors[:5]}")
        planned[queue]=files
        specs[queue]=[{"path":str(path),**detail} for path,detail in files]
    return planned,specs

def contract_for(data,specs,pilot_rows=None):
    base=read_json(SCIENCE_SOURCE)["settings"]
    expected=base["source_files"] if pilot_rows is None else base["source_files"][:1]
    if specs["ph_alk"]!=expected:
        raise ValueError("Original pH/alkalinity inputs differ from V2")
    science={k:v for k,v in base.items() if k not in {"source_files","index"}}
    marker=data/"run.json"
    if marker.exists():
        saved=read_json(marker)
        contract=saved["contract"]
        if (saved["run_id"]!=digest(contract)[:24] or contract["version"]!=VERSION
                or contract["science"]!=science or contract["sources"]!=specs or contract.get("pilot_rows")!=pilot_rows
                or contract["code_sha256"]!=bundle_identity()):
            raise ValueError("V4 run contract changed; use a new output")
        return saved
    stamps={name:source_stamp(V32/(name+".sqlite")) for name in ("catalog","pixels")}
    contract={"version":VERSION,"science":science,"sources":specs,
              "handoff_source_stamps":stamps,
              "handoff_policy":"manual_quiescent_sources" if pilot_rows is None else "pilot_independent_online_snapshots",
              "code_sha256":bundle_identity(),
              "catalog_source":str(V32/"catalog.sqlite"),
              "pixels_source":str(V32/"pixels.sqlite"),
              "pilot_rows":pilot_rows,
              "history":{q:(history_inventory(ROOT,q,specs[q],science) if pilot_rows is None else
                          {"history":{},"schedule":None,"legacy_failure_ledger":None,"pilot_rows":pilot_rows})
                         for q in QUEUES}}
    if pilot_rows is None and stamps!={name:source_stamp(V32/(name+".sqlite")) for name in ("catalog","pixels")}:
        raise RuntimeError("V3.2 sources changed while freezing historical inventory. Manually pause before handoff.")
    saved={"run_id":digest(contract)[:24],"contract":contract}
    mpc.save_json(marker,saved)
    return saved

def apply_science(args,science):
    for k in ("batch_size","search_days","size","missions","include_tier2",
              "water_rule","min_mndwi","max_distance_m"):
        setattr(args,k,science[k])
    args.mode,args.bands,args.derive="all","all","inline"
    args.no_head,args.lazy_catalog,args.attempts=False,True,2

def verify_handoff(data,saved):
    path=data/"handoff.json"
    marker=read_json(path)
    payload=marker["payload"]
    if (marker["sha256"]!=digest(payload) or payload["run_id"]!=saved["run_id"]
            or payload["history_sha256"]!=digest(saved["contract"]["history"])
            or payload["policy"]!=saved["contract"]["handoff_policy"]):
        raise ValueError("Handoff contract checksum differs")
    for name in ("catalog","pixels"):
        snap=data/(name+".sqlite")
        info=read_json(snap.with_suffix(".snapshot.json"))
        if info!=payload["snapshots"][name]:
            raise ValueError(f"Snapshot provenance differs: {name}")
        if not snap.is_file():
            raise FileNotFoundError(snap)
    # Pixels snapshot is frozen and only read by V4.1. Catalog may grow during planning.
    if mpc.file_sha256(data/"pixels.sqlite")!=payload["snapshots"]["pixels"]["initial_sha256"]:
        raise ValueError("Frozen inherited pixels snapshot changed")
    return marker


def freeze_handoff(data,saved):
    c=saved["contract"]
    if (data/"handoff.json").exists():
        return verify_handoff(data,saved)
    sources={name:Path(c[name+"_source"]) for name in ("catalog","pixels")}
    before={name:source_stamp(path) for name,path in sources.items()}
    manual=c["pilot_rows"] is None
    if manual and before!=c["handoff_source_stamps"]:
        raise RuntimeError("Frozen handoff source changed. Pause V3.2 manually and use a new V4.1 data directory.")
    for name,path in sources.items():
        recover_snapshot(path,data/(name+".sqlite"))
    after={name:source_stamp(path) for name,path in sources.items()}
    if manual and after!=before:
        raise RuntimeError("Source changed during snapshot; do not reuse this handoff directory.")
    if manual:
        # Check both the frozen history inventory and the source stamps again.
        for queue in QUEUES:
            current=history_inventory(ROOT,queue,c["sources"][queue],c["science"])
            if current!=c["history"][queue]:
                raise RuntimeError("Published history changed during manual handoff")
        if {name:source_stamp(path) for name,path in sources.items()}!=before:
            raise RuntimeError("Source changed while checking handoff history")
    snapshots={name:read_json((data/(name+".sqlite")).with_suffix(".snapshot.json")) for name in sources}
    for name in sources:
        if mpc.file_sha256(data/(name+".sqlite"))!=snapshots[name]["initial_sha256"]:
            raise ValueError(f"Unmodified handoff snapshot hash mismatch: {name}")
    payload={"run_id":saved["run_id"],"policy":c["handoff_policy"],"before":before,"after":after,
             "history_sha256":digest(c["history"]),"snapshots":snapshots}
    marker={"payload":payload,"sha256":digest(payload)}
    mpc.save_json(data/"handoff.json",marker)
    return verify_handoff(data,saved)


def plan_stage(args,data,graph,saved,planned):
    c=saved["contract"]
    free_check(data,args.min_free_gib)
    freeze_handoff(data,saved)
    cross_queue_scan(data,planned,c["sources"],c["pilot_rows"],args.min_free_gib)
    args.output=data
    args.plan_total_rows=sum((c["pilot_rows"] if c["pilot_rows"] is not None else sum(d["rows"] for _,d in planned[q])) for q in QUEUES)
    with closing(open_graph(graph)) as db, closing(sqlite3.connect(data/"catalog.sqlite",timeout=30)) as catdb, ExitStack() as cleanup:
        current=get_meta(db,"run_id")
        if current is None:
            with db:
                set_meta(db,"run_id",saved["run_id"])
                set_meta(db,"pilot_rows",c.get("pilot_rows"))
        elif current!=saved["run_id"]:
            raise ValueError("Graph run identity mismatch")
        if get_meta(db,"sealed"):
            return {"complete":True,"new_batches":0}
        catalog_workers=getattr(args,"catalog_workers",1)
        if catalog_workers>1:
            index=cleanup.enter_context(ParallelCatalog(
                catdb,mpc.INDEX_TILE_DEGREES,mpc.MAX_INDEX_PAGES,True,
                workers=catalog_workers,data_dir=data,min_free_gib=args.min_free_gib))
        else:
            index=Catalog(catdb,mpc.INDEX_TILE_DEGREES,mpc.MAX_INDEX_PAGES,True,lazy=True)
        if index.identity!=c["science"]["index_id"]:
            raise ValueError("Catalog snapshot identity changed")
        remaining=args.max_plan_batches
        fresh=0
        for queue in QUEUES:
            if get_meta(db,"complete:"+queue):
                continue
            target=data/"preflight"/queue;target.mkdir(parents=True,exist_ok=True)
            scan=target/"input_id_scan.json"
            if not scan.exists() and c.get("pilot_rows") is None:
                old=(V32/queue/"input_id_scan.json")
                if not old.is_file():
                    old=ROOT/("mpc_hourly_ph_alk_v2" if queue=="ph_alk" else "mpc_hourly_other_v2")/"input_id_scan.json"
                if old.is_file():
                    mpc.save_json(scan,read_json(old))
            errors=[]
            accepted,duplicates=mpc.reuse_or_scan_ids(planned[queue],errors,target)
            if errors or accepted!=planned[queue]:
                raise ValueError(f"Input ID preflight excludes files: {queue}")
            if remaining==0:
                break
            complete,n=plan_queue(db,queue,planned[queue],duplicates,args,index,c["history"][queue],
                                  saved["run_id"],remaining)
            fresh+=n
            if remaining is not None:remaining-=n
            if not complete:
                break
        complete=all(get_meta(db,"complete:"+q) for q in QUEUES)
        counts={"batches":db.execute("SELECT count(*) FROM batches").fetchone()[0],
                "pairs":db.execute("SELECT count(*) FROM pair_data").fetchone()[0],
                "scenes":db.execute("SELECT count(*) FROM scenes").fetchone()[0]}
        if complete:
            # Foreign-key and integrity checks before sealing the global graph.
            if db.execute("PRAGMA integrity_check").fetchall()!=[("ok",)] or db.execute("PRAGMA foreign_key_check").fetchone():
                raise RuntimeError("Candidate graph integrity check failed")
            with db:
                set_meta(db,"sealed",True)
                set_meta(db,"sealed_counts",counts)
        db.execute("PRAGMA busy_timeout=1000")
        wal=db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        return {"complete":complete,"new_batches":fresh,**counts,"wal_checkpoint":wal,"catalog_workers":catalog_workers,"catalog_metrics":dict(getattr(index,"metrics",{})),"storage":storage_metrics(data)}

def load_contract(data,graph):
    saved=read_json(data/"run.json")
    if saved["run_id"]!=digest(saved["contract"])[:24] or saved["contract"]["version"]!=VERSION:
        raise ValueError("Run contract identity changed")
    if saved["contract"]["code_sha256"]!=bundle_identity():
        raise ValueError("Run code identity changed")
    verify_handoff(data,saved)
    with closing(open_graph(graph,True)) as db:
        if get_meta(db,"run_id")!=saved["run_id"] or not get_meta(db,"sealed"):
            raise RuntimeError("Both queues must complete planning before extraction or export")
    return saved

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage",choices=("plan","extract","repair","export","audit","all","status"),default="status")
    parser.add_argument("--execute",action="store_true")
    parser.add_argument("--data-dir",type=Path,default=HERE/"data_v434")
    parser.add_argument("--pilot-rows-per-queue",type=int,
                        help="Seal only a dedicated test subset of the first source in EACH queue; use a separate --data-dir.")
    parser.add_argument("--backend",choices=("mpc",),default="mpc",help="Default provider; dynamic configuration controls execution pools.")
    parser.add_argument("--runtime-config",type=Path,default=HERE/"runtime_config.json")
    parser.add_argument("--allow-gee",action="store_true",help="Explicit future authorization; disabled for current MPC-only tests.")
    parser.add_argument("--max-scene-attempts",type=int,default=3,
                        help="Maximum total published attempts per scene across invocations.")
    parser.add_argument("--retry-permanent",action="store_true",help="Explicitly retry even nonretryable asset failures, within the attempt cap.")
    parser.add_argument("--allow-incomplete-export",action="store_true",help="Export a versioned partial-data revision after all scenes have been processed.")
    parser.add_argument("--scene-memory-gib",type=float,default=8.0)
    parser.add_argument("--checkpoint-blocks",type=int,default=16)
    parser.add_argument("--checkpoint-seconds",type=float,default=1.0)
    parser.add_argument("--http-timeout",type=int,default=45)
    parser.add_argument("--connect-timeout",type=int,default=15)
    parser.add_argument("--abort-stall-seconds",type=int,default=1800,
                        help="Exit only this process after this many seconds without scene or checkpoint progress; 0 disables.")
    parser.add_argument("--scene-stall-seconds",type=int,default=1800,
                        help="Exit only this run if ANY active scene stops progressing; 0 disables.")
    parser.add_argument("--progress-batches",type=int,default=25)
    parser.add_argument("--max-plan-batches",type=int)
    parser.add_argument("--max-scenes",type=int)
    parser.add_argument("--max-export-batches",type=int)
    parser.add_argument("--workers",type=int,default=24)
    parser.add_argument("--cache-mb",type=int,default=2048)
    parser.add_argument("--handles",type=int,default=128)
    parser.add_argument("--input-cache-mb",type=int,default=4096)
    parser.add_argument("--stall-seconds",type=int,default=180)
    parser.add_argument("--geometry-chunk",type=int,default=4096)
    parser.add_argument("--max-scene-pairs",type=int,default=500000)
    parser.add_argument("--max-scene-cells",type=int,default=1000000)
    parser.add_argument("--min-free-gib",type=float,default=30)
    parser.add_argument("--disk-guard-gib",type=float,default=2,help="Additional free-space safety margin above minimum.")
    args=parser.parse_args()
    data=args.data_dir.resolve()
    graph=data/"graph.sqlite"
    if data==HERE or not data.is_relative_to(HERE):
        parser.error("Use a dedicated V4.2 data directory under mpc_v434")
    if args.stage=="status":
        if not graph.exists():
            print("No V4.2 graph exists; no work started.")
            return
        with closing(open_graph(graph,True)) as db:
            states=Counter(result["status"] for _,result in existing_results(data/"sparse"))
            print(mpc.json_text({"run_id":get_meta(db,"run_id"),"sealed":get_meta(db,"sealed"),
                "pilot_rows_per_queue":get_meta(db,"pilot_rows"),
                "queue_batches":db.execute("SELECT queue,count(*),sum(input_rows),sum(pair_count) FROM batches GROUP BY queue").fetchall(),
                "processed_scenes":sum(states.values()),"scene_states":dict(states),
                "pending_recovery_scenes":sum(1 for _ in pending_keys(data/"sparse")),"storage":storage_metrics(data)}))
        return
    if args.stage=="audit":
        if not graph.exists():parser.error("No V4.2 graph exists")
        mpc.load_backend()
        # This is the V4.1 writer guard only; audit must not race an active repair.
        with closing(sqlite3.connect((data/"writer.sqlite").as_uri()+"?mode=rw",uri=True,timeout=0)) as guard:
            guard.execute("BEGIN IMMEDIATE")
            saved=load_contract(data,graph)
            result=audit_sparse(graph,data/"sparse")
            print(mpc.json_text(result),flush=True)
            if args.execute:mpc.save_json(data/"audit_manifest.json",{"run_id":saved["run_id"],**result})
        return
    if not args.execute:
        parser.error("Explicit --execute required for writing stages")
    if (min(args.workers,args.cache_mb,args.input_cache_mb,
            args.geometry_chunk,args.max_scene_pairs,args.max_scene_cells,args.max_scene_attempts,
            args.checkpoint_blocks,args.http_timeout,args.connect_timeout,args.progress_batches)<1
            or min(args.handles,args.stall_seconds,args.abort_stall_seconds,args.scene_stall_seconds,args.min_free_gib)<0
            or args.scene_memory_gib<=0 or args.checkpoint_seconds<=0 or args.min_free_gib<30 or args.disk_guard_gib<0
            or any(x is not None and x<1 for x in (args.pilot_rows_per_queue,args.max_plan_batches,args.max_scenes,args.max_export_batches))):
        parser.error("Invalid tuning or limit parameters")
    if args.pilot_rows_per_queue is not None and data==HERE/"data_v434":
        parser.error("Pilot requires a distinct --data-dir under mpc_v434")
    configuration=load_config(args.runtime_config)
    args.catalog_workers=configuration["global"]["catalog_workers"]
    if configuration["gee"]["enabled"] and not args.allow_gee:
        parser.error("GEE network not authorized for this invocation")
    args.min_free_gib=max(args.min_free_gib,configuration["global"]["min_free_gib"])
    args.disk_guard_gib=max(args.disk_guard_gib,configuration["global"]["disk_guard_gib"])
    args.min_free_gib+=args.disk_guard_gib
    pilot=args.pilot_rows_per_queue
    if (data/"run.json").exists():pilot=read_json(data/"run.json")["contract"].get("pilot_rows")
    if pilot is None:old_writer_check()
    data.mkdir(parents=True,exist_ok=True)
    free_check(data,args.min_free_gib)
    mpc.load_backend()
    # Protect only this V4 run against a second writer; cross-version handoff is manual.
    with closing(sqlite3.connect(data/"writer.sqlite",timeout=0)) as guard:
        guard.execute("BEGIN IMMEDIATE")
        if args.stage in ("plan","all"):
            if (data/"run.json").exists() and args.pilot_rows_per_queue is None:
                args.pilot_rows_per_queue=read_json(data/"run.json")["contract"].get("pilot_rows")
            planned,specs=preflight(args.pilot_rows_per_queue)
            saved=contract_for(data,specs,args.pilot_rows_per_queue)
            apply_science(args,saved["contract"]["science"])
            summary=plan_stage(args,data,graph,saved,planned)
            mpc.save_json(data/"plan_progress.json",summary)
            print(mpc.json_text(summary),flush=True)
            if args.stage=="plan" or not summary["complete"]:
                return
        saved=load_contract(data,graph)
        apply_science(args,saved["contract"]["science"])
        args.pilot_rows_per_queue=saved["contract"].get("pilot_rows")
        if args.stage in ("extract","repair","all"):
            free_check(data,args.min_free_gib)
            args.repair_only=args.stage=="repair"
            with FrozenBandCache(data/"pixels.sqlite") as cache:
                summary=schedule(graph,data/"sparse",args,cache,args.max_scenes)
            mpc.save_json(data/"extract_progress.json",summary)
            print(mpc.json_text(summary),flush=True)
            # "all" now means plan + extract. Compatibility export is opt-in.
            return
        if args.stage=="export":
            if not configuration["global"]["export_enabled"]:raise RuntimeError("Compatibility export disabled in runtime_config")
            free_check(data,args.min_free_gib)
            audit=audit_sparse(graph,data/"sparse")
            if audit["counts"].get("pending_scenes",0):
                raise RuntimeError("Uncommitted scene checkpoints exist; finish recovery before export.")
            if not audit["all_processed"] or (not audit["all_complete"] and not args.allow_incomplete_export):
                raise RuntimeError("Export requires complete scenes; use --allow-incomplete-export only for explicitly partial results.")
            revision=data/"compatible"/audit["revision"]
            revision.mkdir(parents=True,exist_ok=True)
            marker={"run_id":saved["run_id"],"audit":audit}
            if (revision/"export_revision.json").exists():
                existing=read_json(revision/"export_revision.json")
                if existing["run_id"]!=saved["run_id"] or existing["audit"]["revision"]!=audit["revision"]:
                    raise ValueError("Existing export revision differs")
            else:
                mpc.save_json(revision/"export_revision.json",marker)
            summary=export_all(graph,data/"sparse",revision,args,saved["run_id"],args.max_export_batches,
                               contract=saved["contract"])
            summary["revision"]=audit["revision"]
            summary["storage"]=storage_metrics(data)
            mpc.save_json(data/"export_progress.json",summary)
            print(mpc.json_text(summary),flush=True)

if __name__=="__main__":
    if len(sys.argv)>1 and sys.argv[1]=="time-recheck":
        from v31_utilities import utility_main
        utility_main(sys.argv[1:])
    else:
        main()
