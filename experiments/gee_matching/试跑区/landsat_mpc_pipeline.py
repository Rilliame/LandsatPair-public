"""Landsat Collection 2 Level-2 水质匹配（Microsoft Planetary Computer）。

运行环境建议 Python 3.11 或 3.13。先在虚拟环境安装依赖：
    python -m pip install "rasterio>=1.4,<2" "pystac-client>=0.8,<1" "planetary-computer>=1,<2" "shapely>=2,<3" "pyarrow>=18" numpy
Windows 上虚拟环境宜放在英文路径，避免部分 GDAL 版本读取中文路径中的证书失败。

修改下方设置，或从命令行指定输入与输出：
    python landsat_mpc_pipeline.py --input observations.parquet --output result_3x3
    python landsat_mpc_pipeline.py --input observations.parquet --output result_5x5 --size 5 --workers 4
    python landsat_mpc_pipeline.py --input ph.parquet alkalinity.parquet --output result_all

输入至少有 record_id、longitude、latitude、date_label 四列。record_id 在整个输入中唯一，
经纬度为 WGS84 原始坐标，date_label 为 YYYY-MM-DD。可选 sample_timestamp_utc 须带时区。
其余观测字段原样保留。坐标或日期缺失的记录保留并标记，供后续核查。

默认一次完成索引、匹配、提取和合并。--mode index 可预建索引，--mode match 使用已有索引
跳过在线 STAC 查询。像元读取仍访问 MPC 的 COG。原参数重跑会校验并跳过已完成批次。
当前批次中已保存的影像景也会复用。单景读到一半中断时，下次会重读该景的未保存结果。
多文件按 --input 中的顺序逐个处理。传目录时按路径排序，输入分片须使用相同字段结构。
修改时间窗、传感器、Tier、邻域或水体规则时，请指定新的输出目录。仅调并发时可以续跑。
默认检索 Tier 1 和 Tier 2。窗口内每个候选产品独立配对并提取，同景的不同版本也保留。
QA/MNDWI 只标注筛选结果。缺格、云和九格均不通过的配对仍写入主表。
九格保存产品提供的光学 DN、地表反射率和可对齐的地表温度。异网格波段只记元数据。
pair_id / pixel_id 是源内唯一键，product_pair_id / product_pixel_id 用于匹配 GEE 同一产品。
本版新增候选和波段字段，请用新输出目录。仅复现 Tier 1 搜索时传 --no-include-tier2。
同一续跑任务须保持输入文件内容及顺序。整份输入文件完成后，续跑只核查其输出，无需再解码输入行。

结果保存在 batches/，启用合并时也会生成 combined/ 中的四张 Parquet 表。
run_manifest.json 记录每批时间与读取块数。worker_seconds 是工作线程耗时之和，
decoded_bytes 是解码后的数据量。run_summary.json 记录本次运行的实际墙钟时间。
"""

from pathlib import Path


# ===== 前置设置：通常只改这里。相对路径都以这个脚本所在目录为基准。 =====
INPUT_PARQUET = Path("observations.parquet")     # 单文件、分片目录，或按序填写 (Path("a.parquet"), Path("b.parquet"))。
OUTPUT_DIR = Path("mpc_result_3x3")              # 每套科学设置使用独立输出目录。
INDEX_FILE = Path("mpc_landsat_catalog.sqlite") # 可在不同邻域实验间共用。换新索引时使用新输出目录。
SEARCH_DAYS = 10                                # 实测时刻/日期两侧的候选窗口。日期不明时区仍保留 ±14 小时余量。
NEIGHBORHOOD = 3                                # 3 或 5，写出全部原生格位。
MISSIONS_TO_USE = ("LT04", "LT05", "LE07", "LC08", "LC09")
INCLUDE_TIER2 = True                            # 完整留存口径默认检索 Tier 1 和 Tier 2。
WATER_RULE = None                               # None 仅提取。也可设 "qa_water"、"mndwi"、"and" 或 "or"。
MIN_MNDWI = None                                # 使用 MNDWI 规则时填阈值，如 0.0。
MAX_DISTANCE_M = None                           # 可选。仅约束邻域最近合格格，单位为米。
BATCH_SIZE = 200                                # 每批观测数。受内存和影像密度影响。
SCENE_WORKERS = 2                               # 同一进程同时读的景数。每景波段串行，共享此上限。
CACHE_MB = 256                                  # 原生图块内存缓存预算。0 关闭。跨批可复用尚在缓存中的图块。
INDEX_TILE_DEGREES = 5                          # 建目录索引的空间分区，时间按月。像元位置仍用原始经纬度。
MAX_INDEX_PAGES = 100                           # 单格单月分页保护。超过即停止，索引不会写入残页。
COMBINE_TABLES = True                           # 同时生成四张合并表。磁盘紧张可设 False，仅保留分批表。
# ===== 前置设置结束 =====

import argparse
from bisect import bisect_left
from collections import Counter, OrderedDict, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from functools import lru_cache
import hashlib
from itertools import islice
import json
import math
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
CATALOG_START = datetime(1982, 8, 22, tzinfo=timezone.utc)  # 官方目录公布的最早影像日期。
# 平台映射覆盖全部卫星，筛选范围由上面的 MISSIONS_TO_USE 单独控制。
PLATFORMS = {"landsat-4": "LT04", "landsat-5": "LT05", "landsat-7": "LE07", "landsat-8": "LC08", "landsat-9": "LC09"}
SENSORS = {"LT04": "TM", "LT05": "TM", "LE07": "ETM", "LC08": "OLI_TIRS", "LC09": "OLI_TIRS"}
BLOB_HOST = "landsateuwest.blob.core.windows.net"
TABLE_NAMES = ("observations", "candidate_scenes", "native_pixels", "selection")
REQUIRED_INPUT = ("record_id", "longitude", "latitude", "date_label")
PIPELINE_VERSION = 2
SCENE_CHECKPOINT_VERSION = 1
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


def batches(items, size):
    for start in range(0, len(items), size):
        yield items[start:start + size]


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
    # 只接受带显式时区的时刻。-00:00 代表未知偏移，仍按日期走原有不确定区间。
    if isinstance(value, str):
        if not value.strip() or value.endswith("-00:00"):
            return None
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    return value.astimezone(timezone.utc) if isinstance(value, datetime) and value.utcoffset() is not None else None


def prepare_observations(table, days):
    records = table.select([*REQUIRED_INPUT, "sample_timestamp_utc"]).to_pylist()
    identities = set()
    for row in records:
        key = row["record_id"]
        if not isinstance(key, str) or not key.strip() or key in identities:
            raise ValueError("record_id 必须是非空字符串，且不能重复。")
        identities.add(key)
        coordinates_ok = all(
            isinstance(row[name], (int, float)) and math.isfinite(row[name]) and abs(row[name]) <= bound
            for name, bound in (("longitude", 180), ("latitude", 90))
        )
        row["sample_timestamp_utc"] = parse_instant(row["sample_timestamp_utc"])
        day = row["date_label"]
        if isinstance(day, date) and not isinstance(day, datetime):
            day = row["date_label"] = day.isoformat()
        try:
            date_ok = isinstance(day, str) and date.fromisoformat(day).isoformat() == day
        except ValueError:
            date_ok = False
        if coordinates_ok and (date_ok or row["sample_timestamp_utc"] is not None):
            first, last = search_bounds(row, days)
            row.update(search_start_utc=first, search_end_utc_exclusive=last, discovery_status="no_candidate_scene")
        else:
            status = "invalid_coordinates" if not coordinates_ok else "missing_or_invalid_time"
            row.update(search_start_utc=None, search_end_utc_exclusive=None, discovery_status=status)
        row["candidate_count"] = 0
    return records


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
        if self.catalog is None:
            retries = Retry(total=3, status_forcelist=(429, 500, 502, 503, 504),
                            allowed_methods=("GET", "POST"), backoff_factor=1,
                            respect_retry_after_header=True)
            self.catalog = Client.open(STAC_URL, stac_io=StacApiIO(timeout=45, max_retries=retries))
        x, y, first = address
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
        self.metrics["index_downloaded_partitions"] += 1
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
            sleep(2 ** (attempt + 1))


def observations_with_status(table, records):
    for name, dtype in OBS_EXTRA:
        table = table.append_column(name, pa.array([row[name] for row in records], type=dtype))
    return table


def publish_batch(path, tables, manifest):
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


def scene_checkpoint_key(run_id, asset_id, bands, pairs):
    return stable_id(SCENE_CHECKPOINT_VERSION, run_id, asset_id, bands, sorted(pair["pair_id"] for pair in pairs))


def valid_scene_pixels(pixels, pairs, size):
    expected = {pair["pair_id"] for pair in pairs}
    return set(pixels) == expected and all(len(rows) == size ** 2 for rows in pixels.values())


def save_scene_checkpoint(db, batch, scene_key, pairs, pixels, size):
    if not valid_scene_pixels(pixels, pairs, size):
        raise RuntimeError(f"{pairs[0]['product_id']} 的原生格位数量与预期不符。")
    # 同一景的原生网格及对齐波段相同。波段结果和网格在一个事务中提交。
    grid = {name: pairs[0][name] for name in ("grid_crs", "grid_transform", "bands", "unaligned_bands")}
    payload = zlib.compress(json_text({"grid": grid, "pixels": pixels}).encode("utf-8"), 1)
    with db:
        db.execute("INSERT OR REPLACE INTO scenes VALUES (?, ?, ?, ?)",
                   (batch, scene_key, hashlib.sha256(payload).hexdigest(), payload))


def restore_scene_checkpoint(db, batch, scene_key, pairs, size):
    saved = db.execute("SELECT sha256, payload FROM scenes WHERE batch=? AND scene_key=?",
                       (batch, scene_key)).fetchone()
    if saved is None:
        return None
    digest, payload = saved
    if hashlib.sha256(payload).hexdigest() == digest:
        result = json.loads(zlib.decompress(payload))
        pixels = result["pixels"]
        if valid_scene_pixels(pixels, pairs, size):
            for pair in pairs:
                pair.update(result["grid"])
            return pixels
    print(f"{batch} {pairs[0]['product_id']} 的场景断点校验失败，将重新读取。", flush=True)
    return None


def run_batch(table, records, index, pool, cache, args, target, run_id, checkpoints):
    started = perf_counter()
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
    by_record = {row["record_id"]: row for row in records}
    metrics, pixels = Counter(), {}
    before = perf_counter()
    pending = {}
    for asset_id, scene_pairs in by_scene.items():
        key = scene_checkpoint_key(run_id, asset_id, assets[asset_id], scene_pairs)
        saved = restore_scene_checkpoint(checkpoints, target.name, key, scene_pairs, args.size)
        if saved is None:
            pending[asset_id] = key
        else:
            pixels.update(saved)
            metrics["scene_checkpoints_reused"] += 1
    # 只使用一个景线程池。按完成顺序提交断点，某景失败时仍保存当前并发组中的其他成功景。
    for group in batches(list(pending), args.workers):
        futures = {pool.submit(read_scene, assets[key], by_scene[key], by_record, args.size, cache): key for key in group}
        first_error = None
        for job in as_completed(futures):
            asset_id = futures[job]
            try:
                data, details = job.result()
            except Exception as error:
                if first_error is None:
                    first_error = error
                continue
            save_scene_checkpoint(checkpoints, target.name, pending[asset_id], by_scene[asset_id], data, args.size)
            pixels.update(data)
            metrics.update(details)
            metrics["scene_checkpoints_written"] += 1
        if first_error is not None:
            raise first_error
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
    manifest = {
        "run_id": run_id, "batch": target.name, "backend": "Microsoft Planetary Computer",
        "neighborhood_size": args.size, "lookup_groups": lookup_count, "unique_scenes": len(by_scene),
        "discovery_status": dict(Counter(row["discovery_status"] for row in records)),
        "stac_metrics": dict(index.metrics - before_metrics),
        "raster_metrics": {key: round(value, 3) for key, value in metrics.items()},
        "discovery_seconds": round(discovery_seconds, 3), "extraction_seconds": round(extraction_seconds, 3),
        "elapsed_seconds_before_parquet": round(perf_counter() - started, 3),
    }
    publish_batch(target, tables, manifest)
    # 正式批次已经原子发布，随后才释放其临时断点。中断时最多留下可清理的重复数据。
    with checkpoints:
        checkpoints.execute("DELETE FROM scenes WHERE batch=?", (target.name,))
    print(f"{target.name} 完成：{len(records)} 条观测，{len(pairs)} 个候选配对，{perf_counter() - started:.2f} 秒", flush=True)
    return manifest


def verify_batch(path, run_id):
    manifest = json.loads((path / "run_manifest.json").read_text(encoding="utf-8"))
    if (manifest.get("run_id"), manifest.get("batch"), set(manifest.get("sha256", {}))) != (run_id, path.name, set(TABLE_NAMES)):
        raise ValueError(f"批次清单不匹配：{path}")
    for name in TABLE_NAMES:
        part = path / f"{name}.parquet"
        if file_sha256(part) != manifest["sha256"][name]:
            raise ValueError(f"批次校验和不匹配：{path / name}")
        if pq.read_metadata(part).num_rows != manifest["rows"][name]:
            raise ValueError(f"批次清单行数不匹配：{path / name}")
    return manifest


def input_files(sources):
    files = []
    for source in sources:
        paths = sorted(source.rglob("*.parquet")) if source.is_dir() else [source]
        if not paths or any(not path.is_file() for path in paths):
            raise FileNotFoundError(f"找不到输入 Parquet：{source}")
        files.extend(path.resolve() for path in paths)
    if len(set(files)) != len(files):
        raise ValueError("输入清单包含重复的 Parquet 路径。")
    schemas = [pq.read_schema(path) for path in files]
    if any(not schema.equals(schemas[0]) for schema in schemas):
        raise ValueError("输入 Parquet 分片的字段结构不同。")
    names = set(schemas[0].names)
    if set(REQUIRED_INPUT) - names:
        raise ValueError(f"输入缺字段：{sorted(set(REQUIRED_INPUT) - names)}")
    if names.intersection(name for name, _ in OBS_EXTRA):
        raise ValueError("输入已带匹配结果字段，请使用原始观测表。")
    return files


def iter_input(files, batch_size, index_only):
    for path in files:
        with closing(pq.ParquetFile(path)) as source:
            columns = None
            if index_only:
                columns = list(REQUIRED_INPUT)
                if "sample_timestamp_utc" in source.schema_arrow.names:
                    columns.append("sample_timestamp_utc")
            for batch in source.iter_batches(batch_size=batch_size, columns=columns):
                table = pa.Table.from_batches([batch])
                if "sample_timestamp_utc" not in table.column_names:
                    table = table.append_column("sample_timestamp_utc", pa.nulls(table.num_rows, STAMP))
                yield table


def verify_observation_ids(files):
    # 预检整个输入，SQLite 唯一索引避免在百万级数据上常驻所有 ID。
    with closing(sqlite3.connect("")) as db:
        db.execute("CREATE TABLE records (id TEXT PRIMARY KEY) WITHOUT ROWID")
        for path in files:
            with closing(pq.ParquetFile(path)) as source, db:
                for batch in source.iter_batches(columns=["record_id"], batch_size=65536):
                    ids = batch.column(0).to_pylist()
                    if any(not isinstance(record_id, str) or not record_id.strip() for record_id in ids):
                        raise ValueError(f"{path.name}: record_id 必须是非空字符串。")
                    try:
                        db.executemany("INSERT INTO records VALUES (?)", ((record_id,) for record_id in ids))
                    except sqlite3.IntegrityError as error:
                        raise ValueError(f"{path.name}: record_id 在完整输入中重复。") from error


def configure_run(args, files, index):
    # 工作者数量和缓存大小只影响执行速度，可以在同一输出内修改。科学参数和输入变化必须另开目录。
    settings = {
        "version": PIPELINE_VERSION, "index": str(args.index), "index_id": index.identity,
        "retention_schema": RETENTION_SCHEMA_VERSION,
        "tile_degrees": INDEX_TILE_DEGREES,
        "source_files": [{"path": str(path), "sha256": file_sha256(path)} for path in files],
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
        verify_observation_ids(files)
        save_json(marker, {"run_id": run_id, "settings": settings})
    return run_id


def merge_batches(root, run_id, batches_done):
    output = root / "combined"
    if output.exists():
        summary = json.loads((output / "summary.json").read_text(encoding="utf-8"))
        if summary["run_id"] != run_id or summary["batches"] != len(batches_done):
            raise ValueError("已有合并表与本次运行范围不匹配。")
        for name in TABLE_NAMES:
            if file_sha256(output / f"{name}.parquet") != summary["sha256"][name]:
                raise ValueError(f"已有合并表校验失败：{name}")
        return
    with tempfile.TemporaryDirectory(prefix="merge-", dir=root) as pending:
        stage = Path(pending)
        summary = {"run_id": run_id, "batches": len(batches_done), "rows": {}, "sha256": {}}
        for name in TABLE_NAMES:
            path = stage / f"{name}.parquet"
            schema = pq.read_schema(batches_done[0][0] / f"{name}.parquet")
            with pq.ParquetWriter(path, schema, compression="zstd") as writer:
                for folder, _ in batches_done:
                    with closing(pq.ParquetFile(folder / f"{name}.parquet")) as source:
                        for batch in source.iter_batches(batch_size=65536):
                            writer.write_batch(batch)
            expected = sum(manifest["rows"][name] for _, manifest in batches_done)
            if pq.read_metadata(path).num_rows != expected:
                raise RuntimeError(f"{name} 合并回读行数不符。")
            summary["rows"][name] = expected
            summary["sha256"][name] = file_sha256(path)
        save_json(stage / "summary.json", summary)
        stage.rename(output)


def resume_file_prefix(source, folders, completed, run_id):
    """用文件元数据与已发布批次定位断点，完成的文件无需再次解码。"""
    total_rows = pq.read_metadata(source).num_rows
    verified_rows = 0
    verified_batches = 0
    while verified_rows < total_rows:
        target = folders / f"batch_{len(completed) + 1:06d}"
        if not target.exists():
            break
        manifest = verify_batch(target, run_id)
        rows = manifest["rows"]["observations"]
        if rows <= 0 or verified_rows + rows > total_rows:
            raise ValueError(f"批次行数与输入文件边界不一致：{target}")
        completed.append((target, manifest))
        verified_rows += rows
        verified_batches += 1
    return total_rows, verified_rows, verified_batches


def run(args):
    sources = (args.input,) if isinstance(args.input, Path) else args.input
    if any(source.is_dir() and args.output.is_relative_to(source) for source in sources):
        raise ValueError("输出目录应与输入分片目录分开，避免下次把结果读作输入。")
    started = perf_counter()
    files = input_files(sources)
    args.index.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(args.index, timeout=30)) as db:
        index = SceneIndex(db, INDEX_TILE_DEGREES, MAX_INDEX_PAGES, allow_fetch=args.mode != "match")
        if args.mode == "index":
            verify_observation_ids(files)
            visited = set()
            with closing(iter_input(files, args.batch_size, True)) as tables:
                for table in tables:
                    for row in prepare_observations(table, args.search_days):
                        for address in tile_months(row, index.width):
                            if address not in visited:
                                index.get(address)
                                visited.add(address)
            print(f"索引完成：{len(visited)} 个格网月份，{dict(index.metrics)}", flush=True)
            return
        args.output.mkdir(parents=True, exist_ok=True)
        folders = args.output / "batches"
        folders.mkdir(exist_ok=True)
        # 独立 SQLite 锁只在程序运行期间持有，避免两个进程同时写同一批目录。
        with closing(sqlite3.connect(args.output / "writer.sqlite", timeout=0)) as writer_lock:
            writer_lock.execute("BEGIN IMMEDIATE")
            run_id = configure_run(args, files, index)
            completed = []
            new_batches = 0
            new_counts = Counter()
            cache = BlockCache(args.cache_mb)
            with (closing(sqlite3.connect(args.output / "scene_checkpoints.sqlite")) as checkpoints,
                  ThreadPoolExecutor(max_workers=args.workers) as pool):
                checkpoints.execute("""CREATE TABLE IF NOT EXISTS scenes (
                    batch TEXT, scene_key TEXT, sha256 TEXT NOT NULL, payload BLOB NOT NULL,
                    PRIMARY KEY (batch, scene_key)) WITHOUT ROWID""")
                for ordinal, source in enumerate(files, 1):
                    total_rows, finished_rows, finished_batches = resume_file_prefix(source, folders, completed, run_id)
                    print(f"文件 {ordinal}/{len(files)} {source.name}：{total_rows} 行，已校验 {finished_rows} 行。", flush=True)
                    if finished_rows == total_rows:
                        continue
                    # 显式关闭生成器，这样场景失败或 Ctrl+C 时也会释放 Parquet 文件句柄。
                    with closing(iter_input((source,), args.batch_size, False)) as tables:
                        for table in islice(tables, finished_batches, None):
                            target = folders / f"batch_{len(completed) + 1:06d}"
                            if target.exists():
                                manifest = verify_batch(target, run_id)
                                print(f"{target.name} 校验通过，跳过。", flush=True)
                            else:
                                records = prepare_observations(table, args.search_days)
                                manifest = run_batch(table, records, index, pool, cache, args, target, run_id, checkpoints)
                                new_batches += 1
                                new_counts.update(manifest["rows"])
                            if manifest["rows"]["observations"] != table.num_rows:
                                raise ValueError(f"批次行数与当前输入不一致：{target}")
                            completed.append((target, manifest))
                            finished_rows += table.num_rows
                    if finished_rows != total_rows:
                        raise ValueError(f"输入文件行数在执行期间改变：{source}")
            if not completed:
                raise ValueError("输入表为空。")
            if args.combine:
                merge_batches(args.output, run_id, completed)
            totals = Counter()
            for _, manifest in completed:
                totals.update(manifest["rows"])
            save_json(args.output / "run_summary.json", {
                "run_id": run_id, "total_batches": len(completed), "rows": dict(totals),
                "new_batches_this_invocation": new_batches, "new_rows": dict(new_counts),
                "wall_seconds": round(perf_counter() - started, 3),
            })
            print(f"处理完成：{len(completed)} 批，{dict(totals)}", flush=True)


def main():
    root = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", choices=("all", "index", "match"), default="all",
                        help="all 建索引并提取；index 只建索引；match 用已有索引提取")
    parser.add_argument("--input", type=Path, nargs="+", action="extend",
                        help="一个或多个 Parquet 文件或分片目录，按传入顺序处理")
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
    if args.input is None:
        configured = (INPUT_PARQUET,) if isinstance(INPUT_PARQUET, (str, Path)) else INPUT_PARQUET
        args.input = [root / Path(path) for path in configured]
    if not args.input:
        parser.error("请输入至少一个 Parquet 文件或分片目录。")
    args.input = [path.resolve() for path in args.input]
    args.output, args.index = args.output.resolve(), args.index.resolve()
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
