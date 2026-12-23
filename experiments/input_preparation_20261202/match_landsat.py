"""按当前实验方案，将实测水质记录与 Landsat 影像匹配。

【Python 依赖】复制本文件到服务器后，在实际运行脚本的 Python 环境中安装：
    python -m pip install "earthengine-api>=1.7.18,<2" "pyarrow>=22,<25" tzdata

    earthengine-api（代码中 import ee）   连接 Google Earth Engine、检索影像和提取像元。
    pyarrow（代码中 import pyarrow）      读取实测样本并写出 Parquet 结果。
    tzdata（由 zoneinfo 使用）            为缺少系统时区数据库的环境提供 UTC 等时区数据。

pip 会一并安装这些包所需的间接依赖。其余导入来自 Python 标准库。
本机试跑版本为 Python 3.13.12、earthengine-api 1.7.18、pyarrow 24.0.0、tzdata 2025.3。
在 VS Code 中，安装依赖和运行脚本应使用同一个 Python 解释器。可用以下命令检查：
    python -c "import sys, ee, pyarrow; from zoneinfo import ZoneInfo; print(sys.executable, ee.__version__, pyarrow.__version__, ZoneInfo('UTC'))"

【GEE 配置】
运行环境需提前配置有权使用 Earth Engine 的凭据，例如应用默认凭据（ADC）。
Cloud 项目 ID 在文件顶部的 DEFAULT_GEE_PROJECT 中填写。
优先级从高到低为 --project、环境变量 GEE_PROJECT、文件中的 DEFAULT_GEE_PROJECT。

【输入】--samples 接受单个 Parquet 或只含观测分片的目录。目录只按 source-N.parquet
的整数编号读取，分片内部保持物理行序。最低需要以下四列：
    record_id   非空唯一字符串。即使经纬度和日期相同，也保留不同记录。
    longitude   WGS84 经度，数值，单位为度。
    latitude    WGS84 纬度，数值，单位为度。
    date_label  实测当地日期，YYYY-MM-DD 字符串。
    可选 sample_timestamp_utc 为带时区的 Arrow timestamp，仅可靠时间填写，否则留空。
    可选 sample_phase 为 diagnostic 或 comparison，省略时全部归入 comparison。
    可选 sample_order 为分批时的排序整数，省略时按 Parquet 原始行顺序。

【运行】以下命令处理文件中全部记录，并同时输出两种像元筛选结果：
    python 最终代码match_landsat.py --samples observations.parquet --output landsat_run --phase all --all-batches --search-days 10 --water-rule and --min-mndwi 0
将输入和输出路径替换为实际值。常用默认参数见文件顶部。
日常运行默认处理输入的全部阶段和批次。指定 --phase 和 --batch 可以单独检查某一批。
在 VS Code 直接运行且本文件旁有 test_observations.parquet 时，将用该文件试跑，
结果写入同目录下的 test_match_results_v3。
上例的水体条件是 QA Water 位为真且 MNDWI ≥ 0，同时要求像元质量通过。
两种策略分别为“只看中心格”和“在 3×3 中取离实测点最近的合格格”。
每个配对独立应用规则。若一条观测有多景候选，各景都保留。
仅提取候选和九格数据时，去掉 --water-rule and --min-mndwi 0。
默认检索 Tier 1 和 Tier 2，并提取窗口内的每个候选产品，包括同景不同版本。
QA/MNDWI 只标注筛选结果。云、雪、填充、无合格格及缺值配对均保留在主表。
九格保存产品提供的光学 DN、地表反射率和可对齐的地表温度。不重采样异网格波段。
pair_id / pixel_id 是源内唯一键。product_pair_id / product_pixel_id 用于跨平台核对同一产品。
本版新增候选和波段字段，请用新输出目录。仅复现 Tier 1 搜索时传 --no-include-tier2。

【输出】--output 下按阶段和批次写入四表，例如 comparison/batch_001/：
    observations.parquet      每条实测记录一行，含检索区间及无候选状态。
    candidate_scenes.parquet  每个实测记录–影像配对一行，含时间差和原生网格。
    native_pixels.parquet     每个配对固定九行，含坐标、DN、反射率、QA、MNDWI。
    selection.parquet         每个配对有中心格和最近合格格两条规则结果。
                              仅提取时此表保留字段结构，行数为零。
    run_manifest.json         记录本批次的参数、行数和文件哈希。

【续跑】用原输入和原规则重跑同一命令，--all-batches 会校验并跳过已完成批次。
修改时间窗口、输入、批大小、传感器范围或规则时，使用新的 --output 目录。
--workers 控制全进程的 GEE 请求并发，--parallel-batches 控制同时处理的批数。
终端实时显示分片、候选检索提交与返回、像元提取、写入和重试。
异常记录写入相应批次的 input_anomalies.parquet，含来源文件、原字段、从 1 开始的行号和原因。
缺失或重复 ID 的记录只进入异常表。其他有唯一 ID 的拒配记录也在观测表保留状态。
无法读取的分片等文件问题汇总在 input_file_anomalies.json，其余可读分片继续处理。
"""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import date, datetime, time, timedelta, timezone
from functools import lru_cache
import hashlib
import json
import math
import re
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
from threading import Lock
from time import perf_counter, sleep

import ee
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
PROGRESS_LOCK = Lock()

# ===== 可改默认参数（也可由同名命令行参数覆盖）=====
DEFAULT_GEE_PROJECT = "example-gee-project-alt"  # 在这里填写 Earth Engine 项目 ID。
DEFAULT_SEARCH_DAYS = 10       # 实测时刻或日期可能区间的两侧各检索 10 天。
DEFAULT_BATCH_SIZE = 25        # 每批实测记录数。
DEFAULT_WORKERS = 4            # 整个进程共享的 GEE 请求线程上限。
DEFAULT_PARALLEL_BATCHES = 1   # 同时运行的批次数，默认逐批处理。

# Landsat 4/5/7/8/9 Collection 2 Level-2。完整留存口径默认包括 Tier 1 和 Tier 2。
DEFAULT_INCLUDE_TIER2 = True
MISSIONS = ("LT04", "LT05", "LE07", "LC08", "LC09")
SR = tuple(f"SR_B{i}" for i in range(1, 8))
QA = ("QA_PIXEL", "QA_RADSAT", "SR_CLOUD_QA", "SR_QA_AEROSOL", "SR_ATMOS_OPACITY", "ST_QA")
ST = ("ST_B6", "ST_B10")
SAMPLE_BANDS = SR + ST + QA
RETENTION_SCHEMA_VERSION = 2
INPUT_VALIDATION_VERSION = 1
ANOMALY_FIELDS = {"input_file", "input_row", "input_anomaly_reasons", "input_match_skipped"}
WGS84_LABELS = {"WGS84", "WGS 84", "WGS1984", "WGS 1984", "EPSG:4326", "EPSG:4326 (WGS84)"}
REQUIRED_INPUT = ("record_id", "longitude", "latitude", "date_label")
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
        print(f"[{datetime.now():%H:%M:%S}] [GEE·{stage}] {message}", flush=True)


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


def discover(observations, collections, executor, label="当前批次"):
    images = ee.ImageCollection([])
    for name in collections:
        def tag(image, prefix=name):
            return image.set("pilot_asset_id", ee.String(prefix + "/").cat(image.get("system:index")))
        images = images.merge(ee.ImageCollection(name).map(tag))

    def find(feature):
        scenes = images.filterBounds(feature.geometry()).filterDate(
            ee.Date(feature.get("start")), ee.Date(feature.get("end")),
        )
        return ee.Feature(None, {
            "query_index": feature.get("query_index"), "asset_ids": scenes.aggregate_array("pilot_asset_id"),
        })

    groups = list(batches(observations, 8))

    def discover_group(task):
        number, batch = task
        features = ee.FeatureCollection([
            ee.Feature(ee.Geometry.Point([obs["longitude"], obs["latitude"]]), {
                "query_index": index, "start": obs["search_start_utc"].isoformat(),
                "end": obs["search_end_utc_exclusive"].isoformat(),
            }) for index, obs in enumerate(batch)
        ])
        found = {}
        progress("提交", f"{label} 候选检索请求 {number}/{len(groups)}，{len(batch)} 条观测。")
        for feature in features.map(find).getInfo()["features"]:
            props = feature["properties"]
            found[batch[props["query_index"]]["record_id"]] = sorted(set(props["asset_ids"]))
        progress("返回", f"{label} 候选检索请求 {number}/{len(groups)}，返回 {len(found)} 条观测。")
        return found

    found = {}
    for group in executor.map(discover_group, enumerate(groups, 1)):
        found.update(group)
    if set(found) != {obs["record_id"] for obs in observations}:
        raise RuntimeError("Candidate discovery returned incomplete observation IDs")
    return found


@lru_cache(maxsize=4096)
def scene_metadata(asset_id):
    result = ee.Image(asset_id).getInfo()
    props = result["properties"]
    by_name = {band["id"]: band for band in result["bands"] if band["id"] in SAMPLE_BANDS}
    grid = next((by_name[name] for name in SR if name in by_name), None)
    if grid is None:
        raise ValueError(f"{asset_id}: no native surface reflectance grid available")
    # 只按共同原生网格取值。异网格的波段仍登记，配对和同网格波段继续保留。
    result["available_bands"] = [name for name in SAMPLE_BANDS if name in by_name]
    aligned = [name for name in result["available_bands"]
               if (by_name[name]["crs"], by_name[name]["crs_transform"]) == (grid["crs"], grid["crs_transform"])]
    return result, props, grid, aligned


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
                "image_properties_json": json_text(raw), "match_backend": "gee",
                "product_pair_id": product_pair_id, "available_bands": list(raw.get("available_bands", bands)),
                "unaligned_bands": sorted(set(raw.get("available_bands", bands)) - set(bands)),
            })
    return pairs


def scene_pixels(asset_id, pairs, observations, neighborhood_size=3):
    example = pairs[0]
    a, b, c, d, e, f = example["grid_transform"]
    determinant = a * e - b * d
    crs = example["grid_crs"]
    native = ee.Projection(crs, example["grid_transform"])
    metric = ee.Projection(crs)
    image = ee.Image(asset_id).select(example["bands"]).toInt32().unmask(MISSING, False)
    image = image.addBands(ee.Image.pixelCoordinates(native).rename(["grid_col", "grid_row"]))
    places = ee.List([ee.Dictionary({
        "pair_id": pair["pair_id"],
        "lon": observations[pair["record_id"]]["longitude"],
        "lat": observations[pair["record_id"]]["latitude"],
    }) for pair in pairs])

    def neighborhood(place):
        place = ee.Dictionary(place)
        point = ee.Geometry.Point([place.get("lon"), place.get("lat")])
        coords = point.transform(metric, 0.01).coordinates()
        x = ee.Number(coords.get(0)).subtract(c)
        y = ee.Number(coords.get(1)).subtract(f)
        # 逆仿射定位实测点所在的像元。行列取整后加 0.5 得到真实像元中心。
        col = x.multiply(e).subtract(y.multiply(b)).divide(determinant).floor()
        row = y.multiply(a).subtract(x.multiply(d)).divide(determinant).floor()

        def slot(index):
            # 按行编号，在该景原生栅格上取中心格及其邻域。
            i = ee.Number(index)
            radius = neighborhood_size // 2
            dc = i.mod(neighborhood_size).subtract(radius)
            dr = i.divide(neighborhood_size).floor().subtract(radius)
            cell_col, cell_row = col.add(dc), row.add(dr)
            u, v = cell_col.add(0.5), cell_row.add(0.5)
            cx, cy = u.multiply(a).add(v.multiply(b)).add(c), u.multiply(d).add(v.multiply(e)).add(f)
            center = ee.Geometry.Point([cx, cy], metric)
            lonlat = center.transform("EPSG:4326", 0.01).coordinates()
            return ee.Feature(center, {
                "pair_id": place.get("pair_id"), "pixel_number": i.add(1), "col_offset": dc, "row_offset": dr,
                "col": cell_col, "row": cell_row, "center_x": cx, "center_y": cy,
                "longitude": lonlat.get(0), "latitude": lonlat.get(1),
                "distance_m": point.distance(center, maxError=0.01),
            })

        return ee.List.sequence(0, neighborhood_size ** 2 - 1).map(slot)

    regions = ee.FeatureCollection(places.map(neighborhood).flatten())
    # 同时指定原生 CRS 和完整仿射参数，避免仅指定 30 m 分辨率导致网格错位。
    return image.reduceRegions(
        collection=regions, reducer=ee.Reducer.first(), crs=crs,
        crsTransform=example["grid_transform"], tileScale=2,
    ).map(lambda item: item.setGeometry(None))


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
    # 以 GEE 回传的像元坐标核对实际采样位置，防止落到相邻格。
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
    # 旧版已提交的 GEE 云批次使用格号生成像元 ID。
    pixel_key = offsets if pair.get("match_backend") else (props["pixel_number"],)
    row = dict(props, pixel_id=stable_id(pair["pair_id"], *pixel_key),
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


def fetch_pixels(pairs, observations, executor, label="当前批次"):
    by_asset = defaultdict(list)
    by_pair = {pair["pair_id"]: pair for pair in pairs}
    by_obs = {obs["record_id"]: obs for obs in observations}
    for pair in pairs:
        by_asset[pair["asset_id"]].append(pair)
    result = defaultdict(list)
    requests = [(asset, group) for asset in sorted(by_asset) for group in batches(by_asset[asset], 25)]
    groups = list(batches(requests, 8))

    def fetch_group(task):
        number, part = task
        request = ee.FeatureCollection([scene_pixels(asset, group, by_obs) for asset, group in part]).flatten()
        progress("提取", f"{label} 提交像元提取请求 {number}/{len(groups)}。")
        features = request.getInfo()["features"]
        progress("提取", f"{label} 像元提取请求 {number}/{len(groups)} 返回 {len(features)} 条像元记录。")
        return features

    for features in executor.map(fetch_group, enumerate(groups, 1)):
        for feature in features:
            props = feature["properties"]
            result[props["pair_id"]].append(pixel_row(props, by_pair[props["pair_id"]]))
    for pair_id in by_pair:
        values = sorted(result[pair_id], key=lambda pixel: pixel["pixel_number"])
        if [pixel["pixel_number"] for pixel in values] != list(range(1, 10)):
            raise RuntimeError(f"Expected nine distinct native pixels for {pair_id}")
        result[pair_id] = values
    return result


def same_rows(table, decoded):
    if table.equals(decoded):
        return True
    if not table.schema.equals(decoded.schema) or table.num_rows != decoded.num_rows:
        return False
    # Arrow 的 equals 将 NaN 与 NaN 判为不等。回读时仍区分 NaN 与 NULL。
    for expected, actual in zip(table.columns, decoded.columns):
        if expected.equals(actual):
            continue
        if not pa.types.is_floating(expected.type):
            return False
        expected_nan = pc.fill_null(pc.is_nan(expected), False)
        actual_nan = pc.fill_null(pc.is_nan(actual), False)
        if not expected_nan.equals(actual_nan):
            return False
        if not pc.if_else(expected_nan, None, expected).equals(pc.if_else(actual_nan, None, actual)):
            return False
    return True


def write_result(output, source_schema, observations, pairs, pixels, rules, manifest, anomalies=None):
    output.parent.mkdir(parents=True, exist_ok=True)
    # 先写同级临时目录，回读并记录哈希后再成为正式批目录，便于安全续跑。
    with tempfile.TemporaryDirectory(prefix="pending-", dir=output.parent) as temp:
        directory = Path(temp)
        pair_schema, pixel_schema = PAIR_SCHEMA, PIXEL_SCHEMA
        if manifest.get("batch_version") == 1:
            # 已部署的 v1 云导出未提取温度。保留它的原表结构，支持收集及合并旧批次。
            pair_schema = pa.schema([field for field in pair_schema if field.name not in {
                "match_backend", "product_pair_id", "available_bands", "unaligned_bands",
            }])
            supplemental = {"product_pixel_id"} | {name for band in ST for name in (
                f"dn_{band.lower()}", f"{band.lower()}_kelvin",
            )}
            pixel_schema = pa.schema([field for field in pixel_schema if field.name not in supplemental])
        items = {
            "observations": (observations, pa.schema(list(source_schema) + [pa.field(*f) for f in OBS_EXTRA])),
            "candidate_scenes": (pairs, pair_schema),
            "native_pixels": (pixels, pixel_schema),
            "selection": (rules, RULE_SCHEMA),
        }
        if anomalies is not None:
            items["input_anomalies"] = (anomalies, None)
        manifest["rows"] = {}
        manifest["sha256"] = {}
        if len({o["record_id"] for o in observations}) != len(observations):
            raise ValueError("Duplicate observation IDs")
        if len({p["pair_id"] for p in pairs}) != len(pairs):
            raise ValueError("Duplicate observation–scene pairs")
        if len({p["pixel_id"] for p in pixels}) != len(pixels):
            raise ValueError("Duplicate native pixel IDs")
        slots = manifest.get("neighborhood_size", 3) ** 2
        if Counter(p["pair_id"] for p in pixels) != Counter({p["pair_id"]: slots for p in pairs}):
            raise ValueError(f"Pixel rows do not reconcile to {slots} slots per pair")
        for name, (rows, schema) in items.items():
            table = rows if isinstance(rows, pa.Table) else pa.Table.from_pylist(rows, schema=schema)
            path = directory / f"{name}.parquet"
            pq.write_table(table, path, compression="zstd")
            if not same_rows(table, pq.read_table(path)):
                raise RuntimeError(f"Parquet read-back changed {name}")
            manifest["rows"][name] = len(rows)
            manifest["sha256"][name] = hashlib.sha256(path.read_bytes()).hexdigest()
        (directory / "run_manifest.json").write_text(
            json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8",
        )
        directory.rename(output)


def run_batch(args, phase, number, table, records, settings, output, executor, locator, anomalies):
    started = perf_counter()
    label = f"{phase}/{output.name}"
    keep = [i for i, row in enumerate(records) if row["has_unique_id"]]
    observations = table.take(pa.array(keep, type=INT)).to_pylist()
    kept = [records[i] for i in keep]
    valid = [row for row in kept if row["search_start_utc"] is not None]
    progress("批次", f"{label} 开始，{locator['file']} 第 {locator['first_row']} 行起，"
             f"{len(records)} 条输入，{len(valid)} 条可检索。")
    found = discover(valid, settings["collections"], executor, label) if valid else {}
    assets = sorted({asset for values in found.values() for asset in values})
    progress("候选", f"{label} 找到 {len(assets)} 个候选产品，开始读取影像元数据。"
             if assets else f"{label} 无候选产品。")
    metadata = dict(zip(assets, executor.map(scene_metadata, assets)))
    pairs = make_pairs(valid, found, metadata)
    if pairs:
        progress("提取", f"{label} 元数据已就绪，开始提取 {len(pairs)} 个实测–影像配对。")
    by_pair = fetch_pixels(pairs, valid, executor, label) if pairs else {}
    rules = []
    if args.water_rule:
        for pair in pairs:
            rules.extend(screen(pair, by_pair[pair["pair_id"]], args.min_mndwi, args.water_rule))
    for obs, record in zip(observations, kept):
        obs.update({name: record[name] for name, _ in OBS_EXTRA})
    manifest = {
        **settings, "phase": phase, "batch": number, "source": locator,
        "elapsed_seconds_before_parquet": round(perf_counter() - started, 3),
    }
    progress("写入", f"{label} 正在写入并校验 Parquet。")
    write_result(output, table.schema, observations, pairs,
                 [pixel for pixels in by_pair.values() for pixel in pixels], rules, manifest, anomalies)
    progress("完成", f"{label} 已保存，{len(observations)} 条观测，{len(pairs)} 个配对，"
             f"{manifest['rows']['native_pixels']} 条像元记录，"
             f"{manifest['rows'].get('input_anomalies', 0)} 条异常，耗时 {perf_counter() - started:.1f} 秒。")
    return manifest


def observe_table(table, first_global_row):
    if "sample_timestamp_utc" not in table.column_names:
        table = table.append_column("sample_timestamp_utc", pa.nulls(table.num_rows, STAMP))
    if "sample_phase" not in table.column_names:
        table = table.append_column("sample_phase", pa.repeat(pa.scalar("comparison"), table.num_rows))
    if "sample_order" not in table.column_names:
        order = pa.array(range(first_global_row, first_global_row + table.num_rows), type=INT)
        table = table.append_column("sample_order", order)
    return table


def verify_completed_batch(output, settings, phase, number, locator):
    manifest = json.loads((output / "run_manifest.json").read_text(encoding="utf-8"))
    if (manifest["phase"], manifest["batch"], manifest.get("source")) != (phase, number, locator):
        raise ValueError(f"Incorrect batch identity in {output}")
    if any(manifest.get(key) != value for key, value in settings.items()):
        raise ValueError(f"Different batch settings in {output}")
    names = set(manifest["sha256"])
    required = {"observations", "candidate_scenes", "native_pixels", "selection"}
    if names not in (required, required | {"input_anomalies"}):
        raise ValueError(f"Incomplete batch manifest: {output}")
    for name, digest in manifest["sha256"].items():
        if file_sha256(output / f"{name}.parquet") != digest:
            raise ValueError(f"Corrupt completed batch: {output} / {name}")
    return manifest


def run(args):
    if args.samples.is_dir() and args.output.resolve().is_relative_to(args.samples.resolve()):
        raise ValueError("输出目录应与输入分片目录分开。")
    progress("启动", f"1 个 Python 进程，最多 {args.workers} 个请求线程、"
             f"{args.parallel_batches} 个并行批次。输入 {args.samples}，输出 {args.output}。")
    planned, errors = input_plan(args.samples)
    tiers = ("T1", "T2") if args.include_tier2 else ("T1",)
    collections = [f"LANDSAT/{mission}/C02/{tier}_L2" for mission in MISSIONS for tier in tiers]
    identity = [detail for _, detail in planned]
    sample_hash = hashlib.sha256(json_text(identity).encode("utf-8")).hexdigest()
    if len(identity) == 1 and args.samples.is_file():
        sample_hash = identity[0]["sha256"]
    settings = {
        "sample_sha256": sample_hash, "input_validation": INPUT_VALIDATION_VERSION,
        "project": args.project,
        "batch_size": args.batch_size, "search_days": args.search_days, "collections": collections,
        "water_rule": args.water_rule, "min_mndwi": args.min_mndwi, "qa_scheme": "USGS-C2-L2/pilot-v1",
        "retention_schema": RETENTION_SCHEMA_VERSION,
    }
    args.output.mkdir(parents=True, exist_ok=True)
    run_settings = {**settings, "sample_files": identity}
    marker = args.output / "run.json"
    with closing(sqlite3.connect(args.output / "writer.sqlite", timeout=0)) as lock:
        lock.execute("BEGIN IMMEDIATE")
        if marker.exists():
            if json.loads(marker.read_text(encoding="utf-8")) != run_settings:
                raise ValueError("输入、项目或匹配设置已变化，请使用新的输出目录。")
        else:
            if next(args.output.glob("*/batch_*/run_manifest.json"), None) is not None:
                raise ValueError("输出目录包含旧格式批次，请为新版使用新的输出目录。")
            save_json(marker, run_settings)
        accepted, duplicates = reuse_or_scan_ids(planned, errors, args.output)
        try:
            process_inputs(args, settings, planned, accepted, duplicates, errors)
        finally:
            save_json(args.output / "input_file_anomalies.json", errors)


def process_inputs(args, settings, planned, accepted, duplicates, errors):
    requested_phases = ("diagnostic", "comparison") if args.phase == "all" else (args.phase,)
    accepted_paths = {path for path, _ in accepted}
    totals, numbers = Counter(), Counter()
    initialized = False
    global_rows = 0

    def execute(job):
        for attempt in range(1, 4):
            try:
                return run_batch(args, *job)
            except (ee.EEException, OSError) as error:
                message = str(error).lower()
                transient = ("timed out", "timeout", "deadline exceeded", "connection reset",
                             "temporarily unavailable", "internal error", "too many requests", "429", "503")
                if attempt == 3 or not any(reason in message for reason in transient):
                    progress("失败", f"{job[0]}/{job[5].name} 第 {attempt} 次处理失败（{type(error).__name__}）。")
                    raise
                delay = 5 * attempt
                progress("重试", f"{job[0]}/{job[5].name} 第 {attempt} 次失败，{delay} 秒后重试。")
                sleep(delay)

    with ThreadPoolExecutor(max_workers=args.workers) as executor:
        with ThreadPoolExecutor(max_workers=args.parallel_batches) as batch_executor:
            for file_number, (path, detail) in enumerate(planned, 1):
                file_offset = global_rows
                global_rows += detail["rows"]
                if path not in accepted_paths:
                    continue
                progress("读取", f"文件 {file_number}/{len(planned)}：{path.name}，{detail['rows']} 条输入。")
                pending = []
                for first, original in iter_input_file(path, detail, args.batch_size, errors):
                    table = observe_table(original, file_offset + first)
                    records = prepare_observations(table, args.search_days, duplicates)
                    physical_batch = (first - 1) // args.batch_size + 1
                    for phase in requested_phases:
                        indexes = [i for i, row in enumerate(records) if row["input_phase"] == phase]
                        if not indexes:
                            continue
                        numbers[phase] += 1
                        number = numbers[phase]
                        if number < args.batch or (not args.all_batches and number != args.batch):
                            continue
                        if args.samples.is_dir():
                            name = f"batch_{file_number:06d}_{physical_batch:06d}"
                            batch_id = physical_batch
                        else:
                            name, batch_id = f"batch_{number:03d}", number
                        output = args.output / phase / name
                        locator = {**detail, "first_row": first, "input_rows": len(indexes)}
                        if output.exists():
                            if not args.all_batches:
                                raise FileExistsError(output)
                            manifest = verify_completed_batch(output, settings, phase, batch_id, locator)
                            totals.update(manifest["rows"])
                            progress("续跑", f"{phase}/{name} 校验通过，沿用已有结果。")
                            continue
                        rows = [records[i] for i in indexes]
                        if not initialized and any(row["search_start_utc"] is not None for row in rows):
                            progress("连接", "正在初始化 GEE。")
                            ee.Initialize(project=args.project)
                            initialized = True
                            progress("连接", "GEE 已就绪。")
                        anomalies = anomalies_table(original, records, path, first, indexes)
                        partition = table.take(pa.array(indexes, type=INT))
                        pending.append((phase, batch_id, partition, rows, settings, output, executor, locator, anomalies))
                        if len(pending) == args.parallel_batches:
                            for manifest in batch_executor.map(execute, pending):
                                totals.update(manifest["rows"])
                            pending.clear()
                for manifest in batch_executor.map(execute, pending):
                    totals.update(manifest["rows"])
    save_json(args.output / "run_summary.json", {"rows": dict(totals), "input_file_anomalies": len(errors)})
    print(f"处理完成：{dict(totals)}，异常文件 {len(errors)} 个", flush=True)


if __name__ == "__main__":
    # ===== 命令行入口 =====
    parser = argparse.ArgumentParser(
        description=__doc__.splitlines()[0],
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
        epilog="See the top of this file for the input schema and a full run command.",
    )
    parser.add_argument("--project", default=os.environ.get("GEE_PROJECT") or DEFAULT_GEE_PROJECT,
                        help="Earth Engine Cloud project ID")
    parser.add_argument("--samples", type=Path, default=HERE / "samples/observations.parquet",
                        help="Input observations Parquet or directory containing source-N.parquet")
    parser.add_argument("--output", type=Path, default=HERE / "results", help="Output root for four Parquet tables per batch")
    parser.add_argument("--phase", choices=("diagnostic", "comparison", "all"),
                        help="Input phase. By default process all phases and batches")
    parser.add_argument("--batch", type=int, help="One-based batch number")
    parser.add_argument("--all-batches", action="store_true", help="Run remaining batches and verify completed batches")
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE, help="Observations per batch")
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS, help="Total concurrent Earth Engine requests")
    parser.add_argument("--parallel-batches", type=int, default=DEFAULT_PARALLEL_BATCHES, help="Batches run simultaneously")
    parser.add_argument("--search-days", type=int, default=DEFAULT_SEARCH_DAYS, help="Candidate retrieval window in days on each side")
    parser.add_argument("--include-tier2", action=argparse.BooleanOptionalAction, default=DEFAULT_INCLUDE_TIER2,
                        help="Search Tier 2 as well as Tier 1 products")
    parser.add_argument("--water-rule", choices=("mndwi", "qa_water", "and", "or"), help="Omit for extraction alone")
    parser.add_argument("--min-mndwi", type=float, help="Inclusive MNDWI threshold for mndwi, and, or")
    cli_args = sys.argv[1:]
    trial_samples = HERE / "test_observations.parquet"
    # 只在无命令行参数且试跑样本和脚本相邻时启用试跑。
    if not cli_args and trial_samples.is_file():
        cli_args = [
            "--samples", str(trial_samples), "--output", str(HERE / "test_match_results_v3"),
            "--phase", "all", "--all-batches", "--water-rule", "and", "--min-mndwi", "0",
        ]
    args = parser.parse_args(cli_args)
    if args.phase is None:
        args.phase = "all" if args.batch is None else "diagnostic"
    if args.phase == "all":
        args.all_batches = True
    if args.batch is None:
        args.batch = 1
    if not args.project:
        parser.error("Set DEFAULT_GEE_PROJECT in this file, GEE_PROJECT in the environment, or --project.")
    if min(args.batch, args.batch_size, args.workers, args.parallel_batches) <= 0 or args.search_days < 0:
        parser.error("Batch, batch size and concurrency must be positive. Search days must be nonnegative.")
    if args.phase == "all" and args.batch != 1:
        parser.error("--phase all starts at batch 1 in each phase.")
    if args.water_rule in {"mndwi", "and", "or"} and (
        args.min_mndwi is None or not math.isfinite(args.min_mndwi)
    ):
        parser.error("A water rule involving MNDWI requires a finite --min-mndwi.")
    if args.min_mndwi is not None and args.water_rule not in {"mndwi", "and", "or"}:
        parser.error("--min-mndwi applies only to a rule involving MNDWI.")
    run(args)
