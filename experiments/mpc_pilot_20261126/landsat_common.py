"""复用 Landsat 小样本匹配代码中与数据平台无关的逻辑。"""

from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta, timezone
import hashlib
import json
import math
from pathlib import Path
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq


MISSIONS = ("LT04", "LT05", "LE07", "LC08", "LC09")
SR = tuple(f"SR_B{i}" for i in range(1, 8))
QA = ("QA_PIXEL", "QA_RADSAT", "SR_CLOUD_QA", "SR_QA_AEROSOL", "SR_ATMOS_OPACITY", "ST_QA")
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
        for asset in found[obs["record_id"]]:
            props = metadata[asset][1]
            scene_id = props.get("LANDSAT_SCENE_ID") or props["LANDSAT_PRODUCT_ID"]
            by_scene[scene_id].append(asset)
        obs["candidate_count"] = len(by_scene)
        obs["discovery_status"] = "candidates_found" if by_scene else "no_candidate_scene"
        for scene_id, assets in sorted(by_scene.items()):
            # 同一场景的多产品按生成时间排序并保留最新版本，其他资产 ID 随结果记录。
            assets.sort(key=lambda asset: (metadata[asset][1].get("DATE_PRODUCT_GENERATED") or 0,
                                          metadata[asset][1].get("COLLECTION_CATEGORY") == "T1", asset), reverse=True)
            asset = assets[0]
            raw, props, grid, bands = metadata[asset]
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
                "scene_id": scene_id, "product_id": props.get("LANDSAT_PRODUCT_ID"), "asset_id": asset,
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
                "other_versions": assets[1:], "image_properties_json": json_text(raw),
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
    row = dict(props, pixel_id=stable_id(pair["pair_id"], props["pixel_number"]))
    for band in QA + SR:
        value = props.get(band)
        if value is not None and value != MISSING and int(value) != value:
            raise ValueError(f"Expected an unscaled integer in {band}")
        row[("dn_" if band in SR else "") + band.lower()] = (
            int(value) if value is not None and value != MISSING else None
        )
    modern = pair["spacecraft"] in {"LANDSAT_8", "LANDSAT_9"}
    flags = decode_qa(row, modern)
    fill = bool(flags.get("fill"))
    # 保留原始 DN，同时按 Collection 2 Level-2 的比例系数和偏移换算地表反射率。
    for band in SR:
        dn = row[f"dn_{band.lower()}"]
        row[band.lower()] = dn * 0.0000275 - 0.2 if dn is not None and dn > 0 and not fill else None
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
    row["missing_sr_bands"] = [band for band in pair["bands"] if band in SR and row[band.lower()] is None]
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


def write_result(output, source_schema, observations, pairs, pixels, rules, manifest):
    output.parent.mkdir(parents=True, exist_ok=True)
    # 先写同级临时目录，回读并记录哈希后再成为正式批目录，便于安全续跑。
    with tempfile.TemporaryDirectory(prefix="pending-", dir=output.parent) as temp:
        directory = Path(temp)
        items = {
            "observations": (observations, pa.schema(list(source_schema) + [pa.field(*f) for f in OBS_EXTRA])),
            "candidate_scenes": (pairs, PAIR_SCHEMA),
            "native_pixels": (pixels, PIXEL_SCHEMA),
            "selection": (rules, RULE_SCHEMA),
        }
        manifest["rows"] = {}
        manifest["sha256"] = {}
        if len({o["record_id"] for o in observations}) != len(observations):
            raise ValueError("Duplicate observation IDs")
        if len({p["pair_id"] for p in pairs}) != len(pairs):
            raise ValueError("Duplicate observation–scene pairs")
        slots = manifest.get("neighborhood_size", 3) ** 2
        if Counter(p["pair_id"] for p in pixels) != Counter({p["pair_id"]: slots for p in pairs}):
            raise ValueError(f"Pixel rows do not reconcile to {slots} slots per pair")
        for name, (rows, schema) in items.items():
            table = pa.Table.from_pylist(rows, schema=schema)
            path = directory / f"{name}.parquet"
            pq.write_table(table, path, compression="zstd")
            if not pq.read_table(path).equals(table):
                raise RuntimeError(f"Parquet read-back changed {name}")
            manifest["rows"][name] = len(rows)
            manifest["sha256"][name] = hashlib.sha256(path.read_bytes()).hexdigest()
        (directory / "run_manifest.json").write_text(
            json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8",
        )
        directory.rename(output)


def load_observations(path):
    source = pq.read_table(path)
    required = {"record_id", "longitude", "latitude", "date_label"}
    missing = required - set(source.column_names)
    if missing:
        raise ValueError(f"Missing input Parquet columns: {sorted(missing)}")
    if "sample_timestamp_utc" not in source.column_names:
        source = source.append_column("sample_timestamp_utc", pa.nulls(source.num_rows, STAMP))
    if "sample_phase" not in source.column_names:
        source = source.append_column("sample_phase", pa.repeat(pa.scalar("comparison"), source.num_rows))
    if "sample_order" not in source.column_names:
        source = source.append_column("sample_order", pa.array(range(1, source.num_rows + 1), type=INT))
    if set(source.column_names).intersection(name for name, _ in OBS_EXTRA):
        raise ValueError("Use an observations input Parquet, without previous matching fields.")
    phases = defaultdict(list)
    ids = set()
    for row in source.to_pylist():
        record_id = row["record_id"]
        if not isinstance(record_id, str) or not record_id or record_id in ids:
            raise ValueError("Input record IDs must be nonempty, unique strings.")
        ids.add(record_id)
        instant = row["sample_timestamp_utc"]
        if instant is not None and (not isinstance(instant, datetime) or instant.utcoffset() is None):
            raise ValueError(f"{record_id}: sample_timestamp_utc must be a timezone-aware Arrow timestamp.")
        if row["sample_phase"] not in {"diagnostic", "comparison"}:
            raise ValueError(f"{record_id}: unknown sample phase")
        if not isinstance(row["sample_order"], int):
            raise ValueError(f"{record_id}: sample_order must be an integer")
        if not all(isinstance(row[key], (float, int)) and -limit <= row[key] <= limit
                   for key, limit in (("longitude", 180), ("latitude", 90))):
            raise ValueError(f"{record_id}: invalid coordinates")
        date.fromisoformat(row["date_label"])
        phases[row["sample_phase"]].append(row)
    return source.schema, phases
