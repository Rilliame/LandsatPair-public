"""生成 MPC 跨批复用脚本可直接读取的编号 Parquet 分片。

默认只准备 pH 和总碱度。相同的有效 WGS84 经纬度共享位置 ID，保留原坐标精度、
采样日期和逐条测值。带可信偏移的时刻转为 UTC，原钟点、时间精度及证据字段继续保留。

先运行双参数试验：
    python prepare_landsat_coordinates.py --input "样本.parquet" --output "ph_alk_trial"

用跨批复用版 MPC 匹配：
    python landsat_mpc_scene_reuse.py --input "ph_alk_trial/requests" --output "ph_alk_matches"

data/ 保留一条原测值一行，通过 match_request_id 连接匹配结果的 record_id。
requests/ 每个位置和匹配时间窗只写一行。相同位置但可信采样时刻不同的记录仍分开匹配。

默认输入为本目录的 v8 观测分片。在工作区内会用同版 SQLite 恢复 v11 原始时刻文本，
也可用 --source-sqlite 指定文件。--all-parameters 留给双参数验证之后的扩展。
"""

import argparse
from collections import Counter
from contextlib import ExitStack, closing
from datetime import date, datetime, timezone
import json
from pathlib import Path
import re
import sqlite3
from struct import pack
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

import landsat_mpc_pipeline as mpc


TARGETS = ("pH", "Alk-Tot")
INPUT = Path("master_database_parquet_v7_20261126") / "data"
OUTPUT = Path("prepared_ph_alk")
V8_RELEASE = "20261127_gfqa_crs_glorich_date_v8"
WORKSPACE_SQLITE = (
    Path("outputs") / "master_database_20261101_v3" / "淡水水质总数据库_20261101_v3.sqlite"
)
RAW_NULL = "__V11_SQLITE_NULL_6671a815b3__"
CLOCK = re.compile(r"\d{2}:\d{2}")
ISO_TIMESTAMP = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}")
EXTERNAL_ID = re.compile(r"EXTV11:([1-9][0-9]*)$")
TIMING_FIELDS = (
    "date_label", "sample_date_raw", "sample_time_raw", "sample_time", "sample_time_status",
    "sample_timestamp_utc", "upstream_datetime",
)
PREPARED_FIELDS = {
    "match_location_id", "match_request_id", "match_request_status", "sample_time_evidence", "source_sqlite_datetime",
    "input_sample_timestamp_utc",
}
REQUEST_SCHEMA = pa.schema([
    ("record_id", mpc.TEXT), ("longitude", mpc.FLOAT), ("latitude", mpc.FLOAT),
    ("date_label", mpc.TEXT), ("date_precision", mpc.TEXT), ("coordinate_crs", mpc.TEXT),
    ("sample_timestamp_utc", mpc.STAMP),
])


def position_id(row):
    """以有效 WGS84 坐标原值归一，不按四舍五入合并相近测点。"""
    lon, lat = row["longitude"], row["latitude"]
    if not all(type(value) in {int, float} and -limit <= value <= limit
               for value, limit in ((lon, 180), (lat, 90))):
        return None
    if "coordinate_crs" in row:
        crs = str(row["coordinate_crs"] or "").strip().upper()
        if crs not in mpc.WGS84_LABELS and not crs.startswith("EPSG:4326 TRANSFORMED FROM "):
            return None
    return "wgs84:" + pack(">dd", lon or 0.0, lat or 0.0).hex()


def source_datetime(row, restored):
    supplied = row.get("sample_timestamp_utc")
    if isinstance(supplied, str) and supplied.endswith("-0000"):
        supplied = None
    provided = mpc.parse_instant(supplied)
    if provided is not None:
        return provided, "input_utc"

    status = str(row.get("sample_time_status") or "").casefold()
    fields = (restored, row.get("upstream_datetime"), row.get("sample_date_raw"),
              row.get("sample_time_raw"), row.get("sample_time"))
    texts = [text.strip() for text in fields if isinstance(text, str) and text.strip()]
    if status in {"none", "missing", "unknown", "date_only"} or any(
        reason in status for reason in ("placeholder", "default", "unverified", "not_reported", "date_only")
    ):
        return None, "unverified_clock" if any(CLOCK.search(text) for text in texts) else "date_only"

    day = row.get("date_label")
    if isinstance(day, date) and not isinstance(day, datetime):
        day = day.isoformat()
    instants = set()
    for text in texts:
        candidate = f"{day}T{text}" if CLOCK.match(text) else text
        if not ISO_TIMESTAMP.match(candidate) or candidate.endswith(("-00:00", "-0000")):
            continue
        try:
            timestamp = datetime.fromisoformat(candidate)
            if timestamp.utcoffset() is not None and timestamp.date().isoformat() == day:
                instants.add(timestamp.astimezone(timezone.utc))
        except (ValueError, OverflowError):
            continue

    if len(instants) > 1:
        return None, "conflicting_offsets"
    if instants:
        return instants.pop(), "source_explicit_offset"
    return None, "local_clock_only" if any(CLOCK.search(text) for text in texts) else "date_only"


def external_datetimes(db, record_ids):
    if db is None:
        return {}
    rows_by_id = {}
    for key in record_ids:
        match = EXTERNAL_ID.fullmatch(key) if isinstance(key, str) else None
        if match:
            rows_by_id[int(match[1])] = key
    numbers = sorted(rows_by_id)
    result = {}
    for start in range(0, len(numbers), 512):
        block = numbers[start:start + 512]
        placeholders = ",".join("?" for _ in block)
        sql = (f"SELECT source_row, obs_datetime FROM external_v11_rows "
               f"WHERE source_row IN ({placeholders}) AND obs_datetime IS NOT NULL AND obs_datetime <> ?")
        for source_row, value in db.execute(sql, (*block, RAW_NULL)):
            result[rows_by_id[source_row]] = value
    return result


def matching_request(row, location, instant):
    record_id = row["record_id"]
    if not isinstance(record_id, str) or not record_id.strip():
        return None, "invalid_record_id"
    if location is None:
        return None, "invalid_or_unverified_coordinates"
    if "date_precision" in row and row["date_precision"] not in {"day", "hour", "minute", "second"}:
        return None, "unverified_day_precision"
    if instant is not None:
        stamp = instant.isoformat()
        return (f"{location}:utc:{stamp}", row["longitude"], row["latitude"],
                instant.date().isoformat(), stamp), "ready"
    raw_day = row.get("date_label")
    day = raw_day.isoformat() if isinstance(raw_day, date) and not isinstance(raw_day, datetime) else raw_day
    try:
        if not isinstance(day, str) or date.fromisoformat(day).isoformat() != day:
            return None, "missing_or_invalid_date"
    except ValueError:
        return None, "missing_or_invalid_date"
    return (f"{location}:day:{day}", row["longitude"], row["latitude"], day, None), "ready"


def prepare_table(table, db=None):
    fields = ["record_id", "longitude", "latitude"]
    fields += [name for name in ("coordinate_crs", "date_precision", *TIMING_FIELDS) if name in table.column_names]
    restored = external_datetimes(db, table["record_id"].to_pylist())
    locations, instants, evidence, upstream, request_ids = [], [], [], [], []
    request_statuses = []
    requests = {}
    for row in table.select(fields).to_pylist():
        raw = restored.get(row["record_id"])
        instant, basis = source_datetime(row, raw)
        location = position_id(row)
        request, request_status = matching_request(row, location, instant)
        if request is not None:
            requests.setdefault(request[0], request)
        request_ids.append(request[0] if request is not None else None)
        request_statuses.append(request_status)
        locations.append(location)
        instants.append(instant)
        evidence.append(basis)
        if db is not None:
            upstream.append(raw)
    if "sample_timestamp_utc" in table.column_names:
        index = table.column_names.index("sample_timestamp_utc")
        table = table.set_column(index, "input_sample_timestamp_utc", table["sample_timestamp_utc"])
    table = table.append_column("sample_timestamp_utc", pa.array(instants, type=mpc.STAMP))
    table = table.append_column("sample_time_evidence", pa.array(evidence, type=mpc.TEXT))
    table = table.append_column("match_location_id", pa.array(locations, type=mpc.TEXT))
    table = table.append_column("match_request_id", pa.array(request_ids, type=mpc.TEXT))
    table = table.append_column("match_request_status", pa.array(request_statuses, type=mpc.TEXT))
    if db is not None:
        table = table.append_column("source_sqlite_datetime", pa.array(upstream, type=mpc.TEXT))
    return table, locations, evidence, requests


def write_requests(db, folder):
    folder.mkdir()
    reader = db.execute("SELECT id, lon, lat, day, utc FROM requests ORDER BY id")
    files, counts = [], Counter()
    while batch := reader.fetchmany(65536):
        rows = []
        for key, lon, lat, day, utc in batch:
            sample_time = datetime.fromisoformat(utc) if utc is not None else None
            rows.append({"record_id": key, "longitude": lon, "latitude": lat, "date_label": day,
                         "date_precision": "day", "coordinate_crs": "WGS84", "sample_timestamp_utc": sample_time})
            counts["utc" if sample_time is not None else "calendar_day"] += 1
        target = folder / f"source-{len(files) + 1}.parquet"
        pq.write_table(pa.Table.from_pylist(rows, schema=REQUEST_SCHEMA), target, compression="zstd")
        if pq.read_metadata(target).num_rows != len(rows):
            raise RuntimeError(f"{target.name} 匹配请求回读行数不符。")
        files.append({"path": f"requests/{target.name}", "rows": len(rows), "sha256": mpc.file_sha256(target)})
    return files, counts


def run(args):
    source, output = args.input.resolve(), args.output.resolve()
    if output.exists() or output == source or (source.is_dir() and output.is_relative_to(source)):
        raise ValueError("请指定输入目录以外、尚不存在的输出目录。")
    filters = None if args.all_parameters else [("parameter_code", "in", TARGETS)]
    plan, errors = mpc.input_plan(source)
    if not plan:
        raise ValueError("没有可读输入分片。")
    required = {"parameter_code", *mpc.REQUIRED_INPUT}
    names = set(pq.read_schema(plan[0][0]).names)
    if not required <= names or PREPARED_FIELDS & names:
        raise ValueError("输入必须含标准参数和时空字段，并且尚未经过本脚本。")

    if args.source_sqlite is not None:
        meta = source.parent / "metadata" / "metadata_documents.parquet"
        if not source.is_dir() or not meta.is_file():
            raise ValueError("补取 SQLite 时刻时请使用完整的 v8 分片目录。")
        version = pq.read_table(meta, filters=[("name", "=", "current_database_release")])["content"]
        if len(version) != 1 or json.loads(version[0].as_py()).get("release") != V8_RELEASE:
            raise ValueError("Parquet 数据的发布标识与补取时刻的口径不符。")

    output.parent.mkdir(parents=True, exist_ok=True)
    with ExitStack() as stack:
        stage = Path(stack.enter_context(TemporaryDirectory(prefix="prepare-locations-", dir=output.parent)))
        scratch = Path(stack.enter_context(TemporaryDirectory(prefix="request-index-", dir=output.parent)))
        lookup = stack.enter_context(closing(sqlite3.connect(scratch / "requests.sqlite")))
        lookup.execute(f"PRAGMA cache_size = {-mpc.ID_SCAN_CACHE_MB * 1024}")
        lookup.execute(
            "CREATE TABLE requests (id TEXT PRIMARY KEY, lon REAL, lat REAL, day TEXT, utc TEXT) WITHOUT ROWID"
        )
        db = None
        if args.source_sqlite is not None:
            uri = args.source_sqlite.resolve().as_uri() + "?mode=ro"
            db = stack.enter_context(closing(sqlite3.connect(uri, uri=True)))
            release, = db.execute("SELECT content FROM metadata_documents WHERE name='current_database_release'").fetchone()
            if json.loads(release).get("release") != V8_RELEASE:
                raise ValueError("SQLite 与当前 v8 Parquet 发布版本不一致。")

        destination = stage / "data"
        destination.mkdir()
        counts, times, status_counts = Counter(), Counter(), Counter()
        locations, files = set(), []
        eligible_rows = 0
        for number, (path, detail) in enumerate(plan, 1):
            if number == 1 or number % 100 == 0 or number == len(plan):
                mpc.progress("归一", f"读取分片 {number}/{len(plan)}，已保留 {counts.total():,} 条。")
            try:
                table = pq.read_table(path, filters=filters)
            except (OSError, pa.ArrowException) as error:
                errors.append({**detail, "reason": "parquet_read_failed", "detail": str(error)})
                continue
            if not table.num_rows:
                continue
            prepared, position_keys, evidence, requests = prepare_table(table, db)
            with lookup:
                lookup.executemany("INSERT OR IGNORE INTO requests VALUES (?, ?, ?, ?, ?)", requests.values())
            eligible_rows += prepared.num_rows - prepared["match_request_id"].null_count
            status_counts.update(prepared["match_request_status"].to_pylist())
            counts.update(table["parameter_code"].to_pylist())
            times.update(evidence)
            locations.update(position for position in position_keys if position is not None)
            name = f"source-{len(files) + 1}.parquet"
            target = destination / name
            pq.write_table(prepared, target, compression="zstd")
            if pq.read_metadata(target).num_rows != prepared.num_rows:
                raise RuntimeError(f"{name} 回读行数不符。")
            files.append({"input": detail, "path": f"data/{name}", "rows": prepared.num_rows,
                          "sha256": mpc.file_sha256(target)})

        if not files:
            raise ValueError("没有找到所选测项的记录。")
        request_files, request_counts = write_requests(lookup, stage / "requests")
        manifest = {
            "input": str(source), "parameter_filter": None if args.all_parameters else list(TARGETS),
            "source_sqlite": str(args.source_sqlite.resolve()) if db is not None else None,
            "rows": counts.total(), "parameter_counts": dict(counts), "time_evidence": dict(times),
            "unique_wgs84_locations": len(locations), "parts": files, "input_file_anomalies": errors,
            "rows_with_matching_request": eligible_rows, "unique_matching_requests": request_counts.total(),
            "match_request_status_counts": dict(status_counts),
            "request_time_basis": dict(request_counts), "request_files": request_files,
        }
        mpc.save_json(stage / "prepare_manifest.json", manifest)
        stage.rename(output)
    mpc.progress("完成", f"保留 {counts.total():,} 条，{len(locations):,} 个精确坐标，"
                 f"{request_counts.total():,} 个匹配请求，输出 {output}。")


def main():
    root = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--input", type=Path, default=root / INPUT)
    parser.add_argument("--output", type=Path, default=root / OUTPUT)
    parser.add_argument("--source-sqlite", type=Path)
    parser.add_argument("--all-parameters", action="store_true")
    args = parser.parse_args()
    if args.all_parameters and args.output == root / OUTPUT:
        parser.error("全参数试验请用 --output 指定独立目录。")
    if args.source_sqlite is None and args.input.resolve() == (root / INPUT).resolve():
        workspace_sqlite = root.parent / WORKSPACE_SQLITE
        if workspace_sqlite.is_file():
            args.source_sqlite = workspace_sqlite
    run(args)


if __name__ == "__main__":
    main()
