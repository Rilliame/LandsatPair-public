"""Split v8 observations and build one shared, hourly Landsat request registry."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import date
from functools import lru_cache
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

import landsat_mpc_pipeline as mpc


INPUT = Path("master_database_parquet_v7_20261126")
OUTPUT = Path("hourly_tables_20261202")
PH_ALK = pa.array(["pH", "Alk-Tot"])
WGS84 = pa.array(sorted(mpc.WGS84_LABELS))
DATE_PRECISIONS = pa.array(["day", "hour", "minute", "second"])
CLOCK_PRECISIONS = pa.array(["hour", "minute", "second"])
CLOCK = r"^(?:[01][0-9]|2[0-3]):[0-5][0-9](?::[0-5][0-9](?:[.,][0-9]+)?)?$"
UNCERTAIN = r"(^none$|^missing$|^unknown$|not_reported|not reported|date_only|date only|placeholder|default|unverified)"
DAY_ONLY = 24
EPOCH = date(1970, 1, 1).toordinal()
BUCKETS = 128
REQUEST_BATCH_ROWS = 65536
STATION_KEY = np.dtype([("lon", "<f8"), ("lat", "<f8")])
REQUEST_KEY = np.dtype([("lon", "<f8"), ("lat", "<f8"), ("day_hour", "<i4")])
INDEX_KEY = np.dtype([("lon", "<f8"), ("lat", "<f8"), ("day_hour", "<i4"), ("ph_alk", "u1")])
PH_ALK_OBSERVATIONS = "ph_alk/observations"
OTHER_OBSERVATIONS = "other_parameters/observations"
PH_ALK_REQUESTS = "requests/ph_alk"
OTHER_REQUESTS = "requests/other_only"
REQUEST_SCHEMA = pa.schema([
    ("record_id", pa.string()),
    ("match_request_id", pa.binary(20)),
    ("match_station_id", pa.binary(16)),
    ("longitude", pa.float64()),
    ("latitude", pa.float64()),
    ("coordinate_crs", pa.string()),
    ("date_label", pa.string()),
    ("date_precision", pa.string()),
    ("match_hour_local", pa.uint8()),
    ("match_time_basis", pa.string()),
    ("has_ph_alk", pa.bool_()),
    ("has_other_parameters", pa.bool_()),
])


@lru_cache(maxsize=32768)
def calendar_ordinal(label):
    if not label or len(label) != 10:
        return 0
    try:
        value = date.fromisoformat(label)
    except ValueError:
        return 0
    return value.toordinal() if value.isoformat() == label else 0


def bool_array(column):
    return pc.fill_null(column, False).to_numpy(zero_copy_only=False)


def binary_array(values, width, valid=None):
    # A contiguous array contains exactly width bytes per row. Arrow retains the buffer owner.
    data = pa.py_buffer(np.ascontiguousarray(values, dtype=f"V{width}"))
    validity = None if valid is None else pa.py_buffer(np.packbits(valid, bitorder="little"))
    missing = 0 if valid is None else int(len(valid) - valid.sum())
    return pa.Array.from_buffers(pa.binary(width), len(values), [validity, data], null_count=missing)


def exact_key_bytes(values, width):
    return np.ndarray((len(values),), dtype=f"V{width}", buffer=values, strides=(values.dtype.itemsize,))


def group_rows(table):
    focus = bool_array(pc.is_in(table["parameter_code"], value_set=PH_ALK))
    lon = table["longitude"].combine_chunks().to_numpy(zero_copy_only=False).copy()
    lat = table["latitude"].combine_chunks().to_numpy(zero_copy_only=False).copy()
    lon[lon == 0] = 0.0
    lat[lat == 0] = 0.0
    crs = pc.utf8_upper(pc.utf8_trim_whitespace(table["coordinate_crs"]))
    crs_ok = bool_array(pc.or_kleene(pc.is_in(crs, value_set=WGS84),
                                    pc.starts_with(crs, "EPSG:4326 TRANSFORMED FROM ")))
    located = (np.abs(lon) <= 180) & (np.abs(lat) <= 90) & crs_ok
    dates = pc.dictionary_encode(table["date_label"].combine_chunks())
    ordinals = pa.array([calendar_ordinal(label) for label in dates.dictionary.to_pylist()], type=pa.int32())
    days = pc.fill_null(pc.take(ordinals, dates.indices), 0).to_numpy()
    ready = located & (days > 0) & bool_array(pc.is_in(table["date_precision"], value_set=DATE_PRECISIONS))
    clock = pc.utf8_trim_whitespace(table["sample_time"].combine_chunks())
    time_status = pc.utf8_lower(pc.utf8_trim_whitespace(table["sample_time_status"]))
    timed = (bool_array(pc.match_substring_regex(clock, CLOCK)) &
             bool_array(pc.is_in(table["time_precision"], value_set=CLOCK_PRECISIONS)) &
             ~bool_array(pc.match_substring_regex(time_status, UNCERTAIN)))
    hour = pc.cast(pc.if_else(pa.array(timed), pc.utf8_slice_codeunits(clock, 0, 2), "24"), pa.int32()).to_numpy()

    station = np.empty(len(table), dtype=STATION_KEY)
    station["lon"], station["lat"] = lon, lat
    keys = np.empty(len(table), dtype=REQUEST_KEY)
    keys["lon"], keys["lat"], keys["day_hour"] = lon, lat, days * 25 + hour
    index = np.empty(int(ready.sum()), dtype=INDEX_KEY)
    index["lon"], index["lat"] = lon[ready], lat[ready]
    index["day_hour"], index["ph_alk"] = keys["day_hour"][ready], focus[ready]
    status = pc.if_else(
        pa.array(ready), pc.if_else(pa.array(timed), "ready_hour", "ready_day"),
        pc.if_else(pa.array(located), "missing_or_unverified_sampling_date", "invalid_or_unverified_coordinates"),
    )
    table = (table
             .append_column("match_station_id", binary_array(station.view("V16"), 16, located))
             .append_column("match_request_id", binary_array(keys.view("V20"), 20, ready))
             .append_column("match_hour_local", pa.array(hour.astype(np.uint8), mask=~(ready & timed)))
             .append_column("match_group_status", status))
    return table, focus, ready, timed, np.unique(index.view("V21")).view(INDEX_KEY)


def check_round_trip(before, after, path):
    if not before.schema.equals(after.schema) or len(before) != len(after):
        raise RuntimeError(f"表结构或行数回读不一致：{path}")
    if before.equals(after):
        return
    for field in before.schema:
        left, right = before[field.name], after[field.name]
        if left.equals(right):
            continue
        if pa.types.is_floating(field.type):
            if left.is_null().equals(right.is_null()) and np.array_equal(
                left.to_numpy(zero_copy_only=False), right.to_numpy(zero_copy_only=False), equal_nan=True
            ):
                continue
        raise RuntimeError(f"字段 {field.name} 回读有变化：{path}")


def write_table(table, stage, relative):
    path = stage / relative
    pq.write_table(table, path, compression="zstd")
    with pq.ParquetFile(path) as reader:
        check_round_trip(table, reader.read(use_threads=False), path)
    return {"path": relative, "rows": len(table), "bytes": path.stat().st_size, "sha256": mpc.file_sha256(path)}


def split_file(source, stage, input_part):
    path = source / input_part["path"]
    if mpc.file_sha256(path) != input_part["sha256"]:
        raise RuntimeError(f"源分片哈希不一致：{path}")
    with pq.ParquetFile(path) as reader:
        table = reader.read(use_threads=False)
    if len(table) != input_part["rows"]:
        raise RuntimeError(f"源分片行数不一致：{path}")
    if not len(table):
        return {"source": path.name, "observations": []}, Counter(), np.empty(0, dtype=INDEX_KEY)
    grouped, focus, ready, timed, keys = group_rows(table)
    counters = Counter()
    parts = []
    for folder, keep, side in (
        (PH_ALK_OBSERVATIONS, focus, "ph_alk"), (OTHER_OBSERVATIONS, ~focus, "other_parameters"),
    ):
        count = int(keep.sum())
        counters[f"{side}_observations"] += count
        counters[f"{side}_eligible"] += int(np.count_nonzero(keep & ready))
        counters[f"{side}_hour_observations"] += int(np.count_nonzero(keep & ready & timed))
        if count:
            view = grouped.filter(pa.array(keep))
            # The published derivatives retain the source shard number and within-shard order.
            assert view.num_rows == count
            parts.append(write_table(view, stage, f"{folder}/{path.name}"))
    return {"source": path.name, "observations": parts}, counters, keys


def spill(chunks, streams):
    index = np.concatenate(chunks)
    lons = np.ascontiguousarray(index["lon"]).view(np.uint64)
    lats = np.ascontiguousarray(index["lat"]).view(np.uint64)
    times = index["day_hour"].astype(np.uint64)
    hashed = (lons ^ (lons >> 31) ^ (lats * np.uint64(0x9E3779B185EBCA87)) ^
              (times * np.uint64(0xC2B2AE3D27D4EB4F)))
    bucket = (hashed >> 57).astype(np.uint8)
    bounds = np.r_[0, np.bincount(bucket, minlength=BUCKETS).cumsum()]
    ordered = index[np.argsort(bucket, kind="stable")]
    for i in np.flatnonzero(np.diff(bounds)):
        ordered[bounds[i]:bounds[i + 1]].tofile(streams[i])


def unique_requests(path):
    unique = np.unique(np.fromfile(path, dtype=INDEX_KEY).view("V21")).view(INDEX_KEY)
    if not len(unique):
        return unique, np.empty(0, dtype=bool)
    keys = exact_key_bytes(unique, 20)
    different = keys[1:] != keys[:-1]
    # For a key used by both input tables, byte ordering places the pH/alk flag last.
    chosen = unique[np.r_[different, True]]
    has_other = unique["ph_alk"][np.r_[True, different]] == 0
    return chosen, has_other


def request_table(chosen, has_other):
    keys = exact_key_bytes(chosen, 20)
    day_hour = chosen["day_hour"]
    hour = (day_hour % 25).astype(np.uint8)
    has_clock = hour < DAY_ONLY
    days = pa.array(day_hour // 25 - EPOCH, type=pa.int32()).cast(pa.date32())
    n = len(chosen)
    return pa.Table.from_arrays([
        pa.array([value.tobytes().hex() for value in keys], type=pa.string()),
        binary_array(keys, 20),
        binary_array(exact_key_bytes(chosen, 16), 16),
        pa.array(chosen["lon"]),
        pa.array(chosen["lat"]),
        pa.repeat(pa.scalar("WGS84"), n),
        pc.strftime(days, format="%Y-%m-%d"),
        pa.repeat(pa.scalar("day"), n),
        pa.array(hour, mask=~has_clock),
        pc.if_else(pa.array(has_clock), "local_hour", "calendar_day"),
        pa.array(chosen["ph_alk"] != 0),
        pa.array(has_other),
    ], schema=REQUEST_SCHEMA)


def publish_requests(stage, buckets, workers):
    parts, totals, shard_numbers = [], Counter(), Counter()
    with ThreadPoolExecutor(max_workers=min(workers, 5)) as pool:
        for start in range(0, len(buckets), workers):
            for chosen, has_other in pool.map(unique_requests, buckets[start:start + workers]):
                priority = chosen["ph_alk"] != 0
                totals["shared_by_both_tables"] += int(np.count_nonzero(priority & has_other))
                for folder, rows, other_used, side in (
                    (PH_ALK_REQUESTS, chosen[priority], has_other[priority], "ph_alk"),
                    (OTHER_REQUESTS, chosen[~priority], has_other[~priority], "other_only"),
                ):
                    totals[f"{side}_hour_requests"] += int(np.count_nonzero(rows["day_hour"] % 25 != DAY_ONLY))
                    totals[f"{side}_day_requests"] += int(np.count_nonzero(rows["day_hour"] % 25 == DAY_ONLY))
                    for offset in range(0, len(rows), REQUEST_BATCH_ROWS):
                        span = slice(offset, offset + REQUEST_BATCH_ROWS)
                        shard_numbers[folder] += 1
                        part = f"{folder}/source-{shard_numbers[folder]}.parquet"
                        parts.append(write_table(request_table(rows[span], other_used[span]), stage, part))
            if start % (workers * 4) == 0 or start + workers >= len(buckets):
                mpc.progress("请求", f"已核对 {min(start+workers, len(buckets))}/{len(buckets)} 个归并分区。")
    return parts, totals


def run(source, output, workers):
    source, output = source.resolve(), output.resolve()
    if output.exists() or output.is_relative_to(source):
        raise ValueError("输出应是源数据目录之外的一个新目录。")
    source_manifest = source / "verification.json"
    manifest = json.loads(source_manifest.read_text(encoding="utf-8"))
    input_parts = manifest["parts"]
    expected_paths = [f"data/source-{i}.parquet" for i in range(1, len(input_parts) + 1)]
    if [part["path"] for part in input_parts] != expected_paths:
        raise ValueError("源分片清单必须按 source-N.parquet 编号正序。")
    if sorted(p.name for p in (source/"data").glob("*.parquet")) != sorted(Path(p).name for p in expected_paths):
        raise ValueError("源数据目录与分片清单不一致。")
    source_fingerprint = mpc.file_sha256(source_manifest)
    output.parent.mkdir(parents=True, exist_ok=True)
    observations, counts = [], Counter()
    with (TemporaryDirectory(prefix="hourly-output-", dir=output.parent) as staging,
          TemporaryDirectory(prefix="hourly-keys-", dir=output.parent) as temporary):
        stage, scratch = Path(staging), Path(temporary)
        for folder in (PH_ALK_OBSERVATIONS, OTHER_OBSERVATIONS, PH_ALK_REQUESTS, OTHER_REQUESTS):
            (stage / folder).mkdir(parents=True)
        buckets = [scratch / f"{i:03d}.bin" for i in range(BUCKETS)]
        with ExitStack() as stack, ThreadPoolExecutor(max_workers=workers) as pool:
            streams = [stack.enter_context(path.open("wb")) for path in buckets]
            for start in range(0, len(input_parts), 48):
                arguments = input_parts[start:start + 48]
                chunks = []
                for entry, counter, keys in pool.map(lambda part: split_file(source, stage, part), arguments):
                    observations.append(entry)
                    counts.update(counter)
                    if len(keys):
                        chunks.append(keys)
                if chunks:
                    spill(chunks, streams)
                end = start + len(arguments)
                mpc.progress("观测", f"{end}/{len(input_parts)} 个源分片已分流并回读。")

        total = counts["ph_alk_observations"] + counts["other_parameters_observations"]
        if total != manifest["counts"]["total_rows"]:
            raise RuntimeError("两组观测的行数无法对回输入总量。")
        request_parts, request_counts = publish_requests(stage, buckets, workers)
        if sum(part["rows"] for part in request_parts) != sum(
            n for name, n in request_counts.items() if name.endswith("_requests")
        ):
            raise RuntimeError("请求表的行数无法对回归并统计。")
        if source_fingerprint != mpc.file_sha256(source_manifest):
            raise RuntimeError("处理期间源分片清单已变更。")
        result = {
            "source_manifest": str(source_manifest), "source_manifest_sha256": source_fingerprint,
            "input_shards": len(input_parts), "observations": dict(counts),
            "requests": dict(request_counts), "observation_parts_by_source": observations,
            "request_parts": request_parts,
            "rule": "Exact valid WGS84 coordinate + local calendar date + recorded hour; otherwise a separate daily group.",
            "join": "observations.match_request_id = requests.match_request_id. Candidate-scene record_id is requests.record_id.",
            "request_ownership": "A shared request belongs to ph_alk. other_only contains only keys absent from ph_alk.",
            "matching_window": "Request files use a conservative calendar-day candidate window. Recheck each original observation's own clock and ±10-day window after joining.",
        }
        mpc.save_json(stage / "manifest.json", result)
        stage.rename(output)
    mpc.progress("完成", f"两套观测共 {total:,} 行，{len(request_parts):,} 个请求分片。输出 {output}。")


def main():
    root = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=root / INPUT)
    parser.add_argument("--output", type=Path, default=root / OUTPUT)
    parser.add_argument("--workers", type=int, default=6)
    args = parser.parse_args()
    if args.workers < 1:
        parser.error("并行数至少为 1。")
    run(args.input, args.output, args.workers)


if __name__ == "__main__":
    main()
