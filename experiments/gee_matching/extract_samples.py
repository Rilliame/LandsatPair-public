"""Build a reproducible Landsat pilot sample from the read-only v5 library."""

import argparse
from collections import Counter, defaultdict, deque
from contextlib import closing
from datetime import date, datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import random
import re
import sqlite3

import pyarrow as pa
import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
DATABASE = HERE.parent / "outputs/master_database_20261101_v3/淡水水质总数据库_20261101_v3.sqlite"
RELEASE = "20261112_external_v11_increment_v5"
PROBES = {"initial": 40000, "supplement": 25000, "external_v11": 160000}
PARAMETERS = ("pH", "Alk-Tot")
WATER_TYPES = {"river", "lake", "reservoir", "stream", "canal", "pond"}
OBSERVATION_KINDS = {
    "原始观测", "measurement", "source_sample_record", "direct_sample",
    "point_observation", "discrete_sample", "sensor_observation",
}
FLOAT_COLUMNS = {"longitude", "latitude", "value_numeric", "value_standard", "depth_m"}
INT_COLUMNS = {"year", "month", "source_row", "coordinate_source_row", "sample_order"}


def chunks(items, size):
    for offset in range(0, len(items), size):
        yield items[offset:offset + size]


def numeric(value):
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def recorded_instant(row):
    """Only explicit offsets are trusted. An unzoned clock is kept verbatim."""
    if row["sample_time_status"] in {"date_only", "none", "missing", "unknown"}:
        return None
    for text in (row.get("upstream_datetime"), row["sample_date_raw"], row["sample_time_raw"]):
        candidate = str(text or "").strip()
        if re.match(r"^\d{2}:\d{2}", candidate):
            candidate = f"{row['date_label']}T{candidate}"
        if not re.match(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}", candidate):
            continue
        if candidate.endswith("-00:00"):
            continue
        try:
            timestamp = datetime.fromisoformat(candidate.replace("Z", "+00:00"))
        except ValueError:
            continue
        if timestamp.utcoffset() is not None and timestamp.date().isoformat() == row["date_label"]:
            return timestamp
    return None


def get_candidate_pool(db, rng, probes, excluded):
    view = db.execute(
        "SELECT sql FROM sqlite_schema WHERE name = 'observations_nonmirror_20261029'"
    ).fetchone()[0]
    initial_select = view.split(" AS SELECT ", 1)[1]
    definitions = {
        "initial": (
            "observation_records", "record_key",
            f"SELECT * FROM (SELECT {initial_select} AND r.record_key IN ({{keys}}))",
        ),
        "supplement": (
            "supplement_observations", "rowid",
            "SELECT * FROM supplement_observations WHERE rowid IN ({keys})",
        ),
        "external_v11": (
            "external_v11_rows", "source_row",
            "SELECT * FROM external_v11_observations WHERE source_row IN ({keys})",
        ),
    }
    candidates = {}
    kinds = Counter()
    for layer, (table, key, query) in definitions.items():
        low, high = db.execute(f"SELECT min({key}), max({key}) FROM {table}").fetchone()
        keys = rng.sample(range(low, high + 1), min(probes[layer], high - low + 1))
        for key_group in chunks(keys, 800):
            sql = query.format(keys=",".join("?" for _ in key_group))
            for result in db.execute(sql, key_group):
                row = dict(result)
                if row["record_id"] in excluded:
                    continue
                if row["parameter_code"] not in PARAMETERS or row["water_type"] not in WATER_TYPES:
                    continue
                kinds[str(row["observation_kind"])] += 1
                if row["observation_kind"] not in OBSERVATION_KINDS or row["date_precision"] != "day":
                    continue
                if row.get("scope") == "reference" or row.get("disposition") == "reference":
                    continue
                try:
                    day = date.fromisoformat(row["date_label"] or "")
                except ValueError:
                    continue
                if not date(1984, 3, 1) <= day <= date(2026, 11, 12):
                    continue
                lon, lat = numeric(row["longitude"]), numeric(row["latitude"])
                if lon is None or lat is None or not (-180 <= lon <= 180 and -90 <= lat <= 90):
                    continue
                if not any(value is not None for value in (numeric(row["value_numeric"]), numeric(row["value_standard"]))):
                    continue
                row.update(longitude=lon, latitude=lat, database_layer=layer, date_label=day.isoformat())
                candidates[row["record_id"]] = row
    print("Eligible pool:", Counter(row["parameter_code"] for row in candidates.values()), flush=True)
    return candidates, kinds


def choose_samples(candidates, rng, scale=1):
    used = set()
    sites = Counter()
    coordinates = Counter()
    samples = []

    def draw(phase, parameter, count, label, predicate):
        strata = defaultdict(list)
        for row in candidates.values():
            if row["parameter_code"] != parameter or row["record_id"] in used or not predicate(row):
                continue
            exact_clock = bool(row.get("sample_time") or row.get("sample_time_raw"))
            key = (row["source_id"], row["water_type"], row["date_label"][:3], exact_clock)
            strata[key].append(row)
        keys = sorted(strata, key=str)
        rng.shuffle(keys)
        for key in keys:
            rng.shuffle(strata[key])
        queue = deque(keys)
        for _ in range(count):
            while queue:
                key = queue.popleft()
                bucket = strata[key]
                row = bucket.pop()
                if bucket:
                    queue.append(key)
                location = (round(row["longitude"], 5), round(row["latitude"], 5))
                station = (row["source_id"], row["station_ref"] or row["station_id_raw"] or location)
                if sites[station] >= 4 or coordinates[location] >= 3:
                    continue
                sites[station] += 1
                coordinates[location] += 1
                used.add(row["record_id"])
                samples.append(dict(row, sample_phase=phase, sample_group=label, sample_order=len(samples) + 1))
                break
            else:
                raise RuntimeError(f"Insufficient eligible records for {phase}/{parameter}/{label}")

    for parameter, total, targeted in (("pH", 160, 25), ("Alk-Tot", 40, 8)):
        total *= scale
        targeted *= scale
        draw("diagnostic", parameter, targeted, "landsat7_slc_off_era",
             lambda row: "2003-06-01" <= row["date_label"] < "2013-03-18")
        draw("diagnostic", parameter, targeted, "date_only",
             lambda row: not (row.get("sample_time") or row.get("sample_time_raw")))
        draw("diagnostic", parameter, total - 2 * targeted, "coverage", lambda row: True)
    for parameter, count in (("pH", 800), ("Alk-Tot", 200)):
        draw("comparison", parameter, count * scale, "coverage", lambda row: True)
    return samples


def extract(database, output, seed, scale=1, probe_multiplier=1, exclude_samples=None):
    rng = random.Random(seed)
    probes = {layer: count * probe_multiplier for layer, count in PROBES.items()}
    excluded = set()
    if exclude_samples:
        excluded = set(pq.read_table(exclude_samples, columns=["record_id"])["record_id"].to_pylist())
    with closing(sqlite3.connect(database.resolve(strict=True).as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        release = json.loads(db.execute(
            "SELECT content FROM metadata_documents WHERE name='current_database_release'"
        ).fetchone()[0])
        if release["release"] != RELEASE:
            raise ValueError(f"Expected {RELEASE}; found {release['release']}")
        library_columns = [r["name"] for r in db.execute("PRAGMA table_info(observations_nonmirror)")]
        candidates, kinds = get_candidate_pool(db, rng, probes, excluded)
        rows = choose_samples(candidates, rng, scale)
        ext = {row["source_row"]: row for row in rows if row["database_layer"] == "external_v11"}
        for keys in chunks(list(ext), 800):
            for source in db.execute(
                "SELECT source_row, record_id, file_id, obs_datetime FROM external_v11_delivered "
                f"WHERE source_row IN ({','.join('?' for _ in keys)})", keys,
            ):
                ext[source["source_row"]].update(
                    upstream_record_id=source["record_id"], upstream_file_id=source["file_id"],
                    upstream_datetime=source["obs_datetime"],
                )

    extra = ["database_release", "database_layer", "sample_phase", "sample_group", "sample_order",
             "upstream_record_id", "upstream_file_id", "upstream_datetime",
             "sample_timestamp_utc", "sample_timezone_offset"]
    fields = []
    for name in library_columns + extra:
        arrow_type = (pa.float64() if name in FLOAT_COLUMNS else pa.int64() if name in INT_COLUMNS
                      else pa.timestamp("us", tz="UTC") if name == "sample_timestamp_utc" else pa.string())
        fields.append(pa.field(name, arrow_type))
    schema = pa.schema(fields)
    for row in rows:
        instant = recorded_instant(row)
        row["sample_timestamp_utc"] = instant.astimezone(timezone.utc) if instant else None
        row["sample_timezone_offset"] = instant.strftime("%z") if instant else None
        row["database_release"] = release["release"]
        for field in schema:
            value = row.get(field.name)
            if pa.types.is_string(field.type) and value is not None:
                row[field.name] = str(value)
            elif field.name in FLOAT_COLUMNS:
                row[field.name] = numeric(value)
            elif field.name in INT_COLUMNS:
                number = numeric(value)
                row[field.name] = int(number) if number is not None and number.is_integer() else None

    output.mkdir(parents=True, exist_ok=True)
    path = output / "observations.parquet"
    pending = path.with_suffix(".parquet.tmp")
    table = pa.Table.from_pylist(rows, schema=schema)
    pq.write_table(table, pending, compression="zstd")
    if not pq.read_table(pending).equals(table):
        raise RuntimeError("Parquet round trip changed the extracted sample")
    pending.replace(path)
    summary = {
        "release": release["release"],
        "database_file": str(database.resolve()),
        "seed": seed,
        "key_probes_by_layer": probes,
        "excluded_record_count": len(excluded),
        "excluded_sample_sha256": hashlib.sha256(exclude_samples.read_bytes()).hexdigest() if exclude_samples else None,
        "eligible_pool_kinds_before_kind_filter": dict(kinds),
        "eligible_pool_by_parameter": dict(Counter(r["parameter_code"] for r in candidates.values())),
        "phase_parameter_counts": dict(Counter(f"{r['sample_phase']}/{r['parameter_code']}" for r in rows)),
        "layer_counts": dict(Counter(r["database_layer"] for r in rows)),
        "source_counts": dict(Counter(r["source_id"] for r in rows)),
        "water_type_counts": dict(Counter(r["water_type"] for r in rows)),
        "phase_sample_group_counts": dict(Counter(f"{r['sample_phase']}/{r['sample_group']}" for r in rows)),
        "date_range": [min(r["date_label"] for r in rows), max(r["date_label"] for r in rows)],
        "known_offset_count": sum(r["sample_timestamp_utc"] is not None for r in rows),
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
    }
    manifest = output / "sample_manifest.json"
    manifest_tmp = manifest.with_suffix(".json.tmp")
    manifest_tmp.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    manifest_tmp.replace(manifest)
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=DATABASE)
    parser.add_argument("--output", type=Path, default=HERE / "samples")
    parser.add_argument("--seed", type=int, default=20261116)
    parser.add_argument("--scale", type=int, default=1)
    parser.add_argument("--probe-multiplier", type=int, default=1)
    parser.add_argument("--exclude-samples", type=Path)
    options = parser.parse_args()
    if min(options.scale, options.probe_multiplier) < 1:
        parser.error("Scale and probe multiplier must be positive.")
    extract(options.database, options.output, options.seed, options.scale,
            options.probe_multiplier, options.exclude_samples)
