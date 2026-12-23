"""Submit native-grid Landsat extraction to Earth Engine Batch and collect Parquet."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import csv
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import sqlite3
import tempfile
from time import perf_counter

import ee
import pyarrow as pa
import pyarrow.parquet as pq

import 最终代码match_landsat as match


PIXEL_INTS = ("pixel_number", "col_offset", "row_offset", "col", "row") + match.SAMPLE_BANDS
PIXEL_FLOATS = ("center_x", "center_y", "longitude", "latitude", "distance_m", "grid_col", "grid_row")
SELECTORS = ("pair_id",) + PIXEL_INTS + PIXEL_FLOATS
TABLES = ("observations", "candidate_scenes", "native_pixels", "selection")
ACTIVE = {"PENDING", "RUNNING", "CANCELLING"}
ITEM_ACTIVE = ACTIVE | {"SUBMITTING"}
METADATA = ("createTime", "startTime", "endTime", "updateTime", "attempt", "batchEecuUsageSeconds")


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def timestamp():
    return datetime.now(timezone.utc).isoformat()


def write_json(path, value):
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as stream:
        pending = Path(stream.name)
        try:
            json.dump(value, stream, indent=2, ensure_ascii=False)
            stream.write("\n")
        except BaseException:
            stream.close()
            pending.unlink(missing_ok=True)
            raise
    try:
        pending.replace(path)
    finally:
        pending.unlink(missing_ok=True)


@contextmanager
def run_lock(root):
    root.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(root / "writer.sqlite", timeout=0)
    try:
        connection.execute("BEGIN IMMEDIATE")
        yield
    finally:
        connection.close()


def load_rows(state):
    path = Path(state["samples"])
    if sha256(path) != state["settings"]["sample_sha256"]:
        raise ValueError("Input Parquet changed after planning")
    return match.load_observations(path)


def plan(args):
    path = args.root / "run.json"
    if path.exists():
        raise FileExistsError("This run is already planned. Use tick, status or collect.")
    if not args.drive_folder.strip() or "/" in args.drive_folder or "\\" in args.drive_folder:
        raise ValueError("Use a unique Google Drive folder name, with no slashes")
    if args.max_distance_m is not None and not all((args.water_rule, math.isfinite(args.max_distance_m),
                                                   args.max_distance_m > 0)):
        raise ValueError("Distance limit requires a water rule and a positive finite value")
    uses_mndwi = args.water_rule in {"mndwi", "and", "or"}
    if uses_mndwi != (args.min_mndwi is not None) or (uses_mndwi and not math.isfinite(args.min_mndwi)):
        raise ValueError("Supply a finite --min-mndwi exactly when the rule uses MNDWI")
    samples = args.samples.resolve()
    source_hash = sha256(samples)
    _, phases = match.load_observations(samples)
    settings = {
        "batch_version": 2, "project": args.project, "sample_sha256": source_hash,
        "retention_schema": match.RETENTION_SCHEMA_VERSION,
        "driver_sha256": sha256(Path(__file__)), "matcher_sha256": sha256(Path(match.__file__)),
        "search_days": args.search_days, "batch_size": args.batch_size, "missions": sorted(set(args.missions)),
        "drive_folder": args.drive_folder, "group_by": args.group_by, "phase_filter": args.phase,
        "neighborhood_size": args.neighborhood_size, "water_rule": args.water_rule,
        "min_mndwi": args.min_mndwi, "max_distance_m": args.max_distance_m, "qa_scheme": "USGS-C2-L2/pilot-v1",
        "collections": [f"LANDSAT/{mission}/C02/{tier}_L2" for mission in sorted(set(args.missions))
                        for tier in (("T1", "T2") if args.include_tier2 else ("T1",))],
    }
    state = {"settings": settings, "samples": str(samples), "jobs": []}
    for phase in sorted(phases):
        if args.phase not in ("all", phase):
            continue
        groups = defaultdict(list)
        for row in sorted(phases[phase], key=lambda row: row["sample_order"]):
            group = row["date_label"][:4] if args.group_by == "year" else "all"
            groups[group].append(row["record_id"])
        number = 0
        for group, record_ids in sorted(groups.items()):
            for records in match.batches(record_ids, args.batch_size):
                number += 1
                key = match.stable_id(settings, phase, number, records)
                state["jobs"].append({"phase": phase, "batch": number, "time_group": group,
                                      "records": records, "key": key, "attempts": [], "state": "PLANNED"})
    if not state["jobs"]:
        raise ValueError("No observations selected")
    if sha256(samples) != source_hash:
        raise ValueError("Input Parquet changed while planning")
    write_json(path, state)
    print(f"Planned {len(state['jobs'])} batches, {sum(len(job['records']) for job in state['jobs'])} observations")


def prepare(root, settings, job, rows):
    path = root / f"pairs-{job['key']}.parquet"
    if job.get("prepared_sha256"):
        if sha256(path) != job["prepared_sha256"]:
            raise ValueError(f"Prepared pair table changed: {path.name}")
        return pq.read_table(path).to_pylist()
    started = perf_counter()
    with ThreadPoolExecutor(max_workers=4) as pool:
        found = match.discover(rows, settings["collections"], pool)
        assets = sorted({asset for values in found.values() for asset in values})
        metadata = dict(zip(assets, pool.map(match.scene_metadata, assets)))
    pairs = match.make_pairs(rows, found, metadata)
    with tempfile.NamedTemporaryFile(dir=root, delete=False) as stream:
        pending = Path(stream.name)
    try:
        pq.write_table(pa.Table.from_pylist(pairs, schema=match.PAIR_SCHEMA), pending, compression="zstd")
        pending.replace(path)
    finally:
        pending.unlink(missing_ok=True)
    job.update(prepared_sha256=sha256(path), pairs=len(pairs), prepare_seconds=round(perf_counter() - started, 3))
    return pairs


def batch_rows(job, settings, records):
    rows = [records[key].copy() for key in job["records"]]
    for row in rows:
        row["search_start_utc"], row["search_end_utc_exclusive"] = match.search_bounds(row, settings["search_days"])
    return rows


def retryable(error):
    code = error.get("code")
    detail = str(error.get("message", "")).lower()
    if any(word in detail for word in ("quota", "memory limit", "computed value is too large")):
        return False
    return code in {4, 8, 10, 13, 14} or any(word in detail for word in (
        "internal error", "temporarily unavailable", "deadline exceeded", "connection reset",
    ))


def refresh(job, by_name, by_description):
    if job["state"] not in ITEM_ACTIVE:
        return
    attempt = job["attempts"][-1]
    matches = by_description.get(attempt["prefix"], [])
    if len(matches) > 1:
        raise RuntimeError(f"Duplicate remote operations for {attempt['prefix']}")
    operation = by_name.get(attempt.get("operation"))
    if operation is None and matches:
        operation = matches[0]
    if operation is None and attempt.get("operation"):
        operation = ee.data.getOperation(attempt["operation"])
    if operation is None:
        return
    meta = operation.get("metadata", {})
    attempt.update(operation=operation["name"], **{field: meta[field] for field in METADATA if field in meta})
    job["state"] = attempt["state"] = meta.get("state", job["state"])
    if operation.get("error"):
        error = operation["error"]
        attempt.update(error_code=error.get("code"), retryable=retryable(error))


def prepare_attempt(job):
    if job["state"] != "SUBMITTING":
        number = len(job["attempts"]) + 1
        attempt = {"prefix": f"landsat_{job['key']}_a{number}", "request_id": ee.data.newTaskId()[0],
                   "requested_at": timestamp(), "state": "SUBMITTING"}
        job["attempts"].append(attempt)
        job["state"] = "SUBMITTING"
    return job["attempts"][-1]


def export_pixels(attempt, settings, pairs, rows):
    by_asset = defaultdict(list)
    for pair in pairs:
        by_asset[pair["asset_id"]].append(pair)
    records = {row["record_id"]: row for row in rows}
    collection = ee.FeatureCollection([
        match.scene_pixels(asset, group, records, settings["neighborhood_size"])
        for asset, values in sorted(by_asset.items()) for group in match.batches(values, 25)
    ]).flatten()
    prefix = attempt["prefix"]
    task = ee.batch.Export.table.toDrive(collection, description=prefix, folder=settings["drive_folder"],
                                         fileNamePrefix=prefix, fileFormat="CSV", selectors=list(SELECTORS))
    # Persist a stable requestId before calling exportTable, including on an ambiguous network failure.
    return ee.data.exportTable(attempt["request_id"], dict(task.config, workloadTag="landsat-match-batch"))


def tick(args, state, state_path):
    settings = state["settings"]
    if (sha256(Path(__file__)) != settings["driver_sha256"] or
            sha256(Path(match.__file__)) != settings["matcher_sha256"]):
        if not args.status_only:
            raise ValueError("Use the planned source versions to submit or retry tasks")
    ee.Initialize(project=settings["project"])
    ee.data.setWorkloadTag("landsat-match-discovery")
    operations = ee.data.listOperations()
    by_name = {operation["name"]: operation for operation in operations}
    by_description = defaultdict(list)
    for operation in operations:
        by_description[operation.get("metadata", {}).get("description")].append(operation)
    for job in state["jobs"]:
        refresh(job, by_name, by_description)
    write_json(state_path, state)
    if args.status_only:
        return
    remote_active = sum(operation.get("metadata", {}).get("state") in ACTIVE for operation in operations)
    tracked_active = sum(job["state"] in ACTIVE for job in state["jobs"])
    free = args.max_active - max(remote_active, tracked_active)
    if free <= 0:
        return
    _, phases = load_rows(state)
    records = {row["record_id"]: row for rows in phases.values() for row in rows}
    for job in sorted(state["jobs"], key=lambda item: item["state"] != "SUBMITTING"):
        transient = (job["state"] == "FAILED" and job["attempts"][-1].get("retryable")
                     and len(job["attempts"]) <= args.retries)
        if job["state"] not in {"PLANNED", "SUBMITTING"} and not transient:
            continue
        if job["state"] == "SUBMITTING":
            requested = datetime.fromisoformat(job["attempts"][-1]["requested_at"])
            if (datetime.now(timezone.utc) - requested).total_seconds() > 3600:
                raise RuntimeError("Submission acknowledgement is missing after one hour. Reconcile in EE Tasks first.")
        rows = batch_rows(job, settings, records)
        pairs = prepare(args.root, settings, job, rows)
        if not pairs:
            job["state"] = "NO_CANDIDATES"
            write_json(state_path, state)
            continue
        attempt = prepare_attempt(job)
        write_json(state_path, state)
        print(f"Submitting {attempt['prefix']}: {len(rows)} observations, {len(pairs)} pairs", flush=True)
        operation = export_pixels(attempt, settings, pairs, rows)
        refresh(job, {operation["name"]: operation}, {attempt["prefix"]: [operation]})
        job["state"] = attempt["state"] = operation.get("metadata", {}).get("state", "PENDING")
        write_json(state_path, state)
        free -= 1
        if free == 0:
            break


def read_pixels(files, pairs, size, includes_temperature=True):
    by_pair = {pair["pair_id"]: pair for pair in pairs}
    result = defaultdict(dict)
    selectors = set(SELECTORS) if includes_temperature else set(SELECTORS) - set(match.ST)
    for path in files:
        with path.open(newline="", encoding="utf-8-sig") as stream:
            reader = csv.DictReader(stream)
            if not reader.fieldnames or not selectors.issubset(reader.fieldnames):
                raise ValueError(f"Missing export columns: {path.name}")
            for row in reader:
                key = row["pair_id"]
                if key not in by_pair:
                    raise ValueError("CSV contains an unexpected pair ID")
                values = {field: float(row[field]) for field in PIXEL_FLOATS + PIXEL_INTS if row.get(field)}
                if not all(math.isfinite(value) for value in values.values()):
                    raise ValueError("CSV contains invalid numeric values")
                for field in PIXEL_INTS:
                    if field in values:
                        if not values[field].is_integer():
                            raise ValueError(f"Noninteger export value for {field}")
                        values[field] = int(values[field])
                number = values["pixel_number"]
                if not isinstance(number, int) or number in result[key] or not 1 <= number <= size ** 2:
                    raise ValueError("Unexpected or duplicate native pixel slot")
                radius = size // 2
                if (values["col_offset"], values["row_offset"]) != ((number - 1) % size - radius,
                                                                    (number - 1) // size - radius):
                    raise ValueError("Pixel relative coordinates disagree with the slot")
                result[key][number] = match.pixel_row(dict(values, pair_id=key), by_pair[key])
    expected_slots = set(range(1, size ** 2 + 1))
    if result.keys() != by_pair.keys() or any(rows.keys() != expected_slots for rows in result.values()):
        raise ValueError("CSV export is incomplete. Check all shards before collecting.")
    return {key: [rows[number] for number in sorted(rows)] for key, rows in result.items()}


def collect(args, state, state_path):
    settings = state["settings"]
    source_schema, phases = load_rows(state)
    records = {row["record_id"]: row for rows in phases.values() for row in rows}
    for job in state["jobs"]:
        if job["state"] not in {"SUCCEEDED", "NO_CANDIDATES", "COLLECTED"}:
            continue
        output = args.root / "results" / job["phase"] / f"batch_{job['batch']:03d}"
        if output.exists():
            manifest = json.loads((output / "run_manifest.json").read_text(encoding="utf-8"))
            if manifest.get("job_key") != job["key"] or set(manifest["sha256"]) != set(TABLES):
                raise ValueError(f"Batch identity or files differ: {output}")
            if any(sha256(output / f"{name}.parquet") != manifest["sha256"][name] for name in TABLES):
                raise ValueError(f"Batch checksum failed: {output}")
            job["state"] = "COLLECTED"
            write_json(state_path, state)
            continue
        if job["state"] == "COLLECTED":
            raise FileNotFoundError(output)
        attempt = job["attempts"][-1] if job["attempts"] else None
        files = sorted(args.csv_dir.glob(f"{attempt['prefix']}*.csv")) if attempt else []
        if attempt and not files:
            print(f"Awaiting CSV {attempt['prefix']}")
            continue
        rows = batch_rows(job, settings, records)
        pairs = prepare(args.root, settings, job, rows)
        counts = Counter(pair["record_id"] for pair in pairs)
        for row in rows:
            count = counts[row["record_id"]]
            row.update(candidate_count=count, discovery_status="candidates_found" if count else "no_candidate_scene")
        pixel_groups = read_pixels(files, pairs, settings["neighborhood_size"],
                                   includes_temperature=settings["batch_version"] >= 2)
        rules = []
        if settings["water_rule"]:
            for pair in pairs:
                rules.extend(match.screen(pair, pixel_groups[pair["pair_id"]], settings["min_mndwi"],
                                          settings["water_rule"], settings["neighborhood_size"],
                                          settings["max_distance_m"]))
        manifest = dict(settings, phase=job["phase"], batch=job["batch"], job_key=job["key"],
                        elapsed_seconds_before_parquet=job["prepare_seconds"], batch_attempts=job["attempts"],
                        csv=[{"name": path.name, "bytes": path.stat().st_size, "sha256": sha256(path)} for path in files])
        match.write_result(output, source_schema, rows, pairs, [p for group in pixel_groups.values() for p in group],
                           rules, manifest)
        job["state"] = "COLLECTED"
        write_json(state_path, state)
        print(f"Collected {output.name}: {len(rows)} observations, {len(pairs)} pairs")


def combine(root, state):
    if any(job["state"] != "COLLECTED" for job in state["jobs"]):
        raise ValueError("All planned batches must be collected first")
    output = root / "combined"
    if output.exists():
        saved = json.loads((output / "summary.json").read_text(encoding="utf-8"))
        if any(sha256(output / f"{name}.parquet") != saved["sha256"][name] for name in TABLES):
            raise ValueError("Existing combined output checksum failed")
        return
    manifest = {"settings": state["settings"], "rows": {}, "sha256": {}}
    with tempfile.TemporaryDirectory(dir=root) as pending:
        directory = Path(pending)
        for name in TABLES:
            path = directory / f"{name}.parquet"
            first = state["jobs"][0]
            first_table = root / "results" / first["phase"] / f"batch_{first['batch']:03d}" / f"{name}.parquet"
            schema = pq.read_schema(first_table)
            # Stream subsequent tables through a single writer, preserving the batch order and bounded memory.
            with pq.ParquetWriter(path, schema, compression="zstd") as writer:
                total = 0
                for job in state["jobs"]:
                    batch = root / "results" / job["phase"] / f"batch_{job['batch']:03d}"
                    details = json.loads((batch / "run_manifest.json").read_text(encoding="utf-8"))
                    source = batch / f"{name}.parquet"
                    if details["job_key"] != job["key"] or sha256(source) != details["sha256"][name]:
                        raise ValueError(f"Batch checksum or identity mismatch: {source}")
                    table = pq.read_table(source)
                    if name == "observations" and Counter(table["record_id"].to_pylist()) != Counter(job["records"]):
                        raise ValueError("Batch observation coverage differs from the plan")
                    writer.write_table(table)
                    total += table.num_rows
            if pq.read_metadata(path).num_rows != total:
                raise RuntimeError(f"Merged row count differs for {name}")
            manifest["rows"][name] = total
            manifest["sha256"][name] = sha256(path)
        write_json(directory / "summary.json", manifest)
        directory.rename(output)
    print(json.dumps(manifest["rows"]))


def show_status(state):
    print(json.dumps({"observed_utc": timestamp(), "states": Counter(job["state"] for job in state["jobs"]),
                      "known_batch_eecu_seconds": sum(attempt.get("batchEecuUsageSeconds", 0)
                          for job in state["jobs"] for attempt in job["attempts"]),
                      "batches": [{key: job[key] for key in ("phase", "batch", "time_group", "state", "attempts")}
                                  for job in state["jobs"]]}, ensure_ascii=False))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True, help="Persistent run directory")
    commands = parser.add_subparsers(dest="command", required=True)
    planner = commands.add_parser("plan")
    planner.add_argument("--samples", type=Path, required=True)
    planner.add_argument("--project", required=True)
    planner.add_argument("--drive-folder", required=True)
    planner.add_argument("--search-days", type=int, required=True)
    planner.add_argument("--batch-size", type=int, required=True)
    planner.add_argument("--phase", choices=("all", "diagnostic", "comparison"), default="all")
    planner.add_argument("--group-by", choices=("sample", "year"), default="sample")
    planner.add_argument("--missions", choices=match.MISSIONS, nargs="+", default=match.MISSIONS)
    planner.add_argument("--include-tier2", action=argparse.BooleanOptionalAction, default=match.DEFAULT_INCLUDE_TIER2)
    planner.add_argument("--neighborhood-size", choices=(3, 5), type=int, default=3)
    planner.add_argument("--water-rule", choices=("qa_water", "mndwi", "and", "or"))
    planner.add_argument("--min-mndwi", type=float)
    planner.add_argument("--max-distance-m", type=float)
    runner = commands.add_parser("tick")
    runner.add_argument("--max-active", type=int, choices=(1, 2), default=1)
    runner.add_argument("--retries", type=int, choices=(0, 1, 2), default=1)
    runner.add_argument("--status-only", action="store_true")
    commands.add_parser("status")
    collector = commands.add_parser("collect")
    collector.add_argument("--csv-dir", type=Path, required=True)
    commands.add_parser("combine")
    args = parser.parse_args()
    args.root = args.root.resolve()
    state_path = args.root / "run.json"
    if args.command == "plan" and (args.batch_size < 1 or args.search_days < 0):
        parser.error("--batch-size must be positive and --search-days nonnegative")
    with run_lock(args.root):
        if args.command == "plan":
            plan(args)
            return
        state = json.loads(state_path.read_text(encoding="utf-8"))
        if args.command == "tick":
            tick(args, state, state_path)
        if args.command == "collect":
            collect(args, state, state_path)
        if args.command == "combine":
            combine(args.root, state)
        if args.command in {"tick", "status"}:
            show_status(state)


if __name__ == "__main__":
    main()
