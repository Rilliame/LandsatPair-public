"""Offline utilities for V3.1. These never request remote imagery."""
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
TIME_RULE = "observation_time_evidence_v1"
CLOCK_STATUSES = {"raw", "field", "reported_local"}
PRECISION = {"hour": timedelta(hours=1), "minute": timedelta(minutes=1),
             "second": timedelta(seconds=1)}
OBS_TIME_COLS = ["record_id", "match_request_id", "date_label", "date_precision",
                 "sample_date_raw", "sample_time_raw", "sample_time",
                 "sample_time_status", "time_precision", "match_hour_local"]
TIME_SCHEMA = pa.schema([
    ("observation_id", pa.string()), ("request_id", pa.string()),
    ("pair_id", pa.string()), ("product_id", pa.string()),
    ("acquisition_utc", mpc.STAMP), ("time_rule", pa.string()),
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
    elif earliest > margin or latest < -margin:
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
            "acquisition_utc": instant, "time_rule": TIME_RULE,
            "time_evidence": evidence, "time_precision": precision,
            "sample_time_utc_nominal": nominal, "sample_utc_start": lo,
            "sample_utc_end_exclusive": hi, "time_diff_hours_nominal": delta,
            "earliest_possible_delta_hours": earliest, "latest_possible_delta_hours": latest,
            "window_status": status}


def time_recheck(pair_files, observation_files, output, days=10):
    """Disk-backed candidate lookup; bounded Parquet chunks, read-only source data.
    Output is a sidecar per original observation x candidate pair, not a new image extraction.
    """
    output = Path(output).resolve()
    if output.exists():
        raise FileExistsError(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    stats = Counter()
    with tempfile.TemporaryDirectory(prefix="time-recheck-", dir=output.parent) as temporary:
        tmp = Path(temporary)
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
            db.commit()
            with pq.ParquetWriter(tmp / "result.parquet", TIME_SCHEMA, compression="zstd") as writer:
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
        with closing(pq.ParquetFile(tmp / "result.parquet")) as check:
            if check.metadata.num_rows != stats["pairs_written"]:
                raise RuntimeError("Time sidecar row count mismatch.")
        (tmp / "result.parquet").rename(output)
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
        mpc.save_json(stage / "union_manifest.json", {"run_id": marker["run_id"],
            "tables": stats, "batches": len(parts), "migration": migration,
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
