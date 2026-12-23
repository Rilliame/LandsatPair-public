"""MPC V3 isolated runner. Nothing runs without the explicit --execute flag."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from time import perf_counter

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT))

import landsat_mpc_pipeline as mpc
import landsat_mpc_optimized as v2
from landsat_mpc_optimized_io import Catalog, RasterAccess
from cache_v3 import BatchedBandCache
from schedule_v3 import (VERSION, SourceReader, batches, build_schedule, digest,
                         old_batches, plan_virtual, verify_inherited)

QUEUES = {"ph_alk": "mpc_hourly_ph_alk", "other_only": "mpc_hourly_other"}
REQUESTS = ROOT / "hourly_tables_20261202" / "hourly_tables_20261202" / "requests"
V2_INDEX = ROOT / "mpc_landsat_catalog_v2.sqlite"
V2_PIXELS = ROOT / "hourly_pixel_cache_v2.sqlite"


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def immutable_json(path, data):
    if path.exists():
        if read_json(path) != data:
            raise ValueError(f"Immutable contract differs: {path}")
    else:
        mpc.save_json(path, data)


def refuse_live_v2():
    # Migration must be explicitly scheduled after V2 stops; this code never stops it.
    command = ("Get-CimInstance Win32_Process -Filter \"Name LIKE 'python%'\" | "
               "Where-Object { $_.CommandLine -match "
               "'run_mpc_optimized_server\\.py|landsat_mpc_optimized\\.py|run_mpc_with_log|landsat_mpc_scene_reuse\\.py' } | "
               "Select-Object -ExpandProperty ProcessId")
    result = subprocess.run(["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", command],
                            capture_output=True, text=True, check=True, timeout=30)
    if result.stdout.strip():
        raise RuntimeError("Existing MPC process is running. V3 refuses migration; no process was stopped.")


def snapshot(source, target):
    if target.exists():
        return
    if not source.is_file():
        raise FileNotFoundError(source)
    temporary = target.with_suffix(".pending.sqlite")
    if temporary.exists():
        raise RuntimeError(f"Interrupted snapshot exists: {temporary}; inspect before retrying.")
    with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True, timeout=30)) as src:
        with closing(sqlite3.connect(temporary)) as dest:
            src.backup(dest, pages=1024, sleep=0.05)
            if dest.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                raise RuntimeError(f"Snapshot integrity failed: {source}")
    temporary.rename(target)


def args_for_queue(cli, queue, data):
    args = argparse.Namespace(**vars(cli))
    base_marker = read_json(ROOT / "mpc_hourly_ph_alk_v2" / "run.json")
    settings = base_marker["settings"]
    for name in ("batch_size", "search_days", "size", "missions", "include_tier2",
                 "water_rule", "min_mndwi", "max_distance_m"):
        setattr(args, name, settings[name])
    args.input = REQUESTS / queue
    args.output = data / queue
    args.index = data / "catalog.sqlite"
    args.pixel_cache = data / "pixels.sqlite"
    args.mode, args.bands, args.derive = "all", "all", "inline"
    args.no_head, args.lazy_catalog, args.attempts = False, True, 2
    return args, settings


def run_queue(cli, queue, data):
    args, base = args_for_queue(cli, queue, data)
    previous = ROOT / (QUEUES[queue] + "_v2")
    folders = args.output / "batches"
    folders.mkdir(parents=True, exist_ok=True)
    started = perf_counter()
    planned, errors = mpc.input_plan(args.input)
    if errors:
        raise RuntimeError(f"Input preflight errors: {errors[:5]}")
    specs = [{"path": str(path), **detail} for path, detail in planned]
    with closing(sqlite3.connect(args.index, timeout=30)) as catalog_db:
        index = Catalog(catalog_db, mpc.INDEX_TILE_DEGREES, mpc.MAX_INDEX_PAGES,
                        True, lazy=True)
        expected = {**base, "index": str(args.index), "index_id": index.identity,
                    "source_files": specs}
        if index.identity != base["index_id"]:
            raise ValueError("Catalog snapshot identity differs from V2.")
        migration_path = args.output / "migration.json"
        if migration_path.exists():
            migration = read_json(migration_path)
            verify_inherited(migration["inherited"])
            # If V2 has published additional batches since freezing, refuse overlap.
            live, _ = old_batches(previous, planned, expected, args.batch_size)
            if live != migration["inherited"]:
                raise RuntimeError("V2 results changed after migration; use a new V3 output.")
            inherited = migration["inherited"]
        else:
            inherited, _ = old_batches(previous, planned, expected, args.batch_size)
            ledger = ROOT / QUEUES[queue] / "failed_scenes.jsonl"
            migration = {"inherited": inherited,
                         "legacy_failure_ledger": {"path": str(ledger),
                             "sha256": mpc.file_sha256(ledger)} if ledger.exists() else None}
            immutable_json(migration_path, migration)
        covered = {}
        for entry in inherited:
            covered.setdefault(entry["file_no"], set()).add(
                (entry["first_row"] - 1) // args.batch_size + 1)
        settings = {"science": expected, "schedule_version": VERSION,
                    "tile_degrees": args.tile_degrees, "time_days": args.time_days,
                    "migration_sha256": digest(migration), "bands": "all", "derive": "inline"}
        run_id = digest(settings)[:24]
        immutable_json(args.output / "run.json", {"run_id": run_id, "settings": settings})

        # Reuse V2 global duplicate scan only after the original signature is checked by V2.
        scan = args.output / "input_id_scan.json"
        old_scan = previous / scan.name
        if not scan.exists() and old_scan.exists():
            immutable_json(scan, read_json(old_scan))
        accepted, duplicates = mpc.reuse_or_scan_ids(planned, errors, args.output)
        if errors:
            raise RuntimeError(f"Input ID preflight errors: {errors[:5]}")
        reader = SourceReader(planned, args.input_cache_mb)
        raster = RasterAccess(args)
        totals, metrics = Counter(), Counter()
        seen = set()
        finished_rows = 0
        try:
            with closing(sqlite3.connect(args.output / "schedule.sqlite", timeout=30)) as schedule:
                schedule.execute("PRAGMA journal_mode=WAL")
                schedule.execute("PRAGMA synchronous=FULL")
                remaining = build_schedule(schedule, planned, accepted, duplicates, covered,
                                           args, digest(settings))
                inherited_rows = sum(e["input_rows"] for e in inherited)
                if remaining + inherited_rows != sum(d["rows"] for _, d in planned):
                    raise RuntimeError("Inherited and scheduled coverage does not reconcile.")
                mpc.progress("V3", f"Inherited {inherited_rows}, scheduled {remaining} input rows.")
                with (BatchedBandCache(args.pixel_cache, args.transaction_scenes,
                                       args.flush_ms / 1000) as cache,
                      ThreadPoolExecutor(max_workers=args.workers) as pool):
                    group = []

                    def account(manifest):
                        nonlocal finished_rows
                        finished_rows += manifest["source"]["input_rows"]
                        totals.update(manifest["rows"])
                        metrics.update(manifest.get("raster_metrics", {}))

                    def flush():
                        if group:
                            for manifest in v2.extract(group, None, args, cache, raster, pool):
                                account(manifest)
                            group.clear()

                    for name, refs, locator in batches(schedule, args.batch_size):
                        # JSON arrays rather than Python tuples keep resume comparisons stable.
                        locator = {**locator, "original_refs": [list(r) for r in refs]}
                        seen.add(name)
                        target = folders / name
                        if target.exists():
                            manifest = v2.verify_optimized_batch(target, run_id)
                            if manifest["source"] != locator:
                                raise ValueError(f"Virtual batch identity changed: {name}")
                            account(manifest)
                            continue
                        table = reader.gather(refs)
                        group.append(plan_virtual(table, refs, args, index, duplicates, target,
                                                  locator, run_id, planned))
                        if len(group) >= args.group_batches:
                            flush()
                    flush()
                actual = {p.name for p in folders.glob("batch_*") if p.is_dir()}
                if actual != seen or finished_rows != remaining:
                    raise RuntimeError("Published V3 batch coverage does not reconcile.")
            verify_inherited(inherited)
            # Keep V2 and V3 outputs separate; this manifest is the union contract.
            mpc.save_json(args.output / "run_summary.json",
                          {"run_id": run_id, "inherited_batches": len(inherited),
                           "inherited_input_rows": inherited_rows, "v3_batches": len(seen),
                           "v3_input_rows": finished_rows, "v3_output_rows": dict(totals),
                           "v3_raster_metrics": dict(metrics), "stac_metrics": dict(index.metrics),
                           "wall_seconds": perf_counter() - started,
                           "legacy_failure_ledger": migration["legacy_failure_ledger"],
                           "note": "Inherited band failures remain separate repair tasks."})
        finally:
            raster.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true", help="Explicitly authorize matching.")
    parser.add_argument("--queue", choices=("ph_alk", "other_only", "both"), default="ph_alk")
    parser.add_argument("--group-batches", type=int, default=8)
    parser.add_argument("--workers", type=int, default=24)
    parser.add_argument("--transaction-scenes", type=int, default=16)
    parser.add_argument("--flush-ms", type=int, default=50)
    parser.add_argument("--cache-mb", type=int, default=1024)
    parser.add_argument("--handles", type=int, default=32)
    parser.add_argument("--input-cache-mb", type=int, default=4096)
    parser.add_argument("--tile-degrees", type=float, default=1.0)
    parser.add_argument("--time-days", type=int, default=16)
    cli = parser.parse_args()
    if not cli.execute:
        parser.error("Matching is disabled unless --execute is explicitly supplied.")
    if (min(cli.group_batches, cli.workers, cli.transaction_scenes, cli.flush_ms,
            cli.cache_mb, cli.input_cache_mb, cli.time_days) < 1
            or not 0.05 <= cli.tile_degrees <= 5 or cli.handles < 0):
        parser.error("Invalid tuning parameters.")
    refuse_live_v2()
    mpc.load_backend()
    data = HERE / "data"
    data.mkdir(exist_ok=True)
    with closing(sqlite3.connect(data / "v3_writer.sqlite", timeout=0)) as guard:
        guard.execute("BEGIN IMMEDIATE")
        refuse_live_v2()
        snapshot(V2_INDEX, data / "catalog.sqlite")
        snapshot(V2_PIXELS, data / "pixels.sqlite")
        for queue in (QUEUES if cli.queue == "both" else (cli.queue,)):
            run_queue(cli, queue, data)


if __name__ == "__main__":
    main()
