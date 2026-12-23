"""Landsat V1.3 catalog to chronologically dispatched MPC pixels."""
import argparse
import csv
import json
import shutil
import sqlite3
import sys
import time
from contextlib import ExitStack, closing
from datetime import date
from pathlib import Path

from core import Catalog, bind_run, digest, file_stamp, index_sources, iter_months, load_legacy
from core import open_read, open_write, source_specs, standard_json, writer_lock
from gee_backend import load_pool
from pixels import ServiceGate, native_reader, run_scenes
from independent import run_independent_scenes

HERE = Path(__file__).resolve().parent
VERSION_ROOT = HERE.parent
REPO = VERSION_ROOT.parent
DEFAULT_CATALOG = REPO.parent / "landsat_catalog_v1_1_20261205" / "catalog_run"
DEFAULT_INPUTS = REPO / "mpc_v434" / "data_v434" / "run.json"
DEFAULT_LEGACY = VERSION_ROOT / "legacy" / "landsat_mpc_v32_complete.py"


def positive(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return number


def parse_month(value):
    try:
        if date.fromisoformat(value + "-01").strftime("%Y-%m") == value:
            return value
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("expected YYYY-MM")


def cli(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("stage", choices=("index", "scopes", "plan", "run", "retry", "export", "status", "gee-jobs"))
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--catalog", type=Path, default=DEFAULT_CATALOG)
    p.add_argument("--inputs", type=Path, default=DEFAULT_INPUTS, help="production input manifest, read-only")
    p.add_argument("--legacy-code", type=Path, default=DEFAULT_LEGACY)
    p.add_argument("--legacy-cache", type=Path, help="checkpointed read-only V3.2 cache or its frozen snapshot")
    p.add_argument("--prior-sparse", type=Path, help="checkpointed read-only V4.3.4 MPC sparse directory")
    p.add_argument("--gee-config", type=Path, help="explicit opt-in configuration for approved GEE work")
    p.add_argument("--independent", action="store_true", help="separate MPC and GEE scene ownership for 2019")
    p.add_argument("--month", type=parse_month)
    p.add_argument("--pilot-rows-per-queue", type=positive, help="pin an independent sample run")
    p.add_argument("--workers", type=positive, default=1)
    p.add_argument("--max-scenes", type=positive)
    p.add_argument("--min-free-gib", type=positive, default=30)
    p.add_argument("--requeue-review", metavar="ITEM_ID", help="run retry again for a manually resolved item")
    p.add_argument("--band", help="restrict --requeue-review to a band")
    p.add_argument("--item-id", help="STAC Item to use as the GEE validation subject")
    p.add_argument("--job-file", type=Path, help="new offline validation job JSON file")
    p.add_argument("--allow-incomplete-export", action="store_true")
    p.add_argument("--all-complete", action="store_true")
    p.add_argument("--water-rule", choices=("qa_water", "mndwi", "and", "or"))
    p.add_argument("--min-mndwi", type=float)
    args = p.parse_args(argv)
    if args.independent and args.stage in ("plan", "run", "retry"):
        if not args.month or not args.month.startswith("2019-"):
            p.error("--independent requires an explicit 2019 month")
        if not args.gee_config:
            p.error("--independent production requires --gee-config")
    if args.min_free_gib < 30:
        p.error("the disk reserve must be at least 30 GiB")
    if args.requeue_review and (args.stage != "retry" or not args.month):
        p.error("--requeue-review requires retry and --month")
    if args.stage == "gee-jobs" and not all((args.month, args.item_id, args.band, args.job_file)):
        p.error("gee-jobs requires --month, --item-id, --band and --job-file")
    if args.band and not args.requeue_review and args.stage != "gee-jobs":
        p.error("--band requires --requeue-review or gee-jobs")
    if args.stage == "export" and (bool(args.month) == args.all_complete):
        p.error("export needs exactly one of --month and --all-complete")
    if args.all_complete and args.allow_incomplete_export:
        p.error("--all-complete cannot export partial months")
    if (args.water_rule or args.min_mndwi is not None) and args.stage != "export":
        p.error("water selection options are for export")
    if args.water_rule in ("and", "or", "mndwi") and args.min_mndwi is None:
        p.error("this water selection rule requires --min-mndwi")
    if args.min_mndwi is not None and (not args.water_rule or not -1 <= args.min_mndwi <= 1):
        p.error("--min-mndwi needs a water rule and a threshold between -1 and 1")
    return args


def month_path(output, month):
    return output / "months" / (month + ".sqlite")


def contract_identity(args, catalog):
    from version_probes import snapshot
    code = sorted(HERE.glob("*.py")) + sorted((VERSION_ROOT / "gee").glob("*.py"))
    return {
        "usgs": snapshot() if args.independent else None,
        "schema": 5, "catalog": catalog.identity, "inputs_sha256": digest(args.inputs),
        "legacy_sha256": digest(args.legacy_code),
        "legacy_cache": file_stamp(args.legacy_cache) if args.legacy_cache else None,
        "prior_sparse": [file_stamp(p) for p in sorted(args.prior_sparse.glob("pixels-*.sqlite"))]
        if args.prior_sparse else None,
        "code_sha256": {p.name: digest(p) for p in code},
        "independent": args.independent,
        "gee_config_sha256": digest(args.gee_config) if args.independent and args.gee_config else None,
        "pilot_rows_per_queue": args.pilot_rows_per_queue,
    }


def status(output, month_filter):
    path = output / "inputs.sqlite"
    if not path.is_file():
        raise ValueError(f"No run exists at {output}")
    with closing(open_read(path)) as db:
        print(standard_json({
            "sources": db.execute("SELECT queue,count(*),sum(rows) FROM input_file WHERE scanned=1 GROUP BY queue").fetchall(),
            "index_complete": bool(db.execute("SELECT 1 FROM settings WHERE name='indexed'").fetchone()),
        }))
    for path in sorted((output / "months").glob("*.sqlite")):
        if month_filter and path.stem != month_filter:
            continue
        with closing(open_read(path)) as db:
            print(standard_json({
                "month": path.stem,
                "sealed": bool(db.execute("SELECT 1 FROM month_setting WHERE key='sealed'").fetchone()),
                "pairs": db.execute("SELECT count(*) FROM pair").fetchone()[0],
                "scenes": dict(db.execute("SELECT state,count(*) FROM scene GROUP BY state")),
                "work": dict(db.execute("SELECT state,count(*) FROM work GROUP BY state")),
                "next_retry_utc_epoch": db.execute("SELECT min(next_at) FROM work WHERE state='retry'").fetchone()[0],
                "catalog_issues": db.execute("SELECT key,reason FROM catalog_issue ORDER BY key").fetchall(),
            }))


def requeue(path, item, band):
    with closing(open_write(path)) as db, db:
        query = ("UPDATE work SET state='retry',attempts=0,next_at=?,code=NULL,http_status=NULL "
                 "WHERE state='review' AND scene_id IN (SELECT id FROM scene WHERE item_id=?)")
        parameters = [time.time(), item]
        if band:
            query += " AND band=?"
            parameters.append(band)
        if not db.execute(query, parameters).rowcount:
            raise ValueError("No matching review failure to requeue")


def protect_existing(output, args):
    sources = [args.catalog.resolve(), args.inputs.resolve().parent, args.legacy_code.resolve().parent]
    if args.legacy_cache:
        sources.append(args.legacy_cache.resolve().parent)
    if args.prior_sparse:
        if not args.prior_sparse.is_dir() or not any(args.prior_sparse.glob("pixels-*.sqlite")):
            raise ValueError("No prior sparse shards in the specified directory")
        sources.append(args.prior_sparse.resolve())
    if any(output == root or root in output.parents for root in sources):
        raise ValueError("Use an independent output directory outside the source data directories")
    if output.exists() and not (output / "inputs.sqlite").exists() and any(output.iterdir()):
        if set(p.name for p in output.iterdir()) != {"run.lock"}:
            raise ValueError("Use a new output directory or an existing monthly run")


def write_scopes(inputs, target):
    with target.with_suffix(".tmp").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(("x", "y", "month"))
        writer.writerows(inputs.execute("SELECT DISTINCT x,y,month FROM route ORDER BY month,x,y"))
    target.with_suffix(".tmp").replace(target)
    print(f"scopes {target}", flush=True)


def run(args):
    output = args.output.resolve()
    if args.stage == "status":
        status(output, args.month)
        return 0
    protect_existing(output, args)

    def check_space():
        if shutil.disk_usage(output).free < args.min_free_gib * 1024 ** 3 + 256 * 1024 ** 2:
            raise OSError(f"Disk free space below {args.min_free_gib} GiB; resume after freeing space")

    with writer_lock(output / "run.lock"), ExitStack() as cleanup:
        check_space()
        input_contract = {"inputs_sha256": digest(args.inputs), "legacy_sha256": digest(args.legacy_code),
                          "pilot_rows_per_queue": args.pilot_rows_per_queue, "index_code_sha256": digest(HERE / "core.py")}
        mpc, io, reuse = load_legacy(args.legacy_code)
        inputs_path = output / "inputs.sqlite"
        with closing(open_write(inputs_path)) as inputs:
            bind_run(inputs, input_contract, key="input_contract")
            index_sources(inputs, source_specs(args.inputs), mpc, args.pilot_rows_per_queue, check_space)
            if args.stage == "index":
                return 0
            if args.stage == "scopes":
                write_scopes(inputs, output / "scopes.csv")
                return 0
            catalog = cleanup.enter_context(closing(Catalog(args.catalog)))
            bind_run(inputs, contract_identity(args, catalog))
            if args.stage == "gee-jobs":
                from validation_jobs import write_job

                write_job(month_path(output, args.month), args.item_id, args.band, args.job_file, reuse)
                return 0
            if args.stage == "export":
                from export import export_completed, export_month

                if args.all_complete:
                    export_completed(output, inputs_path, mpc, reuse, check_space, args.water_rule, args.min_mndwi)
                else:
                    export_month(month_path(output, args.month), inputs_path, output / "exports", mpc, reuse,
                                 args.allow_incomplete_export, check_space, args.water_rule, args.min_mndwi)
                return 0
            months = output / "months"
            months.mkdir(exist_ok=True)
            if args.requeue_review:
                existing = month_path(output, args.month)
                if not existing.is_file():
                    raise ValueError(f"No planned month: {args.month}")
                requeue(existing, args.requeue_review, args.band)
            reader = None if args.stage == "plan" else native_reader(mpc, io, ServiceGate(output / "service_cooldown.json"))
            gee_pool = cleanup.enter_context(closing(load_pool(args.gee_config, independent=args.independent))) if reader or args.independent else None
            dispatch = run_independent_scenes if args.independent else run_scenes
            if gee_pool:
                print(f"GEE eligible slots {gee_pool.capacity}", flush=True)
            remaining = args.max_scenes
            try:
                from core import plan_month

                for month in iter_months(inputs, args.month):
                    path = month_path(output, month)
                    if args.stage != "retry":
                        if file_stamp(catalog.db_path) != catalog.identity["catalog_file"]:
                            raise ValueError("Catalog changed while running")
                        with closing(open_write(path)) as plan:
                            if args.independent:
                                from version_plan import plan_versioned
                                sealed = plan_versioned(inputs, plan, catalog, month, mpc, check_space, output, gee_pool)
                            else:
                                sealed = plan_month(inputs, plan, catalog, month, mpc, check_space)
                        if not sealed:
                            print(f"month {month} blocked by directory issues", flush=True)
                            return 2
                        print(f"month {month} candidate plan sealed", flush=True)
                    elif not path.is_file():
                        continue
                    if reader is not None:
                        done = dispatch(path, inputs_path, args.legacy_cache, args.prior_sparse, mpc, io, reuse, reader,
                                          args.workers, check_space, remaining, retry=args.stage == "retry", gee_pool=gee_pool)
                        if remaining is not None:
                            remaining -= done
                            if remaining == 0:
                                break
                if args.stage == "run" and (remaining is None or remaining > 0):
                    for month in iter_months(inputs, args.month):
                        path = month_path(output, month)
                        if path.is_file():
                            done = dispatch(path, inputs_path, args.legacy_cache, args.prior_sparse,
                                                  mpc, io, reuse, reader, args.workers, check_space, remaining, retry=True,
                                                  gee_pool=gee_pool)
                            if remaining is not None:
                                remaining -= done
                                if remaining == 0:
                                    break
            finally:
                if reader:
                    reader.close()
    return 0


if __name__ == "__main__":
    try:
        sys.exit(run(cli()))
    except (ValueError, OSError, sqlite3.Error) as error:
        print(f"{type(error).__name__}: {error}", file=sys.stderr, flush=True)
        sys.exit(1)

