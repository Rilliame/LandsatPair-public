"""Start the independent 2023 production after the verified 1998 handover."""
import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from landsatpair import DEFAULT_CATALOG, DEFAULT_INPUTS, VERSION
from core import open_read, writer_lock
from gee_backend import load_pool
from version_probes import snapshot

ROOT = Path(__file__).resolve().parent
OUTPUT = ROOT / "runs/production_2023"
CONTROL = ROOT / "runs/production_2023_control"
PRIOR = ROOT.parent / "5.0/runs/joint_1998_20261209"
PRIOR_CONTROL = PRIOR.with_name(PRIOR.name + "_control")
CONFIG = ROOT / "config/gee_2023.json"
ENTRY = ROOT / "landsatpair.py"
MONTHS = tuple(f"2023-{month:02d}" for month in range(1, 13))
PROGRESS = CONTROL / "progress.json"
LOG = CONTROL / "run.log"


def validate_environment():
    if VERSION != "5.0_2023_usgs":
        raise ValueError("Wrong 2023 entry point")
    for path in (ENTRY, CONFIG, DEFAULT_INPUTS, DEFAULT_CATALOG / "catalog.sqlite"):
        if not path.is_file():
            raise ValueError(f"Missing production input: {path}")
    snapshot()
    if shutil.disk_usage(ROOT).free < 30 * 1024**3:
        raise ValueError("Insufficient production disk space")
    with closing(load_pool(CONFIG, independent=True)) as pool:
        if not pool.batch or len(pool.projects) != 1 or pool.capacity != 4:
            raise ValueError("Expected one active GEE project with four slots")


def manifest_months(output):
    complete = set()
    for path in (output / "exports").glob("*/manifest.json"):
        manifest = json.loads(path.read_text(encoding="utf-8-sig"))
        if (manifest.get("complete") is True
                and (path.parent / "pixels.parquet").is_file()
                and (path.parent / "candidate_scenes.parquet").is_file()):
            complete.add(manifest["month"])
    return complete


def assert_1998_finished():
    state = json.loads((PRIOR_CONTROL / "progress.json").read_text(encoding="utf-8-sig"))
    months = state.get("months", {})
    expected = {f"1998-{month:02d}" for month in range(1, 13)}
    if state.get("stage") != "finished" or set(months) != expected:
        raise ValueError("1998 production has not finished")
    completed = manifest_months(PRIOR)
    with closing(open_read(PRIOR / "inputs.sqlite")) as db:
        for month, status in months.items():
            if status == "complete" and month in completed:
                continue
            if status == "no_routes" and not db.execute("SELECT 1 FROM route WHERE month=? LIMIT 1", (month,)).fetchone():
                continue
            raise ValueError(f"1998 handover is blocked by {month}: {status}")
    # Both legacy processes hold these locks while they are using the production paths.
    with writer_lock(PRIOR_CONTROL / "launcher.lock"), writer_lock(PRIOR / "run.lock"):
        pass


def report(stage, month=None, **details):
    state = {"stage":stage, "month":month, "year":2023, "version":VERSION,
             "launcher_pid":os.getpid(), "timestamp_utc":datetime.now(timezone.utc).isoformat(), **details}
    message = json.dumps(state, ensure_ascii=True)
    temporary = PROGRESS.with_suffix(".tmp")
    temporary.write_text(message + "\n", encoding="utf-8")
    temporary.replace(PROGRESS)
    with LOG.open("a", encoding="utf-8") as file:
        file.write(message + "\n")
    print(message, flush=True)


def call(stage, month=None):
    args = ["--output", str(OUTPUT), "--inputs", str(DEFAULT_INPUTS), "--catalog", str(DEFAULT_CATALOG),
            "--gee-config", str(CONFIG),
            "--independent"]
    if month:
        args.extend(("--month", month))
    if stage in ("run", "retry"):
        args.extend(("--workers", "4"))
    with LOG.open("a", encoding="utf-8", buffering=1) as stream:
        with subprocess.Popen([sys.executable, "-B", "-X", "utf8", "-u", str(ENTRY), stage, *args],
                              cwd=ROOT, stdout=stream, stderr=subprocess.STDOUT) as process:
            report(stage, month, child_pid=process.pid)
            code = process.wait()
    if code and (stage != "run" or code != 2):
        raise RuntimeError(f"{stage} {month or ''} exited with code {code}")
    return code


def month_state(month):
    path = OUTPUT / "months" / (month + ".sqlite")
    if not path.is_file():
        with closing(open_read(OUTPUT / "inputs.sqlite")) as db:
            exists = db.execute("SELECT 1 FROM route WHERE month=? LIMIT 1", (month,)).fetchone()
        return ("unplanned" if exists else "no_routes"), None
    with closing(open_read(path)) as db:
        if not db.execute("SELECT 1 FROM month_setting WHERE key='versions_bound'").fetchone():
            return "catalog_blocked", None
        if not db.execute("SELECT 1 FROM scene WHERE state<>'complete' LIMIT 1").fetchone():
            return "complete", None
        due = db.execute(
            "SELECT min(due) FROM (SELECT w.next_at AS due FROM work w JOIN scene s ON s.id=w.scene_id "
            "WHERE w.state='retry' AND s.state IN ('waiting','review') "
            "UNION ALL SELECT next_at AS due FROM dispatch_probe)"
        ).fetchone()[0]
        return "open", due


def export_if_complete(month):
    if month_state(month)[0] == "complete" and month not in manifest_months(OUTPUT):
        call("export", month)


def retry_missing_products():
    # A failed version lookup must not masquerade as a finished month.
    for attempt, delay in enumerate((60, 600, 3600), 1):
        pending = []
        for month in MONTHS:
            path = OUTPUT / "months" / (month + ".sqlite")
            if not path.is_file():
                continue
            with closing(open_read(path)) as db:
                if db.execute("SELECT 1 FROM catalog_issue WHERE reason='both_versions_missing' LIMIT 1").fetchone():
                    pending.append(month)
        if not pending:
            return
        report("version_retry_wait", months=pending, attempt=attempt, delay_seconds=delay)
        time.sleep(delay)
        for month in pending:
            if call("run", month) != 2:
                export_if_complete(month)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="validate setup without launching production")
    args = parser.parse_args()
    validate_environment()
    if args.check:
        assert_1998_finished()
        print(json.dumps({"version":VERSION, "root":str(ROOT), "output":str(OUTPUT), "mpc":4, "gee":4, "scheduler":"usgs_batches", "snapshot":snapshot()["catalog_snapshot_date"], "batch":"UTC calendar thirds"}))
        return 0
    assert_1998_finished()
    with writer_lock(CONTROL / "launcher.lock"):
        try:
            report("starting")
            call("index")
            for month in MONTHS:
                state, _ = month_state(month)
                if state in ("complete", "no_routes"):
                    export_if_complete(month)
                    continue
                if call("run", month) == 2:
                    report("catalog_blocked", month)
                else:
                    export_if_complete(month)

            retry_missing_products()
            while True:
                states = {month:month_state(month) for month in MONTHS}
                retries = [(due, month) for month, (_, due) in states.items() if due is not None]
                if not retries:
                    summary = {month:state for month, (state, _) in states.items()}
                    clean = all(state in ("complete", "no_routes") for state in summary.values())
                    report("finished" if clean else "finished_with_open_months", months=summary)
                    return 0
                due, month = min(retries)
                if due > time.time():
                    report("retry_wait", month, next_retry_utc=datetime.fromtimestamp(due, timezone.utc).isoformat())
                    while (delay := due-time.time()) > 0:
                        time.sleep(min(60, delay))
                call("retry", month)
                _, next_due = month_state(month)
                if next_due is not None and next_due <= due:
                    raise RuntimeError(f"{month} retry journal did not advance")
                export_if_complete(month)
        except (OSError, ValueError, RuntimeError, sqlite3.Error) as exc:
            report("failed", error=f"{type(exc).__name__}: {exc}")
            return 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, RuntimeError, sqlite3.Error) as exc:
        print(f"{type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        sys.exit(1)
