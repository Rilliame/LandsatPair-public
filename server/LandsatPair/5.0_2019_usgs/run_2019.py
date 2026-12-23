"""Start the independent 2019 production after the verified 2023 handover."""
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
OUTPUT = ROOT / "runs/production_2019"
CONTROL = ROOT / "runs/production_2019_control"
PRIOR = ROOT.parent / "5.0_2023_usgs/runs/production_2023"
PRIOR_CONTROL = PRIOR.with_name(PRIOR.name + "_control")
CONFIG = ROOT / "config/gee_2019.json"
ENTRY = ROOT / "landsatpair.py"
MONTHS = tuple(f"2019-{month:02d}" for month in range(1, 13))
PROGRESS = CONTROL / "progress.json"
LOG = CONTROL / "run.log"


def validate_environment():
    if VERSION != "5.0_2019_usgs":
        raise ValueError("Wrong 2019 entry point")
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


PRIOR_MONTHS = {f"2023-{i:02d}" for i in range(1, 13)}
RELEASE = CONTROL / "release.json"
HANDOFF = CONTROL / "handoff.json"


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def enabled():
    settings = read_json(RELEASE)
    return (settings.get("enabled") is True and settings.get("year") == 2019
            and settings.get("entry") == str(ROOT / "run_2019.py")
            and settings.get("version") == VERSION)


def validate_prior_exports(output):
    """Require a final manifest, a closed ledger and readable Parquet footers per month."""
    import pyarrow.parquet as pq

    verified = {}
    for path in sorted((output / "exports").glob("2023-??_*/manifest.json")):
        manifest = read_json(path)
        month = manifest.get("month")
        if manifest.get("complete") is not True or month not in PRIOR_MONTHS:
            continue
        if path.parent.name[:7] != month:
            raise ValueError("Mismatched manifest path")
        pairs = manifest["candidate_pairs"]
        pixels = manifest["pixel_slots"]
        if pixels != pairs * 9:
            raise ValueError(f"Unexpected pixel slot count for {month}")
        for name, expected in (("candidate_scenes.parquet", pairs), ("pixels.parquet", pixels)):
            with pq.ParquetFile(path.parent / name) as file:
                if file.metadata.num_rows != expected:
                    raise ValueError(f"Row count mismatch for {month}/{name}")
        with closing(open_read(output / "months" / f"{month}.sqlite")) as db:
            counts = dict(db.execute("SELECT state,count(*) FROM scene GROUP BY state"))
            if counts != manifest["scenes"] or set(counts) - {"complete"}:
                raise ValueError(f"Unfinished scenes in {month}")
            if db.execute("SELECT count(*) FROM pair").fetchone()[0] != pairs:
                raise ValueError(f"Pair count mismatch for {month}")
            if not db.execute("SELECT 1 FROM month_setting WHERE key='versions_bound'").fetchone():
                raise ValueError(f"Version plan unbound for {month}")
        verified[month] = path.parent.name
    if set(verified) != PRIOR_MONTHS:
        raise ValueError("Missing complete exports: " + ", ".join(sorted(PRIOR_MONTHS - set(verified))))
    return verified


def prior_processes():
    # At normal handover the old launcher has already exited. Do not trust a PID alone.
    command = """$ErrorActionPreference='Stop'
    $list = @(Get-CimInstance Win32_Process -Filter "Name like 'python%.exe'" |
      Where-Object { $_.CommandLine -and $_.CommandLine.Contains($env:LP_PRIOR_ROOT) -and
        $_.CommandLine -match 'run_2023[.]py|landsatpair[.]py|gee_worker[.]py' } |
      Select-Object -ExpandProperty ProcessId)
    ConvertTo-Json -InputObject $list -Compress"""
    response = subprocess.check_output(
        ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", command],
        env={**os.environ, "LP_PRIOR_ROOT": str(PRIOR.parents[1])}, timeout=25, text=True
    )
    return json.loads(response)


def prior_ready():
    state = read_json(PRIOR_CONTROL / "progress.json")
    if state.get("year") != 2023 or state.get("version") != "5.0_2023_usgs":
        return "unexpected 2023 identity", {}
    if state.get("stage") != "finished":
        return "2023 stage " + str(state.get("stage")), {}
    if state.get("months") != {m: "complete" for m in PRIOR_MONTHS}:
        return "2023 requires all 12 months complete", {}
    if read_json(PRIOR_CONTROL / "release.json").get("enabled") is not True:
        return "2023 maintenance pause", {}
    if prior_processes():
        return "2023 processes still exiting", {}
    if not all(path.is_file() for path in (PRIOR_CONTROL / "launcher.lock", PRIOR / "run.lock")):
        return "2023 lock paths missing", {}
    with writer_lock(PRIOR_CONTROL / "launcher.lock"), writer_lock(PRIOR / "run.lock"):
        if read_json(PRIOR_CONTROL / "progress.json") != state:
            return "2023 changed during verification", {}
        verified = validate_prior_exports(PRIOR)
        if prior_processes() or read_json(PRIOR_CONTROL / "progress.json") != state:
            return "2023 active during verification", {}
    return "ready", verified


def validate_inputs():
    from core import Catalog, standard_json
    from landsat_monthly import cli, contract_identity
    args = cli(["run", "--output", str(OUTPUT), "--catalog", str(DEFAULT_CATALOG),
                "--inputs", str(DEFAULT_INPUTS), "--gee-config", str(CONFIG), "--independent",
                "--month", "2019-01", "--workers", "4"])
    with closing(Catalog(DEFAULT_CATALOG)) as catalog, closing(open_read(OUTPUT / "inputs.sqlite")) as db:
        source = db.execute("SELECT value FROM settings WHERE name='contract'").fetchone()
        if not source or source[0] != standard_json(contract_identity(args, catalog)):
            raise ValueError("Unexpected 2019 code, catalog, configuration or source change")
        if not db.execute("SELECT 1 FROM settings WHERE name='indexed'").fetchone():
            raise ValueError("Incomplete 2019 input index")


def wait_for_2023(wait):
    previous = None
    while True:
        try:
            if not enabled():
                return False
            reason, exports = prior_ready()
            if reason == "ready":
                validate_environment()
                validate_inputs()
                if not enabled():
                    return False
        except (OSError, KeyError, ValueError, sqlite3.Error, subprocess.SubprocessError) as exc:
            reason, exports = f"check failed {type(exc).__name__}: {str(exc)[:200]}", {}
        if reason != "ready" and not wait:
            raise RuntimeError("2019 launch blocked: " + reason)
        note = {"checked_utc":datetime.now(timezone.utc).isoformat(), "launcher_pid":os.getpid(),
                "state":reason, "prior_exports":exports, "interval_seconds":60}
        temp = HANDOFF.with_suffix(".tmp")
        temp.write_text(json.dumps(note, indent=2), encoding="utf-8")
        temp.replace(HANDOFF)
        if reason == "ready":
            return True
        if previous != reason:
            report("waiting_for_2023", reason=reason)
            previous = reason
        time.sleep(60)


def report(stage, month=None, **details):
    state = {"stage":stage, "month":month, "year":2019, "version":VERSION,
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
    parser.add_argument("--wait-for-2023", action="store_true", help="wait for the verified 2023 handover")
    args = parser.parse_args()
    validate_environment()
    if args.check:
        validate_inputs()
        reason, _ = prior_ready()
        print(json.dumps({"version":VERSION, "root":str(ROOT), "output":str(OUTPUT), "mpc":4, "gee":4, "scheduler":"usgs_batches", "snapshot":snapshot()["catalog_snapshot_date"], "batch":"UTC calendar thirds", "month_writers":1, "handover":reason}))
        return 0
    with writer_lock(CONTROL / "launcher.lock"):
        try:
            if not wait_for_2023(args.wait_for_2023):
                report("paused")
                return 0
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
