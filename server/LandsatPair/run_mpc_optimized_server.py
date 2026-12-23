"""Start the two production MPC queues with the validated v2 settings."""

import argparse
from contextlib import closing
from datetime import datetime
import json
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import sys


CATALOG = "mpc_landsat_catalog_v2.sqlite"
PIXELS = "hourly_pixel_cache_v2.sqlite"
QUEUES = (("ph_alk", "mpc_hourly_ph_alk"), ("other_only", "mpc_hourly_other"))


def read_marker(path):
    return json.loads(path.read_text(encoding="utf-8"))["settings"]


def resolve_queues(root):
    catalog, cache = root / CATALOG, root / PIXELS
    if not catalog.is_file() or not cache.is_file():
        raise FileNotFoundError("The validated v2 catalog and pixel-cache snapshots are required.")
    legacy = [root / name for _, name in QUEUES]
    first = read_marker(legacy[0] / "run.json")
    request_root = Path(first["source_files"][0]["path"]).parent.parent
    with closing(sqlite3.connect(catalog.as_uri() + "?mode=ro", uri=True)) as conn:
        identity = conn.execute("SELECT value FROM index_info WHERE key='id'").fetchone()
    if identity != (first["index_id"],):
        raise ValueError("Catalog snapshot identity does not match the legacy run.")
    launches = []
    for (queue, old_name), previous in zip(QUEUES, legacy):
        source = request_root / queue
        if not (source / "source-1.parquet").is_file():
            raise FileNotFoundError(source)
        marker = previous / "run.json"
        settings = read_marker(marker) if marker.exists() else first
        recorded_source = Path(settings["source_files"][0]["path"]).parent
        if marker.exists() and (recorded_source != source or settings["index_id"] != identity[0]):
            raise ValueError(f"Input or catalog identity does not match {previous}")
        target = root / f"{old_name}_v2"
        command = [sys.executable, "-X", "faulthandler", "-X", "utf8", "-u",
                   str(root / "landsat_mpc_optimized.py"),
                   "--input", str(source), "--output", str(target),
                   "--mode", "all", "--index", str(catalog), "--pixel-cache", str(cache),
                   "--batch-size", str(settings["batch_size"]), "--search-days", str(settings["search_days"]),
                   "--size", str(settings["size"]), "--missions", *settings["missions"],
                   "--include-tier2" if settings["include_tier2"] else "--no-include-tier2",
                   "--group-batches", "4", "--workers", "24", "--lazy-catalog",
                   "--cache-mb", "1024", "--handles", "32", "--attempts", "2",
                   "--bands", "all", "--derive", "inline"]
        for option, name in (("--water-rule", "water_rule"), ("--min-mndwi", "min_mndwi"),
                             ("--max-distance-m", "max_distance_m")):
            if settings.get(name) is not None:
                command.extend([option, str(settings[name])])
        if marker.exists():
            command.extend(["--continue-from", str(previous)])
        launches.append((queue, previous, target, command))
    return launches


def run(root):
    log_directory = root.parent / "worklog" / "LandsatPair" / "run_logs"
    log_directory.mkdir(parents=True, exist_ok=True)
    date = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    log_path = log_directory / f"mpc_v2_{date}.log"
    with (log_path.open("x", encoding="utf-8", buffering=1) as log,
          closing(sqlite3.connect(root / "mpc_v2_launcher.sqlite", timeout=0)) as launcher):
        def report(message):
            # Some GDAL diagnostics include the signed query string.
            clean = re.sub(r"""(https?://[^\s?'"<>]+)\?[^\s'"<>]+""", r"\1?[redacted]", message, flags=re.I)
            log.write(clean + "\n")
            print(clean, flush=True)

        try:
            launcher.execute("BEGIN IMMEDIATE")
            report(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] MPC v2 started. Log: {log_path}")
            report("Configuration: 4 batches per group, 24 scene workers, lazy catalog, all bands, local derivation.")
            for queue, previous, output, command in resolve_queues(root):
                source_scan = previous / "input_id_scan.json"
                if source_scan.is_file() and not (output / "run.json").exists():
                    output.mkdir(parents=True, exist_ok=True)
                    id_scan = output / source_scan.name
                    if not id_scan.exists():
                        pending = id_scan.with_suffix(".pending")
                        shutil.copyfile(source_scan, pending)
                        pending.replace(id_scan)
                report(f"Starting {queue}. Output: {output}")
                with subprocess.Popen(command, cwd=root, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                      text=True, encoding="utf-8", errors="replace") as process:
                    for line in process.stdout:
                        report(line.rstrip("\r\n"))
                    code = process.wait()
                report(f"{queue} exit code: {code}")
                if code:
                    return code
        except Exception as error:
            report(f"Launcher error: {error}")
            return 1
        report(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] Both queues completed.")
        return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="Validate production paths without matching")
    args = parser.parse_args()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    root = Path(__file__).resolve().parent
    if args.check:
        for queue, previous, output, command in resolve_queues(root):
            print(json.dumps({"queue": queue, "output": str(output), "command": command}, ensure_ascii=False))
        return 0
    return run(root)


if __name__ == "__main__":
    raise SystemExit(main())
