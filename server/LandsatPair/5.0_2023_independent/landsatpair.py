"""LandsatPair 5.0 catalog, monthly matching and pixel workflow."""
import argparse
import sqlite3
import subprocess
import sys
from pathlib import Path

VERSION = "5.0_2023_independent"
ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "extraction"))

from landsat_monthly import DEFAULT_CATALOG, DEFAULT_INPUTS, cli, run


def stage(name, values):
    return run(cli([name, *map(str, values)]))


def catalog(values):
    script = ROOT / "catalog" / "landsat_mpc_catalog.py"
    return subprocess.run([sys.executable, "-B", "-X", "utf8", "-u", str(script), *map(str, values)]).returncode


def require_catalog(values):
    result = catalog(values)
    if result:
        raise RuntimeError(f"Catalog stage exited with code {result}")


def workflow(argv):
    parser = argparse.ArgumentParser(description="Use a completed catalog or explicitly prepare a new one, then extract and export.")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--inputs", type=Path, default=DEFAULT_INPUTS)
    parser.add_argument("--catalog", type=Path)
    parser.add_argument("--snapshot-dir", type=Path)
    parser.add_argument("--build-catalog", action="store_true")
    parser.add_argument("--prepare-snapshot", action="store_true")
    parser.add_argument("--inherit-from", type=Path, action="append", default=[])
    parser.add_argument("--verified-evidence", type=Path, default=ROOT / "catalog" / "verified_windows.json")
    parser.add_argument("--stac-interval", type=float, default=0.25)
    parser.add_argument("--local-workers", type=int, default=8)
    parser.add_argument("--commit-batch", type=int, default=32)
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument("--independent", action="store_true")
    parser.add_argument("--month")
    parser.add_argument("--max-scenes", type=int)
    parser.add_argument("--pilot-rows-per-queue", type=int)
    parser.add_argument("--legacy-cache", type=Path)
    parser.add_argument("--prior-sparse", type=Path)
    parser.add_argument("--gee-config", type=Path)
    parser.add_argument("--no-export", action="store_true")
    parser.add_argument("--water-rule")
    parser.add_argument("--min-mndwi", type=float)
    a = parser.parse_args(argv)
    if (a.prepare_snapshot or a.inherit_from) and not a.build_catalog:
        parser.error("Preparing a snapshot or inheriting tiles requires --build-catalog")
    if a.build_catalog and (not a.catalog or not a.snapshot_dir):
        parser.error("--build-catalog requires an explicit output --catalog and --snapshot-dir")
    target = (a.catalog or DEFAULT_CATALOG).resolve()
    base = ["--output", a.output, "--inputs", a.inputs, "--catalog", target]
    for key in ("pilot_rows_per_queue", "legacy_cache", "prior_sparse", "gee_config"):
        value = getattr(a, key)
        if value is not None:
            base.extend((f"--{key.replace('_', '-')}", value))
    if a.independent:
        base.append("--independent")
    extra = ["--workers", a.workers]
    if a.max_scenes is not None:
        extra.extend(("--max-scenes", a.max_scenes))
    if a.month:
        extra.extend(("--month", a.month))
    # Validate execution options before creating files or downloading a new snapshot.
    cli(["run", *map(str, [*base, *extra])])
    export = [*base, *(["--month", a.month] if a.month else ["--all-complete"])]
    for key in ("water_rule", "min_mndwi"):
        value = getattr(a, key)
        if value is not None:
            export.extend((f"--{key.replace('_', '-')}", value))
    if not a.no_export:
        cli(["export", *map(str, export)])
    if a.build_catalog:
        if target == DEFAULT_CATALOG.resolve():
            parser.error("Choose a separate catalog directory when rebuilding")
        scope_file = a.output.resolve() / "scopes.csv"
        stage("scopes", base)
        if a.prepare_snapshot:
            require_catalog(["prepare", "--snapshot-dir", a.snapshot_dir, "--all"])
        if a.inherit_from:
            sources = [x for path in a.inherit_from for x in ("--from-catalog", path)]
            require_catalog(["inherit", *sources, "--snapshot-dir", a.snapshot_dir, "--out", target])
        require_catalog([
            "query", "--snapshot-dir", a.snapshot_dir, "--scopes", scope_file, "--out", target,
            "--verified-evidence", a.verified_evidence, "--stac-interval", a.stac_interval,
            "--local-workers", a.local_workers, "--commit-batch", a.commit_batch,
        ])
    code = stage("run", [*base, *extra])
    if code or a.no_export:
        return code
    # A partial run with --month leaves its planned results and future retries in place.
    if a.month:
        from landsat_monthly import month_path
        from core import open_read
        from contextlib import closing

        p = month_path(a.output.resolve(), a.month)
        if not p.is_file():
            return 0
        with closing(open_read(p)) as db:
            if db.execute("SELECT 1 FROM scene WHERE state<>'complete' LIMIT 1").fetchone():
                print(f"month {a.month} still has pixel work; no complete export", flush=True)
                return 0
    return stage("export", export)


def main(argv=None):
    if argv is None:
        argv = sys.argv[1:]
    if not argv or argv[0] in ("-h", "--help"):
        print(
            f"LandsatPair {VERSION}\n"
            "  workflow     Use V1.3 catalog, match, extract and export complete months\n"
            "  catalog      V1.3 prepare, inherit or query\n"
            "  scopes       Reusable observation index and catalog scope list\n"
            "  index / plan / run / retry / status / export\n"
            "  gee-jobs     Generate validation input from committed MPC native cells\n"
            "  gee-verify   Explicit opt-in, read-only GEE/MPC comparison"
        )
        return 0
    command, values = argv[0], argv[1:]
    if command == "--version":
        print(VERSION)
        return 0
    if command == "catalog":
        return catalog(values)
    if command == "workflow":
        return workflow(values)
    if command == "gee-verify":
        from gee.gee_local import main as verify

        return verify(values)
    return stage(command, values)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, OSError, TypeError, KeyError, RuntimeError, sqlite3.Error) as exc:
        print(f"{type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        sys.exit(1)

