"""Isolated MPC matcher. The production launchers and the two original scripts need no changes."""

import argparse
from collections import Counter, defaultdict, deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import closing
from dataclasses import replace
from hashlib import sha256
from itertools import islice
import json
import math
from pathlib import Path
import shutil
import sqlite3
from tempfile import TemporaryDirectory
from time import perf_counter, process_time

import pyarrow as pa

import landsat_mpc_pipeline as mpc
import landsat_mpc_scene_reuse as original
from landsat_mpc_optimized_io import BandCache, Catalog, RasterAccess, catalog_geometry, geometry, timed


TEMPERATURE = {*mpc.ST, "ST_QA"}
ISSUES = "band_issues.jsonl"
CONTRACT = "mpc_output_contract.json"
RAW_COLUMNS = {band: ("dn_" if band in mpc.SR + mpc.ST else "") + band.lower() for band in mpc.SAMPLE_BANDS}


def raw_pixel(slot, pair, values, derive):
    if derive and slot["row"] is not None:
        return mpc.pixel_row({**slot, **values}, pair)
    offsets = (slot["row_offset"], slot["col_offset"])
    return {
        **slot, **{column: values.get(band) for band, column in RAW_COLUMNS.items()},
        "pixel_id": mpc.stable_id(pair["pair_id"], *offsets),
        "product_pixel_id": mpc.stable_id(pair["product_pair_id"], *offsets),
        "mndwi_status": "deferred" if slot["row"] is not None else "grid_unresolved",
        "pixel_status": "deferred" if slot["row"] is not None else "grid_unresolved",
    }


def unresolved_slots(pair, size):
    radius = size // 2
    for number, (row, col) in enumerate(((r, c) for r in range(-radius, radius + 1)
                                         for c in range(-radius, radius + 1)), 1):
        yield {"pair_id": pair["pair_id"], "pixel_number": number, "row_offset": row, "col_offset": col,
               "row": None, "col": None}


def reason(band, name, retryable=False):
    return {"band": band, "reason": name, "retryable": retryable, "operation": None,
            "type": None, "attempts": 0}


def mark_affected(issues, output, values=None):
    for band, issue in issues.items():
        issue["affected"] = {pair_id: [pixel["pixel_id"] for pixel in rows
                                      if values is None or issue["reason"] == "temperature_deferred"
                                      or band not in values[pixel["row"], pixel["col"]]]
                             for pair_id, rows in output.items()}
    return issues


def scene(key, job, records, args, reader, cache, targets=None):
    metrics = Counter()
    bands = job.bands
    wanted = set(bands) if targets is None else set(bands) & targets
    if args.bands == "primary":
        wanted -= TEMPERATURE
    issues = {band: reason(band, "temperature_deferred") for band in set(bands) - wanted
              if args.bands == "primary" and band in TEMPERATURE}
    anchor = next(band for band in mpc.SR if band in bands)
    legacy, stored = cache.all_grids(key, metrics)
    cached_reference = stored.pop("__reference__", stored.get(anchor))
    grids = {**legacy, **stored}
    delta = defaultdict(dict)
    config = {**mpc.GDAL_CONFIG, "GDAL_HTTP_MAX_RETRY": "0"}
    if args.no_head:
        config["CPL_VSIL_CURL_USE_HEAD"] = "NO"
    with mpc.rasterio.Env(**config):
        reference = grids.get(anchor) or reader.get_grid(bands[anchor])
        canonical_error = None
        if reference is None:
            reference, canonical_error = reader.band(bands[anchor], anchor, None, None, (), delta, metrics)
        if reference is None:
            declared = catalog_geometry(job.pairs[0])
            # A second, readable COG must independently confirm CRS, transform and shape.
            if declared:
                for band in (name for name in bands if name != anchor and name in mpc.SR + mpc.QA):
                    verified, error = reader.band(bands[band], band, grids.get(band), None, (), delta, metrics)
                    if error:
                        issues[band] = error
                    if verified and geometry(verified) == declared:
                        reference = grids[band] = verified
                        metrics["verified_grid_fallback"] += 1
                        break
            if canonical_error:
                issues[anchor] = canonical_error
        else:
            grids[anchor] = reference

        if reference is None:
            issues.setdefault(anchor, reason(anchor, "native_reference_unavailable", True))
            for band in wanted - set(issues):
                issues[band] = reason(band, "native_grid_unresolved", True)
            for pair in job.pairs:
                pair.update(bands=[], unaligned_bands=[])
            output = {p["pair_id"]: [raw_pixel(slot, p, {}, False) for slot in unresolved_slots(p, args.size)]
                      for p in job.pairs}
            return output, mark_affected(issues, output), metrics

        if stored and (cached_reference is None or geometry(reference) != geometry(cached_reference)):
            raise RuntimeError(f"Cached native reference differs for {job.pairs[0]['product_id']}. "
                               "Keep the published results and verify this product grid in a fresh pixel cache.")
        with timed(metrics, "native_geometry_seconds"):
            slots, _, centers = mpc.scene_slots(reference, job.pairs, records, args.size)
        values = cache.values(key, centers, reference, legacy, metrics)
        unaligned = set()
        for band, href in bands.items():
            if band not in wanted:
                continue
            grid = grids.get(band)
            remaining = [cell for cell in centers if band not in values[cell]]
            metrics["band_cells_cache_hits"] += len(centers) - len(remaining)
            if not remaining:
                continue
            if band in issues:
                continue
            grid, error = reader.band(href, band, grid, reference, remaining, delta, metrics)
            if error:
                issues[band] = error
            elif grid is None:
                issues[band] = reason(band, "band_grid_missing")
            elif geometry(grid)[:2] != geometry(reference)[:2]:
                unaligned.add(band)
                issues[band] = reason(band, "unaligned_native_grid")
            else:
                grids[band] = grid
        for cell, succeeded in delta.items():
            values[cell].update(succeeded)
        # Only successfully observed or masked cells have a key. A failed read is absent.
        cache.store(key, reference, {**grids, "__reference__": replace(reference, blocks=(256, 256), keep_qa_zero=False)},
                    delta, metrics)
        metrics["band_cells_newly_known"] += sum(map(len, delta.values()))

    usable = [band for band in bands if band in wanted and
              (band not in issues or any(band in raw for raw in values.values()))]
    with timed(metrics, "local_pixel_rows_seconds"):
        if wanted != set(bands):
            values = {cell: {band: value for band, value in raw.items() if band in wanted}
                      for cell, raw in values.items()}
        output = {}
        for pair in job.pairs:
            pair.update(grid_crs=reference.crs.to_string(), grid_transform=list(reference.transform)[:6],
                        bands=usable, unaligned_bands=sorted(unaligned))
            output[pair["pair_id"]] = [
                raw_pixel(slot, pair, values[slot["row"], slot["col"]], args.derive == "inline")
                for slot in slots[pair["pair_id"]]
            ]
    return output, mark_affected(issues, output, values), metrics


def plan(table, args, index, duplicates, target, locator, run_id, scope):
    started = perf_counter()
    if "sample_timestamp_utc" not in table.column_names:
        table = table.append_column("sample_timestamp_utc", pa.nulls(table.num_rows, mpc.STAMP))
    rows = mpc.prepare_observations(table, args.search_days, duplicates)
    anomalies = mpc.anomalies_table(table, rows, Path(locator["file"]), locator["first_row"], range(len(rows)))
    keep = [i for i, row in enumerate(rows) if row["has_unique_id"]]
    if scope is not None:
        keep = [i for i in keep if rows[i]["record_id"] in scope["records"]]
    table = table.take(pa.array(keep, type=mpc.INT))
    rows = [rows[i] for i in keep]
    lookups_before = index.metrics.copy()
    found, items, count = index.candidates(rows, args)
    discovery = {}
    if scope is not None:
        for record_id, asset_ids in found.items():
            found[record_id] = [asset for asset in asset_ids
                                if asset.rsplit("#", 1)[-1] in scope["records"][record_id]]
    for alias in {asset for ids in found.values() for asset in ids}:
        discovery[alias] = mpc.scene_metadata(items[alias])
    pairs = mpc.make_pairs([row for row in rows if row["search_start_utc"] is not None], found,
                           {key: val[0] for key, val in discovery.items()})
    if scope is not None:
        expected = set(scope["pairs"])
        if not expected.issubset(pair["pair_id"] for pair in pairs):
            raise RuntimeError(f"Could not resolve requested original product and pair IDs in {target.name}")
        pairs = [pair for pair in pairs if pair["pair_id"] in expected]
        for pair in pairs:
            version = original.scene_key(pair, discovery[pair["asset_id"]][1])
            if version != scope["scene_keys"][pair["pair_id"]]:
                raise ValueError(f"Original scene version or metadata changed for {pair['pair_id']}")
    manifest = {"batch": target.name, "run_id": run_id, "backend": "Microsoft Planetary Computer",
                "extractor": "mpc_optimized", "source": locator, "neighborhood_size": args.size,
                "lookup_groups": count, "discovery_seconds": perf_counter() - started,
                "stac_metrics": {k: v - lookups_before[k] for k, v in index.metrics.items()}}
    batch = original.Batch(target, table, rows, pairs, {key: val[1] for key, val in discovery.items()},
                           anomalies, manifest, started)
    mpc.progress("候选", f"{target.name} 候选配对 {len(pairs)} 个。")
    return batch


def publish(batch, issues, args):
    started = perf_counter()
    pairs, output = batch.pairs, batch.pixels
    if len({p["pair_id"] for p in pairs}) != len(pairs) or set(output) != {p["pair_id"] for p in pairs}:
        raise RuntimeError(f"Pair alignment failed in {batch.target.name}")
    ids = set()
    for pair_id, pixels in output.items():
        if [p["pixel_number"] for p in pixels] != list(range(1, args.size ** 2 + 1)):
            raise RuntimeError(f"Native neighbourhood incomplete for {pair_id}")
        for pixel in pixels:
            if pixel["pair_id"] != pair_id or pixel["pixel_id"] in ids:
                raise RuntimeError(f"Pixel identity mismatch for {pair_id}")
            ids.add(pixel["pixel_id"])
    selection = [mark for pair in pairs for mark in mpc.screen(
        pair, output[pair["pair_id"]], args.min_mndwi, args.water_rule, args.size, args.max_distance_m
    ) if pair["grid_crs"]] if args.water_rule else []
    tables = {"observations": mpc.observations_with_status(batch.table, batch.records),
              "candidate_scenes": pa.Table.from_pylist(pairs, schema=mpc.PAIR_SCHEMA),
              "native_pixels": pa.Table.from_pylist([pixel for p in pairs for pixel in output[p["pair_id"]]],
                                                   schema=mpc.PIXEL_SCHEMA),
              "selection": pa.Table.from_pylist(selection, schema=mpc.RULE_SCHEMA)}
    if batch.anomalies is not None:
        tables["input_anomalies"] = batch.anomalies
    batch.metrics["local_table_seconds"] += perf_counter() - started
    payload = "".join(mpc.json_text(item) + "\n" for item in
                      sorted(issues, key=lambda x: (x["product_id"], x["error"]["band"] or ""))).encode("utf-8")
    batch.manifest.update(raster_metrics=dict(batch.metrics), band_issue_rows=len(issues),
                          band_issues_sha256=sha256(payload).hexdigest())
    with TemporaryDirectory(prefix="publish-", dir=batch.target.parent) as temporary:
        ready = Path(temporary) / batch.target.name
        mpc.publish_batch(ready, tables, batch.manifest)
        (ready / ISSUES).write_bytes(payload)
        ready.rename(batch.target)
    return batch.manifest


def extract(batches, scopes, args, cache, reader, pool):
    jobs, by_batch = {}, defaultdict(list)
    records = {row["record_id"]: row for batch in batches for row in batch.records}
    for batch in batches:
        grouped = defaultdict(list)
        for pair in batch.pairs:
            grouped[pair["asset_id"]].append(pair)
        for asset, pairs in grouped.items():
            bands = batch.assets[asset]
            key = original.scene_key(pairs[0], bands)
            jobs.setdefault(key, original.SceneJob(bands))
            jobs[key].pairs.extend(pairs)
            jobs[key].batches.append((batch, pairs))
            batch.pending += 1
    order = deque(batches)
    waiting = iter(tuple(jobs))

    def schedule(key):
        job = jobs[key]
        bands = None
        if scopes is not None:
            bands = set().union(*(scopes[batch.target.name]["pairs"][pair["pair_id"]]
                                  for batch, pairs in job.batches for pair in pairs))
        return pool.submit(scene, key, job, records, args, reader, cache, bands)

    pending = {schedule(key): key for key in islice(waiting, args.workers)}
    finished, starts = 0, len(jobs)
    last = perf_counter()
    while pending:
        done, _ = wait(pending, timeout=15, return_when=FIRST_COMPLETED)
        for future in done:
            key = pending.pop(future)
            job = jobs.pop(key)
            pixels, issues, metrics = future.result()
            for ordinal, (batch, pairs) in enumerate(job.batches):
                pair_ids = {p["pair_id"] for p in pairs}
                batch.pixels.update({pair_id: pixels[pair_id] for pair_id in pair_ids})
                for error in issues.values():
                    band = error["band"]
                    affected = [{"record_id": p["record_id"], "pair_id": p["pair_id"],
                                 "pixel_ids": error["affected"][p["pair_id"]]}
                                for p in pairs if error["affected"][p["pair_id"]] and
                                (scopes is None or band in scopes[batch.target.name]["pairs"][p["pair_id"]])]
                    if affected:
                        by_batch[batch.target.name].append({"scene_key": key, "product_id": pairs[0]["product_id"],
                                                           "asset_id": pairs[0]["asset_id"],
                                                           "error": {k: v for k, v in error.items() if k != "affected"},
                                                           "pairs": affected})
                if ordinal == 0:
                    batch.metrics.update(metrics)
                    batch.metrics["scenes_processed"] += 1
                    batch.metrics["scenes_with_read_error"] += any(
                        issue["operation"] is not None for issue in issues.values())
                else:
                    batch.metrics["scene_reuses_in_group"] += 1
                batch.pending -= 1
            finished += 1
            if next_key := next(waiting, None):
                pending[schedule(next_key)] = next_key
        now = perf_counter()
        if now - last >= 15 or not pending:
            mpc.progress("提取", f"本组已完成 {finished}/{starts} 景，等待 {len(pending)} 景。")
            last = now
        while order and not order[0].pending:
            batch = order.popleft()
            yield publish(batch, by_batch.pop(batch.target.name, []), args)
    while order:
        batch = order.popleft()
        yield publish(batch, by_batch.pop(batch.target.name, []), args)


def read_scopes(source, only_bands):
    selected = {}
    source_run_id = json.loads((source / "run.json").read_text(encoding="utf-8"))["run_id"]
    old = source / original.FAILED_SCENES_FILE
    entries = [(None, old)] if old.is_file() else []
    entries.extend((p.parent.name, p) for p in sorted((source / "batches").glob(f"batch_*/{ISSUES}")))
    for batch_name, file in entries:
        data = file.read_bytes()
        if batch_name:
            manifest = json.loads((file.parent / "run_manifest.json").read_text(encoding="utf-8"))
            if (manifest["run_id"] != source_run_id or manifest["batch"] != batch_name
                    or sha256(data).hexdigest() != manifest.get("band_issues_sha256")):
                raise ValueError(f"Repair source integrity check failed: {file}")
        for line in data.splitlines(keepends=True):
            if not line.endswith(b"\n") and not batch_name:
                continue
            issue = json.loads(line)
            if not batch_name and issue["run_id"] != source_run_id:
                raise ValueError("Legacy failure ledger has an unexpected run ID")
            # A legacy skipped scene has no output rows to patch. Reconstruct all its bands.
            targets = set(mpc.SAMPLE_BANDS) if not batch_name else {issue["error"]["band"]}
            if only_bands:
                targets &= only_bands
            if not targets:
                continue
            name = batch_name or issue["batch"]
            scope = selected.setdefault(name, {"records": defaultdict(set), "pairs": defaultdict(set), "scene_keys": {}})
            for pair in issue["pairs"]:
                scope["records"][pair["record_id"]].add(issue["product_id"])
                scope["pairs"][pair["pair_id"]].update(targets)
                if scope["scene_keys"].setdefault(pair["pair_id"], issue["scene_key"]) != issue["scene_key"]:
                    raise ValueError("Conflicting scene keys found for one repair pair")
    return selected


def verify_optimized_batch(target, run_id):
    manifest = mpc.verify_batch(target, run_id)
    if sha256((target / ISSUES).read_bytes()).hexdigest() != manifest["band_issues_sha256"]:
        raise ValueError(f"Band issue checksum mismatch: {target}")
    return manifest


def adopt_legacy_batch(source, target, locator, old_run, run_id):
    manifest = mpc.verify_batch(source, old_run)
    if locator != manifest.get("source"):
        raise ValueError(f"Legacy batch input locator differs: {source}")
    with TemporaryDirectory(prefix="legacy-", dir=target.parent) as temp:
        stage = Path(temp) / target.name
        shutil.copytree(source, stage)
        if (stage / ISSUES).exists():
            raise ValueError("The continuation source must be a legacy result")
        manifest.update(run_id=run_id, legacy_source=str(source), legacy_run_id=old_run,
                        band_issue_rows=0, band_issues_sha256=sha256(b"").hexdigest())
        (stage / ISSUES).write_bytes(b"")
        mpc.save_json(stage / "run_manifest.json", manifest)
        verify_optimized_batch(stage, run_id)
        stage.rename(target)
    return manifest


def run(args):
    started, cpu = perf_counter(), process_time()
    planned, errors = mpc.input_plan(args.input)
    scopes = read_scopes(args.repair_from, set(args.repair_band or ())) if args.repair_from else None
    source_marker = None
    if args.repair_from:
        source_marker = json.loads((args.repair_from / "run.json").read_text(encoding="utf-8"))
        if not scopes:
            raise ValueError("No matching repair requests in the source directory")
    if args.continue_from:
        source_marker = json.loads((args.continue_from / "run.json").read_text(encoding="utf-8"))
    args.output.mkdir(parents=True, exist_ok=True)
    folders = args.output / "batches"
    folders.mkdir(exist_ok=True)
    args.pixel_cache.parent.mkdir(parents=True, exist_ok=True)
    args.index.parent.mkdir(parents=True, exist_ok=True)
    totals, metrics = Counter(), Counter()
    discovery_s = parquet_s = 0.0
    done, new, adopted = 0, 0, 0
    specs = [{"path": str(path), **detail} for path, detail in planned]
    numbers = {path: i for i, (path, _) in enumerate(planned, 1)}
    reader = RasterAccess(args)
    contract = {"version": 1, "bands": args.bands, "derive": args.derive,
                "repair_from": str(args.repair_from) if args.repair_from else None,
                "repair_requests_sha256": sha256(mpc.json_text({
                    name: {pair: [scope["scene_keys"][pair], sorted(bands)] for pair, bands in scope["pairs"].items()}
                    for name, scope in scopes.items()
                }).encode()).hexdigest() if scopes is not None else None}
    if args.continue_from:
        contract["continue_from"] = str(args.continue_from)
    try:
        with (closing(sqlite3.connect(args.output / "writer.sqlite", timeout=0)) as writer,
              closing(sqlite3.connect(args.index, timeout=30)) as catalog_db,
              closing(sqlite3.connect(args.pixel_cache, timeout=30, check_same_thread=False)) as pixel_db,
              ThreadPoolExecutor(max_workers=args.workers) as pool):
            writer.execute("BEGIN IMMEDIATE")
            marker = args.output / CONTRACT
            if marker.exists():
                if json.loads(marker.read_text(encoding="utf-8")) != contract:
                    raise ValueError("Output contract changed. Use a new output directory.")
            elif (args.output / "run.json").exists() or any(folders.iterdir()):
                raise ValueError("Existing production output is not an optimized output. Use a new directory.")
            else:
                mpc.save_json(marker, contract)
            index = Catalog(catalog_db, mpc.INDEX_TILE_DEGREES, mpc.MAX_INDEX_PAGES, args.mode == "all",
                            lazy=args.lazy_catalog)
            run_id = mpc.configure_run(args, specs, index)
            if source_marker and source_marker["run_id"] != run_id:
                # The same catalog snapshot may live at a different path. Its identity and all other science
                # settings, including the absolute source paths and input hashes, must still agree.
                active = json.loads((args.output / "run.json").read_text(encoding="utf-8"))["settings"]
                expected = {**source_marker["settings"], "index": active["index"]}
                if expected != active:
                    raise ValueError("Input, catalog identity or science settings differ from the original run")
            accepted, duplicates = mpc.reuse_or_scan_ids(planned, errors, args.output)
            cache = BandCache(pixel_db)
            group, compared = [], set()

            def account(manifest, fresh):
                nonlocal done, new, discovery_s, parquet_s
                totals.update(manifest["rows"])
                done += 1
                if fresh:
                    new += 1
                    discovery_s += manifest["discovery_seconds"]
                    parquet_s += manifest["write_seconds"]
                    metrics.update(manifest["raster_metrics"])

            for path, detail in accepted:
                if scopes is not None and args.input.is_dir():
                    prefix = f"batch_{numbers[path]:06d}_"
                    if not any(name.startswith(prefix) for name in scopes):
                        continue
                for first, table in mpc.iter_input_file(path, detail, args.batch_size, errors):
                    number = (first - 1) // args.batch_size + 1
                    name = f"batch_{numbers[path]:06d}_{number:06d}" if args.input.is_dir() else f"batch_{number:06d}"
                    if scopes is not None and name not in scopes:
                        continue
                    compared.add(name)
                    target = folders / name
                    locator = {**detail, "first_row": first, "input_rows": table.num_rows}
                    if target.exists():
                        manifest = verify_optimized_batch(target, run_id)
                        if manifest["source"] != locator:
                            raise ValueError(f"Batch locator changed: {name}")
                        account(manifest, False)
                    elif args.continue_from and (old_batch := args.continue_from / "batches" / name).exists():
                        manifest = adopt_legacy_batch(old_batch, target, locator, source_marker["run_id"], run_id)
                        account(manifest, False)
                        adopted += 1
                        mpc.progress("续跑", f"{name} 已复核并沿用旧版 Parquet。")
                    else:
                        mpc.progress("规划", f"{name} 从 {path.name} 第 {first} 行开始规划。")
                        group.append(plan(table, args, index, duplicates, target, locator, run_id,
                                          scopes[name] if scopes is not None else None))
                    if len(group) == args.group_batches:
                        for manifest in extract(group, scopes, args, cache, reader, pool):
                            account(manifest, True)
                        group.clear()
            if group:
                for manifest in extract(group, scopes, args, cache, reader, pool):
                    account(manifest, True)
            if scopes is not None and set(scopes) != compared:
                raise ValueError("Some source batches could not be reopened for repair")
            mpc.save_json(args.output / "input_file_anomalies.json", errors)
            summary = {"run_id": run_id, "total_batches": done, "new_batches": new,
                       "adopted_legacy_batches": adopted, "rows": dict(totals),
                       "stac_metrics": dict(index.metrics), "raster_metrics": dict(metrics),
                       "discovery_seconds": discovery_s, "parquet_write_seconds": parquet_s,
                       "wall_seconds": perf_counter() - started, "process_cpu_seconds": process_time() - cpu}
            mpc.save_json(args.output / "run_summary.json", summary)
            mpc.progress("完成", f"已校验或保存 {done} 批，本次新增 {new} 批。")
    finally:
        reader.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--index", type=Path, required=True)
    parser.add_argument("--pixel-cache", type=Path)
    parser.add_argument("--mode", choices=("match", "all"), default="match")
    parser.add_argument("--bands", choices=("all", "primary"), default="all",
                        help="primary defers ST_B6, ST_B10 and ST_QA")
    parser.add_argument("--derive", choices=("inline", "later"), default="inline")
    parser.add_argument("--repair-from", type=Path, help="Existing optimized or legacy result directory")
    parser.add_argument("--continue-from", type=Path, help="Adopt verified legacy batches from an immutable snapshot")
    parser.add_argument("--repair-band", nargs="+", choices=mpc.SAMPLE_BANDS)
    parser.add_argument("--group-batches", type=int, default=4)
    parser.add_argument("--workers", type=int, default=12)
    parser.add_argument("--handles", type=int, default=32, help="Limit idle reusable COG handles")
    parser.add_argument("--attempts", type=int, choices=(1, 2, 3), default=2)
    parser.add_argument("--cache-mb", type=int, default=512)
    parser.add_argument("--no-head", action="store_true", help="Experimental: let GDAL open COGs without HTTP HEAD")
    parser.add_argument("--lazy-catalog", action="store_true", help="Only materialize STAC Items for matched footprints")
    parser.add_argument("--size", type=int, choices=(3, 5), default=original.NEIGHBORHOOD)
    parser.add_argument("--search-days", type=int, default=original.SEARCH_DAYS)
    parser.add_argument("--batch-size", type=int, default=original.BATCH_SIZE)
    parser.add_argument("--missions", nargs="+", choices=mpc.MISSIONS, default=mpc.MISSIONS_TO_USE)
    parser.add_argument("--include-tier2", action=argparse.BooleanOptionalAction, default=mpc.INCLUDE_TIER2)
    parser.add_argument("--water-rule", choices=("qa_water", "mndwi", "and", "or"))
    parser.add_argument("--min-mndwi", type=float)
    parser.add_argument("--max-distance-m", type=float)
    args = parser.parse_args()
    for name in ("input", "output", "index", "repair_from", "continue_from"):
        if value := getattr(args, name):
            setattr(args, name, value.resolve())
    args.pixel_cache = (args.pixel_cache or args.output / "native_pixel_cache.sqlite").resolve()
    if (min(args.group_batches, args.workers, args.batch_size) < 1
            or min(args.cache_mb, args.search_days, args.handles) < 0):
        parser.error("Invalid worker, batch, handle, window or cache limit")
    if (args.derive == "later" and args.water_rule) or (bool(args.repair_band) and not args.repair_from):
        parser.error("Rules require inline derivation. Repair bands require a repair source.")
    if (args.water_rule in ("mndwi", "and", "or")) != (args.min_mndwi is not None) or (
        args.min_mndwi is not None and not math.isfinite(args.min_mndwi)
    ) or (args.max_distance_m is not None and
          (not args.water_rule or not math.isfinite(args.max_distance_m) or args.max_distance_m < 0)):
        parser.error("Invalid MNDWI or distance rule parameters")
    if args.repair_from and (args.bands != "all" or args.output == args.repair_from
                             or args.output.is_relative_to(args.repair_from)):
        parser.error("Repair requires --bands all and a separate output directory.")
    if args.continue_from and (args.repair_from or args.bands != "all" or args.derive != "inline"
                               or args.output.is_relative_to(args.continue_from)
                               or args.index.is_relative_to(args.continue_from)
                               or args.pixel_cache.is_relative_to(args.continue_from)
                               or (args.continue_from / CONTRACT).exists()):
        parser.error("Continuation requires an independent destination and a legacy result snapshot.")
    paths = (args.output, args.index, args.pixel_cache)
    if len(set(paths)) != len(paths) or any(p == args.input or p.is_relative_to(args.input) for p in paths):
        parser.error("Inputs, output, index and pixel cache must have separate paths.")
    mpc.load_backend()
    run(args)


if __name__ == "__main__":
    main()
