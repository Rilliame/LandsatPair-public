"""Materialize derived fields and optionally merge targeted MPC repair batches."""

import argparse
from collections import Counter
import json
from pathlib import Path
from time import perf_counter

import pyarrow as pa
import pyarrow.parquet as pq

import landsat_mpc_pipeline as mpc
from landsat_mpc_optimized import CONTRACT, RAW_COLUMNS, verify_optimized_batch


def by_id(table, name):
    entries = {row[name]: row for row in table.to_pylist()}
    if len(entries) != table.num_rows or None in entries:
        raise ValueError(f"Expected unique non-null {name}")
    return entries


def merge_value(a, b, field):
    if a is not None and b is not None and a != b:
        raise ValueError(f"Conflicting original and recovered {field}: {a!r} / {b!r}")
    return b if a is None else a


def merge_pair(left, incoming):
    for k in ("record_id", "product_id", "asset_id", "acquisition_utc", "product_pair_id",
              "grid_crs", "grid_transform"):
        left[k] = merge_value(left[k], incoming[k], k)
    left["bands"] = [band for band in mpc.SAMPLE_BANDS if band in set(left["bands"]) | set(incoming["bands"])]
    left["unaligned_bands"] = sorted(set(left["unaligned_bands"]) | set(incoming["unaligned_bands"]))


def merge_pixel(left, incoming):
    for k in ("pair_id", "product_pixel_id", "pixel_number", "row_offset", "col_offset",
              "row", "col", "center_x", "center_y", "longitude", "latitude", "distance_m", *RAW_COLUMNS.values()):
        left[k] = merge_value(left[k], incoming[k], k)


def derive(pair, pixel):
    if pixel["row"] is None or pixel["col"] is None:
        if pixel["row"] is not None or pixel["col"] is not None or pair["grid_transform"] is not None:
            raise ValueError(f"Partial native grid for {pixel['pixel_id']}")
        return pixel
    inverse = ~mpc.rasterio.Affine(*pair["grid_transform"])
    grid_col, grid_row = inverse * (pixel["center_x"], pixel["center_y"])
    props = {**pixel, "grid_col": grid_col, "grid_row": grid_row,
             **{band: pixel[column] for band, column in RAW_COLUMNS.items()}}
    row = mpc.pixel_row(props, pair)
    if row["pixel_id"] != pixel["pixel_id"] or row["product_pixel_id"] != pixel["product_pixel_id"]:
        raise ValueError(f"Stable pixel ID mismatch for {pixel['pixel_id']}")
    return row


def marker(root):
    return json.loads((root / "run.json").read_text(encoding="utf-8"))


def source_manifest(root, batch, run):
    verifier = verify_optimized_batch if (root / CONTRACT).exists() else mpc.verify_batch
    return verifier(batch, run["run_id"])


def read_table(batch, name):
    return pq.read_table(batch / f"{name}.parquet")


def postprocess(source, repairs, output):
    started = perf_counter()
    run = marker(source)
    source_contract = run["settings"]
    repair_runs = {root: marker(root) for root in repairs}
    for root, repair_run in repair_runs.items():
        if {**repair_run["settings"], "index": source_contract["index"]} != source_contract:
            raise ValueError(f"Repair science, catalog identity or input differs: {root}")
    input_folders = {p.name: p for p in (source / "batches").glob("batch_*") if p.is_dir()}
    repair_only = sorted({p.name for root in repairs for p in (root / "batches").glob("batch_*") if p.is_dir()}
                         - input_folders.keys())
    if repair_only:
        raise ValueError(f"Finish the original batches before merging repairs: {', '.join(repair_only[:8])}")
    output.mkdir(parents=True, exist_ok=True)
    (output / "batches").mkdir(exist_ok=True)
    post_manifest = output / "postprocess_contract.json"
    expected_setup = {"source": str(source), "repairs": list(map(str, repairs)), "run": run}
    if post_manifest.exists():
        if json.loads(post_manifest.read_text(encoding="utf-8")) != expected_setup:
            raise ValueError("Postprocessing inputs changed. Use a different destination.")
    elif any((output / "batches").iterdir()) or (output / "run.json").exists():
        raise ValueError("First postprocessing requires an empty destination")
    else:
        mpc.save_json(post_manifest, expected_setup)
    totals = Counter()
    for name, batch in sorted(input_folders.items()):
        base_manifest = source_manifest(source, batch, run)
        available_repairs = [(root, root / "batches" / name) for root in repairs if (root / "batches" / name).exists()]
        used = []
        for root, repaired in available_repairs:
            manifest = source_manifest(root, repaired, repair_runs[root])
            used.append({"root": str(root), "sha256": manifest["sha256"],
                         "band_issues_sha256": manifest.get("band_issues_sha256")})
        report = {"run_id": run["run_id"], "batch": name, "extractor": "mpc_postprocess",
                  "source": base_manifest["source"], "neighborhood_size": base_manifest["neighborhood_size"],
                  "input_batch_sha256": base_manifest["sha256"], "input_band_issues_sha256":
                  base_manifest.get("band_issues_sha256"), "repair_batches": used}
        target = output / "batches" / name
        if target.exists():
            verified = mpc.verify_batch(target, run["run_id"])
            if any(verified.get(key) != value for key, value in report.items()):
                raise ValueError(f"Postprocessing sources changed in {name}")
            totals.update(verified["rows"])
            continue
        observations = read_table(batch, "observations")
        records = set(observations["record_id"].to_pylist())
        pairs = by_id(read_table(batch, "candidate_scenes"), "pair_id")
        pixels = by_id(read_table(batch, "native_pixels"), "pixel_id")
        for _, repaired in available_repairs:
            for key, incoming in by_id(read_table(repaired, "candidate_scenes"), "pair_id").items():
                if incoming["record_id"] not in records:
                    raise ValueError(f"Repairs must refer to an existing observation in {name}")
                if key in pairs:
                    merge_pair(pairs[key], incoming)
                else:
                    pairs[key] = incoming
            for key, incoming in by_id(read_table(repaired, "native_pixels"), "pixel_id").items():
                if key in pixels:
                    merge_pixel(pixels[key], incoming)
                else:
                    pixels[key] = incoming

        by_pair = {key: [] for key in pairs}
        for px in pixels.values():
            key = px["pair_id"]
            by_pair[key].append(derive(pairs[key], px))
        expected = list(range(1, base_manifest["neighborhood_size"] ** 2 + 1))
        selection = []
        for key, items in by_pair.items():
            items.sort(key=lambda p: p["pixel_number"])
            if [p["pixel_number"] for p in items] != expected:
                raise ValueError(f"Invalid neighbourhood in {key}")
            rule = source_contract["water_rule"]
            if rule and pairs[key]["grid_crs"] is not None:
                selection.extend(mpc.screen(pairs[key], items, source_contract["min_mndwi"], rule,
                                            base_manifest["neighborhood_size"], source_contract["max_distance_m"]))
        tables = {"observations": observations, "candidate_scenes": pa.Table.from_pylist(
            list(pairs.values()), schema=mpc.PAIR_SCHEMA), "native_pixels": pa.Table.from_pylist(
                [px for values in by_pair.values() for px in values], schema=mpc.PIXEL_SCHEMA),
                  "selection": pa.Table.from_pylist(selection, schema=mpc.RULE_SCHEMA)}
        if "input_anomalies" in base_manifest["rows"]:
            tables["input_anomalies"] = read_table(batch, "input_anomalies")
        mpc.publish_batch(target, tables, report)
        totals.update(report["rows"])
    mpc.save_json(output / "run.json", run)
    mpc.save_json(output / "postprocess_summary.json", {"source": str(source), "repairs": list(map(str, repairs)),
                                                       "rows": dict(totals), "wall_seconds": perf_counter() - started})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--repair", action="append", type=Path, default=[])
    args = parser.parse_args()
    source, output = args.source.resolve(), args.output.resolve()
    repairs = [p.resolve() for p in args.repair]
    if any(output == parent or output.is_relative_to(parent) for parent in [source, *repairs]):
        parser.error("Use a separate destination for derived output.")
    mpc.load_backend()
    postprocess(source, repairs, output)


if __name__ == "__main__":
    main()
