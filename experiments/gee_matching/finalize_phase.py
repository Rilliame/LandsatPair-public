"""Verify and combine a complete pilot phase, then apply two offline trial rules."""

import argparse
from collections import Counter, defaultdict
import hashlib
import json
from pathlib import Path
import sys
import tempfile

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / "试跑区"))

TABLES = ("observations", "candidate_scenes", "native_pixels", "selection")
TRIAL_RULES = ((None, "qa_water"), (0.0, "and"))


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def load_phase(results, phase, sample_path):
    batch_dirs = sorted((results / phase).glob("batch_*"))
    if not batch_dirs:
        raise ValueError(f"No completed batches in {results / phase}")
    tables = defaultdict(list)
    sample_hash = digest(sample_path)
    run_times = []
    first_settings = None
    for batch in batch_dirs:
        manifest = json.loads((batch / "run_manifest.json").read_text(encoding="utf-8"))
        if manifest["phase"] != phase or manifest["sample_sha256"] != sample_hash:
            raise ValueError(f"Sample or phase differs in {batch}")
        settings = {key: manifest[key] for key in ("search_days", "batch_size", "collections", "qa_scheme")}
        settings["retention_schema"] = manifest.get("retention_schema", 1)
        if first_settings is None:
            first_settings = settings
        if first_settings != settings:
            raise ValueError(f"Retrieval settings differ in {batch}")
        run_times.append(manifest["elapsed_seconds_before_parquet"])
        for name in TABLES:
            path = batch / f"{name}.parquet"
            table = pq.read_table(path)
            if table.num_rows != manifest["rows"][name] or digest(path) != manifest["sha256"][name]:
                raise ValueError(f"Parquet does not match its manifest: {path}")
            tables[name].append(table)
    return ({name: pa.concat_tables(items) for name, items in tables.items()}, run_times, first_settings)


def load_mpc_phase(root, phase):
    combined = root / "combined"
    run = json.loads((root / "run.json").read_text(encoding="utf-8"))
    summary = json.loads((combined / "summary.json").read_text(encoding="utf-8"))
    if summary["run_id"] != run["run_id"] or run["settings"]["size"] != 3:
        raise ValueError("The MPC results must belong to a completed 3×3 run.")
    tables = {}
    for name in TABLES:
        path = combined / f"{name}.parquet"
        if digest(path) != summary["sha256"][name]:
            raise ValueError(f"MPC combined checksum mismatch: {path}")
        table = pq.read_table(path)
        if table.num_rows != summary["rows"][name]:
            raise ValueError(f"MPC combined row count mismatch: {path}")
        tables[name] = table
    observations = tables["observations"]
    if "sample_phase" not in observations.column_names:
        observations = observations.append_column("sample_phase", pa.repeat(pa.scalar("comparison"), observations.num_rows))
    if "sample_order" not in observations.column_names:
        observations = observations.append_column("sample_order", pa.array(range(1, observations.num_rows + 1), type=pa.int64()))
    if set(observations["sample_phase"].unique().to_pylist()) - {"diagnostic", "comparison"}:
        raise ValueError("MPC observations contain an unknown sample_phase.")
    observations = observations.filter(pc.equal(observations["sample_phase"], phase))
    if observations.num_rows == 0:
        raise ValueError(f"MPC output contains no observations in {phase}.")
    pairs = tables["candidate_scenes"]
    pairs = pairs.filter(pc.is_in(pairs["record_id"], value_set=observations["record_id"]))
    pixels = tables["native_pixels"]
    tables.update(observations=observations, candidate_scenes=pairs,
                  native_pixels=pixels.filter(pc.is_in(pixels["pair_id"], value_set=pairs["pair_id"])))
    batches = sorted((root / "batches").glob("batch_*/run_manifest.json"))
    if len(batches) != summary["batches"]:
        raise ValueError("MPC batch manifests do not reconcile to the combined result.")
    run_times = [json.loads(path.read_text(encoding="utf-8"))["elapsed_seconds_before_parquet"]
                 for path in batches]
    return tables, run_times, {**run["settings"], "backend": "mpc", "source_run_id": run["run_id"]}


def finalize(results, phase, sample_path=None, mpc_results=None):
    output = results / f"{phase}_tables"
    if output.exists():
        raise FileExistsError(output)
    if mpc_results is None:
        from 最终代码match_landsat import RULE_SCHEMA, screen

        sample_path = sample_path or HERE / "samples/observations.parquet"
        tables, run_times, settings = load_phase(results, phase, sample_path)
    else:
        from landsat_mpc_pipeline import RULE_SCHEMA, screen

        tables, run_times, settings = load_mpc_phase(mpc_results, phase)
    observations = tables["observations"].to_pylist()
    pairs = tables["candidate_scenes"].select(["pair_id", "record_id", "spacecraft", "slc_off_era"]).to_pylist()
    pixels = tables["native_pixels"].select([
        "pair_id", "pixel_id", "pixel_number", "distance_m", "qa_flags_json", "pixel_status",
        "qa_pixel", "qa_radsat", "mndwi",
    ]).to_pylist()
    found = Counter(row["record_id"] for row in observations)
    expected = set(found)
    if sample_path is not None:
        has_phase = "sample_phase" in pq.read_schema(sample_path).names
        fields = ["record_id", "sample_phase"] if has_phase else ["record_id"]
        expected = {row["record_id"] for row in pq.read_table(sample_path, columns=fields).to_pylist()
                    if row.get("sample_phase", "comparison") == phase}
    if found != Counter(expected):
        raise ValueError(f"Observation coverage differs: {len(expected - found.keys())} missing or duplicate IDs")
    if len({row["pair_id"] for row in pairs}) != len(pairs):
        raise ValueError("Duplicate observation–scene pair IDs")
    if len({row["pixel_id"] for row in pixels}) != len(pixels):
        raise ValueError("Duplicate native pixel IDs")
    if any(pair["record_id"] not in expected for pair in pairs):
        raise ValueError("Unknown observation IDs in candidate scenes")
    pair_counts = Counter(pair["record_id"] for pair in pairs)
    if any(row["candidate_count"] != pair_counts[row["record_id"]] for row in observations):
        raise ValueError("Candidate counts disagree with the observations")
    by_pair = defaultdict(list)
    for pixel in pixels:
        by_pair[pixel["pair_id"]].append(pixel)
    if set(by_pair) != {pair["pair_id"] for pair in pairs}:
        raise ValueError("Missing or unknown candidate IDs in the native pixels")
    selection = []
    selected_observations = defaultdict(set)
    for pair in pairs:
        neighborhood = sorted(by_pair[pair["pair_id"]], key=lambda row: row["pixel_number"])
        if [row["pixel_number"] for row in neighborhood] != list(range(1, 10)):
            raise ValueError(f"Expected nine native slots for {pair['pair_id']}")
        for threshold, rule in TRIAL_RULES:
            for selected in screen(pair, neighborhood, threshold, rule):
                if selected["status"] == "selected":
                    selected_observations[f"{rule}/{selected['mode']}"].add(pair["record_id"])
                selection.append(selected)
    tables["selection"] = pa.Table.from_pylist(selection, schema=RULE_SCHEMA)
    selected_pairs = Counter(
        f"{row['water_rule']}/{row['mode']}" for row in selection if row["status"] == "selected"
    )
    summary = {
        "phase": phase, "settings": settings, "batches": len(run_times),
        "processing_seconds_summed": round(sum(run_times), 3),
        "rows": {name: table.num_rows for name, table in tables.items()},
        "observations_with_candidates": len(pair_counts),
        "observations_without_candidates": len(observations) - len(pair_counts),
        "pairs_by_spacecraft": dict(Counter(row["spacecraft"] for row in pairs)),
        "landsat7_slc_off_era_pairs": sum(row["slc_off_era"] for row in pairs),
        "pixel_status_counts": dict(Counter(row["pixel_status"] for row in pixels)),
        "trial_rules": [{"water_rule": rule, "min_mndwi": threshold} for threshold, rule in TRIAL_RULES],
        "selected_pairs": dict(selected_pairs),
        "selected_observations": {key: len(values) for key, values in selected_observations.items()},
        "sha256": {},
    }
    results.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="verify-", dir=results) as pending:
        directory = Path(pending)
        for name, table in tables.items():
            path = directory / f"{name}.parquet"
            pq.write_table(table, path, compression="zstd")
            if not table.equals(pq.read_table(path)):
                raise RuntimeError(f"Combined Parquet round trip changed {name}")
            summary["sha256"][name] = digest(path)
        (directory / "summary.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8",
        )
        directory.rename(output)
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("diagnostic", "comparison"))
    parser.add_argument("--results", type=Path, default=HERE / "results")
    parser.add_argument("--samples", type=Path, help="Original observations Parquet for independent coverage checking")
    parser.add_argument("--mpc-results", type=Path, help="MPC run folder containing run.json and combined/")
    args = parser.parse_args()
    finalize(args.results, args.phase, args.samples, args.mpc_results)
