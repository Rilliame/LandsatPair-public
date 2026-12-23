"""Apply pilot selection rules locally to a completed batch of native pixels."""

import argparse
from collections import defaultdict
import math
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent / "试跑区"))


def rescreen(batch_dir, output, water_rule, min_mndwi):
    if output.exists():
        raise FileExistsError(output)
    pairs = pq.read_table(batch_dir / "candidate_scenes.parquet").to_pylist()
    if pairs and pairs[0].get("match_backend") == "mpc":
        from landsat_mpc_pipeline import RULE_SCHEMA, screen
    else:
        from 最终代码match_landsat import RULE_SCHEMA, screen

    pixels_by_pair = defaultdict(list)
    for pixel in pq.read_table(batch_dir / "native_pixels.parquet").to_pylist():
        pixels_by_pair[pixel["pair_id"]].append(pixel)
    if set(pixels_by_pair) != {pair["pair_id"] for pair in pairs}:
        raise ValueError("Candidate and native pixel IDs do not reconcile")
    rules = []
    for pair in pairs:
        pixels = sorted(pixels_by_pair[pair["pair_id"]], key=lambda pixel: pixel["pixel_number"])
        if [pixel["pixel_number"] for pixel in pixels] != list(range(1, 10)):
            raise ValueError(f"Expected nine native pixel slots for {pair['pair_id']}")
        rules.extend(screen(pair, pixels, min_mndwi, water_rule))
    table = pa.Table.from_pylist(rules, schema=RULE_SCHEMA)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("xb") as destination:
        pq.write_table(table, destination, compression="zstd")
    if not pq.read_table(output).equals(table):
        raise RuntimeError("Parquet read-back changed the selection results")
    print(f"{len(rules)} selection rows: {output}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("batch_dir", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--water-rule", choices=("mndwi", "qa_water", "and", "or"), required=True)
    parser.add_argument("--min-mndwi", type=float)
    args = parser.parse_args()
    if args.water_rule == "qa_water":
        if args.min_mndwi is not None:
            parser.error("--min-mndwi applies only to a rule involving MNDWI.")
    elif args.min_mndwi is None or not math.isfinite(args.min_mndwi):
        parser.error("A water rule involving MNDWI requires a finite --min-mndwi.")
    rescreen(args.batch_dir, args.output, args.water_rule, args.min_mndwi)
