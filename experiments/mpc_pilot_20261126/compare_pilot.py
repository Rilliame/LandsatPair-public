"""对同一组试验观测的两批 Landsat 结果做逐景、逐像元对照。"""

import argparse
from collections import Counter
import hashlib
import json
from math import isclose
from pathlib import Path

import pyarrow.parquet as pq

from landsat_common import QA, SR


FIELDS = tuple(f"dn_{band.lower()}" for band in SR) + tuple(band.lower() for band in QA)
TABLES = ("observations", "candidate_scenes", "native_pixels", "selection")


def read_batch(directory):
    manifest = json.loads((directory / "run_manifest.json").read_text(encoding="utf-8"))
    tables = {}
    for name in TABLES:
        path = directory / f"{name}.parquet"
        if hashlib.sha256(path.read_bytes()).hexdigest() != manifest["sha256"][name]:
            raise ValueError(f"{path} 不符合清单哈希")
        tables[name] = pq.read_table(path)
        if tables[name].num_rows != manifest["rows"][name]:
            raise ValueError(f"{path} 不符合清单行数")
    pairs = {(pair["record_id"], pair["product_id"]): pair for pair in tables["candidate_scenes"].to_pylist()}
    key_by_id = {pair["pair_id"]: key for key, pair in pairs.items()}
    pixels = {}
    for row in tables["native_pixels"].to_pylist():
        key = (*key_by_id[row["pair_id"]], row["row_offset"], row["col_offset"])
        pixels[key] = row
    size = manifest.get("neighborhood_size", 3)
    slots = Counter(key[:2] for key in pixels)
    if (len(pairs) != tables["candidate_scenes"].num_rows or len(pixels) != tables["native_pixels"].num_rows
            or slots != Counter({key: size ** 2 for key in pairs})):
        raise ValueError(f"{directory} 的产品或原生格标识重复、缺失")
    return manifest, tables, pairs, pixels


def compare(base, other):
    first, base_tables, base_pairs, base_pixels = read_batch(base)
    second, other_tables, other_pairs, other_pixels = read_batch(other)
    if first["sample_sha256"] != second["sample_sha256"]:
        raise ValueError("两个输入样本的哈希不同")
    for name in TABLES:
        if not base_tables[name].schema.equals(other_tables[name].schema):
            raise ValueError(f"{name} 字段结构不一致")

    shared_pairs = base_pairs.keys() & other_pairs.keys()
    shared_pixels = base_pixels.keys() & other_pixels.keys()
    values = {field: Counter() for field in FIELDS}
    raw_different_sample = []
    position_differences = 0
    index_differences = 0
    status_differences = 0
    for key in sorted(shared_pixels):
        left, right = base_pixels[key], other_pixels[key]
        position_differences += not all(
            isclose(left[axis], right[axis], abs_tol=2e-6, rel_tol=0) for axis in ("longitude", "latitude")
        )
        index_differences += (left["row"], left["col"]) != (right["row"], right["col"])
        status_differences += left["pixel_status"] != right["pixel_status"]
        for name in FIELDS:
            a, b = left[name], right[name]
            label = ("both_null" if a is None and b is None else "base_null" if a is None else
                     "other_null" if b is None else "equal" if a == b else "different")
            values[name][label] += 1
            if label != "equal" and label != "both_null" and len(raw_different_sample) < 30:
                raw_different_sample.append({"pixel": key, "field": name, "base": a, "other": b})

    times = [abs((base_pairs[key]["acquisition_utc"] - other_pairs[key]["acquisition_utc"]).total_seconds())
             for key in shared_pairs]
    return {
        "same_parquet_schemas": True,
        "base_rows": first["rows"], "other_rows": second["rows"],
        "base_only_pairs": sorted(base_pairs.keys() - other_pairs.keys()),
        "other_only_pairs": sorted(other_pairs.keys() - base_pairs.keys()),
        "shared_pairs": len(shared_pairs), "shared_pixels": len(shared_pixels),
        "maximum_acquisition_difference_seconds": max(times, default=None),
        "geographic_position_differences": position_differences, "native_index_differences": index_differences,
        "pixel_status_differences": status_differences,
        "fields": {field: dict(counts) for field, counts in values.items()},
        "first_field_differences": raw_different_sample,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path, help="包含 run_manifest.json 的基线批目录")
    parser.add_argument("other", type=Path, help="另一方案的批目录")
    parser.add_argument("--output", type=Path, required=True, help="对照结果 JSON")
    args = parser.parse_args()
    result = compare(args.base, args.other)
    with args.output.open("x", encoding="utf-8") as file:
        json.dump(result, file, ensure_ascii=False, indent=2)
        file.write("\n")
    print(json.dumps({name: result[name] for name in (
        "shared_pairs", "shared_pixels", "geographic_position_differences",
        "native_index_differences", "pixel_status_differences",
    )}, ensure_ascii=False))


if __name__ == "__main__":
    main()
