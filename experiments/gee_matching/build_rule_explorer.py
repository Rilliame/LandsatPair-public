"""Build the offline screening explorer from the verified pilot Parquet tables."""

import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
QUALITY_GROUPS = (
    ("反射率缺失、填充或掉线", ("sr_missing", "fill", "dropped_pixel")),
    ("QA_PIXEL 缺失", ("qa_pixel_missing",)),
    ("QA_RADSAT 缺失", ("qa_radsat_missing",)),
    ("云", ("cloud",)),
    ("膨胀云", ("dilated_cloud",)),
    ("云影", ("shadow",)),
    ("雪或冰", ("snow",)),
    ("卷云", ("cirrus",)),
    ("饱和或地形遮挡", ("saturated_or_terrain_occluded",)),
)
QUALITY_BITS = {
    reason: 1 << index
    for index, (_, reasons) in enumerate(QUALITY_GROUPS)
    for reason in reasons
}


def build_model(results):
    model = {
        "phases": ["诊断样本", "对照样本"],
        "observationPhases": [],
        "pairs": [],
        "qualityFlags": [[1 << index, label] for index, (label, _) in enumerate(QUALITY_GROUPS)],
    }
    expected_observations = Counter()
    expected_pairs = Counter()
    search_days = set()
    for phase_index, phase in enumerate(("diagnostic", "comparison")):
        folder = results / f"{phase}_tables"
        summary = json.loads((folder / "summary.json").read_text(encoding="utf-8"))
        search_days.add(summary["settings"]["search_days"])

        def read(name, columns):
            return pq.read_table(folder / f"{name}.parquet", columns=columns).to_pylist()

        observations = read("observations", ["record_id"])
        offset = len(model["observationPhases"])
        indexes = {row["record_id"]: offset + i for i, row in enumerate(observations)}
        if len(indexes) != len(observations):
            raise ValueError(f"Duplicate observations in {phase}")
        model["observationPhases"].extend([phase_index] * len(observations))
        pixels_by_pair = defaultdict(list)
        for row in read("native_pixels", ["pair_id", "pixel_number", "pixel_id", "mndwi"]):
            pixels_by_pair[row["pair_id"]].append(row)
        qa_by_pair = {
            row["pair_id"]: {check["pixel_id"]: check for check in row["pixel_checks"]}
            for row in pq.read_table(folder / "selection.parquet", columns=["pair_id", "pixel_checks"],
                                     filters=[("water_rule", "=", "qa_water"), ("mode", "=", "nearest_3x3")]).to_pylist()
        }
        pairs = read("candidate_scenes", ["record_id", "pair_id", "time_diff_hours",
                                         "earliest_possible_delta_hours", "latest_possible_delta_hours"])
        if len(pairs) != len(qa_by_pair) or set(qa_by_pair) != set(pixels_by_pair):
            raise ValueError(f"Candidate and pixel data do not reconcile in {phase}")
        for pair in pairs:
            slots = sorted(pixels_by_pair[pair["pair_id"]], key=lambda row: row["pixel_number"])
            if [row["pixel_number"] for row in slots] != list(range(1, 10)):
                raise ValueError(f"Expected nine slots in {pair['pair_id']}")
            compact = []
            for pixel in slots:
                flags = qa_by_pair[pair["pair_id"]][pixel["pixel_id"]]
                mask = 0
                for reason in flags["reasons"]:
                    if reason != "water_rule_failed":
                        mask |= QUALITY_BITS[reason]
                if (mask == 0) != flags["quality_pass"]:
                    raise ValueError(f"Inconsistent quality checks for {pixel['pixel_id']}")
                compact.append([pixel["mndwi"], mask, int(flags["water_pass"])])
            model["pairs"].append([
                indexes[pair["record_id"]], pair["time_diff_hours"], pair["earliest_possible_delta_hours"],
                pair["latest_possible_delta_hours"], compact,
            ])
        for key, value in summary["selected_observations"].items():
            expected_observations[key] += value
        for key, value in summary["selected_pairs"].items():
            expected_pairs[key] += value
    if len(search_days) != 1:
        raise ValueError("The two phases used different candidate search limits")
    model["searchHours"] = search_days.pop() * 24
    model["baseline"] = {"observations": dict(expected_observations), "pairs": dict(expected_pairs)}
    return model


def build(results, output):
    template = (HERE / "rule_explorer.template.html").read_text(encoding="utf-8")
    marker = "__LANDSAT_EXPERIMENT_DATA__"
    if template.count(marker) != 1:
        raise ValueError("Expected exactly one experiment data placeholder")
    data = build_model(results)
    embedded = json.dumps(data, ensure_ascii=False, separators=(",", ":"), allow_nan=False).replace("<", "\\u003c")
    output.parent.mkdir(parents=True, exist_ok=True)
    pending = output.with_suffix(".html.tmp")
    pending.write_text(template.replace(marker, embedded), encoding="utf-8")
    pending.replace(output)
    print(f"{output}: {len(data['observationPhases'])} observations; {len(data['pairs'])} pairs")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, default=HERE / "results")
    parser.add_argument("--output", type=Path, default=HERE / "results/匹配规则交互分析.html")
    args = parser.parse_args()
    build(args.results, args.output)
