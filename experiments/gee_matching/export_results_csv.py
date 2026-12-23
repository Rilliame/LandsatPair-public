"""Export a readable view of one or both completed Landsat pilot phases."""

import argparse
from collections import Counter, defaultdict
import csv
from datetime import datetime
from pathlib import Path

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
OBS_FIELDS = {
    "实测记录ID": "record_id", "来源": "source_id", "站点": "station_ref",
    "水体类型": "water_type", "参数": "parameter_code", "实测原值": "value_raw",
    "原单位": "unit_raw", "标准值": "value_standard", "标准单位": "unit_standard",
    "实测经度": "longitude", "实测纬度": "latitude", "采样日期": "date_label",
    "采样原始时间": "sample_time_raw", "采样UTC": "sample_timestamp_utc",
    "候选影像数": "candidate_count",
}
SCENE_FIELDS = {
    "配对ID": "pair_id", "场景ID": "scene_id", "影像产品ID": "product_id",
    "卫星": "spacecraft", "传感器": "sensor", "过境UTC": "acquisition_utc",
    "带符号时差(小时)": "time_diff_hours", "时差下界(小时)": "earliest_possible_delta_hours",
    "时差上界(小时)": "latest_possible_delta_hours",
}
RESULT_FIELDS = [
    "中心格QA_PIXEL", "中心格MNDWI", "中心格数据状态",
    "QA Water规则中心格通过", "QA Water规则3×3选中格",
    "QA Water+MNDWI≥0中心格通过", "QA Water+MNDWI≥0的3×3选中格",
    "QA Water+MNDWI≥0选中格距离(米)", "选中格经度", "选中格纬度", "选中格QA_PIXEL", "选中格MNDWI",
]
MNDWI_FIELDS = {number: f"{number}号格MNDWI" for number in range(1, 10)}
MNDWI_COUNT_FIELD = "九格中可计算MNDWI的格数"


def value_cell(value):
    if isinstance(value, datetime):
        return value.isoformat().replace("+00:00", "Z")
    if isinstance(value, str) and value.lstrip().startswith(("=", "+", "-", "@")):
        # Text from source providers should stay text in spreadsheet viewers.
        try:
            float(value)
        except ValueError:
            return "'" + value
    return value


def phase_rows(directory, phase):
    def read(name, columns):
        return pq.read_table(directory / f"{name}.parquet", columns=list(dict.fromkeys(columns))).to_pylist()

    by_observation = defaultdict(list)
    for pair in read("candidate_scenes", [*SCENE_FIELDS.values(), "record_id", "asset_id"]):
        by_observation[pair["record_id"]].append(pair)
    pixels = read("native_pixels", ["pair_id", "pixel_id", "pixel_number", "qa_pixel", "mndwi",
                                    "pixel_status", "distance_m", "longitude", "latitude"])
    by_pixel = {pixel["pixel_id"]: pixel for pixel in pixels}
    neighborhoods = defaultdict(dict)
    for pixel in pixels:
        neighborhoods[pixel["pair_id"]][pixel["pixel_number"]] = pixel
    selections = {(row["pair_id"], row["water_rule"], row["mode"]): row
                  for row in read("selection", ["pair_id", "water_rule", "mode", "selected_pixel_id"])}
    for obs in sorted(read("observations", [*OBS_FIELDS.values(), "sample_order"]),
                      key=lambda row: row["sample_order"]):
        base = {"实验阶段": "诊断" if phase == "diagnostic" else "对照",
                "影像状态": "有候选影像" if obs["candidate_count"] else "无候选影像"}
        base.update({header: obs.get(key) for header, key in OBS_FIELDS.items()})
        candidates = by_observation[obs["record_id"]]
        if not candidates:
            yield base
        for pair in sorted(candidates, key=lambda row: (row["acquisition_utc"], row["asset_id"])):
            key = pair["pair_id"]
            neighborhood = neighborhoods[key]
            center = neighborhood[5]
            all_mndwi = {header: neighborhood[number]["mndwi"] for number, header in MNDWI_FIELDS.items()}
            center_qa = selections[key, "qa_water", "center"]
            near_qa = by_pixel.get(selections[key, "qa_water", "nearest_3x3"]["selected_pixel_id"], {})
            center_and = selections[key, "and", "center"]
            near_and = by_pixel.get(selections[key, "and", "nearest_3x3"]["selected_pixel_id"], {})
            yield {
                **base, **{header: pair.get(field) for header, field in SCENE_FIELDS.items()},
                "中心格QA_PIXEL": center["qa_pixel"], "中心格MNDWI": center["mndwi"],
                "中心格数据状态": center["pixel_status"],
                "QA Water规则中心格通过": "是" if center_qa["selected_pixel_id"] else "否",
                "QA Water规则3×3选中格": near_qa.get("pixel_number"),
                "QA Water+MNDWI≥0中心格通过": "是" if center_and["selected_pixel_id"] else "否",
                "QA Water+MNDWI≥0的3×3选中格": near_and.get("pixel_number"),
                "QA Water+MNDWI≥0选中格距离(米)": near_and.get("distance_m"),
                "选中格经度": near_and.get("longitude"), "选中格纬度": near_and.get("latitude"),
                "选中格QA_PIXEL": near_and.get("qa_pixel"), "选中格MNDWI": near_and.get("mndwi"),
                MNDWI_COUNT_FIELD: sum(value is not None for value in all_mndwi.values()),
                **all_mndwi,
            }


def export(results, destination):
    primary = [
        "实验阶段", "来源", "参数", "标准值", "标准单位", "采样日期", "影像状态", "卫星",
        "QA Water+MNDWI≥0中心格通过", "QA Water+MNDWI≥0的3×3选中格",
        "QA Water+MNDWI≥0选中格距离(米)",
    ]
    headers = primary + [
        header for header in [*OBS_FIELDS, *SCENE_FIELDS, *RESULT_FIELDS] if header not in primary
    ] + [MNDWI_COUNT_FIELD, *MNDWI_FIELDS.values()]
    pending = destination.with_suffix(".csv.tmp")
    counts = Counter()
    with pending.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=headers)
        writer.writeheader()
        for phase in ("diagnostic", "comparison"):
            directory = results / f"{phase}_tables"
            if not directory.is_dir():
                continue
            for row in phase_rows(directory, phase):
                writer.writerow({key: value_cell(value) for key, value in row.items()})
                counts[phase] += 1
    if not counts:
        raise ValueError("No completed phase tables to export")
    with pending.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        if reader.fieldnames != headers or sum(1 for _ in reader) != sum(counts.values()):
            raise ValueError("CSV header or row count did not pass read-back")
    pending.replace(destination)
    print(f"{destination}: {dict(counts)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, default=HERE / "results")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    export(args.results, args.output or args.results / "匹配结果.csv")
