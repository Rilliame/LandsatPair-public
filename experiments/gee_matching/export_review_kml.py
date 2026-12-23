"""Draw a reproducible equal-probability KML audit sample from completed phases."""

import argparse
from collections import defaultdict
from html import escape
from pathlib import Path
import random
import xml.etree.ElementTree as xml

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
NS = "http://www.opengis.net/kml/2.2"


def element(parent, tag, text=None, **attrs):
    node = xml.SubElement(parent, tag, attrs)
    node.text = str(text) if text is not None else None
    return node


def placemark(folder, name, style, lon, lat, lines):
    marker = element(folder, "Placemark")
    element(marker, "name", name)
    element(marker, "styleUrl", f"#{style}")
    element(marker, "description", "<br/>".join(escape(line) for line in lines))
    point = element(marker, "Point")
    element(point, "coordinates", f"{lon:.12f},{lat:.12f},0")


def export(results, output, seed, count):
    phase_pairs = {}
    for phase in ("diagnostic", "comparison"):
        directory = results / f"{phase}_tables"
        phase_pairs[phase] = pq.read_table(directory / "candidate_scenes.parquet", columns=[
            "pair_id", "record_id", "scene_id", "product_id", "spacecraft", "acquisition_utc",
            "time_diff_hours", "earliest_possible_delta_hours", "latest_possible_delta_hours",
        ]).to_pylist()
    population = sorted((pair["pair_id"], phase, pair)
                        for phase, pairs in phase_pairs.items() for pair in pairs)
    if len({item[0] for item in population}) != len(population) or len(population) < count:
        raise ValueError("The candidate-pair population must be unique and large enough for the requested count.")
    sample = random.Random(seed).sample(population, count)

    observations = {}
    pixels = defaultdict(list)
    checks = {}
    for phase in phase_pairs:
        directory = results / f"{phase}_tables"
        selected = [(pair_id, pair["record_id"]) for pair_id, group, pair in sample if group == phase]
        if not selected:
            continue
        pair_ids, record_ids = map(list, zip(*selected))
        for row in pq.read_table(directory / "observations.parquet", columns=[
            "record_id", "longitude", "latitude", "date_label", "water_type", "source_id", "parameter_code",
        ], filters=[("record_id", "in", record_ids)]).to_pylist():
            observations[row["record_id"]] = row
        for row in pq.read_table(directory / "native_pixels.parquet", columns=[
            "pair_id", "pixel_id", "pixel_number", "longitude", "latitude", "row", "col", "distance_m",
            "qa_pixel", "qa_radsat", "mndwi", "mndwi_status",
        ], filters=[("pair_id", "in", pair_ids)]).to_pylist():
            pixels[row["pair_id"]].append(row)
        for row in pq.read_table(directory / "selection.parquet", columns=["pair_id", "pixel_checks"], filters=[
            ("pair_id", "in", pair_ids), ("water_rule", "=", "qa_water"), ("mode", "=", "nearest_3x3"),
        ]).to_pylist():
            checks[row["pair_id"]] = {check["pixel_id"]: check for check in row["pixel_checks"]}

    root = xml.Element("kml", xmlns=NS)
    document = element(root, "Document")
    element(document, "name", f"Landsat 随机 {count} 个影像配对复核")
    element(document, "description", f"从 {len(population)} 个观测—影像配对等概率、不放回抽取。随机种子 {seed}。")
    for style, color, scale in (("sample", "ff297aff", "1.05"), ("center", "ff00e7ff", "0.85"),
                                ("neighbor", "ffffbb00", "0.65")):
        icon = element(element(document, "Style", id=style), "IconStyle")
        element(icon, "color", color)
        element(icon, "scale", scale)
    for index, (pair_id, phase, pair) in enumerate(sample, start=1):
        obs = observations[pair["record_id"]]
        slots = sorted(pixels[pair_id], key=lambda pixel: pixel["pixel_number"])
        if [pixel["pixel_number"] for pixel in slots] != list(range(1, 10)):
            raise ValueError(f"Invalid nine-pixel neighborhood: {pair_id}")
        label = "诊断" if phase == "diagnostic" else "对照"
        context = [f"配对 ID {pair_id}", f"实测记录 {obs['record_id']} · {label}",
                   f"{obs['source_id']} · {obs['water_type']} · {obs['parameter_code']}",
                   f"采样日期 {obs['date_label']}", f"过境 UTC {pair['acquisition_utc'].isoformat()}",
                   f"{pair['spacecraft']} · {pair['product_id'] or pair['scene_id']}"]
        time_diff = pair["time_diff_hours"]
        if time_diff is None:
            lower = pair["earliest_possible_delta_hours"]
            upper = pair["latest_possible_delta_hours"]
            context.append(f"可能时差 {lower:.2f} 至 {upper:.2f} 小时")
        else:
            context.append(f"带符号时差 {time_diff:.2f} 小时")
        folder = element(document, "Folder")
        element(folder, "name", f"{index:03d} · {label} · {pair['acquisition_utc'].date()}")
        element(folder, "open", "0")
        details = []
        for pixel in slots:
            check = checks[pair_id][pixel["pixel_id"]]
            value = pixel["mndwi"]
            mndwi = format(value, ".10g") if value is not None else f"缺失（{pixel['mndwi_status']}）"
            quality = "通过" if check["quality_pass"] else "未通过"
            water = None if pixel["qa_pixel"] is None else int(check["water_pass"])
            reasons = ", ".join(reason for reason in check["reasons"] if reason != "water_rule_failed") or "无"
            details.append(f"{pixel['pixel_number']} 号格 · MNDWI {mndwi} · QA 质量{quality} · "
                           f"QA Water {water if water is not None else '缺失'} · {pixel['distance_m']:.2f} 米 · {reasons}")
        placemark(folder, "实测坐标", "sample", obs["longitude"], obs["latitude"], [*context, *details])
        for pixel, detail in zip(slots, details):
            number = pixel["pixel_number"]
            placemark(folder, f"{number} 号格" + (" · 中心格" if number == 5 else ""),
                      "center" if number == 5 else "neighbor", pixel["longitude"], pixel["latitude"],
                      [*context, detail, f"QA_PIXEL {pixel['qa_pixel']} · QA_RADSAT {pixel['qa_radsat']}",
                       f"原生行 {pixel['row']} · 列 {pixel['col']}"])
    output.parent.mkdir(parents=True, exist_ok=True)
    pending = output.with_suffix(".kml.tmp")
    xml.ElementTree(root).write(pending, encoding="utf-8", xml_declaration=True)
    namespace = {"k": NS}
    folders = xml.parse(pending).findall("./k:Document/k:Folder", namespace)
    if len(folders) != count or any(len(folder.findall("k:Placemark/k:Point/k:coordinates", namespace)) != 10
                                   for folder in folders):
        raise ValueError("KML read-back did not contain one field point and nine pixel centers per pair.")
    pending.replace(output)
    print(f"{output}: {count} pairs / {count * 10} markers from {len(population)} candidate pairs")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, default=HERE / "results")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--count", type=int, default=100)
    parser.add_argument("--seed", type=int, default=20261118)
    args = parser.parse_args()
    if args.count < 1:
        parser.error("Count must be positive.")
    export(args.results, args.output, args.seed, args.count)
