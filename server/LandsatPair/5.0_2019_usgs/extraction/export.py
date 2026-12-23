"""Atomic month exports with the legacy pair and pixel field schemas."""
import json
import tempfile
from collections import defaultdict
from contextlib import ExitStack, closing
from datetime import datetime, timezone
from pathlib import Path

from core import open_read, standard_json, unpacked
from pixels import attach_inputs, load_scene


def version_fields(db, scene_id, state):
    result = db.execute(
        "SELECT v.original_product_id,v.latest_product_id,v.actual_product_id,v.original_tier,v.actual_tier,"
        "v.is_latest,v.version_fallback_reason,v.catalog_snapshot_date,v.processing_version,d.owner,"
        "d.reason,a.source,s.item FROM version_info v JOIN scene s ON s.id=v.scene_id "
        "LEFT JOIN scene_dispatch d ON d.scene_id=v.scene_id "
        "LEFT JOIN scene_asset_version a ON a.scene_id=v.scene_id WHERE v.scene_id=?", (scene_id,)
    ).fetchone()
    original, latest, actual, old_tier, tier, ok, fallback, date, software, backend, reason, source, item = result
    aliases = unpacked(item)["properties"]["landsatpair:version"].get("original_product_ids", [original])
    evidence = json.loads(source) if source else {}
    if state == "complete" and (not backend or (backend == "gee" and
            (evidence.get("product") != actual or not evidence.get("version")))):
        raise ValueError(f"Missing product provenance on scene {scene_id}")
    return dict(original_product_id=original, original_product_ids=aliases, latest_product_id=latest, actual_product_id=actual,
                original_tier=old_tier, actual_tier=tier, is_latest=None if ok is None else bool(ok),
                version_fallback_reason=fallback, catalog_snapshot_date=date,
                processing_version=software, extraction_backend=backend, dispatch_reason=reason,
                gee_asset_id=evidence.get("asset"), gee_system_version=evidence.get("version"))


def export_month(path, input_path, root, mpc, reuse, incomplete, check_space, water_rule, min_mndwi):
    import pyarrow as pa
    import pyarrow.parquet as pq

    check_space()
    root.mkdir(parents=True, exist_ok=True)
    with closing(open_read(path)) as db:
        attach_inputs(db, input_path)
        sealed = bool(db.execute("SELECT 1 FROM month_setting WHERE key='sealed'").fetchone())
        if not sealed:
            raise ValueError("Month needs a sealed candidate plan before export")
        scenes = dict(db.execute("SELECT state,count(*) FROM scene GROUP BY state"))
        complete = sum(scenes.values()) == scenes.get("complete", 0)
        if not complete and not incomplete:
            raise ValueError("Pixel work remains open; use --allow-incomplete-export for a partial export")
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        final_path = root / f"{path.stem}_{stamp}"
        with tempfile.TemporaryDirectory(prefix="export_", dir=root) as temporary:
            temp = Path(temporary) / "results"
            temp.mkdir()
            with ExitStack() as stack:
                pair_schema = mpc.PAIR_SCHEMA.append(pa.field("extraction_state", pa.string()))
                versioned = bool(db.execute("SELECT 1 FROM month_setting WHERE key='versions_bound'").fetchone())
                if versioned:
                    for name in ("original_product_id", "latest_product_id", "actual_product_id",
                                 "original_tier", "actual_tier", "version_fallback_reason",
                                 "catalog_snapshot_date", "extraction_backend", "dispatch_reason", "gee_asset_id"):
                        pair_schema = pair_schema.append(pa.field(name, pa.string()))
                    pair_schema = pair_schema.append(pa.field("original_product_ids", pa.list_(pa.string())))
                    pair_schema = pair_schema.append(pa.field("is_latest", pa.bool_()))
                    pair_schema = pair_schema.append(pa.field("gee_system_version", pa.int64()))
                    from version_probes import snapshot
                    (temp / "usgs_snapshot.json").write_text(standard_json(snapshot()) + "\n", encoding="utf-8")
                pixel_schema = mpc.PIXEL_SCHEMA.append(pa.field("band_states_json", pa.string())).append(
                    pa.field("band_provenance_json", pa.string()))
                pairs_out = stack.enter_context(pq.ParquetWriter(temp / "candidate_scenes.parquet", pair_schema))
                pixels_out = stack.enter_context(pq.ParquetWriter(temp / "pixels.parquet", pixel_schema))
                selection = stack.enter_context(pq.ParquetWriter(
                    temp / "selections.parquet", mpc.RULE_SCHEMA
                )) if water_rule else None
                ids = db.execute("SELECT id,grid,state FROM scene ORDER BY instant,item_id,product,asset")
                pairs_total = pixels_total = 0
                for scene_id, grid, state in ids:
                    check_space()
                    pairs, records, assets = load_scene(db, mpc, scene_id)
                    version = version_fields(db, scene_id, state) if versioned else None
                    for pair in pairs:
                        if version:
                            if (pair["product_id"], pair["tier"]) != (version["actual_product_id"], version["actual_tier"]):
                                raise ValueError("Export product version conflict")
                            pair.update(version)
                            if version["extraction_backend"]:
                                pair["match_backend"] = version["extraction_backend"]
                        pair["extraction_state"] = state
                    rows = pixel_rows(db, mpc, reuse, scene_id, grid, pairs, records)
                    pairs_out.write_table(pa.Table.from_pylist(pairs, schema=pair_schema))
                    pixels_out.write_table(pa.Table.from_pylist(rows, schema=pixel_schema))
                    if selection:
                        marks = []
                        for idx, pair in enumerate(pairs):
                            marks.extend(mpc.screen(pair, rows[9 * idx:9 * (idx + 1)], min_mndwi, water_rule))
                        selection.write_table(pa.Table.from_pylist(marks, schema=mpc.RULE_SCHEMA))
                    pairs_total += len(pairs)
                    pixels_total += len(rows)
                write_locators(db, temp, path.stem, pa, pq, check_space)
                attempts = db.execute(
                    "SELECT s.item_id,s.product,s.asset,a.band,a.operation,a.block_row,a.block_col,"
                    "a.ordinal,a.timestamp,a.state,a.code,a.http_status,a.affected_cells,a.source,a.next_at "
                    "FROM attempt a JOIN scene s ON s.id=a.scene_id WHERE a.code IS NOT NULL ORDER BY a.id"
                )
                with (temp / "failed_attempts.jsonl").open("w", encoding="utf-8") as f:
                    keys = [desc[0] for desc in attempts.description]
                    for row in attempts:
                        f.write(standard_json(dict(zip(keys, row, strict=True))) + "\n")
                outstanding = db.execute(
                    "SELECT s.item_id,s.product,s.asset,w.band,w.operation,w.block_row,w.block_col,"
                    "w.state,w.attempts,w.next_at,w.code,w.http_status "
                    "FROM work w JOIN scene s ON s.id=w.scene_id "
                    "WHERE w.state IN ('retry','review') ORDER BY s.instant,s.item_id,w.band,w.operation,w.block_row,w.block_col"
                )
                with (temp / "pending_work.jsonl").open("w", encoding="utf-8") as f:
                    keys = [desc[0] for desc in outstanding.description]
                    for row in outstanding:
                        f.write(standard_json(dict(zip(keys, row, strict=True))) + "\n")
                evidence = dict(db.execute("SELECT source,evidence FROM provider_evidence ORDER BY source"))
                (temp / "gee_sources.json").write_text(
                    standard_json({k: json.loads(v) for k, v in evidence.items()}) + "\n", encoding="utf-8")
            if pixels_total != 9 * pairs_total:
                raise ValueError("An exported candidate is missing a 3x3 position")
            (temp / "manifest.json").write_text(standard_json({
                "month": path.stem, "complete": complete, "scenes": scenes,
                "candidate_pairs": pairs_total, "pixel_slots": pixels_total,
                "water_rule": water_rule, "min_mndwi": min_mndwi,
            }) + "\n", encoding="utf-8")
            temp.rename(final_path)
    print(f"exported {final_path}", flush=True)


def export_completed(output, input_path, mpc, reuse, check_space, water_rule, min_mndwi):
    root = output / "exports"
    already = set()
    for manifest in root.glob("*/manifest.json"):
        value = json.loads(manifest.read_text(encoding="utf-8"))
        if (value["complete"] and value["water_rule"] == water_rule and value["min_mndwi"] == min_mndwi
                and (manifest.parent / "pixels.parquet").is_file()
                and (manifest.parent / "candidate_scenes.parquet").is_file()):
            already.add(value["month"])
    for path in sorted((output / "months").glob("*.sqlite")):
        if path.stem in already:
            continue
        with closing(open_read(path)) as db:
            sealed = db.execute("SELECT 1 FROM month_setting WHERE key='sealed'").fetchone()
            pending = db.execute("SELECT 1 FROM scene WHERE state<>'complete' LIMIT 1").fetchone()
        if sealed and pending is None:
            export_month(path, input_path, root, mpc, reuse, False, check_space, water_rule, min_mndwi)


def write_locators(db, temp, month, pa, pq, check_space):
    schema = pa.schema([
        ("record_id", pa.string()), ("queue", pa.string()), ("source_path", pa.string()),
        ("source_sha256", pa.string()), ("source_row", pa.int64()), ("longitude", pa.float64()),
        ("latitude", pa.float64()), ("date_label", pa.string()),
        ("sample_timestamp_utc", pa.string()), ("input_status", pa.string()),
        ("input_notes", pa.string()), ("candidates_this_month", pa.int64()),
    ])
    cursor = db.execute(
        "SELECT o.record_id,f.queue,f.path,f.sha256,o.source_row,o.lon,o.lat,o.day,o.instant,o.status,o.notes,"
        "(SELECT count(*) FROM pair WHERE obs=o.id) "
        "FROM source.route r JOIN source.observation o ON o.id=r.obs "
        "JOIN source.input_file f ON f.id=o.file_id WHERE r.month=? ORDER BY r.x,r.y,r.obs", (month,),
    )
    with pq.ParquetWriter(temp / "observation_index.parquet", schema) as writer:
        while rows := cursor.fetchmany(8192):
            check_space()
            writer.write_table(pa.Table.from_pylist(
                [dict(zip(schema.names, row, strict=True)) for row in rows], schema=schema
            ))


def pixel_rows(db, mpc, reuse, scene_id, saved_grid, pairs, records):
    located = db.execute(
        "SELECT 1 FROM work WHERE scene_id=? AND operation='locate' AND state='done'", (scene_id,),
    ).fetchone()
    if saved_grid and located:
        reference = reuse.unpack_grid(json.loads(saved_grid))
        slots, _, _ = mpc.scene_slots(reference, pairs, records, 3)
    else:
        reference, slots = None, {}
    known = defaultdict(dict)
    band_grids = {}
    failed_blocks = {}
    band_state = {}
    origins = defaultdict(dict)
    for band, operation, row, col, state, grid, payload, source in db.execute(
        "SELECT band,operation,block_row,block_col,state,grid,cells,source FROM work WHERE scene_id=?", (scene_id,),
    ):
        if operation == "grid":
            band_state[band] = state
            if state == "done":
                band_grids[band] = reuse.unpack_grid(json.loads(grid))
        elif state in ("retry", "review", "unreadable"):
            failed_blocks[band, row, col] = state
        if payload is not None:
            for y, x, value, value_state in unpacked(payload):
                if band in known[y, x] and known[y, x][band] != (value, value_state):
                    raise ValueError(f"Conflicting pixel block at {scene_id}/{band}/{y}/{x}")
                known[y, x][band] = (value, value_state)
                if source:
                    origins[y, x][band] = source
    output = []
    for pair in pairs:
        if reference is not None:
            pair["grid_crs"] = reference.crs.to_string()
            pair["grid_transform"] = list(reference.transform)[:6]
        pair["bands"] = [band for band in mpc.SAMPLE_BANDS if band in band_grids]
        pair["unaligned_bands"] = [band for band in mpc.SAMPLE_BANDS if band_state.get(band) == "unaligned_grid"]
        seq = slots.get(pair["pair_id"]) or [
            {"pair_id": pair["pair_id"], "pixel_number": i + 1,
             "row_offset": i // 3 - 1, "col_offset": i % 3 - 1, "row": None, "col": None}
            for i in range(9)
        ]
        for slot in seq:
            y, x = slot["row"], slot["col"]
            values, states = {}, {}
            for band in mpc.SAMPLE_BANDS:
                hit = known.get((y, x), {}).get(band)
                if hit is not None:
                    values[band], states[band] = hit
                elif y is None:
                    states[band] = band_state.get(band, "grid_unresolved")
                elif band in band_grids:
                    h, w = band_grids[band].blocks
                    states[band] = failed_blocks.get((band, y // h, x // w), "pending")
                else:
                    states[band] = band_state.get(band, "pending")
            if y is None:
                pixel = dict(slot, pixel_status="grid_unresolved",
                             qa_flags_json="{}", qa_pixel=None, qa_radsat=None, mndwi=None,
                             pixel_id=mpc.stable_id(pair["pair_id"], slot["row_offset"], slot["col_offset"]),
                             product_pixel_id=mpc.stable_id(pair["product_pair_id"], slot["row_offset"], slot["col_offset"]))
            else:
                pixel = mpc.pixel_row({**slot, **values}, pair)
            output.append(dict(pixel, band_states_json=standard_json(states),
                               band_provenance_json=standard_json(origins.get((y, x), {}))))
    return output

