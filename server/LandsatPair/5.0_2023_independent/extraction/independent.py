"""Independent scene extraction for the 2023 production workflow."""
import json
import time
from collections import defaultdict
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import closing

from core import open_read, open_write, standard_json
from gee.gee_worker import MAX_SIDE
from gee.gee_local import digest
from gee_backend import BatchCandidate, GeeReadError
from gee_batch import BatchGeeScene
from pixels import Journal, RemoteFailure, attach_inputs, expected_bands, extract_scene, load_scene, scope_key

# Stable ownership across restarts. Landsat 7 uses MPC, as does half of Landsat 8/9.
GEE_SCENE = "(substr(product,1,4) IN ('LC08','LC09') AND substr(identity,-1,1) IN ('0','1','2','3','4','5','6','7'))"
QA_BANDS = frozenset(("QA_PIXEL", "QA_RADSAT", "SR_CLOUD_QA", "SR_QA_AEROSOL", "SR_ATMOS_OPACITY", "ST_QA"))


def gee_error(error):
    code = error.code
    status = {"network": 503, "quota": 429, "project_paused": 503}.get(code)
    return RemoteFailure("gee_" + code, status, after=45 if status else None)


def record_metadata_failure(journal, key, error, project):
    journal.write(key, "retry", error=error, source=f"gee:{project}")
    state, _, due, _, _ = journal.get(key)
    # Pixel retries depend on metadata. Keep their due time behind metadata recovery.
    with journal.db:
        if state == "retry":
            journal.db.execute(
                "UPDATE work SET next_at=max(next_at,?) WHERE scene_id=? AND state='retry' AND band<>'__scene__'",
                (due, journal.scene),
            )
        else:
            journal.db.execute(
                "UPDATE work SET state='review',next_at=NULL WHERE scene_id=? AND state='retry' AND band<>'__scene__'",
                (journal.scene,),
            )
    return Journal(journal.db, journal.scene).update_scene()


def make_grid(mpc, native):
    from rasterio import Affine
    from rasterio.crs import CRS

    return mpc.BandGrid(CRS.from_user_input(native["crs"]), Affine(*native["transform"]),
                        native["height"], native["width"], (MAX_SIDE, MAX_SIDE), False)


def extract_gee_scene(scene, *, path, input_path, mpc, reuse, pool, project, product, identity, check_space):
    from rasterio.errors import CRSError, TransformError

    check_space()
    with closing(open_write(path)) as db, closing(BatchGeeScene(pool, BatchCandidate(identity, product, project))) as provider:
        attach_inputs(db, input_path)
        pairs, records, _ = load_scene(db, mpc, scene)
        journal = Journal(db, scene)
        provider.allowed_bands &= expected_bands(mpc, pairs[0])
        metadata_key = scope_key("__scene__", "gee_metadata")
        prior_meta = journal.get(metadata_key)
        if prior_meta and prior_meta[0] == "retry" and not journal.available(metadata_key):
            return journal.update_scene()
        try:
            provider._inspect()
        except GeeReadError as error:
            return record_metadata_failure(journal, metadata_key, gee_error(error), project)

        meta = provider.metadata
        version = meta["system_version"]
        pinned = standard_json({"asset": meta["asset_id"], "version": version, "product": product})
        original = db.execute("SELECT source FROM scene_asset_version WHERE scene_id=?", (scene,)).fetchone()
        if original and original[0] != pinned:
            return record_metadata_failure(journal, metadata_key, RemoteFailure("gee_asset_version_changed"), project)
        with db:
            db.execute("INSERT OR IGNORE INTO scene_asset_version VALUES (?,?)", (scene, pinned))
        if not journal.get(metadata_key) or journal.get(metadata_key)[0] != "done":
            journal.write(metadata_key, "done", source=f"gee:{project}")

        ref_band = next((band for band in mpc.SR if band in provider.live_grids), None)
        if ref_band is None:
            journal.write(scope_key("__scene__", "locate"), "review", error=RemoteFailure("gee_reference_grid_missing"))
            return journal.update_scene()
        reference = make_grid(mpc, provider.live_grids[ref_band][1])
        ref_json = standard_json(reuse.pack_grid(reference))
        with db:
            db.execute("UPDATE scene SET grid=? WHERE id=?", (ref_json, scene))
        locate = scope_key(ref_band, "locate")
        try:
            _, _, centers = mpc.scene_slots(reference, pairs, records, 3)
        except (CRSError, TransformError, ValueError, OverflowError) as exc:
            journal.write(locate, "review", error=RemoteFailure(type(exc).__name__), affected=len(pairs) * 9)
            return journal.update_scene()
        if not journal.get(locate) or journal.get(locate)[0] != "done":
            journal.write(locate, "done", affected=len(centers))

        provider.register_cells(centers)
        grouped = defaultdict(list)
        evidence_by_band = {}
        expected = expected_bands(mpc, pairs[0])
        for band in mpc.SAMPLE_BANDS:
            key = scope_key(band, "grid")
            if band not in expected:
                if journal.get(key) is None:
                    journal.write(key, "not_applicable")
                continue
            if band not in provider.live_grids:
                if journal.get(key) is None:
                    journal.write(key, "missing_band" if band in QA_BANDS else "review",
                                  error=RemoteFailure("gee_band_unavailable"), terminal="missing_band" if band in QA_BANDS else "review")
                continue
            grid_key, native = provider.live_grids[band]
            grid = make_grid(mpc, native)
            grid_json = standard_json(reuse.pack_grid(grid))
            if (grid.crs, grid.transform) != (reference.crs, reference.transform):
                if journal.get(key) is None:
                    journal.write(key, "unaligned_grid", grid=grid_json, affected=len(centers))
                continue
            evidence = {"backend": "gee", "proof_type": "native_gee_asset",
                        "asset_id": meta["asset_id"], "system_version": version, "product": product,
                        "project": project, "band": band, "grid": native}
            evidence["evidence_sha256"] = digest(evidence)
            source = f"gee:{project}:{version}:{evidence['evidence_sha256']}"
            evidence_by_band[band] = (source, evidence)
            if journal.get(key) is None:
                journal.write(key, "done", grid=grid_json, source=source, evidence=evidence)
            outside = [(r, c, None, "outside") for r, c in centers
                       if not (0 <= r < grid.height and 0 <= c < grid.width)]
            outside_key = scope_key(band, "outside")
            if outside and journal.get(outside_key) is None:
                journal.write(outside_key, "done", values=outside, source=source, evidence=evidence)
            grouped[grid_key].append(band)

        for grid_key, bands in grouped.items():
            provider.grid_bands[grid_key] = bands
            native = provider.live_grids[bands[0]][1]
            for address, coordinates in sorted(provider.coordinates.items()):
                cells = [(r, c) for r, c in coordinates if 0 <= r < native["height"] and 0 <= c < native["width"]]
                pending = [band for band in bands if journal.available((band, "block", *address))]
                if not cells or not pending:
                    continue
                check_space()
                try:
                    decoded = provider._tile(grid_key, native, address)
                except (GeeReadError, ValueError, KeyError, TypeError, AttributeError) as exc:
                    failure = gee_error(exc) if isinstance(exc, GeeReadError) else RemoteFailure("gee_invalid_batch_response")
                    for band in pending:
                        source, evidence = evidence_by_band[band]
                        journal.write((band, "block", *address), "retry", error=failure,
                                      affected=len(cells), source=source, evidence=evidence,
                                      terminal="unreadable" if band in QA_BANDS else "review")
                    if any(journal.get((band, "block", *address))[0] == "retry" for band in pending):
                        return journal.update_scene()
                else:
                    for band in pending:
                        source, evidence = evidence_by_band[band]
                        read = decoded[band]
                        values = [(r, c, read[r, c], "nodata" if read[r, c] is None else "read") for r, c in cells]
                        journal.write((band, "block", *address), "done", values=values, source=source, evidence=evidence)
                finally:
                    provider.tiles.pop((grid_key, address), None)
        return journal.update_scene()


def lane_rows(db, lane, retry):
    ownership = GEE_SCENE if lane == "gee" else f"NOT {GEE_SCENE}"
    state = "state='pending'"
    parameters = ()
    if retry:
        state = ("state IN ('waiting','review') AND EXISTS (SELECT 1 FROM work w WHERE "
                 "w.scene_id=scene.id AND w.state='retry' AND w.next_at<=?)")
        parameters = (time.time(),)
    after = ("", "", "", "")
    while True:
        rows = db.execute(
            f"SELECT id,instant,item_id,product,asset,identity FROM scene WHERE ({ownership}) AND ({state}) "
            "AND (instant,item_id,product,asset)>(?,?,?,?) ORDER BY instant,item_id,product,asset LIMIT 32",
            (*parameters, *after),
        ).fetchall()
        if not rows:
            return
        yield from rows
        after = rows[-1][1:5]


def run_independent_scenes(path, input_path, cache_path, sparse_path, mpc, io, reuse, reader,
                           workers, check_space, limit, *, retry=False, gee_pool):
    if not gee_pool or not gee_pool.batch or len(gee_pool.projects) != 1:
        raise ValueError("Independent 2023 production requires a single enabled GEE project")
    project, spec = next(iter(gee_pool.projects.items()))

    def work(lane, row):
        scene, _, _, product, _, identity = row
        if lane == "gee":
            return extract_gee_scene(scene, path=path, input_path=input_path, mpc=mpc, reuse=reuse,
                                     pool=gee_pool, project=project, product=product,
                                     identity=identity, check_space=check_space)
        with mpc.rasterio.Env(**{**mpc.GDAL_CONFIG, "GDAL_HTTP_MAX_RETRY": 0, "GDAL_HTTP_TIMEOUT": 30}):
            return extract_scene(scene, path=path, input_path=input_path, cache_path=cache_path,
                                 sparse_path=sparse_path, mpc=mpc, io=io, reuse=reuse, reader=reader,
                                 check_space=check_space, retain_unreadable_qa=True)

    capacity = {"mpc": workers, "gee": spec[1]}
    with closing(open_read(path)) as db, ThreadPoolExecutor(workers) as mpc_pool, ThreadPoolExecutor(spec[1]) as gee_executor:
        if not db.execute("SELECT 1 FROM month_setting WHERE key='sealed'").fetchone():
            return 0
        print(f"scene scheduler=independent mpc={workers} gee={spec[1]}", flush=True)
        executors = {"mpc": mpc_pool, "gee": gee_executor}
        queues = {lane: lane_rows(db, lane, retry) for lane in executors}
        active = dict.fromkeys(executors, 0)
        pending = {}
        submitted = processed = 0
        while True:
            for slot in range(max(capacity.values())):
                for lane, executor in executors.items():
                    if slot >= capacity[lane] or active[lane] >= capacity[lane] or (limit is not None and submitted >= limit):
                        continue
                    row = next(queues[lane], None)
                    if row is not None:
                        pending[executor.submit(work, lane, row)] = (lane, row)
                        active[lane] += 1
                        submitted += 1
            if not pending:
                return processed
            finished, _ = wait(pending, return_when=FIRST_COMPLETED)
            for future in finished:
                lane, row = pending.pop(future)
                state = future.result()
                active[lane] -= 1
                print(f"{'retry' if retry else 'extract'} {row[1]} {row[2]} {state} route={lane}", flush=True)
                processed += 1
