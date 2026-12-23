"""Build a GEE validation job from committed MPC values."""
import json
from contextlib import closing

from core import open_read, standard_json, unpacked
from gee.gee_local import verify_job
from gee.gee_worker import BAND
from gee_backend import normalized_grid


def write_job(month, item, band, target, reuse):
    if not BAND.fullmatch(band):
        raise ValueError("Invalid Landsat native band")
    with closing(open_read(month)) as db:
        items = db.execute("SELECT id,identity,product FROM scene WHERE item_id=?", (item,)).fetchall()
        if len(items) != 1:
            raise ValueError("Item must identify a single product in the monthly store")
        scene, identity, product = items[0]
        grid = db.execute(
            "SELECT grid FROM work WHERE scene_id=? AND band=? AND operation='grid' AND state='done'",
            (scene, band),
        ).fetchone()
        if not grid or not grid[0]:
            raise ValueError("No committed native grid for this band")
        native = json.loads(grid[0])
        expected = {}
        for payload, in db.execute(
            "SELECT cells FROM work WHERE scene_id=? AND band=? AND state='done' AND "
            "source IN ('cog','legacy','prior_sparse') AND cells IS NOT NULL ORDER BY block_row,block_col",
            (scene, band),
        ):
            for row, col, value, state in unpacked(payload):
                if state in ("read", "nodata"):
                    expected[row, col] = value
    if not expected or len(expected) > 100_000:
        raise ValueError("Validation job needs 1..100000 committed raw MPC cells")
    job = {"scene_key": identity, "product_id": product, "band": band,
           "mpc_grid": normalized_grid(reuse.unpack_grid(native)), "native_grid": native,
           "expected": [[r, c, v] for (r, c), v in sorted(expected.items())]}
    verify_job(job)
    with target.open("x", encoding="utf-8") as f:
        f.write(standard_json([job]) + "\n")
    print(f"validation job {target}", flush=True)

