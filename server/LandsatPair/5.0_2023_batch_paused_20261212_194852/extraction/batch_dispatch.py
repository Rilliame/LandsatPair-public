"""Version-aware dispatch and durable scene ownership within acquisition batches."""
import time
from collections import defaultdict, deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import closing
from itertools import batched

from core import open_write
from gee.gee_local import WorkerError
from gee.gee_worker import PRODUCT, asset_id

LOOKUP_SIZE = 128
PROBE_DELAYS = (60, 300, 900, 3600, 3600)


def acquisition_batches(month):
    starts = [f"{month}-{day:02d}" for day in (1, 11, 21)]
    y, m = map(int, month.split("-"))
    next_month = f"{y + (m == 12):04d}-{m % 12 + 1:02d}-01"
    return tuple(zip(starts, starts[1:] + [next_month]))


def classify_products(pool, project, products):
    client = pool.acquire(project)
    try:
        result = client.call("lookup_products", products=products)
        assets = {asset_id(p) for p in products}
        if not isinstance(result, dict) or set(result) != assets:
            raise WorkerError("Incomplete asset lookup result", "invalid_lookup")
        for key, product in result.items():
            if product is not None and (
                not isinstance(product, str) or not PRODUCT.fullmatch(product) or asset_id(product) != key
            ):
                raise WorkerError("Invalid asset lookup identity", "invalid_lookup")
    except (WorkerError, OSError, ValueError):
        client.close()
        raise
    pool.release(project, client)
    return result


def prepare_batch(db, start, end, pool, project):
    rows = db.execute(
        "SELECT s.id,s.product FROM scene s LEFT JOIN scene_dispatch d ON d.scene_id=s.id "
        "WHERE s.instant>=? AND s.instant<? AND d.scene_id IS NULL ORDER BY s.instant,s.id",
        (start, end),
    ).fetchall()
    if not rows:
        with db:
            db.execute("DELETE FROM dispatch_probe WHERE batch=?", (start,))
        return
    exclusive = []
    groups = defaultdict(list)
    for scene, product in rows:
        if not PRODUCT.fullmatch(product) or product[:4] not in pool.batch_missions:
            exclusive.append((scene, "mpc", "mpc_only_sensor", None))
        else:
            groups[asset_id(product).rsplit("/", 1)[0]].append((scene, product))
    with db:
        db.executemany("INSERT INTO scene_dispatch(scene_id,eligibility,reason,gee_product) VALUES (?,?,?,?)", exclusive)
    prior = db.execute("SELECT attempts,next_at FROM dispatch_probe WHERE batch=?", (start,)).fetchone()
    if prior and prior[1] > time.time():
        return
    try:
        for group in groups.values():
            for chunk in batched(group, LOOKUP_SIZE):
                result = classify_products(pool, project, sorted({p for _, p in chunk}))
                disposition = []
                for scene, product in chunk:
                    found = result[asset_id(product)]
                    reason = ("same_product" if found == product else
                              "gee_version_mismatch" if found else "gee_asset_missing")
                    disposition.append((scene, "both" if found == product else "mpc", reason, found))
                with db:
                    db.executemany(
                        "INSERT INTO scene_dispatch(scene_id,eligibility,reason,gee_product) VALUES (?,?,?,?)", disposition
                    )
    except (WorkerError, OSError, ValueError) as exc:
        attempt = (prior[0] if prior else 0) + 1
        category = getattr(exc, "category", type(exc).__name__)
        with db:
            if attempt <= len(PROBE_DELAYS):
                db.execute("INSERT OR REPLACE INTO dispatch_probe VALUES (?,?,?,?)",
                           (start, attempt, time.time() + PROBE_DELAYS[attempt - 1], category))
            else:
                db.execute(
                    "INSERT INTO scene_dispatch(scene_id,eligibility,reason) "
                    "SELECT s.id,'mpc','gee_preflight_unavailable' FROM scene s LEFT JOIN scene_dispatch d ON d.scene_id=s.id "
                    "WHERE s.instant>=? AND s.instant<? AND d.scene_id IS NULL", (start, end)
                )
                db.execute("DELETE FROM dispatch_probe WHERE batch=?", (start,))
        print(f"dispatch preflight batch={start} attempt={attempt} error={category} "
              f"state={'retry' if attempt <= len(PROBE_DELAYS) else 'mpc_unconfirmed'}", flush=True)
        return
    with db:
        db.execute("DELETE FROM dispatch_probe WHERE batch=?", (start,))


def ready_queues(db, start, end, retry):
    # Resume due GEE work on startup instead of waiting for the entire month.
    # Explicit retry passes continue to accept both backends.
    owner_filter = "" if retry else "d.owner='gee' AND "
    conditions = ("s.state='pending' OR (" + owner_filter + "s.state IN ('waiting','review') "
                  "AND EXISTS (SELECT 1 FROM work w WHERE w.scene_id=s.id "
                  "AND w.state='retry' AND w.next_at<=?))")
    args = (start, end, time.time())
    rows = db.execute(
        "SELECT s.id,s.instant,s.item_id,s.product,s.asset,s.identity,d.eligibility,d.owner "
        "FROM scene s JOIN scene_dispatch d ON d.scene_id=s.id WHERE s.instant>=? AND s.instant<? "
        f"AND ({conditions}) ORDER BY s.instant,s.item_id,s.product,s.asset",
        args,
    )
    queues = {key: deque() for key in ("mpc_only", "mpc_owned", "gee_owned", "shared")}
    for row in rows:
        eligibility, owner = row[-2:]
        if eligibility == "mpc":
            key = "mpc_only"
        else:
            key = owner + "_owned" if owner else "shared"
        queues[key].append(row[:6])
    return queues


def dispatch_batch(db, queues, executors, capacity, work, gee_available, limit, retry):
    active = dict.fromkeys(executors, 0)
    pending = {}
    submitted = processed = 0
    while True:
        # Give GEE first claim on the shared queue; idle MPC slots can then help.
        for lane in ("gee", "mpc"):
            eligible = ([queues["gee_owned"]] + ([queues["shared"]] if gee_available() else [])
                        if lane == "gee" else [queues["mpc_only"], queues["mpc_owned"], queues["shared"]])
            while active[lane] < capacity[lane] and (limit is None or submitted < limit):
                queue = next((queue for queue in eligible if queue), None)
                if not queue:
                    break
                row = queue.popleft()
                with db:
                    claimed = db.execute(
                        "UPDATE scene_dispatch SET owner=? WHERE scene_id=? AND (owner IS NULL OR owner=?)",
                        (lane, row[0], lane),
                    ).rowcount
                if claimed != 1:
                    raise RuntimeError(f"Conflicting scene ownership: {row[0]}")
                pending[executors[lane].submit(work, lane, row)] = (lane, row)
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


def run_batches(path, work, pool, project, workers, gee_workers, limit, retry):
    capacity = {"mpc": workers, "gee": gee_workers}
    with closing(open_write(path)) as db, ThreadPoolExecutor(workers) as mpc, ThreadPoolExecutor(gee_workers) as gee:
        if not db.execute("SELECT 1 FROM month_setting WHERE key='sealed'").fetchone():
            return 0
        print(f"scene scheduler=version_batches mpc={workers} gee={gee_workers}", flush=True)
        processed = 0
        for start, end in acquisition_batches(path.stem):
            if limit is not None and processed >= limit:
                break
            prepare_batch(db, start, end, pool, project)
            queues = ready_queues(db, start, end, retry)
            print(f"dispatch batch={start} until={end} "
                  + " ".join(f"{lane}={len(queue)}" for lane, queue in queues.items()), flush=True)
            processed += dispatch_batch(db, queues, {"mpc": mpc, "gee": gee}, capacity, work,
                                        lambda: not pool.is_paused(project),
                                        None if limit is None else limit - processed, retry)
        return processed
