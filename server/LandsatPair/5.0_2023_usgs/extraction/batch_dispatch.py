"""Version-aware dispatch and durable scene ownership within acquisition batches."""
import time
import traceback
from collections import defaultdict, deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import closing
from itertools import batched

from core import open_read
from month_writer import WriteBusy, change, execute, is_busy
from asset_recovery import handoff_mpc, recover_mpc
from outage_guard import HARD
from gee.gee_local import WorkerError
from gee.gee_worker import PRODUCT, asset_id

LOOKUP_SIZE = 128
PROBE_DELAYS = (45, 90, 180, 300)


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


def prepare_batch(db, start, end, pool, project, *, writer=None):
    rows = db.execute(
        "SELECT s.id,s.product FROM scene s LEFT JOIN scene_dispatch d ON d.scene_id=s.id "
        "WHERE s.instant>=? AND s.instant<? AND d.scene_id IS NULL ORDER BY s.instant,s.id",
        (start, end),
    ).fetchall()
    if not rows:
        execute(db, writer, "DELETE FROM dispatch_probe WHERE batch=?", (start,))
        return
    exclusive = []
    groups = defaultdict(list)
    for scene, product in rows:
        if not PRODUCT.fullmatch(product) or product[:4] not in pool.batch_missions:
            exclusive.append((scene, "mpc", "mpc_only_sensor", None))
        else:
            groups[asset_id(product).rsplit("/", 1)[0]].append((scene, product))
    insert = "INSERT INTO scene_dispatch(scene_id,eligibility,reason,gee_product) VALUES (?,?,?,?)"
    if exclusive:
        execute(db, writer, insert, exclusive, many=True)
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
                execute(db, writer, insert, disposition, many=True)
    except (WorkerError, OSError, ValueError) as exc:
        attempt = (prior[0] if prior else 0) + 1
        category = getattr(exc, "category", type(exc).__name__)
        if category in HARD or category == "invalid_lookup" or isinstance(exc, ValueError):
            raise RuntimeError(f"GEE preflight requires attention: {category}") from None
        delay = PROBE_DELAYS[min(attempt, len(PROBE_DELAYS)) - 1]
        execute(db, writer, "INSERT OR REPLACE INTO dispatch_probe VALUES (?,?,?,?)",
                (start, attempt, time.time() + delay, category))
        print(f"dispatch preflight batch={start} attempt={attempt} error={category} "
              f"state=waiting_for_network delay={delay}", flush=True)
        return
    execute(db, writer, "DELETE FROM dispatch_probe WHERE batch=?", (start,))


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
    queues = {key: deque() for key in ("mpc_only", "mpc_owned", "gee_owned", "gee_preferred", "shared")}
    for row in rows:
        eligibility, owner = row[-2:]
        if eligibility == "gee":
            key = "gee_owned"
        elif eligibility == "mpc":
            key = "mpc_only"
        elif not owner and row[3].startswith("LE07_L2SP_"):
            # Keep shared eligibility. MPC thermal blobs have been missing for this family.
            key = "gee_preferred"
        else:
            key = owner + "_owned" if owner else "shared"
        queues[key].append(row[:6])
    return queues


LANE_QUEUES = {
    "gee": ("gee_owned", "gee_preferred", "shared"),
    "mpc": ("mpc_only", "mpc_owned", "shared", "gee_preferred"),
}


def next_queue(batches, lane):
    # Prefer the oldest window that still has work this lane can actually claim.
    for batch in batches:
        for key in LANE_QUEUES[lane]:
            if batch[key]:
                return batch[key]
    return None


def open_batch(db, start, end, guard, active_gee, gee_capacity, writer):
    """Return None during preflight backoff. Already admitted jobs keep running."""
    missing = db.execute(
        "SELECT 1 FROM scene s LEFT JOIN scene_dispatch d ON d.scene_id=s.id "
        "WHERE s.instant>=? AND s.instant<? AND d.scene_id IS NULL LIMIT 1", (start, end),
    ).fetchone()
    if missing:
        probe = db.execute("SELECT next_at FROM dispatch_probe WHERE batch=?", (start,)).fetchone()
        if probe and probe[0] > time.time():
            return None
        # A metadata lookup borrows a GEE slot, never an additional project or worker.
        if active_gee >= gee_capacity or not guard.ready("gee", active_gee):
            return None
        prepare_batch(db, start, end, guard.pool, guard.project, writer=writer)
        if db.execute("SELECT 1 FROM dispatch_probe WHERE batch=?", (start,)).fetchone():
            return None
    else:
        execute(db, writer, "DELETE FROM dispatch_probe WHERE batch=?", (start,))
    queues = ready_queues(db, start, end, True)
    print(f"dispatch batch={start} until={end} "
          + " ".join(f"{lane}={len(queue)}" for lane, queue in queues.items()), flush=True)
    return queues


def dispatch_batch(db, queues, executors, capacity, work, guard, limit, retry, *, windows=(), writer=None):
    active = dict.fromkeys(executors, 0)
    pending = {}
    lock_retries = defaultdict(int)
    submitted = processed = 0
    batches = [queues] if queues is not None else []
    unopened = deque(windows)
    while True:
        # A slow or cooling lane must not hold both executors at a ten-day boundary.
        while unopened and (limit is None or submitted < limit):
            needs_work = any(active[lane] < capacity[lane] and next_queue(batches, lane) is None
                             for lane in LANE_QUEUES)
            if not needs_work:
                break
            start, end = unopened[0]
            batch = open_batch(db, start, end, guard, active["gee"], capacity["gee"], writer)
            if batch is None:
                break
            unopened.popleft()
            batches.append(batch)
            if any(batch.values()):
                break  # Issue available work before fetching more metadata.
        for lane in LANE_QUEUES:
            while active[lane] < capacity[lane] and (limit is None or submitted < limit):
                queue = next_queue(batches, lane)
                if queue is None or not guard.ready(lane, active[lane]):
                    break
                row = queue.popleft()
                claimed = execute(
                    db, writer, "UPDATE scene_dispatch SET owner=? WHERE scene_id=? AND (owner IS NULL OR owner=?) "
                    "AND eligibility IN ('both',?)", (lane, row[0], lane, lane), scene=row[0]
                )
                if claimed != 1:
                    raise RuntimeError(f"Conflicting scene ownership: {row[0]}")
                pending[executors[lane].submit(work, lane, row)] = (lane, row)
                active[lane] += 1
                submitted += 1
        if not pending:
            if limit is not None and submitted >= limit:
                return processed
            if not unopened and not any(any(batch.values()) for batch in batches):
                return processed
            time.sleep(3)
            continue
        finished, _ = wait(pending, timeout=3, return_when=FIRST_COMPLETED)
        for future in finished:
            lane, row = pending.pop(future)
            active[lane] -= 1
            scene = row[0]
            try:
                state = future.result()
                guard.observe(db, lane, row, state)
                if lane == "mpc" and state in ("review", "waiting"):
                    outcome = change(db, writer, lambda conn: handoff_mpc(conn, scene), scene)
                    if outcome:
                        batches[0]["gee_owned"].appendleft(row)
                        state = outcome
            except Exception as exc:
                print(f"scene error scene={scene} lane={lane} code={getattr(exc, 'sqlite_errorname', type(exc).__name__)}",
                      flush=True)
                traceback.print_exc()
                if not (isinstance(exc, WriteBusy) or is_busy(exc)):
                    raise
                # Re-read committed state. Never charge a DB collision to the network retry budget.
                saved, owner = db.execute(
                    "SELECT s.state,d.owner FROM scene s JOIN scene_dispatch d ON s.id=d.scene_id WHERE s.id=?",
                    (scene,),
                ).fetchone()
                if saved != "complete" and owner == lane and lock_retries[scene] < 1:
                    lock_retries[scene] += 1
                    batches[-1][lane + "_owned"].append(row)
                print(f"deferred scene={scene} persisted={saved} owner={owner}", flush=True)
                processed += 1
                continue
            print(f"{'retry' if retry else 'extract'} {row[1]} {row[2]} {state} route={lane}", flush=True)
            processed += 1


def run_batches(path, work, pool, project, workers, gee_workers, limit, retry, guard, *, writer):
    capacity = {"mpc": workers, "gee": gee_workers}
    with closing(open_read(path)) as db, ThreadPoolExecutor(workers) as mpc, ThreadPoolExecutor(gee_workers) as gee:
        if not db.execute("SELECT 1 FROM month_setting WHERE key='sealed'").fetchone():
            return 0
        if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='version_info'").fetchone():
            if not db.execute("SELECT 1 FROM month_setting WHERE key='versions_bound'").fetchone():
                raise ValueError("Cannot dispatch an unbound version plan")
        moved = change(db, writer, recover_mpc)
        print(f"scene scheduler=usgs_batches mpc={workers} gee={gee_workers} network_guard=on "
              f"cross_window=on mpc_failover=on recovered={len(moved)}", flush=True)
        processed = 0
        for sweep in range(1 if retry else 2):
            if limit is not None and processed >= limit:
                break
            # Fresh queues only after every submitted worker has drained.
            count = dispatch_batch(db, None, {"mpc": mpc, "gee": gee}, capacity, work, guard,
                                   None if limit is None else limit - processed, retry or bool(sweep),
                                   windows=acquisition_batches(path.stem), writer=writer)
            processed += count
            if not count:
                break
        return processed
