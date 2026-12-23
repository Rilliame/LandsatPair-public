"""Whole-scene MPC failover, with no mixing of providers or product versions."""
from contextlib import nullcontext

from core import utcnow
from outage_guard import NETWORK_CODES


def move_404(db, scene):
    return _transfer(db, scene, "mpc_404_same_product")


def move_network(db, scene):
    # The 2019 version plan must independently confirm the dispatcher's product ID.
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='version_info'").fetchone():
        return False
    return _transfer(db, scene, "mpc_network_same_product")


def _transfer(db, scene, reason):
    # Only the dispatcher calls this, after the worker exits or before spawning any jobs.
    # A writer batch owns its transaction. Never commit it inside a callback.
    with nullcontext() if db.in_transaction else db:
        if not db.in_transaction:
            db.execute("BEGIN IMMEDIATE")
        row = db.execute(
            "SELECT s.product FROM scene s JOIN scene_dispatch d ON d.scene_id=s.id "
            "WHERE s.id=? AND s.state IN ('waiting','review') AND d.owner='mpc' "
            "AND d.eligibility='both' AND d.gee_product=s.product "
            "AND NOT EXISTS (SELECT 1 FROM scene_asset_version a WHERE a.scene_id=s.id)",
            (scene,),
        ).fetchone()
        if not row:
            return False
        if reason == "mpc_404_same_product":
            if not db.execute(
                "SELECT 1 FROM work WHERE scene_id=? AND code='http_404' AND http_status=404 "
                "AND operation IN ('block','grid') LIMIT 1", (scene,),
            ).fetchone():
                return False
        else:
            if not db.execute(
                "SELECT 1 FROM version_info WHERE scene_id=? AND actual_product_id=? AND mpc_product=?",
                (scene, row[0], row[0]),
            ).fetchone():
                return False
            errors = db.execute(
                "SELECT DISTINCT code,operation,http_status FROM work "
                "WHERE scene_id=? AND state IN ('retry','review')", (scene,),
            ).fetchall()
            if not errors or any(code not in NETWORK_CODES or code.startswith("gee_")
                                 or operation not in ("block", "grid") or status in (401, 403)
                                 for code, operation, status in errors):
                return False
        db.execute("CREATE TABLE IF NOT EXISTS mpc_failover_work AS SELECT * FROM work WHERE 0")
        db.execute("CREATE TABLE IF NOT EXISTS mpc_failover (scene_id INTEGER PRIMARY KEY, "
                   "product TEXT, previous_reason TEXT, previous_grid TEXT, moved_at TEXT)")
        db.execute("INSERT INTO mpc_failover SELECT s.id,s.product,d.reason,s.grid,? FROM scene s "
                   "JOIN scene_dispatch d ON d.scene_id=s.id WHERE s.id=?", (utcnow(), scene))
        db.execute("INSERT INTO mpc_failover_work SELECT * FROM work WHERE scene_id=?", (scene,))
        # Keep attempt history and the archived raster values. No MPC cells go into GEE output.
        db.execute("DELETE FROM work WHERE scene_id=?", (scene,))
        changed = db.execute(
            "UPDATE scene_dispatch SET eligibility='gee',owner='gee',reason=? "
            "WHERE scene_id=? AND owner='mpc' AND eligibility='both'", (reason, scene)
        ).rowcount
        if changed != 1:
            raise RuntimeError("Scene ownership changed during MPC failover")
        db.execute("UPDATE scene SET state='pending',grid=NULL,error=NULL WHERE id=?", (scene,))
    return True


def handoff_mpc(db, scene):
    if move_404(db, scene):
        return "transferred_404_to_gee"
    if move_network(db, scene):
        return "transferred_network_to_gee"
    return None


def recover_mpc(db):
    """Drain eligible failures left by a previous process before building in-memory queues."""
    rows = db.execute(
        "SELECT s.id FROM scene s JOIN scene_dispatch d ON s.id=d.scene_id "
        "WHERE s.state IN ('waiting','review') AND d.owner='mpc' AND d.eligibility='both' "
        "AND s.product=d.gee_product ORDER BY s.id"
    ).fetchall()
    moved = []
    for (scene,) in rows:
        outcome = handoff_mpc(db, scene)
        if outcome:
            moved.append(scene)
            print(f"resume scene={scene} {outcome}", flush=True)
    return moved
