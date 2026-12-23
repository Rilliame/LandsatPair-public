"""One-time, offline staging of the 2026-12-13 outage from verified backups."""
from collections import Counter
from contextlib import closing
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
import sys

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "extraction"))
from asset_recovery import move_404
from core import digest, open_write, open_read, read_json, utcnow, writer_lock

RUN = ROOT / "runs/production_2023"
BACKUP = ROOT / "runs/production_2023_control/recovery_20261214_1119"
STAGED = BACKUP / "staged"
NETWORK = {"connection_failure", "gee_worker_error", "gee_project_paused", "gee_network"}


def require(test, detail):
    if not test:
        raise RuntimeError(str(detail))


def fingerprint(db, schema, table):
    # Identical bytes for all successful scene rows, cells and evidence.
    checksum = hashlib.sha256()
    col = "id" if table == "scene" else "scene_id"
    for row in db.execute(f"SELECT * FROM {schema}.{table} WHERE {col} IN "
                          f"(SELECT id FROM {schema}.scene WHERE state='complete') "
                          f"ORDER BY {col}" + (",band,operation,block_row,block_col" if table == "work" else "")):
        for value in row:
            part = value if isinstance(value, bytes) else repr(value).encode()
            checksum.update(len(part).to_bytes(8, "little"))
            checksum.update(part)
    return checksum.hexdigest()


def verify(db, original):
    db.execute("ATTACH DATABASE ? AS old", (original.as_uri()+"?mode=ro&immutable=1",))
    result = {}
    for table in ("scene", "scene_dispatch", "work", "scene_asset_version"):
        value = fingerprint(db, "old", table)
        require(fingerprint(db, "main", table) == value, ("completed changes", table))
        result[table] = value
    for table in ("pair", "attempt", "version_info", "provider_evidence"):
        # Tables never updated by recovery. Check cardinality and keys separately.
        require(db.execute(f"SELECT (SELECT count(*) FROM main.{table})=(SELECT count(*) FROM old.{table})").fetchone()[0], table)
    require(db.execute("SELECT count(*) FROM main.scene s JOIN old.scene o USING(id) "
                       "WHERE s.product<>o.product OR s.asset<>o.asset OR s.identity<>o.identity").fetchone()[0] == 0, "identity")
    require(db.execute("PRAGMA main.quick_check(1)").fetchone() == ("ok",), "SQLite integrity")
    require(not db.execute("PRAGMA main.foreign_key_check").fetchone(), "foreign keys")
    db.execute("DETACH DATABASE old")
    return result


def stage(path):
    tmp = STAGED / path.name
    require(not tmp.exists(), tmp)
    shutil.copy2(path, tmp)
    stats = Counter()
    with closing(open_write(tmp)) as db:
        work = db.execute(
            "SELECT s.id, d.owner,d.reason,d.eligibility, s.grid IS NOT NULL, s.product "
            "FROM scene s JOIN scene_dispatch d ON d.scene_id=s.id WHERE s.state='review' ORDER BY s.id"
        ).fetchall()
        db.execute("CREATE TABLE IF NOT EXISTS recovery_log (scene_id INTEGER PRIMARY KEY, "
                   "old_owner TEXT, old_reason TEXT, action TEXT, created_at TEXT)")
        db.execute("CREATE TABLE IF NOT EXISTS recovery_errors AS SELECT * FROM work WHERE 0")
        transfers = []
        timestamp = utcnow()
        with db:
            for scene, lane, reason, eligibility, partial, product in work:
                codes = {r[0] for r in db.execute("SELECT code FROM work WHERE scene_id=? "
                                                  "AND state IN ('review','unreadable','retry')", (scene,))}
                if codes == {"http_404"}:
                    require(product.startswith("LE07_") and reason == "same_product", product)
                    transfers.append(scene)
                    action = "transfer_404"
                else:
                    require(codes and codes <= NETWORK, (scene,codes))
                    db.execute("INSERT INTO recovery_errors SELECT * FROM work WHERE scene_id=? "
                               "AND state IN ('review','unreadable','retry')", (scene,))
                    if not partial and (reason == "gee_preflight_unavailable" or reason == "same_product"):
                        # Only empty jobs can return to a different owner without an explicit handoff.
                        require(not db.execute("SELECT 1 FROM work WHERE scene_id=? AND "
                                               "(state<>'review' OR cells IS NOT NULL OR grid IS NOT NULL)",
                                               (scene,)).fetchone(), (path,scene))
                        require(not db.execute("SELECT 1 FROM scene_asset_version WHERE scene_id=?",
                                               (scene,)).fetchone(), scene)
                        db.execute("DELETE FROM work WHERE scene_id=?", (scene,))
                        db.execute("DELETE FROM scene_dispatch WHERE scene_id=?", (scene,))
                        action = "reclassify"
                    else:
                        require(partial or eligibility == "gee", (scene,reason))
                        db.execute("UPDATE work SET state='retry',attempts=0,next_at=0,code=NULL,http_status=NULL "
                                   "WHERE scene_id=? AND state IN ('review','unreadable','retry')", (scene,))
                        action = "resume_partial" if partial else "resume_gee"
                    db.execute("UPDATE scene SET state='pending',error=NULL WHERE id=?", (scene,))
                stats[action] += 1
                db.execute("INSERT INTO recovery_log VALUES (?,?,?,?,?)", (scene,lane,reason,action,timestamp))
        for scene in transfers:
            require(move_404(db,scene), scene)
        require(not db.execute("SELECT 1 FROM scene WHERE state NOT IN ('pending','complete')").fetchone(), path)
        require(not db.execute("SELECT 1 FROM work WHERE state IN ('review','unreadable')").fetchone(), path)
        require(db.execute("SELECT count(*) FROM scene WHERE state='pending'").fetchone()[0] == len(work), path)
        result = verify(db,path)
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        print(path.name,dict(stats),"verified",flush=True)
    return dict(actions=dict(stats), complete_sha256=result, file_sha256=digest(tmp))


def main():
    require(not read_json(BACKUP.parent/"release.json")["enabled"], "maintenance guard")
    hashes = read_json(BACKUP/"hashes.json")
    STAGED.mkdir(exist_ok=True)
    summary = {}
    for name, sha in sorted(hashes.items()):
        path = BACKUP / "months" / name
        require(sha == digest(path), name)
        if name == "2023-01.sqlite":
            continue
        summary[name] = stage(path)
        (STAGED/(name+".json")).write_text(json.dumps(summary[name],indent=2),encoding="utf8")
    total = sum((Counter(row["actions"]) for row in summary.values()), Counter())
    print("staging totals",total,flush=True)
    require(sum(total.values()) == 38141 and total["transfer_404"] == 68 and total["resume_partial"] == 7, total)
    (STAGED/"summary.json").write_text(json.dumps(summary,indent=2),encoding="utf8")


if __name__ == "__main__":
    main()
