"""V3.2 recovery and independent provenance helpers."""
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
import json
import sqlite3
import uuid

import pyarrow as pa
import pyarrow.parquet as pq
import landsat_mpc_pipeline as mpc


def check_database(path, required_tables):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=30)) as db:
        if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
            raise RuntimeError(f"SQLite integrity check failed: {path}")
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if not set(required_tables) <= tables:
            raise RuntimeError(f"Snapshot tables missing: {path}")


def quarantine(path):
    """Preserve abandoned files instead of deleting or opening incomplete snapshots."""
    tag = uuid.uuid4().hex
    for suffix in ("", "-wal", "-shm", "-journal"):
        item = Path(str(path) + suffix)
        if item.exists():
            item.rename(item.with_name(item.name + ".abandoned-" + tag))


def recover_snapshot(source, target):
    """A completion marker precedes promotion; existing live snapshots are never rebuilt."""
    source, target = Path(source).resolve(), Path(target).resolve()
    temporary = target.with_suffix(".pending.sqlite")
    marker = target.with_suffix(".snapshot.json")
    required = ("tiles", "index_info") if target.name == "catalog.sqlite" else (
        "scene_grids", "scene_cells", "band_cache_grids", "band_cache_cells")
    expected = {"source": str(source), "target": str(target), "version": 1}
    if target.exists():
        if not marker.is_file():
            raise RuntimeError(f"Existing active cache lacks snapshot marker: {target}")
        info = json.loads(marker.read_text(encoding="utf-8"))
        if any(info.get(k) != v for k, v in expected.items()):
            raise ValueError("Snapshot origin differs.")
        # The active database changes as matching proceeds, so its initial hash is not
        # a valid resume checksum. Check SQLite integrity and required schema instead.
        check_database(target, required)
        if temporary.exists():
            quarantine(temporary)
        return
    if marker.exists():
        info = json.loads(marker.read_text(encoding="utf-8"))
        if any(info.get(k) != v for k, v in expected.items()):
            raise ValueError("Interrupted snapshot origin differs.")
        if temporary.is_file() and mpc.file_sha256(temporary) == info.get("initial_sha256"):
            try:
                check_database(temporary, required)
            except (RuntimeError, sqlite3.DatabaseError):
                pass
            else:
                temporary.rename(target)
                return
        quarantine(marker)
    if temporary.exists() or any(Path(str(temporary) + s).exists() for s in ("-wal", "-shm", "-journal")):
        quarantine(temporary)
    if not source.is_file():
        raise FileNotFoundError(source)
    with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True, timeout=30)) as src:
        with closing(sqlite3.connect(temporary)) as dest:
            src.backup(dest, pages=1024, sleep=0.05)
            dest.execute("PRAGMA journal_mode=DELETE")
    check_database(temporary, required)
    mpc.save_json(marker, {**expected, "initial_sha256": mpc.file_sha256(temporary),
                           "created_utc": datetime.now(timezone.utc).isoformat()})
    temporary.rename(target)


PROVENANCE_SCHEMA = pa.schema([
    ("source_file_no", pa.int64()), ("source_file", pa.string()),
    ("source_sha256", pa.string()), ("source_row", pa.int64()),
    ("record_id", pa.string()), ("batch", pa.string()), ("run_id", pa.string()),
    ("origin", pa.string())
])


def export_provenance(marker, migration, parts, stage):
    """One row for EVERY original input row, including rejected/duplicate records.
    Verify disjoint complete coverage against the original source files, not just counts.
    All temporary mapping state is disk-backed.
    """
    specs = marker["settings"]["science"]["source_files"]
    inherited = {str(Path(e["path"]).resolve()): e for e in migration["inherited"]}
    ranges = defaultdict(list)
    path = stage / "source_mapping.parquet"
    total = 0
    db_path = stage / "provenance_work.sqlite"
    with closing(sqlite3.connect(db_path)) as db:
        db.execute("CREATE TABLE refs (file_no INTEGER, row_no INTEGER, record_id TEXT, "
                   "batch TEXT NOT NULL, run_id TEXT NOT NULL, PRIMARY KEY(file_no,row_no)) WITHOUT ROWID")
        for part, _ in parts:
            manifest = json.loads((part / "run_manifest.json").read_text(encoding="utf-8"))
            locator = manifest["source"]
            old = inherited.get(str(part.resolve()))
            if old is not None:
                f, first, count = old["file_no"], old["first_row"], old["input_rows"]
                if not 1 <= f <= len(specs) or count < 1 or first < 1 or first + count - 1 > specs[f-1]["rows"]:
                    raise ValueError("Inherited source range invalid.")
                if locator != {**{k: specs[f-1][k] for k in ("file","sha256","rows")},
                               "first_row": first, "input_rows": count}:
                    raise ValueError("Inherited locator differs from source specification.")
                ranges[f].append((first, first + count, part.name, manifest["run_id"]))
            else:
                refs = locator["original_refs"]
                if len(refs) != locator["input_rows"]:
                    raise ValueError("Virtual locator length mismatch.")
                with db:
                    for f, row, record in refs:
                        if not 1 <= f <= len(specs) or not 1 <= row <= specs[f-1]["rows"]:
                            raise ValueError("Virtual source row out of range.")
                        db.execute("INSERT INTO refs VALUES (?,?,?,?,?)",
                                   (f,row,record,part.name,manifest["run_id"]))
        with pq.ParquetWriter(path, PROVENANCE_SCHEMA, compression="zstd") as writer:
            for f, spec in enumerate(specs, 1):
                source = Path(spec["path"])
                if mpc.file_sha256(source) != spec["sha256"]:
                    raise ValueError(f"Original source changed: {source}")
                spans = sorted(ranges[f])
                for a,b in zip(spans,spans[1:]):
                    if a[1] > b[0]:
                        raise ValueError("Inherited source ranges overlap.")
                old_index = 0
                with closing(db.execute("SELECT row_no,record_id,batch,run_id FROM refs "
                                        "WHERE file_no=? ORDER BY row_no", (f,))) as cursor:
                    next_ref = next(cursor, None)
                    row_no = 0
                    with closing(pq.ParquetFile(source)) as pf:
                        for batch in pf.iter_batches(batch_size=32768, columns=["record_id"]):
                            output = []
                            for record in batch.column(0).to_pylist():
                                row_no += 1
                                record = record if isinstance(record,str) else None
                                while old_index < len(spans) and spans[old_index][1] <= row_no:
                                    old_index += 1
                                span = spans[old_index] if old_index < len(spans) else None
                                in_old = span is not None and span[0] <= row_no < span[1]
                                in_new = next_ref is not None and next_ref[0] == row_no
                                if in_old == in_new:
                                    raise ValueError(f"Missing/overlapping coverage: {source}:{row_no}")
                                if in_old:
                                    batch_name, run_id, origin = span[2], span[3], "inherited"
                                else:
                                    if next_ref[1] != record:
                                        raise ValueError(f"Source record ID differs: {source}:{row_no}")
                                    batch_name, run_id, origin = next_ref[2], next_ref[3], "virtual"
                                    next_ref = next(cursor,None)
                                output.append({"source_file_no":f,"source_file":str(source),
                                    "source_sha256":spec["sha256"],"source_row":row_no,"record_id":record,
                                    "batch":batch_name,"run_id":run_id,"origin":origin})
                            writer.write_table(pa.Table.from_pylist(output,schema=PROVENANCE_SCHEMA))
                    if row_no != spec["rows"] or next_ref is not None:
                        raise ValueError(f"Source row count differs: {source}")
                if mpc.file_sha256(source) != spec["sha256"]:
                    raise ValueError(f"Original source changed during export: {source}")
                total += row_no
    db_path.unlink()
    with closing(pq.ParquetFile(path)) as check:
        if check.metadata.num_rows != total or not check.schema_arrow.equals(PROVENANCE_SCHEMA):
            raise RuntimeError("Provenance output failed verification.")
    return {"rows":total,"sha256":mpc.file_sha256(path)}
