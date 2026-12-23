"""Disk-backed deterministic record scheduling; original Parquet files are never rewritten."""
from collections import OrderedDict, defaultdict
from contextlib import closing
from hashlib import sha256
from pathlib import Path
import json
import math
import sqlite3

import pyarrow as pa
import pyarrow.parquet as pq
import landsat_mpc_pipeline as mpc
import landsat_mpc_optimized as v2

VERSION = 1
SCHEDULE_COLUMNS = ("record_id", "longitude", "latitude", "date_label",
                    "sample_timestamp_utc", "date_precision", "coordinate_crs", "sample_phase")


def digest(value):
    return sha256(mpc.json_text(value).encode("utf-8")).hexdigest()


def old_batches(previous, planned, active_settings, batch_size):
    """Freeze only checksum-verified, atomically published V2 batches."""
    if not previous.exists():
        return [], {}
    marker = json.loads((previous / "run.json").read_text(encoding="utf-8"))
    expected = dict(active_settings)
    old = dict(marker["settings"])
    old.pop("index", None)
    expected.pop("index", None)
    if old != expected:
        raise ValueError("V2 source or science settings differ; refuse migration.")
    inherited, covered = [], defaultdict(set)
    for path in sorted((previous / "batches").glob("batch_*")):
        if not path.is_dir():
            continue
        manifest = v2.verify_optimized_batch(path, marker["run_id"])
        locator = manifest["source"]
        parts = path.name.split("_")
        if len(parts) != 3 or parts[0] != "batch":
            raise ValueError(f"Unexpected old batch name: {path}")
        file_no, number = map(int, parts[1:])
        if not 1 <= file_no <= len(planned) or number < 1:
            raise ValueError(f"Unexpected old batch locator: {path}")
        source, detail = planned[file_no - 1]
        first = (number - 1) * batch_size + 1
        count = min(batch_size, detail["rows"] - first + 1)
        if count <= 0 or locator != {**detail, "first_row": first, "input_rows": count}:
            raise ValueError(f"Old batch source locator differs: {path}")
        if number in covered[file_no]:
            raise ValueError(f"Duplicate old batch: {path}")
        covered[file_no].add(number)
        inherited.append({"path": str(path), "run_id": marker["run_id"],
                          "manifest_sha256": mpc.file_sha256(path / "run_manifest.json"),
                          "file_no": file_no, "first_row": first, "input_rows": count,
                          "rows": manifest["rows"]})
    return inherited, dict(covered)


def verify_inherited(entries):
    for entry in entries:
        path = Path(entry["path"])
        if mpc.file_sha256(path / "run_manifest.json") != entry["manifest_sha256"]:
            raise ValueError(f"Inherited manifest changed: {path}")
        v2.verify_optimized_batch(path, entry["run_id"])


def sort_key(row, tile_degrees, time_days):
    start = row["search_start_utc"]
    if start is None:
        return (1, 0, 0, 0, 0, 0, 0)
    lon, lat = row["longitude"], row["latitude"]
    x = min(math.floor((lon + 180) / tile_degrees), math.ceil(360 / tile_degrees) - 1)
    y = min(math.floor((lat + 90) / tile_degrees), math.ceil(180 / tile_degrees) - 1)
    day = (start.date().toordinal() + row["search_end_utc_exclusive"].date().toordinal()) // 2
    # Nearby dates first within a coarse spatial tile; finer cells improve COG locality.
    return (0, x, y, day // time_days, math.floor((lon + 180) * 20),
            math.floor((lat + 90) * 20), day)


def build_schedule(db, planned, accepted, duplicates, covered, args, signature):
    db.executescript("""
        CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS done_files (file_no INTEGER PRIMARY KEY, rows INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS refs (
          file_no INTEGER NOT NULL, row_no INTEGER NOT NULL, record_id TEXT,
          invalid INTEGER NOT NULL, tile_x INTEGER NOT NULL, tile_y INTEGER NOT NULL,
          time_bin INTEGER NOT NULL, fine_x INTEGER NOT NULL, fine_y INTEGER NOT NULL,
          day INTEGER NOT NULL, PRIMARY KEY(file_no,row_no)
        ) WITHOUT ROWID;
    """)
    saved = db.execute("SELECT value FROM meta WHERE key='signature'").fetchone()
    if saved and saved[0] != signature:
        raise ValueError("Schedule identity changed. Use another output directory.")
    if not saved:
        with db:
            db.execute("INSERT INTO meta VALUES ('signature',?)", (signature,))
    allowed = {p for p, _ in accepted}
    if allowed != {p for p, _ in planned}:
        raise ValueError("Input scan excluded files. Resolve before building V3 schedule.")
    for file_no, (path, detail) in enumerate(planned, 1):
        if db.execute("SELECT 1 FROM done_files WHERE file_no=?", (file_no,)).fetchone():
            continue
        with closing(pq.ParquetFile(path)) as source:
            columns = [c for c in SCHEDULE_COLUMNS if c in source.schema_arrow.names]
            first, count = 1, 0
            # A file is atomic: no partially indexed file can survive an interruption.
            with db:
                for batch in source.iter_batches(batch_size=args.batch_size, columns=columns):
                    table = pa.Table.from_batches([batch])
                    number = (first - 1) // args.batch_size + 1
                    if number not in covered.get(file_no, set()):
                        rows = mpc.prepare_observations(table, args.search_days, duplicates)
                        entries = []
                        for offset, row in enumerate(rows):
                            record = row["record_id"]
                            entries.append((file_no, first + offset,
                                            record if isinstance(record, str) else None,
                                            *sort_key(row, args.tile_degrees, args.time_days)))
                        db.executemany("INSERT INTO refs VALUES (?,?,?,?,?,?,?,?,?,?)", entries)
                        count += len(entries)
                    first += table.num_rows
                if first - 1 != detail["rows"]:
                    raise ValueError(f"Source row count changed: {path}")
                expected = detail["rows"] - sum(
                    min(args.batch_size, detail["rows"] - (n - 1) * args.batch_size)
                    for n in covered.get(file_no, set()))
                if count != expected:
                    raise ValueError(f"Unexpected remaining row count: {path}")
                db.execute("INSERT INTO done_files VALUES (?,?)", (file_no, count))
        if file_no == 1 or file_no % 25 == 0 or file_no == len(planned):
            mpc.progress("V3 schedule", f"Indexed source {file_no}/{len(planned)}")
    with db:
        db.execute("CREATE INDEX IF NOT EXISTS schedule_order ON refs "
                   "(invalid,tile_x,tile_y,time_bin,fine_x,fine_y,day,file_no,row_no)")
        count = db.execute("SELECT count(*) FROM refs").fetchone()[0]
        if count != db.execute("SELECT coalesce(sum(rows),0) FROM done_files").fetchone()[0]:
            raise RuntimeError("Schedule row count mismatch.")
        db.execute("INSERT OR REPLACE INTO meta VALUES ('complete',?)", (str(count),))
    return count


def batches(db, batch_size):
    cursor = db.execute("SELECT file_no,row_no,record_id FROM refs ORDER BY "
                        "invalid,tile_x,tile_y,time_bin,fine_x,fine_y,day,file_no,row_no")
    number = 0
    while refs := cursor.fetchmany(batch_size):
        number += 1
        # The source list remains in the manifest; it is the authoritative original-row mapping.
        locator = {"file": "virtual", "first_row": 1, "input_rows": len(refs),
                   "refs_sha256": digest(refs), "original_refs": refs}
        yield f"batch_{number:09d}", refs, locator


class SourceReader:
    """Bounded whole-file Arrow LRU; gather by source then restore schedule order."""
    def __init__(self, planned, cache_mb):
        self.planned = planned
        self.budget = cache_mb * 1024 * 1024
        self.tables = OrderedDict()
        self.bytes = 0

    def load(self, file_no):
        if file_no in self.tables:
            self.tables.move_to_end(file_no)
            return self.tables[file_no]
        path, detail = self.planned[file_no - 1]
        table = pq.read_table(path)
        if table.num_rows != detail["rows"]:
            raise ValueError(f"Source row count changed: {path}")
        while self.tables and self.bytes + table.nbytes > self.budget:
            _, old = self.tables.popitem(last=False)
            self.bytes -= old.nbytes
        if table.nbytes <= self.budget:
            self.tables[file_no] = table
            self.bytes += table.nbytes
        return table

    def gather(self, refs):
        groups = defaultdict(list)
        for position, (file_no, row_no, record_id) in enumerate(refs):
            groups[file_no].append((position, row_no, record_id))
        chunks, positions = [], []
        for file_no, group in groups.items():
            table = self.load(file_no).take(pa.array([r - 1 for _, r, _ in group], type=pa.int64()))
            ids = table["record_id"].to_pylist()
            if any((value if isinstance(value, str) else None) != expected
                   for value, (_, _, expected) in zip(ids, group, strict=True)):
                raise ValueError("Source record ID mismatch.")
            chunks.append(table)
            positions.extend(p for p, _, _ in group)
        combined = pa.concat_tables(chunks)
        inverse = [0] * len(refs)
        for index, position in enumerate(positions):
            inverse[position] = index
        return combined.take(pa.array(inverse, type=pa.int64()))


def plan_virtual(table, refs, args, index, duplicates, target, locator, run_id, planned):
    batch = v2.plan(table, args, index, duplicates, target, locator, run_id, None)
    if batch.anomalies is not None:
        # V2 generates contiguous virtual row numbers; restore real file and row for anomalies.
        anomalies = batch.anomalies
        source_refs = [refs[n - 1] for n in anomalies["input_row"].to_pylist()]
        for name, values, dtype in (
            ("input_file", [planned[f - 1][0].name for f, _, _ in source_refs], mpc.TEXT),
            ("input_row", [r for _, r, _ in source_refs], mpc.INT),
        ):
            i = anomalies.schema.get_field_index(name)
            anomalies = anomalies.set_column(i, name, pa.array(values, type=dtype))
        batch.anomalies = anomalies
    batch.manifest["extractor"] = "mpc_v3"
    return batch
