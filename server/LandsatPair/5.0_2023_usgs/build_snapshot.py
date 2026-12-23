"""Build a reproducible 2023 Collection 2 L2 index from both official USGS dumps."""
from pathlib import Path
import hashlib
import json
import sqlite3
import re

import pyarrow.compute as pc
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parent / "runs/usgs_snapshot"
COLUMNS = ["Landsat Product Identifier L2", "Landsat Scene Identifier",
           "Processing Software Version", "Start Time", "Stop Time"]
FORMAT = re.compile(r"(LC08|LC09|LE07)_L2S[PR]_\d{6}_2023\d{4}_\d{8}_02_T[12]")


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    target = ROOT / "products.sqlite"
    if target.exists() or (ROOT / "snapshot.json").exists():
        raise FileExistsError("Never replace a frozen USGS snapshot")
    db = sqlite3.connect(target.with_suffix(".partial"))
    db.execute("CREATE TABLE products (scene TEXT, product TEXT PRIMARY KEY, physical TEXT, software TEXT, start TEXT, stop TEXT)")
    sources = []
    for sensor in ("OT", "ETM"):
        name = f"LANDSAT_{sensor}_C2_L2"
        header = json.loads((ROOT / (name + ".json")).read_text(encoding="utf8"))
        path = ROOT / (name + ".parquet")
        if header["file"] != path.name or sha(path) != header["sha256"]:
            raise ValueError("USGS checksum mismatch")
        sources.append(header)
        for batch in pq.ParquetFile(path).iter_batches(columns=COLUMNS):
            ids = batch.column(COLUMNS[0])
            selected = batch.filter(pc.equal(pc.utf8_slice_codeunits(ids, 17, 21), "2023"))
            rows = []
            for row in selected.to_pylist():
                p, physical, software, start, stop = (row[name] for name in COLUMNS)
                if not FORMAT.fullmatch(p):
                    raise ValueError(p)
                rows.append((p[:4] + p[10:25], p, physical, software, start, stop))
            db.executemany("INSERT INTO products VALUES (?,?,?,?,?,?)", rows)
        db.commit()
    db.execute("CREATE INDEX by_scene ON products(scene)")
    count, distinct = db.execute("SELECT count(*),count(DISTINCT scene) FROM products").fetchone()
    print("Products, scenes:", count, distinct, flush=True)
    print(db.execute("SELECT scene,group_concat(product) FROM products GROUP BY scene HAVING count(*)>1 LIMIT 4").fetchall())
    if db.execute("PRAGMA quick_check").fetchone() != ("ok",) or count == 0:
        raise ValueError("Invalid snapshot")
    db.close()
    target.with_suffix(".partial").rename(target)
    metadata = dict(sources=sources, count=count, scenes=distinct, sha256=sha(target),
                    catalog_snapshot_date=max(s["retrieved"][:10] for s in sources))
    (ROOT / "snapshot.json").write_text(json.dumps(metadata, indent=2), encoding="utf8")


if __name__ == "__main__":
    main()
