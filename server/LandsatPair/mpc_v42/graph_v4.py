"""V4 global candidate graph. No raster reads in this module."""
from collections import defaultdict
from contextlib import closing
from datetime import datetime
from pathlib import Path
import shutil
from time import perf_counter
import json
import sqlite3
import zlib

import pyarrow as pa
import pyarrow.parquet as pq
import landsat_mpc_pipeline as mpc
import landsat_mpc_optimized as v2
import landsat_mpc_scene_reuse as reuse
from schedule_v3 import SourceReader, batches, digest, plan_virtual
from reliability_v41 import progress_plan
from storage_v42 import configure,writer_settings,GRAPH_SCHEMA,id_pack,pack_relation,pack_raw,pack_scene,codec_manifest,decode,require_space

# Per-pair fields must not be folded into the shared scene descriptor.
PAIR_FIELDS = {"pair_id", "record_id", "product_pair_id", "other_versions",
               "time_basis", "time_diff_hours", "abs_time_diff_hours",
               "earliest_possible_delta_hours", "latest_possible_delta_hours"}
POST_FIELDS = {"grid_crs", "grid_transform", "bands", "unaligned_bands"}
QUEUES = ("ph_alk", "other_only")


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def encode(value):
    return zlib.compress(json.dumps(value, ensure_ascii=False, sort_keys=True,
                                    separators=(",", ":"), default=lambda v: v.isoformat()).encode(), 3)


def pack_table(table):
    if table is None:
        return None
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema, options=pa.ipc.IpcWriteOptions(compression="zstd")) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()


def unpack_table(blob):
    if blob is None:
        return None
    with pa.ipc.open_stream(pa.py_buffer(blob)) as reader:
        return reader.read_all()


def open_graph(path, readonly=False):
    db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=30) if readonly else sqlite3.connect(path, timeout=30)
    configure(db)
    version=db.execute("PRAGMA user_version").fetchone()[0]
    if version!=42 and (readonly or db.execute("SELECT 1 FROM sqlite_master WHERE type='table' LIMIT 1").fetchone()):
        db.close();raise ValueError("Not a V4.2 compact graph")
    if version==42:
        saved=db.execute("SELECT value FROM meta WHERE key='storage_codec'").fetchone()
        if not saved or json.loads(saved[0])!=codec_manifest():
            db.close();raise ValueError("V4.2 storage codec identity differs")
    if readonly:
        db.execute("PRAGMA query_only=ON")
        return db
    writer_settings(db)
    if version==42:return db
    try:
        db.executescript("""BEGIN IMMEDIATE;
      CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY,value TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS batches (
        batch_id INTEGER PRIMARY KEY, queue TEXT NOT NULL, name TEXT NOT NULL,
        locator BLOB NOT NULL, source_refs BLOB, observations BLOB NOT NULL, anomalies BLOB,
        input_rows INTEGER NOT NULL, pair_count INTEGER NOT NULL,
        UNIQUE(queue,name));
    """+GRAPH_SCHEMA)
        db.execute("INSERT INTO meta VALUES (?,?)",("storage_codec",mpc.json_text(codec_manifest())))
        db.execute("PRAGMA user_version=42")
        db.commit()
    except BaseException:
        db.close()
        raise
    return db


def set_meta(db, key, value):
    db.execute("INSERT INTO meta VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
               (key, mpc.json_text(value)))


def get_meta(db, key):
    row = db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
    return json.loads(row[0]) if row else None


def insert_equal(db, table, key, payload):
    # Only internal constant table names are passed here.
    column = "descriptor" if table == "scenes" else "grid"
    old = db.execute(f"SELECT {column} FROM {table} WHERE scene_key=?", (key,)).fetchone()
    if old is None:
        db.execute(f"INSERT INTO {table}(scene_key,{column}) VALUES (?,?)", (key, pack_scene(payload) if table=="scenes" else encode(payload)))
    elif decode(old[0]) != decode(encode(payload)):
        raise ValueError(f"Conflicting scene identity or grid: {key}")


def scene_descriptor(pair, assets):
    static = {k: v for k, v in pair.items() if k not in PAIR_FIELDS | POST_FIELDS}
    return {"pair": static, "assets": assets,
            "initial_bands": pair["bands"], "initial_grid_crs": pair["grid_crs"],
            "initial_grid_transform": pair["grid_transform"]}


def recover_pair(descriptor, relation):
    p = dict(descriptor["pair"], **relation)
    p["acquisition_utc"] = datetime.fromisoformat(p["acquisition_utc"])
    p.update(grid_crs=descriptor["initial_grid_crs"], grid_transform=descriptor["initial_grid_transform"],
             bands=descriptor["initial_bands"], unaligned_bands=[])
    return p


def history_inventory(root, queue, specs, science):
    """Freeze existing V2 and V3.2 published results. No production files are altered."""
    old = root / ("mpc_hourly_ph_alk_v2" if queue == "ph_alk" else "mpc_hourly_other_v2")
    v32 = root / "mpc_v3" / "data_v32" / queue
    history = {}
    old_rows = []
    for base, is_virtual in ((old, False), (v32, True)):
        if not (base / "run.json").exists():
            continue
        marker = read_json(base / "run.json")
        old_science = marker["settings"]["science"] if is_virtual else marker["settings"]
        for k, v in science.items():
            if k not in {"index", "source_files"} and old_science.get(k) != v:
                raise ValueError(f"Previous science settings differ: {base}/{k}")
        if old_science["source_files"] != specs:
            raise ValueError(f"Previous inputs differ: {base}")
        for path in sorted((base / "batches").glob("batch_*")):
            if not path.is_dir():
                continue
            m = v2.verify_optimized_batch(path, marker["run_id"])
            if path.name in history:
                raise ValueError("Historical batch identity collision.")
            history[path.name] = {"path": str(path), "run_id": marker["run_id"],
                                  "manifest_sha256": mpc.file_sha256(path / "run_manifest.json"),
                                  "source": m["source"], "pairs": m["rows"]["candidate_scenes"]}
            if not is_virtual:
                old_rows.append(path.name)
    ledger = root / ("mpc_hourly_ph_alk" if queue == "ph_alk" else "mpc_hourly_other") / "failed_scenes.jsonl"
    legacy = None
    if ledger.is_file():
        legacy = {"path": str(ledger), "sha256": mpc.file_sha256(ledger)}
    schedule = None
    if (v32 / "schedule.sqlite").is_file() and (v32 / "migration.json").is_file():
        marker = read_json(v32 / "run.json")
        migration = read_json(v32 / "migration.json")
        if marker["settings"]["migration_sha256"] != digest(migration):
            raise ValueError("V3.2 migration identity mismatch.")
        inherited = migration["inherited"]
        if {Path(e["path"]).name for e in inherited} != set(old_rows):
            raise ValueError("V3.2 inherited batch inventory differs from V2.")
        for e in inherited:
            if history[Path(e["path"]).name]["manifest_sha256"] != e["manifest_sha256"]:
                raise ValueError("Inherited manifest changed.")
        path = v32 / "schedule.sqlite"
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=30)) as db:
            values = dict(db.execute("SELECT key,value FROM meta"))
            if values.get("complete") is not None:
                expected = sum(x["rows"] for x in specs) - sum(e["input_rows"] for e in inherited)
                if (values["signature"] != digest(marker["settings"]) or int(values["complete"]) != expected
                        or db.execute("SELECT count(*),sum(rows) FROM done_files").fetchone()
                        != (len(specs),expected)):
                    raise ValueError("V3.2 completed schedule identity/coverage mismatch.")
                spans=defaultdict(list)
                for entry in inherited:
                    f,first,count=entry["file_no"],entry["first_row"],entry["input_rows"]
                    if not 1<=f<=len(specs) or count<1 or first<1 or first+count-1>specs[f-1]["rows"]:
                        raise ValueError("Invalid inherited source interval.")
                    spans[f].append((first,first+count))
                actual={f:(n,lo,hi) for f,n,lo,hi in db.execute(
                    "SELECT file_no,count(*),min(row_no),max(row_no) FROM refs GROUP BY file_no")}
                if set(actual)-set(range(1,len(specs)+1)):
                    raise ValueError("Unexpected inherited schedule source.")
                for f,spec in enumerate(specs,1):
                    ranges=sorted(spans[f])
                    if any(a[1]>b[0] for a,b in zip(ranges,ranges[1:])):
                        raise ValueError("Overlapping inherited source ranges.")
                    count=spec["rows"]-sum(hi-lo for lo,hi in ranges)
                    n,lo,hi=actual.get(f,(0,None,None))
                    if n!=count or (n and not 1<=lo<=hi<=spec["rows"]):
                        raise ValueError("Inherited schedule coverage differs from original source.")
                    for lo,hi in ranges:
                        if db.execute("SELECT 1 FROM refs WHERE file_no=? AND row_no>=? AND row_no<? LIMIT 1",(f,lo,hi)).fetchone():
                            raise ValueError("Inherited schedule overlaps a published batch.")
                schedule = {"path": str(path), "signature":values["signature"], "rows":expected,
                            "inherited":inherited}
    if any(name not in old_rows for name in history) and schedule is None:
        raise RuntimeError("Published V3.2 batches require their completed source schedule.")
    return {"history":history, "schedule":schedule, "legacy_failure_ledger":legacy}


def input_batches(planned, args, inventory):
    """Reuse V3.2's existing virtual schedule, or fall back to original contiguous batches."""
    old = inventory["history"]
    schedule = inventory["schedule"]
    reader = SourceReader(planned, args.input_cache_mb)
    if schedule:
        # V2 completed rows are intentionally re-planned against the inherited catalog,
        # so legacy missing candidate pairs are not silently excluded.
        for entry in schedule["inherited"]:
            f, first, count = entry["file_no"], entry["first_row"], entry["input_rows"]
            name = Path(entry["path"]).name
            locator = old[name]["source"]
            yield name, locator, lambda f=f,first=first,count=count: reader.load(f).slice(first-1,count), None
        path = Path(schedule["path"])
        with closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=30)) as db:
            values = dict(db.execute("SELECT key,value FROM meta"))
            if values.get("signature") != schedule["signature"] or int(values.get("complete",-1)) != schedule["rows"]:
                raise ValueError("Inherited schedule changed.")
            for name, refs, locator in batches(db,args.batch_size):
                locator["original_refs"] = [list(r) for r in refs]
                yield name, locator, lambda refs=refs:reader.gather(refs), refs
    else:
        remaining=inventory.get("pilot_rows")
        for f,(path,detail) in enumerate(planned,1):
            for first in range(1,detail["rows"]+1,args.batch_size):
                if remaining==0:
                    return
                count=min(args.batch_size,detail["rows"]-first+1)
                if remaining is not None:
                    count=min(count,remaining)
                    remaining-=count
                name=f"batch_{f:06d}_{(first-1)//args.batch_size+1:06d}"
                locator={**detail,"first_row":first,"input_rows":count}
                yield name,locator,lambda f=f,first=first,count=count:reader.load(f).slice(first-1,count),None


def inherit_values(db, batch, history, pair_keys):
    if history is None:
        return
    path = Path(history["path"])
    if mpc.file_sha256(path / "run_manifest.json") != history["manifest_sha256"]:
        raise ValueError(f"Historical manifest changed: {path}")
    manifest = v2.verify_optimized_batch(path,history["run_id"])
    if manifest["source"] != batch.manifest["source"]:
        raise ValueError(f"Historical locator differs: {path}")
    old_pairs = pq.read_table(path / "candidate_scenes.parquet").to_pylist()
    new_pairs = {p["pair_id"]:p for p in batch.pairs}
    if len({p["pair_id"] for p in old_pairs}) != len(old_pairs):
        raise ValueError("Duplicate historical pair ID.")
    identity = ("record_id","asset_id","product_id","product_generated",
                "processing_version","image_properties_json","acquisition_utc")
    for p in old_pairs:
        fresh = new_pairs.get(p["pair_id"])
        if fresh is None or any(p[k] != fresh[k] for k in identity):
            raise ValueError(f"Historical product no longer resolves identically: {p['pair_id']}")
        if p["grid_crs"] is not None and p["grid_transform"] is not None:
            insert_equal(db,"prior_grids",pair_keys[p["pair_id"]],
                         {"crs":p["grid_crs"],"transform":p["grid_transform"]})
    # Only non-null original DN/QA are conclusive. Null in old outputs may be a
    # failed read, a genuine mask, or absent band; never mark it successful here.
    old_ids={p["pair_id"] for p in old_pairs}
    scene_ids={key:db.execute("SELECT scene_id FROM scenes WHERE scene_key=?",(key,)).fetchone()[0]
               for key in set(pair_keys.values())}
    columns=["pair_id","row","col",*v2.RAW_COLUMNS.values()]
    with closing(pq.ParquetFile(path/"native_pixels.parquet")) as pf:
        for arrow in pf.iter_batches(batch_size=8192,columns=columns):
            for row in arrow.to_pylist():
                if row["pair_id"] not in old_ids:
                    raise ValueError("Historical pixel lacks candidate pair.")
                if row["row"] is None or row["col"] is None:
                    continue
                raw={b:row[c] for b,c in v2.RAW_COLUMNS.items() if row[c] is not None}
                if not raw:
                    continue
                key=(scene_ids[pair_keys[row["pair_id"]]],row["row"],row["col"])
                stored=db.execute("SELECT raw FROM prior_pixel_data WHERE scene_id=? AND row=? AND col=?",key).fetchone()
                merged=decode(stored[0]) if stored else {}
                for band,value in raw.items():
                    if merged.setdefault(band,value)!=value:
                        raise ValueError(f"Historical DN conflict: {key}/{band}")
                db.execute("INSERT OR REPLACE INTO prior_pixel_data VALUES (?,?,?,?)",(*key,pack_raw(merged)))


def commit_batch(db, queue, name, locator, batch, history, source_refs=None):
    """Commit candidate graph and original observation payload together."""
    refs=locator.get("original_refs") if source_refs is None else source_refs
    if refs is None or len(refs)!=locator["input_rows"]:
        raise ValueError("Full original input row mapping is required.")
    observations=mpc.observations_with_status(batch.table,batch.records)
    record_by_id={r["record_id"]:r for r in batch.records}
    pair_keys={}
    asset_keys={}
    request_keys={}
    with db:
        batch_id=db.execute("INSERT INTO batches(queue,name,locator,source_refs,observations,anomalies,input_rows,pair_count) VALUES (?,?,?,?,?,?,?,?)",
            (queue,name,encode(locator),encode(source_refs) if source_refs is not None else None,
             pack_table(observations),pack_table(batch.anomalies),locator["input_rows"],len(batch.pairs))).lastrowid
        for pair in batch.pairs:
            asset=pair["asset_id"]
            if asset not in asset_keys:
                assets=batch.assets[asset]
                key=reuse.scene_key(pair,assets)
                descriptor=scene_descriptor(pair,assets)
                insert_equal(db,"scenes",key,descriptor)
                scene_id=db.execute("SELECT scene_id FROM scenes WHERE scene_key=?",(key,)).fetchone()[0]
                asset_keys[asset]=(key,scene_id)
            key,scene_id=asset_keys[asset]
            if pair["pair_id"] in pair_keys:
                raise ValueError("Duplicate candidate pair within batch.")
            pair_keys[pair["pair_id"]]=key
            rid=pair["record_id"]
            if rid not in request_keys:
                row=record_by_id[rid]
                request_keys[rid]=db.execute("INSERT INTO requests(record_key,lon,lat) VALUES (?,?,?)",
                    (id_pack(rid),row["longitude"],row["latitude"])).lastrowid
            relation={k:pair[k] for k in PAIR_FIELDS if k not in {"pair_id","record_id"}}
            db.execute("INSERT INTO pair_data VALUES (?,?,?,?,?)",
                (id_pack(pair["pair_id"]),batch_id,scene_id,request_keys[rid],pack_relation(relation)))
        inherit_values(db,batch,history,pair_keys)


def plan_queue(db, queue, planned, duplicates, args, catalog, inventory, run_id, max_batches=None):
    fresh=0
    seen=set()
    started=perf_counter()
    expected_rows=sum(d["rows"] for _,d in planned)
    if inventory.get("pilot_rows") is not None:expected_rows=min(expected_rows,inventory["pilot_rows"])
    initial_rows=db.execute("SELECT coalesce(sum(input_rows),0) FROM batches WHERE queue=?",(queue,)).fetchone()[0]
    new_rows=new_pairs=0
    initial_graph_bytes=db.execute("PRAGMA page_count").fetchone()[0]*db.execute("PRAGMA page_size").fetchone()[0]
    ledger=inventory.get("legacy_failure_ledger")
    file_numbers={detail["file"]:f for f,(_,detail) in enumerate(planned,1)}
    if ledger and mpc.file_sha256(Path(ledger["path"]))!=ledger["sha256"]:
        raise ValueError("Historical failure ledger changed.")
    for name,locator,load,refs in input_batches(planned,args,inventory):
        seen.add(name)
        old=db.execute("SELECT locator FROM batches WHERE queue=? AND name=?",(queue,name)).fetchone()
        if old:
            if decode(old[0]) != locator:
                raise ValueError(f"Committed plan locator changed: {queue}/{name}")
            continue
        if max_batches is not None and fresh>=max_batches:
            progress_plan(db,args,queue,expected_rows,initial_rows,new_rows,new_pairs,started,initial_graph_bytes)
            return False,fresh
        if shutil.disk_usage(args.output).free < getattr(args,"min_free_gib",0)*1024**3:
            raise OSError("Free disk below V4 planning reserve.")
        table=load()
        if table.num_rows!=locator["input_rows"]:
            raise ValueError("Source gather row count mismatch.")
        target=args.output/"plan"/queue/name  # v2.plan uses name only; does not publish.
        batch=(plan_virtual(table,refs,args,catalog,duplicates,target,locator,run_id,planned)
               if refs is not None else v2.plan(table,args,catalog,duplicates,target,locator,run_id,None))
        source_refs=None
        if refs is None:
            file_no=file_numbers[locator["file"]]
            source_refs=[[file_no,locator["first_row"]+i,r if isinstance(r,str) else None]
                         for i,r in enumerate(table["record_id"].to_pylist())]
        # Include conservative room for a batch and its WAL, beyond the guard.
        require_space(args.output,getattr(args,"min_free_gib",0),
                      4*1024**2+len(batch.pairs)*(2048+args.size**2*256))
        commit_batch(db,queue,name,locator,batch,inventory["history"].get(name),source_refs)
        fresh+=1;new_rows+=locator["input_rows"];new_pairs+=len(batch.pairs)
        if fresh==1 or fresh%getattr(args,"progress_batches",25)==0:
            progress_plan(db,args,queue,expected_rows,initial_rows,new_rows,new_pairs,started,initial_graph_bytes)
    saved={r[0] for r in db.execute("SELECT name FROM batches WHERE queue=?",(queue,))}
    count=db.execute("SELECT coalesce(sum(input_rows),0) FROM batches WHERE queue=?",(queue,)).fetchone()[0]
    expected=sum(d["rows"] for _,d in planned)
    if inventory.get("pilot_rows") is not None:
        expected=min(expected,inventory["pilot_rows"])
    if saved!=seen or count!=expected or not set(inventory["history"])<=saved:
        raise RuntimeError("Global candidate discovery coverage mismatch.")
    if ledger:
        path=Path(ledger["path"])
        old_marker=read_json(path.parent/"run.json")
        with path.open(encoding="utf-8") as lines:
            for line in lines:
                issue=json.loads(line)
                if issue["run_id"]!=old_marker["run_id"]:
                    raise ValueError("Legacy failure ledger run mismatch.")
                for pair in issue["pairs"]:
                    found=db.execute("SELECT id_text(r.record_key),s.scene_key,b.queue FROM pair_data p "
                                     "JOIN batches b USING(batch_id) JOIN scenes s USING(scene_id) "
                                     "JOIN requests r USING(request_id) WHERE p.pair_key=?",(id_pack(pair["pair_id"]),)).fetchone()
                    if found!=(pair["record_id"],issue["scene_key"],queue):
                        raise ValueError(f"Historical failed pair missing or version changed: {pair['pair_id']}")
        if mpc.file_sha256(path)!=ledger["sha256"]:
            raise ValueError("Legacy failure ledger changed during validation.")
    for path,detail in planned:
        if mpc.file_sha256(path)!=detail["sha256"]:
            raise ValueError(f"Source file changed during planning: {path}")
    with db:
        set_meta(db,"complete:"+queue,True)
    progress_plan(db,args,queue,expected_rows,initial_rows,new_rows,new_pairs,started,initial_graph_bytes)
    return True,fresh
