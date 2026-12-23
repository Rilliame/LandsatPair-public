"""V4 global sparse extraction. One scene task across both queues; no whole-scene download."""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from contextlib import closing
from dataclasses import replace
from itertools import islice
from threading import Lock, local
from pathlib import Path
from time import perf_counter
import sqlite3
import shutil

import landsat_mpc_pipeline as mpc
import landsat_mpc_optimized as v2
from landsat_mpc_optimized_io import geometry, catalog_geometry, timed
from landsat_mpc_scene_reuse import pack_grid, unpack_grid
from cache_v3 import BatchedBandCache
from graph_v4 import encode, decode, open_graph, get_meta


class FrozenBandCache(BatchedBandCache):
    """Reuse V3.2's per-thread read-only cache access without duplicating new DN."""
    def __init__(self,path):
        self.path=path
        self.local=local()
        self.connections=[]
        self.lock=Lock()

    def store(self,*args,**kwargs):
        raise RuntimeError("The inherited cache is read-only; use the sparse shard journal.")

    def close(self):
        for db in self.connections:
            db.close()


def shard_path(store, scene_key):
    return store / ("pixels-" + scene_key[:2] + ".sqlite")


def native_id(scene_key,row,col):
    return mpc.stable_id("native_pixel_v1",scene_key,row,col)


def open_shard(path, readonly=False):
    if readonly:
        db=sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=30)
        db.execute("PRAGMA query_only=ON")
        return db
    db=sqlite3.connect(path,timeout=60)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    db.execute("PRAGMA foreign_keys=ON")
    db.executescript("""
      CREATE TABLE IF NOT EXISTS scene_results (
        scene_key TEXT PRIMARY KEY, descriptor BLOB NOT NULL, cell_count INTEGER NOT NULL,
        pair_count INTEGER NOT NULL, issue_count INTEGER NOT NULL) WITHOUT ROWID;
      CREATE TABLE IF NOT EXISTS sparse_pixels (
        scene_key TEXT NOT NULL REFERENCES scene_results(scene_key), row INTEGER NOT NULL,
        col INTEGER NOT NULL, native_pixel_id TEXT NOT NULL UNIQUE, raw BLOB NOT NULL,
        PRIMARY KEY(scene_key,row,col)) WITHOUT ROWID;
      CREATE TABLE IF NOT EXISTS pair_centers (
        pair_id TEXT PRIMARY KEY, scene_key TEXT NOT NULL REFERENCES scene_results(scene_key),
        row INTEGER, col INTEGER, native_pixel_id TEXT) WITHOUT ROWID;
      CREATE INDEX IF NOT EXISTS centers_scene ON pair_centers(scene_key,pair_id);
      CREATE TABLE IF NOT EXISTS pending_scenes (
        scene_key TEXT PRIMARY KEY, descriptor BLOB NOT NULL) WITHOUT ROWID;
      CREATE TABLE IF NOT EXISTS pending_blocks (
        scene_key TEXT NOT NULL REFERENCES pending_scenes(scene_key), band TEXT NOT NULL,
        block_row INTEGER NOT NULL, block_col INTEGER NOT NULL, cells BLOB NOT NULL,
        PRIMARY KEY(scene_key,band,block_row,block_col)) WITHOUT ROWID;
    """)
    return db


def scene_pairs(db,key,chunk):
    with closing(db.execute("SELECT pair_id,record_id,lon,lat FROM pairs WHERE scene_key=? ORDER BY pair_id",(key,))) as cursor:
        while rows:=cursor.fetchmany(chunk):
            yield ([{"pair_id":p,"record_id":r} for p,r,_,_ in rows],
                   {r:{"longitude":x,"latitude":y} for _,r,x,y in rows})


def reference_grid(descriptor,key,reader,cache,metrics,args,pending=None):
    """Reuse the exact V3.2 anchor/fallback and grid consistency rules."""
    bands={band:descriptor["assets"][band] for band in descriptor["initial_bands"]}
    anchor=next(b for b in mpc.SR if b in bands)
    legacy,stored=cache.all_grids(key,metrics)
    cached_reference=stored.pop("__reference__",stored.get(anchor))
    grids={**legacy,**stored}
    delta=defaultdict(dict)
    issues={}
    if pending is not None:
        reference=unpack_grid(pending["reference"])
        inherited_reference=cached_reference or grids.get(anchor)
        if inherited_reference is not None and geometry(reference)!=geometry(inherited_reference):
            raise ValueError(f"Pending reference conflicts with inherited cache: {key}")
        for band,packed in pending["grids"].items():
            grid=unpack_grid(packed)
            if band in grids and geometry(grids[band])!=geometry(grid):
                raise ValueError(f"Pending band grid conflicts: {key}/{band}")
            grids[band]=grid
        return reference,legacy,grids,issues
    reference=grids.get(anchor) or reader.get_grid(bands[anchor])
    canonical_error=None
    if reference is None:
        reference,canonical_error=reader.band(bands[anchor],anchor,None,None,(),delta,metrics)
    if reference is None:
        declared=catalog_geometry(descriptor["pair"])
        if declared:
            for band in (b for b in bands if b!=anchor and b in mpc.SR+mpc.QA):
                verified,error=reader.band(bands[band],band,grids.get(band),None,(),delta,metrics)
                if error:
                    issues[band]=error
                if verified and geometry(verified)==declared:
                    reference=grids[band]=verified
                    metrics["verified_grid_fallback"]+=1
                    break
        if canonical_error:
            issues[anchor]=canonical_error
    else:
        grids[anchor]=reference
    if reference is None:
        issues.setdefault(anchor,v2.reason(anchor,"native_reference_unavailable",True))
        for band in set(bands)-set(issues):
            issues[band]=v2.reason(band,"native_grid_unresolved",True)
    elif stored and (cached_reference is None or geometry(reference)!=geometry(cached_reference)):
        raise RuntimeError(f"Cached native reference differs: {key}")
    return reference,legacy,grids,issues


def merge_prior(db,key,reference,values,metrics):
    grid=db.execute("SELECT grid FROM prior_grids WHERE scene_key=?",(key,)).fetchone()
    if grid:
        expected=decode(grid[0])
        if (mpc.rasterio.crs.CRS.from_string(expected["crs"])!=reference.crs
                or list(reference.transform)[:6]!=expected["transform"]):
            raise ValueError(f"Published historical native grid differs: {key}")
    with closing(db.execute("SELECT row,col,raw FROM prior_values WHERE scene_key=?",(key,))) as cursor:
        for row,col,raw in cursor:
            if (row,col) not in values:
                raise ValueError(f"Historical cell absent from global demand: {key}/{row}/{col}")
            for band,value in decode(raw).items():
                if band in values[row,col]:
                    if values[row,col][band]!=value:
                        raise ValueError(f"Published historical DN conflicts with inherited cache: {key}/{row}/{col}/{band}")
                else:
                    values[row,col][band]=value
                    metrics["historical_band_cells_reused"]+=1


def pending_descriptor(path,key):
    if not path.exists():
        return None
    with closing(open_shard(path,True)) as db:
        row=db.execute("SELECT descriptor FROM pending_scenes WHERE scene_key=?",(key,)).fetchone()
        return decode(row[0]) if row else None


def merge_pending(path,key,values,metrics):
    with closing(open_shard(path,True)) as db,closing(db.execute(
            "SELECT band,cells FROM pending_blocks WHERE scene_key=?",(key,))) as cursor:
        for band,blob in cursor:
            for label,value in decode(blob).items():
                row,col=map(int,label.split(","))
                if (row,col) not in values:
                    raise ValueError(f"Pending cell outside sealed scene demand: {key}/{label}")
                raw=values[row,col]
                if band in raw and raw[band]!=value:
                    raise ValueError(f"Pending DN conflicts with inherited value: {key}/{label}/{band}")
                raw[band]=value
                metrics["journal_band_cells_reused"]+=1


def checkpoint_band(path,lock,key,reference,grids,band=None,delta=None):
    """Persist successful band cells and verified geometry until final scene commit.
    No new samples are written back to the inherited V3.2 cache.
    """
    descriptor={"reference":pack_grid(reference),"grids":{b:pack_grid(g) for b,g in grids.items()}}
    blocks=defaultdict(dict)
    for (row,col),raw in (delta or {}).items():
        if set(raw)!={band}:
            raise ValueError("Band journal received an unexpected value")
        blocks[row//256,col//256][f"{row},{col}"]=raw[band]
    with lock,closing(open_shard(path)) as db,db:
        old=db.execute("SELECT descriptor FROM pending_scenes WHERE scene_key=?",(key,)).fetchone()
        if old is not None and decode(old[0])["reference"]!=descriptor["reference"]:
            raise ValueError("Pending reference changed")
        db.execute("INSERT INTO pending_scenes VALUES (?,?) ON CONFLICT(scene_key) "
                   "DO UPDATE SET descriptor=excluded.descriptor",(key,encode(descriptor)))
        for address,raw in blocks.items():
            identity=(key,band,*address)
            old=db.execute("SELECT cells FROM pending_blocks WHERE scene_key=? AND band=? AND block_row=? AND block_col=?",identity).fetchone()
            merged=decode(old[0]) if old else {}
            for label,value in raw.items():
                if label in merged and merged[label]!=value:
                    raise ValueError(f"Journal DN conflict: {key}/{band}/{label}")
                merged[label]=value
            db.execute("INSERT INTO pending_blocks VALUES (?,?,?,?,?) ON CONFLICT(scene_key,band,block_row,block_col) "
                       "DO UPDATE SET cells=excluded.cells",(*identity,encode(merged)))


def extract_scene(graph,store,key,descriptor,args,reader,cache,shard_locks):
    """Gather all required native cells, then make one block-grouped pass per band.
    Chunk only coordinate transformation; never split a scene into independent raster tasks.
    """
    if shutil.disk_usage(store).free < getattr(args,"min_free_gib",0)*1024**3:
        raise OSError("Free disk below V4 extraction reserve.")
    metrics=Counter()
    centers=set()
    pair_centers=[]
    bands={band:descriptor["assets"][band] for band in descriptor["initial_bands"]}
    unaligned=set()
    path=shard_path(store,key)
    lock=shard_locks[int(key[:2],16)]
    with lock:
        pending=pending_descriptor(path,key)
    with closing(open_graph(graph,True)) as db, mpc.rasterio.Env(**{**mpc.GDAL_CONFIG,"GDAL_HTTP_MAX_RETRY":"0"}):
        reference,legacy,grids,issues=reference_grid(descriptor,key,reader,cache,metrics,args,pending)
        prior_grid=db.execute("SELECT 1 FROM prior_grids WHERE scene_key=?",(key,)).fetchone()
        if reference is None and prior_grid:
            raise RuntimeError(f"Previously verified grid could not be resolved: {key}; retry instead of losing data.")
        for pairs,records in scene_pairs(db,key,args.geometry_chunk):
            if len(pair_centers)+len(pairs)>args.max_scene_pairs:
                raise MemoryError(f"Scene exceeds pair safety limit: {key}; increase --max-scene-pairs after checking RAM.")
            if reference is None:
                pair_centers.extend((p["pair_id"],None,None,None) for p in pairs)
                continue
            with timed(metrics,"native_geometry_seconds"):
                slots,_,unique=mpc.scene_slots(reference,pairs,records,args.size)
            centers.update(unique)
            if len(centers)>args.max_scene_cells:
                raise MemoryError(f"Scene exceeds cell safety limit: {key}; increase --max-scene-cells after checking RAM.")
            for p in pairs:
                center=slots[p["pair_id"]][args.size**2//2]
                row,col=center["row"],center["col"]
                pair_centers.append((p["pair_id"],row,col,native_id(key,row,col)))
        if not pair_centers:
            raise RuntimeError("Scene without global candidate pairs.")
        values={}
        if reference is not None:
            values=cache.values(key,centers,reference,legacy,metrics)
            for cell in centers:
                values.setdefault(cell,{})
            merge_prior(db,key,reference,values,metrics)
            if pending is not None:
                merge_pending(path,key,values,metrics)
            checkpoint_band(path,lock,key,reference,grids)
            for band,href in bands.items():
                remaining=[cell for cell in centers if band not in values[cell]]
                metrics["band_cells_cache_hits"]+=len(centers)-len(remaining)
                if not remaining:
                    continue
                if band in issues:
                    continue
                delta=defaultdict(dict)
                grid,error=reader.band(href,band,grids.get(band),reference,remaining,delta,metrics)
                if error:
                    issues[band]=error
                elif grid is None:
                    issues[band]=v2.reason(band,"band_grid_missing")
                elif geometry(grid)[:2]!=geometry(reference)[:2]:
                    unaligned.add(band)
                    issues[band]=v2.reason(band,"unaligned_native_grid")
                if grid is not None:
                    grids[band]=grid
                if delta and (grid is None or geometry(grid)[:2]!=geometry(reference)[:2]):
                    raise ValueError(f"Unverified native grid produced values: {key}/{band}")
                # A successful or masked value is known even when another block failed.
                # Commit at band boundaries; retries after a crash reuse the journal.
                with timed(metrics,"band_checkpoint_seconds"):
                    checkpoint_band(path,lock,key,reference,grids,band,delta)
                for cell,raw in delta.items():
                    values[cell].update(raw)
                metrics["band_cells_newly_known"]+=sum(map(len,delta.values()))
        present_bands={band for raw in values.values() for band in raw}
        usable=[band for band in bands if band not in issues or band in present_bands] if reference else []
        result={"grid":pack_grid(reference) if reference else None,"bands":usable,
                "unaligned_bands":sorted(unaligned),"issues":issues,"metrics":dict(metrics),
                "neighborhood_size":args.size}
    # Atomically publish the sole canonical sparse dataset and retire its journal.
    # A crash before commit preserves all previously committed band checkpoints.
    with lock,closing(open_shard(path)) as db:
        with db:
            db.execute("INSERT INTO scene_results VALUES (?,?,?,?,?)",
                       (key,encode(result),len(values),len(pair_centers),len(issues)))
            db.executemany("INSERT INTO sparse_pixels VALUES (?,?,?,?,?)",
                ((key,row,col,native_id(key,row,col),encode(raw)) for (row,col),raw in values.items()))
            db.executemany("INSERT INTO pair_centers VALUES (?,?,?,?,?)",
                ((pid,key,row,col,nid) for pid,row,col,nid in pair_centers))
            db.execute("DELETE FROM pending_blocks WHERE scene_key=?",(key,))
            db.execute("DELETE FROM pending_scenes WHERE scene_key=?",(key,))
    return {"scene_key":key,"pairs":len(pair_centers),"cells":len(values),"issues":len(issues),"metrics":dict(metrics)}


def existing_scene_keys(store):
    for path in sorted(store.glob("pixels-*.sqlite")):
        with closing(open_shard(path,True)) as db,closing(db.execute("SELECT scene_key FROM scene_results")) as cursor:
            for key, in cursor:
                if shard_path(store,key)!=path:
                    raise ValueError("Sparse scene stored in incorrect shard.")
                yield key


def extract_all(graph,store,args,reader,cache,max_scenes=None):
    from threading import Lock
    shard_locks=[Lock() for _ in range(256)]
    store.mkdir(exist_ok=True)
    finished=set(existing_scene_keys(store))
    metrics=Counter()
    with closing(open_graph(graph,True)) as db:
        if not get_meta(db,"sealed"):
            raise RuntimeError("Both candidate queues must be fully planned before extraction.")
        total=db.execute("SELECT count(*) FROM scenes").fetchone()[0]
        for key in finished:
            if not db.execute("SELECT 1 FROM scenes WHERE scene_key=?",(key,)).fetchone():
                raise ValueError("Sparse store includes a scene outside the sealed graph.")
        with closing(db.execute("SELECT scene_key,descriptor FROM scenes ORDER BY scene_key")) as cursor:
            todo=((key,decode(desc)) for key,desc in cursor if key not in finished)
            if max_scenes is not None:
                todo=islice(todo,max_scenes)
            fresh=0
            with ThreadPoolExecutor(max_workers=args.workers) as pool:
                def submit(item):
                    key,desc=item
                    return pool.submit(extract_scene,graph,store,key,desc,args,reader,cache,shard_locks)
                pending={}
                for item in islice(todo,args.workers):
                    pending[submit(item)]=(item[0],perf_counter())
                last=last_done=perf_counter()
                while pending:
                    done,_=wait(pending,timeout=15,return_when=FIRST_COMPLETED)
                    for future in done:
                        key,_=pending.pop(future)
                        result=future.result()
                        if result["scene_key"]!=key:
                            raise RuntimeError("Scene worker identity mismatch.")
                        finished.add(key);fresh+=1;last_done=perf_counter()
                        metrics.update(result["metrics"])
                        metrics["scene_issues"]+=result["issues"]
                        metrics["unique_cells"]+=result["cells"]
                        metrics["candidate_pairs"]+=result["pairs"]
                        if (item:=next(todo,None)) is not None:
                            pending[submit(item)]=(item[0],perf_counter())
                    now=perf_counter()
                    if args.stall_seconds and now-last_done>=args.stall_seconds and now-last>=args.stall_seconds:
                        mpc.progress("V4 stall",mpc.json_text({"seconds_without_completion":round(now-last_done,1),
                            "pending":[{"scene_key":key,"seconds":round(now-started,1)}
                            for key,started in pending.values()]}))
                    if now-last>=15 or not pending:
                        mpc.progress("V4 extraction",f"{len(finished)}/{total} scenes; {fresh} new this invocation")
                        last=now
    return {"total_scenes":total,"completed_scenes":len(finished),"new_scenes":fresh,
            "complete":len(finished)==total,"metrics_this_invocation":dict(metrics)}
