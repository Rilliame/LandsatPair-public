"""V4 global sparse extraction. One scene task across both queues; no whole-scene download."""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from contextlib import closing, nullcontext
from dataclasses import replace
from itertools import islice
from hashlib import sha256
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
from storage_v42 import configure,writer_settings,SPARSE_SCHEMA,id_pack,pack_raw,require_space,storage_metrics
from reliability_v41 import scene_state, should_attempt, memory_estimate, STATES, content_hash_update, disk_bytes, StallWatchdog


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
    db=sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=30) if readonly else sqlite3.connect(path,timeout=60)
    configure(db,native_id)
    version=db.execute("PRAGMA user_version").fetchone()[0]
    if version!=42 and (readonly or db.execute("SELECT 1 FROM sqlite_master WHERE type='table' LIMIT 1").fetchone()):
        db.close();raise ValueError("Not a V4.2 compact sparse shard")
    if readonly:
        db.execute("PRAGMA query_only=ON")
        return db
    writer_settings(db)
    if version==42:return db
    try:
        db.executescript("BEGIN IMMEDIATE;"+SPARSE_SCHEMA)
        db.execute("PRAGMA user_version=42")
        db.commit()
    except BaseException:
        db.close()
        raise
    return db


def scene_pairs(db,key,chunk):
    with closing(db.execute("SELECT id_text(p.pair_key),id_text(r.record_key),r.lon,r.lat "
                            "FROM scenes s JOIN pair_data p USING(scene_id) JOIN requests r USING(request_id) "
                            "WHERE s.scene_key=? ORDER BY p.pair_key",(key,))) as cursor:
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


def checkpoint_band(path,lock,key,reference,grids,band=None,delta=None,*,retry_permanent=False,min_free_gib=0):
    """Persist successful band cells and verified geometry until final scene commit.
    No new samples are written back to the inherited V3.2 cache.
    """
    descriptor={"reference":pack_grid(reference),"grids":{b:pack_grid(g) for b,g in grids.items()},"retry_permanent":bool(retry_permanent)}
    blocks=defaultdict(dict)
    for (row,col),raw in (delta or {}).items():
        if set(raw)!={band}:
            raise ValueError("Band journal received an unexpected value")
        blocks[row//256,col//256][f"{row},{col}"]=raw[band]
    with lock,closing(open_shard(path)) as db,db:
        require_space(path.parent,min_free_gib,1024**2+256*len(delta or {}))
        old=db.execute("SELECT descriptor FROM pending_scenes WHERE scene_key=?",(key,)).fetchone()
        if old is not None:
            saved=decode(old[0])
            if saved["reference"]!=descriptor["reference"]:
                raise ValueError("Pending reference changed")
            descriptor["retry_permanent"] |= saved.get("retry_permanent",False)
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


def previous_result(path,key):
    if not path.exists():return None
    with closing(open_shard(path,True)) as db:
        row=db.execute("SELECT descriptor FROM scene_results WHERE scene_key=?",(key,)).fetchone()
        return decode(row[0]) if row else None


def merge_previous(path,key,values,metrics,previous):
    content=sha256()
    with closing(open_shard(path,True)) as db,closing(db.execute(
            "SELECT row,col,native_pixel_id,raw FROM sparse_pixels WHERE scene_key=? ORDER BY row,col",(key,))) as cursor:
        for row,col,nid,blob in cursor:
            content_hash_update(content,[row,col,nid,decode(blob)])
            if (row,col) not in values:
                raise ValueError("Previously published native cell outside new demand")
            raw=values[row,col]
            for band,value in decode(blob).items():
                if band in raw and raw[band]!=value:
                    raise ValueError(f"Previously published value conflicts: {key}/{row}/{col}/{band}")
                raw[band]=value
                metrics["published_band_cells_reused"]+=1
        with closing(db.execute("SELECT id_text(p.pair_key),p.row,p.col,native_id(s.scene_key,p.row,p.col) FROM scene_results s JOIN center_data p USING(scene_id) WHERE s.scene_key=? ORDER BY p.pair_key",(key,))) as links:
            for link in links:content_hash_update(content,list(link))
    if content.hexdigest()!=previous["content_sha256"]:
        raise ValueError(f"Previous scene checksum differs: {key}")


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
        previous=previous_result(path,key)
    retry_permanent=getattr(args,"retry_permanent",False) or bool(pending and pending.get("retry_permanent",False))
    if previous and previous["status"]=="complete":
        raise RuntimeError("Completed scene must not be scheduled again")
    if pending is None and previous and previous["grid"] is not None:
        pending={"reference":previous["grid"],"grids":previous["grids"]}
    with closing(open_graph(graph,True)) as db, mpc.rasterio.Env(**{**mpc.GDAL_CONFIG,
            "GDAL_HTTP_MAX_RETRY":"0","GDAL_HTTP_TIMEOUT":str(getattr(args,"http_timeout",45)),
            "GDAL_HTTP_CONNECTTIMEOUT":str(getattr(args,"connect_timeout",15))}):
        reference,legacy,grids,issues=reference_grid(descriptor,key,reader,cache,metrics,args,pending)
        prior_grid=db.execute("SELECT 1 FROM prior_grids WHERE scene_key=?",(key,)).fetchone()
        if reference is None and (prior_grid or (previous and previous["grid"])):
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
            getattr(args,"_activity",lambda key:None)(key)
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
            if previous and previous["grid"] is not None:
                merge_previous(path,key,values,metrics,previous)
            if pending is not None:
                merge_pending(path,key,values,metrics)
            checkpoint_band(path,lock,key,reference,grids,retry_permanent=retry_permanent,min_free_gib=getattr(args,"min_free_gib",0))
            if previous and not retry_permanent:
                # Do not re-request a known nonretryable band just because another
                # band's failure is retryable. Only an explicit override does so.
                for band,error in previous["issues"].items():
                    if not error.get("retryable") and error.get("reason")!="native_grid_unresolved":
                        issues.setdefault(band,error)
            for band,href in bands.items():
                remaining=[cell for cell in centers if band not in values[cell]]
                metrics["band_cells_cache_hits"]+=len(centers)-len(remaining)
                if not remaining:
                    continue
                if band in issues:
                    continue
                delta=defaultdict(dict)
                buffered={}
                blocks=0
                last_commit=perf_counter()
                def flush_blocks():
                    nonlocal blocks,last_commit
                    if buffered:
                        with timed(metrics,"block_checkpoint_seconds"):
                            checkpoint_band(path,lock,key,reference,grids,band,buffered,retry_permanent=retry_permanent,min_free_gib=getattr(args,"min_free_gib",0))
                        metrics["block_checkpoint_commits"]+=1
                        getattr(args,"_activity",lambda key:None)(key)
                        buffered.clear()
                    blocks=0;last_commit=perf_counter()
                def on_block(grid,block_band,raw):
                    nonlocal blocks
                    if block_band!=band or geometry(grid)[:2]!=geometry(reference)[:2]:
                        raise ValueError("Invalid COG block checkpoint grid/band")
                    grids[band]=grid
                    buffered.update(raw);blocks+=1
                    metrics["actual_blocks_checkpointed"]+=1
                    if blocks>=getattr(args,"checkpoint_blocks",16) or perf_counter()-last_commit>=getattr(args,"checkpoint_seconds",1.0):
                        flush_blocks()
                context=reader.checkpoint(on_block) if hasattr(reader,"checkpoint") else nullcontext()
                try:
                    with context:
                        grid,error=reader.band(href,band,grids.get(band),reference,remaining,delta,metrics)
                finally:
                    flush_blocks()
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
                    checkpoint_band(path,lock,key,reference,grids,band,delta,retry_permanent=retry_permanent,min_free_gib=getattr(args,"min_free_gib",0))
                for cell,raw in delta.items():
                    values[cell].update(raw)
                metrics["band_cells_newly_known"]+=sum(map(len,delta.values()))
                getattr(args,"_activity",lambda key:None)(key)
        status,missing=scene_state(reference,values,bands,issues)
        # Keep only actionable issues; fully recovered bands are no longer failures.
        if missing is not None:
            issues={b:e for b,e in issues.items() if b in missing}
        present_bands={band for raw in values.values() for band in raw}
        usable=[band for band in bands if band not in issues or band in present_bands] if reference else []
        unaligned.update(b for b,e in issues.items() if e["reason"]=="unaligned_native_grid")
        content=sha256()
        for row,col in sorted(values):
            content_hash_update(content,[row,col,native_id(key,row,col),values[row,col]])
        for pid,row,col,nid in sorted(pair_centers):
            content_hash_update(content,[pid,row,col,nid])
        result={"grid":pack_grid(reference) if reference else None,"bands":usable,
                "content_sha256":content.hexdigest(),
                "grids":{b:pack_grid(g) for b,g in grids.items()},
                "unaligned_bands":sorted(unaligned),"issues":issues,"metrics":dict(metrics),
                "neighborhood_size":args.size,"status":status,"missing_band_cells":missing,
                "attempts":1+(previous["attempts"] if previous else 0),
                "backend":getattr(args,"backend","mpc")}
    # Atomically publish the sole canonical sparse dataset and retire its journal.
    # A crash before commit preserves all previously committed band checkpoints.
    with lock,closing(open_shard(path)) as db:
        require_space(store,getattr(args,"min_free_gib",0),4*1024**2+256*len(values)+128*len(pair_centers))
        with db:
            if previous:
                old=db.execute("SELECT descriptor FROM scene_results WHERE scene_key=?",(key,)).fetchone()
                if old is None or decode(old[0])!=previous:
                    raise ValueError("Concurrent scene revision")
                scene_id=db.execute("SELECT scene_id FROM scene_results WHERE scene_key=?",(key,)).fetchone()[0]
                db.execute("DELETE FROM pixel_data WHERE scene_id=?",(scene_id,))
                db.execute("DELETE FROM center_data WHERE scene_id=?",(scene_id,))
                db.execute("UPDATE scene_results SET descriptor=?,cell_count=?,pair_count=?,issue_count=? WHERE scene_id=?",
                           (encode(result),len(values),len(pair_centers),len(issues),scene_id))
            else:
                scene_id=db.execute("INSERT INTO scene_results(scene_key,descriptor,cell_count,pair_count,issue_count) VALUES (?,?,?,?,?)",
                                    (key,encode(result),len(values),len(pair_centers),len(issues))).lastrowid
            db.executemany("INSERT INTO pixel_data VALUES (?,?,?,?)",
                ((scene_id,row,col,pack_raw(raw)) for (row,col),raw in values.items()))
            db.executemany("INSERT INTO center_data VALUES (?,?,?,?)",
                ((id_pack(pid),scene_id,row,col) for pid,row,col,nid in pair_centers))
            db.execute("DELETE FROM pending_blocks WHERE scene_key=?",(key,))
            db.execute("DELETE FROM pending_scenes WHERE scene_key=?",(key,))
    return {"scene_key":key,"pairs":len(pair_centers),"cells":len(values),"issues":len(issues),
            "status":status,"metrics":dict(metrics)}


def existing_scene_keys(store):
    for path in sorted(store.glob("pixels-*.sqlite")):
        with closing(open_shard(path,True)) as db,closing(db.execute("SELECT scene_key FROM scene_results")) as cursor:
            for key, in cursor:
                if shard_path(store,key)!=path:
                    raise ValueError("Sparse scene stored in incorrect shard.")
                yield key


def existing_results(store):
    for path in sorted(store.glob("pixels-*.sqlite")):
        with closing(open_shard(path,True)) as db,closing(db.execute(
                "SELECT scene_key,descriptor,cell_count,pair_count,issue_count FROM scene_results")) as cursor:
            for key,blob,cells,pairs,issues in cursor:
                result=decode(blob)
                if shard_path(store,key)!=path or result.get("status") not in STATES:
                    raise ValueError(f"Invalid persisted scene: {key}")
                if len(result["issues"])!=issues:
                    raise ValueError(f"Issue count mismatch: {key}")
                if db.execute("SELECT count(*) FROM sparse_pixels WHERE scene_key=?",(key,)).fetchone()[0]!=cells:
                    raise ValueError(f"Cell count mismatch: {key}")
                if db.execute("SELECT count(*) FROM pair_centers WHERE scene_key=?",(key,)).fetchone()[0]!=pairs:
                    raise ValueError(f"Pair count mismatch: {key}")
                yield key,{"status":result["status"],"attempts":result["attempts"],
                           "issues":{b:{"retryable":e.get("retryable",False)} for b,e in result["issues"].items()},
                           "pairs":pairs}


def pending_keys(store):
    for path in sorted(store.glob("pixels-*.sqlite")):
        with closing(open_shard(path,True)) as db,closing(db.execute("SELECT scene_key FROM pending_scenes")) as cursor:
            for key, in cursor:
                if shard_path(store,key)!=path:raise ValueError("Pending scene in wrong shard")
                yield key


def extract_all(graph,store,args,reader,cache,max_scenes=None):
    shard_locks=[Lock() for _ in range(256)]
    store.mkdir(exist_ok=True)
    # An interruption during atomic schema creation can leave a valid empty file.
    # Complete its initialization under this run's own writer guard before scanning.
    for path in sorted(store.glob("pixels-*.sqlite")):
        with closing(open_shard(path)):pass
    results=dict(existing_results(store))
    recovery=set(pending_keys(store))
    metrics=Counter()
    counts=Counter(r["status"] for r in results.values())
    fresh=0
    budget=int(getattr(args,"scene_memory_gib",8)*1024**3)
    with closing(open_graph(graph,True)) as db:
        if not get_meta(db,"sealed"):
            raise RuntimeError("Both candidate queues must be fully planned before extraction.")
        total=db.execute("SELECT count(*) FROM scenes").fetchone()[0]
        for key,r in results.items():
            n=db.execute("SELECT count(*) FROM pairs WHERE scene_key=?",(key,)).fetchone()[0]
            if n!=r["pairs"] or not n:
                raise ValueError(f"Published scene coverage differs from graph: {key}")
        with closing(db.execute("SELECT s.scene_key,s.descriptor,count(p.pair_key) FROM scenes s "
                "JOIN pair_data p USING(scene_id) GROUP BY s.scene_id ORDER BY s.scene_key")) as cursor:
            def task(key,desc,n):
                descriptor=decode(desc)
                estimate=memory_estimate(n,len(descriptor["assets"]),args.size)
                if estimate>budget:
                    raise MemoryError(f"Estimated scene memory exceeds budget: {key}; {estimate/1024**3:.2f} GiB")
                return key,descriptor,estimate
            def eligible():
                # Resume an already authorized attempt before applying new-attempt policy.
                for key in sorted(recovery):
                    if results.get(key,{}).get("status")=="complete":
                        raise ValueError(f"Complete scene has an unfinished journal: {key}")
                    row=db.execute("SELECT descriptor FROM scenes WHERE scene_key=?",(key,)).fetchone()
                    n=db.execute("SELECT count(*) FROM pairs WHERE scene_key=?",(key,)).fetchone()[0]
                    if row is None or not n:raise ValueError(f"Orphan pending scene: {key}")
                    yield task(key,row[0],n)
                for key,desc,n in cursor:
                    if key in recovery:continue
                    old=results.get(key)
                    if getattr(args,"repair_only",False) and old is None:
                        continue
                    if not should_attempt(old,getattr(args,"max_scene_attempts",3),getattr(args,"retry_permanent",False)):
                        continue
                    yield task(key,desc,n)
            todo=iter(eligible())
            if max_scenes is not None:todo=islice(todo,max_scenes)
            head=next(todo,None)
            with StallWatchdog(getattr(args,"abort_stall_seconds",0),getattr(args,"scene_stall_seconds",0)) as watchdog, ThreadPoolExecutor(max_workers=args.workers) as pool:
                args._activity=watchdog.touch
                pending={}
                reserved=0
                last=last_done=last_alarm=started_at=perf_counter()
                while head is not None or pending:
                    while head is not None and len(pending)<args.workers and reserved+head[2]<=budget:
                        key,desc,estimate=head
                        free=shutil.disk_usage(store).free
                        if free < getattr(args,"min_free_gib",0)*1024**3+reserved+estimate:
                            if not pending:raise OSError("Disk reserve cannot admit next scene")
                            break
                        watchdog.start_scene(key)
                        future=pool.submit(extract_scene,graph,store,key,desc,args,reader,cache,shard_locks)
                        pending[future]=(key,perf_counter(),estimate)
                        reserved+=estimate
                        head=next(todo,None)
                    if not pending:
                        raise RuntimeError("Memory scheduler could not admit task")
                    done,_=wait(pending,timeout=15,return_when=FIRST_COMPLETED)
                    for future in done:
                        key,_,estimate=pending.pop(future)
                        watchdog.finish_scene(key)
                        reserved-=estimate
                        result=future.result()
                        if result["scene_key"]!=key:raise RuntimeError("Scene worker identity mismatch")
                        old=results.get(key)
                        if old:counts[old["status"]]-=1
                        counts[result["status"]]+=1
                        results[key]={"status":result["status"]}
                        recovery.discard(key)
                        fresh+=1;last_done=perf_counter();watchdog.touch()
                        metrics.update(result["metrics"])
                        metrics["scene_issues"]+=result["issues"]
                        metrics["unique_cells"]+=result["cells"]
                        metrics["candidate_pairs"]+=result["pairs"]
                    now=perf_counter()
                    stalled=now-last_done
                    stalled_tasks=watchdog.stalled_scenes(args.stall_seconds) if args.stall_seconds else {}
                    if stalled_tasks and now-last_alarm>=args.stall_seconds:
                        mpc.progress("V4.1 stall",mpc.json_text({"seconds_without_completion":round(stalled,1),"individual_stalls":stalled_tasks,
                          "pending":[{"scene_key":key,"seconds":round(now-started,1)} for key,started,_ in pending.values()]}))
                        last_alarm=now
                    if now-last>=15 or not pending:
                        sparse_bytes=sum(disk_bytes(p) for p in store.glob("pixels-*.sqlite"))
                        speed=fresh/max(now-started_at,0.001)
                        progress={"processed":len(results),"total":total,"states":dict(counts),
                                  "scenes_per_second":round(speed,3),
                                  "unprocessed_eta_seconds":round((total-len(results))/speed) if speed else None,
                                  "sparse_physical_bytes":sparse_bytes,
                                  "conditional_sparse_bytes":round(sparse_bytes*total/max(len(results),1)),
                                  "projection_warning":"Linear scene-count estimate; density and missing bands vary.",
                                  "new_this_invocation":fresh,"pending_recovery_scenes":len(recovery),"reserved_memory_bytes":reserved,
                                  "free_bytes":shutil.disk_usage(store).free,"storage":storage_metrics(store.parent)}
                        mpc.save_json(store.parent/"extract_live.json",progress)
                        mpc.progress("V4.1 extraction",mpc.json_text(progress))
                        last=now
    wal_results={}
    for path in sorted(store.glob("pixels-*.sqlite")):
        with closing(open_shard(path)) as shard:
            shard.execute("PRAGMA busy_timeout=1000")
            wal_results[path.name]=shard.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
    final={"wal_checkpoint_results":wal_results,"storage":storage_metrics(store.parent),"total_scenes":total,"total":total,"completed_scenes":counts["complete"],"processed_scenes":len(results),"processed":len(results),
            "new_scenes":fresh,"new_this_invocation":fresh,"complete":counts["complete"]==total and not recovery,"all_processed":len(results)==total,
            "states":dict(counts),"pending_recovery_scenes":len(recovery),"metrics_this_invocation":dict(metrics),
            "reserved_memory_bytes":0,"free_bytes":shutil.disk_usage(store).free,
            "sparse_physical_bytes":sum(disk_bytes(p) for p in store.glob("pixels-*.sqlite")),"invocation_finished":True}
    mpc.save_json(store.parent/"extract_live.json",final)
    return final
