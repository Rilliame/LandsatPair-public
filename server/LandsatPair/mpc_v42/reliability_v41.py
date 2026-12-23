"""V4.1 reliability helpers. All checks are local unless the caller invokes a raster backend."""
from collections import Counter, defaultdict
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import local, Event, Thread, Lock
from time import perf_counter
import json
import os
import shutil
import sqlite3

import pyarrow.parquet as pq
import landsat_mpc_pipeline as mpc
from schedule_v3 import digest
from storage_v42 import id_pack,id_text,storage_metrics,require_space
from landsat_mpc_optimized_io import RasterAccess, geometry, timed, BandFailure

STATES = {"complete", "partial", "retryable_failed", "permanent_failed"}

def disk_bytes(path):
    return sum(p.stat().st_size for p in (path, Path(str(path)+"-wal"),
               Path(str(path)+"-shm"), Path(str(path)+"-journal")) if p.is_file())

def source_stamp(path):
    """Detect ordinary mutations during a MANUAL handoff, not a cross-version lock."""
    p=Path(path)
    result={}
    for suffix in ("","-wal","-journal"):
        f=Path(str(p)+suffix)
        if f.exists():
            stat=f.stat()
            result[suffix]={"size":stat.st_size,"mtime_ns":stat.st_mtime_ns}
    return result

def cross_queue_scan(data,planned,specs,pilot,min_free_gib):
    """Disk-backed exact cross-queue ID comparison; do not discard either input silently."""
    signature=digest({"sources":specs,"pilot_rows":pilot,"policy":"reject_cross_queue_v42"})
    marker=data/"cross_queue_ids.json"
    if marker.exists():
        result=json.loads(marker.read_text(encoding="utf-8"))
        if result.get("signature")!=signature or result.get("conflicts")!=0:
            raise ValueError("Cross-queue ID scan contract differs")
        return result
    counts=Counter()
    with TemporaryDirectory(prefix="cross-queue-",dir=data) as tmp:
        with closing(sqlite3.connect(Path(tmp)/"ids.sqlite")) as db:
            db.execute("PRAGMA journal_mode=DELETE")
            db.execute("CREATE TABLE ids(id BLOB PRIMARY KEY) WITHOUT ROWID")
            db.execute("CREATE TEMP TABLE chunk(id BLOB PRIMARY KEY) WITHOUT ROWID")
            for q,files in planned.items():
                remaining=pilot
                for number,(path,detail) in enumerate(files,1):
                    if remaining==0:break
                    if shutil.disk_usage(data).free < min_free_gib*1024**3:
                        raise OSError("Disk reserve reached during cross-queue scan")
                    with closing(pq.ParquetFile(path)) as pf:
                        for batch in pf.iter_batches(batch_size=32768,columns=["record_id"]):
                            ids=batch.column(0).to_pylist()
                            if remaining is not None:
                                ids=ids[:remaining];remaining-=len(ids)
                            valid=[(id_pack(v),) for v in ids if isinstance(v,str) and v.strip()]
                            require_space(data,min_free_gib,4*1024**2+len(valid)*128)
                            counts[q]+=len(ids)
                            with db:
                                if q=="ph_alk":
                                    db.executemany("INSERT OR IGNORE INTO ids VALUES (?)",valid)
                                else:
                                    db.execute("DELETE FROM chunk")
                                    db.executemany("INSERT OR IGNORE INTO chunk VALUES (?)",valid)
                                    collision=db.execute("SELECT chunk.id FROM chunk CROSS JOIN ids WHERE ids.id=chunk.id LIMIT 10").fetchall()
                                    if collision:
                                        raise ValueError(f"Cross-queue request ID collision; resolve upstream: {[id_text(x[0]) for x in collision]}")
                            if remaining==0:break
                    if number==1 or number%25==0:
                        mpc.progress("V4.1 IDs",f"{q} files {number}/{len(files)}, rows {counts[q]}")
    expected={q:sum(d["rows"] for _,d in files) if pilot is None else pilot for q,files in planned.items()}
    if any(counts[q]!=n for q,n in expected.items()):
        raise ValueError("Cross-queue scan row count differs from contract")
    result={"signature":signature,"conflicts":0,"rows":dict(counts)}
    mpc.save_json(marker,result)
    return result

def progress_plan(db,args,queue,expected,initial_rows,new_rows,new_pairs,start,initial_graph_bytes):
    elapsed=max(perf_counter()-start,0.001)
    rows=initial_rows+new_rows
    speed=new_rows/elapsed
    graph=Path(args.output)/"graph.sqlite"
    size=disk_bytes(graph)
    # This is a conditional projection, not an exact forecast. Shared scene metadata
    # and spatial density change over time.
    logical=db.execute("PRAGMA page_count").fetchone()[0]*db.execute("PRAGMA page_size").fetchone()[0]
    global_rows=db.execute("SELECT coalesce(sum(input_rows),0) FROM batches").fetchone()[0]
    global_total=getattr(args,"plan_total_rows",expected)
    growth=max(0,logical-initial_graph_bytes)
    projected=logical+max(0,global_total-global_rows)*growth/max(new_rows,1)
    result={"queue":queue,"queue_rows":rows,"queue_total":expected,
            "new_rows":new_rows,"new_pairs":new_pairs,"rows_per_second":round(speed,2),
            "queue_eta_seconds":round((expected-rows)/speed) if speed else None,
            "global_rows":global_rows,"global_total":global_total,
            "conditional_global_eta_seconds":round((global_total-global_rows)/speed) if speed else None,
            "graph_bytes_including_wal":size,"graph_logical_bytes":logical,"storage":storage_metrics(args.output),
            "free_bytes":shutil.disk_usage(args.output).free,
            "conditional_final_graph_bytes":round(projected),
            "incremental_graph_bytes_per_request":round(growth/max(new_rows,1),2),
            "projection_warning":"Conditional on measured growth this invocation; excludes sparse data, catalog and compatible exports."}
    mpc.save_json(Path(args.output)/"plan_live.json",result)
    mpc.progress("V4.1 plan",mpc.json_text(result))

def scene_state(reference,values,bands,issues):
    required=set(bands)
    missing=Counter()
    for raw in values.values():
        if not set(raw)<=required:
            raise ValueError("Unexpected band key in sparse cell")
        missing.update(required-set(raw))
    if reference is None:
        return ("retryable_failed" if any(e.get("retryable") for e in issues.values()) else "permanent_failed"),None
    for band in missing:
        if band not in issues:
            raise ValueError(f"Missing {band} without an explicit issue")
    known=sum(len(raw) for raw in values.values())
    if not missing:
        return "complete",{}
    if known:
        return "partial",dict(missing)
    return ("retryable_failed" if any(issues[b].get("retryable") for b in missing) else "permanent_failed"),dict(missing)

def should_attempt(result,max_attempts,include_permanent=False):
    if result is None:return True
    if result["status"]=="complete":return False
    if result["attempts"]>=max_attempts:return False
    return include_permanent or any(e.get("retryable") for e in result["issues"].values())

def memory_estimate(pair_count,band_count,size):
    """Conservative heuristic for Python dictionaries, coordinates, journals and compression."""
    cells=pair_count*size**2
    return 4*1024**2+pair_count*512+cells*(512+band_count*128)*2

class StallWatchdog:
    """Watch even while ThreadPoolExecutor waits after a worker raises.
    No unsafe thread cancellation; only this explicitly launched V4.1 run exits.
    """
    def __init__(self,seconds,scene_seconds=0):
        self.seconds=seconds
        self.scene_seconds=scene_seconds
        self.active={}
        self.stop=Event()
        self.lock=Lock()
        self.last=perf_counter()
        self.worker=None

    def start_scene(self,key):
        with self.lock:self.active[key]=perf_counter()

    def finish_scene(self,key):
        with self.lock:
            self.active.pop(key,None)
            self.last=perf_counter()

    def touch(self,key=None):
        with self.lock:
            now=perf_counter()
            self.last=now
            if key in self.active:self.active[key]=now

    def stalled_scenes(self,seconds):
        with self.lock:
            now=perf_counter()
            return {key:round(now-started,1) for key,started in self.active.items()
                    if now-started>=seconds}

    def __enter__(self):
        if self.seconds or self.scene_seconds:
            self.worker=Thread(target=self.run,name="v41-watchdog",daemon=True)
            self.worker.start()
        return self

    def run(self):
        interval=min((x for x in (self.seconds,self.scene_seconds) if x),default=5)
        while not self.stop.wait(min(5,max(0.1,interval/4))):
            with self.lock:elapsed=perf_counter()-self.last
            stalled=self.stalled_scenes(self.scene_seconds) if self.scene_seconds else {}
            if stalled:
                mpc.progress("V4.1.1 scene watchdog",mpc.json_text({"stalled_scenes":stalled,
                    "action":"exit only this V4.1.1 process; resume committed checkpoints","exit_code":76}))
                os._exit(76)
            if self.seconds and elapsed>=self.seconds:
                mpc.progress("V4.1 watchdog",f"No checkpoint or scene progress for {elapsed:.1f}s; exit 75, resume from committed transactions.")
                os._exit(75)

    def __exit__(self,*exc):
        self.stop.set()
        if self.worker is not None:self.worker.join()


class CheckpointRaster(RasterAccess):
    """MPC backend implementing the same get_grid/band interface as V4.

    A future GEE backend must implement the same verified-grid and explicit-null
    contract; no GEE calls are made by this class.
    """
    def __init__(self,args):
        super().__init__(args)
        self.checkpoint_local=local()

    @contextmanager
    def checkpoint(self,callback):
        if getattr(self.checkpoint_local,"callback",None) is not None:
            raise RuntimeError("Nested block checkpoints")
        self.checkpoint_local.callback=callback
        try:yield
        finally:self.checkpoint_local.callback=None

    def block_done(self,grid,band,cells,delta):
        callback=getattr(self.checkpoint_local,"callback",None)
        if callback is not None:
            callback(grid,band,{cell:{band:delta[cell][band]} for cell in cells})

    def band_attempt(self, href, band, grid, reference, remaining, delta, metrics):
        from contextlib import ExitStack

        with ExitStack() as stack:
            source = None
            if grid is None:
                source = stack.enter_context(self.reader(href, band, metrics))
                grid = self.grid(source, href, band)
            if grid is None or (reference is not None and geometry(grid)[:2] != geometry(reference)[:2]):
                return grid
            local = delta
            blocks = defaultdict(list)
            height, width = grid.blocks
            for row, col in remaining:
                if 0 <= row < grid.height and 0 <= col < grid.width:
                    blocks[row // height, col // width].append((row, col))
                else:
                    local[row, col][band] = None
            for address, cells in blocks.items():
                data = self.get((href, address))
                if data is None:
                    if source is None:
                        source = stack.enter_context(self.reader(href, band, metrics))
                    try:
                        with timed(metrics, "cog_block_seconds"):
                            metrics["cog_block_attempts"] += 1
                            data = source.read(1, window=source.block_window(1, *address), masked=not grid.keep_qa_zero)
                    except mpc.RasterioIOError as error:
                        raise BandFailure(band, "read", error) from None
                    metrics["cog_blocks_read"] += 1
                    metrics["decoded_bytes"] += data.nbytes
                    self.put((href, address), data)
                else:
                    metrics["block_cache_hits"] += 1
                y, x = address[0] * height, address[1] * width
                with timed(metrics, "native_value_copy_seconds"):
                    for row, col in cells:
                        value = data[row - y, col - x]
                        local[row, col][band] = None if mpc.np.ma.is_masked(value) else int(value)
                self.block_done(grid, band, cells, delta)
            return grid


def content_hash_update(h,record):
    h.update(encode_for_hash(record));h.update(b"\n")

def encode_for_hash(record):
    return mpc.json_text(record).encode("utf-8")

def audit_sparse(graph,store,*,deep=True,geometry_chunk=4096):
    """Read-only consistency audit. Manifest identity includes all published revisions."""
    from graph_v4 import open_graph,decode,get_meta
    from extract_v4 import open_shard,shard_path,native_id
    counts=Counter()
    identity=sha256()
    shards={}
    with closing(open_graph(graph,True)) as g:
        if not get_meta(g,"sealed"):
            raise RuntimeError("Cannot audit unsealed graph")
        if g.execute("PRAGMA quick_check").fetchall()!=[("ok",)] or g.execute("PRAGMA foreign_key_check").fetchone():
            raise ValueError("Graph integrity check failed")
        total=g.execute("SELECT count(*) FROM scenes").fetchone()[0]
        for path in sorted(store.glob("pixels-*.sqlite")):
            shard_identity=sha256();before=counts.copy()
            with closing(open_shard(path,True)) as db:
                if db.execute("PRAGMA quick_check").fetchall()!=[("ok",)] or db.execute("PRAGMA foreign_key_check").fetchone():
                    raise ValueError(f"Shard integrity failed: {path}")
                with closing(db.execute("SELECT scene_key,descriptor,cell_count,pair_count,issue_count FROM scene_results ORDER BY scene_key")) as cursor:
                    for key,blob,n,p,issues in cursor:
                        result=decode(blob)
                        if (shard_path(store,key)!=path or result.get("status") not in STATES
                                or type(result.get("attempts")) is not int or result["attempts"]<1
                                or result.get("backend")!="mpc"):
                            raise ValueError(f"Invalid scene state or shard: {key}")
                        descriptor=g.execute("SELECT descriptor FROM scenes WHERE scene_key=?",(key,)).fetchone()
                        if descriptor is None:raise ValueError(f"Foreign scene: {key}")
                        expected=g.execute("SELECT count(*) FROM pairs WHERE scene_key=?",(key,)).fetchone()[0]
                        if p!=expected or issues!=len(result["issues"]):
                            raise ValueError(f"Scene count/issue discrepancy: {key}")
                        if db.execute("SELECT count(*) FROM sparse_pixels WHERE scene_key=?",(key,)).fetchone()[0]!=n or db.execute("SELECT count(*) FROM pair_centers WHERE scene_key=?",(key,)).fetchone()[0]!=p:
                            raise ValueError(f"Shard count mismatch: {key}")
                        if deep:
                            from landsat_mpc_scene_reuse import unpack_grid
                            grid=unpack_grid(result["grid"]) if result["grid"] else None
                            bands=set(decode(descriptor[0])["assets"])
                            actual_missing=Counter()
                            known=0
                            cells=set();content=sha256()
                            with closing(db.execute("SELECT row,col,native_pixel_id,raw FROM sparse_pixels WHERE scene_key=? ORDER BY row,col",(key,))) as rows:
                                for r,c,nid,raw in rows:
                                    values=decode(raw)
                                    if nid!=native_id(key,r,c) or not set(values)<=bands or any(v is not None and type(v) is not int for v in values.values()):
                                        raise ValueError(f"Invalid sparse pixel: {key}/{r}/{c}")
                                    cells.add((r,c));known+=len(values);actual_missing.update(bands-set(values))
                                    content_hash_update(content,[r,c,nid,values])
                            demand=set()
                            with closing(db.execute("SELECT id_text(p.pair_key),p.row,p.col,native_id(s.scene_key,p.row,p.col) FROM scene_results s JOIN center_data p USING(scene_id) WHERE s.scene_key=? ORDER BY p.pair_key",(key,))) as links, closing(g.execute("SELECT id_text(p.pair_key),r.lon,r.lat FROM scenes s JOIN pair_data p USING(scene_id) JOIN requests r USING(request_id) WHERE s.scene_key=? ORDER BY p.pair_key",(key,))) as pairs:
                                def verified_links():
                                    while expected_rows:=pairs.fetchmany(geometry_chunk):
                                        if grid is not None:
                                            from rasterio.warp import transform
                                            xs,ys=transform("EPSG:4326",grid.crs,[a[1] for a in expected_rows],[a[2] for a in expected_rows])
                                            expected_centers=[grid.index(x,y) for x,y in zip(xs,ys)]
                                        else:
                                            expected_centers=[(None,None)]*len(expected_rows)
                                        actual=links.fetchmany(len(expected_rows))
                                        for link,(pid,_,_),center in zip(actual,expected_rows,expected_centers,strict=True):
                                            if link[0]!=pid or tuple(link[1:3])!=center:
                                                raise ValueError(f"Original coordinate / native center mismatch: {pid}")
                                            yield link,pid
                                    if links.fetchone() is not None:raise ValueError("Unexpected extra pair center")
                                for (pid,r,c,nid),expected_id in verified_links():
                                    if pid!=expected_id:raise ValueError(f"Pair center identity mismatch: {pid}")
                                    content_hash_update(content,[pid,r,c,nid])
                                    if grid is None:
                                        if (r,c,nid)!=(None,None,None):raise ValueError("Unresolved center has coordinates")
                                    else:
                                        if r is None or c is None or nid!=native_id(key,r,c):raise ValueError("Invalid center")
                                        radius=result["neighborhood_size"]//2
                                        demand.update((r+dy,c+dx) for dy in range(-radius,radius+1) for dx in range(-radius,radius+1))
                            if demand!=cells:raise ValueError(f"Scene native coverage differs: {key}")
                            if content.hexdigest()!=result.get("content_sha256"):
                                raise ValueError(f"Scene content checksum differs: {key}")
                            if (dict(actual_missing) if grid else None)!=result["missing_band_cells"]:
                                raise ValueError(f"Missing band counts disagree: {key}")
                            if grid is None:
                                if n or known:raise ValueError("Unresolved scene contains native values")
                                expected_status="retryable_failed" if any(e.get("retryable") for e in result["issues"].values()) else "permanent_failed"
                            elif not actual_missing:
                                expected_status="complete"
                            elif known:
                                expected_status="partial"
                            else:
                                expected_status="retryable_failed" if any(e.get("retryable") for e in result["issues"].values()) else "permanent_failed"
                            if result["status"]!=expected_status:
                                raise ValueError(f"False scene state: {key}")
                            if grid is not None and set(actual_missing)!=set(result["issues"]):
                                raise ValueError("Unexplained or obsolete missing band issue")
                            counts["spatially_verified_centers"]+=p if grid is not None else 0
                            counts["known_band_cells"]+=known
                            counts["missing_band_cells"]+=sum(actual_missing.values())
                        counts[result["status"]]+=1
                        counts["cells"]+=n;counts["pairs"]+=p
                        identity.update(key.encode());identity.update(blob)
                        shard_identity.update(key.encode());shard_identity.update(blob)
                counts["pending_scenes"]+=db.execute("SELECT count(*) FROM pending_scenes").fetchone()[0]
            shards[path.name]={"revision":shard_identity.hexdigest(),
                               "counts":dict(counts-before),"physical_bytes":disk_bytes(path)}
    processed=sum(counts[s] for s in STATES)
    if processed>total:raise ValueError("More published scenes than graph scenes")
    return {"total_scenes":total,"processed_scenes":processed,"unprocessed_scenes":total-processed,
            "counts":dict(counts),"all_processed":processed==total,
            "all_complete":counts["complete"]==total,"revision":identity.hexdigest(),
            "deep":deep,"shards":shards}
