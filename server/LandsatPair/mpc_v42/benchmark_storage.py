"""Same-data storage benchmark for V4.2; no remote STAC or raster reads.
The historical fixture uses published candidates (not a new full discovery run).
All test databases are isolated, temporary, and never used by production.
"""
from pathlib import Path
from contextlib import closing
from collections import defaultdict, Counter
import hashlib, json, sqlite3, tempfile, time, runpy, zlib, random, os, threading
import pyarrow as pa
import pyarrow.parquet as pq

from sqlite_pages import btree_pages
HERE=Path(__file__).resolve().parent
ROOT=HERE.parent
runpy.run_path(str(HERE/"landsat_mpc_v42_complete.py"),run_name="v42_benchmark")
import landsat_mpc_pipeline as mpc
import landsat_mpc_optimized as v2
import landsat_mpc_scene_reuse as reuse
from graph_v4 import open_graph,encode,decode,pack_table,scene_descriptor,PAIR_FIELDS
from extract_v4 import open_shard,native_id
from storage_v42 import id_pack,id_text,pack_relation,pack_raw,pack_scene,TIME_FIELDS,BANDS

mpc.load_backend()

SOURCE=ROOT/"mpc_v411/capacity_cached_myygnmht/graph.sqlite"
OLD=ROOT/"mpc_hourly_ph_alk_v2"
CATALOG=ROOT/"mpc_v3/data_v32/catalog.sqlite"
REQUESTS=ROOT/"hourly_tables_20261202/hourly_tables_20261202/requests/ph_alk"
OUT=HERE/"benchmarks"

def ro(path):
    return sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=5)

def bytes_at(path):
    total=0
    for suffix in ("","-wal","-shm","-journal"):
        try:total+=Path(str(path)+suffix).stat().st_size
        except FileNotFoundError:pass
    return total

def rss():
    # Windows working-set size, sampled rather than a claimed exact process peak.
    import ctypes
    from ctypes import wintypes
    class Counters(ctypes.Structure):
        _fields_=[("cb",wintypes.DWORD),("PageFaultCount",wintypes.DWORD)]+[
            (x,ctypes.c_size_t) for x in ("PeakWorkingSetSize","WorkingSetSize","QuotaPeakPagedPoolUsage",
             "QuotaPagedPoolUsage","QuotaPeakNonPagedPoolUsage","QuotaNonPagedPoolUsage","PagefileUsage","PeakPagefileUsage")]
    c=Counters();c.cb=ctypes.sizeof(c)
    get_process=ctypes.windll.kernel32.GetCurrentProcess
    get_process.restype=wintypes.HANDLE
    info=ctypes.windll.psapi.GetProcessMemoryInfo
    info.argtypes=[wintypes.HANDLE,ctypes.POINTER(Counters),wintypes.DWORD]
    info.restype=wintypes.BOOL
    if info(get_process(),ctypes.byref(c),c.cb):
        return c.WorkingSetSize
    return None

class Measure:
    def __init__(self,paths):
        self.paths=paths;self.peak=0;self.peak_rss=0;self.stop=threading.Event()
    def sample(self):
        self.peak=max(self.peak,sum(bytes_at(p) for p in self.paths))
        self.peak_rss=max(self.peak_rss,rss() or 0)
    def watch(self):
        while not self.stop.wait(0.01):self.sample()
    def __enter__(self):
        self.sample();self.t=time.perf_counter();self.cpu=time.process_time()
        self.thread=threading.Thread(target=self.watch,daemon=True);self.thread.start()
        return self
    def __exit__(self,*exc):
        self.stop.set();self.thread.join();self.sample()
        self.metrics={"write_wall_s":time.perf_counter()-self.t,"write_cpu_s":time.process_time()-self.cpu,
                      "sampled_peak_bytes":self.peak,"sampled_peak_process_rss_bytes":self.peak_rss}

def old_graph_schema():
    with closing(ro(SOURCE)) as db:
        return [s for s, in db.execute("SELECT sql FROM sqlite_master WHERE sql IS NOT NULL AND type IN ('table','index') ORDER BY rowid")]

def original_fixture():
    with closing(ro(SOURCE)) as db:
        batches=db.execute("SELECT * FROM batches ORDER BY batch_id").fetchall()
        scenes=dict(db.execute("SELECT scene_key,descriptor FROM scenes"))
        pairs=db.execute("SELECT * FROM pairs ORDER BY batch_id,scene_key,pair_id").fetchall()
    assert len(batches)==1 and batches[0][-2]==2048
    return batches,scenes,pairs

def append_history(batches,scenes,pairs,paths):
    """Rebuild pre-extraction descriptors from exact cached STAC item, never guessed hrefs."""
    by_tile=defaultdict(dict);items={}
    for path in paths:
        obs=pq.read_table(path/"observations.parquet")
        obs_by_id={x["record_id"]:x for x in obs.to_pylist()}
        cand=pq.read_table(path/"candidate_scenes.parquet").to_pylist()
        for p in cand:
            asset=p["asset_id"]
            if asset in items:continue
            o=obs_by_id[p["record_id"]]
            w=mpc.INDEX_TILE_DEGREES
            x=min(int((o["longitude"]+180)//w),360//w-1)
            y=min(int((o["latitude"]+90)//w),180//w-1)
            tile=f"{mpc.PIPELINE_VERSION}/{mpc.COLLECTION}/{w}/{x}/{y}/{p['acquisition_utc']:%Y-%m}"
            raw=json.loads(p["image_properties_json"])
            by_tile[tile][raw["stac_item_id"]]=(asset,p["product_id"],p["image_properties_json"])
            items[asset]=None
    print("Historical STAC assets",len(items),"tile partitions",len(by_tile),flush=True)
    with closing(ro(CATALOG)) as db:
        for tile,need in by_tile.items():
            cached=db.execute("SELECT items FROM tiles WHERE key=?",(tile,)).fetchone()
            if cached is None:raise ValueError(f"Missing cached tile {tile}")
            for raw in json.loads(zlib.decompress(cached[0])):
                if raw["id"] not in need:continue
                asset,product,properties=need[raw["id"]]
                metadata,assets=mpc.scene_metadata(mpc.Item.from_dict(raw))
                if metadata[1]["LANDSAT_PRODUCT_ID"]!=product or mpc.json_text(metadata[0])!=properties:
                    raise ValueError(f"Cached product identity mismatch {asset}")
                items[asset]=assets
    if any(v is None for v in items.values()):raise ValueError("Unresolved cached asset")
    for path in paths:
        m=json.loads((path/"run_manifest.json").read_text(encoding="utf-8"))
        loc=m["source"]
        obs=pq.read_table(path/"observations.parquet")
        obs_by_id={x["record_id"]:x for x in obs.to_pylist()}
        first=loc["first_row"];count=loc["input_rows"]
        source=REQUESTS/loc["file"]
        original=pq.read_table(source,columns=["record_id"]).slice(first-1,count)
        refs=[[1,first+i,r] for i,r in enumerate(original["record_id"].to_pylist())]
        assert len(refs)==count
        cand=pq.read_table(path/"candidate_scenes.parquet").to_pylist()
        bid=len(batches)+1
        anom=pq.read_table(path/"input_anomalies.parquet") if (path/"input_anomalies.parquet").exists() else None
        batches.append((bid,"ph_alk",path.name,encode(loc),encode(refs),pack_table(obs),pack_table(anom),count,len(cand)))
        for p in cand:
            assets=items[p["asset_id"]]
            p.update(grid_crs=None,grid_transform=None,bands=list(assets),unaligned_bands=[])
            key=reuse.scene_key(p,assets);desc=encode(scene_descriptor(p,assets))
            if key in scenes and decode(scenes[key])!=decode(desc):raise ValueError("Shared descriptor conflict")
            scenes[key]=desc
            rel=encode({k:p[k] for k in PAIR_FIELDS if k not in ("pair_id","record_id")})
            o=obs_by_id[p["record_id"]]
            pairs.append((p["pair_id"],bid,key,p["record_id"],o["longitude"],o["latitude"],rel))
    pairs.sort(key=lambda p:(p[1],p[2],p[0]))
    assert len({p[0] for p in pairs})==len(pairs)
    return batches,scenes,pairs

def make_compact_meta(db,batches,scenes,pairs):
    db.executemany("INSERT INTO batches VALUES (?,?,?,?,?,?,?,?,?)",batches)
    db.executemany("INSERT INTO scenes(scene_key,descriptor) VALUES (?,?)",((k,pack_scene(decode(v))) for k,v in sorted(scenes.items())))
    sids=dict(db.execute("SELECT scene_key,scene_id FROM scenes"))
    requests={}
    for _,b,k,r,x,y,_ in pairs:
        ident=(b,r)
        if ident not in requests:
            req=db.execute("INSERT INTO requests(record_key,lon,lat) VALUES (?,?,?)",(id_pack(r),x,y)).lastrowid
            requests[ident]=(req,x,y)
        elif requests[ident][1:]!=(x,y):raise ValueError("Request coordinate conflict")
    return [(id_pack(p),b,sids[k],requests[b,r][0],pack_relation(decode(rel))) for p,b,k,r,x,y,rel in pairs]

def checked_graph(path,mode,data):
    batches,scenes,pairs=data
    expected={p:(b,k,r,x,y,decode(rel)) for p,b,k,r,x,y,rel in pairs}
    writer=sqlite3.connect if mode=="old" else open_graph
    with Measure([path]) as m:
        with closing(writer(path)) as db:
            if mode=="old":
                db.execute("PRAGMA journal_mode=WAL");db.execute("PRAGMA synchronous=FULL")
                for ddl in old_graph_schema():db.execute(ddl)
                with db:
                    db.executemany("INSERT INTO batches VALUES (?,?,?,?,?,?,?,?,?)",batches)
                    db.executemany("INSERT INTO scenes VALUES (?,?)",sorted(scenes.items()))
                for batch in batches:
                    with db:db.executemany("INSERT INTO pairs VALUES (?,?,?,?,?,?,?)",
                        (p for p in pairs if p[1]==batch[0]))
                    m.sample()
            else:
                with db:compact=make_compact_meta(db,batches,scenes,pairs)
                for batch in batches:
                    with db:db.executemany("INSERT INTO pair_data VALUES (?,?,?,?,?)",
                        (p for p in compact if p[1]==batch[0]))
                    m.sample()
            db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    with closing(writer(path)) as db:
        actual={p:(b,k,r,x,y,decode(rel)) for p,b,k,r,x,y,rel in db.execute("SELECT * FROM pairs")}
        assert actual==expected
        assert {k:decode(v) for k,v in db.execute("SELECT scene_key,descriptor FROM scenes")}=={k:decode(v) for k,v in scenes.items()}
        assert db.execute("SELECT * FROM batches ORDER BY batch_id").fetchall()==batches
        assert db.execute("PRAGMA integrity_check").fetchall()==[("ok",)]
        assert not db.execute("PRAGMA foreign_key_check").fetchone()
        keys=random.Random(7).sample(sorted(scenes),min(256,len(scenes)))
        t=time.perf_counter();n=0
        for key in keys:
            rows=db.execute("SELECT pair_id,record_id,lon,lat,relation FROM pairs WHERE scene_key=?",(key,)).fetchall()
            n+=len(rows)
            for p,r,x,y,rel in rows:assert expected[p][1:]==(key,r,x,y,decode(rel))
        scene_seconds=time.perf_counter()-t
        t=time.perf_counter();n_batch=0
        for batch in batches:
            rows=db.execute("SELECT p.pair_id,p.scene_key,p.record_id,p.lon,p.lat,p.relation,s.descriptor "
                "FROM pairs p JOIN scenes s USING(scene_key) WHERE p.batch_id=?",(batch[0],)).fetchall()
            n_batch+=len(rows)
            for p,k,r,x,y,rel,desc in rows:assert expected[p]==(batch[0],k,r,x,y,decode(rel)) and decode(desc)==decode(scenes[k])
        batch_seconds=time.perf_counter()-t
        plan=db.execute("EXPLAIN QUERY PLAN SELECT pair_id,record_id,lon,lat FROM pairs WHERE scene_key=?",(keys[0],)).fetchall()
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    result={**m.metrics,"bytes":path.stat().st_size,"scene_lookup_count":len(keys),"scene_lookup_rows":n,
            "scene_lookup_s":scene_seconds,"batch_lookup_rows":n_batch,"batch_lookup_s":batch_seconds,
            "scene_query_plan":plan,"pages":btree_pages(path),"logical_equality":True}
    return result

PAIR_ARROW=pa.schema([("pair_key",pa.binary(12)),("batch_id",pa.int64()),("scene_id",pa.int64()),("request_id",pa.int64()),
                     ("product_pair_id",pa.binary(12)),("time_basis",pa.string()),("other_versions",pa.list_(pa.string())),
                     *[(k,pa.float64()) for k in TIME_FIELDS]])
def column_pair(row):
    p,b,s,r,blob=row;rel=decode(blob)
    return {"pair_key":p,"batch_id":b,"scene_id":s,"request_id":r,
            **rel,"product_pair_id":id_pack(rel["product_pair_id"])}
def row_relation(row):
    return {"product_pair_id":id_text(row["product_pair_id"]),"time_basis":row["time_basis"],
            "other_versions":row["other_versions"],**{k:row[k] for k in TIME_FIELDS}}

def write_columnar(path,table,kind,group=4096):
    if kind=="parquet":
        pq.write_table(table,path,compression="zstd",compression_level=3,row_group_size=group)
    else:
        with pa.OSFile(str(path),"wb") as f,pa.ipc.new_file(f,table.schema,
                options=pa.ipc.IpcWriteOptions(compression="zstd")) as w:
            for batch in table.to_batches(max_chunksize=group):w.write_batch(batch)
    # Flush and publish in the isolated prototype. Recovery protocol is not selected for production.
    with path.open("r+b") as f:os.fsync(f.fileno())

class ColumnReader:
    def __init__(self,path,kind):
        self.kind=kind
        self.source=None
        if kind=="parquet":self.reader=pq.ParquetFile(path)
        else:
            self.source=pa.memory_map(str(path),"r")
            self.reader=pa.ipc.open_file(self.source)
    def group(self,i):
        if self.kind=="parquet":return self.reader.read_row_group(i)
        return pa.Table.from_batches([self.reader.get_batch(i)])
    def close(self):
        if self.kind=="parquet":self.reader.close()
        if self.source:self.source.close()

def hybrid_graph(path,column_path,kind,data):
    batches,scenes,pairs=data
    expected={p:(b,k,r,x,y,decode(rel)) for p,b,k,r,x,y,rel in pairs}
    with Measure([path,column_path]) as m,closing(open_graph(path)) as db:
        with db:compact=make_compact_meta(db,batches,scenes,pairs)
        compact.sort(key=lambda p:(p[2],p[0]))
        db.execute("CREATE TABLE pair_index(pair_key BLOB PRIMARY KEY,batch_id INTEGER NOT NULL,scene_id INTEGER NOT NULL,rg INTEGER NOT NULL,slot INTEGER NOT NULL) WITHOUT ROWID")
        db.execute("CREATE INDEX hybrid_scene ON pair_index(scene_id,pair_key)")
        db.execute("CREATE INDEX hybrid_batch ON pair_index(batch_id,scene_id,pair_key)")
        table=pa.Table.from_pylist([column_pair(p) for p in compact],schema=PAIR_ARROW).combine_chunks()
        write_columnar(column_path,table,kind)
        with db:db.executemany("INSERT INTO pair_index VALUES (?,?,?,?,?)",((p[0],p[1],p[2],i//4096,i%4096) for i,p in enumerate(compact)))
        m.sample();db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    with closing(open_graph(path,True)) as db,closing(ColumnReader(column_path,kind)) as reader:
        sids={i:k for k,i in db.execute("SELECT scene_key,scene_id FROM scenes")}
        reqs={i:(id_text(k),x,y) for i,k,x,y in db.execute("SELECT * FROM requests")}
        def fetch(where,param):
            groups=defaultdict(list)
            for p,b,s,g,i in db.execute("SELECT * FROM pair_index WHERE "+where+"=?",(param,)):
                groups[g].append((i,p,b,s))
            n=0
            for g,items in groups.items():
                rows=reader.group(g).take(pa.array([x[0] for x in items],type=pa.int64())).to_pylist()
                for row,(_,p,b,s) in zip(rows,items,strict=True):
                    assert (row["pair_key"],row["batch_id"],row["scene_id"])==(p,b,s)
                    r,x,y=reqs[row["request_id"]]
                    assert expected[p.hex()]==(b,sids[s],r,x,y,row_relation(row))
                    n+=1
            return n
        keys=random.Random(7).sample(sorted(scenes),min(256,len(scenes)))
        keymap={k:i for i,k in sids.items()}
        t=time.perf_counter();n=sum(fetch("scene_id",keymap[k]) for k in keys);scene_seconds=time.perf_counter()-t
        t=time.perf_counter();n_batch=sum(fetch("batch_id",b[0]) for b in batches);batch_seconds=time.perf_counter()-t
        assert n_batch==len(pairs)
        assert db.execute("PRAGMA integrity_check").fetchall()==[("ok",)]
        plan=db.execute("EXPLAIN QUERY PLAN SELECT * FROM pair_index WHERE scene_id=?",(keymap[keys[0]],)).fetchall()
    return {**m.metrics,"bytes":path.stat().st_size+column_path.stat().st_size,"sqlite_bytes":path.stat().st_size,
            "column_bytes":column_path.stat().st_size,"scene_lookup_count":len(keys),"scene_lookup_rows":n,
            "scene_lookup_s":scene_seconds,"batch_lookup_rows":n_batch,"batch_lookup_s":batch_seconds,
            "scene_query_plan":plan,"pages":btree_pages(path),"logical_equality":True}

OLD_SPARSE="""
CREATE TABLE scene_results(scene_key TEXT PRIMARY KEY,descriptor BLOB NOT NULL,cell_count INTEGER NOT NULL,pair_count INTEGER NOT NULL,issue_count INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE sparse_pixels(scene_key TEXT NOT NULL REFERENCES scene_results(scene_key),row INTEGER NOT NULL,col INTEGER NOT NULL,native_pixel_id TEXT NOT NULL UNIQUE,raw BLOB NOT NULL,PRIMARY KEY(scene_key,row,col)) WITHOUT ROWID;
CREATE TABLE pair_centers(pair_id TEXT PRIMARY KEY,scene_key TEXT NOT NULL REFERENCES scene_results(scene_key),row INTEGER,col INTEGER,native_pixel_id TEXT) WITHOUT ROWID;
CREATE INDEX centers_scene ON pair_centers(scene_key,pair_id);
CREATE TABLE pending_scenes(scene_key TEXT PRIMARY KEY,descriptor BLOB NOT NULL) WITHOUT ROWID;
CREATE TABLE pending_blocks(scene_key TEXT NOT NULL REFERENCES pending_scenes(scene_key),band TEXT NOT NULL,block_row INTEGER NOT NULL,block_col INTEGER NOT NULL,cells BLOB NOT NULL,PRIMARY KEY(scene_key,band,block_row,block_col)) WITHOUT ROWID;
"""
def sparse_fixture(data,paths):
    _,scenes,pairs=data
    by_pair={p[0]:p[2] for p in pairs}
    cells=defaultdict(dict);centers=defaultdict(dict);all_count=0
    for path in paths:
        cols=["pair_id","pixel_number","row","col",*v2.RAW_COLUMNS.values()]
        with closing(pq.ParquetFile(path/"native_pixels.parquet")) as pf:
            for batch in pf.iter_batches(batch_size=8192,columns=cols):
                for p in batch.to_pylist():
                    key=by_pair[p["pair_id"]]
                    row,col=p["row"],p["col"];all_count+=1
                    if p["pixel_number"]==5:centers[key][p["pair_id"]]=(row,col)
                    if row is None or col is None:continue
                    raw=cells[key].setdefault((row,col),{})
                    for band,column in v2.RAW_COLUMNS.items():
                        if p[column] is not None:
                            if band in raw and raw[band]!=p[column]:raise ValueError("Conflicting historical pixel value")
                            raw[band]=p[column]
    # Scene descriptor is a consistent fixture descriptor, not a published complete scene.
    descriptors={key:encode({"fixture":"historical non-null only","scene":decode(scenes[key])["pair"]["product_id"]})
                 for key in centers}
    return cells,centers,descriptors,all_count

def sparse_db(path,mode,fixture):
    cells,centers,desc,all_count=fixture
    writer=sqlite3.connect if mode=="old" else open_shard
    with Measure([path]) as m,closing(writer(path)) as db:
        if mode=="old":
            db.execute("PRAGMA journal_mode=WAL");db.execute("PRAGMA synchronous=FULL");db.executescript(OLD_SPARSE)
        for key in sorted(centers):
            with db:
                n,p=len(cells[key]),len(centers[key])
                if mode=="old":
                    db.execute("INSERT INTO scene_results VALUES (?,?,?,?,?)",(key,desc[key],n,p,0))
                    db.executemany("INSERT INTO sparse_pixels VALUES (?,?,?,?,?)",
                        ((key,r,c,native_id(key,r,c),encode(raw)) for (r,c),raw in cells[key].items()))
                    db.executemany("INSERT INTO pair_centers VALUES (?,?,?,?,?)",
                        ((pid,key,r,c,None if r is None else native_id(key,r,c)) for pid,(r,c) in centers[key].items()))
                else:
                    sid=db.execute("INSERT INTO scene_results(scene_key,descriptor,cell_count,pair_count,issue_count) VALUES (?,?,?,?,?)",
                        (key,desc[key],n,p,0)).lastrowid
                    db.executemany("INSERT INTO pixel_data VALUES (?,?,?,?)",((sid,r,c,pack_raw(raw)) for (r,c),raw in cells[key].items()))
                    db.executemany("INSERT INTO center_data VALUES (?,?,?,?)",((id_pack(pid),sid,r,c) for pid,(r,c) in centers[key].items()))
            if len(cells[key])>100:m.sample()
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    with closing(writer(path)) as db:
        t=time.perf_counter();n=0
        for key in sorted(centers):
            rows=db.execute("SELECT row,col,native_pixel_id,raw FROM sparse_pixels WHERE scene_key=?",(key,)).fetchall()
            assert {(r,c):decode(raw) for r,c,nid,raw in rows}==cells[key]
            assert all(nid==native_id(key,r,c) for r,c,nid,raw in rows)
            links=db.execute("SELECT pair_id,row,col,native_pixel_id FROM pair_centers WHERE scene_key=?",(key,)).fetchall()
            assert {pid:(r,c) for pid,r,c,nid in links}==centers[key]
            n+=len(rows)
        elapsed=time.perf_counter()-t
        assert db.execute("PRAGMA integrity_check").fetchall()==[("ok",)]
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    return {**m.metrics,"bytes":path.stat().st_size,"scenes":len(centers),"unique_cells":n,
            "pair_centers":sum(map(len,centers.values())),"legacy_pixel_rows":all_count,
            "known_band_values":sum(len(raw) for group in cells.values() for raw in group.values()),
            "codec_fallback_cells":sum(not pack_raw(raw).startswith(b"P2") for group in cells.values() for raw in group.values()),
            "scene_scan_verify_s":elapsed,"pages":btree_pages(path),"logical_equality":True}

def main():
    OUT.mkdir(exist_ok=True)
    report={"scope":"same data; no remote reads; compact and hybrid prototypes; one sparse DB, no shard-count multiplication"}
    with tempfile.TemporaryDirectory(prefix="storage_benchmark_",dir=HERE) as tmp:
        t=Path(tmp);snap=t/"original.sqlite"
        with closing(ro(SOURCE)) as src,closing(sqlite3.connect(snap)) as dest:src.backup(dest)
        report["original_sample_pages"]=btree_pages(snap)
        print("Original page accounting",json.dumps(report["original_sample_pages"],ensure_ascii=False),flush=True)
        data=original_fixture()
        for name in ("actual_2048","published_8192"):
            if name=="published_8192":
                try:data=append_history(*data,sorted((OLD/"batches").glob("batch_*"))[1:4])
                except Exception as e:
                    report["larger_fixture_error"]=repr(e)
                    print("Larger fixture blocked:",repr(e),flush=True);break
            b,s,p=data
            result={"requests":sum(x[-2] for x in b),"scenes":len(s),"pairs":len(p),"batches":len(b)}
            print("Graph fixture",name,result,flush=True)
            for mode in ("old","compact"):
                result[mode]=checked_graph(t/(name+"_"+mode+".sqlite"),mode,data)
                print(name,mode,result[mode]["bytes"],result[mode]["write_wall_s"],flush=True)
            for kind in ("parquet","arrow"):
                result[kind]=hybrid_graph(t/(name+"_"+kind+".sqlite"),t/(name+"."+kind),kind,data)
                print(name,kind,result[kind]["bytes"],result[kind]["scene_lookup_s"],flush=True)
            result["scene_payload_bytes"]={"original":sum(map(len,s.values())),"dictionary_or_plain":sum(len(pack_scene(decode(v))) for v in s.values())}
            report[name]=result
            (OUT/"storage_benchmark.json").write_text(json.dumps(report,indent=2,ensure_ascii=False),encoding="utf-8")
        # Sparse data use only published batches contained in the verified fixture.
        paths=sorted((OLD/"batches").glob("batch_*"))[:len(data[0])]
        fixture=sparse_fixture(data,paths)
        report["sparse"]={}
        for mode in ("old","compact"):
            result=sparse_db(t/("sparse_"+mode+".sqlite"),mode,fixture)
            report["sparse"][mode]=result
            print("Sparse",mode,{k:v for k,v in result.items() if k!="pages"},flush=True)
        (OUT/"storage_benchmark.json").write_text(json.dumps(report,indent=2,ensure_ascii=False),encoding="utf-8")
    print("BENCHMARK COMPLETE",OUT/"storage_benchmark.json",flush=True)

if __name__=="__main__":main()
