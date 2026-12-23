"""Build from fixed V4.2 science/storage modules; only selected hooks change."""
from pathlib import Path
import ast,hashlib
HERE=Path(__file__).resolve().parent
BASE=HERE/"v42_base.py"
assert hashlib.sha256(BASE.read_bytes()).hexdigest()=="a540d5e0771ce7bbb9b4f76a7072ce023ddae2c44142eff98b55f8067026100b"
source=BASE.read_text(encoding="utf-8")
mods={}
for n in ast.parse(source).body:
    if isinstance(n,ast.Expr) and isinstance(n.value,ast.Call) and isinstance(n.value.func,ast.Name) and n.value.func.id=="_load_embedded_module":
        name,code=(ast.literal_eval(x) for x in n.value.args);mods[name]=code
assert len(mods)==13
def rep(s,a,b):
    assert s.count(a)==1,(a,s.count(a))
    return s.replace(a,b)
s=mods["storage_v42"]
s=rep(s,'''CREATE TABLE IF NOT EXISTS pending_scenes (
 scene_key TEXT PRIMARY KEY,descriptor BLOB NOT NULL);''','''CREATE TABLE IF NOT EXISTS source_evidence (
 evidence_key BLOB PRIMARY KEY, evidence BLOB NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS gee_source_data (
 scene_id INTEGER NOT NULL REFERENCES scene_results(scene_id),band TEXT NOT NULL,
 block_row INTEGER NOT NULL,block_col INTEGER NOT NULL,evidence_key BLOB NOT NULL REFERENCES source_evidence(evidence_key),
 cells BLOB NOT NULL,PRIMARY KEY(scene_id,band,block_row,block_col,evidence_key)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS pending_gee_sources (
 scene_key TEXT NOT NULL,band TEXT NOT NULL,block_row INTEGER NOT NULL,block_col INTEGER NOT NULL,
 evidence_key BLOB NOT NULL REFERENCES source_evidence(evidence_key),cells BLOB NOT NULL,
 PRIMARY KEY(scene_key,band,block_row,block_col,evidence_key)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS pending_scenes (
 scene_key TEXT PRIMARY KEY,descriptor BLOB NOT NULL);''')
s=rep(s,'("writer",[data/"writer.sqlite"])','("writer",[data/"writer.sqlite"]),("dispatch",[data/"dispatch.sqlite"])')
s=rep(s, "def require_space(path,min_free_gib,estimated_bytes=0):",
      "class StorageReserveError(OSError):\n    pass\n\n\ndef require_space(path,min_free_gib,estimated_bytes=0):")
s=rep(s, 'raise OSError(f"Storage guard:', 'raise StorageReserveError(f"Storage guard:')
mods["storage_v42"]=s
s=mods["extract_v4"]
s=rep(s,'from hashlib import sha256','from hashlib import sha256')
s=rep(s,'if version!=42 and (readonly or db.execute("SELECT 1 FROM sqlite_master WHERE type=\'table\' LIMIT 1").fetchone()):','if version!=43 and (readonly or db.execute("SELECT 1 FROM sqlite_master WHERE type=\'table\' LIMIT 1").fetchone()):')
s=rep(s,'if version==42:return db','if version==43:return db')
s=rep(s,'db.execute("PRAGMA user_version=42")','db.execute("PRAGMA user_version=43")')
s=rep(s,'def checkpoint_band(path,lock,key,reference,grids,band=None,delta=None,*,retry_permanent=False,min_free_gib=0):',
'''def checkpoint_band(path,lock,key,reference,grids,band=None,delta=None,*,retry_permanent=False,min_free_gib=0,source=None):''')
s=rep(s,'''                       "DO UPDATE SET cells=excluded.cells",(*identity,encode(merged)))


def previous_result''','''                       "DO UPDATE SET cells=excluded.cells",(*identity,encode(merged)))
        if source is not None and blocks:
            evidence=mpc.json_text(source).encode("utf-8")
            eid=sha256(evidence).digest()
            db.execute("INSERT OR IGNORE INTO source_evidence VALUES (?,?)",(eid,encode(source)))
            if decode(db.execute("SELECT evidence FROM source_evidence WHERE evidence_key=?",(eid,)).fetchone()[0])!=source:
                raise ValueError("Source evidence hash conflict")
            for address,raw in blocks.items():
                # Out-of-grid nulls are derived locally, not fetched from GEE.
                labels={label for label in raw if 0<=int(label.split(",")[0])<source["grid"]["height"]
                        and 0<=int(label.split(",")[1])<source["grid"]["width"]}
                if not labels:continue
                identity=(key,band,*address,eid)
                old=db.execute("SELECT cells FROM pending_gee_sources WHERE scene_key=? AND band=? AND block_row=? AND block_col=? AND evidence_key=?",identity).fetchone()
                if old:labels.update(decode(old[0]))
                db.execute("INSERT INTO pending_gee_sources VALUES (?,?,?,?,?,?) ON CONFLICT(scene_key,band,block_row,block_col,evidence_key) DO UPDATE SET cells=excluded.cells",(*identity,encode(sorted(labels))))


def previous_result''')
s=rep(s,'''                def flush_blocks():
                    nonlocal blocks,last_commit''','''                source=reader.source_info(band) if hasattr(reader,"source_info") else None
                def flush_blocks():
                    nonlocal blocks,last_commit''')
s=rep(s,'''checkpoint_band(path,lock,key,reference,grids,band,buffered,retry_permanent=retry_permanent,min_free_gib=getattr(args,"min_free_gib",0))''',
'''checkpoint_band(path,lock,key,reference,grids,band,buffered,retry_permanent=retry_permanent,min_free_gib=getattr(args,"min_free_gib",0),source=source)''')
s=rep(s,'''checkpoint_band(path,lock,key,reference,grids,band,delta,retry_permanent=retry_permanent,min_free_gib=getattr(args,"min_free_gib",0))''',
'''checkpoint_band(path,lock,key,reference,grids,band,delta,retry_permanent=retry_permanent,min_free_gib=getattr(args,"min_free_gib",0),source=source)''')
s=rep(s,'''                "backend":getattr(args,"backend","mpc")}''','''                "backend":getattr(args,"backend","mpc"),"task_token":getattr(args,"task_token",None),
                "default_provider":"mpc","product_id":descriptor["pair"]["product_id"]}''')
s=rep(s,'''            db.execute("DELETE FROM pending_blocks WHERE scene_key=?",(key,))''','''            # Provenance is moved in the SAME transaction as DN and scene state.
            for b,br,bc,eid,blob in db.execute("SELECT band,block_row,block_col,evidence_key,cells FROM pending_gee_sources WHERE scene_key=?",(key,)).fetchall():
                identity=(scene_id,b,br,bc,eid)
                prior=db.execute("SELECT cells FROM gee_source_data WHERE scene_id=? AND band=? AND block_row=? AND block_col=? AND evidence_key=?",identity).fetchone()
                cells=set(decode(blob))
                if prior:cells.update(decode(prior[0]))
                db.execute("INSERT INTO gee_source_data VALUES (?,?,?,?,?,?) ON CONFLICT(scene_id,band,block_row,block_col,evidence_key) DO UPDATE SET cells=excluded.cells",(*identity,encode(sorted(cells))))
            evidence_hash,source_count=verify_sources(db,scene_id,values)
            result["source_sha256"]=evidence_hash
            result["gee_band_cells"]=source_count
            result["providers"]=(["mpc","gee"] if source_count and sum(map(len,values.values()))>source_count else ["gee"] if source_count else ["mpc"])
            db.execute("UPDATE scene_results SET descriptor=? WHERE scene_id=?",(encode(result),scene_id))
            db.execute("DELETE FROM pending_gee_sources WHERE scene_key=?",(key,))
            db.execute("DELETE FROM pending_blocks WHERE scene_key=?",(key,))''')
s=rep(s,'def previous_result(path,key):','''def verify_sources(db,scene_id,values):
    h=sha256();seen=set()
    for b,br,bc,eid,blob,evidence in db.execute("SELECT p.band,p.block_row,p.block_col,p.evidence_key,p.cells,e.evidence FROM gee_source_data p JOIN source_evidence e USING(evidence_key) WHERE scene_id=? ORDER BY p.band,p.block_row,p.block_col,p.evidence_key",(scene_id,)):
        source=decode(evidence);labels=decode(blob)
        if sha256(mpc.json_text(source).encode("utf-8")).digest()!=eid or source.get("backend")!="gee":
            raise ValueError("Invalid GEE source evidence")
        if labels!=sorted(set(labels)):raise ValueError("Invalid source cell list")
        for label in labels:
            r,c=map(int,label.split(","))
            if (r//256,c//256)!=(br,bc) or b not in values.get((r,c),{}) or (r,c,b) in seen:
                raise ValueError("Source attribution not unique or outside known cells")
            seen.add((r,c,b))
        content_hash_update(h,[b,br,bc,eid.hex(),labels])
    return h.hexdigest(),len(seen)


def previous_result(path,key):''')
s=rep(s,'        status,missing=scene_state(reference,values,bands,issues)',"""        metrics["valid_pixels"]=sum(any(v is not None for v in raw.values()) for raw in values.values())
        metrics["valid_band_values"]=sum(sum(v is not None for v in raw.values()) for raw in values.values())
        status,missing=scene_state(reference,values,bands,issues)""")
s=rep(s,'metrics["band_cells_newly_known"]+=sum(map(len,delta.values()))','metrics["band_cells_newly_known"]+=sum(map(len,delta.values()))\n                metrics["new_nonnull_band_cells"]+=sum(sum(v is not None for v in raw.values()) for raw in delta.values())')
s=rep(s,'    if content.hexdigest()!=previous["content_sha256"]:',"""        sid=db.execute("SELECT scene_id FROM scene_results WHERE scene_key=?",(key,)).fetchone()[0]
        source_hash,source_count=verify_sources(db,sid,values)
        if source_hash!=previous.get("source_sha256") or source_count!=previous.get("gee_band_cells"):
            raise ValueError("Previously published source evidence differs")
    if content.hexdigest()!=previous["content_sha256"]:""")
s=rep(s, 'from storage_v42 import configure,', 'from storage_v42 import StorageReserveError, configure,')
s=rep(s, 'def extract_scene(graph,store,key,descriptor,args,reader,cache,shard_locks):',
      'class SceneLimitError(MemoryError):\n    pass\n\n\ndef extract_scene(graph,store,key,descriptor,args,reader,cache,shard_locks):')
s=s.replace('raise MemoryError(f"Scene exceeds ', 'raise SceneLimitError(f"Scene exceeds ')
s=rep(s, 'raise OSError("Free disk below V4 extraction reserve.")',
      'raise StorageReserveError("Free disk below V4 extraction reserve.")')
mods["extract_v4"]=s
s=mods["reliability_v41"]
s=rep(s,'or result.get("backend")!="mpc"):','or result.get("backend") not in ("mpc","gee")):')
s=rep(s,'cells=set();content=sha256()','cells=set();content=sha256();raw_by_cell={}')
s=rep(s,'cells.add((r,c));known+=len(values);actual_missing.update(bands-set(values))',
        'cells.add((r,c));raw_by_cell[r,c]=values;known+=len(values);actual_missing.update(bands-set(values))')
s=rep(s,'if content.hexdigest()!=result.get("content_sha256"):', '''from extract_v4 import verify_sources
                            sid=db.execute("SELECT scene_id FROM scene_results WHERE scene_key=?",(key,)).fetchone()[0]
                            source_hash,source_count=verify_sources(db,sid,raw_by_cell)
                            if source_hash!=result.get("source_sha256") or source_count!=result.get("gee_band_cells"):
                                raise ValueError(f"Source attribution checksum differs: {key}")
                            if content.hexdigest()!=result.get("content_sha256"):''')
mods["reliability_v41"]=s
mods["dispatch_v434"]=(HERE/"dispatch_v434.py").read_text(encoding="utf-8")
entry=source.split("# ===== V4 entry =====\n",1)[1]
entry=rep(entry,'VERSION="4.2"','VERSION="4.3.4"')
entry=entry.replace('data_v42','data_v434').replace('mpc_v42','mpc_v434')
entry=rep(entry,'from storage_v42 import storage_metrics','from storage_v42 import storage_metrics\nfrom dispatch_v434 import schedule,load_config\nimport subprocess\nimport hashlib')
entry=rep(entry,'def free_check(path,minimum):','''def bundle_identity():
    h=hashlib.sha256()
    for name in (Path(__file__).name,"mpc_worker.py","gee_worker.py","gee_local.py"):
        h.update(name.encode());h.update(bytes.fromhex(mpc.file_sha256(HERE/name)))
    return h.hexdigest()

def old_writer_check():
    # Pilot snapshots may coexist with V3.2. Full production may not.
    cmd="Get-CimInstance Win32_Process -Filter \\"Name LIKE 'python%'\\" | Select-Object ProcessId,CommandLine | ConvertTo-Json -Compress"
    result=subprocess.run(["powershell.exe","-NoProfile","-Command",cmd],capture_output=True,text=True,timeout=30,check=True)
    records=__import__("json").loads(result.stdout or "[]")
    if isinstance(records,dict):records=[records]
    for item in records:
        line=item.get("CommandLine") or ""
        if "--execute" in line and ("landsat_mpc_v" in line.lower() or "landsat_mpc_optimized.py" in line.lower()) and item["ProcessId"]!=__import__("os").getpid():
            raise RuntimeError("Existing matching writer detected; manually stop production before full handoff. PID "+str(item["ProcessId"]))

def free_check(path,minimum):''')
entry=entry.replace('mpc.file_sha256(Path(__file__))','bundle_identity()')
entry=rep(entry,'parser.add_argument("--backend",choices=("mpc",),default="mpc",help="Verified native-grid backend; GEE is not implemented.")',
'''parser.add_argument("--backend",choices=("mpc",),default="mpc",help="Default provider; dynamic configuration controls execution pools.")
    parser.add_argument("--runtime-config",type=Path,default=HERE/"runtime_config.json")
    parser.add_argument("--allow-gee",action="store_true",help="Explicit future authorization; disabled for current MPC-only tests.")''')
entry=rep(entry,'    args.min_free_gib+=args.disk_guard_gib','''    configuration=load_config(args.runtime_config)
    if configuration["gee"]["enabled"] and not args.allow_gee:
        parser.error("GEE network not authorized for this invocation")
    args.min_free_gib=max(args.min_free_gib,configuration["global"]["min_free_gib"])
    args.disk_guard_gib=max(args.disk_guard_gib,configuration["global"]["disk_guard_gib"])
    args.min_free_gib+=args.disk_guard_gib
    pilot=args.pilot_rows_per_queue
    if (data/"run.json").exists():pilot=read_json(data/"run.json")["contract"].get("pilot_rows")
    if pilot is None:old_writer_check()''')
entry=rep(entry,'''            reader=CheckpointRaster(args)
            try:
                with FrozenBandCache(data/"pixels.sqlite") as cache:
                    summary=extract_all(graph,data/"sparse",args,reader,cache,args.max_scenes)
            finally:
                reader.close()''','''            with FrozenBandCache(data/"pixels.sqlite") as cache:
                summary=schedule(graph,data/"sparse",args,cache,args.max_scenes)''')
entry=rep(entry,'        if args.stage=="export":\n            free_check','''        if args.stage=="export":
            if not configuration["global"]["export_enabled"]:raise RuntimeError("Compatibility export disabled in runtime_config")
            free_check''')
header=source[:source.index("# ===== landsat_mpc_pipeline =====")]
header=header.replace("MPC V4.2","MPC/GEE V4.3.4")

mods["catalog_prefetch"]=(HERE/"catalog_prefetch.py").read_text(encoding="utf-8")
entry=rep(entry,'from dispatch_v434 import schedule,load_config',
          'from dispatch_v434 import schedule,load_config\nfrom contextlib import ExitStack\nfrom catalog_prefetch import ParallelCatalog')
entry=rep(entry,'as db, closing(sqlite3.connect(data/"catalog.sqlite",timeout=30)) as catdb:',
          'as db, closing(sqlite3.connect(data/"catalog.sqlite",timeout=30)) as catdb, ExitStack() as cleanup:')
entry=rep(entry,'        index=Catalog(catdb,mpc.INDEX_TILE_DEGREES,mpc.MAX_INDEX_PAGES,True,lazy=True)',
'''        catalog_workers=getattr(args,"catalog_workers",1)
        if catalog_workers>1:
            index=cleanup.enter_context(ParallelCatalog(
                catdb,mpc.INDEX_TILE_DEGREES,mpc.MAX_INDEX_PAGES,True,
                workers=catalog_workers,data_dir=data,min_free_gib=args.min_free_gib))
        else:
            index=Catalog(catdb,mpc.INDEX_TILE_DEGREES,mpc.MAX_INDEX_PAGES,True,lazy=True)''')
entry=rep(entry,'    configuration=load_config(args.runtime_config)',
          '    configuration=load_config(args.runtime_config)\n    args.catalog_workers=configuration["global"]["catalog_workers"]')
entry=rep(entry,'        return {"complete":complete,"new_batches":fresh,**counts,"wal_checkpoint":wal,"storage":storage_metrics(data)}',
          '        return {"complete":complete,"new_batches":fresh,**counts,"wal_checkpoint":wal,"catalog_workers":catalog_workers,"catalog_metrics":dict(getattr(index,"metrics",{})),"storage":storage_metrics(data)}')

chunks=[header]
for name,s in mods.items():
    assert "'''" not in s
    compile(s,name,"exec")
    chunks.append("# ===== "+name+" =====\n_load_embedded_module("+repr(name)+", r"+"'''"+s+"''')\n\n")
bundle="".join(chunks)+"# ===== V4 entry =====\n"+entry
compile(bundle,"landsat_mpc_v434_complete.py","exec")
target=HERE/"landsat_mpc_v434_complete.py"
if target.exists():
    if target.read_text(encoding="utf-8")!=bundle:
        import sys
        if len(sys.argv)!=3 or sys.argv[1]!="--replace" or hashlib.sha256(target.read_bytes()).hexdigest()!=sys.argv[2]:
            raise RuntimeError("Existing bundle differs; explicit matching hash required")
        temp=target.with_suffix(".new")
        with temp.open("x",encoding="utf-8",newline="\n") as f:f.write(bundle)
        temp.replace(target)
else:
    with target.open("x",encoding="utf-8",newline="\n") as f:f.write(bundle)
print("Bundle",len(bundle.splitlines()),target.stat().st_size,hashlib.sha256(target.read_bytes()).hexdigest(),flush=True)
