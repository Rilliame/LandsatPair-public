"""V3.2 scene-kernel baseline on exact same 12 scenes.
The original four modules are byte-identical to those embedded in V4.2.
This is NOT a reproduction of the full historical V3.2 batch/group pipeline.
"""
from pathlib import Path
from collections import Counter
from concurrent.futures import ThreadPoolExecutor,as_completed
from contextlib import closing
from types import SimpleNamespace as NS
from time import perf_counter,process_time
import argparse,ast,json,math,runpy,sqlite3,statistics,shutil
HERE=Path(__file__).resolve().parent
ROOT=HERE.parent
def modules(p):
    out={}
    for n in ast.parse(p.read_text(encoding="utf-8")).body:
        if isinstance(n,ast.Expr) and isinstance(n.value,ast.Call) and isinstance(n.value.func,ast.Name) and n.value.func.id=="_load_embedded_module":
            name,src=(ast.literal_eval(x) for x in n.value.args);out[name]=src
    return out
original=modules(ROOT/"mpc_v3/landsat_mpc_v32_complete.py")
base=modules(HERE/"v42_base.py")
for name in ("landsat_mpc_optimized","landsat_mpc_optimized_io","landsat_mpc_scene_reuse","cache_v3"):
    assert original[name]==base[name]
ns=runpy.run_path(str(HERE/"v42_base.py"),run_name="baseline_v32")
import landsat_mpc_pipeline as mpc
import landsat_mpc_optimized as v2
from landsat_mpc_scene_reuse import SceneJob
from landsat_mpc_optimized_io import RasterAccess
from cache_v3 import BatchedBandCache
from graph_v4 import open_graph,decode,recover_pair
from extract_v4 import shard_path,native_id
from storage_v42 import configure
mpc.load_backend()

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--pilot",type=Path,required=True);p.add_argument("--execute",action="store_true")
    a=p.parse_args();data=a.pilot.resolve()
    if not a.execute or not data.is_relative_to(HERE):p.error("Isolated authorized pilot required")
    contract=json.loads((data/"run.json").read_text())["contract"]
    if contract.get("pilot_rows") is None:raise ValueError("Not a pilot")
    reference=json.loads((data/"comparison_v42/comparison.json").read_text())
    keys=reference["same_scene_keys"]
    if not 1<=len(keys)<=32:raise ValueError("Pilot size cap")
    c=json.loads((HERE/"runtime_config.json").read_text());spec=c["mpc"]
    if c["gee"]["enabled"]:raise ValueError("MPC-only baseline")
    args=NS(workers=spec["workers"],cache_mb=spec["workers"]*spec["cache_mb"],handles=spec["workers"]*spec["handles"])
    ns["apply_science"](args,contract["science"]);args.attempts=spec["attempts"]
    out=data/"comparison_v32_kernel";out.mkdir(exist_ok=False)
    frozen=data/"pixels.sqlite";cachefile=out/"pixels.sqlite"
    shutil.copy2(frozen,cachefile)
    assert mpc.file_sha256(frozen)==mpc.file_sha256(cachefile)
    tasks=[]
    with closing(open_graph(data/"graph.sqlite",True)) as db:
        for key in keys:
            desc=decode(db.execute("SELECT descriptor FROM scenes WHERE scene_key=?",(key,)).fetchone()[0])
            records={};pairs=[]
            for pid,rid,lon,lat,rel in db.execute("SELECT pair_id,record_id,lon,lat,relation FROM pairs WHERE scene_key=?",(key,)):
                pairs.append(recover_pair(desc,{**decode(rel),"pair_id":pid,"record_id":rid}))
                records[rid]={"longitude":lon,"latitude":lat}
            tasks.append((key,SceneJob(desc["assets"],pairs=pairs),records))
    reader=RasterAccess(args);begin=perf_counter();cpu=process_time();rows=[];first=None;different=[]
    try:
        # Same batch-cache writer mechanism as running V3.2, but isolated snapshot.
        with BatchedBandCache(cachefile,32,.1) as cache,ThreadPoolExecutor(max_workers=args.workers) as pool:
            def task(item):
                key,job,records=item;start=perf_counter()
                pixels,issues,metrics=v2.scene(key,job,records,args,reader,cache)
                return key,pixels,issues,dict(metrics),perf_counter()-start
            for f in as_completed([pool.submit(task,item) for item in tasks]):
                key,pixels,issues,metrics,seconds=f.result()
                if first is None:first=perf_counter()-begin
                rows.append({"scene_key":key,"seconds":seconds,"metrics":metrics,"issue_count":len(issues)})
                with closing(sqlite3.connect(shard_path(data/"sparse",key).as_uri()+"?mode=ro",uri=True)) as db:
                    configure(db,native_id)
                    values={(r,c):decode(raw) for r,c,raw in db.execute("SELECT row,col,raw FROM sparse_pixels WHERE scene_key=?",(key,))}
                    centers={pid:(r,c) for pid,r,c in db.execute("SELECT pair_id,row,col FROM pair_centers WHERE scene_key=?",(key,))}
                    for pid,pix in pixels.items():
                        if len(pix)!=9 or centers.get(pid)!=(pix[4]["row"],pix[4]["col"]):different.append(key);break
                        if any(any(p[col]!=values.get((p["row"],p["col"]),{}).get(b) for b,col in v2.RAW_COLUMNS.items()) for p in pix):
                            different.append(key);break
                print(mpc.json_text({"scene":key,"seconds":seconds,"issues":len(issues),"cog_blocks":metrics.get("cog_blocks_read",0)}),flush=True)
    finally:reader.close()
    wall=perf_counter()-begin;d=sorted(x["seconds"] for x in rows);metrics=Counter()
    for x in rows:metrics.update(x["metrics"])
    result={"scope":"V3.2 original identical scene/RasterAccess/BatchedBandCache kernel, four workers, same initial frozen cache copy; no full batch planning/Parquet writing; network tests sequential",
        "scenes":len(rows),"complete":sum(not x["issue_count"] for x in rows),"wall_seconds":wall,"first_scene_seconds":first,
        "mean_seconds":statistics.mean(d),"median_seconds":statistics.median(d),"p95_seconds":d[math.ceil(.95*len(d))-1],
        "p99_seconds":d[math.ceil(.99*len(d))-1],"scenes_per_hour":len(rows)*3600/wall,
        "process_cpu_seconds":process_time()-cpu,"cog_scenes":sum(x["metrics"].get("cog_blocks_read",0)>0 for x in rows),
        "metrics":dict(metrics),"equal_scene_count":len(rows)-len(set(different)),"different_scene_keys":sorted(set(different)),
        "cache_copy_bytes":cachefile.stat().st_size,"rows":rows}
    mpc.save_json(out/"comparison.json",result)
    print(mpc.json_text(result),flush=True)
if __name__=="__main__":main()
