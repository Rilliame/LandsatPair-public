"""Bounded V4.2 baseline on the exact V4.3.1 pilot scenes and frozen cache.
No production writes, GEE imports, or second candidate discovery."""
from pathlib import Path
from collections import Counter
from concurrent.futures import ThreadPoolExecutor,as_completed
from contextlib import closing
from threading import Lock
from types import SimpleNamespace as NS
from time import perf_counter,process_time
import argparse,json,math,runpy,sqlite3,statistics
HERE=Path(__file__).resolve().parent
ns=runpy.run_path(str(HERE/"v42_base.py"),run_name="baseline_v42")
import landsat_mpc_pipeline as mpc
from graph_v4 import open_graph,decode
from extract_v4 import extract_scene,FrozenBandCache,open_shard,shard_path,native_id
from reliability_v41 import CheckpointRaster,audit_sparse
from storage_v42 import configure,storage_metrics
mpc.load_backend()

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--pilot",type=Path,required=True)
    p.add_argument("--limit",type=int,default=12)
    p.add_argument("--execute",action="store_true")
    a=p.parse_args()
    data=a.pilot.resolve()
    if not a.execute or not data.is_relative_to(HERE) or a.limit<1 or a.limit>32:
        p.error("Explicit bounded pilot only")
    contract=json.loads((data/"run.json").read_text())["contract"]
    if contract.get("pilot_rows") is None:raise ValueError("Not a pilot")
    config=json.loads((HERE/"runtime_config.json").read_text())
    if config["gee"]["enabled"]:raise ValueError("MPC-only baseline")
    spec=config["mpc"];g=config["global"]
    args=NS(workers=spec["workers"],cache_mb=spec["workers"]*spec["cache_mb"],
        handles=spec["workers"]*spec["handles"],geometry_chunk=4096,max_scene_pairs=500000,max_scene_cells=1000000,
        min_free_gib=g["min_free_gib"]+g["disk_guard_gib"],checkpoint_blocks=g["checkpoint_blocks"],
        checkpoint_seconds=g["checkpoint_seconds"],http_timeout=spec["http_timeout"],
        connect_timeout=spec["connect_timeout"],retry_permanent=False,backend="mpc")
    ns["apply_science"](args,contract["science"]);args.attempts=spec["attempts"]
    out=data/"comparison_v42";out.mkdir(exist_ok=False);store=out/"sparse";store.mkdir()
    graph=data/"graph.sqlite";locks=[Lock() for _ in range(256)]
    with closing(sqlite3.connect((data/"dispatch.sqlite").as_uri()+"?mode=ro",uri=True)) as led:
        keys=[r[0] for r in led.execute("SELECT scene_key FROM attempts WHERE state='published' AND kind='complete' ORDER BY rowid LIMIT ?",(a.limit,))]
        v431={key:(secs,json.loads(metrics)) for key,secs,metrics in led.execute(
            "SELECT scene_key,seconds,metrics FROM attempts WHERE state='published' AND kind='complete' AND metrics IS NOT NULL") if key in keys}
    if not keys:raise RuntimeError("No completed V4.3.1 scenes")
    with closing(open_graph(graph,True)) as db:
        tasks=[(key,decode(db.execute("SELECT descriptor FROM scenes WHERE scene_key=?",(key,)).fetchone()[0])) for key in keys]
    begin=perf_counter();cpu=process_time();first=None;rows=[]
    reader=CheckpointRaster(args)
    try:
        with FrozenBandCache(data/"pixels.sqlite") as cache,ThreadPoolExecutor(max_workers=args.workers) as pool:
            def task(item):
                key,desc=item;t=perf_counter()
                result=extract_scene(graph,store,key,desc,args,reader,cache,locks)
                return {**result,"seconds":perf_counter()-t}
            futures=[pool.submit(task,x) for x in tasks]
            for f in as_completed(futures):
                res=f.result();rows.append(res)
                if first is None:first=perf_counter()-begin
                print(json.dumps({"scene":res["scene_key"],"status":res["status"],"seconds":res["seconds"],
                    "cog_blocks":res["metrics"].get("cog_blocks_read",0)},ensure_ascii=True),flush=True)
    finally:reader.close()
    wall=perf_counter()-begin
    equal=[];different=[]
    for key in keys:
        with closing(open_shard(shard_path(store,key),True)) as b,closing(sqlite3.connect(shard_path(data/"sparse",key).as_uri()+"?mode=ro",uri=True)) as c:
            configure(c,native_id)
            def logical(db):
                return ({(r,col):decode(raw) for r,col,raw in db.execute("SELECT row,col,raw FROM sparse_pixels WHERE scene_key=?",(key,))},
                    db.execute("SELECT pair_id,row,col,native_pixel_id FROM pair_centers WHERE scene_key=? ORDER BY pair_id",(key,)).fetchall())
            if logical(b)==logical(c):equal.append(key)
            else:different.append(key)
    def summarize(samples):
        d=sorted(x["seconds"] for x in samples)
        metrics=Counter()
        for x in samples:metrics.update(x["metrics"])
        return {"scenes":len(samples),"mean_seconds":statistics.mean(d),"median_seconds":statistics.median(d),
            "p95_seconds":d[math.ceil(.95*len(d))-1],"p99_seconds":d[math.ceil(.99*len(d))-1],
            "metrics":dict(metrics),"cog_scenes":sum(x["metrics"].get("cog_blocks_read",0)>0 for x in samples)}
    summary={"scope":"same scene list and frozen pixel cache; sequential tests may share upstream cache, uncontrolled production load",
        "same_scene_keys":keys,"v42":{**summarize(rows),"wall_seconds":wall,"process_cpu_seconds":process_time()-cpu,
            "first_scene_seconds":first,"complete":sum(x["status"]=="complete" for x in rows),"scenes_per_hour":len(rows)*3600/wall},
        "v431_subset":summarize([{"seconds":s,"metrics":m} for s,m in v431.values()]),
        "equal_scene_count":len(equal),"different_scene_keys":different,
        "v42_sparse_bytes":sum(p.stat().st_size for p in store.glob("pixels-*.sqlite")),
        "v431_sparse_bytes_for_same_shards_upper_bound":sum(p.stat().st_size for p in {shard_path(data/"sparse",k) for k in keys})}
    mpc.save_json(out/"comparison.json",summary)
    print(mpc.json_text(summary),flush=True)

if __name__=="__main__":main()
