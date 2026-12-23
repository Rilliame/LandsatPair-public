"""Prepare small real MPC cache validation jobs without any network calls.

Reads the frozen V4.1.1 capacity sample and the V3.2 sparse cache read-only.
Only scene identity, native grid and known DN/null values leave this program
in a local JSON fixture. No measured water-quality values or request IDs.
"""
from pathlib import Path
from contextlib import closing
from collections import Counter
from time import perf_counter
import json,sqlite3,runpy,hashlib
from gee_local import verify_job,canonical
HERE=Path(__file__).resolve().parent
ROOT=HERE.parent
BASE=HERE/"v42_base.py"
assert hashlib.sha256(BASE.read_bytes()).hexdigest()=="a540d5e0771ce7bbb9b4f76a7072ce023ddae2c44142eff98b55f8067026100b"
runpy.run_path(str(BASE),run_name="v43_fixture")
import landsat_mpc_pipeline as mpc
from landsat_mpc_optimized_io import BandCache,geometry
from graph_v4 import decode
from threading import Lock
mpc.load_backend()
GRAPH=ROOT/"mpc_v411"/"capacity_cached_myygnmht"/"graph.sqlite"
CACHE=ROOT/"mpc_v3"/"data_v32"/"pixels.sqlite"

class ReadCache(BandCache):
    def __init__(self,db):self.db=db;self.lock=Lock()
    def store(self,*args):raise RuntimeError("Reference cache is read-only")

def prepare():
    jobs=[];counts=Counter();checked=0
    with closing(sqlite3.connect(GRAPH.as_uri()+"?mode=ro",uri=True,timeout=5)) as graph, \
         closing(sqlite3.connect(CACHE.as_uri()+"?mode=ro",uri=True,timeout=5)) as pixels:
        cache=ReadCache(pixels)
        # At most two different scenes for each sensor in this historical fixture.
        for key,blob in graph.execute("SELECT scene_key,descriptor FROM scenes ORDER BY scene_key"):
            desc=decode(blob);pair=desc["pair"];product=pair["product_id"];mission=product[:4]
            if counts[mission]>=2:continue
            bands=desc["initial_bands"]
            anchor=next((b for b in mpc.SR if b in bands),None)
            if not anchor:continue
            legacy,grids=cache.all_grids(key,Counter())
            reference=grids.get("__reference__") or grids.get(anchor) or legacy.get(anchor)
            if not reference:continue
            checked+=1
            pairs=[];records={}
            for pid,rid,lon,lat in graph.execute("SELECT pair_id,record_id,lon,lat FROM pairs WHERE scene_key=? LIMIT 16",(key,)):
                pairs.append({"pair_id":pid,"record_id":rid})
                records[rid]={"longitude":lon,"latitude":lat}
            if not pairs:continue
            slots,_,cells=mpc.scene_slots(reference,pairs,records,3)
            vals=cache.values(key,cells,reference,legacy,Counter())
            scene_jobs=[]
            for band in bands:
                grid=grids.get(band) or legacy.get(band)
                if grid is None or geometry(grid)[:2]!=geometry(reference)[:2]:continue
                known=[[r,c,vals[r,c][band]] for r,c in sorted(cells)
                       if 0<=r<grid.height and 0<=c<grid.width and band in vals.get((r,c),{})]
                if not known:continue
                job={"scene_key":key,"product_id":product,"band":band,
                     "mpc_grid":{"crs":grid.crs.to_string(),"transform":list(grid.transform)[:6],
                                 "height":grid.height,"width":grid.width},
                     "mpc_keep_qa_zero":grid.keep_qa_zero,"expected":known,
                     "reference_kind":"read_only_mpc_verified_cache",
                     "reference_graph":str(GRAPH),"reference_cache":str(CACHE)}
                verify_job(job);scene_jobs.append(job)
            if scene_jobs:
                jobs.extend(scene_jobs);counts[mission]+=1
    if not jobs:raise RuntimeError("No usable known cache cells")
    return jobs,counts,checked

if __name__=="__main__":
    jobs,counts,checked=prepare()
    target=HERE/"validation_jobs.json"
    with target.open("x",encoding="utf-8",newline="\n") as f:f.write(json.dumps(jobs,ensure_ascii=False,indent=2)+"\n")
    print(canonical({"jobs":len(jobs),"scenes_by_mission":dict(counts),
                     "known_band_cells":sum(len(x["expected"]) for x in jobs),
                     "known_nulls":sum(v is None for x in jobs for _,_,v in x["expected"]),
                     "known_zeros":sum(v==0 for x in jobs for _,_,v in x["expected"]),
                     "cached_scenes_examined":checked,"path":str(target),"network_requests":0}))
