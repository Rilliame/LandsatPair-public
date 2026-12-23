import hashlib
import json
import random
import sqlite3
import subprocess
import sys
import time
from collections import defaultdict
from contextlib import closing
from pathlib import Path

work = Path(__file__).resolve().parent
project_root = work.parent.parent
fixed = project_root/"5.0_2023_independent"
batch = project_root/"5.0_2023_batch"
selected = Path(sys.argv[2]) if len(sys.argv)>2 else batch
sys.path[:0] = [str(selected), str(selected/"extraction")]
from landsatpair import DEFAULT_CATALOG, VERSION
from landsat_monthly import DEFAULT_LEGACY
from core import Catalog, INPUT_SCHEMA, MONTH_SCHEMA, SCOPES, load_legacy, open_read, open_write, packed, scene_rows, standard_json
from gee_backend import load_pool
from gee.gee_worker import asset_id
from independent import run_independent_scenes
from pixels import ServiceGate, native_reader

month="2023-02"
index_path=project_root/"5.0/runs/joint_1998_20261209/inputs.sqlite"

def examples(mpc, pool):
    from batch_dispatch import classify_products
    rng=random.Random(760556)
    candidates={}
    with closing(open_read(index_path)) as db, closing(Catalog(DEFAULT_CATALOG)) as cat:
        tiles=db.execute("SELECT DISTINCT x,y FROM route WHERE month=?",(month,)).fetchall()
        rng.shuffle(tiles)
        for x,y in tiles:
            key=f"{SCOPES}/{x}/{y}/{month}"
            raw,proof=cat.items(key)
            from_scene=scene_rows(mpc,raw,month)
            rng.shuffle(from_scene)
            hits=db.execute(
                "SELECT id,file_id,source_row,record_id,lon,lat,day,instant,start,end,status,notes FROM observation "
                "JOIN route ON obs=id WHERE month=? AND x=? AND y=? AND status='valid' LIMIT 700",(month,x,y)
            ).fetchall()
            for s in from_scene:
                instant,item,product,asset,physical,identity,geometry,meta=s
                if (product[:4] not in ("LC08","LC09") or not product.endswith("_T1")
                        or instant[:10]>month+"-10" or product in candidates):
                    continue
                matched=[o for o in hits if o[8]<=instant<o[9] and geometry.covers(mpc.Point(o[4],o[5]))][:3]
                if matched:
                    files={f:db.execute("SELECT * FROM input_file WHERE id=?",(f,)).fetchone() for f in {o[1] for o in matched}}
                    candidates[product]=(key,proof,s,matched,files,x,y)
                    break
            if len(candidates)>=12:
                break
    grouped=defaultdict(list)
    for p in candidates:
        grouped[asset_id(p).rsplit("/",1)[0]].append(p)
    project=next(iter(pool.projects))
    exact=set()
    for products in grouped.values():
        metadata=classify_products(pool,project,products)
        exact.update(p for p in products if metadata[asset_id(p)]==p)
    verified=[candidate for product,candidate in candidates.items() if product in exact][:8]
    if len(verified)<8:
        raise ValueError(f"Only {len(verified)} exact products found")
    return verified

def fixture(path, inp_path, chosen, mpc):
    with closing(open_write(inp_path)) as inp, closing(open_write(path)) as out:
        inp.executescript(INPUT_SCHEMA)
        out.executescript(MONTH_SCHEMA)
        with inp,out:
            out.execute("INSERT INTO month_setting VALUES ('sealed','true')")
            for key,proof,s,rows,files,x,y in chosen:
                instant,item,product,asset,physical,identity,_,meta=s
                out.execute("INSERT OR IGNORE INTO scope(key,evidence,done) VALUES (?,?,1)",(key,standard_json(proof)))
                scene=out.execute("INSERT INTO scene(asset,instant,item_id,product,physical,identity,item) VALUES (?,?,?,?,?,?,?)",
                                  (asset,instant,item,product,physical,identity,packed(meta))).lastrowid
                inp.executemany("INSERT OR IGNORE INTO input_file VALUES (?,?,?,?,?,?,?)",files.values())
                for o in rows:
                    inp.execute("INSERT OR IGNORE INTO observation VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",o)
                    inp.execute("INSERT OR IGNORE INTO route VALUES (?,?,?,?)",(month,x,y,o[0]))
                    out.execute("INSERT INTO pair VALUES (?,?,?,?)",(scene,o[0],mpc.stable_id(o[3],asset),key))

def run_version(name):
    mpc,io,reuse=load_legacy(DEFAULT_LEGACY)
    dest=work/name
    dest.mkdir()
    path=dest/(month+".sqlite")
    source=work/(month+".sqlite")
    inp=work/"inputs.sqlite"
    with closing(open_read(source)) as before, closing(sqlite3.connect(path)) as after:
        before.backup(after)
    with closing(load_pool(selected/"config/gee_2023.json",independent=True)) as pool:
        project,_,endpoint,timeout=next(iter(pool.projects.values()))
        pool.projects[project]=(project,1,endpoint,timeout)
        mpc_reader=native_reader(mpc,io,ServiceGate(dest/"mpc_cooldown.json"))
        start=time.perf_counter()
        run_independent_scenes(path,inp,None,None,mpc,io,reuse,mpc_reader,1,lambda:None,None,gee_pool=pool)
        elapsed=time.perf_counter()-start
    with closing(open_read(path)) as db:
        state=dict(db.execute("SELECT state,count(*) FROM scene GROUP BY state"))
        count=db.execute("SELECT count(*) FROM pair").fetchone()[0]
        work_stats=db.execute(
            "SELECT case when source like 'gee:%' then 'gee' else 'mpc' end,count(distinct scene_id),count(*) "
            "FROM work WHERE operation='block' AND state='done' GROUP BY 1"
        ).fetchall()
        complete_pairs=db.execute("SELECT count(*) FROM pair JOIN scene ON scene.id=pair.scene_id WHERE state='complete'").fetchone()[0]
    data={"version":VERSION,"pass":name,"seconds":round(elapsed,3),"states":state,"pairs":count,
          "complete_pairs":complete_pairs,"work_stats":work_stats}
    (dest/"summary.json").write_text(json.dumps(data),encoding="utf-8")
    print("RESULT",json.dumps(data),flush=True)

def main():
    mode=sys.argv[1]
    if mode!="prepare":
        run_version(mode)
        return
    mpc,_,_=load_legacy(DEFAULT_LEGACY)
    with closing(load_pool(batch/"config/gee_2023.json",independent=True)) as pool:
        chosen=examples(mpc,pool)
    fixture(work/(month+".sqlite"),work/"inputs.sqlite",chosen,mpc)
    print("FIXTURE",json.dumps({"scenes":len(chosen),"pairs":sum(len(c[3]) for c in chosen)}),flush=True)
    for name,version in (("fixed-first",fixed),("batch-second",batch)):
        subprocess.run([sys.executable,"-B","-u",__file__,name,str(version)],check=True)

if __name__=="__main__":
    main()

