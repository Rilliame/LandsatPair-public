import json
import random
import sys
from contextlib import closing
from pathlib import Path

root = Path(sys.argv[1])
work = Path(__file__).resolve().parent
sys.path[:0] = [str(root), str(root/"extraction")]
from landsatpair import DEFAULT_CATALOG
from landsat_monthly import DEFAULT_LEGACY
from core import Catalog, INPUT_SCHEMA, MONTH_SCHEMA, SCOPES, load_legacy, open_read, open_write, packed, scene_rows, standard_json
from export import export_month
from gee.gee_local import WorkerError
from gee_backend import GeePool, load_pool
from independent import run_independent_scenes
from pixels import ServiceGate, native_reader

month = "2023-02"
old = root.parent/"5.0/runs/joint_1998_20261209/inputs.sqlite"
evidence = root.parent/"validation_2023_20261211/results.json"
known = {r["product"] for r in json.loads(evidence.read_text()) if r["asset"]=="exact"}

def find_examples(mpc):
    found = {}
    with closing(open_read(old)) as db, closing(Catalog(DEFAULT_CATALOG)) as cat:
        tiles = db.execute("SELECT DISTINCT x,y FROM route WHERE month=?", (month,)).fetchall()
        random.Random(811).shuffle(tiles)
        for x,y in tiles:
            key = f"{SCOPES}/{x}/{y}/{month}"
            raw, proof = cat.items(key)
            obs = db.execute("SELECT id,file_id,source_row,record_id,lon,lat,day,instant,start,end,status,notes "
                             "FROM observation JOIN route ON obs=id WHERE month=? AND x=? AND y=? AND status='valid' LIMIT 1000",
                             (month,x,y)).fetchall()
            for row in scene_rows(mpc,raw,month):
                instant,item,product,asset,physical,identity,footprint,meta = row
                lane = "gee" if product[:4] in ("LC08","LC09") and identity[-1] in "01234567" else "mpc"
                if lane in found or not product.startswith(("LC08","LC09")):
                    continue
                if lane == "gee" and product not in known:
                    continue
                hit = next((o for o in obs if o[8]<=instant<o[9] and footprint.covers(mpc.Point(o[4],o[5]))),None)
                if hit:
                    f = db.execute("SELECT * FROM input_file WHERE id=?",(hit[1],)).fetchone()
                    found[lane] = (key,proof,row,hit,f,x,y)
                    print("SAMPLE",lane,product,flush=True)
            if len(found)==2:
                return found
    raise AssertionError("Missing smoke-test candidates")

def prepare(place, examples):
    place.mkdir()
    ip=place/"inputs.sqlite"
    mp=place/(month+".sqlite")
    with closing(open_write(ip)) as inp, closing(open_write(mp)) as out:
        inp.executescript(INPUT_SCHEMA)
        out.executescript(MONTH_SCHEMA)
        with inp,out:
            out.execute("INSERT INTO month_setting VALUES ('sealed','true')")
            for key,proof,row,hit,f,x,y in examples:
                instant,item,product,asset,physical,identity,_,meta=row
                inp.execute("INSERT OR IGNORE INTO input_file VALUES (?,?,?,?,?,?,?)",f)
                inp.execute("INSERT OR IGNORE INTO observation VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",hit)
                inp.execute("INSERT OR IGNORE INTO route VALUES (?,?,?,?)",(month,x,y,hit[0]))
                out.execute("INSERT OR IGNORE INTO scope(key,evidence,done) VALUES (?,?,1)",(key,standard_json(proof)))
                scene=out.execute("INSERT INTO scene(asset,instant,item_id,product,physical,identity,item) VALUES (?,?,?,?,?,?,?)",
                                  (asset,instant,item,product,physical,identity,packed(meta))).lastrowid
                out.execute("INSERT INTO pair VALUES (?,?,?,?)",(scene,hit[0],mpc.stable_id(hit[3],asset),key))
    return mp,ip

class ForbiddenMpc:
    def __getattr__(self,name):
        raise AssertionError(f"GEE lane accessed online MPC reader: {name}")

def unavailable(*args,**kwargs):
    raise WorkerError("Simulated GEE network outage", "network")

def check(mp):
    with closing(open_read(mp)) as db:
        rows=db.execute("SELECT s.product,s.state,w.state,w.source,count(*) "
                        "FROM scene s JOIN work w ON s.id=w.scene_id WHERE w.operation='block' "
                        "GROUP BY s.product,s.state,w.state,w.source").fetchall()
        scene_states=dict(db.execute("SELECT product,state FROM scene"))
        fallbacks=db.execute("SELECT count(*) FROM attempt WHERE state='fallback'").fetchone()[0]
        assert fallbacks == 0
    return scene_states,rows

def dispatch(mp,ip,reader,pool,retry=False):
    return run_independent_scenes(mp,ip,None,None,mpc,io,reuse,reader,1,lambda:None,None,retry=retry,gee_pool=pool)

mpc,io,reuse=load_legacy(DEFAULT_LEGACY)
samples=find_examples(mpc)
gee_product=samples["gee"][2][2]
mpc_product=samples["mpc"][2][2]
config=root/"config/gee_2023.json"
mp,ip=prepare(work/"gee_only",[samples["gee"]])
with closing(load_pool(config,independent=True)) as real:
    assert dispatch(mp,ip,ForbiddenMpc(),real)==1
    states,rows=check(mp)
    assert states=={gee_product:"complete"} and rows and all(w=="done" and s.startswith("gee:") for _,_,w,s,_ in rows), (states,rows)
    assert dispatch(mp,ip,ForbiddenMpc(),real)==0
print("PASS GEE completed with MPC reader forbidden, and restart did not duplicate it",flush=True)

mp,ip=prepare(work/"combined",samples.values())
reader=native_reader(mpc,io,ServiceGate(work/"mpc_cooldown.json"))
with closing(load_pool(config,independent=True)) as real:
    with closing(GeePool(real.projects,client_factory=unavailable,batch=True,batch_missions=("LC08","LC09"))) as down:
        assert dispatch(mp,ip,reader,down)==2
    states,rows=check(mp)
    assert states=={gee_product:"waiting",mpc_product:"complete"} and all(s=="cog" for _,_,w,s,_ in rows if w=="done"), (states,rows)
    print("PASS MPC completed during simulated GEE outage",flush=True)
    with closing(open_write(mp)) as db,db:
        db.execute("UPDATE work SET next_at=0 WHERE state='retry'")
    assert dispatch(mp,ip,ForbiddenMpc(),real,retry=True)==1
    states,rows=check(mp)
    assert set(states.values())=={"complete"}, (states,rows)
    assert all((s.startswith("gee:") if prod==gee_product else s=="cog") for prod,_,_,s,_ in rows)
    assert dispatch(mp,ip,ForbiddenMpc(),real,retry=True)==0
print("PASS GEE-only resume, distinct provenance and no duplicate extraction",flush=True)
export_month(mp,ip,work/"exports",mpc,reuse,False,lambda:None,None,None)
manifest=next((work/"exports").glob("*/manifest.json"))
assert json.loads(manifest.read_text())["complete"] is True
print("PASS merged monthly export with both providers",flush=True)

