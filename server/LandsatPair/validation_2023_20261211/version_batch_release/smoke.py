import json
import sys
from contextlib import closing
from pathlib import Path

root = Path(sys.argv[1])
work = Path(__file__).resolve().parent
prefix=(work.parent/"independent_release_smoke/smoke.py").read_text(encoding="utf-8-sig")
exec(compile(prefix.split("\nmpc,io,reuse=load_legacy")[0],__file__,"exec"))

from batch_dispatch import classify_products
mpc,io,reuse=load_legacy(DEFAULT_LEGACY)
samples=find_examples(mpc)
gee_product=samples["gee"][2][2]
mpc_product=samples["mpc"][2][2]
config=root/"config/gee_2023.json"
version_mismatch="LC09_L2SP_188025_20230115_20230117_02_T2"
missing="LC09_L2SP_188025_19000115_20230117_02_T2"
with closing(load_pool(config,independent=True)) as real:
    project=next(iter(real.projects))
    result=classify_products(real,project,[version_mismatch,missing])
    from gee.gee_worker import asset_id
    assert result[asset_id(version_mismatch)]=="LC09_L2SP_188025_20230115_20230313_02_T2", result
    assert result[asset_id(missing)] is None, result
    print("PASS live bulk lookup identifies different edition and missing asset separately",flush=True)
    mp,ip=prepare(work/"gee_only",[samples["gee"]])
    assert dispatch(mp,ip,ForbiddenMpc(),real)==1
    states,rows=check(mp)
    assert states=={gee_product:"complete"} and rows and all(w=="done" and s.startswith("gee:") for _,_,w,s,_ in rows), (states,rows)
    with closing(open_read(mp)) as db:
        assert db.execute("SELECT eligibility,reason,owner,gee_product FROM scene_dispatch").fetchone()==("both","same_product","gee",gee_product)
    assert dispatch(mp,ip,ForbiddenMpc(),real)==0
    print("PASS live same-version classification and GEE-only extraction with MPC reads forbidden",flush=True)

mp,ip=prepare(work/"combined",samples.values())
reader=native_reader(mpc,io,ServiceGate(work/"mpc_cooldown.json"))
with closing(open_write(mp)) as db,db:
    db.execute("INSERT INTO scene_dispatch SELECT id,'both','same_product',product,'gee' FROM scene WHERE product=?",(gee_product,))
    db.execute("INSERT INTO scene_dispatch SELECT id,'mpc','gee_asset_missing',NULL,NULL FROM scene WHERE product=?",(mpc_product,))
with closing(load_pool(config,independent=True)) as real:
    with closing(GeePool(real.projects,client_factory=unavailable,batch=True,batch_missions=("LC08","LC09"))) as down:
        assert dispatch(mp,ip,reader,down)==2
    states,rows=check(mp)
    assert states=={gee_product:"waiting",mpc_product:"complete"} and all(s=="cog" for _,_,w,s,_ in rows if w=="done"), (states,rows)
    print("PASS MPC priority lane progresses during a simulated GEE outage",flush=True)
    with closing(open_write(mp)) as db,db:
        db.execute("UPDATE work SET next_at=0 WHERE state='retry'")
    assert dispatch(mp,ip,ForbiddenMpc(),real,retry=True)==1
    states,rows=check(mp)
    assert set(states.values())=={"complete"}, (states,rows)
    assert all((s.startswith("gee:") if prod==gee_product else s=="cog") for prod,_,_,s,_ in rows)
    assert dispatch(mp,ip,ForbiddenMpc(),real,retry=True)==0
print("PASS fixed ownership on retry and no duplicate extraction",flush=True)
export_month(mp,ip,work/"exports",mpc,reuse,False,lambda:None,None,None)
manifest=next((work/"exports").glob("*/manifest.json"))
assert json.loads(manifest.read_text())["complete"] is True
print("PASS merged monthly export with both providers",flush=True)

