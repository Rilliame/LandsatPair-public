"""Offline only. Mock GEE responses, actual local SQLite and isolated IPC."""
from pathlib import Path
from contextlib import closing
import tempfile,sqlite3,json,sys
import numpy as np
from gee_worker import asset_id,checked_window,check_grid,decode_pixels
from gee_local import canonical,config_read,compare,run,digest,Client,WorkerError
HERE=Path(__file__).resolve().parent
GRID={"crs":"EPSG:32650","transform":[30,0,400000,0,-30,4000000],"height":512,"width":512}
PRODUCT="LC08_L2SP_120038_20200101_20200115_02_T1"
INFO={"crs":GRID["crs"],"crs_transform":GRID["transform"],"dimensions":[512,512]}
META={"asset_id":asset_id(PRODUCT),"product_id":PRODUCT,"bands":{"QA_PIXEL":INFO},"system_version":123}
def job(offset=0):
    return {"product_id":PRODUCT,"band":"QA_PIXEL","mpc_grid":GRID,
            "expected":[[offset,0,0],[offset,1,None],[offset,130,65535]]}

def config(path,active="project-a",enabled=True):
    doc={"gee_enabled":enabled,"active_project":active,"projects":[
        {"project_id":"project-a","workers":1},{"project_id":"project-b","workers":1}]}
    pending=path.with_suffix(".tmp")
    pending.write_text(canonical(doc),encoding="utf-8")
    pending.replace(path)

class Fake:
    def __init__(self,spec):self.project=spec[0]
    def close(self):pass
    def call(self,op,**p):
        if op=="inspect":return META
        assert p["grid"]==GRID
        checked_window(p["window"],GRID)
        return {"asset_id":META["asset_id"],"product_id":PRODUCT,"band":p["band"],
                "grid":GRID,"system_version":123,
                "rows":[[r,c,{0:0,1:None,130:65535}[c]] for r,c in p["cells"]]}

def main():
    a=np.zeros((2,2),dtype=[("dn","<u2"),("valid","u1")])
    a["dn"][0]=[0,65535];a["valid"][0]=[1,0]
    assert decode_pixels(a,[20,30,2,2],[[20,30],[20,31]])==[[20,30,0],[20,31,None]]
    window=checked_window([20,30,2,2],GRID)
    assert window["affineTransform"]["translateX"]==400900
    assert window["affineTransform"]["translateY"]==3999400
    a["valid"][0,0]=2
    try:decode_pixels(a,[20,30,2,2],[[20,30]])
    except ValueError:pass
    else:raise AssertionError("Nonbinary mask accepted")
    try:check_grid({**INFO,"origin":[1,0]})
    except ValueError:pass
    else:raise AssertionError("Nonzero origin accepted")
    assert compare(job(),Fake(("project-a",1,"standard",90)))[0]["mismatches"]==0
    class Mismatch(Fake):
        def call(self,op,**p):
            result=super().call(op,**p)
            if op=="read":result["rows"]=[[r,c,0 if v is None else v] for r,c,v in result["rows"]]
            return result
    assert compare(job(),Mismatch(("project-a",1,"standard",90)))[0]["mismatches"]==1
    class WrongGrid(Fake):
        def call(self,op,**p):
            if op=="inspect":return {**META,"bands":{"QA_PIXEL":{**INFO,"dimensions":[513,512]}}}
            return super().call(op,**p)
    try:compare(job(),WrongGrid(("project-a",1,"standard",90)))
    except ValueError:pass
    else:raise AssertionError("Different grid accepted")
    print("Raw QA zero, explicit null, bounded affine windows, mismatch and wrong-grid rejection passed")
    with tempfile.TemporaryDirectory(prefix="gee_offline_",dir=HERE) as tmp:
        t=Path(tmp);cfg=t/"runtime.json";out=t/"validation.sqlite"
        config(cfg);seen=[]
        class Switch(Fake):
            def __init__(self,spec):
                super().__init__(spec);seen.append(self.project)
                if self.project=="project-a":config(cfg,"project-b")
        jobs=[job(0),job(1)]
        result=run(jobs,cfg,out,client_factory=Switch)
        assert result["committed"]==2 and seen==["project-a","project-b"]
        assert run(jobs,cfg,out,client_factory=Switch)["committed"]==2 and len(seen)==2
        with closing(sqlite3.connect(out)) as db:
            assert db.execute("SELECT count(*) FROM values_check").fetchone()[0]==6
            assert db.execute("PRAGMA integrity_check").fetchall()==[("ok",)]
            assert all(not json.loads(r)["canonical_write_authorized"] for r, in db.execute("SELECT report FROM checks"))
        config(cfg);disabled=t/"disabled.sqlite"
        class Disable(Fake):
            def __init__(self,spec):super().__init__(spec);config(cfg,enabled=False)
        assert run(jobs,cfg,disabled,client_factory=Disable)["committed"]==1
        config(cfg,"project-b")
        assert run(jobs,cfg,disabled,client_factory=Fake)["committed"]==2
        print("Hot project switch, disable/drain, local atomic persistence and resume passed")
        config(cfg);broken=t/"broken.sqlite"
        class Failing(Fake):
            def call(self,op,**p):raise WorkerError("simulated request failure")
        res=run(jobs,cfg,broken,client_factory=Failing)
        assert res["committed"]==0 and res["halted_after_worker_error"]
        print("Backend failure halts new admissions, no automatic project rotation")
        # Actual subprocess transport with a mock child, no ee import or network.
        stub=t/"stub.py"
        stub.write_text("import sys,json\nprint(json.dumps({'ready':True}),flush=True)\nfor line in sys.stdin:\n r=json.loads(line); print(json.dumps({'request_id':r['request_id'],'ok':True,'result':r['value']}),flush=True)\n",encoding="utf-8")
        c=Client(("project-a",1,"standard",1),python=Path(sys.executable),script=stub)
        try:assert c.call("test",value={"test":1})=={"test":1}
        finally:c.close()
        print("Actual isolated subprocess request/response and close passed")
    print("All local GEE module offline tests passed; no remote calls.")
if __name__=="__main__":main()
