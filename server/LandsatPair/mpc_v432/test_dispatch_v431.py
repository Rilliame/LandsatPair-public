"""Network-free scheduler regressions. Synthetic provider responses on real scene IDs."""
from pathlib import Path
from collections import Counter,defaultdict
from contextlib import closing,contextmanager
from threading import Lock,Barrier
from types import SimpleNamespace as NS
from time import sleep
import runpy,sqlite3,tempfile,copy,json,sys
HERE=Path(__file__).resolve().parent
ROOT=HERE.parent
runpy.run_path(str(HERE/"landsat_mpc_v432_complete.py"),run_name="dispatch_test")
import landsat_mpc_pipeline as mpc
from landsat_mpc_scene_reuse import pack_grid
from graph_v4 import open_graph,decode,encode,set_meta
from storage_v42 import pack_scene,pack_relation,id_pack
from dispatch_v431 import schedule,load_config,hash_obj,Wire,BackendError,approved_scene,load_approvals
from extract_v4 import previous_result,shard_path,open_shard
from reliability_v41 import audit_sparse
mpc.load_backend()

class EmptyCache:
    def all_grids(self,*a):return {},{}
    def values(self,*a):return defaultdict(dict)

def fixture(path,n=8):
    source=ROOT/"mpc_v411/capacity_cached_myygnmht/graph.sqlite"
    with closing(sqlite3.connect(source.as_uri()+"?mode=ro",uri=True)) as old,closing(open_graph(path)) as db,db:
        b=old.execute("SELECT * FROM batches LIMIT 1").fetchone()
        db.execute("INSERT INTO batches VALUES (?,?,?,?,?,?,?,?,?)",b)
        data={}
        for key,blob in old.execute("SELECT scene_key,descriptor FROM scenes ORDER BY scene_key LIMIT ?",(n,)):
            pid,bid,_,rid,lon,lat,rel=old.execute("SELECT * FROM pairs WHERE scene_key=? LIMIT 1",(key,)).fetchone()
            desc=decode(blob);sid=db.execute("INSERT INTO scenes(scene_key,descriptor) VALUES (?,?)",(key,pack_scene(desc))).lastrowid
            req=db.execute("INSERT INTO requests(record_key,lon,lat) VALUES (?,?,?)",(id_pack(rid),lon,lat)).lastrowid
            db.execute("INSERT INTO pair_data VALUES (?,?,?,?,?)",(id_pack(pid),bid,sid,req,pack_relation(decode(rel))))
            grid=mpc.BandGrid(mpc.rasterio.crs.CRS.from_epsg(4326),mpc.rasterio.Affine(.001,0,lon-.0045,0,-.001,lat+.0045),12,12,(4,4),True)
            data[key]=(desc,grid)
        set_meta(db,"sealed",True)
    return data

def put_config(path,c):
    tmp=path.with_suffix(".tmp");tmp.write_text(json.dumps(c),encoding="utf-8");tmp.replace(path)
def args(cfg,allow=False):
    return NS(runtime_config=cfg,allow_gee=allow,size=3,geometry_chunk=8,max_scene_pairs=1000,max_scene_cells=10000,
              max_scene_attempts=3,retry_permanent=False,repair_only=False)
def project(pid,keys):
    return {"project_id":pid,"enabled":True,"workers":1,"timeout_seconds":5,"endpoint":"standard",
            "workload_id":"isolated-fixture-"+pid,"authorization_reference":"OFFLINE TEST ONLY","scene_keys":keys}

def test():
    with tempfile.TemporaryDirectory(prefix="dispatch_offline_",dir=HERE) as tmp:
        t=Path(tmp);graph=t/"graph.sqlite";data=fixture(graph);keys=sorted(data)
        default=json.loads((HERE/"runtime_config.json").read_text())
        default["mpc"]["workers"]=2;default["mpc"]["cache_mb"]=32;default["global"]["log_seconds"]=100
        cfg=t/"config.json";put_config(cfg,default)
        events=[];guard=Lock();active=set();created=Counter();failure=set()
        class Fake:
            def __init__(self,spec,a):
                self.pool=spec.get("project_id","mpc");self.callback=None
                with guard:created[self.pool]+=1
            def begin(self,key,desc,seconds,approval=None):
                self.key=key;self.grid=data[key][1];self.desc=desc;self.calls=0
                with guard:
                    assert key not in active
                    active.add(key);events.append((self.pool,key,"begin"))
                sleep(.025)
            def get_grid(self,href):return self.grid
            @contextmanager
            def checkpoint(self,callback):
                self.callback=callback
                try:yield
                finally:self.callback=None
            def source_info(self,band):
                if self.pool=="mpc":return None
                return {"backend":"gee","project_id":self.pool,"product_id":self.desc["pair"]["product_id"],
                        "asset_id":"synthetic offline proof","system_version":123,"validation_sha256":"a"*64,
                        "grid":{"crs":self.grid.crs.to_string(),"transform":list(self.grid.transform)[:6],
                                "width":self.grid.width,"height":self.grid.height}}
            def band(self,href,band,grid,reference,remaining,delta,metrics):
                self.calls+=1
                if self.pool=="test-project-a" and self.calls==2 and self.key not in failure:
                    failure.add(self.key)
                    with guard:active.discard(self.key)
                    raise BackendError("quota")
                for cell in remaining:delta[cell][band]=0 if band in mpc.QA else 123
                if self.callback and remaining:self.callback(self.grid,band,{cell:delta[cell].copy() for cell in remaining})
                metrics["mock_reads"]+=1
                # Track no simultaneous ownership until final band is read.
                if self.calls==len(self.desc["initial_bands"]):
                    with guard:active.discard(self.key)
                return self.grid,None
            def close(self):
                with guard:
                    if hasattr(self,"key"):active.discard(self.key)
        # MPC-only: real graph and canonical shard commits, mocked local reader.
        m=t/"mpc";m.mkdir()
        result=schedule(graph,m/"sparse",args(cfg),EmptyCache(),reader_factory=Fake)
        assert result["complete_scenes"]==len(keys) and set(created)=={"mpc"}
        assert created["mpc"]==2
        assert schedule(graph,m/"sparse",args(cfg),EmptyCache(),reader_factory=Fake)["attempts_this_invocation"]==0
        assert audit_sparse(graph,m/"sparse")["all_complete"]
        print("MPC-only: no GEE construction, two persistent workers reused for eight scenes, resume/audit pass",flush=True)
        # Project A/B have explicit disjoint scopes. A fails with quota after one
        # checkpoint, B continues, MPC must recover A without rereading GEE-known values.
        active.clear();events.clear();created.clear()
        c=copy.deepcopy(default)
        c["gee"].update(enabled=True,canonical_write_enabled=True,projects=[project("test-project-a",keys[:2]),project("test-project-b",keys[2:4])])
        put_config(cfg,c)
        registry={}
        for p in c["gee"]["projects"]:
            for key in p["scene_keys"]:
                desc,grid=data[key]
                registry[key]={"approved":True,"product_id":desc["pair"]["product_id"],"descriptor_sha256":hash_obj(desc),
                    "project_id":p["project_id"],"validation_sha256":"a"*64,"approval_reference":"OFFLINE MOCK",
                    "system_version":123,"bands":{b:{"mpc_grid":pack_grid(grid),"mask_equivalent":True} for b in desc["initial_bands"]}}
        # The real approval loader refuses an unbacked registry; only injected mock
        # registry is accepted by this offline test.
        reg=t/"invalid.json";reg.write_text(json.dumps(registry))
        assert load_approvals(reg)=={}
        multi=t/"multi";multi.mkdir()
        res=schedule(graph,multi/"sparse",args(cfg,True),EmptyCache(),reader_factory=Fake,registry_override=registry)
        assert res["complete_scenes"]==len(keys),res
        assert {"mpc","test-project-a","test-project-b"}<=set(created)
        assert "test-project-a" in res["paused_pools"]
        failed=next(iter(failure))
        assert any(e[0]=="mpc" and e[1]==failed for e in events)
        old=previous_result(shard_path(multi/"sparse",failed),failed)
        assert old["gee_band_cells"]==9 and old["providers"]==["mpc","gee"],old
        assert audit_sparse(graph,multi/"sparse")["all_complete"]
        with closing(sqlite3.connect(multi/"dispatch.sqlite")) as db:
            rows=db.execute("SELECT pool,state FROM attempts WHERE scene_key=?",(failed,)).fetchall()
            assert ("test-project-a","failed") in rows and ("mpc","published") in rows
        print("Two disjoint GEE projects + MPC; quota pool isolated; cross-backend checkpoint and exact GEE source attribution pass",flush=True)
        # Disabled formal-write flag must prevent GEE construction even when total
        # switch and project scopes are configured.
        c["gee"]["canonical_write_enabled"]=False;put_config(cfg,c)
        before=dict(created);single=t/"gate";single.mkdir();active.clear()
        result=schedule(graph,single/"sparse",args(cfg,True),EmptyCache(),max_scenes=2,reader_factory=Fake,registry_override=registry)
        assert result["attempts_this_invocation"]==2
        assert created["test-project-a"]==before["test-project-a"] and created["test-project-b"]==before["test-project-b"]
        bad=copy.deepcopy(c);bad["gee"]["projects"][1]["scene_keys"]=[keys[0]]
        put_config(cfg,bad)
        invalid=load_config(cfg)
        assert invalid["mpc"]["enabled"] and not invalid["gee"]["enabled"] and invalid["configuration_errors"]["gee"]
        isolate=t/"bad-gee";isolate.mkdir();active.clear()
        res=schedule(graph,isolate/"sparse",args(cfg,True),EmptyCache(),max_scenes=2,reader_factory=Fake,registry_override=registry)
        assert res["complete_scenes"]==2 and res["configuration_errors"]["gee"]
        assert not res["pools"].keys()-{"mpc"}
        bad["gee"]["enabled"]=False
        bad["gee"]["projects"]=[{"not_a_project":True}]
        put_config(cfg,bad)
        assert load_config(cfg)["mpc"]["enabled"] and not load_config(cfg)["configuration_errors"]
        print("GEE write gate, invalid/overlapping GEE configuration isolation, disabled GEE ignored pass",flush=True)
        # Actual GEE adapter receives malformed grid metadata from a local fake wire.
        from dispatch_v431 import GEEReader
        from gee_worker import asset_id
        badgrid=copy.deepcopy(default)
        badgrid["gee"].update(enabled=True,canonical_write_enabled=True,projects=[project("test-project-a",keys[:1])])
        put_config(cfg,badgrid);active.clear();events.clear()
        class BadWire:
            def call(self,op,**kw):
                assert op=="inspect"
                product=kw["product_id"]
                return {"product_id":product,"asset_id":asset_id(product),"system_version":123,
                    "bands":{band:{"id":band,"origin":[1,0]} for band in data[keys[0]][0]["initial_bands"]}}
            def close(self):pass
        def gridfactory(spec,a):
            if "project_id" not in spec:return Fake(spec,a)
            instance=object.__new__(GEEReader);instance.project=spec["project_id"];instance.wire=BadWire()
            instance.callback=None
            return instance
        gridtest=t/"bad-grid";gridtest.mkdir()
        res=schedule(graph,gridtest/"sparse",args(cfg,True),EmptyCache(),reader_factory=gridfactory,registry_override=registry)
        assert res["complete_scenes"]==len(keys) and res["pools"]["test-project-a"]["error_identity_or_data_validation"]==1
        assert audit_sparse(graph,gridtest/"sparse")["all_complete"]
        print("Malformed GEE grid metadata isolated, MPC fallback and complete audit pass",flush=True)
        # Hot reload with one active GEE project replaced by a different
        # pre-approved project; MPC keeps doing work. Then disable GEE entirely.
        hot=copy.deepcopy(default);hot["mpc"]["workers"]=1
        hot["gee"].update(enabled=True,canonical_write_enabled=True,
          projects=[project("test-hot-a",keys[:2]),project("test-hot-b",keys[-2:])])
        hot["gee"]["projects"][1]["enabled"]=False
        hotreg={}
        for p in hot["gee"]["projects"]:
            for key in p["scene_keys"]:
                desc,grid=data[key]
                hotreg[key]={"approved":True,"product_id":desc["pair"]["product_id"],"descriptor_sha256":hash_obj(desc),
                    "project_id":p["project_id"],"validation_sha256":"b"*64,"approval_reference":"OFFLINE MOCK",
                    "system_version":123,"bands":{b:{"mpc_grid":pack_grid(grid),"mask_equivalent":True} for b in desc["initial_bands"]}}
        put_config(cfg,hot);active.clear();events.clear();created.clear()
        class Hot(Fake):
            def begin(self,key,desc,seconds,approval=None):
                super().begin(key,desc,seconds,approval)
                if self.pool=="test-hot-a":
                    hot["gee"]["projects"][0]["enabled"]=False
                    hot["gee"]["projects"][1]["enabled"]=True
                    hot["mpc"]["workers"]=2
                    put_config(cfg,hot)
                elif self.pool=="test-hot-b":
                    hot["gee"]["enabled"]=False
                    hot["gee"]["canonical_write_enabled"]=False
                    put_config(cfg,hot)
        hotdir=t/"hot";hotdir.mkdir()
        res=schedule(graph,hotdir/"sparse",args(cfg,True),EmptyCache(),reader_factory=Hot,registry_override=hotreg)
        assert res["complete_scenes"]==len(keys),res
        assert sum(e[0]=="test-hot-a" for e in events)==1 and sum(e[0]=="test-hot-b" for e in events)==1,events
        assert any(e[0]=="mpc" for e in events)
        assert audit_sparse(graph,hotdir/"sparse")["all_complete"]
        print("Hot project disable/enable, GEE drain, MPC concurrency adjustment and continuation pass",flush=True)
        # Actual local IPC child that hangs. No Earth Engine or network involved.
        stub=t/"stub.py";stub.write_text("import json,time,sys\nprint(json.dumps({'ready':True}),flush=True)\nfor line in sys.stdin:\n time.sleep(10)\n",encoding="utf-8")
        w=Wire([sys.executable,"-u",str(stub)],1)
        try:w.call("hang")
        except BackendError as e:assert e.kind=="network_timeout" and w.p.poll() is not None
        else:raise AssertionError("Hung child not stopped")
        print("Actual subprocess timeout terminates only that child",flush=True)
        # Crash reconciliation: claimed token committed to shard but ledger not updated.
        with closing(sqlite3.connect(m/"dispatch.sqlite")) as db,db:
            token=db.execute("SELECT token FROM attempts LIMIT 1").fetchone()[0]
            db.execute("UPDATE attempts SET state='claimed' WHERE token=?",(token,))
        put_config(cfg,default);active.clear()
        schedule(graph,m/"sparse",args(cfg),EmptyCache(),reader_factory=Fake)
        with closing(sqlite3.connect(m/"dispatch.sqlite")) as db:
            assert db.execute("SELECT state FROM attempts WHERE token=?",(token,)).fetchone()==("published",)
        print("Cross-database task claim reconciled with committed shard token",flush=True)
    print("V4.3.1 offline scheduler regressions passed; no GEE/MPC remote calls.",flush=True)
if __name__=="__main__":test()
