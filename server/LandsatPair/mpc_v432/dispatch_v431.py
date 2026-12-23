"""V4.3.1 supervisor: persistent read-only subprocesses, parent-owned commits."""
from collections import Counter,defaultdict,deque
from concurrent.futures import ThreadPoolExecutor,wait,FIRST_COMPLETED
from contextlib import closing,contextmanager
from pathlib import Path
from queue import Queue,Empty
from threading import Thread,Lock,Event
from time import monotonic
from types import SimpleNamespace
import hashlib,json,math,re,sqlite3,subprocess,sys,uuid,shutil,statistics,os
import landsat_mpc_pipeline as mpc
import landsat_mpc_optimized as v2
from landsat_mpc_scene_reuse import pack_grid,unpack_grid
from landsat_mpc_optimized_io import geometry
from graph_v4 import open_graph,decode,get_meta
from extract_v4 import extract_scene,existing_results,pending_keys,open_shard,shard_path,previous_result
from reliability_v41 import should_attempt,memory_estimate
from storage_v42 import storage_metrics

HERE=Path(__file__).resolve().parent
def canonical(x):return json.dumps(x,sort_keys=True,separators=(",",":"),allow_nan=False)
def atomic(path,value):mpc.save_json(path,value)
def hash_obj(x):return hashlib.sha256(canonical(x).encode()).hexdigest()

class BackendError(RuntimeError):
    def __init__(self,kind):self.kind=kind;super().__init__(kind)

def load_config(path):
    c=json.loads(Path(path).read_text(encoding="utf-8-sig"))
    if not isinstance(c,dict) or not isinstance(c.get("global"),dict):
        raise ValueError("Invalid global config")
    t=c["global"];errors={}
    def boolean(obj,key):
        if type(obj[key]) is not bool:raise ValueError("Invalid "+key)
    def integer(obj,key,lo,hi):
        if type(obj[key]) is not int or not lo<=obj[key]<=hi:raise ValueError("Invalid "+key)
    boolean(t,"export_enabled")
    integer(t,"max_attempts",1,10);integer(t,"checkpoint_blocks",1,1024)
    integer(t,"scene_timeout",1,86400)
    for k in ("memory_gib","min_free_gib","disk_guard_gib","checkpoint_seconds","reload_seconds","log_seconds"):
        if type(t[k]) not in (int,float) or not math.isfinite(t[k]) or t[k]<=0:raise ValueError("Invalid "+k)
    if t["min_free_gib"]<30:raise ValueError("Minimum disk reserve is 30 GiB")
    # An unusable backend section fails closed independently, never disables the other.
    try:
        m=c["mpc"]
        if not isinstance(m,dict):raise ValueError("Invalid MPC section")
        boolean(m,"enabled")
        if m["enabled"]:
            for k,lo,hi in (("workers",1,64),("cache_mb",16,16384),("handles",1,512),("http_timeout",1,600),
                            ("connect_timeout",1,120),("attempts",1,5),("request_timeout",1,3600)):
                integer(m,k,lo,hi)
    except (KeyError,TypeError,ValueError,AttributeError):
        c["mpc"]={"enabled":False};errors["mpc"]="invalid_configuration"
    try:
        g=c["gee"]
        if not isinstance(g,dict):raise ValueError("Invalid GEE section")
        boolean(g,"enabled")
        if not g["enabled"]:
            # Disabled GEE is not parsed or initialized; ignore dormant project settings.
            c["gee"]={"enabled":False,"canonical_write_enabled":False,"projects":[]}
        else:
            boolean(g,"canonical_write_enabled")
            if not isinstance(g["projects"],list):raise ValueError("Invalid projects")
            projects=set();workloads=set();claimed=set()
            for p in g["projects"]:
                if not isinstance(p,dict):raise ValueError("Invalid project")
                boolean(p,"enabled")
                if not p["enabled"]:continue
                pid=p["project_id"]
                if not re.fullmatch(r"[a-z][a-z0-9-]{4,62}[a-z0-9]",pid) or pid in projects:raise ValueError("Invalid/duplicate project")
                integer(p,"workers",1,32);integer(p,"timeout_seconds",1,600)
                if p["endpoint"] not in ("standard","highvolume"):raise ValueError("Invalid endpoint")
                if not isinstance(p["workload_id"],str) or not p["workload_id"]:raise ValueError("Explicit workload identity required")
                scope=p["scene_keys"]
                if not isinstance(scope,list) or len(set(scope))!=len(scope) or any(not re.fullmatch(r"[a-f0-9]{64}",k) for k in scope):
                    raise ValueError("Explicit disjoint approved scene scope required")
                if not p.get("authorization_reference") or not scope or p["workload_id"] in workloads or claimed.intersection(scope):
                    raise ValueError("Active projects must have independently authorized disjoint workloads; no quota aggregation")
                workloads.add(p["workload_id"]);claimed.update(scope);projects.add(pid)
    except (KeyError,TypeError,ValueError,AttributeError):
        c["gee"]={"enabled":False,"canonical_write_enabled":False,"projects":[]};errors["gee"]="invalid_configuration"
    c["configuration_errors"]=errors
    return c

class Wire:
    def __init__(self,command,timeout):
        self.timeout=timeout;self.q=Queue(maxsize=64);self.stop=Event()
        self.p=subprocess.Popen(command,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,
                               text=True,encoding="utf-8",bufsize=1)
        self.thread=Thread(target=self.read,daemon=True);self.thread.start()
        try:
            reply=self.receive(monotonic()+timeout)
            if not reply.get("ready"):raise BackendError(reply.get("category","initialization"))
        except BaseException:self.close();raise
    def read(self):
        try:
            for line in self.p.stdout:
                if not self.enqueue(json.loads(line)):return
        except Exception:pass
        finally:self.enqueue(None)
    def enqueue(self,value):
        from queue import Full
        while not self.stop.is_set():
            try:self.q.put(value,timeout=.2);return True
            except Full:continue
        return False
    def receive(self,deadline):
        if monotonic()>=deadline:raise BackendError("network_timeout")
        try:r=self.q.get(timeout=max(.001,deadline-monotonic()))
        except Empty:raise BackendError("network_timeout") from None
        if not isinstance(r,dict):raise BackendError("worker_exit")
        return r
    def call(self,op,callback=None,deadline=None,**payload):
        rid=uuid.uuid4().hex
        end=min(monotonic()+self.timeout,deadline if deadline is not None else float("inf"))
        try:
            self.p.stdin.write(canonical({"request_id":rid,"op":op,**payload})+"\n");self.p.stdin.flush()
            while True:
                r=self.receive(end)
                if r.get("request_id")!=rid:raise BackendError("ipc_identity")
                if r.get("event")=="block":
                    if callback is None:raise BackendError("unexpected_block")
                    callback(r);continue
                if not r.get("ok"):raise BackendError(r.get("category","worker_error"))
                return r["result"]
        except OSError:self.close();raise BackendError("worker_exit") from None
        except BaseException:self.close();raise
    def close(self):
        self.stop.set()
        if self.p.poll() is None:
            self.p.terminate()
            try:self.p.wait(timeout=5)
            except subprocess.TimeoutExpired:self.p.kill();self.p.wait(timeout=5)
        self.thread.join(timeout=5)
        for pipe in (self.p.stdin,self.p.stdout):
            if pipe:pipe.close()

class MPCReader:
    backend="mpc"
    def __init__(self,spec,args):
        config={k:v for k,v in vars(args).items() if type(v) in (int,float,bool,str,list,dict,type(None))}
        config.update({k:spec[k] for k in ("cache_mb","handles","attempts","http_timeout","connect_timeout")})
        self.wire=Wire([sys.executable,"-B","-X","utf8","-u",str(HERE/"mpc_worker.py"),canonical(config)],spec["request_timeout"])
        self.callback=None;self.deadline=None
    def begin(self,key,descriptor,seconds):self.deadline=monotonic()+seconds
    def get_grid(self,href):
        r=self.wire.call("grid",deadline=self.deadline,href=href)
        try:return unpack_grid(r["grid"]) if r["grid"] else None
        except (KeyError,TypeError,ValueError,AttributeError):raise BackendError("ipc_grid_validation") from None
    @contextmanager
    def checkpoint(self,callback):
        self.callback=callback
        try:yield
        finally:self.callback=None
    def band(self,href,band,grid,reference,remaining,delta,metrics):
        pack=lambda g:pack_grid(g) if g is not None else None
        wanted=set(remaining)
        def checked_rows(rows):
            result={}
            try:
                for x,y,value in rows:
                    cell=(x,y)
                    if type(x) is not int or type(y) is not int or cell not in wanted or cell in result or (value is not None and type(value) is not int):
                        raise BackendError("ipc_pixel_validation")
                    if band in delta.get(cell,{}) and delta[cell][band]!=value:raise BackendError("ipc_value_conflict")
                    result[cell]={band:value}
            except (TypeError,ValueError):raise BackendError("ipc_pixel_validation") from None
            return result
        def block(r):
            try:
                g=unpack_grid(r["grid"]);raw=checked_rows(r["rows"])
                if r["band"]!=band:raise BackendError("wrong_band")
                if reference is not None and geometry(g)[:2]!=geometry(reference)[:2]:raise BackendError("ipc_grid_validation")
            except (KeyError,TypeError,ValueError,AttributeError):raise BackendError("ipc_block_validation") from None
            for cell,vals in raw.items():delta[cell].update(vals)
            if self.callback:self.callback(g,band,raw)
        started=monotonic()
        r=self.wire.call("band",callback=block,deadline=self.deadline,href=href,band=band,grid=pack(grid),
                         reference=pack(reference),cells=[list(c) for c in remaining])
        try:
            raw=checked_rows(r["rows"]);g=unpack_grid(r["grid"]) if r["grid"] else None
            if raw and (g is None or reference is not None and geometry(g)[:2]!=geometry(reference)[:2]):
                raise BackendError("ipc_grid_validation")
            metrics.update(r["metrics"]);metrics["ipc_band_seconds"]+=monotonic()-started
            for cell,values in raw.items():delta[cell].update(values)
            return g,r["error"]
        except (KeyError,TypeError,ValueError,AttributeError):raise BackendError("ipc_result_validation") from None
    def close(self):self.wire.close()

def load_approvals(path):
    raw=json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(raw,dict):raise ValueError("Approval registry must be a mapping")
    verified={}
    from gee_local import digest,equivalent_grid
    for key,a in raw.items():
        if not isinstance(a,dict) or a.get("approved") is not True:continue
        try:
            evidence=(HERE/a["validation_file"]).resolve()
            if not evidence.is_relative_to(HERE) or not evidence.is_file() or mpc.file_sha256(evidence)!=a["validation_sha256"]:
                raise ValueError("Missing or changed real validation database")
            if type(a.get("system_version")) is not int or a["system_version"]<=0:raise ValueError("Unpinned version")
            with closing(sqlite3.connect(evidence.as_uri()+"?mode=ro",uri=True)) as check:
                if check.execute("PRAGMA application_id").fetchone()[0]!=0x47454543 or check.execute("PRAGMA quick_check").fetchall()!=[("ok",)]:
                    raise ValueError("Wrong validation database")
                for band,b in a["bands"].items():
                    job_id=b["validation_job_id"]
                    row=check.execute("SELECT job,report FROM checks WHERE job_id=?",(job_id,)).fetchone()
                    if not row:raise ValueError("Missing per-band verification")
                    job,report=map(json.loads,row)
                    if (digest(job)!=job_id or job.get("scene_key")!=key or job["product_id"]!=a["product_id"]
                            or job["band"]!=band or report["job_sha256"]!=job_id or report["project_id"]!=a["project_id"]
                            or report["product_id"]!=a["product_id"] or report["band"]!=band
                            or report["system_version"]!=a["system_version"] or report["status"]!="sample_equal"
                            or report["mismatches"]!=0 or report["sample_cells"]<1):
                        raise ValueError("Validation identity or values differ")
                    rows=check.execute("SELECT row,col,expected,actual FROM values_check WHERE job_id=? ORDER BY row,col",(job_id,)).fetchall()
                    if (len(rows)!=report["sample_cells"] or any(e!=v for _,_,e,v in rows)
                        or [[r,c,e] for r,c,e,_ in rows]!=sorted(job["expected"])):
                        raise ValueError("Validation rows differ")
                    g=unpack_grid(b["mpc_grid"])
                    expected={"crs":g.crs.to_string(),"transform":list(g.transform)[:6],"width":g.width,"height":g.height}
                    if not equivalent_grid(expected,job["mpc_grid"]) or not equivalent_grid(expected,report["grid"]):
                        raise ValueError("Approval grid differs")
                    if b.get("mask_equivalent") is not True or not b.get("mask_evidence_reference"):
                        raise ValueError("Missing independent mask semantics evidence")
            verified[key]=a
        except (OSError,ValueError,TypeError,KeyError,AttributeError,sqlite3.Error,mpc.rasterio.errors.CRSError):
            continue
    return verified

def approved_scene(registry,key,descriptor,project):
    """No sample-based automatic approval. The explicit evidence binds exact asset version and grid."""
    a=registry.get(key)
    if not isinstance(a,dict) or a.get("approved") is not True:return None
    if (a.get("product_id")!=descriptor["pair"]["product_id"] or a.get("descriptor_sha256")!=hash_obj(descriptor)
        or a.get("project_id")!=project or not re.fullmatch(r"[a-f0-9]{64}",a.get("validation_sha256",""))
        or not a.get("approval_reference") or not isinstance(a.get("bands"),dict)):return None
    if not a["bands"] or not set(a["bands"])<=set(descriptor["initial_bands"]):return None
    for b,entry in a["bands"].items():
        if not isinstance(entry,dict) or not entry.get("mpc_grid") or entry.get("mask_equivalent") is not True:return None
    return a

class GEEReader:
    backend="gee"
    def __init__(self,spec,args):
        from gee_local import PYTHON,WORKER
        self.project=spec["project_id"]
        self.wire=Wire([str(PYTHON),"-B","-X","utf8","-u",str(WORKER),"--project",self.project,
                        "--endpoint",spec["endpoint"],"--timeout",str(spec["timeout_seconds"])],spec["timeout_seconds"]+15)
        self.callback=None
    def begin(self,key,descriptor,seconds,approval):
        try:self._begin(key,descriptor,seconds,approval)
        except (ValueError,KeyError,TypeError,AttributeError,mpc.rasterio.errors.CRSError):
            raise BackendError("identity_or_data_validation") from None
    def _begin(self,key,descriptor,seconds,approval):
        from gee_worker import asset_id,check_grid
        from gee_local import equivalent_grid
        self.approval=approval;self.descriptor=descriptor;self.deadline=monotonic()+seconds
        self.product=descriptor["pair"]["product_id"]
        self.meta=self.wire.call("inspect",deadline=self.deadline,product_id=self.product)
        if (self.meta["product_id"]!=self.product or self.meta["asset_id"]!=asset_id(self.product)
                or self.meta["system_version"]!=approval.get("system_version")):raise BackendError("identity_mismatch")
        self.grids={};self.actual={}
        for b,e in approval["bands"].items():
            if b not in self.meta["bands"]:raise BackendError("asset_missing")
            actual=check_grid(self.meta["bands"][b]);g=unpack_grid(e["mpc_grid"])
            expected={"crs":g.crs.to_string(),"transform":list(g.transform)[:6],"width":g.width,"height":g.height}
            if not equivalent_grid(expected,actual):raise BackendError("grid_mismatch")
            self.grids[b]=g;self.actual[b]=actual
        self.by_href={descriptor["assets"][b]:b for b in self.grids}
    def get_grid(self,href):return self.grids.get(self.by_href.get(href))
    @contextmanager
    def checkpoint(self,callback):
        self.callback=callback
        try:yield
        finally:self.callback=None
    def source_info(self,band):
        if band not in self.actual:return None
        return {"backend":"gee","project_id":self.project,"asset_id":self.meta["asset_id"],
                "product_id":self.product,"system_version":self.meta["system_version"],
                "validation_sha256":self.approval["validation_sha256"],"grid":self.actual[band],
                "processing_version":self.descriptor["pair"].get("processing_version"),
                "product_generated":self.descriptor["pair"].get("product_generated")}
    def band(self,href,band,grid,reference,remaining,delta,metrics):
        from gee_local import windows
        if band not in self.grids:return grid,v2.reason(band,"gee_band_not_approved",True)
        g=self.grids[band]
        if reference is not None and geometry(g)[:2]!=geometry(reference)[:2]:
            return g,v2.reason(band,"unaligned_native_grid")
        inside=[]
        for r,c in remaining:
            if 0<=r<g.height and 0<=c<g.width:inside.append((r,c))
            else:delta[r,c][band]=None
        for window,cells in windows(sorted(inside)):
            start=monotonic()
            res=self.wire.call("read",deadline=self.deadline,product_id=self.product,band=band,grid=self.actual[band],
                               window=window,cells=cells)
            try:
                if (res["asset_id"]!=self.meta["asset_id"] or res["product_id"]!=self.product or res["band"]!=band
                    or res["grid"]!=self.actual[band] or res["system_version"]!=self.meta["system_version"]):
                    raise BackendError("identity_mismatch")
                raw={}
                for r,c,v in res["rows"]:
                    if type(r) is not int or type(c) is not int or (v is not None and type(v) is not int) or (r,c) in raw:
                        raise BackendError("invalid_pixel")
                    raw[r,c]={band:v}
                if set(raw)!={tuple(c) for c in cells}:raise BackendError("coverage_mismatch")
            except (KeyError,TypeError,ValueError,AttributeError):raise BackendError("identity_or_data_validation") from None
            for cell,values in raw.items():delta[cell].update(values)
            if self.callback:self.callback(g,band,raw)
            metrics["gee_windows"]+=1;metrics["gee_network_seconds"]+=monotonic()-start
        return g,None
    def close(self):self.wire.close()

class Slot:
    def __init__(self,backend,spec,args,reader_factory=None):
        self.backend=backend;self.spec=spec;self.args=args;self.reader=None;self.factory=reader_factory
    @property
    def pool(self):return "mpc" if self.backend=="mpc" else self.spec["project_id"]
    def task(self,graph,store,key,descriptor,cache,locks,conf,approval,token):
        start=monotonic()
        args=SimpleNamespace(**vars(self.args))
        args.backend=self.backend;args.task_token=token
        args.checkpoint_blocks=conf["checkpoint_blocks"];args.checkpoint_seconds=conf["checkpoint_seconds"]
        args.min_free_gib=conf["min_free_gib"]+conf["disk_guard_gib"]
        try:
            if self.reader is None:
                try:self.reader=(self.factory or (MPCReader if self.backend=="mpc" else GEEReader))(self.spec,args)
                except OSError:raise BackendError("worker_start") from None
            if self.backend=="mpc":self.reader.begin(key,descriptor,conf["scene_timeout"])
            else:self.reader.begin(key,descriptor,conf["scene_timeout"],approval)
            result=extract_scene(graph,store,key,descriptor,args,self.reader,cache,locks)
            return {"ok":True,"result":result,"seconds":monotonic()-start}
        except BackendError as e:
            self.close();return {"ok":False,"kind":e.kind,"seconds":monotonic()-start}
        except BaseException:
            self.close();raise
    def close(self):
        if self.reader is not None:self.reader.close();self.reader=None

def sample_process(pid):
    # Read the resources of this process and its own network children on Windows.
    import ctypes
    from ctypes import wintypes
    if os.name!="nt":return None
    class Counters(ctypes.Structure):
        _fields_=[("cb",wintypes.DWORD),("faults",wintypes.DWORD)]+[(k,ctypes.c_size_t) for k in
            ("peak","rss","peak_paged","paged","peak_nonpaged","nonpaged","pagefile","peak_pagefile")]
    kernel=ctypes.windll.kernel32;psapi=ctypes.windll.psapi
    kernel.OpenProcess.argtypes=[wintypes.DWORD,wintypes.BOOL,wintypes.DWORD]
    kernel.OpenProcess.restype=wintypes.HANDLE
    kernel.CloseHandle.argtypes=[wintypes.HANDLE]
    psapi.GetProcessMemoryInfo.argtypes=[wintypes.HANDLE,ctypes.POINTER(Counters),wintypes.DWORD]
    kernel.GetProcessTimes.argtypes=[wintypes.HANDLE]+[ctypes.POINTER(wintypes.FILETIME)]*4
    h=kernel.OpenProcess(0x0410,False,pid)
    if not h:return None
    try:
        c=Counters();c.cb=ctypes.sizeof(c)
        if not psapi.GetProcessMemoryInfo(h,ctypes.byref(c),c.cb):return None
        a,b,k,u=(wintypes.FILETIME() for _ in range(4))
        cpu=None
        if kernel.GetProcessTimes(h,ctypes.byref(a),ctypes.byref(b),ctypes.byref(k),ctypes.byref(u)):
            cpu=sum((v.dwHighDateTime<<32)+v.dwLowDateTime for v in (k,u))/1e7
        return {"rss_bytes":c.rss,"peak_rss_bytes":c.peak,"cpu_seconds":cpu}
    finally:kernel.CloseHandle(h)

def schedule(graph,store,args,cache,max_scenes=None,*,reader_factory=None,registry_override=None):
    data=store.parent;store.mkdir(exist_ok=True)
    for path in store.glob("pixels-*.sqlite"):
        with closing(open_shard(path)):pass
    cfgpath=Path(args.runtime_config);config=load_config(cfgpath)
    # Registry is deliberately empty until independent cross-platform validation and manual approval.
    approval_error=None
    try:
        registry=registry_override if registry_override is not None else load_approvals(HERE/"gee_approvals.json") if getattr(args,"allow_gee",False) else {}
    except (OSError,ValueError,TypeError,KeyError,AttributeError,sqlite3.Error):
        registry={};approval_error="invalid_approval_registry"
    results=dict(existing_results(store));recovery=set(pending_keys(store))
    locks=[Lock() for _ in range(256)]
    ledger=sqlite3.connect(data/"dispatch.sqlite",timeout=30)
    ledger.execute("PRAGMA journal_mode=WAL");ledger.execute("PRAGMA synchronous=FULL")
    ledger.executescript("""CREATE TABLE IF NOT EXISTS attempts(
        token TEXT PRIMARY KEY,scene_key TEXT NOT NULL,pool TEXT NOT NULL,state TEXT NOT NULL,
        seconds REAL,kind TEXT,metrics TEXT);CREATE INDEX IF NOT EXISTS attempts_scene ON attempts(scene_key);
        CREATE INDEX IF NOT EXISTS attempts_state ON attempts(state);
        CREATE UNIQUE INDEX IF NOT EXISTS active_scene ON attempts(scene_key) WHERE state='claimed';""")
    # Parent alone publishes pixels. A prior claim is advisory; canonical token is in the same
    # shard transaction as the data. No orphan worker can write. Reconcile interrupted claims.
    with ledger:
        for token,key in ledger.execute("SELECT token,scene_key FROM attempts WHERE state='claimed'").fetchall():
            old=previous_result(shard_path(store,key),key)
            ledger.execute("UPDATE attempts SET state=? WHERE token=?",
                ("published" if old and old.get("task_token")==token else "interrupted",token))
    start=monotonic();stats=defaultdict(Counter);durations=defaultdict(list)
    slots=[];active={};paused=set();tried=defaultdict(set);count=0;first=None;reserved=0;blocked=0
    consecutive=Counter();resource_peaks=Counter();cpu_by_pid={};first_cog=None
    with closing(ledger),closing(open_graph(graph,True)) as db,ThreadPoolExecutor(max_workers=96) as pool:
        if not get_meta(db,"sealed"):raise ValueError("Unsealed graph")
        total=db.execute("SELECT count(*) FROM scenes").fetchone()[0]
        def tasks():
            for key in sorted(recovery):
                row=db.execute("SELECT descriptor FROM scenes WHERE scene_key=?",(key,)).fetchone()
                if not row or results.get(key,{}).get("status")=="complete":raise ValueError("Invalid pending scene")
                yield key,decode(row[0]),True
            for key,blob in db.execute("SELECT scene_key,descriptor FROM scenes ORDER BY scene_key"):
                if key in initial_recovery:continue
                old=results.get(key)
                if getattr(args,"repair_only",False) and old is None:continue
                if should_attempt(old,args.max_scene_attempts,getattr(args,"retry_permanent",False)):
                    yield key,decode(blob),False
        source=iter(tasks());backlog=deque();exhausted=False
        initial_recovery=set(recovery)
        def status(final=False):
            group_rss=Counter()
            local=sample_process(os.getpid())
            if local:
                group_rss["parent"]=local["rss_bytes"];cpu_by_pid[("parent",os.getpid())]=local["cpu_seconds"] or 0
            for slot in slots:
                reader=slot.reader;wire=getattr(reader,"wire",None)
                if wire is not None:
                    sample=sample_process(wire.p.pid)
                    if sample:
                        group_rss[slot.pool]+=sample["rss_bytes"];cpu_by_pid[(slot.pool,wire.p.pid)]=sample["cpu_seconds"] or 0
            for name,value in group_rss.items():resource_peaks[name]=max(resource_peaks[name],value)
            resource_peaks["combined"]=max(resource_peaks["combined"],sum(group_rss.values()))
            elapsed=max(monotonic()-start,.001)
            report={}
            for name,c in stats.items():
                ds=sorted(durations[name])
                quant=lambda q:ds[min(len(ds)-1,math.ceil(q*len(ds))-1)] if ds else None
                report[name]={**dict(c),"wall_elapsed_seconds":elapsed,"scenes_per_hour":c["complete"]*3600/elapsed,
                    "failure_rate":c["failed"]/max(c["attempted"],1),"valid_pixels_per_hour":c["valid_pixels"]*3600/elapsed,
                    "valid_band_values_per_hour":c["valid_band_values"]*3600/elapsed,
                    "mean_scene_seconds":statistics.mean(ds) if ds else None,"median_scene_seconds":statistics.median(ds) if ds else None,
                    "p95_scene_seconds":quant(.95),"p99_scene_seconds":quant(.99)}
            value={"total_scenes":total,"processed_scenes":len(results),"complete_scenes":sum(r["status"]=="complete" for r in results.values()),
                    "attempts_this_invocation":count,"first_published_seconds":first,"first_cog_scene_seconds":first_cog,"elapsed_seconds":elapsed,
                    "sampled_peak_rss_bytes":dict(resource_peaks),"sampled_cpu_seconds":{name:sum(v for (p,pid),v in cpu_by_pid.items() if p==name) for name in {p for p,pid in cpu_by_pid}},
                    "blocked_this_invocation":blocked,"pending_recovery":len(list(pending_keys(store))) if final else len(recovery),
                    "pools":report,"active":len(active),"paused_pools":sorted(paused),"reserved_memory_bytes":reserved,
                    "storage":storage_metrics(data),"finished":final,"configuration_errors":config.get("configuration_errors",{}) if config else {"global":"invalid_configuration"},"approval_error":approval_error}
            atomic(data/"extract_live.json",value)
            return value
        last=0
        try:
            while True:
                try:config=load_config(cfgpath)
                except (OSError,ValueError,KeyError,TypeError):config=None
                desired={}
                if config:
                    if config["mpc"]["enabled"]:desired["mpc"]=("mpc",config["mpc"])
                    if getattr(args,"allow_gee",False) and config["gee"]["enabled"] and config["gee"]["canonical_write_enabled"]:
                        for p in config["gee"]["projects"]:
                            if p["enabled"]:desired[p["project_id"]]=("gee",p)
                busy={x[0] for x in active.values()}
                for slot in list(slots):
                    if slot not in busy and (slot.pool not in desired or slot.spec!=desired[slot.pool][1] or slot.pool in paused):
                        slot.close();slots.remove(slot)
                def overhead(slot):
                    return (slot.spec.get("cache_mb",0)+256)*1024**2
                for name,(backend,spec) in desired.items():
                    if name in paused:continue
                    current=[s for s in slots if s.pool==name and s.spec==spec]
                    for slot in current[spec["workers"]:]:
                        if slot not in busy:slot.close();slots.remove(slot)
                    # Drain old generation before starting new one.
                    if any(s.pool==name and s.spec!=spec for s in slots):continue
                    while len([s for s in slots if s.pool==name])<spec["workers"] and len(slots)<96:
                        candidate=Slot(backend,spec,args,reader_factory)
                        if sum(map(overhead,slots))+overhead(candidate)>config["global"]["memory_gib"]*1024**3*.5:break
                        slots.append(candidate)
                while len(backlog)<max(32,len(slots)*2) and not exhausted:
                    item=next(source,None)
                    if item is None:exhausted=True;break
                    backlog.append(item)
                for slot in sorted(slots,key=lambda s:s.backend=="mpc"):
                    if slot in busy or slot.pool not in desired or slot.pool in paused or not config:continue
                    if max_scenes is not None and count>=max_scenes:break
                    selected=None;approval=None
                    for item in backlog:
                        key,desc,resume=item
                        if slot.pool in tried[key]:continue
                        if any(v[1]==key for v in active.values()):continue
                        if slot.backend=="gee":
                            if key not in slot.spec["scene_keys"]:continue
                            approval=approved_scene(registry,key,desc,slot.pool)
                            if approval is None:continue
                        # Never rotate a quota-limited workload to another GEE project.
                        attempts=ledger.execute("SELECT count(*) FROM attempts WHERE scene_key=? AND state NOT IN ('interrupted')",(key,)).fetchone()[0]
                        interrupted=ledger.execute("SELECT 1 FROM attempts WHERE scene_key=? AND state='interrupted' LIMIT 1",(key,)).fetchone()
                        if attempts>=config["global"]["max_attempts"] and not (resume and interrupted and key in initial_recovery and not tried[key]):continue
                        n=db.execute("SELECT count(*) FROM pairs WHERE scene_key=?",(key,)).fetchone()[0]
                        estimate=memory_estimate(n,len(desc["assets"]),args.size)
                        if reserved+estimate+sum(map(overhead,slots))>config["global"]["memory_gib"]*1024**3:continue
                        if shutil.disk_usage(data).free<((config["global"]["min_free_gib"]+config["global"]["disk_guard_gib"])*1024**3+reserved+estimate):continue
                        selected=item;break
                    if selected is None:continue
                    backlog.remove(selected);key,desc,resume=selected
                    token=uuid.uuid4().hex
                    with ledger:ledger.execute("INSERT INTO attempts(token,scene_key,pool,state) VALUES (?,?,?,'claimed')",(token,key,slot.pool))
                    f=pool.submit(slot.task,graph,store,key,desc,cache,locks,config["global"],approval,token)
                    active[f]=(slot,key,selected,estimate,token);reserved+=estimate;busy.add(slot);count+=1;tried[key].add(slot.pool)
                if not active:
                    if not backlog or not desired or max_scenes is not None and count>=max_scenes:break
                    if not any(s.pool in desired and s.pool not in paused for s in slots):break
                    # Skip blocked prefix for THIS invocation only; the sealed graph remains
                    # authoritative and every unfinished scene is reconsidered on resume.
                    blocked+=len(backlog);backlog.clear()
                    if exhausted:break
                    continue
                done,_=wait(active,timeout=min(2,config["global"]["reload_seconds"] if config else 2),return_when=FIRST_COMPLETED)
                for f in done:
                    slot,key,item,estimate,token=active.pop(f);reserved-=estimate
                    r=f.result();c=stats[slot.pool];c["attempted"]+=1;durations[slot.pool].append(r["seconds"])
                    if r["ok"]:
                        consecutive[slot.pool]=0
                        result=r["result"];c[result["status"]]+=1;c.update(result["metrics"])
                        results[key]={"status":result["status"]};recovery.discard(key)
                        if first is None:first=monotonic()-start
                        if first_cog is None and result["metrics"].get("cog_blocks_read",0):first_cog=monotonic()-start
                        state="published";kind=result["status"];metrics=canonical(result["metrics"]) if getattr(args,"pilot_rows_per_queue",None) is not None else None
                        if result["status"]!="complete":
                            old=previous_result(shard_path(store,key),key)
                            if any(e.get("retryable") for e in old["issues"].values()):
                                backlog.append((item[0],item[1],False))
                    else:
                        c["failed"]+=1;c["error_"+r["kind"]]+=1
                        state="failed";kind=r["kind"];metrics=None
                        consecutive[slot.pool]+=1
                        if (slot.backend=="gee" and kind in ("quota","authentication","permission","initialization")
                            or consecutive[slot.pool]>=3 and kind in ("network_timeout","network","worker_exit","initialization","worker_error","worker_start")):
                            paused.add(slot.pool)
                        # Only another authorized backend/pool can claim during this invocation;
                        # disjoint GEE scopes prevent quota-driven rotation.
                        backlog.append((item[0],item[1],False))
                    with ledger:ledger.execute("UPDATE attempts SET state=?,seconds=?,kind=?,metrics=? WHERE token=?",(state,r["seconds"],kind,metrics,token))
                if monotonic()-last>= (config["global"]["log_seconds"] if config else 5):
                    print(mpc.json_text(status()),flush=True);last=monotonic()
            return status(True)
        finally:
            for slot in slots:slot.close()
