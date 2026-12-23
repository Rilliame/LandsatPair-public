"""V4.3.1 supervisor: persistent read-only subprocesses, parent-owned commits."""
from collections import Counter,defaultdict,deque
from concurrent.futures import ThreadPoolExecutor,wait,FIRST_COMPLETED
from contextlib import closing,contextmanager
from pathlib import Path
from queue import Empty, Full, Queue
from threading import Thread,Lock,Event
from time import monotonic
from random import Random
from types import SimpleNamespace
import hashlib,json,math,re,sqlite3,subprocess,sys,uuid,shutil,statistics,os
import landsat_mpc_pipeline as mpc
import landsat_mpc_optimized as v2
from landsat_mpc_scene_reuse import pack_grid,unpack_grid
from landsat_mpc_optimized_io import geometry
from graph_v4 import open_graph,decode,get_meta
from extract_v4 import SceneLimitError, extract_scene,existing_results,pending_descriptor,pending_keys,open_shard,shard_path,previous_result
from reliability_v41 import StallWatchdog, memory_estimate
from storage_v42 import StorageReserveError, storage_metrics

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
    t.setdefault("catalog_workers",1)
    integer(t,"catalog_workers",1,64)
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
            projects, project_errors = valid_gee_projects(g["projects"])
            c["gee"] = {**g, "projects": projects}
            if project_errors:
                errors["gee_projects"] = project_errors
                if not projects:
                    c["gee"]["enabled"] = c["gee"]["canonical_write_enabled"] = False
                    errors["gee"] = "invalid_configuration"
    except (KeyError,TypeError,ValueError,AttributeError):
        c["gee"]={"enabled":False,"canonical_write_enabled":False,"projects":[]};errors["gee"]="invalid_configuration"
    c["configuration_errors"]=errors
    return c

def valid_gee_projects(specs):
    candidates = []
    errors = {}
    owners = defaultdict(list)
    for index, spec in enumerate(specs):
        try:
            if not isinstance(spec, dict) or type(spec["enabled"]) is not bool:
                raise ValueError("Invalid project")
            if not spec["enabled"]:
                continue
            name = spec["project_id"]
            if not re.fullmatch(r"[a-z][a-z0-9-]{4,62}[a-z0-9]", name):
                raise ValueError("Invalid project ID")
            for key, maximum in (("workers", 32), ("timeout_seconds", 600)):
                if type(spec[key]) is not int or not 1 <= spec[key] <= maximum:
                    raise ValueError("Invalid project limits")
            if spec["endpoint"] not in ("standard", "highvolume"):
                raise ValueError("Invalid endpoint")
            workload = spec["workload_id"]
            scenes = spec["scene_keys"]
            if not isinstance(workload, str) or not workload or not spec.get("authorization_reference"):
                raise ValueError("Project lacks independent workload authorization")
            if not isinstance(scenes, list) or not scenes or any(
                not isinstance(key, str) or not re.fullmatch(r"[a-f0-9]{64}", key) for key in scenes
            ) or len(scenes) != len(set(scenes)):
                raise ValueError("Invalid scene scope")
        except (KeyError, TypeError, ValueError):
            errors[str(index)] = "invalid_project_configuration"
            # Keep a valid ID in the collision check, even if the duplicate entry has other errors.
            if isinstance(spec, dict) and isinstance(spec.get("project_id"), str):
                owners["project", spec["project_id"]].append(index)
            continue
        candidates.append((index, spec))
        owners["project", name].append(index)
        owners["workload", workload].append(index)
        for key in scenes:
            owners["scene", key].append(index)
    for indexes in owners.values():
        if len(indexes) > 1:
            for index in indexes:
                errors[str(index)] = "conflicting_project_or_scope"
    return [spec for index, spec in candidates if str(index) not in errors], errors


class Wire:
    def __init__(self, command, timeout, *, deadline=None):
        self.timeout = timeout
        self.replies = Queue(maxsize=64)
        self.requests = Queue(maxsize=1)
        self.stop = Event()
        self.p = subprocess.Popen(
            command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            text=True, encoding="utf-8", bufsize=1,
        )
        self.reader = Thread(target=self.read, name="landsat-ipc-reader", daemon=True)
        self.writer = Thread(target=self.write, name="landsat-ipc-writer", daemon=True)
        self.reader.start()
        self.writer.start()
        try:
            end = monotonic() + timeout
            reply = self.receive(min(end, deadline) if deadline is not None else end)
            if not reply.get("ready"):
                raise BackendError(reply.get("category", "initialization"))
        except BaseException:
            self.close()
            raise

    def read(self):
        try:
            for line in self.p.stdout:
                if not self.enqueue(json.loads(line)):
                    return
        except (OSError, ValueError):
            pass
        finally:
            self.enqueue(None)

    def write(self):
        while not self.stop.is_set():
            try:
                request = self.requests.get(timeout=.1)
            except Empty:
                continue
            if request is None:
                return
            try:
                self.p.stdin.write(canonical(request) + "\n")
                self.p.stdin.flush()
            except (OSError, ValueError, TypeError):
                self.enqueue(None)
                return

    def enqueue(self, value):
        while not self.stop.is_set():
            try:
                self.replies.put(value, timeout=.1)
                return True
            except Full:
                continue
        return False

    def receive(self, deadline):
        left = deadline - monotonic()
        if left <= 0:
            raise BackendError("network_timeout")
        try:
            reply = self.replies.get(timeout=left)
        except Empty:
            raise BackendError("network_timeout") from None
        if monotonic() >= deadline:
            raise BackendError("network_timeout")
        if not isinstance(reply, dict):
            raise BackendError("worker_exit")
        return reply

    def call(self, op, callback=None, deadline=None, **payload):
        request_id = uuid.uuid4().hex
        end = monotonic() + self.timeout
        if deadline is not None:
            end = min(end, deadline)
        try:
            if self.stop.is_set():
                raise BackendError("worker_exit")
            if monotonic() >= end:
                raise BackendError("network_timeout")
            self.requests.put_nowait({"request_id": request_id, "op": op, **payload})
            while True:
                reply = self.receive(end)
                if reply.get("request_id") != request_id:
                    raise BackendError("ipc_identity")
                if reply.get("event") == "block":
                    if callback is None:
                        raise BackendError("unexpected_block")
                    callback(reply)
                    continue
                if not reply.get("ok"):
                    raise BackendError(reply.get("category", "worker_error"))
                if "result" not in reply:
                    raise BackendError("ipc_result_validation")
                return reply["result"]
        except BaseException:
            self.close()
            raise

    def close(self):
        if self.stop.is_set():
            return
        self.stop.set()
        try:
            self.requests.put_nowait(None)
        except Full:
            pass
        # Closing stdin first could wait for the blocked writer to release its stream lock.
        if self.p.poll() is None:
            try:
                self.p.terminate()
            except ProcessLookupError:
                pass
            try:
                self.p.wait(timeout=2)
            except subprocess.TimeoutExpired:
                self.p.kill()
                self.p.wait(timeout=2)
        for thread, stream in ((self.writer, self.p.stdin), (self.reader, self.p.stdout)):
            thread.join(timeout=1)
            if not thread.is_alive():
                stream.close()


class MPCReader:
    backend="mpc"
    def __init__(self,spec,args):
        config={k:v for k,v in vars(args).items() if type(v) in (int,float,bool,str,list,dict,type(None))}
        config.update({k:spec[k] for k in ("cache_mb","handles","attempts","http_timeout","connect_timeout")})
        self.wire=Wire([sys.executable,"-B","-X","utf8","-u",str(HERE/"mpc_worker.py"),canonical(config)],spec["request_timeout"], deadline=getattr(args, "_scene_deadline", None))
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
                        "--endpoint",spec["endpoint"],"--timeout",str(spec["timeout_seconds"])],spec["timeout_seconds"]+15, deadline=getattr(args, "_scene_deadline", None))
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
        args._scene_deadline = start + conf["scene_timeout"]
        args.checkpoint_blocks=conf["checkpoint_blocks"];args.checkpoint_seconds=conf["checkpoint_seconds"]
        args.min_free_gib = max(getattr(args, "min_free_gib", 0), conf["min_free_gib"] + conf["disk_guard_gib"])
        try:
            if self.reader is None:
                try:self.reader=(self.factory or (MPCReader if self.backend=="mpc" else GEEReader))(self.spec,args)
                except OSError:raise BackendError("worker_start") from None
            remaining = args._scene_deadline - monotonic()
            if remaining <= 0:
                raise BackendError("network_timeout")
            if self.backend=="mpc":self.reader.begin(key,descriptor,remaining)
            else:self.reader.begin(key,descriptor,remaining,approval)
            result=extract_scene(graph,store,key,descriptor,args,self.reader,cache,locks)
            return {"ok":True,"result":result,"seconds":monotonic()-start}
        except (SceneLimitError, StorageReserveError) as error:
            kind = "scene_limit" if isinstance(error, SceneLimitError) else "disk_reserve"
            return {"ok":False,"kind":kind,"seconds":monotonic()-start}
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


class AttemptLedger:
    def __init__(self, db, store):
        self.db = db
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA temp_store=FILE")
        db.execute("PRAGMA cache_size=-8192")
        db.execute("PRAGMA temp.cache_size=-8192")
        db.executescript("""
            CREATE TABLE IF NOT EXISTS attempts(
                token TEXT PRIMARY KEY, scene_key TEXT NOT NULL, pool TEXT NOT NULL,
                state TEXT NOT NULL, seconds REAL, kind TEXT, metrics TEXT);
            CREATE INDEX IF NOT EXISTS attempts_scene ON attempts(scene_key);
            CREATE INDEX IF NOT EXISTS attempts_state ON attempts(state);
            CREATE UNIQUE INDEX IF NOT EXISTS active_scene ON attempts(scene_key) WHERE state='claimed';
            CREATE TEMP TABLE published(
                scene_key TEXT PRIMARY KEY, status TEXT NOT NULL,
                attempts INTEGER NOT NULL, retryable INTEGER NOT NULL) WITHOUT ROWID;
            CREATE TEMP TABLE pending(scene_key TEXT PRIMARY KEY, was_initial INTEGER NOT NULL, resolved INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID;
            CREATE TEMP TABLE tried(
                scene_key TEXT NOT NULL, pool TEXT NOT NULL, PRIMARY KEY(scene_key, pool)) WITHOUT ROWID;
        """)
        with db:
            claims = db.execute(
                "SELECT token,scene_key FROM attempts WHERE state='claimed'"
            ).fetchall()
            for token, key in claims:
                previous = previous_result(shard_path(store, key), key)
                if previous and previous.get("task_token") == token:
                    db.execute("UPDATE attempts SET state='published',kind=? WHERE token=?",
                               (previous["status"], token))
                else:
                    db.execute("UPDATE attempts SET state='interrupted' WHERE token=?", (token,))
            db.executemany(
                "INSERT INTO published VALUES (?,?,?,?)",
                ((key, r["status"], r["attempts"], any(x["retryable"] for x in r["issues"].values()))
                 for key, r in existing_results(store)),
            )
            db.executemany("INSERT INTO pending(scene_key,was_initial) VALUES (?,1)", ((key,) for key in pending_keys(store)))
        self.processed, self.complete = db.execute(
            "SELECT count(*), coalesce(sum(status='complete'),0) FROM published"
        ).fetchone()
        self.pending = db.execute("SELECT count(*) FROM pending").fetchone()[0]

    def eligible(self, key, args):
        initial_pending, status, attempts, retryable = self.db.execute("""
            SELECT EXISTS(SELECT 1 FROM pending WHERE scene_key=? AND was_initial=1),
                   p.status, p.attempts, p.retryable
            FROM (SELECT 1) LEFT JOIN published p ON p.scene_key=?""", (key, key)).fetchone()
        if initial_pending:
            return False
        if status is None:
            return not args.repair_only or self.db.execute(
                "SELECT 1 FROM attempts WHERE scene_key=? AND state IN ('failed','interrupted') LIMIT 1",
                (key,),
            ).fetchone() is not None
        return (status != "complete" and attempts < args.max_scene_attempts
                and (args.retry_permanent or retryable))

    def can_claim(self, key, name, resume, max_attempts):
        if self.db.execute("SELECT 1 FROM tried WHERE scene_key=? AND pool=?", (key, name)).fetchone():
            return False
        attempts, interrupted = self.db.execute("""
            SELECT count(*) FILTER (WHERE state<>'interrupted'),
                   coalesce(max(state='interrupted'),0)
            FROM attempts WHERE scene_key=?""", (key,)).fetchone()
        if attempts < max_attempts:
            return True
        # An interrupted checkpoint may get one recovery attempt beyond a lowered cap.
        return bool(resume and interrupted and not self.db.execute(
            "SELECT 1 FROM tried WHERE scene_key=? LIMIT 1", (key,),
        ).fetchone())

    def claim(self, key, name):
        token = uuid.uuid4().hex
        with self.db:
            self.db.execute("INSERT INTO attempts(token,scene_key,pool,state) VALUES (?,?,?,'claimed')",
                            (token, key, name))
            self.db.execute("INSERT INTO tried VALUES (?,?)", (key, name))
        return token

    def finish(self, token, key, attempt, store, pilot):
        if attempt["ok"]:
            output = attempt["result"]
            status = output["status"]
            latest = previous_result(shard_path(store, key), key) if status != "complete" else None
            retryable = bool(latest and any(e.get("retryable") for e in latest["issues"].values()))
            metrics = canonical(output["metrics"]) if pilot else None
            with self.db:
                self.db.execute("UPDATE attempts SET state='published',seconds=?,kind=?,metrics=? WHERE token=?",
                                (attempt["seconds"], status, metrics, token))
                changed = self.db.execute("INSERT OR IGNORE INTO published VALUES (?,?,?,?)",
                                          (key, status, 0, retryable)).rowcount
                self.db.execute("UPDATE published SET status=?, attempts=attempts+1, retryable=? WHERE scene_key=?",
                                (status, retryable, key))
                recovered = self.db.execute(
                    "UPDATE pending SET resolved=1 WHERE scene_key=? AND resolved=0", (key,),
                ).rowcount
            self.processed += changed
            self.complete += int(status == "complete")
            self.pending -= recovered
            return retryable
        kind = attempt["kind"]
        with self.db:
            self.db.execute("UPDATE attempts SET state='failed',seconds=?,kind=? WHERE token=?",
                            (attempt["seconds"], kind, token))
            if pending_descriptor(shard_path(store, key), key) is not None:
                added = self.db.execute("""
                    INSERT INTO pending(scene_key,was_initial) VALUES (?,0)
                    ON CONFLICT(scene_key) DO UPDATE SET resolved=0 WHERE resolved<>0""",
                    (key,),
                ).rowcount
                self.pending += added
        return kind not in {"scene_limit", "disk_reserve"}


class PoolStats:
    """Keep exact totals and a fixed-size sample for duration quantiles."""
    sample_size = 2048

    def __init__(self):
        self.metrics = Counter()
        self.total_seconds = 0.0
        self.durations = []
        self.random = Random(0)

    def add(self, attempt):
        m = self.metrics
        m["attempted"] += 1
        seconds = attempt["seconds"]
        self.total_seconds += seconds
        if len(self.durations) < self.sample_size:
            self.durations.append(seconds)
        else:
            position = self.random.randrange(m["attempted"])
            if position < self.sample_size:
                self.durations[position] = seconds
        if attempt["ok"]:
            result = attempt["result"]
            m[result["status"]] += 1
            m.update(result["metrics"])
        else:
            m["failed"] += 1
            m["error_" + attempt["kind"]] += 1

    def report(self, elapsed):
        m = self.metrics
        sample = sorted(self.durations)
        return {
            **dict(m), "wall_elapsed_seconds": elapsed,
            "scenes_per_hour": m["complete"] * 3600 / elapsed,
            "failure_rate": m["failed"] / m["attempted"],
            "valid_pixels_per_hour": m["valid_pixels"] * 3600 / elapsed,
            "valid_band_values_per_hour": m["valid_band_values"] * 3600 / elapsed,
            "mean_scene_seconds": self.total_seconds / m["attempted"],
            "median_scene_seconds": statistics.median(sample),
            "p95_scene_seconds": sample[math.ceil(.95 * len(sample)) - 1],
            "p99_scene_seconds": sample[math.ceil(.99 * len(sample)) - 1],
            "duration_sample_size": len(sample),
        }


def schedule(graph, store, args, cache, max_scenes=None, *, reader_factory=None, registry_override=None):
    data = store.parent
    store.mkdir(exist_ok=True)
    for path in store.glob("pixels-*.sqlite"):
        with closing(open_shard(path)):
            pass
    cfgpath = Path(args.runtime_config)
    config = load_config(cfgpath)
    approval_error = None
    allow_gee = getattr(args, "allow_gee", False)
    try:
        registry = registry_override
        if registry is None:
            registry = load_approvals(HERE / "gee_approvals.json") if allow_gee else {}
    except (OSError, ValueError, TypeError, KeyError, AttributeError, sqlite3.Error):
        registry = {}
        approval_error = "invalid_approval_registry"
    with closing(sqlite3.connect(data / "dispatch.sqlite", timeout=30)) as db, closing(open_graph(graph, True)) as g:
        if not get_meta(g, "sealed"):
            raise ValueError("Unsealed graph")
        ledger = AttemptLedger(db, store)
        return run_schedule(graph, store, args, cache, max_scenes, reader_factory,
                            g, ledger, cfgpath, config, registry, approval_error)


def run_schedule(graph, store, args, cache, max_scenes, reader_factory,
                 graph_db, ledger, cfgpath, config, registry, approval_error):
    data = store.parent
    total = graph_db.execute("SELECT count(*) FROM scenes").fetchone()[0]
    watchdog = StallWatchdog(getattr(args, "abort_stall_seconds", 0), getattr(args, "scene_stall_seconds", 0))
    worker_args = SimpleNamespace(**vars(args))
    worker_args._activity = watchdog.touch
    start = monotonic()
    stats = defaultdict(PoolStats)
    resource_peaks = Counter()
    cpu_by_pid = {}
    cpu_closed = Counter()
    locks = [Lock() for _ in range(256)]
    slots = []
    active = {}
    active_keys = set()
    paused = set()
    consecutive = Counter()
    count = blocked = reserved = 0
    first = first_cog = None
    gib = 1024 ** 3
    parent = sample_process(os.getpid())
    parent_reserve = max(gib // 4, parent["rss_bytes"] if parent else 0)
    observed_rss = parent_reserve
    pilot = getattr(args, "pilot_rows_per_queue", None) is not None

    def candidate(key, blob, resume):
        descriptor = decode(blob)
        pairs = graph_db.execute("SELECT count(*) FROM pairs WHERE scene_key=?", (key,)).fetchone()[0]
        estimate = memory_estimate(pairs, len(descriptor["assets"]), args.size)
        return key, descriptor, resume, estimate

    def tasks():
        for (key,) in ledger.db.execute("SELECT scene_key FROM pending WHERE was_initial=1 ORDER BY scene_key"):
            row = graph_db.execute("SELECT descriptor FROM scenes WHERE scene_key=?", (key,)).fetchone()
            status = ledger.db.execute("SELECT status FROM published WHERE scene_key=?", (key,)).fetchone()
            if not row or status == ("complete",):
                raise ValueError("Invalid pending scene")
            yield candidate(key, row[0], True)
        for index, (key, blob) in enumerate(graph_db.execute("SELECT scene_key,descriptor FROM scenes ORDER BY scene_key")):
            if index % 4096 == 0 and not active:
                watchdog.touch()
            if ledger.eligible(key, args):
                yield candidate(key, blob, False)

    def status(reason=None):
        nonlocal observed_rss
        group_rss = Counter()
        cpus = {}
        process_ids = [("parent", os.getpid())]
        for slot in slots:
            wire = getattr(slot.reader, "wire", None)
            if wire is not None:
                process_ids.append((slot.pool, wire.p.pid))
        for name, pid in process_ids:
            sample = sample_process(pid)
            if sample:
                group_rss[name] += sample["rss_bytes"]
                cpus[name, pid] = sample["cpu_seconds"] or 0
        for identity in cpu_by_pid.keys() - cpus.keys():
            cpu_closed[identity[0]] += cpu_by_pid[identity]
        cpu_by_pid.clear()
        cpu_by_pid.update(cpus)
        cpu_total = cpu_closed.copy()
        for (name, _pid), seconds in cpus.items():
            cpu_total[name] += seconds
        for name, value in group_rss.items():
            resource_peaks[name] = max(resource_peaks[name], value)
        observed_rss = sum(group_rss.values()) or parent_reserve
        resource_peaks["combined"] = max(resource_peaks["combined"], observed_rss)
        elapsed = max(monotonic() - start, .001)
        final = reason is not None
        all_complete = ledger.complete == total
        value = {
            "total_scenes": total, "processed_scenes": ledger.processed, "complete_scenes": ledger.complete,
            "unprocessed_scenes": total - ledger.processed, "uncompleted_scenes": total - ledger.complete,
            "attempts_this_invocation": count, "first_published_seconds": first, "first_cog_scene_seconds": first_cog,
            "elapsed_seconds": elapsed, "sampled_peak_rss_bytes": dict(resource_peaks),
            "sampled_cpu_seconds": dict(cpu_total), "blocked_this_invocation": blocked,
            "pending_recovery": sum(1 for _ in pending_keys(store)) if final else ledger.pending,
            "pools": {name: pool.report(elapsed) for name, pool in stats.items()},
            "active": len(active), "paused_pools": sorted(paused), "reserved_memory_bytes": reserved,
            "storage": storage_metrics(data), "finished": final and all_complete,
            "invocation_finished": final, "all_complete": all_complete,
            "stop_reason": ("all_complete" if all_complete else reason) if final else None,
            "configuration_errors": config["configuration_errors"] if config else {"global": "invalid_configuration"},
            "approval_error": approval_error,
        }
        atomic(data / "extract_live.json", value)
        return value

    def overhead(slot):
        return (slot.spec.get("cache_mb", 0) + 256) * 1024 ** 2

    source = iter(tasks())
    backlog = deque()
    exhausted = False
    disk_stopped = False
    last_log = 0.0
    next_reload = 0.0
    config_stamp = None
    reload_seconds = config["global"]["reload_seconds"]
    with watchdog, ThreadPoolExecutor(max_workers=96) as pool:
        try:
            while True:
                try:
                    entry = cfgpath.stat()
                    stamp = entry.st_mtime_ns, entry.st_size, entry.st_ino
                except OSError:
                    stamp = None
                if stamp != config_stamp or monotonic() >= next_reload:
                    config_stamp = stamp
                    try:
                        config = load_config(cfgpath)
                    except (OSError, ValueError, KeyError, TypeError):
                        config = None
                    if config:
                        reload_seconds = config["global"]["reload_seconds"]
                    next_reload = monotonic() + reload_seconds
                controls = config["global"] if config else None
                desired = {}
                if controls and not disk_stopped:
                    if config["mpc"]["enabled"]:
                        desired["mpc"] = "mpc", config["mpc"]
                    if getattr(args, "allow_gee", False) and config["gee"]["enabled"] and config["gee"]["canonical_write_enabled"]:
                        for spec in config["gee"]["projects"]:
                            desired[spec["project_id"]] = "gee", spec
                busy = {entry[0] for entry in active.values()}
                for slot in list(slots):
                    if slot not in busy and (slot.pool not in desired or slot.spec != desired[slot.pool][1] or slot.pool in paused):
                        slot.close()
                        slots.remove(slot)
                memory = controls["memory_gib"] * gib if controls else 0
                slot_bytes = sum(map(overhead, slots))
                for name, (backend, spec) in desired.items():
                    if name in paused:
                        continue
                    current = [s for s in slots if s.pool == name]
                    if any(s.spec != spec for s in current):
                        continue  # Drain the old generation before replacing it.
                    while len(current) < spec["workers"] and len(slots) < 96:
                        slot = Slot(backend, spec, worker_args, reader_factory)
                        cost = overhead(slot)
                        if slot_bytes + cost > memory * .5 or max(parent_reserve + slot_bytes, observed_rss) + cost > memory:
                            break
                        current.append(slot)
                        slots.append(slot)
                        slot_bytes += cost
                if desired and not disk_stopped:
                    while len(backlog) < max(32, len(slots) * 2) and not exhausted:
                        item = next(source, None)
                        if item is None:
                            exhausted = True
                            break
                        backlog.append(item)
                if controls:
                    disk_reserve = max(getattr(args, "min_free_gib", 0),
                                       controls["min_free_gib"] + controls["disk_guard_gib"]) * gib
                    disk_free = shutil.disk_usage(data).free
                else:
                    disk_reserve = disk_free = 0
                for slot in sorted(slots, key=lambda s: s.backend == "mpc"):
                    if slot in busy or slot.pool not in desired or slot.pool in paused:
                        continue
                    if max_scenes is not None and count >= max_scenes:
                        break
                    selected = None
                    for item in backlog:
                        key, descriptor, resume, estimate = item
                        if key in active_keys:
                            continue
                        if max(parent_reserve + slot_bytes + reserved, observed_rss) + estimate > memory:
                            continue
                        if disk_free < disk_reserve + reserved + estimate:
                            continue
                        approval = None
                        if slot.backend == "gee":
                            if key not in slot.spec["scene_keys"]:
                                continue
                            approval = approved_scene(registry, key, descriptor, slot.pool)
                            if approval is None:
                                continue
                        if ledger.can_claim(key, slot.pool, resume, controls["max_attempts"]):
                            selected = item
                            break
                    if selected is None:
                        continue
                    backlog.remove(selected)
                    key, descriptor, resume, estimate = selected
                    token = ledger.claim(key, slot.pool)
                    watchdog.start_scene(key)
                    future = pool.submit(slot.task, graph, store, key, descriptor, cache, locks, controls, approval, token)
                    active[future] = slot, selected, token
                    active_keys.add(key)
                    reserved += estimate
                    count += 1
                if not active:
                    if max_scenes is not None and count >= max_scenes:
                        return status("scene_limit_reached")
                    if disk_stopped or controls and disk_free <= disk_reserve:
                        return status("disk_reserve")
                    if not desired:
                        return status("invalid_configuration" if not config or config["configuration_errors"] else "no_enabled_backend")
                    if all(name in paused for name in desired):
                        return status("all_pools_paused")
                    if not slots:
                        return status("memory_budget")
                    blocked += len(backlog)
                    backlog.clear()
                    if exhausted:
                        return status("no_eligible_scenes")
                    watchdog.touch()
                    continue
                done, _ = wait(active, timeout=min(2, reload_seconds), return_when=FIRST_COMPLETED)
                for future in done:
                    slot, item, token = active.pop(future)
                    key, _descriptor, resume, estimate = item
                    active_keys.remove(key)
                    reserved -= estimate
                    attempt = future.result()
                    stats[slot.pool].add(attempt)
                    retry = ledger.finish(token, key, attempt, store, pilot)
                    watchdog.finish_scene(key)
                    if attempt["ok"]:
                        consecutive[slot.pool] = 0
                        if first is None:
                            first = monotonic() - start
                        if first_cog is None and attempt["result"]["metrics"].get("cog_blocks_read", 0):
                            first_cog = monotonic() - start
                    else:
                        kind = attempt["kind"]
                        if kind == "disk_reserve":
                            disk_stopped = True
                        elif kind != "scene_limit":
                            consecutive[slot.pool] += 1
                            if (slot.backend == "gee" and kind in {"quota", "authentication", "permission", "initialization"}
                                    or consecutive[slot.pool] >= 3 and kind in {
                                        "network_timeout", "network", "worker_exit", "initialization", "worker_error", "worker_start"
                                    }):
                                paused.add(slot.pool)
                    if retry:
                        backlog.append(item if not attempt["ok"] else (key, _descriptor, False, estimate))
                if monotonic() - last_log >= (controls["log_seconds"] if controls else 5):
                    print(mpc.json_text(status()), flush=True)
                    last_log = monotonic()
        finally:
            # A fatal exception still lets already running scene transactions settle before a worker is closed.
            if active:
                wait(active)
            for slot in slots:
                slot.close()
