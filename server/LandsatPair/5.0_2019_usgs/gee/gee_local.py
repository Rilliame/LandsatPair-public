"""Local GEE validation controller; no production DB writes or cloud exports.

Run in the existing MPC Python environment. GEE calls live only in its venv.
One active project for the shared workload, with independently initialized
worker processes. Multiple saved project IDs are hot-switchable; never switch
projects automatically in response to a quota error.
"""
import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from contextlib import closing
from functools import partial
import hashlib
import json
from pathlib import Path
from queue import Queue, Empty
import re
import sqlite3
import subprocess
import sys
from threading import Thread
from time import monotonic
import uuid

from .gee_worker import asset_id, check_grid, BAND, MAX_SIDE

HERE=Path(__file__).resolve().parent
VENV_PYTHON=HERE.parent.parent/".venv_gee"/"Scripts"/"python.exe"
PYTHON=VENV_PYTHON if VENV_PYTHON.is_file() else Path(sys.executable)
WORKER=HERE/"gee_worker.py"

def canonical(value):
    return json.dumps(value,sort_keys=True,ensure_ascii=False,allow_nan=False,separators=(",",":"))
def digest(value):
    return hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()

def config_read(path, validation_project=None):
    cfg=json.loads(path.read_text(encoding="utf-8-sig"))
    enabled=cfg.get("enabled",cfg.get("gee_enabled"))
    if type(enabled) is not bool or not isinstance(cfg.get("projects"),list):
        raise ValueError("Invalid GEE runtime config")
    projects={}
    for p in cfg["projects"]:
        project=p["project_id"]
        if not isinstance(project,str) or not re.fullmatch(r"[a-z][a-z0-9-]{4,62}[a-z0-9]",project) or project in projects:
            raise ValueError("Invalid or duplicate project ID")
        workers=p["workers"];timeout=p.get("timeout_seconds",90)
        endpoint=p.get("endpoint","highvolume")
        if (type(workers) is not int or not 1<=workers<=32 or type(timeout) is not int
                or not 1<=timeout<=600 or endpoint not in ("standard","highvolume")):
            raise ValueError("Invalid project runtime parameters")
        enabled=p.get("enabled",True)
        if type(enabled) is not bool:raise ValueError("Invalid project enabled flag")
        projects[project]=(project,workers,endpoint,timeout) if enabled else None
    active=validation_project or cfg.get("active_project")
    if active is not None and active not in projects:
        raise ValueError("Active project is not configured")
    if enabled and active is None:
        raise ValueError("GEE enabled without an active project")
    return projects[active] if enabled or validation_project else None

class WorkerError(RuntimeError):
    def __init__(self, message, category="worker_error"):
        super().__init__(message)
        self.category = category

class Client:
    def __init__(self,spec,*,python=PYTHON,script=WORKER):
        self.project,_,endpoint,timeout=spec
        self.timeout=timeout+15
        self.p=subprocess.Popen([str(python),"-B","-X","utf8","-u",str(script),
            "--project",self.project,"--endpoint",endpoint,"--timeout",str(timeout)],
            stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,
            text=True,encoding="utf-8",bufsize=1)
        self.inbox=Queue()
        self.thread=Thread(target=self._read,daemon=True);self.thread.start()
        try:
            reply=self._next()
            if reply.get("ready") is not True:
                raise WorkerError("GEE initialization failed", str(reply.get("category", "initialization")))
        except BaseException:
            self.close()
            raise
    def _read(self):
        try:
            for line in self.p.stdout:
                self.inbox.put(json.loads(line))
        except Exception:
            self.inbox.put(None)
        finally:
            self.inbox.put(None)
    def _next(self):
        try:reply=self.inbox.get(timeout=self.timeout)
        except Empty:raise WorkerError("GEE child response timeout", "network") from None
        if not isinstance(reply,dict):raise WorkerError("GEE child exited or invalid IPC")
        return reply
    def call(self,op,**payload):
        rid=uuid.uuid4().hex
        try:
            self.p.stdin.write(canonical({"op":op,"request_id":rid,**payload})+"\n");self.p.stdin.flush()
            reply=self._next()
            if reply.get("request_id")!=rid:raise WorkerError("GEE IPC response identity differs")
            if reply.get("ok") is not True:
                error = WorkerError("GEE request failed", str(reply.get("category", "worker_error")))
                error_type = reply.get("error_type")
                if isinstance(error_type, str) and len(error_type) <= 80 and error_type.isidentifier():
                    error.error_type = error_type
                raise error
            return reply["result"]
        except OSError:
            self.close()
            raise WorkerError("GEE worker pipe failed", "worker_error") from None
        except WorkerError:
            self.close()
            raise
    def close(self):
        if self.p.poll() is None:
            self.p.terminate()
            try:self.p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.p.kill();self.p.wait(timeout=5)
        if self.p.stdin:self.p.stdin.close()
        if self.p.stdout:self.p.stdout.close()

def windows(cells):
    blocks=defaultdict(list)
    for r,c in cells:blocks[r//MAX_SIDE,c//MAX_SIDE].append((r,c))
    for group in blocks.values():
        r=min(x[0] for x in group);c=min(x[1] for x in group)
        yield [r,c,max(x[0] for x in group)-r+1,max(x[1] for x in group)-c+1],[list(x) for x in group]

def equivalent_grid(expected,actual):
    from rasterio.crs import CRS
    return (CRS.from_user_input(expected["crs"])==CRS.from_user_input(actual["crs"])
            and expected["transform"]==actual["transform"]
            and expected["height"]==actual["height"] and expected["width"]==actual["width"])

def verify_job(job):
    asset_id(job["product_id"])
    if not BAND.fullmatch(job["band"]):raise ValueError("Invalid raw band")
    grid=job["mpc_grid"]
    if check_grid({"crs":grid["crs"],"crs_transform":grid["transform"],
                   "dimensions":[grid["width"],grid["height"]]})!=grid:
        raise ValueError("Invalid normalized MPC grid")
    expected={}
    for r,c,val in job["expected"]:
        if (type(r) is not int or type(c) is not int or not 0<=r<grid["height"] or not 0<=c<grid["width"]
                or (val is not None and type(val) is not int) or (r,c) in expected):
            raise ValueError("Invalid/duplicate expected pixel")
        expected[r,c]=val
    if not expected or len(expected)>100000:
        raise ValueError("Validation job must contain 1..100000 authoritative MPC cells")
    return expected

def compare(job,client):
    expected=verify_job(job)
    product=job["product_id"];band=job["band"]
    meta=client.call("inspect",product_id=product)
    if meta["product_id"]!=product or meta["asset_id"]!=asset_id(product) or band not in meta["bands"]:
        raise ValueError("GEE product/band mismatch")
    grid=check_grid(meta["bands"][band])
    if not equivalent_grid(job["mpc_grid"],grid):
        raise ValueError("MPC / GEE native grid mismatch")
    actual={}
    for window,cells in windows(sorted(expected)):
        response=client.call("read",product_id=product,band=band,grid=grid,window=window,cells=cells)
        if (response["asset_id"]!=meta["asset_id"] or response["product_id"]!=product
                or response["band"]!=band or response["grid"]!=grid
                or response["system_version"]!=meta["system_version"]):
            raise ValueError("GEE response source changed")
        got={}
        for row,col,value in response["rows"]:
            if (type(row) is not int or type(col) is not int or (row,col) in got
                    or (value is not None and type(value) is not int)):
                raise ValueError("Invalid GEE pixel response")
            got[row,col]=value
        if set(got)!={tuple(x) for x in cells}:raise ValueError("Missing or extra GEE cells")
        actual.update(got)
    rows=[[r,c,expected[r,c],actual[r,c]] for r,c in sorted(expected)]
    mismatches=sum(e!=a for _,_,e,a in rows)
    report={"job_sha256":digest(job),"project_id":client.project,
            "product_id":product,"asset_id":meta["asset_id"],"system_version":meta["system_version"],
            "band":band,"grid":grid,"sample_cells":len(rows),"mismatches":mismatches,
            "expected_nulls":sum(e is None for _,_,e,a in rows),
            "expected_zeros":sum(e==0 for _,_,e,a in rows),
            "status":"sample_equal" if mismatches==0 else "mismatch",
            "canonical_write_authorized":False}
    return report,rows

def open_local(path):
    db=sqlite3.connect(path,timeout=30)
    application=0x47454543
    if db.execute("PRAGMA application_id").fetchone()[0]!=application and db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' LIMIT 1").fetchone():
        db.close();raise ValueError("Refusing to use a non-GEE-validation SQLite file")
    db.execute("PRAGMA foreign_keys=ON")
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    db.executescript("""
      BEGIN IMMEDIATE;
      CREATE TABLE IF NOT EXISTS checks(
        job_id TEXT PRIMARY KEY, job BLOB NOT NULL, report TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS values_check(
        job_id TEXT NOT NULL REFERENCES checks(job_id),row INTEGER NOT NULL,col INTEGER NOT NULL,
        expected INTEGER,actual INTEGER,PRIMARY KEY(job_id,row,col)) WITHOUT ROWID;
      PRAGMA application_id=1195722051;
      COMMIT;
    """)
    return db

def publish(db,job,report,rows):
    key=digest(job)
    if key!=report["job_sha256"] or report["sample_cells"]!=len(rows):
        raise ValueError("Local result identity mismatch")
    with db:
        db.execute("INSERT INTO checks VALUES (?,?,?)",(key,canonical(job),canonical(report)))
        db.executemany("INSERT INTO values_check VALUES (?,?,?,?,?)",((key,*row) for row in rows))

def run(jobs,config,output,*,client_factory=Client,validation_project=None):
    """Bounded isolated pilot pool; reload config before each new job.
    A change of project drains previous project first, not quota-based rotation.
    Each successful comparison is saved locally in one SQLite transaction.
    """
    for job in jobs:verify_job(job)
    if len({digest(x) for x in jobs})!=len(jobs):raise ValueError("Duplicate validation job")
    with closing(open_local(output)) as db,ThreadPoolExecutor(max_workers=32) as pool:
        pending_jobs=iter(x for x in jobs if not db.execute("SELECT 1 FROM checks WHERE job_id=?",(digest(x),)).fetchone())
        head=next(pending_jobs,None)
        pending={};current=None;failed=0;halted=False
        def task(job,spec):
            client=client_factory(spec)
            try:return compare(job,client)
            finally:client.close()
        while head is not None or pending:
            try:spec=config_read(config,validation_project)
            except (OSError,ValueError,KeyError,TypeError):spec=None
            if halted:spec=None
            # A disabled pool or project switch never interrupts already admitted work.
            if spec!=current and not pending:current=spec
            while head is not None and current is not None and spec==current and len(pending)<current[1]:
                future=pool.submit(task,head,current)
                pending[future]=head;head=next(pending_jobs,None)
            if not pending:
                # Exit cleanly when disabled; next invocation resumes uncommitted jobs.
                break
            done,_=wait(pending,timeout=2,return_when=FIRST_COMPLETED)
            for f in done:
                job=pending.pop(f)
                try:report,rows=f.result()
                except (WorkerError,ValueError) as error:
                    failed+=1
                    if isinstance(error,WorkerError):halted=True
                    print(canonical({"job_sha256":digest(job),"status":"uncommitted_failure",
                                     "error_type":type(error).__name__}),flush=True)
                else:
                    publish(db,job,report,rows)
                    print(canonical(report),flush=True)
        committed=sum(db.execute("SELECT 1 FROM checks WHERE job_id=?",(digest(job),)).fetchone() is not None for job in jobs)
        result={"committed":committed,"input_jobs":len(jobs),
                "failures_this_invocation":failed,"halted_after_worker_error":halted,"canonical_write_authorized":False}
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        return result

def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config",type=Path,default=HERE/"runtime_config.json")
    p.add_argument("--jobs",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    p.add_argument("--project",required=True,help="Configured project for this independent validation")
    p.add_argument("--execute",action="store_true")
    args=p.parse_args(argv)
    if not args.execute:p.error("Explicit --execute required for network access")
    out=args.output.resolve()
    if out.suffix!=".sqlite":
        p.error("Use an independent local validation SQLite file")
    jobs=json.loads(args.jobs.read_text(encoding="utf-8"))
    if not isinstance(jobs,list):p.error("Expected a JSON list of validation jobs")
    if config_read(args.config,args.project) is None:
        p.error("This project is disabled or has no validation settings")
    out.parent.mkdir(parents=True,exist_ok=True)
    raw=json.loads(args.config.read_text(encoding="utf-8-sig"))
    python=(args.config.resolve().parent/raw["python"]).resolve() if raw.get("python") else PYTHON
    report=run(jobs,args.config,out,client_factory=partial(Client,python=python),validation_project=args.project)
    print(canonical(report))
    return 0 if report["committed"]==report["input_jobs"] else 2

if __name__=="__main__":raise SystemExit(main())
