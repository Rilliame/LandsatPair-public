"""V4 staged runner. Explicit authorization is required for any write stage."""
import argparse
from collections import Counter
from contextlib import closing
from pathlib import Path
import sqlite3
import shutil
import sys

import landsat_mpc_pipeline as mpc
from landsat_mpc_optimized_io import Catalog
from reliability_v41 import CheckpointRaster, cross_queue_scan, source_stamp, audit_sparse
from v32_support import recover_snapshot
from schedule_v3 import digest
from graph_v4 import (QUEUES,read_json,history_inventory,open_graph,get_meta,set_meta,plan_queue)
from extract_v4 import extract_all,existing_results,pending_keys,FrozenBandCache
from compat_v4 import export_all
from storage_v42 import storage_metrics

HERE=Path(__file__).resolve().parent
ROOT=HERE.parent
REQUESTS=ROOT/"hourly_tables_20261202"/"hourly_tables_20261202"/"requests"
V32=ROOT/"mpc_v3"/"data_v32"
SCIENCE_SOURCE=ROOT/"mpc_hourly_ph_alk_v2"/"run.json"
VERSION="4.2"

def free_check(path,minimum):
    free=shutil.disk_usage(path).free
    if free<minimum*1024**3:
        raise OSError(f"Free disk {free/1024**3:.1f} GiB is below --min-free-gib={minimum}")

def preflight(pilot_rows=None):
    planned={}
    specs={}
    for queue in QUEUES:
        files,errors=mpc.input_plan(REQUESTS/queue if pilot_rows is None else REQUESTS/queue/"source-1.parquet")
        if pilot_rows is not None and (not files or files[0][1]["rows"]<pilot_rows):
            raise ValueError(f"Pilot must fit in the first source file: {queue}")
        if errors:
            raise ValueError(f"Input preflight errors: {errors[:5]}")
        planned[queue]=files
        specs[queue]=[{"path":str(path),**detail} for path,detail in files]
    return planned,specs

def contract_for(data,specs,pilot_rows=None):
    base=read_json(SCIENCE_SOURCE)["settings"]
    expected=base["source_files"] if pilot_rows is None else base["source_files"][:1]
    if specs["ph_alk"]!=expected:
        raise ValueError("Original pH/alkalinity inputs differ from V2")
    science={k:v for k,v in base.items() if k not in {"source_files","index"}}
    marker=data/"run.json"
    if marker.exists():
        saved=read_json(marker)
        contract=saved["contract"]
        if (saved["run_id"]!=digest(contract)[:24] or contract["version"]!=VERSION
                or contract["science"]!=science or contract["sources"]!=specs or contract.get("pilot_rows")!=pilot_rows
                or contract["code_sha256"]!=mpc.file_sha256(Path(__file__))):
            raise ValueError("V4 run contract changed; use a new output")
        return saved
    stamps={name:source_stamp(V32/(name+".sqlite")) for name in ("catalog","pixels")}
    contract={"version":VERSION,"science":science,"sources":specs,
              "handoff_source_stamps":stamps,
              "handoff_policy":"manual_quiescent_sources" if pilot_rows is None else "pilot_independent_online_snapshots",
              "code_sha256":mpc.file_sha256(Path(__file__)),
              "catalog_source":str(V32/"catalog.sqlite"),
              "pixels_source":str(V32/"pixels.sqlite"),
              "pilot_rows":pilot_rows,
              "history":{q:(history_inventory(ROOT,q,specs[q],science) if pilot_rows is None else
                          {"history":{},"schedule":None,"legacy_failure_ledger":None,"pilot_rows":pilot_rows})
                         for q in QUEUES}}
    if pilot_rows is None and stamps!={name:source_stamp(V32/(name+".sqlite")) for name in ("catalog","pixels")}:
        raise RuntimeError("V3.2 sources changed while freezing historical inventory. Manually pause before handoff.")
    saved={"run_id":digest(contract)[:24],"contract":contract}
    mpc.save_json(marker,saved)
    return saved

def apply_science(args,science):
    for k in ("batch_size","search_days","size","missions","include_tier2",
              "water_rule","min_mndwi","max_distance_m"):
        setattr(args,k,science[k])
    args.mode,args.bands,args.derive="all","all","inline"
    args.no_head,args.lazy_catalog,args.attempts=False,True,2

def verify_handoff(data,saved):
    path=data/"handoff.json"
    marker=read_json(path)
    payload=marker["payload"]
    if (marker["sha256"]!=digest(payload) or payload["run_id"]!=saved["run_id"]
            or payload["history_sha256"]!=digest(saved["contract"]["history"])
            or payload["policy"]!=saved["contract"]["handoff_policy"]):
        raise ValueError("Handoff contract checksum differs")
    for name in ("catalog","pixels"):
        snap=data/(name+".sqlite")
        info=read_json(snap.with_suffix(".snapshot.json"))
        if info!=payload["snapshots"][name]:
            raise ValueError(f"Snapshot provenance differs: {name}")
        if not snap.is_file():
            raise FileNotFoundError(snap)
    # Pixels snapshot is frozen and only read by V4.1. Catalog may grow during planning.
    if mpc.file_sha256(data/"pixels.sqlite")!=payload["snapshots"]["pixels"]["initial_sha256"]:
        raise ValueError("Frozen inherited pixels snapshot changed")
    return marker


def freeze_handoff(data,saved):
    c=saved["contract"]
    if (data/"handoff.json").exists():
        return verify_handoff(data,saved)
    sources={name:Path(c[name+"_source"]) for name in ("catalog","pixels")}
    before={name:source_stamp(path) for name,path in sources.items()}
    manual=c["pilot_rows"] is None
    if manual and before!=c["handoff_source_stamps"]:
        raise RuntimeError("Frozen handoff source changed. Pause V3.2 manually and use a new V4.1 data directory.")
    for name,path in sources.items():
        recover_snapshot(path,data/(name+".sqlite"))
    after={name:source_stamp(path) for name,path in sources.items()}
    if manual and after!=before:
        raise RuntimeError("Source changed during snapshot; do not reuse this handoff directory.")
    if manual:
        # Check both the frozen history inventory and the source stamps again.
        for queue in QUEUES:
            current=history_inventory(ROOT,queue,c["sources"][queue],c["science"])
            if current!=c["history"][queue]:
                raise RuntimeError("Published history changed during manual handoff")
        if {name:source_stamp(path) for name,path in sources.items()}!=before:
            raise RuntimeError("Source changed while checking handoff history")
    snapshots={name:read_json((data/(name+".sqlite")).with_suffix(".snapshot.json")) for name in sources}
    for name in sources:
        if mpc.file_sha256(data/(name+".sqlite"))!=snapshots[name]["initial_sha256"]:
            raise ValueError(f"Unmodified handoff snapshot hash mismatch: {name}")
    payload={"run_id":saved["run_id"],"policy":c["handoff_policy"],"before":before,"after":after,
             "history_sha256":digest(c["history"]),"snapshots":snapshots}
    marker={"payload":payload,"sha256":digest(payload)}
    mpc.save_json(data/"handoff.json",marker)
    return verify_handoff(data,saved)


def plan_stage(args,data,graph,saved,planned):
    c=saved["contract"]
    free_check(data,args.min_free_gib)
    freeze_handoff(data,saved)
    cross_queue_scan(data,planned,c["sources"],c["pilot_rows"],args.min_free_gib)
    args.output=data
    args.plan_total_rows=sum((c["pilot_rows"] if c["pilot_rows"] is not None else sum(d["rows"] for _,d in planned[q])) for q in QUEUES)
    with closing(open_graph(graph)) as db, closing(sqlite3.connect(data/"catalog.sqlite",timeout=30)) as catdb:
        current=get_meta(db,"run_id")
        if current is None:
            with db:
                set_meta(db,"run_id",saved["run_id"])
                set_meta(db,"pilot_rows",c.get("pilot_rows"))
        elif current!=saved["run_id"]:
            raise ValueError("Graph run identity mismatch")
        if get_meta(db,"sealed"):
            return {"complete":True,"new_batches":0}
        index=Catalog(catdb,mpc.INDEX_TILE_DEGREES,mpc.MAX_INDEX_PAGES,True,lazy=True)
        if index.identity!=c["science"]["index_id"]:
            raise ValueError("Catalog snapshot identity changed")
        remaining=args.max_plan_batches
        fresh=0
        for queue in QUEUES:
            if get_meta(db,"complete:"+queue):
                continue
            target=data/"preflight"/queue;target.mkdir(parents=True,exist_ok=True)
            scan=target/"input_id_scan.json"
            if not scan.exists() and c.get("pilot_rows") is None:
                old=(V32/queue/"input_id_scan.json")
                if not old.is_file():
                    old=ROOT/("mpc_hourly_ph_alk_v2" if queue=="ph_alk" else "mpc_hourly_other_v2")/"input_id_scan.json"
                if old.is_file():
                    mpc.save_json(scan,read_json(old))
            errors=[]
            accepted,duplicates=mpc.reuse_or_scan_ids(planned[queue],errors,target)
            if errors or accepted!=planned[queue]:
                raise ValueError(f"Input ID preflight excludes files: {queue}")
            if remaining==0:
                break
            complete,n=plan_queue(db,queue,planned[queue],duplicates,args,index,c["history"][queue],
                                  saved["run_id"],remaining)
            fresh+=n
            if remaining is not None:remaining-=n
            if not complete:
                break
        complete=all(get_meta(db,"complete:"+q) for q in QUEUES)
        counts={"batches":db.execute("SELECT count(*) FROM batches").fetchone()[0],
                "pairs":db.execute("SELECT count(*) FROM pair_data").fetchone()[0],
                "scenes":db.execute("SELECT count(*) FROM scenes").fetchone()[0]}
        if complete:
            # Foreign-key and integrity checks before sealing the global graph.
            if db.execute("PRAGMA integrity_check").fetchall()!=[("ok",)] or db.execute("PRAGMA foreign_key_check").fetchone():
                raise RuntimeError("Candidate graph integrity check failed")
            with db:
                set_meta(db,"sealed",True)
                set_meta(db,"sealed_counts",counts)
        db.execute("PRAGMA busy_timeout=1000")
        wal=db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        return {"complete":complete,"new_batches":fresh,**counts,"wal_checkpoint":wal,"storage":storage_metrics(data)}

def load_contract(data,graph):
    saved=read_json(data/"run.json")
    if saved["run_id"]!=digest(saved["contract"])[:24] or saved["contract"]["version"]!=VERSION:
        raise ValueError("Run contract identity changed")
    if saved["contract"]["code_sha256"]!=mpc.file_sha256(Path(__file__)):
        raise ValueError("Run code identity changed")
    verify_handoff(data,saved)
    with closing(open_graph(graph,True)) as db:
        if get_meta(db,"run_id")!=saved["run_id"] or not get_meta(db,"sealed"):
            raise RuntimeError("Both queues must complete planning before extraction or export")
    return saved

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage",choices=("plan","extract","repair","export","audit","all","status"),default="status")
    parser.add_argument("--execute",action="store_true")
    parser.add_argument("--data-dir",type=Path,default=HERE/"data_v42")
    parser.add_argument("--pilot-rows-per-queue",type=int,
                        help="Seal only a dedicated test subset of the first source in EACH queue; use a separate --data-dir.")
    parser.add_argument("--backend",choices=("mpc",),default="mpc",help="Verified native-grid backend; GEE is not implemented.")
    parser.add_argument("--max-scene-attempts",type=int,default=3,
                        help="Maximum total published attempts per scene across invocations.")
    parser.add_argument("--retry-permanent",action="store_true",help="Explicitly retry even nonretryable asset failures, within the attempt cap.")
    parser.add_argument("--allow-incomplete-export",action="store_true",help="Export a versioned partial-data revision after all scenes have been processed.")
    parser.add_argument("--scene-memory-gib",type=float,default=8.0)
    parser.add_argument("--checkpoint-blocks",type=int,default=16)
    parser.add_argument("--checkpoint-seconds",type=float,default=1.0)
    parser.add_argument("--http-timeout",type=int,default=45)
    parser.add_argument("--connect-timeout",type=int,default=15)
    parser.add_argument("--abort-stall-seconds",type=int,default=1800,
                        help="Exit only this process after this many seconds without scene or checkpoint progress; 0 disables.")
    parser.add_argument("--scene-stall-seconds",type=int,default=1800,
                        help="Exit only this run if ANY active scene stops progressing; 0 disables.")
    parser.add_argument("--progress-batches",type=int,default=25)
    parser.add_argument("--max-plan-batches",type=int)
    parser.add_argument("--max-scenes",type=int)
    parser.add_argument("--max-export-batches",type=int)
    parser.add_argument("--workers",type=int,default=24)
    parser.add_argument("--cache-mb",type=int,default=2048)
    parser.add_argument("--handles",type=int,default=128)
    parser.add_argument("--input-cache-mb",type=int,default=4096)
    parser.add_argument("--stall-seconds",type=int,default=180)
    parser.add_argument("--geometry-chunk",type=int,default=4096)
    parser.add_argument("--max-scene-pairs",type=int,default=500000)
    parser.add_argument("--max-scene-cells",type=int,default=1000000)
    parser.add_argument("--min-free-gib",type=float,default=30)
    parser.add_argument("--disk-guard-gib",type=float,default=2,help="Additional free-space safety margin above minimum.")
    args=parser.parse_args()
    data=args.data_dir.resolve()
    graph=data/"graph.sqlite"
    if data==HERE or not data.is_relative_to(HERE):
        parser.error("Use a dedicated V4.2 data directory under mpc_v42")
    if args.stage=="status":
        if not graph.exists():
            print("No V4.2 graph exists; no work started.")
            return
        with closing(open_graph(graph,True)) as db:
            states=Counter(result["status"] for _,result in existing_results(data/"sparse"))
            print(mpc.json_text({"run_id":get_meta(db,"run_id"),"sealed":get_meta(db,"sealed"),
                "pilot_rows_per_queue":get_meta(db,"pilot_rows"),
                "queue_batches":db.execute("SELECT queue,count(*),sum(input_rows),sum(pair_count) FROM batches GROUP BY queue").fetchall(),
                "processed_scenes":sum(states.values()),"scene_states":dict(states),
                "pending_recovery_scenes":sum(1 for _ in pending_keys(data/"sparse")),"storage":storage_metrics(data)}))
        return
    if args.stage=="audit":
        if not graph.exists():parser.error("No V4.2 graph exists")
        mpc.load_backend()
        # This is the V4.1 writer guard only; audit must not race an active repair.
        with closing(sqlite3.connect((data/"writer.sqlite").as_uri()+"?mode=rw",uri=True,timeout=0)) as guard:
            guard.execute("BEGIN IMMEDIATE")
            saved=load_contract(data,graph)
            result=audit_sparse(graph,data/"sparse")
            print(mpc.json_text(result),flush=True)
            if args.execute:mpc.save_json(data/"audit_manifest.json",{"run_id":saved["run_id"],**result})
        return
    if not args.execute:
        parser.error("Explicit --execute required for writing stages")
    if (min(args.workers,args.cache_mb,args.input_cache_mb,
            args.geometry_chunk,args.max_scene_pairs,args.max_scene_cells,args.max_scene_attempts,
            args.checkpoint_blocks,args.http_timeout,args.connect_timeout,args.progress_batches)<1
            or min(args.handles,args.stall_seconds,args.abort_stall_seconds,args.scene_stall_seconds,args.min_free_gib)<0
            or args.scene_memory_gib<=0 or args.checkpoint_seconds<=0 or args.min_free_gib<30 or args.disk_guard_gib<0
            or any(x is not None and x<1 for x in (args.pilot_rows_per_queue,args.max_plan_batches,args.max_scenes,args.max_export_batches))):
        parser.error("Invalid tuning or limit parameters")
    if args.pilot_rows_per_queue is not None and data==HERE/"data_v42":
        parser.error("Pilot requires a distinct --data-dir under mpc_v42")
    args.min_free_gib+=args.disk_guard_gib
    data.mkdir(parents=True,exist_ok=True)
    free_check(data,args.min_free_gib)
    mpc.load_backend()
    # Protect only this V4 run against a second writer; cross-version handoff is manual.
    with closing(sqlite3.connect(data/"writer.sqlite",timeout=0)) as guard:
        guard.execute("BEGIN IMMEDIATE")
        if args.stage in ("plan","all"):
            if (data/"run.json").exists() and args.pilot_rows_per_queue is None:
                args.pilot_rows_per_queue=read_json(data/"run.json")["contract"].get("pilot_rows")
            planned,specs=preflight(args.pilot_rows_per_queue)
            saved=contract_for(data,specs,args.pilot_rows_per_queue)
            apply_science(args,saved["contract"]["science"])
            summary=plan_stage(args,data,graph,saved,planned)
            mpc.save_json(data/"plan_progress.json",summary)
            print(mpc.json_text(summary),flush=True)
            if args.stage=="plan" or not summary["complete"]:
                return
        saved=load_contract(data,graph)
        apply_science(args,saved["contract"]["science"])
        args.pilot_rows_per_queue=saved["contract"].get("pilot_rows")
        if args.stage in ("extract","repair","all"):
            free_check(data,args.min_free_gib)
            args.repair_only=args.stage=="repair"
            reader=CheckpointRaster(args)
            try:
                with FrozenBandCache(data/"pixels.sqlite") as cache:
                    summary=extract_all(graph,data/"sparse",args,reader,cache,args.max_scenes)
            finally:
                reader.close()
            mpc.save_json(data/"extract_progress.json",summary)
            print(mpc.json_text(summary),flush=True)
            # "all" now means plan + extract. Compatibility export is opt-in.
            return
        if args.stage=="export":
            free_check(data,args.min_free_gib)
            audit=audit_sparse(graph,data/"sparse")
            if audit["counts"].get("pending_scenes",0):
                raise RuntimeError("Uncommitted scene checkpoints exist; finish recovery before export.")
            if not audit["all_processed"] or (not audit["all_complete"] and not args.allow_incomplete_export):
                raise RuntimeError("Export requires complete scenes; use --allow-incomplete-export only for explicitly partial results.")
            revision=data/"compatible"/audit["revision"]
            revision.mkdir(parents=True,exist_ok=True)
            marker={"run_id":saved["run_id"],"audit":audit}
            if (revision/"export_revision.json").exists():
                existing=read_json(revision/"export_revision.json")
                if existing["run_id"]!=saved["run_id"] or existing["audit"]["revision"]!=audit["revision"]:
                    raise ValueError("Existing export revision differs")
            else:
                mpc.save_json(revision/"export_revision.json",marker)
            summary=export_all(graph,data/"sparse",revision,args,saved["run_id"],args.max_export_batches,
                               contract=saved["contract"])
            summary["revision"]=audit["revision"]
            summary["storage"]=storage_metrics(data)
            mpc.save_json(data/"export_progress.json",summary)
            print(mpc.json_text(summary),flush=True)

if __name__=="__main__":
    main()
