"""Conditional full-run estimate using the V4.2 measured storage model.
Pilot rates do not establish the eventual number of unique scenes or tile queries."""
from pathlib import Path
import json,shutil,runpy,statistics
HERE=Path(__file__).resolve().parent
N=60_043_442
pilot=json.loads((HERE/"pilot_8x2/pilot_summary.json").read_text())
measured=pilot["total"]
base=runpy.run_path(str(HERE.parent/"mpc_v42/capacity_model.py"),run_name="capacity_base")
free=shutil.disk_usage(HERE).free/1024**3
usable=free-32
old=base["scenarios"](free)
params={
 "low":(.02,100_000,statistics.mean(pilot["plan"]["observed_tile_seconds"]),measured["scenes_per_hour"],1.0,300,10),
 "middle":(.05,500_000,3.0,1000,1.1,400,30),
 "high":(.1,1_000_000,10.0,measured["cold_scenes_per_hour_over_mixed_wall"],1.5,500,70),
 "stress":(.1,1_000_000,10.0,measured["cold_scenes_per_hour_over_mixed_wall"],2.0,500,100)
}
out={"requests":N,"free_gib_at_estimate":free,"reserved_gib":32,"usable_gib":usable,"assumptions":"Four-worker pilot; no validated worker scaling. Scene counts, tile counts, per-request local costs, dispatch overhead and ancillary capacity are scenarios, not measured global values. No optional full compatibility export or GEE source attribution growth included.","scenarios":{}}
for key,(local,Q,query,rate,tries,b,ancillary) in params.items():
 basecase=old[key]["result"];S=old[key]["assumptions"]["scenes"]
 plan=(N*local+Q*query)/86400
 extraction=S/rate/24
 dispatch=S*tries*b/1024**3
 source_schema=256*3*4096/1024**3
 core=basecase["core_gib"]+dispatch+source_schema
 peak=core+ancillary
 out["scenarios"][key]={"scenes":S,"local_seconds_per_request":local,"uncached_tile_queries":Q,
 "seconds_per_uncached_tile":query,"scene_rate_per_hour":rate,"plan_days":plan,"extract_days":extraction,
 "sequential_days":plan+extraction,"v42_graph_sparse_core_gib":basecase["core_gib"],
 "attempts_per_scene":tries,"assumed_dispatch_bytes_per_attempt":b,"dispatch_gib":dispatch,"new_schema_fixed_gib":source_schema,
 "v431_core_gib":core,"assumed_ancillary_gib":ancillary,"conditional_peak_gib":peak,"margin_gib":usable-peak}
if __name__=="__main__":
 target=HERE/"full_run_scenarios.json"
 with target.open("x",encoding="utf-8") as f:json.dump(out,f,indent=2,ensure_ascii=False)
 print(json.dumps(out,indent=2,ensure_ascii=False))
