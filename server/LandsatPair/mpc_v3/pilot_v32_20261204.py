"""Isolated V3.2 live pilot. Does not call the production launcher."""
from argparse import Namespace
from collections import defaultdict, Counter
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
import json
import sqlite3
import sys
import time

import pyarrow as pa
import pyarrow.parquet as pq
import landsat_mpc_v32_complete as v32
import landsat_mpc_pipeline as mpc
from landsat_mpc_optimized_io import BandCache

ROOT = Path(__file__).resolve().parent.parent
BASE = ROOT / "mpc_hourly_ph_alk_v2"
BASE_BATCH = BASE / "batches" / "batch_000001_000002"
RUN = json.loads((BASE / "run.json").read_text(encoding="utf-8"))
PILOT = Path(__file__).resolve().parent / "pilot_v32_20261204_0134"
PILOT.mkdir(exist_ok=False)
DATA = PILOT / "data"
DATA.mkdir()
SOURCE = PILOT / "requests" / "ph_alk"
SOURCE.mkdir(parents=True)

def save(name, content):
    mpc.save_json(PILOT / name, content)

# Select five requests sharing one scene with minimal union cost, plus a
# no-candidate request. The V2 input rows, not output-enriched rows, are used.
mpc.verify_batch(BASE_BATCH, RUN["run_id"])
pairs = pq.read_table(BASE_BATCH / "candidate_scenes.parquet").to_pylist()
by_id, by_asset = defaultdict(set), defaultdict(set)
for p in pairs:
    by_id[p["record_id"]].add(p["asset_id"])
    by_asset[p["asset_id"]].add(p["record_id"])
base_input = Path(RUN["settings"]["source_files"][0]["path"])
source = pq.read_table(base_input).slice(2048, 2048)
ids = source["record_id"].to_pylist()
allowed = set(ids)
groups = [sorted(v & allowed, key=lambda i:(len(by_id[i]),i))[:5]
          for v in by_asset.values() if len(v & allowed)>=5]
chosen = min(groups, key=lambda x:(len(set().union(*(by_id[i] for i in x))),sum(len(by_id[i]) for i in x),x))
chosen.append(next(i for i in ids if i not in by_id))
chosen = set(chosen)
selection = [i for i, rid in enumerate(ids) if rid in chosen]
sample = source.take(pa.array(selection, type=pa.int64()))
pq.write_table(sample, SOURCE / "source-1.parquet")
expected_pairs = {p["pair_id"]:p for p in pairs if p["record_id"] in chosen}
expected_pixels = {p["pixel_id"]:p for p in pq.read_table(BASE_BATCH / "native_pixels.parquet").to_pylist() if p["pair_id"] in expected_pairs}
save("pilot_plan.json", {"source":str(base_input),"source_sha256":RUN["settings"]["source_files"][0]["sha256"],
    "source_rows":[2049+i for i in selection],"reference_batch":str(BASE_BATCH),
    "reference_run_id":RUN["run_id"],"records":len(chosen),
    "expected_pairs":len(expected_pairs),"expected_unique_scenes":len(set(p["asset_id"] for p in expected_pairs.values())),
    "expected_pixels":len(expected_pixels),"pilot_batch_size":3,"workers":4,"cache":"cold pixel cache; copied read-only V2 catalog",
    "start_utc":datetime.now(timezone.utc).isoformat()})
print("PILOT PLAN", json.dumps(json.loads((PILOT/"pilot_plan.json").read_text(encoding="utf-8")),ensure_ascii=False),flush=True)
v32.snapshot(ROOT / "mpc_landsat_catalog_v2.sqlite", DATA / "catalog.sqlite")
with closing(sqlite3.connect(DATA / "pixels.sqlite")) as db:
    BandCache(db)
mpc.load_backend()

# Invoke the unchanged V3.2 queue runner with explicitly isolated fixture
# paths. Production launcher/guard and production files are untouched.
science = dict(RUN["settings"], batch_size=3)
def fixture_args(cli, queue, data):
    args = Namespace(**vars(cli))
    for key in ("batch_size","search_days","size","missions","include_tier2","water_rule","min_mndwi","max_distance_m"):
        setattr(args,key,science[key])
    args.input=SOURCE
    args.output=DATA / queue
    args.index=DATA / "catalog.sqlite"
    args.pixel_cache=DATA / "pixels.sqlite"
    args.mode,args.bands,args.derive="all","all","inline"
    args.no_head,args.lazy_catalog,args.attempts=False,True,2
    return args,science
v32.ROOT=PILOT
v32.args_for_queue=fixture_args
cli=Namespace(group_batches=2,workers=4,transaction_scenes=16,flush_ms=50,
              cache_mb=256,handles=8,input_cache_mb=64,tile_degrees=1.0,time_days=16,
              max_batches=1,stall_seconds=120)
started=time.perf_counter()
v32.run_queue(cli,"ph_alk",DATA)
queue=DATA/"ph_alk"
progress=json.loads((queue/"progress_summary.json").read_text(encoding="utf-8"))
assert progress["new_batches_this_invocation"]==1 and not progress["complete"]
assert not (queue/"run_summary.json").exists()
print("FIRST BATCH PASS",json.dumps(progress,ensure_ascii=False),flush=True)
cli.max_batches=None
v32.run_queue(cli,"ph_alk",DATA)
summary=json.loads((queue/"run_summary.json").read_text(encoding="utf-8"))
assert summary["complete"] and summary["v3_input_rows"]==len(chosen)
actual_pairs={}
actual_pixels={}
for path in sorted((queue/"batches").glob("batch_*")):
    for p in pq.read_table(path/"candidate_scenes.parquet").to_pylist():
        if p["pair_id"] in actual_pairs:raise RuntimeError("Duplicate pair")
        actual_pairs[p["pair_id"]]=p
    for p in pq.read_table(path/"native_pixels.parquet").to_pylist():
        if p["pixel_id"] in actual_pixels:raise RuntimeError("Duplicate pixel")
        actual_pixels[p["pixel_id"]]=p
fields=[name for name in mpc.PIXEL_SCHEMA.names if name.startswith("dn_") or name.startswith("qa_") or name in ("mndwi","mndwi_status","row","col","pixel_status")]
diff=Counter()
for k in actual_pixels.keys() & expected_pixels.keys():
    for f in fields:
        if actual_pixels[k].get(f)!=expected_pixels[k].get(f):
            diff[f]+=1
result={"status":"complete","input_records":len(chosen),"expected_pairs":len(expected_pairs),
        "actual_pairs":len(actual_pairs),"missing_pairs":len(expected_pairs.keys()-actual_pairs.keys()),
        "extra_pairs":len(actual_pairs.keys()-expected_pairs.keys()),
        "expected_pixels":len(expected_pixels),"actual_pixels":len(actual_pixels),
        "missing_pixels":len(expected_pixels.keys()-actual_pixels.keys()),
        "extra_pixels":len(actual_pixels.keys()-expected_pixels.keys()),
        "field_difference_counts":dict(diff),"compared_fields":fields,
        "resume_verified":True,"elapsed_seconds":round(time.perf_counter()-started,2)}
save("pilot_result.json",result)
print("PILOT RESULT",json.dumps(result,ensure_ascii=False),flush=True)
