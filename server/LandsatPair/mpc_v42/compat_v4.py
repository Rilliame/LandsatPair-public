"""Offline V2/V3 compatible export of V4 sparse storage."""
from collections import defaultdict
from contextlib import closing
from hashlib import sha256
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import pyarrow as pa
import pyarrow.parquet as pq
import json
from v32_support import PROVENANCE_SCHEMA
import landsat_mpc_pipeline as mpc
import landsat_mpc_optimized as v2
from landsat_mpc_scene_reuse import unpack_grid
from graph_v4 import decode, unpack_table, recover_pair, get_meta, open_graph
from storage_v42 import id_pack
from extract_v4 import open_shard, shard_path, native_id, existing_scene_keys

def batch_tables(db, store, batch_id, observations, anomalies, args):
    """No raster or STAC access. Recreate the exact legacy row layout on demand."""
    records = {r["record_id"]: r for r in observations.to_pylist()}
    grouped = defaultdict(list)
    with closing(db.execute("SELECT s.scene_key,id_text(p.pair_key),id_text(r.record_key),p.relation,s.descriptor "
                             "FROM pair_data p JOIN scenes s USING(scene_id) JOIN requests r USING(request_id) "
                             "WHERE p.batch_id=? ORDER BY r.record_key,p.pair_key", (batch_id,))) as cursor:
        for key, pid, rid, relation, descriptor in cursor:
            pair = recover_pair(decode(descriptor), {**decode(relation),"pair_id":pid,"record_id":rid})
            if pid != pair["pair_id"] or pair["record_id"] not in records:
                raise ValueError("Graph relation identity mismatch")
            grouped[key].append(pair)
    all_pairs, pixels, selection, issues = [], [], [], []
    for key, pairs in grouped.items():
        path = shard_path(store,key)
        with closing(open_shard(path,True)) as shard:
            result = shard.execute("SELECT descriptor FROM scene_results WHERE scene_key=?",(key,)).fetchone()
            if result is None:
                raise RuntimeError(f"Scene is not extracted: {key}")
            result=decode(result[0])
            if result["neighborhood_size"]!=args.size:
                raise ValueError("Scene neighborhood size mismatch")
            grid=unpack_grid(result["grid"]) if result["grid"] else None
            slots = {}
            values = {}
            if grid is not None:
                slots,_,cells=mpc.scene_slots(grid,pairs,records,args.size)
                # Only requested cells are looked up. No scan of a complete scene.
                for row,col in cells:
                    entry=shard.execute("SELECT native_pixel_id,raw FROM sparse_pixels "
                                        "WHERE scene_key=? AND row=? AND col=?",(key,row,col)).fetchone()
                    if entry is None or entry[0]!=native_id(key,row,col):
                        raise ValueError(f"Missing/mismatched native cell: {key}/{row}/{col}")
                    values[row,col]=decode(entry[1])
            by_pair={}
            for pair in pairs:
                pid=pair["pair_id"]
                center=shard.execute("SELECT s.scene_key,p.row,p.col,native_id(s.scene_key,p.row,p.col) FROM center_data p JOIN scene_results s USING(scene_id) WHERE p.pair_key=?",(id_pack(pid),)).fetchone()
                if center is None or center[0]!=key:
                    raise ValueError(f"Missing pair center: {pid}")
                if grid is None:
                    if center[1:]!=(None,None,None):
                        raise ValueError("Unresolved scene has a resolved center")
                    pair.update(grid_crs=None,grid_transform=None,bands=[],unaligned_bands=[])
                    rows=[v2.raw_pixel(slot,pair,{},False) for slot in v2.unresolved_slots(pair,args.size)]
                else:
                    middle=slots[pid][args.size**2//2]
                    r,c=middle["row"],middle["col"]
                    if center[1:]!=(r,c,native_id(key,r,c)):
                        raise ValueError(f"Pair center changed: {pid}")
                    pair.update(grid_crs=grid.crs.to_string(),grid_transform=list(grid.transform)[:6],
                                bands=result["bands"],unaligned_bands=result["unaligned_bands"])
                    rows=[v2.raw_pixel(slot,pair,values[slot["row"],slot["col"]],True) for slot in slots[pid]]
                if [r["pixel_number"] for r in rows]!=list(range(1,args.size**2+1)):
                    raise ValueError(f"Neighborhood incomplete: {pid}")
                by_pair[pid]=rows
                if args.water_rule and grid is not None:
                    selection.extend(mpc.screen(pair,rows,args.min_mndwi,args.water_rule,args.size,args.max_distance_m))
            for band,error in result["issues"].items():
                affected=[]
                for pair in pairs:
                    pid=pair["pair_id"]
                    missing=[p["pixel_id"] for p in by_pair[pid] if grid is None or band not in values[p["row"],p["col"]]]
                    if missing:
                        affected.append({"record_id":pair["record_id"],"pair_id":pid,"pixel_ids":missing})
                if affected:
                    issues.append({"scene_key":key,"product_id":pairs[0]["product_id"],
                                   "asset_id":pairs[0]["asset_id"],"error":error,"pairs":affected})
            all_pairs.extend(pairs)
            pixels.extend(p for pair in pairs for p in by_pair[pair["pair_id"]])
    # Match the original ordering within each request rather than the scene task order.
    order={r:i for i,r in enumerate(observations["record_id"].to_pylist())}
    all_pairs.sort(key=lambda p:(order[p["record_id"]],p["scene_id"],p["asset_id"]))
    rank={p["pair_id"]:i for i,p in enumerate(all_pairs)}
    pixels.sort(key=lambda p:(rank[p["pair_id"]],p["pixel_number"]))
    selection.sort(key=lambda p:rank[p["pair_id"]])
    if len(rank)!=len(all_pairs) or len({p["pixel_id"] for p in pixels})!=len(pixels):
        raise ValueError("Duplicate pair or compatibility pixel identity")
    tables={"observations":observations,
            "candidate_scenes":pa.Table.from_pylist(all_pairs,schema=mpc.PAIR_SCHEMA),
            "native_pixels":pa.Table.from_pylist(pixels,schema=mpc.PIXEL_SCHEMA),
            "selection":pa.Table.from_pylist(selection,schema=mpc.RULE_SCHEMA)}
    if anomalies is not None:
        tables["input_anomalies"]=anomalies
    return tables,issues

def publish_provenance(db,output,queue,contract,run_id):
    """Self-contained original row map; bitmap proves exact coverage without a giant join."""
    specs=contract["sources"][queue]
    pilot=contract.get("pilot_rows")
    expected=sum(s["rows"] for s in specs) if pilot is None else pilot
    target=output/queue/"provenance"
    if target.exists():
        manifest=json.loads((target/"source_mapping_manifest.json").read_text(encoding="utf-8"))
        if (manifest["run_id"]!=run_id or manifest["rows"]!=expected
                or manifest["sha256"]!=mpc.file_sha256(target/"source_mapping.parquet")):
            raise ValueError("Existing provenance manifest changed")
        return manifest
    limits=[s["rows"] for s in specs]
    if pilot is not None:
        limits=[pilot]
    used=[bytearray((n+7)//8) for n in limits]
    total=0
    with TemporaryDirectory(prefix="v4-provenance-",dir=output/queue) as tmp:
        ready=Path(tmp)/"ready";ready.mkdir()
        path=ready/"source_mapping.parquet"
        with pq.ParquetWriter(path,PROVENANCE_SCHEMA,compression="zstd") as writer,closing(db.execute(
                "SELECT name,locator,source_refs,input_rows FROM batches WHERE queue=? ORDER BY batch_id",(queue,))) as cursor:
            for name,locator_blob,source_blob,count in cursor:
                loc=decode(locator_blob)
                refs=decode(source_blob) if source_blob is not None else loc.get("original_refs")
                if refs is None or len(refs)!=count:
                    raise ValueError("Original source mapping missing")
                rows=[]
                origin="inherited" if name in contract["history"][queue]["history"] else "virtual" if source_blob is None else "contiguous"
                for i,(f,row,record) in enumerate(refs):
                    if not 1<=f<=len(specs) or not 1<=row<=limits[f-1]:
                        raise ValueError("Source row outside run scope")
                    spec=specs[f-1]
                    if source_blob is not None and (spec["file"]!=loc["file"] or row!=loc["first_row"]+i):
                        raise ValueError("Contiguous source locator differs")
                    bit=row-1
                    if used[f-1][bit//8] & (1<<(bit%8)):
                        raise ValueError("Duplicate original source row")
                    used[f-1][bit//8] |= 1<<(bit%8)
                    rows.append({"source_file_no":f,"source_file":spec["path"],"source_sha256":spec["sha256"],
                                 "source_row":row,"record_id":record,"batch":name,"run_id":run_id,"origin":origin})
                writer.write_table(pa.Table.from_pylist(rows,schema=PROVENANCE_SCHEMA))
                total+=len(rows)
        if total!=expected:
            raise ValueError("Source mapping coverage mismatch")
        with closing(pq.ParquetFile(path)) as check:
            if check.metadata.num_rows!=total or not check.schema_arrow.equals(PROVENANCE_SCHEMA):
                raise ValueError("Provenance Parquet verification failed")
        manifest={"run_id":run_id,"queue":queue,"scope":"pilot" if pilot is not None else "full",
                  "rows":total,"sha256":mpc.file_sha256(path)}
        mpc.save_json(ready/"source_mapping_manifest.json",manifest)
        ready.rename(target)
    return manifest


def export_all(graph,store,output,args,run_id,max_batches=None,contract=None):
    output.mkdir(parents=True,exist_ok=True)
    fresh=0
    with closing(open_graph(graph,True)) as db:
        if not get_meta(db,"sealed"):
            raise RuntimeError("Candidate graph is not sealed")
        total=db.execute("SELECT count(*) FROM scenes").fetchone()[0]
        finished=set(existing_scene_keys(store))
        if len(finished)!=total or any(not db.execute("SELECT 1 FROM scenes WHERE scene_key=?",(k,)).fetchone() for k in finished):
            raise RuntimeError("Complete extraction is required before compatible export")
        with closing(db.execute("SELECT batch_id,queue,name,locator,observations,anomalies,input_rows,pair_count "
                                 "FROM batches ORDER BY batch_id")) as cursor:
            for batch_id,queue,name,locator,obs,anomalies,count,pair_count in cursor:
                parent=output/queue/"batches"
                parent.mkdir(parents=True,exist_ok=True)
                target=parent/name
                source=decode(locator)
                if target.exists():
                    manifest=v2.verify_optimized_batch(target,run_id)
                    if manifest["source"]!=source or manifest["rows"]["candidate_scenes"]!=pair_count:
                        raise ValueError(f"Export identity changed: {target}")
                    continue
                if max_batches is not None and fresh>=max_batches:
                    return {"complete":False,"new_batches":fresh}
                if shutil.disk_usage(output).free < getattr(args,"min_free_gib",0)*1024**3:
                    raise OSError("Free disk below V4 export reserve.")
                tables,issues=batch_tables(db,store,batch_id,unpack_table(obs),unpack_table(anomalies),args)
                if tables["candidate_scenes"].num_rows!=pair_count or tables["native_pixels"].num_rows!=pair_count*args.size**2:
                    raise ValueError("Export pair or neighborhood count mismatch")
                payload="".join(mpc.json_text(i)+"\n" for i in sorted(issues,key=lambda x:(x["product_id"],x["error"]["band"] or ""))).encode("utf-8")
                manifest={"batch":name,"run_id":run_id,"source":source,"backend":"Microsoft Planetary Computer",
                          "extractor":"mpc_v4_sparse","neighborhood_size":args.size,
                          "scope":"pilot" if contract and contract.get("pilot_rows") is not None else "full",
                          "raster_metrics":{},"band_issue_rows":len(issues),
                          "band_issues_sha256":sha256(payload).hexdigest(),"graph_batch_id":batch_id}
                with TemporaryDirectory(prefix="v4-export-",dir=parent) as tmp:
                    ready=Path(tmp)/name
                    mpc.publish_batch(ready,tables,manifest)
                    (ready/v2.ISSUES).write_bytes(payload)
                    ready.rename(target)
                fresh+=1
        if contract is not None:
            for queue in contract["sources"]:
                parent=output/queue
                parent.mkdir(parents=True,exist_ok=True)
                mapping=publish_provenance(db,output,queue,contract,run_id)
                settings={**contract["science"],"source_files":contract["sources"][queue],
                          "index":str(graph.parent/"catalog.sqlite")}
                marker={"run_id":run_id,"settings":settings,"v4_contract":contract}
                mpc.save_json(parent/"run.json",marker)
                n,rows,pairs=db.execute("SELECT count(*),coalesce(sum(input_rows),0),coalesce(sum(pair_count),0) "
                                        "FROM batches WHERE queue=?",(queue,)).fetchone()
                mpc.save_json(parent/"run_summary.json",{"run_id":run_id,"complete":True,
                    "scope":mapping["scope"],"input_rows":rows,"batches":n,"candidate_pairs":pairs,
                    "source_mapping":mapping})
    return {"complete":True,"new_batches":fresh}
