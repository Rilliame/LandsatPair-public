"""V4.2 additional storage and historical migration regressions, local only."""
from pathlib import Path
from contextlib import closing
from collections import defaultdict
from types import SimpleNamespace
import json,random,struct,sqlite3,tempfile,subprocess,sys,runpy
import pyarrow.parquet as pq
HERE=Path(__file__).resolve().parent;ROOT=HERE.parent
runpy.run_path(str(HERE/"landsat_mpc_v431_complete.py"),run_name="v42_storage_test")
import landsat_mpc_pipeline as mpc
import landsat_mpc_optimized as v2
from graph_v4 import open_graph,commit_batch,decode,unpack_table,recover_pair
from extract_v4 import open_shard
from storage_v42 import id_pack,id_text,pack_raw,pack_relation,pack_scene,codec_manifest,BANDS,TIME_FIELDS,require_space
mpc.load_backend()
rng=random.Random(2204)
for _ in range(2000):
    raw={b:rng.choice([None,0,65535,rng.randrange(65536)]) for b in BANDS if rng.random()<0.7}
    assert decode(pack_raw(raw))==raw
for raw in ({"SR_B1":-1},{"QA_PIXEL":65536},{"unrecognized_future_band":123},{"SR_B1":None},{}):
    assert decode(pack_raw(raw))==raw
for value in ("0000abcd","Aa","ABCD","request-1","","ab cd","非十六进制"):
    assert id_text(id_pack(value))==value
for basis in ("calendar_day_unknown_offset","explicit_utc_offset","another_basis"):
    rel={"product_pair_id":"a"*24,"time_basis":basis,"other_versions":["other_asset"],
         **dict(zip(TIME_FIELDS,[None,-0.0,-1.23456789012345,9.87654321098765]))}
    restored=decode(pack_relation(rel))
    assert restored==rel
    for field in TIME_FIELDS:
        if rel[field] is not None:assert struct.pack("<d",restored[field])==struct.pack("<d",rel[field])
assert decode(pack_scene({"unknown":"新属性", "values":[None,1,True,3.141592653589793]}))=={"unknown":"新属性","values":[None,1,True,3.141592653589793]}
print("Lossless codec tests: masks, uint16 boundaries, explicit known null, absence, fallback, exact float bits, external IDs",flush=True)

with tempfile.TemporaryDirectory(prefix="v42_storage_test_",dir=HERE) as tmp:
    t=Path(tmp)
    source=ROOT/"mpc_v411/capacity_cached_myygnmht/graph.sqlite"
    with closing(sqlite3.connect(source.as_uri()+"?mode=ro",uri=True)) as db:
        descriptors={k:decode(b) for k,b in db.execute("SELECT scene_key,descriptor FROM scenes")}
        observations=unpack_table(db.execute("SELECT observations FROM batches").fetchone()[0])
        pairs=[];assets={};pair_keys={}
        for pid,rid,key,relation in db.execute("SELECT pair_id,record_id,scene_key,relation FROM pairs"):
            desc=descriptors[key]
            p=recover_pair(desc,{**decode(relation),"pair_id":pid,"record_id":rid})
            pairs.append(p);assets[p["asset_id"]]=desc["assets"];pair_keys[pid]=key
    old=ROOT/"mpc_hourly_ph_alk_v2/batches/batch_000001_000001"
    manifest=json.loads((old/"run_manifest.json").read_text(encoding="utf-8"))
    loc=manifest["source"];history={"path":str(old),"manifest_sha256":mpc.file_sha256(old/"run_manifest.json"),
                                   "run_id":manifest["run_id"]}
    records=observations.to_pylist()
    table=observations.drop([name for name,_ in mpc.OBS_EXTRA])
    batch=SimpleNamespace(table=table,records=records,pairs=pairs,assets=assets,manifest={"source":loc},anomalies=None)
    refs=[[1,i+1,r["record_id"]] for i,r in enumerate(records)]
    graph=t/"graph.sqlite"
    with closing(open_graph(graph)) as db:
        commit_batch(db,"ph_alk",old.name,loc,batch,history,refs)
        assert db.execute("SELECT count(*) FROM pair_data").fetchone()[0]==5885
        expected={}
        cols=["pair_id","row","col",*v2.RAW_COLUMNS.values()]
        with closing(pq.ParquetFile(old/"native_pixels.parquet")) as pf:
            for arrow in pf.iter_batches(batch_size=8192,columns=cols):
                for p in arrow.to_pylist():
                    if p["row"] is None or p["col"] is None:continue
                    raw={b:p[c] for b,c in v2.RAW_COLUMNS.items() if p[c] is not None}
                    if not raw:continue
                    k=(pair_keys[p["pair_id"]],p["row"],p["col"])
                    target=expected.setdefault(k,{})
                    for b,val in raw.items():assert target.setdefault(b,val)==val
        actual={(k,r,c):decode(raw) for k,r,c,raw in db.execute("SELECT scene_key,row,col,raw FROM prior_values")}
        assert actual==expected
        assert db.execute("PRAGMA integrity_check").fetchall()==[("ok",)] and not db.execute("PRAGMA foreign_key_check").fetchone()
        assert json.loads(db.execute("SELECT value FROM meta WHERE key='storage_codec'").fetchone()[0])==codec_manifest()
        print("Actual historical migration: 5885 candidate pairs, inherited",len(actual),"unique cells,",sum(map(len,actual.values())),"non-null band values, no loss",flush=True)
    from sqlite_pages import btree_pages
    with closing(open_graph(graph)) as db:db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    pages=btree_pages(graph)["objects"]
    print("Historical allocated bytes",{k:pages[k]["bytes"] for k in ("prior_pixel_data","prior_grids","sqlite_autoindex_prior_grids_1")},flush=True)
    child="import runpy,sys,os;from pathlib import Path;runpy.run_path(sys.argv[1],run_name='v42_crash');from graph_v4 import open_graph;db=open_graph(Path(sys.argv[2]));db.execute('BEGIN IMMEDIATE');db.execute('INSERT INTO meta VALUES (?,?)',('crash_probe',sys.argv[3]));db.commit() if sys.argv[3]=='committed' else None;os._exit(77)"
    for mode in ("uncommitted","committed"):
        proc=subprocess.run([sys.executable,"-B","-X","utf8","-c",child,str(HERE/"landsat_mpc_v431_complete.py"),str(graph),mode],capture_output=True,text=True,timeout=20)
        assert proc.returncode==77,proc.stderr
        with closing(open_graph(graph,True)) as db:
            row=db.execute("SELECT value FROM meta WHERE key='crash_probe'").fetchone()
            assert row==(mode,) if mode=="committed" else row is None
            assert db.execute("PRAGMA quick_check").fetchall()==[("ok",)]
    schema=t/"interrupted-schema.sqlite"
    code="import sqlite3,sys,os;db=sqlite3.connect(sys.argv[1]);db.execute('PRAGMA journal_mode=WAL');db.execute('BEGIN IMMEDIATE');db.execute('CREATE TABLE interrupted(x)');os._exit(77)"
    proc=subprocess.run([sys.executable,"-B","-c",code,str(schema)],timeout=15)
    assert proc.returncode==77
    with closing(open_graph(schema)) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0]==42
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='interrupted'").fetchone()
    try:require_space(t,10**9)
    except OSError:pass
    else:raise AssertionError("Reserve guard accepted impossible disk demand")
    print("Isolated crash before/after commit, atomic schema recovery and disk reserve rejection passed",flush=True)
    with closing(open_graph(graph)) as db,db:
        db.execute("UPDATE meta SET value='{}' WHERE key='storage_codec'")
    try:
        with closing(open_graph(graph,True)):pass
    except ValueError as e:assert "codec identity" in str(e)
    else:raise AssertionError("Tampered dictionary manifest accepted")
    print("Codec manifest tampering rejected",flush=True)
print("V4.2 storage regressions passed; no production writes or network access.",flush=True)
