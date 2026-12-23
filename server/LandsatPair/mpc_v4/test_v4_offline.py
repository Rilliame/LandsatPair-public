"""Isolated regression: actual local catalog/cache, mocked queue split; no remote imagery."""
from pathlib import Path
import runpy,sqlite3,tempfile,copy
from contextlib import closing
from types import SimpleNamespace as NS
from collections import Counter,OrderedDict,defaultdict
from threading import Lock
from time import perf_counter
import pyarrow as pa,pyarrow.parquet as pq
from shapely import STRtree
folder=Path(__file__).resolve().parent;root=folder.parent
runpy.run_path(str(folder/'landsat_mpc_v4_complete.py'),run_name='v4_test')
import landsat_mpc_pipeline as mpc
import landsat_mpc_optimized as v2
import landsat_mpc_scene_reuse as reuse
from landsat_mpc_optimized_io import Catalog,BandCache
from graph_v4 import open_graph,commit_batch,set_meta
from extract_v4 import extract_all,open_shard,shard_path,FrozenBandCache
from compat_v4 import export_all
mpc.load_backend()
args=NS(size=3,search_days=10,missions=list(mpc.MISSIONS),include_tier2=True,bands='all',
        derive='inline',no_head=False,water_rule=None,min_mndwi=None,max_distance_m=None,
        workers=2,geometry_chunk=8,max_scene_pairs=10000,max_scene_cells=100000,stall_seconds=0,min_free_gib=0)
class OfflineCatalog(Catalog):
 def __init__(self,db):
  self.db=db;self.width=mpc.INDEX_TILE_DEGREES;self.max_pages=mpc.MAX_INDEX_PAGES;self.allow_fetch=False
  self.metrics=Counter();self.tree_type=STRtree;self.trees=OrderedDict();self.lazy=True
  self.identity=db.execute("SELECT value FROM index_info WHERE key='id'").fetchone()[0]
 def fetch(self,*a):raise AssertionError('Unexpected STAC fetch')
class ReadCache(BandCache):
 def __init__(self,db):self.db=db;self.lock=Lock()
 def store(self,key,reference,grids,delta,metrics):assert not delta,'Unexpected new raster values'
class NoRaster:
 def get_grid(self,*a):return None
 def band(self,*a):raise AssertionError('Unexpected raster read')
src=root/'hourly_tables_20261202/hourly_tables_20261202/requests/ph_alk/source-1.parquet'
v32=root/'mpc_v3/data_v32'
with closing(sqlite3.connect((v32/'catalog.sqlite').as_uri()+'?mode=ro',uri=True,timeout=2)) as cdb,closing(sqlite3.connect((v32/'pixels.sqlite').as_uri()+'?mode=ro',uri=True,timeout=2,check_same_thread=False)) as pdb:
 catalog=OfflineCatalog(cdb);cache=ReadCache(pdb)
 table=pq.read_table(src).slice(2048,128)
 locator={'file':src.name,'first_row':2049,'input_rows':table.num_rows}
 batch=v2.plan(table,args,catalog,set(),Path('candidate_fixture'),locator,'fixture',None)
 print('Actual local discovery',len(batch.records),len(batch.pairs),'pairs',flush=True)
 grouped=defaultdict(list)
 for p in batch.pairs:grouped[p['asset_id']].append(p)
 record_by_id={r['record_id']:r for r in batch.records}
 chosen=None
 for asset,ps in sorted(grouped.items(),key=lambda x:-len(x[1])):
  if len(ps)<2:continue
  bands=batch.assets[asset];key=reuse.scene_key(ps[0],bands)
  legacy,grids=cache.all_grids(key,Counter());anchor=next(b for b in mpc.SR if b in bands)
  ref=grids.get(anchor) or legacy.get(anchor)
  if not ref:continue
  ps=ps[:16]
  slots,_,cells=mpc.scene_slots(ref,ps,record_by_id,args.size)
  vals=cache.values(key,cells,ref,legacy,Counter())
  complete=[p for p in ps if all(set(bands)<=set(vals[c["row"],c["col"]]) for c in slots[p["pair_id"]])]
  if len(complete)<2:continue
  for p in complete:
   for q in complete:
    if p["pair_id"]==q["pair_id"]:continue
    a={(x['row'],x['col']) for x in slots[p['pair_id']]}
    b={(x['row'],x['col']) for x in slots[q['pair_id']]}
    if a&b:
     chosen=(asset,key,bands,[p,q],len(a|b));break
   if chosen:break
  if chosen:break
 assert chosen,'No fully cached shared-pixel fixture'
 asset,key,bands,pairs,unique=chosen
 print('Shared-scene fixture:',pairs[0]['product_id'],'two pair neighborhoods',18,'unique cells',unique,flush=True)
 baseline_pairs=copy.deepcopy(pairs)
 job=reuse.SceneJob(bands,pairs=baseline_pairs)
 pixels,issues,metrics=v2.scene(key,job,record_by_id,args,NoRaster(),cache)
 assert not issues
 with tempfile.TemporaryDirectory(prefix='v4_offline_',dir=folder) as tmp:
  t=Path(tmp);graph=t/'graph.sqlite';store=t/'sparse';export=t/'export'
  contract={"sources":{},"history":{},"science":{"size":3},"pilot_rows":1}
  with closing(open_graph(graph)) as db:
   table_ids=batch.table['record_id'].to_pylist()
   for i,pair in enumerate(pairs):
    obs=batch.table.slice(table_ids.index(pair['record_id']),1)
    rec=copy.deepcopy(record_by_id[pair['record_id']]);rec.update(candidate_count=1,discovery_status='candidates_found')
    queue=('ph_alk','other_only')[i]
    fixture=t/queue/src.name;fixture.parent.mkdir()
    pq.write_table(obs,fixture)
    detail={"file":fixture.name,"sha256":mpc.file_sha256(fixture),"rows":1}
    contract["sources"][queue]=[{"path":str(fixture),**detail}]
    contract["history"][queue]={"history":{}}
    loc={**detail,'first_row':1,'input_rows':1}
    b=reuse.Batch(t/('batch_'+str(i)),obs,[rec],[copy.deepcopy(pair)],{asset:bands},None,{'source':loc},perf_counter())
    commit_batch(db,queue,b.target.name,loc,b,None,[[1,1,pair["record_id"]]])
   with db:set_meta(db,'sealed',True)
   assert db.execute('SELECT count(*) FROM scenes').fetchone()[0]==1
   assert db.execute('SELECT count(*) FROM pairs').fetchone()[0]==2
  with FrozenBandCache(v32/'pixels.sqlite') as frozen:
   result=extract_all(graph,store,args,NoRaster(),frozen)
  assert result['complete'] and result['new_scenes']==1
  print('V4 sparse extraction:',result,flush=True)
  with closing(open_shard(shard_path(store,key),True)) as db:
   assert db.execute('SELECT count(*) FROM sparse_pixels').fetchone()[0]==unique
   assert db.execute('SELECT count(*) FROM pair_centers').fetchone()[0]==2
  resumed=extract_all(graph,store,args,NoRaster(),cache)
  assert resumed['complete'] and resumed['new_scenes']==0
  print('Scene resume skipped completed scene',flush=True)
  out=export_all(graph,store,export,args,'fixture',contract=contract)
  assert out['complete'] and out['new_batches']==2
  for i,p in enumerate(baseline_pairs):
   path=export/('ph_alk','other_only')[i]/'batches'/('batch_'+str(i))
   assert pq.read_table(path/'candidate_scenes.parquet').to_pylist()==pa.Table.from_pylist([p],schema=mpc.PAIR_SCHEMA).to_pylist()
   assert pq.read_table(path/'native_pixels.parquet').to_pylist()==pa.Table.from_pylist(pixels[p['pair_id']],schema=mpc.PIXEL_SCHEMA).to_pylist()
   v2.verify_optimized_batch(path,'fixture')
   provenance=pq.read_table(path.parent.parent/'provenance'/'source_mapping.parquet').to_pylist()
   assert len(provenance)==1 and provenance[0]['record_id']==p['record_id'] and provenance[0]['source_row']==1
   assert provenance[0]['source_sha256']==contract['sources'][('ph_alk','other_only')[i]][0]['sha256']
  assert export_all(graph,store,export,args,'fixture',contract=contract)['new_batches']==0
  print('Exact V3.2 pair / DN / QA / derived / nine-grid row equality; export hash verification and resume passed',flush=True)
  # Crash/exception injection between completed band checkpoints. Only synthetic
  # missing values here; no network or writes to the inherited cache.
  journal_store=t/'journal'
  legacy,grids=cache.all_grids(key,Counter())
  anchor=next(b for b in mpc.SR if b in bands)
  ref=grids.get(anchor) or legacy.get(anchor)
  class EmptyCache:
   def all_grids(self,*a):return {},{anchor:ref}
   def values(self,*a):return defaultdict(dict)
   def store(self,*a):raise AssertionError("Inherited cache must not be written")
  class FakeRaster:
   def __init__(self,fail=False):self.fail=fail;self.calls=[]
   def get_grid(self,*a):return None
   def band(self,href,band,grid,reference,remaining,delta,metrics):
    self.calls.append(band)
    if self.fail and len(self.calls)==2:raise RuntimeError("injected interruption")
    value=None if band==anchor else (0 if band in mpc.QA else 12345)
    for cell in remaining:delta[cell][band]=value
    return ref,None
  reader=FakeRaster(True)
  try:extract_all(graph,journal_store,args,reader,EmptyCache())
  except RuntimeError as e:assert str(e)=="injected interruption"
  else:raise AssertionError("Interrupted scene unexpectedly complete")
  jpath=shard_path(journal_store,key)
  with closing(open_shard(jpath,True)) as db:
   assert db.execute("SELECT count(*) FROM scene_results").fetchone()[0]==0
   assert db.execute("SELECT DISTINCT band FROM pending_blocks").fetchall()==[(anchor,)]
  retry=FakeRaster()
  result=extract_all(graph,journal_store,args,retry,EmptyCache())
  assert result['complete'] and anchor not in retry.calls and set(retry.calls)==set(bands)-{anchor}
  assert result['metrics_this_invocation']['journal_band_cells_reused']==unique
  with closing(open_shard(jpath,True)) as db:
   assert db.execute("SELECT count(*) FROM pending_blocks").fetchone()[0]==0
   assert db.execute("SELECT count(*) FROM pending_scenes").fetchone()[0]==0
   assert db.execute("SELECT count(*) FROM sparse_pixels").fetchone()[0]==unique
   from graph_v4 import decode
   for raw, in db.execute("SELECT raw FROM sparse_pixels"):
    values=decode(raw)
    assert values[anchor] is None and set(values)==set(bands)
  print('Band-journal recovery passed: first band reused, no duplicate persistent journal, masked null preserved',flush=True)
print('All operations read-only to production; no remote asset request.',flush=True)
