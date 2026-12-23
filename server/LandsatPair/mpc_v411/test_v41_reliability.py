from pathlib import Path
import runpy, tempfile, sqlite3, subprocess, sys, json
from contextlib import closing, contextmanager
from collections import Counter, defaultdict
from types import SimpleNamespace as NS
import pyarrow as pa,pyarrow.parquet as pq
folder=Path(__file__).resolve().parent
ns=runpy.run_path(str(folder/'landsat_mpc_v411_complete.py'),run_name='v41_extra_test')
import landsat_mpc_pipeline as mpc
from reliability_v41 import cross_queue_scan,source_stamp,CheckpointRaster,scene_state,should_attempt,memory_estimate
from schedule_v3 import digest
mpc.load_backend()
with tempfile.TemporaryDirectory(prefix='v41_extra_',dir=folder) as tmp:
 t=Path(tmp)
 # Real source files, tiny explicitly bounded scope, no imagery.
 planned,specs=ns['preflight'](6)
 result=cross_queue_scan(t,planned,specs,6,0)
 assert result['rows']=={'ph_alk':6,'other_only':6}
 assert cross_queue_scan(t,planned,specs,6,0)==result
 from graph_v4 import open_graph,plan_queue,get_meta
 class EmptyCatalog:
  def __init__(self):self.metrics=Counter()
  def candidates(self,rows,args):return {r['record_id']:[] for r in rows},{},0
 data=t/'plan_fixture';data.mkdir()
 saved=ns['contract_for'](data,specs,6)
 args=NS(output=data,input_cache_mb=32,min_free_gib=0,progress_batches=1,plan_total_rows=12)
 ns['apply_science'](args,saved['contract']['science']);args.batch_size=2
 with closing(open_graph(data/'graph.sqlite')) as graph:
  for q in ('ph_alk','other_only'):
   inv=saved['contract']['history'][q]
   assert plan_queue(graph,q,planned[q],set(),args,EmptyCatalog(),inv,saved['run_id'],1)==(False,1)
   assert plan_queue(graph,q,planned[q],set(),args,EmptyCatalog(),inv,saved['run_id'],None)==(True,2)
   assert get_meta(graph,'complete:'+q)
  assert graph.execute('SELECT count(*),sum(input_rows) FROM batches').fetchone()==(6,12)
 live=json.loads((data/'plan_live.json').read_text(encoding='utf-8'))
 assert live['global_rows']==12 and live['global_total']==12
 print('Bounded both-queue planning/resume and progress metrics passed with mock no-candidate catalog',flush=True)
 for q,ids in [('ph_alk',['a','b']),('other_only',['b','c'])]:
  f=t/(q+'.parquet');pq.write_table(pa.table({'record_id':ids}),f)
  planned[q]=[(f,{'file':f.name,'rows':2,'sha256':mpc.file_sha256(f)})]
 specs={q:[{'path':str(p),**s} for p,s in files] for q,files in planned.items()}
 conflict=t/'conflict';conflict.mkdir()
 try:cross_queue_scan(conflict,planned,specs,None,0)
 except ValueError as e:assert 'collision' in str(e)
 else:raise AssertionError('Cross-queue conflict accepted')
 assert not (conflict/'cross_queue_ids.json').exists()
 print('Cross-queue ID preflight and exact collision rejection passed',flush=True)
 # Test the actual V4.1 native block loop against a local tiled GeoTIFF.
 import numpy as np
 from rasterio.io import MemoryFile
 from rasterio.transform import from_origin
 from threading import local
 class LocalRaster(CheckpointRaster):
  def __init__(self,source):
   self.source=source;self.checkpoint_local=local();self.cached={}
  @contextmanager
  def reader(self,*args):yield self.source
  def put_grid(self,*args):pass
  def get(self,key):return self.cached.get(key)
  def put(self,key,data):self.cached[key]=data
 with MemoryFile() as mem:
  with mem.open(driver='GTiff',width=32,height=32,count=1,dtype='uint16',crs='EPSG:32650',
    transform=from_origin(0,960,30,30),tiled=True,blockxsize=16,blockysize=16,nodata=0) as ds:
   data=np.arange(1024,dtype=np.uint16).reshape(32,32);ds.write(data,1)
   reader=LocalRaster(ds);calls=[];delta=defaultdict(dict);metrics=Counter()
   cells=[(0,0),(1,1),(1,17),(17,1),(17,17)]
   with reader.checkpoint(lambda grid,band,raw:calls.append((band,dict(raw)))):
    grid=reader.band_attempt('local-fixture','QA_PIXEL',None,None,cells,delta,metrics)
   assert len(calls)==4 and metrics['cog_blocks_read']==4
   assert delta[(0,0)]['QA_PIXEL']==0 and delta[(17,17)]['QA_PIXEL']==561
   assert sum(len(raw) for _,raw in calls)==len(cells)
   print('Actual native tiled-raster block loop: four blocks, five cells, QA zero preserved',flush=True)
 # Test handoff with independent miniature databases, never production files.
 sources=t/'sources';sources.mkdir()
 catalog=sources/'catalog.sqlite';pixels=sources/'pixels.sqlite'
 with closing(sqlite3.connect(catalog)) as db:
  db.executescript("CREATE TABLE tiles(key TEXT); CREATE TABLE index_info(key TEXT);")
 with closing(sqlite3.connect(pixels)) as db:
  db.executescript("CREATE TABLE scene_grids(key TEXT);CREATE TABLE scene_cells(key TEXT);CREATE TABLE band_cache_grids(key TEXT);CREATE TABLE band_cache_cells(key TEXT);")
 hist={'ph_alk':{},'other_only':{}}
 c={'catalog_source':str(catalog),'pixels_source':str(pixels),'pilot_rows':None,'handoff_policy':'manual_quiescent_sources',
    'history':hist,'sources':{'ph_alk':[],'other_only':[]},'science':{},
    'handoff_source_stamps':{'catalog':source_stamp(catalog),'pixels':source_stamp(pixels)}}
 saved={'run_id':digest(c)[:24],'contract':c}
 g=ns['freeze_handoff'].__globals__;g['history_inventory']=lambda root,q,specs,science:hist[q]
 target=t/'handoff';target.mkdir()
 first=ns['freeze_handoff'](target,saved)
 assert ns['verify_handoff'](target,saved)==first
 # Mutating the original AFTER successful freeze does not change the frozen copy.
 with closing(sqlite3.connect(pixels)) as db,db:db.execute("INSERT INTO scene_cells VALUES ('new')")
 assert ns['verify_handoff'](target,saved)==first
 stale=t/'stale';stale.mkdir()
 try:ns['freeze_handoff'](stale,saved)
 except RuntimeError as e:assert 'source changed' in str(e)
 else:raise AssertionError('Changed handoff source accepted')
 assert not (stale/'handoff.json').exists()
 with closing(sqlite3.connect(target/'pixels.sqlite')) as db,db:db.execute("INSERT INTO scene_cells VALUES ('tamper')")
 try:ns['verify_handoff'](target,saved)
 except ValueError as e:assert 'snapshot changed' in str(e)
 else:raise AssertionError('Changed snapshot accepted')
 print('Unified handoff: snapshot reuse, source mutation refusal, frozen cache tamper detection passed',flush=True)
 # Permanent failure classification and memory estimate increase.
 status,missing=scene_state(object(),{(0,0):{}},['B'],{'B':{'retryable':False}})
 assert status=='permanent_failed' and missing=={'B':1}
 assert not should_attempt({'status':status,'attempts':1,'issues':{'B':{'retryable':False}}},3)
 assert should_attempt({'status':status,'attempts':1,'issues':{'B':{'retryable':False}}},3,True)
 assert memory_estimate(1000,12,3)>memory_estimate(1,12,3)
 # Watchdog exits only an isolated child process, not the server process.
 child="import runpy,sys,time;runpy.run_path(sys.argv[1],run_name='watchdog_test');from reliability_v41 import StallWatchdog;w=StallWatchdog(1);w.__enter__();time.sleep(5)"
 p=subprocess.run([sys.executable,'-B','-X','utf8','-c',child,str(folder/'landsat_mpc_v411_complete.py')],capture_output=True,text=True,timeout=15)
 assert p.returncode==75,(p.returncode,p.stdout,p.stderr)
 print('Permanent failure policy and isolated watchdog exit 75 passed',flush=True)
 # Other active scenes advance continuously: one hung scene must still trigger.
 child="import runpy,sys,time;runpy.run_path(sys.argv[1],run_name='watchdog_test');from reliability_v41 import StallWatchdog;w=StallWatchdog(10,1);w.__enter__();w.start_scene('blocked');w.start_scene('healthy');[(w.touch('healthy'),time.sleep(.1)) for _ in range(40)]"
 p=subprocess.run([sys.executable,'-B','-X','utf8','-c',child,str(folder/'landsat_mpc_v411_complete.py')],capture_output=True,text=True,timeout=15)
 assert p.returncode==76 and 'blocked' in p.stdout,(p.returncode,p.stdout,p.stderr)
 print('Per-scene watchdog catches a hung scene while other scenes continue, exit 76',flush=True)
print('All extra reliability tests passed; no production files written.',flush=True)
