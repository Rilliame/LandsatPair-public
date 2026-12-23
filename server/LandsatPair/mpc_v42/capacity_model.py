"""Conditional V4.2 capacity model. No estimate here is a probability or a guarantee.
Use measured cardinalities and coefficients when a larger pilot is available.
GiB are 2**30 bytes; per-unit costs are bytes.
"""
import argparse,json
from pathlib import Path
GIB=1024**3
N_DEFAULT=60_043_442
FIXED_GRAPH=28_672
FIXED_SHARDS=256*36*1024

def estimate(*,requests,pair_rate,scenes,unique_fraction,request_bytes,pair_bytes,
             graph_scene_bytes,pixel_bytes,center_bytes,sparse_scene_bytes,
             prior_cells=0,prior_scenes=0,prior_cell_bytes=64,prior_grid_bytes=256,
             catalog_gib=0,frozen_cache_gib=0,temporary_gib=0,export_gib=0,
             free_gib=542,reserve_gib=30,guard_gib=2):
    if min(requests,pair_rate,scenes,request_bytes,pair_bytes,graph_scene_bytes,
           pixel_bytes,center_bytes,sparse_scene_bytes,prior_cells,prior_scenes,
           prior_cell_bytes,prior_grid_bytes,catalog_gib,frozen_cache_gib,temporary_gib,export_gib,
           free_gib,guard_gib)<0 or not 0<=unique_fraction<=1 or reserve_gib<30:
        raise ValueError("Invalid capacity assumptions")
    p=requests*pair_rate
    u=9*p*unique_fraction
    if scenes>p:raise ValueError("Unique scenes cannot exceed candidate pairs")
    graph=(FIXED_GRAPH+requests*request_bytes+p*pair_bytes+scenes*graph_scene_bytes+
           prior_cells*prior_cell_bytes+prior_scenes*prior_grid_bytes)/GIB
    sparse=(FIXED_SHARDS+u*pixel_bytes+p*center_bytes+scenes*sparse_scene_bytes)/GIB
    usable=free_gib-reserve_gib-guard_gib
    ancillary=catalog_gib+frozen_cache_gib+temporary_gib+export_gib
    peak=graph+sparse+ancillary
    return {"requests":requests,"pairs":round(p),"scenes":scenes,"unique_cells":round(u),
            "graph_gib":graph,"sparse_gib":sparse,"core_gib":graph+sparse,
            "assumed_ancillary_gib":ancillary,"conditional_peak_gib":peak,
            "usable_new_space_gib":usable,"remaining_for_all_ancillary_gib":usable-graph-sparse,
            "margin_after_assumed_ancillary_gib":usable-peak,
            "fits_assumptions":peak<=usable}

def scenarios(free_gib=542):
    # The first measured graph sample and the published 8192-row fixture support
    # about 100 bytes/request, 113 bytes/pair and 425-442 bytes/scene.
    # The high graph-scene cost approximates the observed no-dictionary layout;
    # sparse-scene metadata is deliberately a stress assumption, not a measured mean.
    cases={
      "low":dict(pair_rate=3,scenes=2_000_000,unique_fraction=.35,request_bytes=110,pair_bytes=120,
                 graph_scene_bytes=450,pixel_bytes=50,center_bytes=55,sparse_scene_bytes=1200),
      "middle":dict(pair_rate=5,scenes=5_000_000,unique_fraction=.55,request_bytes=120,pair_bytes=140,
                    graph_scene_bytes=700,pixel_bytes=60,center_bytes=65,sparse_scene_bytes=1800),
      "high":dict(pair_rate=8,scenes=10_000_000,unique_fraction=.9,request_bytes=140,pair_bytes=160,
                  graph_scene_bytes=1500,pixel_bytes=80,center_bytes=80,sparse_scene_bytes=3000),
      "stress":dict(pair_rate=10,scenes=15_000_000,unique_fraction=1,request_bytes=140,pair_bytes=160,
                    graph_scene_bytes=1500,pixel_bytes=80,center_bytes=80,sparse_scene_bytes=3000)}
    # Use actual snapshot size as an illustrative lower floor only, not future catalog size.
    shared=dict(requests=N_DEFAULT,prior_cells=112212,prior_scenes=12187,
                catalog_gib=298700800/GIB,frozen_cache_gib=251318272/GIB,temporary_gib=0,
                export_gib=0,free_gib=free_gib,reserve_gib=30,guard_gib=2)
    return {name:{"assumptions":{**shared,**params},"result":estimate(**shared,**params)}
            for name,params in cases.items()}

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--free-gib",type=float,default=542)
    p.add_argument("--parameters",type=Path,help="JSON object containing all estimate keyword parameters")
    p.add_argument("--output",type=Path)
    a=p.parse_args()
    result=estimate(**json.loads(a.parameters.read_text(encoding="utf-8"))) if a.parameters else scenarios(a.free_gib)
    content=json.dumps(result,indent=2,ensure_ascii=False)
    if a.output:
        with a.output.open("x",encoding="utf-8") as f:f.write(content+"\n")
    print(content)
if __name__=="__main__":main()
