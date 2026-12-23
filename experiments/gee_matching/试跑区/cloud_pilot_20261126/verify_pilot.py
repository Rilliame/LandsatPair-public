from collections import Counter
from datetime import datetime
import hashlib
import json
from math import isclose
from pathlib import Path
import pyarrow.parquet as pq

HERE=Path(__file__).resolve().parent
archive=HERE.parents[1]/'round_12000'/'results'/'diagnostic_tables'
selected=json.loads((HERE/'local_baseline_map.json').read_text(encoding='utf-8'))
source_ids={item['pilot_id']:item['original_id'] for item in selected}
ordinals={item['sample_order'] for item in selected}
original_ids=set(source_ids.values())
legacy_pairs={row['pair_id']:row for row in pq.read_table(archive/'candidate_scenes.parquet').to_pylist()
              if row['record_id'] in original_ids}
legacy_identities={(row['record_id'],row['asset_id']):row for row in legacy_pairs.values()}
legacy_pixels={(row['pair_id'],row['pixel_number']):row for row in pq.read_table(archive/'native_pixels.parquet').to_pylist()
               if row['pair_id'] in legacy_pairs}
legacy_fields=('scene_id','product_id','spacecraft','sensor','tier','acquisition_utc','time_basis','time_diff_hours',
               'earliest_possible_delta_hours','latest_possible_delta_hours','bands','other_versions')
metrics={}
for size in (3,5):
    run=HERE/f'grid{size}'
    result=run/'combined'
    if not result.is_dir():
        continue
    observations=pq.read_table(result/'observations.parquet').to_pylist()
    pair_rows=pq.read_table(result/'candidate_scenes.parquet').to_pylist()
    pairs={row['pair_id']:row for row in pair_rows}
    pixels=pq.read_table(result/'native_pixels.parquet').to_pylist()
    rules=pq.read_table(result/'selection.parquet').to_pylist()
    assert {r['sample_order'] for r in observations}==ordinals
    assert {(source_ids[row['record_id']],row['asset_id']) for row in pair_rows}==legacy_identities.keys()
    northing_offsets={}
    for row in pair_rows:
        historic=legacy_identities[(source_ids[row['record_id']],row['asset_id'])]
        for key in legacy_fields:
            assert row[key]==historic[key],key
        new_crs,old_crs=row['grid_crs'],historic['grid_crs']
        new_transform,old_transform=row['grid_transform'],historic['grid_transform']
        offset=new_transform[5]-old_transform[5]
        assert new_transform[:5]==old_transform[:5]
        if new_crs!=old_crs:
            assert old_crs.startswith('EPSG:326') and new_crs.startswith('EPSG:327') and old_crs[-2:]==new_crs[-2:]
            assert offset==10_000_000
        else:
            assert offset==0
        northing_offsets[row['pair_id']]=offset
    floats={'mndwi','latitude','longitude','distance_m','center_x','center_y'}|{f'sr_b{i}' for i in range(1,8)}
    compared=0
    max_difference=0.0
    for row in pixels:
        dx,dy=row['col_offset'],row['row_offset']
        if max(abs(dx),abs(dy))>1:
            continue
        pair=pairs[row['pair_id']]
        old_pair=legacy_identities[(source_ids[pair['record_id']],pair['asset_id'])]
        expected=legacy_pixels[old_pair['pair_id'],(dy+1)*3+dx+2]
        for field,value in row.items():
            if field in {'pair_id','pixel_id','pixel_number'}:
                continue
            old=expected[field]
            if field=='center_y':
                old+=northing_offsets[row['pair_id']]
            if field in floats and value is not None and old is not None:
                assert isclose(value,old,rel_tol=0,abs_tol=5e-8),(field,value,old)
                max_difference=max(max_difference,abs(value-old))
            else:
                assert value==old,(field,value,old)
        compared+=1
    assert compared==279
    counts={}
    for mode in ('center',f'nearest_{size}x{size}'):
        selected_pairs={row['pair_id'] for row in rules if row['mode']==mode and row['status']=='selected'}
        counts[mode]={'pairs':len(selected_pairs),'observations':len({pairs[key]['record_id'] for key in selected_pairs})}
    state=json.loads((run/'run.json').read_text(encoding='utf-8'))
    manifest=json.loads((run/'results'/'diagnostic'/'batch_001'/'run_manifest.json').read_text(encoding='utf-8'))
    summary=json.loads((result/'summary.json').read_text(encoding='utf-8'))
    for name,sha in summary['sha256'].items():
        assert hashlib.sha256((result/f'{name}.parquet').read_bytes()).hexdigest()==sha
    attempt=state['jobs'][0]['attempts'][0]
    times={field:datetime.fromisoformat(attempt[field]) for field in ('createTime','startTime','endTime')}
    metrics[str(size)]={'rows':summary['rows'],'with_candidates':sum(r['candidate_count']>0 for r in observations),
                        'missions':dict(Counter(p['spacecraft'] for p in pair_rows)),
                        'same_acquisition_day_multi_scene_observations':len({key[0] for key,count in Counter((p['record_id'],p['acquisition_utc'].date()) for p in pair_rows).items() if count>1}),
                        'missing_status':dict(Counter(r['pixel_status'] for r in pixels)),
                        'widths':{name:len(pq.read_schema(result/f'{name}.parquet')) for name in summary['rows']},
                        'csv_bytes':sum(item['bytes'] for item in manifest['csv']),
                        'csv_sha256':[item['sha256'] for item in manifest['csv']],
                        'parquet_bytes':{name:(result/f'{name}.parquet').stat().st_size for name in summary['rows']},
                        'parquet_sha256':summary['sha256'],'rule_selections':counts,
                        'history_overlap_rows':compared,'equivalent_utm_false_northing_pairs':sum(bool(v) for v in northing_offsets.values()),'max_abs_float_change':max_difference,
                        'prepare_seconds':manifest['elapsed_seconds_before_parquet'],
                        'queue_seconds':(times['startTime']-times['createTime']).total_seconds(),
                        'execute_seconds':(times['endTime']-times['startTime']).total_seconds(),
                        'operation':attempt['operation'],'first_request_utc':attempt['requested_at'],
                        'create_utc':attempt['createTime'],'start_utc':attempt['startTime'],'end_utc':attempt['endTime'],
                        'attempts':len(state['jobs'][0]['attempts']),'batch_eecu_s':attempt['batchEecuUsageSeconds']}
print(json.dumps(metrics,indent=2))
(HERE/'pilot_metrics.json').write_text(json.dumps(metrics,indent=2)+'\n',encoding='utf-8')

