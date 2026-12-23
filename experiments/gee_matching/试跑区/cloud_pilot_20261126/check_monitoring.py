from datetime import datetime, timezone
from pathlib import Path
import json
import ee
from google.auth.transport.requests import AuthorizedSession
project='example-gee-project'
base=f'https://monitoring.googleapis.com/v3/projects/{project}'
with AuthorizedSession(ee.data.get_persistent_credentials()) as client:
    header={'x-goog-user-project':project}
    response=client.get(f'{base}/metricDescriptors',params={'filter':'metric.type = starts_with("earthengine.googleapis.com/")'},headers=header,timeout=15)
    out={'descriptor_http':response.status_code,'as_of_utc':datetime.now(timezone.utc).isoformat()}
    data=response.json()
    out['descriptors']=[(x['type'],x.get('displayName'),[label['key'] for label in x.get('labels',[])]) for x in data.get('metricDescriptors',[])]
    if response.ok:
        for name,display,labels in out['descriptors']:
            if display!='Completed EECU-seconds' or 'workload_tag' not in labels:
                continue
            for tag,compute,kind in [('landsat-match-discovery','online','discovery_online'),('landsat-match-batch','online','export_online'),('landsat-match-batch','batch','export_batch')]:
                wanted={'filter':f'metric.type = "{name}" AND metric.labels.workload_tag = "{tag}" AND metric.labels.compute_type = "{compute}"',
                        'interval.startTime':'2026-11-26T04:04:00Z','interval.endTime':'2026-11-26T04:09:00Z'}
                reply=client.get(f'{base}/timeSeries',params=wanted,headers=header,timeout=15)
                raw=reply.json()
                series=raw.get('timeSeries',[])
                numbers=[float(next(iter(p['value'].values()))) for s in series for p in s['points']]
                out[kind]={'http':reply.status_code,'series':len(series),'points':len(numbers),'sum':sum(numbers) if numbers else None,
                           'metric_kinds':sorted({s['metricKind'] for s in series}),'compute_types':sorted({s['metric']['labels'].get('compute_type','') for s in series}),
                           'has_more':bool(raw.get('nextPageToken'))}
    else:
        out['reasons']=[x.get('reason') for x in data.get('error',{}).get('details',[]) if x.get('reason')]
    print(json.dumps(out,indent=2))
    Path('cloud_pilot_20261126/monitoring_query.json').write_text(json.dumps(out,indent=2),encoding='utf-8')


