import json
from pathlib import Path
from datetime import datetime, timezone
from google.auth.transport.requests import AuthorizedSession
import ee
project='example-gee-project'
ee.Initialize(project=project)
credentials=ee.data.get_persistent_credentials()
session=AuthorizedSession(credentials)
scopes=credentials.scopes or []
report={'checked_utc':datetime.now(timezone.utc).isoformat(),'project':project,'drive_scope_present':'https://www.googleapis.com/auth/drive' in scopes,'ee_probe':ee.Number(1).getInfo()}
checks={
'project':(f'https://cloudresourcemanager.googleapis.com/v3/projects/{project}',{},['projectId','displayName','state']),
'billing':(f'https://cloudbilling.googleapis.com/v1/projects/{project}/billingInfo',{},['billingEnabled']),
'enabled':(f'https://serviceusage.googleapis.com/v1/projects/{project}/services',{'filter':'state:ENABLED','pageSize':200},[]),
'drive':('https://www.googleapis.com/drive/v3/about',{'fields':'storageQuota(limit,usage)'},['storageQuota']),
'ee_config':(f'https://earthengine.googleapis.com/v1/projects/{project}/config',{},['maxConcurrentExports']),
}
for label,(url,params,fields) in checks.items():
    try:
        response=session.get(url,params=params,timeout=12)
        data=response.json()
        result={'http_status':response.status_code}
        if response.ok:
            result.update({key:data[key] for key in fields if key in data})
            if label=='enabled': result.update(services=sorted(item['config']['name'] for item in data.get('services',[])),has_more=bool(data.get('nextPageToken')))
        else:
            result['reasons']=[x.get('reason') for x in data.get('error',{}).get('details',[]) if x.get('reason')]
        report[label]=result
    except Exception as error:
        report[label]={'error_class':type(error).__name__}
print(json.dumps(report,indent=2))
Path('cloud_pilot_20261126/environment_query.json').write_text(json.dumps(report,indent=2),encoding='utf-8')
