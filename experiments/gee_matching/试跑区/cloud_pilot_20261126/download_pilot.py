import json
from pathlib import Path
import re
import tempfile
import ee
from google.auth.transport.requests import AuthorizedSession

root=Path('cloud_pilot_20261126/grid3')
state=json.loads((root/'run.json').read_text(encoding='utf-8'))
credential=ee.data.get_persistent_credentials()
client=AuthorizedSession(credential)
service='https://www.googleapis.com/drive/v3/files'

def list_files(query):
    files=[]
    params={'q':query,'fields':'nextPageToken,files(id,name,size,md5Checksum,ownedByMe,shared)','pageSize':100}
    while True:
        response=client.get(service,params=params,timeout=30)
        response.raise_for_status()
        result=response.json()
        files.extend(result['files'])
        if not result.get('nextPageToken'):
            return files
        params['pageToken']=result['nextPageToken']

folder=state['settings']['drive_folder']
assert re.fullmatch(r'[A-Za-z0-9_-]+', folder)
folders=list_files(f"name = '{folder}' and mimeType = 'application/vnd.google-apps.folder' and 'me' in owners and trashed = false")
if not folders:
    print('Waiting for the user-owned Drive folder')
    raise SystemExit(3)
if len(folders)!=1 or folders[0].get('shared') or not folders[0].get('ownedByMe'):
    raise RuntimeError('Drive folder ownership or sharing failed validation')
folder_id=folders[0]['id']
download=root/'csv'
download.mkdir(exist_ok=True)
from hashlib import file_digest
for job in state['jobs']:
    if job['state']!='SUCCEEDED':
        continue
    prefix=job['attempts'][-1]['prefix']
    files=list_files(f"'{folder_id}' in parents and name contains '{prefix}' and 'me' in owners and trashed = false")
    print(f'owner-verified folder, private export files found: {len(files)}')
    for item in files:
        name=item['name']
        if not re.fullmatch(re.escape(prefix)+r'(?:[-_][0-9A-Za-z_-]+)?\.csv',name) or not item.get('ownedByMe') or item.get('shared'):
            raise ValueError('Unexpected export name or sharing')
        target=download/name
        if target.exists():
            with target.open('rb') as stream:
                if file_digest(stream,'md5').hexdigest()==item['md5Checksum']:
                    print(name,target.stat().st_size,'bytes, checksum verified')
                    continue
        with client.get(f"{service}/{item['id']}",params={'alt':'media'},stream=True,timeout=30) as response:
            response.raise_for_status()
            with tempfile.NamedTemporaryFile(dir=download,delete=False) as stream:
                pending=Path(stream.name)
                for chunk in response.iter_content(1024*1024):
                    stream.write(chunk)
        try:
            with pending.open('rb') as stream:
                if pending.stat().st_size!=int(item['size']) or file_digest(stream,'md5').hexdigest()!=item['md5Checksum']:
                    raise ValueError('Drive export checksum differs')
            pending.replace(target)
        finally:
            pending.unlink(missing_ok=True)
        print(name,target.stat().st_size,'bytes, checksum verified')
