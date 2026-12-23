"""Retrieve the official C2 L2 archives once, retaining hashes and source dates."""
from pathlib import Path
import gzip
import hashlib
import json
import shutil
import time
import urllib.request
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import pyarrow.parquet as pq

BASE = 'https://landsat.usgs.gov/landsat/metadata_service/bulk_metadata_files/'
DEST = Path(__file__).resolve().parent / 'runs' / 'usgs_snapshot'


def fetch(code):
    name = f'LANDSAT_{code}_C2_L2.parquet'
    path = DEST / name
    record = path.with_suffix('.json')
    if record.exists():
        return json.loads(record.read_text(encoding='utf8'))
    uri = BASE + name + '.gz'
    for i in range(4):
        try:
            if shutil.disk_usage(DEST).free < 34 * 1024**3:
                raise RuntimeError('Insufficient space for snapshot')
            sha = hashlib.sha256()
            tmp = path.with_suffix('.part')
            with urllib.request.urlopen(uri, timeout=60) as stream:
                modified = parsedate_to_datetime(stream.headers['Last-Modified'])
                with gzip.GzipFile(fileobj=stream) as archive, tmp.open('wb') as f:
                    while buf := archive.read(2**20):
                        f.write(buf)
                        sha.update(buf)
            meta = pq.read_metadata(tmp)
            if 'Landsat Product Identifier L2' not in meta.schema.names or not meta.num_rows:
                raise ValueError('Unexpected USGS Level-2 file')
            item = dict(file=name, rows=meta.num_rows, url=uri, sha256=sha.hexdigest(),
                        modified=modified.isoformat(), retrieved=datetime.now(timezone.utc).isoformat())
            tmp.replace(path)
            record.with_suffix('.tmp').write_text(json.dumps(item, indent=2), encoding='utf8')
            record.with_suffix('.tmp').replace(record)
            print(item, flush=True)
            return item
        except (OSError, ValueError, EOFError) as error:
            print(code, type(error).__name__, i, flush=True)
            if i==3:
                raise
            time.sleep(3 * (i+1))


if __name__ == '__main__':
    DEST.mkdir(exist_ok=True, parents=True)
    for satellite in ('OT','ETM'):
        fetch(satellite)
