"""Pin public MPC Landsat GeoParquet objects and download a bounded four-part sample."""
import argparse
from collections import Counter
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import hashlib
import json
from pathlib import Path
import re
import shutil
import time
from urllib.parse import quote, urlsplit
import xml.etree.ElementTree as ET

import requests

STAC = "https://planetarycomputer.microsoft.com/api/stac/v1"
COLLECTION = "landsat-c2-l2"
SAMPLE = (0, 3, 17, 44)
LIMIT_BYTES = 550 * 2**20
RESERVE_BYTES = 30 * 2**30
NAME = re.compile(r"part-(\d+)_(.+)_(.+)\.parquet$")


def utcnow():
    return datetime.now(timezone.utc).isoformat()


def emit(path, value):
    pending = path.with_suffix(".pending")
    pending.write_text(json.dumps(value, indent=2, ensure_ascii=False, default=str) + "\n", encoding="utf-8")
    pending.replace(path)


def ensure_space(folder, bytes_needed):
    if shutil.disk_usage(folder).free - bytes_needed < RESERVE_BYTES:
        raise OSError("30 GiB free-space reserve would be crossed")


def check(response):
    if not response.ok:
        raise RuntimeError(f"HTTP {response.status_code}; {response.headers.get('x-ms-error-code', '')}")


def sas(session, account, container):
    with session.get(f"https://planetarycomputer.microsoft.com/api/sas/v1/token/{account}/{container}", timeout=(10, 25)) as r:
        check(r)
        return r.json()


def list_objects(session):
    with session.get(f"{STAC}/collections/{COLLECTION}", timeout=(10, 30)) as response:
        check(response)
        collection = response.json()
    asset = collection["assets"]["geoparquet-items"]
    addr = urlsplit(asset["href"])
    assert addr.scheme == "abfs"
    container = addr.netloc
    prefix = addr.path.strip("/") + "/"
    account = asset["table:storage_options"]["account_name"]
    base = f"https://{account}.blob.core.windows.net/{container}"
    with session.get(base, params={"restype":"container","comp":"list","prefix":prefix,"maxresults":1},
                     timeout=(10, 25)) as response:
        anonymous = {"http": response.status_code}
        if not response.ok:
            anonymous["body_code"] = ET.fromstring(response.content).findtext("Code")
    token = sas(session, account, container)
    files = []
    marker = ""
    calls = 0
    start = time.perf_counter()
    while True:
        params = {"restype":"container","comp":"list","prefix":prefix,"maxresults":5000,"marker":marker}
        with session.get(base+"?"+token["token"], params=params, timeout=(10, 30)) as response:
            check(response)
            tree = ET.fromstring(response.content)
        calls += 1
        for blob in tree.findall("Blobs/Blob"):
            name = blob.findtext("Name")
            match = NAME.search(name.rsplit("/", 1)[-1])
            if not match:
                continue
            def prop(key):
                return blob.findtext(f"Properties/{key}")
            files.append(dict(name=name, part=int(match[1]), start=match[2], end=match[3],
                              bytes=int(prop("Content-Length")), etag=prop("Etag"), updated=prop("Last-Modified")))
        marker = tree.findtext("NextMarker")
        if not marker:
            break
    latest = {}
    for entry in sorted(files, key=lambda x: (parsedate_to_datetime(x["updated"]), x["name"])):
        latest[entry["part"]] = entry
    snapshot = sorted(latest.values(), key=lambda x: x["part"])
    return {
        "captured_utc": utcnow(), "collection_url": f"{STAC}/collections/{COLLECTION}",
        "collection_extent": collection["extent"], "asset_metadata": asset,
        "account": account, "container": container, "base": base,
        "anonymous_list": anonymous, "sas_expiry": token["msft:expiry"],
        "list_requests": calls, "list_seconds": time.perf_counter()-start,
        "visible_count": len(files), "visible_bytes": sum(x["bytes"] for x in files),
        "snapshot_count": len(snapshot), "snapshot_bytes": sum(x["bytes"] for x in snapshot),
        "duplicate_part_number_counts": dict(Counter(x["part"] for x in files)),
        "objects": files, "snapshot": snapshot,
    }, token["token"]


def download(session, folder, inventory, token):
    selected = [x for x in inventory["snapshot"] if x["part"] in SAMPLE]
    assert len(selected) == len(SAMPLE)
    planned = sum(x["bytes"] for x in selected)
    if planned > LIMIT_BYTES:
        raise ValueError(f"Approved sample budget {LIMIT_BYTES} bytes, selected {planned}")
    ensure_space(folder, planned)
    downloads = []
    for entry in selected:
        target = folder / f"part-{entry['part']:03d}.parquet"
        part = target.with_suffix(".part")
        if target.exists() or part.exists():
            raise FileExistsError("Use a fresh output directory to avoid mixing snapshots")
        url = inventory["base"] + "/" + quote(entry["name"],safe="/")
        start = time.perf_counter()
        digest = hashlib.sha256()
        actual = 0
        with session.get(url+"?"+token, headers={"If-Match": '"'+entry["etag"].strip('"')+'"'},
                         stream=True, timeout=(10, 75)) as response:
            check(response)
            received_etag = response.headers["ETag"].strip('"')
            if received_etag != entry["etag"].strip('"') or int(response.headers["Content-Length"]) != entry["bytes"]:
                raise RuntimeError("Blob metadata changed after listing")
            with part.open("xb") as f:
                for chunk in response.iter_content(chunk_size=2**20):
                    actual += len(chunk)
                    if actual > entry["bytes"]:
                        raise ValueError("Body exceeded pinned size")
                    ensure_space(folder, len(chunk))
                    digest.update(chunk)
                    f.write(chunk)
        if actual != entry["bytes"]:
            raise OSError("Incomplete download")
        part.replace(target)
        seconds = time.perf_counter()-start
        result = {**entry,"file":target.name,"unsigned_url":url,"seconds":seconds,
                  "sha256":digest.hexdigest(),"mib_per_s":actual/2**20/seconds}
        downloads.append(result)
        print(f"downloaded {target.name} {actual} bytes in {seconds:.2f} s", flush=True)
        emit(folder/"downloads.json", downloads)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out",type=Path,required=True)
    parser.add_argument("--sample",action="store_true",help="Download only the four fixed test partitions")
    args = parser.parse_args()
    folder = args.out.resolve()
    if any(p.lower().startswith(("data_v","mpc_v")) for p in folder.parts):
        parser.error("Use a separate research directory outside the production tree")
    folder.mkdir(parents=True,exist_ok=True)
    with requests.Session() as session:
        session.headers["User-Agent"]="Landsat-catalog-readonly-feasibility/1.0"
        inventory, token = list_objects(session)
        emit(folder/"inventory.json",inventory)
        print({k:inventory[k] for k in ("visible_count","visible_bytes","snapshot_count","snapshot_bytes","list_seconds")},flush=True)
        if args.sample:
            download(session,folder,inventory,token)


if __name__=="__main__":
    main()
