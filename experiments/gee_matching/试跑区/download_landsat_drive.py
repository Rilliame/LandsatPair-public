"""Download a run's successful CSV exports with existing user Drive access."""

import argparse
import hashlib
import json
from pathlib import Path
import re
import tempfile

import ee
from google.auth.transport.requests import AuthorizedSession


DRIVE_FILES = "https://www.googleapis.com/drive/v3/files"


def list_files(client, query):
    files = []
    params = {"q": query, "pageSize": 100, "fields":
              "nextPageToken,files(id,name,size,md5Checksum,ownedByMe,shared)"}
    while True:
        response = client.get(DRIVE_FILES, params=params, timeout=30)
        response.raise_for_status()
        data = response.json()
        files.extend(data["files"])
        if not data.get("nextPageToken"):
            return files
        params["pageToken"] = data["nextPageToken"]


def valid_copy(path, item):
    if not path.is_file() or path.stat().st_size != int(item["size"]):
        return False
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "md5").hexdigest() == item["md5Checksum"]


def download_file(client, destination, item):
    if valid_copy(destination, item):
        return
    if destination.exists():
        raise FileExistsError(f"Local CSV checksum differs: {destination.name}")
    with tempfile.NamedTemporaryFile(dir=destination.parent, delete=False) as stream:
        pending = Path(stream.name)
    try:
        with client.get(f"{DRIVE_FILES}/{item['id']}", params={"alt": "media"},
                        timeout=30, stream=True) as response:
            response.raise_for_status()
            with pending.open("wb") as stream:
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    stream.write(chunk)
        if not valid_copy(pending, item):
            raise ValueError(f"Downloaded CSV checksum differs: {destination.name}")
        try:
            # The temporary file is on the same volume. Never overwrite an existing CSV.
            destination.hardlink_to(pending)
        except FileExistsError:
            if not valid_copy(destination, item):
                raise
    finally:
        pending.unlink(missing_ok=True)


def run(root, csv_dir):
    state = json.loads((root / "run.json").read_text(encoding="utf-8"))
    jobs = [job for job in state["jobs"] if job["state"] in {"SUCCEEDED", "COLLECTED"} and job["attempts"]]
    if not jobs:
        print("No successful exports to download")
        return
    with AuthorizedSession(ee.data.get_persistent_credentials()) as client:
        folder = state["settings"]["drive_folder"].replace("\\", "\\\\").replace("'", "\\'")
        identity = "'me' in owners and trashed = false"
        folders = list_files(client, f"name = '{folder}' and mimeType = 'application/vnd.google-apps.folder' and {identity}")
        if len(folders) != 1 or not folders[0].get("ownedByMe") or folders[0].get("shared"):
            raise ValueError("Expected one private Drive folder owned by the authenticated user")
        csv_dir.mkdir(parents=True, exist_ok=True)
        for job in jobs:
            prefix = job["attempts"][-1]["prefix"]
            folder_id = folders[0]["id"]
            query = f"'{folder_id}' in parents and name contains '{prefix}' and {identity}"
            matches = list_files(client, query)
            names = {item["name"] for item in matches}
            if not matches or len(names) != len(matches):
                raise ValueError(f"Missing or duplicate CSV exports for {prefix}")
            for item in matches:
                name = item["name"]
                if not re.fullmatch(re.escape(prefix) + r"(?:[-_][0-9A-Za-z_-]+)?\.csv", name):
                    raise ValueError(f"Unexpected export name for {prefix}")
                if not item.get("ownedByMe") or item.get("shared"):
                    raise ValueError(f"Expected a private CSV owned by the authenticated user for {prefix}")
                download_file(client, csv_dir / name, item)
                print(f"{name}: {item['size']} bytes, checksum verified")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--csv-dir", required=True, type=Path)
    args = parser.parse_args()
    run(args.root, args.csv_dir)
