"""Offline inventory only. No live probes or production writes."""
import json
from contextlib import closing
from run_2019 import DEFAULT_CATALOG, OUTPUT, CONTROL, MONTHS, validate_inputs
from core import Catalog, open_read, SCOPES
from version_probes import candidates, official
from collections import Counter

validate_inputs()
summary = {}
with closing(open_read(OUTPUT / 'inputs.sqlite')) as db, closing(Catalog(DEFAULT_CATALOG)) as catalog:
    for month in MONTHS:
        tiles = set(db.execute("SELECT DISTINCT x,y FROM route WHERE month=?", (month,)))
        if not tiles or any(f"{SCOPES}/{x}/{y}/{month}" not in catalog.keys for x, y in tiles):
            raise ValueError(f"Missing catalog coverage for {month}")
        latest = official(month)
        selected, aliases = candidates(db, catalog, month, latest)
        if not selected or not latest:
            raise ValueError(f"Missing candidate scope or official catalog for {month}")
        changed = sum(1 for k,p in selected.items() if latest.get(k, (None,))[0]!=p)
        missing = len(set(selected) - set(latest))
        sensors = Counter(p[:4] for p in selected.values())
        summary[month] = dict(scopes=len(tiles), catalog_scenes=len(selected), revised_or_unlisted=changed,
                              unlisted=missing, repeated=len(aliases), sensors=sensors)
        print(month, summary[month], flush=True)
if sum(r['scopes'] for r in summary.values()) != 2839:
    raise ValueError("Unexpected count of 2019 monthly tiles")
(CONTROL / "catalog_check.json").write_text(json.dumps(summary, indent=2),encoding="utf8")
print("CATALOG_OK",flush=True)
