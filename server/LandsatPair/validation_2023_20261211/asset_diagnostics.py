import json
import sys
from pathlib import Path
root = Path(sys.argv[1])
out = Path(sys.argv[2])
sys.path.insert(0, str(root))
from gee.gee_worker import EarthEngine, asset_id, classify
cfg = json.loads((root/"config/gee_2023.json").read_text(encoding="utf-8-sig"))
engine = EarthEngine(cfg["active_project"], "https://earthengine-highvolume.googleapis.com", 25)
rows = json.loads((out/"results.json").read_text())
answers = []
for row in rows:
    if row["asset"] not in ("identity_or_data_validation", "asset_missing"):
        continue
    product = row["product"]
    asset = asset_id(product)
    answer = {"catalog_product":product, "gee_asset":asset}
    try:
        info = engine.ee.Image(asset).getInfo()
        props = info.get("properties", {})
        answer.update(gee_product=props.get("LANDSAT_PRODUCT_ID"), processing_level=props.get("PROCESSING_LEVEL"),
                      version=info.get("version",props.get("system:version")), bands=len(info.get("bands", [])))
    except Exception as error:
        answer["category"] = classify(error)
    answers.append(answer)
    print(json.dumps(answer), flush=True)
(out/"asset_diagnostics.json").write_text(json.dumps(answers, indent=2))

