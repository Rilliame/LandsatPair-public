import json
from contextlib import closing
from pathlib import Path
import compare_2023 as v
from rasterio.crs import CRS

def shared_lattice(a,b):
    return CRS.from_user_input(a["crs"]) == CRS.from_user_input(b["crs"]) and all(
        abs(x-y) <= 1e-7 for x,y in zip(a["transform"], b["transform"])
    )

def main():
    selected = {r["product"] for r in json.loads((v.output/"results.json").read_text())
                if r.get("pixel",{}).get("reference_grid_equal") is False}
    mpc, io, _ = v.load_legacy(v.DEFAULT_LEGACY)
    samples = v.sample(mpc)
    conf = v.version/"config/gee_2023.json"
    active = json.loads(conf.read_text(encoding="utf-8-sig"))["active_project"]
    spec = v.config_read(conf,validation_project=active)
    reader = v.native_reader(mpc,io,v.ServiceGate(v.output/"grid_diagnostic_cooldown.json"))
    v.equivalent_grid = shared_lattice
    reports = []
    with closing(v.Client((spec[0],1,spec[2],25))) as client, mpc.rasterio.Env(**{**mpc.GDAL_CONFIG,"GDAL_HTTP_MAX_RETRY":0,"GDAL_HTTP_TIMEOUT":25}):
        for product, raw, xy in (s for ss in samples.values() for s in ss if s[0] in selected):
            meta = client.call("inspect",product_id=product)
            _, assets = mpc.scene_metadata(mpc.Item.from_dict(raw))
            b = next(b for b in mpc.SR if b in assets and b in meta["bands"])
            a = v.normalized_grid(reader.grid_for(assets[b],b))
            g = v.check_grid(meta["bands"][b])
            row = dict(product=product, band=b, mpc_grid=a, gee_grid=g, shared_lattice=shared_lattice(a,g))
            if row["shared_lattice"]:
                row["pixel"], healthy = v.compare(mpc,reader,client,product,raw,xy,meta)
                if not healthy:
                    break
            reports.append(row)
            v.log(row)
            (v.output/"grid_diagnostics.json").write_text(json.dumps(reports, indent=2))
if __name__ == "__main__":
    main()

