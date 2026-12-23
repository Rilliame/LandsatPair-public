import json
import time
from contextlib import closing
import compare_2023 as v
from rasterio import Affine
from rasterio.crs import CRS
from rasterio.warp import transform

def corner_error(a,b):
    if (a["width"],a["height"]) != (b["width"],b["height"]):
        return None
    w,h = a["width"],a["height"]
    corners = [(0,0),(w,0),(0,h),(w,h),(w/2,h/2)]
    ax,ay = zip(*(Affine(*a["transform"])*k for k in corners))
    bx,by = zip(*(Affine(*b["transform"])*k for k in corners))
    tx,ty = transform(a["crs"], b["crs"], ax, ay) if CRS.from_user_input(a["crs"]) != CRS.from_user_input(b["crs"]) else (ax,ay)
    return max(abs(u-vv) for al,bl in ((tx,bx),(ty,by)) for u,vv in zip(al,bl))

def geographic_grid(a,b):
    error = corner_error(a,b)
    return error is not None and error <= 1e-5

def main():
    mpc, io, _ = v.load_legacy(v.DEFAULT_LEGACY)
    samples = {s[0]:s for ss in v.sample(mpc).values() for s in ss}
    conf = v.version/"config/gee_2023.json"
    active = json.loads(conf.read_text(encoding="utf-8-sig"))["active_project"]
    spec = v.config_read(conf,validation_project=active)
    reader = v.native_reader(mpc,io,v.ServiceGate(v.output/"geographic_grid_cooldown.json"))
    v.equivalent_grid = geographic_grid
    reports = {}
    until = time.monotonic()+390
    client = None
    try:
        with mpc.rasterio.Env(**{**mpc.GDAL_CONFIG,"GDAL_HTTP_MAX_RETRY":0,"GDAL_HTTP_TIMEOUT":25}):
            while time.monotonic() < until:
                try:
                    rows = json.loads((v.output/"results.json").read_text())
                except (OSError,ValueError):
                    time.sleep(4)
                    continue
                selected = [r["product"] for r in rows if r.get("pixel",{}).get("reference_grid_equal") is False and r["product"] not in reports]
                for product in selected:
                    _, raw, xy = samples[product]
                    row = dict(product=product)
                    try:
                        if client is None:
                            client = v.Client((spec[0],1,spec[2],25))
                        meta = client.call("inspect",product_id=product)
                        _, assets = mpc.scene_metadata(mpc.Item.from_dict(raw))
                        b = next(b for b in mpc.SR if b in assets and b in meta["bands"])
                        a = v.normalized_grid(reader.grid_for(assets[b],b))
                        g = v.check_grid(meta["bands"][b])
                        row.update(band=b,mpc_grid=a,gee_grid=g,corner_error_m=corner_error(a,g),aligned=geographic_grid(a,g))
                        if row["aligned"]:
                            row["pixel"], healthy = v.compare(mpc,reader,client,product,raw,xy,meta)
                            if not healthy:
                                client.close()
                                client = None
                    except Exception as exc:
                        row["error"] = v.reason(exc)
                        if client is not None:
                            client.close()
                            client = None
                    reports[product] = row
                    v.log(row)
                    (v.output/"geographic_grid_checks.json").write_text(json.dumps(list(reports.values()), indent=2))
                if len(rows) == len(samples):
                    v.log({"finished":len(reports)})
                    return
                time.sleep(5)
    finally:
        if client is not None:
            client.close()
if __name__ == "__main__":
    main()

