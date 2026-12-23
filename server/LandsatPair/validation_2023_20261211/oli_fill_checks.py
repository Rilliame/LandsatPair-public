import json
from contextlib import closing
import compare_2023 as v
from rasterio import Affine
from rasterio.warp import transform

def main():
    picked = {"LC08_L2SP_186026_20230109_20230124_02_T2", "LC09_L2SP_203031_20230225_20230308_02_T1"}
    mpc,io,_ = v.load_legacy(v.DEFAULT_LEGACY)
    samples = {s[0]:s for key,group in v.sample(mpc).items() for s in group if s[0] in picked}
    conf = v.version/"config/gee_2023.json"
    active = json.loads(conf.read_text(encoding="utf-8-sig"))["active_project"]
    spec = v.config_read(conf,validation_project=active)
    reader = v.native_reader(mpc,io,v.ServiceGate(v.output/"fill_check_cooldown.json"))
    result = []
    with closing(v.Client((spec[0],1,spec[2],25))) as client, mpc.rasterio.Env(**{**mpc.GDAL_CONFIG,"GDAL_HTTP_MAX_RETRY":0,"GDAL_HTTP_TIMEOUT":25}):
        for product,raw,_ in samples.values():
            meta = client.call("inspect", product_id=product)
            grid = v.check_grid(meta["bands"]["SR_B1"])
            x,y = Affine(*grid["transform"])*(5.5,5.5)
            xs,ys = transform(grid["crs"],"EPSG:4326",[x],[y])
            result.append(dict(product=product,pixel=v.compare(mpc,reader,client,product,raw,(xs[0],ys[0]),meta)[0]))
            (v.output/"oli_fill_checks.json").write_text(json.dumps(result,indent=2))
    v.log({"finished":len(result)})
if __name__ == "__main__":
    main()

