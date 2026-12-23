import json
from collections import Counter
from contextlib import closing
from rasterio import Affine
from rasterio.windows import Window
from rasterio.warp import transform
import compare_2023 as v
from geographic_grid_checks import geographic_grid

def main():
    baseline = json.loads((v.output/"results.json").read_text())
    geo = json.loads((v.output/"geographic_grid_checks.json").read_text())
    filled = json.loads((v.output/"oli_fill_checks.json").read_text())
    targets = {}
    for x in baseline+geo:
        if x["product"].startswith("LE07") and x.get("pixel",{}).get("bands",{}).get("SR_CLOUD_QA",{}).get("status")=="mismatch":
            targets[x["product"]] = False
    targets.update({x["product"]:True for x in filled})
    mpc,io,_ = v.load_legacy(v.DEFAULT_LEGACY)
    local = {s[0]:s for group in v.sample(mpc).values() for s in group if s[0] in targets}
    conf = v.version/"config/gee_2023.json"
    active = json.loads(conf.read_text(encoding="utf-8-sig"))["active_project"]
    spec = v.config_read(conf,validation_project=active)
    reader = v.native_reader(mpc,io,v.ServiceGate(v.output/"qa_detailed_cooldown.json"))
    results = []
    with closing(v.Client((spec[0],1,spec[2],25))) as client, mpc.rasterio.Env(**{**mpc.GDAL_CONFIG,"GDAL_HTTP_MAX_RETRY":0,"GDAL_HTTP_TIMEOUT":25}):
        for product,raw,xy in local.values():
            synthetic = targets[product]
            meta = client.call("inspect",product_id=product)
            ref = v.check_grid(meta["bands"]["SR_B1"])
            if synthetic:
                x,y = Affine(*ref["transform"])*(5.5,5.5)
                xs,ys = transform(ref["crs"],"EPSG:4326",[x],[y])
                xy = xs[0],ys[0]
            row,col = v.center(ref,xy)
            window = [row-1,col-1,3,3]
            cells = [[r,c] for r in range(row-1,row+2) for c in range(col-1,col+2)]
            _,assets = mpc.scene_metadata(mpc.Item.from_dict(raw))
            bands = ["QA_PIXEL","QA_RADSAT","SR_B1"] + (["SR_CLOUD_QA"] if not synthetic else [])
            later = {}
            for band in bands:
                gee_grid = v.check_grid(meta["bands"][band])
                if not geographic_grid(gee_grid, ref):
                    raise ValueError("GEE band grid changed")
                def read(source):
                    grid = reader.grid(source, assets[band],band)
                    native = v.normalized_grid(grid)
                    if not geographic_grid(native, gee_grid) or v.center(native, xy) != (row,col):
                        raise ValueError("Different pixel locations")
                    w = Window(col-1,row-1,3,3)
                    data = source.read(1,window=w,masked=False)
                    mask = source.read_masks(1,window=w)
                    return {"nodata":source.nodata,"flags":[f.name for f in source.mask_flag_enums[0]],
                            "keep_qa_zero":grid.keep_qa_zero,"raw":data.ravel().tolist(),"mask":mask.ravel().tolist()}
                later[band] = (gee_grid,reader.run_operation(assets[band],band,read))
            gee = {}
            if synthetic:
                gee.update(v.read_gee(client,meta,product,bands,ref,cells,window))
            else:
                for band in bands:
                    gee.update(v.read_gee(client,meta,product,[band],later[band][0],cells,window))
            observations = {}
            for band,(_,test) in later.items():
                counts = Counter()
                for (r,c),raw_value,gdal_mask in zip(cells,test["raw"],test["mask"]):
                    production = raw_value if gdal_mask or test["keep_qa_zero"] else None
                    counts[(raw_value,gdal_mask,production,gee[band][r,c])] += 1
                observations[band] = {k:test[k] for k in ("nodata","flags","keep_qa_zero")}
                observations[band]["states"] = [[*k,count] for k,count in counts.items()]
            answer = dict(product=product,synthetic=synthetic,bands=observations)
            results.append(answer)
            v.log(answer)
            (v.output/"qa_detailed_checks.json").write_text(json.dumps(results,indent=2))
    v.log({"finished":len(results)})

if __name__ == "__main__":
    main()

