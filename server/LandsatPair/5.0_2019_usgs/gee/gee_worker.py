"""GEE direct local-response worker. Run under the isolated Earth Engine venv.

No Google Drive/Cloud Storage exports. No credentials in IPC or logs.
No database writes in this process. One initialized project per worker.
"""
import argparse
import json
import math
import re
import sys

PRODUCT = re.compile(r"^(LT04|LT05|LE07|LC08|LC09)_(L2SP|L2SR)_(\d{6})_(\d{8})_(\d{8})_02_(T1|T2)$")
BAND = re.compile(r"^(?:SR_B[1-7]|ST_B(?:6|10)|QA_PIXEL|QA_RADSAT|SR_CLOUD_QA|SR_QA_AEROSOL|SR_ATMOS_OPACITY|ST_QA)$")
MAX_SIDE = 128
MAX_CELLS = MAX_SIDE ** 2

# Each band must also pass the scene's live MPC sample check before use.
# Keep Landsat 5 SR_CLOUD_QA on MPC because provider validity masks can differ.
_LANDSAT_OLI_BANDS = frozenset({
    "SR_B1", "SR_B2", "SR_B3", "SR_B4", "SR_B5", "SR_B6", "SR_B7", "ST_B10",
    "QA_PIXEL", "QA_RADSAT", "SR_QA_AEROSOL", "ST_QA",
})
BATCH_BANDS_BY_MISSION = {
    "LT05": frozenset({
        "SR_B1", "SR_B2", "SR_B3", "SR_B4", "SR_B5", "SR_B7", "ST_B6",
        "QA_PIXEL", "QA_RADSAT", "SR_ATMOS_OPACITY", "ST_QA",
    }),
    "LE07": frozenset({
        "SR_B1", "SR_B2", "SR_B3", "SR_B4", "SR_B5", "SR_B7", "ST_B6",
        "QA_PIXEL", "QA_RADSAT", "SR_CLOUD_QA", "SR_ATMOS_OPACITY", "ST_QA",
    }),
    "LC08": _LANDSAT_OLI_BANDS,
    "LC09": _LANDSAT_OLI_BANDS,
}


def batch_bands(product):
    match = PRODUCT.fullmatch(product)
    return BATCH_BANDS_BY_MISSION.get(match[1], frozenset()) if match else frozenset()

def asset_id(product):
    m = PRODUCT.fullmatch(product)
    if not m:
        raise ValueError("Unsupported Collection 2 Level 2 product identity")
    mission, level, pathrow, date, generation, tier = m.groups()
    return f"LANDSAT/{mission}/C02/{tier}_L2/{mission}_{pathrow}_{date}"

def checked_window(window, grid):
    if not isinstance(window, list) or len(window)!=4 or any(type(v) is not int for v in window):
        raise ValueError("Expected [row, col, height, width]")
    r,c,h,w=window
    if r<0 or c<0 or not 1<=h<=MAX_SIDE or not 1<=w<=MAX_SIDE or r+h>grid["height"] or c+w>grid["width"]:
        raise ValueError("Window exceeds native image bounds or safety limits")
    a,b,x,d,e,y=grid["transform"]
    return {"dimensions":{"width":w,"height":h},"crsCode":grid["crs"],
            "affineTransform":{"scaleX":a,"shearX":b,"translateX":x+a*c+b*r,
                               "shearY":d,"scaleY":e,"translateY":y+d*c+e*r}}

def check_grid(band_info):
    transform=band_info.get("crs_transform")
    dimensions=band_info.get("dimensions")
    crs=band_info.get("crs")
    origin=band_info.get("origin",[0,0])
    if origin!=[0,0]:
        raise ValueError("Nonzero GEE band origin needs explicit reconciliation")
    if (not isinstance(crs,str) or not crs or not isinstance(transform,list) or len(transform)!=6
            or not all(type(v) in (int,float) and math.isfinite(v) for v in transform)
            or not isinstance(dimensions,list) or len(dimensions)!=2
            or not all(type(v) is int and v>0 for v in dimensions)):
        raise ValueError("GEE native grid metadata incomplete")
    if transform[0]*transform[4]-transform[1]*transform[3]==0:
        raise ValueError("Singular native grid")
    return {"crs":crs,"transform":transform,"width":dimensions[0],"height":dimensions[1]}

def decode_pixels(array,window,cells):
    """Retain only requested cells; no scale/offset application or masked-zero guess."""
    r,c,h,w=window
    if array.shape!=(h,w) or not array.dtype.names or set(array.dtype.names)!={"dn","valid"}:
        raise ValueError("Unexpected GEE response shape/bands")
    return decode_values(array["dn"],array["valid"],window,cells)


def decode_values(raw,mask,window,cells):
    r,c,h,w=window
    if raw.dtype.kind not in "iu" or mask.dtype.kind not in "iufb":
        raise ValueError("Unexpected GEE raw DN or mask dtype")
    result=[]
    seen=set()
    if len(cells)>MAX_CELLS:
        raise ValueError("Too many requested cells")
    for cell in cells:
        if not isinstance(cell,list) or len(cell)!=2 or any(type(v) is not int for v in cell):
            raise ValueError("Invalid requested pixel")
        row,col=cell
        if not r<=row<r+h or not c<=col<c+w or (row,col) in seen:
            raise ValueError("Pixel outside window or duplicate pixel")
        seen.add((row,col))
        valid=mask[row-r,col-c].item()
        if valid not in (0,1):
            raise ValueError("Non-binary GEE mask; do not merge")
        value=int(raw[row-r,col-c]) if valid else None
        result.append([row,col,value])
    return result

class EarthEngine:
    def __init__(self,project,endpoint,timeout):
        import ee
        self.ee=ee
        self.project=project
        ee.Initialize(project=project,url=endpoint)
        ee.data.setDeadline(timeout*1000)
        self.images={}
    def lookup_products(self, products):
        if (not isinstance(products, list) or not 1 <= len(products) <= 128
                or any(not isinstance(product, str) or not PRODUCT.fullmatch(product) for product in products)):
            raise ValueError("Invalid Landsat product lookup batch")
        assets = {asset_id(product) for product in products}
        collections = {asset.rsplit("/", 1)[0] for asset in assets}
        if len(collections) != 1:
            raise ValueError("Product lookup must use one Landsat collection")
        collection, = collections
        indexes = sorted(asset.rsplit("/", 1)[1] for asset in assets)
        found = self.ee.ImageCollection(collection).filter(self.ee.Filter.inList("system:index", indexes))
        products_found = found.aggregate_array("LANDSAT_PRODUCT_ID").getInfo()
        if not isinstance(products_found, list):
            raise ValueError("Invalid Landsat collection metadata")
        result = dict.fromkeys(assets)
        for product in products_found:
            asset = asset_id(product)
            if asset not in result or result[asset] not in (None, product):
                raise ValueError("Ambiguous Landsat product metadata")
            result[asset] = product
        return result

    def lookup_metadata(self, products):
        if not isinstance(products, list) or not 1 <= len(products) <= 128:
            raise ValueError("Invalid lookup size")
        assets = {asset_id(p) for p in products}
        collection, = {asset.rsplit("/", 1)[0] for asset in assets}
        indexes = sorted(asset.rsplit("/", 1)[1] for asset in assets)
        ee = self.ee
        found = ee.ImageCollection(collection).filter(ee.Filter.inList("system:index", indexes))

        def metadata(image):
            return ee.Feature(image.geometry(), {
                "product": image.get("LANDSAT_PRODUCT_ID"),
                "physical": image.get("LANDSAT_SCENE_ID"),
                "instant": image.get("system:time_start"),
                "software": image.get("PROCESSING_SOFTWARE_VERSION"),
                "bands": image.bandNames(),
            })

        features = ee.FeatureCollection(found.map(metadata)).getInfo()["features"]
        result = dict.fromkeys(assets)
        for feature in features:
            props = feature["properties"]
            asset = asset_id(props["product"])
            if asset not in result or result[asset] is not None:
                raise ValueError("Ambiguous GEE version lookup")
            result[asset] = dict(props, geometry=feature["geometry"])
        return result

    def inspect(self,product):
        asset=asset_id(product)
        if product not in self.images:
            image=self.ee.Image(asset)
            info=image.getInfo()
            props=info.get("properties",{})
            if props.get("LANDSAT_PRODUCT_ID")!=product:
                raise ValueError("LANDSAT_PRODUCT_ID does not exactly match selected product")
            if not isinstance(info.get("bands"),list):
                raise ValueError("Missing GEE band inventory")
            bands={b["id"]:b for b in info["bands"]}
            version=info.get("version",props.get("system:version"))
            # Some API responses encode system:version as a JSON float.
            if type(version) is float and 0 < version < 2**53 and version.is_integer():
                version = int(version)
            if type(version) is not int or version <= 0:
                raise ValueError("GEE asset version cannot be pinned")
            image=self.ee.Image(asset,version=version)
            if len(self.images)>=8:self.images.clear()
            self.images[product]=(image,{"asset_id":asset,"product_id":product,"bands":bands,
                "processing_level":props.get("PROCESSING_LEVEL"),"generation_date":props.get("DATE_PRODUCT_GENERATED"),
                "system_version":version})
        return self.images[product]
    def read(self,request):
        product=request["product_id"];band=request["band"]
        if not BAND.fullmatch(band):
            raise ValueError("Unsupported raw band")
        image,meta=self.inspect(product)
        if band not in meta["bands"]:raise ValueError("GEE band not available")
        grid=check_grid(meta["bands"][band])
        expected=request["grid"]
        # The caller must supply the exact normalized native GEE CRS string after
        # independently comparing it with the MPC CRS using rasterio.
        if grid!=expected:raise ValueError("Native band grid mismatch")
        window=request["window"]
        target=checked_window(window,grid)
        source=image.select(band)
        # Preserve explicit mask independently of raw value; masked zero is not QA=0.
        expr=source.unmask(0,False).rename("dn").addBands(source.mask().unmask(0,False).rename("valid"))
        array=self.ee.data.computePixels({"expression":expr,"fileFormat":"NUMPY_NDARRAY",
            "grid":target,"bandIds":["dn","valid"]})
        return {"asset_id":meta["asset_id"],"product_id":product,"band":band,"grid":grid,
                "system_version":meta["system_version"],"rows":decode_pixels(array,window,request["cells"])}

    def read_batch(self, request):
        product = request["product_id"]
        bands = request["bands"]
        allowed = batch_bands(product)
        if (not isinstance(bands, list) or not bands
                or any(type(band) is not str or band not in allowed for band in bands)
                or len(set(bands)) != len(bands)):
            raise ValueError("Unsupported batch bands or platform")
        image, meta = self.inspect(product)
        if request["system_version"] != meta["system_version"]:
            raise ValueError("GEE batch asset version changed")
        grid = request["grid"]
        for band in bands:
            if band not in meta["bands"] or grid != check_grid(meta["bands"][band]):
                raise ValueError("GEE batch native grids are not identical")
        window = request["window"]
        target = checked_window(window, grid)
        expression = None
        names = []
        for i, band in enumerate(bands):
            source = image.select(band)
            dn, valid = f"dn{i}", f"valid{i}"
            pair = source.unmask(0, False).rename(dn).addBands(
                source.mask().unmask(0, False).rename(valid)
            )
            expression = pair if expression is None else expression.addBands(pair)
            names.extend((dn, valid))
        data = self.ee.data.computePixels({
            "expression": expression, "fileFormat": "NUMPY_NDARRAY",
            "grid": target, "bandIds": names,
        })
        if data.shape != tuple(window[2:]) or set(data.dtype.names or ()) != set(names):
            raise ValueError("Unexpected GEE batch shape or fields")
        rows = {
            band: decode_values(data[names[2*i]], data[names[2*i+1]], window, request["cells"])
            for i, band in enumerate(bands)
        }
        return {
            "asset_id": meta["asset_id"], "product_id": product, "grid": grid,
            "system_version": meta["system_version"], "window": window, "bands": rows,
        }


def classify(error):
    if isinstance(error,ValueError):return "identity_or_data_validation"
    status=getattr(getattr(error,"resp",None),"status",None)
    status=status or getattr(error,"code",None)
    try:status=int(status)
    except (TypeError,ValueError):status=None
    name=type(error).__name__.lower()
    # Inspect internally, never emit upstream text, which may include signed URLs.
    msg=str(error).lower()
    if status==429 or "quota" in msg or "resource exhausted" in msg or "rate limit" in msg:return "quota"
    if status==401 or "credential" in name or "authentication" in msg or "refresherror" in name:return "authentication"
    if status==403 or "permission denied" in msg:return "permission"
    if status==404 or "not found" in msg or "does not exist" in msg:return "asset_missing"
    if status in (408,500,502,503,504) or "timeout" in name or "connection" in name:return "network"
    return "worker_error"

def serve(service):
    for line in sys.stdin:
        request=None
        try:
            request=json.loads(line)
            rid=request["request_id"]
            op=request["op"]
            if op=="close":return
            if op=="inspect":value=service.inspect(request["product_id"])[1]
            elif op=="read":value=service.read(request)
            elif op=="read_batch":value=service.read_batch(request)
            elif op=="lookup_metadata":value=service.lookup_metadata(request["products"])
            elif op=="lookup_products":value=service.lookup_products(request["products"])
            else:raise ValueError("Unknown operation")
            response={"request_id":rid,"ok":True,"result":value}
        except Exception as error:
            # Do not return exception text: upstream HTTP errors can include credentials.
            response={"request_id":request.get("request_id") if isinstance(locals().get("request"),dict) else None,
                      "ok":False,"category":classify(error),"error_type":type(error).__name__,
                      "validation_error":str(error) if type(error) is ValueError else None}
        print(json.dumps(response,ensure_ascii=True,allow_nan=False,separators=(",",":")),flush=True)

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--project",required=True)
    parser.add_argument("--endpoint",choices=("standard","highvolume"),default="highvolume")
    parser.add_argument("--timeout",type=int,default=90)
    args=parser.parse_args()
    if not 1<=args.timeout<=600:parser.error("Invalid timeout")
    url="https://earthengine-highvolume.googleapis.com" if args.endpoint=="highvolume" else "https://earthengine.googleapis.com"
    try:
        service=EarthEngine(args.project,url,args.timeout)
    except Exception as error:
        print(json.dumps({"ready":False,"category":classify(error),"error_type":type(error).__name__}),flush=True)
        return 2
    print(json.dumps({"ready":True}),flush=True)
    serve(service)
    return 0

if __name__=="__main__":raise SystemExit(main())
