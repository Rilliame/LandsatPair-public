"""Persistent read-only MPC subprocess. Never writes the graph or pixel shards."""
import json,sys,runpy
from collections import Counter,defaultdict
from pathlib import Path
from types import SimpleNamespace
from contextlib import redirect_stdout

HERE=Path(__file__).resolve().parent
# Keep protocol stdout separate from imported libraries' diagnostics.
wire=sys.stdout
def send(value):
    wire.write(json.dumps(value,ensure_ascii=True,allow_nan=False,separators=(",",":"))+"\n");wire.flush()

def main():
    with redirect_stdout(sys.stderr):
        runpy.run_path(str(HERE/"landsat_mpc_v432_complete.py"),run_name="mpc_reader_worker")
        import landsat_mpc_pipeline as mpc
        from landsat_mpc_scene_reuse import pack_grid,unpack_grid
        from reliability_v41 import CheckpointRaster
        mpc.load_backend()
        args=SimpleNamespace(**json.loads(sys.argv[1]))
        reader=CheckpointRaster(args)
    def pack(grid):return pack_grid(grid) if grid is not None else None
    def unpack(grid):return unpack_grid(grid) if grid is not None else None
    send({"ready":True})
    try:
        for line in sys.stdin:
            request=json.loads(line);rid=request["request_id"]
            try:
                with redirect_stdout(sys.stderr):
                    if request["op"]=="close":return
                    if request["op"]=="grid":
                        result={"grid":pack(reader.get_grid(request["href"]))}
                    elif request["op"]=="band":
                        band=request["band"];delta=defaultdict(dict);metrics=Counter()
                        def checkpoint(grid,b,raw):
                            send({"request_id":rid,"event":"block","grid":pack(grid),"band":b,
                                  "rows":[[r,c,v[b]] for (r,c),v in raw.items()]})
                        with mpc.rasterio.Env(**{**mpc.GDAL_CONFIG,"GDAL_HTTP_MAX_RETRY":"0",
                            "GDAL_HTTP_TIMEOUT":str(args.http_timeout),"GDAL_HTTP_CONNECTTIMEOUT":str(args.connect_timeout)}),reader.checkpoint(checkpoint):
                            grid,error=reader.band(request["href"],band,unpack(request["grid"]),
                                unpack(request["reference"]),[tuple(x) for x in request["cells"]],delta,metrics)
                        result={"grid":pack(grid),"error":error,"metrics":dict(metrics),
                                "rows":[[r,c,v[band]] for (r,c),v in delta.items() if band in v]}
                    else:raise ValueError("Unknown MPC operation")
                send({"request_id":rid,"ok":True,"result":result})
            except Exception as e:
                # No signed asset URLs or credentials in diagnostics.
                send({"request_id":rid,"ok":False,"error_type":type(e).__name__})
    finally:reader.close()

if __name__=="__main__":main()
