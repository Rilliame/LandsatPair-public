"""Per-backend outage protection. Only the dispatcher changes circuit state."""
from collections import Counter
from time import monotonic

import requests

from core import unpacked
from gee.gee_local import WorkerError
from gee.gee_worker import check_grid
from gee_backend import PAUSE
from pixels import RemoteFailure

HARD = PAUSE - {"initialization"}
NETWORK_CODES = frozenset({
    "connection_failure", "timeout", "raster_read_failure", "invalid_sas_response",
    "service_cooldown", "http_429", "http_408", "http_500", "http_502", "http_503", "http_504",
    "gee_network", "gee_project_paused", "gee_worker_error", "gee_initialization",
})


def is_network_failure(error):
    return error.code in NETWORK_CODES


class OutageGuard:
    """Pause a failed lane and require a real read before any new claim.

    A failed probe does not create work rows or spend a scene's retry budget.
    Both circuits open together during a general network failure.
    """
    def __init__(self, pool, project, reader, mpc):
        self.pool = pool
        self.project = project
        self.reader = reader
        self.mpc = mpc
        self.deadline = {}
        self.delays = {}
        self.sample = {}

    def trip(self, lane, sample, reason, *, failed_probe=False, minimum=0):
        if lane in self.deadline and not failed_probe:
            return
        delay = min(300, self.delays.get(lane, 0) * 2 or 45)
        self.delays[lane] = delay
        self.sample[lane] = sample
        self.deadline[lane] = monotonic() + max(delay, minimum)
        print(f"network pause lane={lane} reason={reason} delay={max(delay, minimum):.0f}s "
              f"both_paused={len(self.deadline)==2}", flush=True)

    def observe(self, db, lane, row, state):
        if state == "complete":
            return
        codes = {r[0] for r in db.execute(
            "SELECT DISTINCT code FROM work WHERE scene_id=? AND code IS NOT NULL", (row[0],)
        )}
        network = sorted(codes & NETWORK_CODES)
        if not network:
            return
        if lane == "mpc":
            item = unpacked(db.execute("SELECT item FROM scene WHERE id=?", (row[0],)).fetchone()[0])
            _, assets = self.mpc.scene_metadata(self.mpc.Item.from_dict(item))
            sample = next(assets[b] for b in self.mpc.SR if b in assets)
        else:
            sample = row[3]
        self.trip(lane, sample, network[0])

    def check_gee(self):
        with self.pool.lock:
            if self.project in self.pool.paused:
                raise RuntimeError("GEE project paused: inspect authentication, permissions or quota")
            return self.pool._unavailable(self.project), self.project in self.pool.cooldowns

    def ready(self, lane, active):
        if lane == "gee":
            blocked, recovering = self.check_gee()
            if blocked or (recovering and active):
                return False
        if lane not in self.deadline:
            return True
        if active or monotonic() < self.deadline[lane]:
            return False
        sample = self.sample[lane]
        try:
            if lane == "mpc":
                self.probe_mpc(sample)
            else:
                self.probe_gee(sample)
        except (RemoteFailure, WorkerError, requests.RequestException, OSError) as exc:
            reason = getattr(exc, "category", getattr(exc, "code", type(exc).__name__))
            if reason in HARD or reason in {"http_401", "http_403"}:
                raise RuntimeError(f"Access blocked on {lane}: {reason}") from None
            self.trip(lane, sample, reason, failed_probe=True)
            return False
        del self.deadline[lane], self.delays[lane], self.sample[lane]
        print(f"network read probe succeeded lane={lane}; dispatch resumed", flush=True)
        return True

    def probe_mpc(self, href):
        url, _ = self.reader.sign(href, Counter())
        with requests.get(url, headers={"Range": "bytes=0-3"}, stream=True, timeout=(8, 12)) as response:
            if response.status_code == 404:
                # A single missing blob must not stall the whole MPC lane.
                return
            if response.status_code not in (200, 206):
                raise RemoteFailure(f"http_{response.status_code}", response.status_code)
            if next(response.iter_content(4), b"")[:2] not in (b"II", b"MM"):
                raise RemoteFailure("invalid_tiff_probe")

    def probe_gee(self, product):
        client = self.pool.acquire(self.project)
        try:
            with self.pool.request(self.project, pixel_read=True):
                meta = client.call("inspect", product_id=product)
                if meta["product_id"] != product:
                    raise ValueError("GEE probe returned an unexpected product")
                grid = check_grid(meta["bands"]["SR_B1"])
                r, c = grid["height"] // 2, grid["width"] // 2
                response = client.call("read_batch", product_id=product, bands=["SR_B1"],
                                       system_version=meta["system_version"], grid=grid,
                                       window=[r,c,1,1], cells=[[r,c]])
                if response["product_id"] != product or response["system_version"] != meta["system_version"]:
                    raise ValueError("GEE pixel probe identity mismatch")
        except BaseException:
            client.close()
            raise
        self.pool.release(self.project, client)
