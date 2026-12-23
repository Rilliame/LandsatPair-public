"""Allocate validated native-band work to Earth Engine projects."""
import re
from collections import defaultdict
from contextlib import closing, contextmanager
from dataclasses import dataclass
from threading import Lock
from time import monotonic

from core import digest, open_read, read_json
from gee.gee_local import Client, PYTHON, WorkerError, digest as json_digest, equivalent_grid, verify_job, windows
from gee.gee_worker import BAND, BATCH_BANDS_BY_MISSION, PRODUCT, asset_id, check_grid

HASH = re.compile(r"^[0-9a-f]{64}$")
PROJECT = re.compile(r"^[a-z][a-z0-9-]{4,62}[a-z0-9]$")
PAUSE = {"authentication", "permission", "quota", "initialization"}
NETWORK_COOLDOWN_SECONDS = 45
MAX_NETWORK_COOLDOWN_SECONDS = 300


class GeeReadError(Exception):
    def __init__(self, code):
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class Approval:
    scene_key: str
    product: str
    project: str
    version: int
    bands: dict
    reference: str


@dataclass(frozen=True)
class BatchCandidate:
    scene_key: str
    product: str
    project: str


def normalized_grid(grid):
    return {
        "crs": grid.crs.to_string(), "transform": list(grid.transform)[:6],
        "width": grid.width, "height": grid.height,
    }


def resolve(base, value):
    return (base / value).resolve()


class GeePool:
    def __init__(self, projects=None, approvals=None, python=PYTHON, client_factory=Client, *,
                 batch=False, batch_missions=("LT05",)):
        self.projects = projects or {}
        self.approvals = approvals or {}
        self.python = python
        self.client_factory = client_factory
        self.batch = batch
        self.batch_missions = frozenset(batch_missions)
        self.idle = defaultdict(list)
        self.paused = set()
        self.cooldowns = {}
        self.probing = set()
        self.lock = Lock()

    @property
    def capacity(self):
        eligible = self.projects if self.batch else {project for choices in self.approvals.values() for project in choices}
        return sum(spec[1] for name, spec in self.projects.items() if name in eligible)

    def choose(self, key, product, allocated):
        choices = self.approvals.get(key, {})
        batchable = (self.batch and product.partition("_")[0] in self.batch_missions
                     and PRODUCT.fullmatch(product))
        with self.lock:
            for project, spec in self.projects.items():
                if self._unavailable(project) or allocated[project] >= spec[1]:
                    continue
                # During recovery, dispatch one scene while allowing MPC to keep working.
                if project in self.cooldowns and allocated[project]:
                    continue
                if batchable:
                    return BatchCandidate(key, product, project)
                a = choices.get(project)
                if a and a.product == product:
                    return a
        return None

    def _unavailable(self, project):
        if project in self.paused or project in self.probing:
            return True
        cooldown = self.cooldowns.get(project)
        return cooldown is not None and monotonic() < cooldown[0]

    def is_paused(self, project):
        with self.lock:
            return self._unavailable(project)

    @contextmanager
    def request(self, project, *, pixel_read):
        with self.lock:
            if self._unavailable(project):
                raise GeeReadError("project_paused")
            probing = project in self.cooldowns
            if probing:
                self.probing.add(project)

        succeeded = False
        try:
            yield
            succeeded = True
        except (WorkerError, OSError) as exc:
            category = getattr(exc, "category", "initialization")
            if category in ("network", "worker_error"):
                self.cool_down(project, probing)
            elif category in PAUSE:
                self.pause(project)
            raise
        finally:
            if probing:
                with self.lock:
                    self.probing.discard(project)
                    if succeeded and pixel_read and self.cooldowns.pop(project, None) is not None:
                        print(f"GEE network recovered project={project}", flush=True)

    def cool_down(self, project, probing):
        with self.lock:
            previous = self.cooldowns.get(project)
            # Several in-flight workers can report the same outage.
            if project in self.paused or (previous is not None and not probing):
                return
            delay = NETWORK_COOLDOWN_SECONDS if previous is None else min(
                previous[1] * 2, MAX_NETWORK_COOLDOWN_SECONDS,
            )
            self.cooldowns[project] = (monotonic() + delay, delay)
            print(f"GEE network cooldown project={project} seconds={delay}", flush=True)

    def acquire(self, project):
        with self.lock:
            if self.idle[project]:
                return self.idle[project].pop()
        return self.client_factory(self.projects[project], python=self.python)

    def release(self, project, client):
        with self.lock:
            self.idle[project].append(client)

    def pause(self, project):
        with self.lock:
            self.paused.add(project)
            self.cooldowns.pop(project, None)

    def close(self):
        for clients in self.idle.values():
            for client in clients:
                client.close()
        self.idle.clear()


def load_pool(path, *, independent=False):
    if path is None:
        return GeePool()
    path = path.resolve()
    raw = read_json(path)
    if type(raw.get("enabled")) is not bool:
        raise ValueError("GEE config requires enabled=true or false")
    if not raw["enabled"]:
        return GeePool()
    if not isinstance(raw.get("projects"), list):
        raise ValueError("GEE config needs a projects list")
    projects = {}
    seen = set()
    for spec in raw["projects"]:
        project, workers = spec["project_id"], spec["workers"]
        endpoint, timeout = spec.get("endpoint", "highvolume"), spec.get("timeout_seconds", 90)
        enabled = spec.get("enabled", True)
        if (not isinstance(project, str) or not PROJECT.fullmatch(project)
                or project in seen or type(workers) is not int or not 1 <= workers <= 32
                or endpoint not in ("standard", "highvolume") or type(timeout) is not int
                or not 1 <= timeout <= 600 or type(enabled) is not bool):
            raise ValueError("Invalid or duplicate GEE project configuration")
        seen.add(project)
        if enabled:
            projects[project] = (project, workers, endpoint, timeout)
    if sum(spec[1] for spec in projects.values()) > 64:
        raise ValueError("At most 64 GEE worker slots are supported")
    approvals = {} if independent else load_approvals(resolve(path.parent, raw["approvals"]), projects)
    python = resolve(path.parent, raw["python"]) if raw.get("python") else PYTHON
    routing = raw.get("routing", "approved")
    if routing not in ("approved", "same_product_batch"):
        raise ValueError("Invalid GEE production routing mode")
    batch_missions = raw.get("batch_missions", ["LT05"])
    if (not isinstance(batch_missions, list) or not batch_missions
            or any(type(mission) is not str or mission not in BATCH_BANDS_BY_MISSION
                   for mission in batch_missions)
            or len(set(batch_missions)) != len(batch_missions)):
        raise ValueError("Invalid or duplicate GEE batch mission")
    return GeePool(projects, approvals, python, batch=routing == "same_product_batch",
                   batch_missions=batch_missions)


def load_approvals(path, projects):
    raw = read_json(path)
    if raw.get("schema") != 1 or not isinstance(raw.get("approvals"), list):
        raise ValueError("Invalid GEE approval document")
    by_scene = defaultdict(dict)
    verified_files = {}
    for entry in raw["approvals"]:
        if entry.get("approved") is not True:
            continue
        scene, project, product = entry["scene_key"], entry["project_id"], entry["product_id"]
        if project not in projects:
            continue
        version = entry["system_version"]
        reference = entry["approval_reference"]
        if (not HASH.fullmatch(scene) or project in by_scene[scene] or not reference
                or type(version) is not int or version <= 0 or not entry["bands"]):
            raise ValueError("Invalid or duplicate GEE scene approval")
        asset_id(product)
        bands = {}
        for band, proof in entry["bands"].items():
            if not BAND.fullmatch(band) or proof.get("mask_equivalent") is not True:
                raise ValueError("GEE band approval requires native mask equivalence")
            file = resolve(path.parent, proof["evidence_file"])
            if file not in verified_files:
                with closing(open_read(file, frozen=True)) as db:
                    if (db.execute("PRAGMA application_id").fetchone()[0] != 0x47454543
                            or db.execute("PRAGMA quick_check").fetchall() != [("ok",)]):
                        raise ValueError("Wrong GEE evidence database")
                verified_files[file] = digest(file)
            if verified_files[file] != proof["evidence_sha256"]:
                raise ValueError("GEE evidence checksum differs")
            bands[band] = read_band_proof(file, proof["job_sha256"], scene, project, product, version, band)
            bands[band]["evidence_sha256"] = verified_files[file]
        by_scene[scene][project] = Approval(scene, product, project, version, bands, reference)
    return by_scene


def read_band_proof(path, job_id, scene, project, product, version, band):
    import json

    with closing(open_read(path, frozen=True)) as db:
        entry = db.execute("SELECT job,report FROM checks WHERE job_id=?", (job_id,)).fetchone()
        if entry is None:
            raise ValueError("Missing per-band GEE validation result")
        job, report = map(json.loads, entry)
        rows = db.execute(
            "SELECT row,col,expected,actual FROM values_check WHERE job_id=? ORDER BY row,col", (job_id,),
        ).fetchall()
    expected = verify_job(job)
    if (
        json_digest(job) != job_id or job.get("scene_key") != scene or job["product_id"] != product
        or job["band"] != band or not isinstance(job.get("native_grid"), list) or len(job["native_grid"]) != 6
        or report.get("job_sha256") != job_id or report.get("status") != "sample_equal"
        or report.get("mismatches") != 0 or report.get("sample_cells") != len(rows)
        or report.get("project_id") != project or report.get("asset_id") != asset_id(product)
        or report.get("product_id") != product or report.get("system_version") != version
        or report.get("band") != band or not equivalent_grid(job["mpc_grid"], report["grid"])
        or expected != {(r, c): e for r, c, e, _ in rows} or any(e != a for _, _, e, a in rows)
    ):
        raise ValueError("GEE evidence does not establish identical sampled product values and grid")
    return {"job_sha256": job_id, "grid": job["mpc_grid"], "native_grid": job["native_grid"]}


class GeeScene:
    def __init__(self, pool, approval):
        self.pool = pool
        self.approval = approval
        self.client = None
        self.metadata = None
        self.disabled = False
        self.failed_bands = set()

    def eligible(self, band):
        return (
            not self.disabled and band in self.approval.bands and band not in self.failed_bands
            and not self.pool.is_paused(self.approval.project)
        )

    def grid_for(self, band, reuse):
        data = self.approval.bands[band]
        grid = reuse.unpack_grid(data["native_grid"])
        if not equivalent_grid(normalized_grid(grid), data["grid"]):
            raise GeeReadError("native_grid_evidence_mismatch")
        return grid

    def cells_for(self, band, grid, cells):
        a = self.approval
        try:
            with self.pool.request(a.project, pixel_read=True):
                return self._read(a, band, grid, cells)
        except (WorkerError, OSError) as exc:
            self.discard()
            category = getattr(exc, "category", "initialization")
            known = PAUSE | {"network", "asset_missing", "identity_or_data_validation"}
            raise GeeReadError(category if category in known else "worker_error") from None
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            raise GeeReadError("invalid_provider_response") from exc

    def _read(self, a, band, grid, cells):
        if self.client is None:
            self.client = self.pool.acquire(a.project)
        if self.metadata is None:
            self.metadata = self.client.call("inspect", product_id=a.product)
        remote = self.metadata
        if (remote["product_id"] != a.product or remote["asset_id"] != asset_id(a.product)
                or remote["system_version"] != a.version):
            self.disabled = True
            raise GeeReadError("product_or_version_mismatch")
        live_grid = check_grid(remote["bands"][band])
        if not equivalent_grid(normalized_grid(grid), live_grid) or not equivalent_grid(a.bands[band]["grid"], live_grid):
            raise GeeReadError("native_grid_mismatch")
        done = []
        for window, coordinates in windows(sorted(cells)):
            result = self.client.call(
                "read", product_id=a.product, band=band, grid=live_grid,
                window=window, cells=coordinates,
            )
            if (result["asset_id"] != remote["asset_id"] or result["product_id"] != a.product
                    or result["band"] != band or result["grid"] != live_grid
                    or result["system_version"] != a.version):
                raise GeeReadError("read_identity_mismatch")
            rows = {}
            for row, col, value in result["rows"]:
                if (type(row) is not int or type(col) is not int or (row, col) in rows
                        or value is not None and type(value) is not int):
                    raise GeeReadError("invalid_native_values")
                rows[row, col] = value
            if set(rows) != {tuple(c) for c in coordinates}:
                raise GeeReadError("missing_or_extra_pixels")
            done.extend((r, c, v, "nodata" if v is None else "read") for (r, c), v in rows.items())
        return done

    def evidence(self, band):
        a = self.approval
        b = a.bands[band]
        return {
            "backend": "gee", "product": a.product, "project": a.project,
            "asset_id": asset_id(a.product), "system_version": a.version,
            "validation_job": b["job_sha256"], "evidence_sha256": b["evidence_sha256"],
            "approval_reference": a.reference, "grid": b["grid"],
        }

    def discard(self):
        if self.client is not None:
            self.client.close()
            self.client = None

    def close(self):
        if self.client is not None:
            self.pool.release(self.approval.project, self.client)
            self.client = None

