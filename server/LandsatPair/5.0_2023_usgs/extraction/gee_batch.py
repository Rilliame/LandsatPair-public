"""Batch native Landsat reads with a per-band MPC sample gate."""
from collections import defaultdict

from gee_backend import GeeReadError, normalized_grid
from gee.gee_local import WorkerError, digest, equivalent_grid
from gee.gee_worker import MAX_SIDE, asset_id, batch_bands, check_grid


class BatchGeeScene:
    def __init__(self, pool, candidate):
        self.pool = pool
        self.approval = candidate
        self.allowed_bands = batch_bands(candidate.product)
        self.client = None
        self.metadata = None
        self.live_grids = {}
        self.grid_bands = {}
        self.coordinates = defaultdict(list)
        self.tiles = {}
        self.proofs = {}
        self.disabled = False
        self.failed_bands = set()

    def register_cells(self, cells):
        for row, col in sorted(cells):
            self.coordinates[row // MAX_SIDE, col // MAX_SIDE].append([row, col])

    def eligible(self, band):
        return (not self.disabled and not self.pool.is_paused(self.approval.project)
                and band in self.allowed_bands and band not in self.failed_bands)

    def grid_for(self, band, reuse):
        # Keep using the catalog product's authoritative MPC or historical grid.
        return None

    def qualified(self, band):
        return band in self.proofs

    def _call(self, op, **payload):
        project = self.approval.project
        try:
            with self.pool.request(project, pixel_read=(op == "read_batch")):
                # Retry one isolated worker failure without pausing the other slots.
                # Replay the exact same product, version, grid and pixel window.
                for attempt in range(2):
                    try:
                        if self.client is None:
                            self.client = self.pool.acquire(project)
                        return self.client.call(op, product_id=self.approval.product, **payload)
                    except WorkerError as exc:
                        if exc.category != "worker_error":
                            raise
                        print(f"GEE worker_error op={op} product={self.approval.product} "
                              f"attempt={attempt + 1} type={getattr(exc, 'error_type', 'unknown')}", flush=True)
                        if attempt:
                            raise
                        if self.client is not None:
                            self.client.close()
                            self.client = None
        except (WorkerError, OSError) as exc:
            if self.client is not None:
                self.client.close()
                self.client = None
            self.disabled = True
            category = getattr(exc, "category", "initialization")
            raise GeeReadError(category) from None

    def _inspect(self):
        if self.metadata is None:
            meta = self._call("inspect")
            product = self.approval.product
            if (meta["product_id"] != product or meta["asset_id"] != asset_id(product)
                    or type(meta["system_version"]) is not int or meta["system_version"] <= 0):
                self.disabled = True
                raise GeeReadError("product_or_version_mismatch")
            grouped = defaultdict(list)
            for band in sorted(self.allowed_bands.intersection(meta["bands"])):
                try:
                    grid = check_grid(meta["bands"][band])
                except (ValueError, TypeError, KeyError):
                    continue
                key = (grid["crs"], tuple(grid["transform"]), grid["width"], grid["height"])
                self.live_grids[band] = (key, grid)
                grouped[key].append(band)
            self.grid_bands = grouped
            self.metadata = meta

    def _tile(self, grid_key, grid, tile):
        key = grid_key, tile
        if key in self.tiles:
            return self.tiles[key]
        # Read only selected scene cells, grouping all co-registered bands in one window.
        cells = [[r, c] for r, c in self.coordinates[tile]
                 if 0 <= r < grid["height"] and 0 <= c < grid["width"]]
        top = min(r for r, c in cells)
        left = min(c for r, c in cells)
        window = [top, left, max(r for r, c in cells)-top+1, max(c for r, c in cells)-left+1]
        bands = self.grid_bands[grid_key]
        result = self._call("read_batch", system_version=self.metadata["system_version"],
                            bands=bands, grid=grid, window=window, cells=cells)
        if (result["product_id"] != self.approval.product or result["asset_id"] != self.metadata["asset_id"]
                or result["system_version"] != self.metadata["system_version"]
                or result["grid"] != grid or result["window"] != window
                or set(result["bands"]) != set(bands)):
            raise GeeReadError("batch_response_identity_mismatch")
        wanted = {tuple(cell) for cell in cells}
        decoded = {}
        for band in bands:
            rows = {}
            for row, col, value in result["bands"][band]:
                if (type(row) is not int or type(col) is not int or (row, col) in rows
                        or value is not None and type(value) is not int):
                    raise GeeReadError("invalid_batch_native_values")
                rows[row, col] = value
            if set(rows) != wanted:
                raise GeeReadError("missing_or_extra_batch_pixels")
            decoded[band] = rows
        self.tiles[key] = decoded
        return decoded

    def _read(self, band, grid, cells):
        try:
            self._inspect()
            if band not in self.live_grids:
                raise GeeReadError("batch_band_or_grid_unavailable")
            key, live = self.live_grids[band]
            if not equivalent_grid(normalized_grid(grid), live):
                raise GeeReadError("native_grid_mismatch")
            out = []
            for row, col in cells:
                tile = row // MAX_SIDE, col // MAX_SIDE
                value = self._tile(key, live, tile)[band][row, col]
                out.append((row, col, value, "nodata" if value is None else "read"))
            return out
        except (ValueError, TypeError, KeyError, AttributeError) as exc:
            raise GeeReadError("invalid_batch_provider_response") from exc

    def qualify(self, band, grid, mpc_rows):
        if not mpc_rows or not any(value is not None for _, _, value, _ in mpc_rows):
            return
        ordered = sorted(mpc_rows)
        sample_size = min(9, len(ordered))
        sample = [ordered[i*len(ordered)//sample_size] for i in range(sample_size)]
        # Include a valid and a masked cell when both are present in the MPC block.
        for masked in (False, True):
            if not any((value is None) == masked for _, _, value, _ in sample):
                witness = next((row for row in ordered if (row[2] is None) == masked), None)
                if witness is not None:
                    sample.append(witness)
        actual = self._read(band, grid, [(r, c) for r, c, _, _ in sample])
        if sample != actual:
            raise GeeReadError("batch_mpc_sample_mask_or_dn_mismatch")
        job = {
            "scene_key": self.approval.scene_key, "product": self.approval.product,
            "band": band, "grid": normalized_grid(grid), "mpc_rows": sample,
        }
        evidence = {
            "backend": "gee", "proof_type": "same_product_native_grid_live_sample",
            "product": self.approval.product, "project": self.approval.project,
            "asset_id": self.metadata["asset_id"], "system_version": self.metadata["system_version"],
            "validation_job": digest(job), "grid": job["grid"], "band": band,
            "sampled_mpc_rows": sample, "sampled_gee_rows": actual,
            "approval_reference": (
                f"Landsat {int(self.approval.product[2:4])} production native-grid batch, live MPC parity"
            ),
        }
        evidence["evidence_sha256"] = digest(evidence)
        self.proofs[band] = evidence

    def cells_for(self, band, grid, cells):
        if band not in self.proofs:
            raise GeeReadError("batch_band_sample_missing")
        return self._read(band, grid, cells)

    def evidence(self, band):
        return self.proofs[band]

    def close(self):
        if self.client is not None:
            self.pool.release(self.approval.project, self.client)
            self.client = None
