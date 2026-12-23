"""Regression tests for scheduler fault isolation and bounded bookkeeping."""
import contextlib
import copy
import io
import json
from contextlib import closing, contextmanager
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
from time import monotonic
from unittest.mock import patch

from test_dispatch_v434 import (
    HERE, BackendError, EmptyCache, Wire, args, fixture, project, put_config,
)
import dispatch_v434 as dispatch
from reliability_v41 import audit_sparse


def test_faults():
    with tempfile.TemporaryDirectory(prefix="v434_scheduler_") as temp:
        root = Path(temp)
        graph = root / "graph.sqlite"
        config = root / "runtime.json"
        store = root / "sparse"
        data = fixture(graph, 4)
        keys = sorted(data)
        a = args(config)
        enabled = json.loads((HERE / "runtime_config.json").read_text(encoding="utf-8"))
        enabled["mpc"]["workers"] = 1
        disabled = copy.deepcopy(enabled)
        disabled["mpc"]["enabled"] = False
        encountered = []

        class SimulatedMPC:
            def __init__(self, spec, worker_args):
                self.callback = None

            def begin(self, key, descriptor, seconds):
                encountered.append(key)
                self.grid = data[key][1]

            def get_grid(self, href):
                return self.grid

            @contextmanager
            def checkpoint(self, callback):
                self.callback = callback
                try:
                    yield
                finally:
                    self.callback = None

            def band(self, href, band, grid, reference, remaining, delta, metrics):
                for cell in remaining:
                    delta[cell][band] = 123
                if self.callback and remaining:
                    self.callback(self.grid, band, {cell: delta[cell].copy() for cell in remaining})
                return self.grid, None

            def close(self):
                pass

        def schedule(reader=SimulatedMPC, **kwargs):
            with contextlib.redirect_stdout(io.StringIO()):
                return dispatch.schedule(graph, store, a, EmptyCache(), reader_factory=reader, **kwargs)

        put_config(config, disabled)
        report = schedule()
        assert report["invocation_finished"] and not report["finished"]
        assert report["stop_reason"] == "no_enabled_backend" and report["uncompleted_scenes"] == 4

        extract = dispatch.extract_scene

        def with_scene_limit(graph_path, output, key, descriptor, options, *rest):
            if key == keys[0]:
                options.max_scene_cells = 1
            return extract(graph_path, output, key, descriptor, options, *rest)

        class FirstPass(SimulatedMPC):
            def begin(self, key, descriptor, seconds):
                if key == keys[1]:
                    raise BackendError("network_timeout")
                super().begin(key, descriptor, seconds)

        put_config(config, enabled)
        with patch.object(dispatch, "extract_scene", with_scene_limit):
            report = schedule(FirstPass, max_scenes=3)
        assert report["stop_reason"] == "scene_limit_reached" and report["complete_scenes"] == 1
        assert not report["finished"] and report["pools"]["mpc"]["error_scene_limit"] == 1
        assert report["pools"]["mpc"]["error_network_timeout"] == 1
        with closing(sqlite3.connect(root / "dispatch.sqlite")) as db:
            assert db.execute("SELECT state,count(*) FROM attempts GROUP BY state ORDER BY state").fetchall() == [
                ("failed", 2), ("published", 1),
            ]
        a.repair_only = True
        encountered.clear()
        report = schedule()
        assert report["complete_scenes"] == 3 and not report["finished"]
        assert sorted(encountered) == keys[:2]  # Recover failed claims, leave the never-attempted scene alone.
        a.repair_only = False
        encountered.clear()
        assert schedule()["finished"] and encountered == [keys[-1]]
        assert audit_sparse(graph, store)["all_complete"]
        print("Scene-limit isolation, pre-checkpoint repair, cap status, resume and full audit passed")

        overlap = copy.deepcopy(enabled)
        overlap["gee"].update(enabled=True, canonical_write_enabled=True, projects=[
            project("test-valid-project", [keys[0]]),
            {"enabled": True, "project_id": "test-malformed-project"},
            project("test-shared-one", [keys[1]]),
            project("test-shared-two", [keys[1]]),
        ])
        put_config(config, overlap)
        parsed = dispatch.load_config(config)
        assert parsed["mpc"]["enabled"] and parsed["gee"]["enabled"]
        assert [p["project_id"] for p in parsed["gee"]["projects"]] == ["test-valid-project"]
        assert len(parsed["configuration_errors"]["gee_projects"]) == 3
        print("Invalid and conflicting GEE projects isolated from an independent valid project")

        # Use the production watchdog through schedule(), in a process we can safely let it exit.
        put_config(config, enabled)
        child_store = root / "watchdog"
        child_store.mkdir()
        script = """
import sys, time
from pathlib import Path
from test_dispatch_v434 import args, EmptyCache
from dispatch_v434 import schedule

class Hung:
    def __init__(self, *args): pass
    def close(self): pass
    def begin(self, *args): time.sleep(15)

a = args(Path(sys.argv[3]))
a.scene_stall_seconds = 1
schedule(Path(sys.argv[1]), Path(sys.argv[2]), a, EmptyCache(), reader_factory=Hung)
"""
        child = subprocess.run(
            [sys.executable, "-B", "-X", "utf8", "-c", script, str(graph), str(child_store / "sparse"), str(config)],
            cwd=HERE, timeout=10, capture_output=True, text=True, encoding="utf-8",
        )
        assert child.returncode == 76, (child.returncode, child.stdout, child.stderr)
        with closing(sqlite3.connect(child_store / "dispatch.sqlite")) as db:
            assert db.execute("SELECT state FROM attempts").fetchall() == [("claimed",)]
        a.repair_only = True
        with contextlib.redirect_stdout(io.StringIO()):
            recovered = dispatch.schedule(graph, child_store / "sparse", a, EmptyCache(), reader_factory=SimulatedMPC)
        assert recovered["complete_scenes"] == 1 and recovered["attempts_this_invocation"] == 1
        with closing(sqlite3.connect(child_store / "dispatch.sqlite")) as db:
            assert db.execute("SELECT state FROM attempts ORDER BY rowid").fetchall() == [("interrupted",), ("published",)]
        print("Scheduler watchdog exited an isolated stuck run and repair recovered its claim")


def test_wire_and_stats():
    child = """
import json, time
print(json.dumps({"ready": True}), flush=True)
time.sleep(8)
"""
    with contextlib.ExitStack() as stack:
        wire = Wire([sys.executable, "-u", "-c", child], 3)
        stack.callback(wire.close)
        payload = [[0, index] for index in range(80_000)]
        start = monotonic()
        try:
            wire.call("band", deadline=start + .2, cells=payload)
        except BackendError as error:
            elapsed = monotonic() - start
            assert error.kind == "network_timeout" and elapsed < 2.5 and wire.p.poll() is not None
        else:
            raise AssertionError("Blocked write exceeded its deadline")
    print(f"Blocked request write timed out and terminated its child in {elapsed:.2f} s")
    stats = dispatch.PoolStats()
    for _ in range(25_000):
        stats.add({"ok": False, "kind": "network_timeout", "seconds": .25})
    report = stats.report(1)
    assert report["attempted"] == 25_000 and report["mean_scene_seconds"] == .25
    assert report["duration_sample_size"] == dispatch.PoolStats.sample_size
    print("Duration sampling stays bounded with exact attempt count and mean")


if __name__ == "__main__":
    test_faults()
    test_wire_and_stats()
