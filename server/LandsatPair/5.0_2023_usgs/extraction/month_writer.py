"""Serialize writes to an active month. Only this thread opens its write connection."""
import sqlite3
import time
import traceback
from collections import deque
from concurrent.futures import Future
from contextlib import closing
from queue import Empty, Queue
from threading import Thread, get_ident

from core import open_write


class WriteBusy(RuntimeError):
    """The whole transaction was rolled back after bounded lock retries."""


def is_busy(exc):
    return isinstance(exc, sqlite3.OperationalError) and (
        getattr(exc, "sqlite_errorcode", -1) & 255
    ) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)


class MonthWriter:
    def __init__(self, path, *, batch_size=32, interval=0.2, capacity=256, busy_ms=2000,
                 delays=(0.1, 0.25, 0.5, 1, 2)):
        self.path = path
        self.batch_size = batch_size
        self.interval = interval
        self.busy_ms = busy_ms
        self.delays = delays
        self.queue = Queue(maxsize=capacity)
        self.ready = Future()
        self.thread = Thread(target=self._run, name="month-writer")
        self.commits = self.items = self.retries = 0

    def __enter__(self):
        self.thread.start()
        self.ready.result()
        return self

    def __exit__(self, *exc):
        # The extraction pools have joined before the stop marker is sent.
        self.queue.put(None)
        self.thread.join()
        print(f"writer drained commits={self.commits} operations={self.items} retries={self.retries}",
              flush=True)

    def submit(self, operation, scene=None, *, urgent=False):
        if get_ident() == self.thread.ident or not self.thread.is_alive():
            raise RuntimeError("Invalid submission to month writer")
        future = Future()
        self.queue.put((future, operation, scene, urgent))
        return future

    def call(self, operation, scene=None):
        return self.submit(operation, scene, urgent=True).result()

    def _run(self):
        try:
            db = open_write(self.path)
            db.execute(f"PRAGMA busy_timeout={int(self.busy_ms)}")
            print(f"month_writer=1 thread={get_ident()} batch={self.batch_size} "
                  f"flush_ms={int(self.interval*1000)} capacity={self.queue.maxsize}", flush=True)
        except BaseException as error:
            self.ready.set_exception(error)
            return
        with closing(db):
            self.ready.set_result(True)
            while True:
                first = self.queue.get()
                if first is None:
                    return
                batch = [first]
                deadline = time.monotonic() + self.interval
                stopping = False
                while len(batch) < self.batch_size and not batch[-1][3]:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    try:
                        item = self.queue.get(timeout=remaining)
                    except Empty:
                        break
                    if item is None:
                        stopping = True
                        break
                    batch.append(item)
                self._commit(db, batch)
                if stopping:
                    return

    def _commit(self, db, batch):
        # Callbacks contain only database operations. Replay starts from a new snapshot.
        try:
            for attempt in range(len(self.delays) + 1):
                try:
                    with db:
                        db.execute("BEGIN IMMEDIATE")
                        values = [operation(db) for _, operation, _, _ in batch]
                    break
                except sqlite3.OperationalError as error:
                    if not is_busy(error) or db.in_transaction:
                        raise
                    scenes = sorted({scene for _, _, scene, _ in batch if scene is not None})
                    print(f"writer busy code={error.sqlite_errorname} scenes={scenes} "
                          f"attempt={attempt+1}", flush=True)
                    if attempt == len(self.delays):
                        raise WriteBusy(f"Lock retry limit for scenes {scenes}") from error
                    self.retries += 1
                    time.sleep(self.delays[attempt])
        except BaseException as error:
            # A bad row must not discard an unrelated scene's valid writes.
            if len(batch) > 1 and isinstance(error, (ValueError, sqlite3.IntegrityError)) and not db.in_transaction:
                for item in batch:
                    self._commit(db, [item])
                return
            print(f"writer failure scenes={[item[2] for item in batch]} "
                  f"code={getattr(error, 'sqlite_errorname', type(error).__name__)}", flush=True)
            traceback.print_exc()
            for future, _, _, _ in batch:
                future.set_exception(error)
        else:
            self.commits += 1
            self.items += len(batch)
            for (future, _, _, _), value in zip(batch, values):
                future.set_result(value)


def change(db, writer, operation, scene=None):
    """Keep standalone and legacy callers synchronous when no pool is active."""
    if writer is not None:
        return writer.call(operation, scene)
    with db:
        return operation(db)


def execute(db, writer, sql, args, *, many=False, scene=None):
    def apply(conn):
        method = conn.executemany if many else conn.execute
        return method(sql, args).rowcount
    return change(db, writer, apply, scene)


class SceneWrites:
    """A worker can stage blocks, but cannot publish a scene until all commits succeed."""
    def __init__(self, db, scene, writer=None):
        self.db = db
        self.scene = scene
        self.writer = writer
        self.pending = deque()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.flush()

    def add(self, operation):
        if self.writer is None:
            return change(self.db, None, operation)
        self.pending.append(self.writer.submit(operation, self.scene))
        if len(self.pending) >= self.writer.batch_size:
            self.flush()

    def flush(self):
        failure = None
        while self.pending:
            try:
                self.pending.popleft().result()
            except BaseException as error:
                if failure is None or isinstance(failure, WriteBusy):
                    failure = error
        if failure is not None:
            raise failure

    def execute(self, sql, args):
        self.flush()
        return execute(self.db, self.writer, sql, args, scene=self.scene)
