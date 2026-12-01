"""The one writable catalogue: threads, runs, the queue, claims and durable run events, in `runtime.sqlite`.

Graph state is not here; the native checkpointer stays its only authority. Every lifecycle transition is one
short `BEGIN IMMEDIATE` transaction, so cooperating processes serialize on SQLite's own write lock. The
connection is used synchronously from the adapter's event loop: a transaction holds no `await`, which is what
makes each check-then-act atomic inside the process as well.
"""
from __future__ import annotations
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import sqlite3
from typing import Any
from .errors import (QueueFull, RunNotFound, SchemaMismatch, ThreadArchived, ThreadBusy, ThreadNotFound)
from .types import Limits, Run, Thread, Event

SCHEMA_VERSION = 1
ORPHANED = "The run ended without recording an outcome: its process stopped"

_MIGRATIONS = {
    1: """
    CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID;
    CREATE TABLE threads(
        id TEXT PRIMARY KEY, namespace TEXT NOT NULL, agent TEXT NOT NULL, title TEXT NOT NULL DEFAULT '',
        metadata TEXT NOT NULL DEFAULT '{}', created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
        activity_at TEXT NOT NULL, archived INTEGER NOT NULL DEFAULT 0, state TEXT NOT NULL DEFAULT 'active',
        status TEXT NOT NULL DEFAULT 'idle', error TEXT NOT NULL DEFAULT '', last_run_id TEXT,
        parent_id TEXT, parent_checkpoint_id TEXT, lineage TEXT NOT NULL DEFAULT '[]',
        origin TEXT NOT NULL DEFAULT '', extra TEXT NOT NULL DEFAULT '{}') WITHOUT ROWID;
    CREATE INDEX threads_page ON threads(namespace, activity_at DESC, id DESC);
    CREATE INDEX threads_parent ON threads(namespace, parent_id);
    CREATE TABLE runs(
        seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE, namespace TEXT NOT NULL,
        thread_id TEXT NOT NULL, state TEXT NOT NULL, kind TEXT NOT NULL DEFAULT 'run', owner_id TEXT,
        agent TEXT NOT NULL DEFAULT '', binding TEXT NOT NULL DEFAULT '', revision TEXT, groups TEXT NOT NULL DEFAULT '[]',
        predecessor_id TEXT, correlation_id TEXT, idempotency_key TEXT,
        start_checkpoint_id TEXT, end_checkpoint_id TEXT,
        created_at TEXT NOT NULL, started_at TEXT, finished_at TEXT, cancel_requested_at TEXT,
        error_type TEXT NOT NULL DEFAULT '', error TEXT NOT NULL DEFAULT '', reason TEXT NOT NULL DEFAULT '',
        usage TEXT, cleanup TEXT, payload_type TEXT, payload BLOB, options TEXT,
        last_event INTEGER NOT NULL DEFAULT 0, first_event INTEGER NOT NULL DEFAULT 1,
        events_dropped INTEGER NOT NULL DEFAULT 0, transient_dropped INTEGER NOT NULL DEFAULT 0);
    CREATE INDEX runs_thread ON runs(thread_id, seq);
    CREATE INDEX runs_state ON runs(namespace, state, seq);
    CREATE UNIQUE INDEX runs_idempotency ON runs(namespace, idempotency_key) WHERE idempotency_key IS NOT NULL;
    CREATE TABLE events(
        run_id TEXT NOT NULL, seq INTEGER NOT NULL, ts TEXT NOT NULL, ns TEXT NOT NULL DEFAULT '[]',
        kind TEXT NOT NULL, payload TEXT NOT NULL DEFAULT '{}', PRIMARY KEY(run_id, seq)) WITHOUT ROWID;
    CREATE TABLE claims(
        thread_id TEXT PRIMARY KEY, namespace TEXT NOT NULL, owner_id TEXT NOT NULL, purpose TEXT NOT NULL,
        run_id TEXT, claimed_at TEXT NOT NULL) WITHOUT ROWID;
    CREATE INDEX claims_owner ON claims(owner_id);
    CREATE TABLE claim_groups(thread_id TEXT NOT NULL, grp TEXT NOT NULL, PRIMARY KEY(thread_id, grp)) WITHOUT ROWID;
    """,
}


def now() -> str:
    """UTC, fixed width, so the text sorts chronologically."""
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def dumps(value) -> str:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def _thread(row) -> Thread:
    return Thread(id=row["id"], agent=row["agent"], title=row["title"], metadata=json.loads(row["metadata"]),
                  created_at=row["created_at"], updated_at=row["updated_at"], deleting=row["state"] == "deleting",
                  status=row["status"], error=row["error"], activity_at=row["activity_at"],
                  archived=bool(row["archived"]), parent_id=row["parent_id"],
                  parent_checkpoint_id=row["parent_checkpoint_id"], last_run_id=row["last_run_id"])


def _run(row) -> Run:
    load = lambda v: None if v is None else json.loads(v)
    return Run(id=row["id"], thread_id=row["thread_id"], state=row["state"], kind=row["kind"], order=row["seq"],
               agent=row["agent"], binding=row["binding"], revision=load(row["revision"]),
               groups=tuple(json.loads(row["groups"])), owner_id=row["owner_id"],
               predecessor_id=row["predecessor_id"], correlation_id=row["correlation_id"],
               idempotency_key=row["idempotency_key"], start_checkpoint_id=row["start_checkpoint_id"],
               end_checkpoint_id=row["end_checkpoint_id"], created_at=row["created_at"],
               started_at=row["started_at"], finished_at=row["finished_at"],
               cancel_requested_at=row["cancel_requested_at"], error_type=row["error_type"], error=row["error"],
               reason=row["reason"], usage=load(row["usage"]), last_event=row["last_event"],
               first_event=row["first_event"], events_dropped=row["events_dropped"],
               transient_dropped=row["transient_dropped"], cleanup=load(row["cleanup"]))


_RUN_COLUMNS = ("id, seq, namespace, thread_id, state, kind, owner_id, agent, binding, revision, groups, predecessor_id, "
                "correlation_id, idempotency_key, start_checkpoint_id, end_checkpoint_id, created_at, started_at, "
                "finished_at, cancel_requested_at, error_type, error, reason, usage, cleanup, last_event, first_event, "
                "events_dropped, transient_dropped")
_STATUS = {"succeeded": "idle", "cancelled": "idle", "waiting_interrupt": "interrupted", "failed": "error", "lost": "error"}


class Blocked:
    """Why an admission could not take its thread or capacity now, and whose claims stand in the way."""
    def __init__(self, reason: str, owners=()):
        self.reason, self.owners = reason, tuple(dict.fromkeys(owners))


class RuntimeStore:
    def __init__(self, path, namespace: tuple[str, ...]):
        self.path = str(path)
        self.namespace = dumps(list(namespace))
        self.conn = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        try:
            self.conn.row_factory = sqlite3.Row
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.execute("PRAGMA synchronous=NORMAL")
            self.conn.execute("PRAGMA busy_timeout=30000")
        except BaseException:
            self.conn.close()
            raise

    def close(self):
        self.conn.close()

    # -- schema ---------------------------------------------------------------------------------------------
    def migrate(self, backup=None) -> int:
        """Bring the schema to SCHEMA_VERSION. Caller holds the root's setup lock. Returns the version found.
        `backup()` is called before an existing schema is changed."""
        found = self.conn.execute("PRAGMA user_version").fetchone()[0]
        if found > SCHEMA_VERSION:
            raise SchemaMismatch(f"runtime.sqlite has schema {found}; this SDK supports up to {SCHEMA_VERSION}. "
                                 "Use the newer SDK version for this data root.")
        if 0 < found < SCHEMA_VERSION and backup is not None:
            backup()
        for version in range(found + 1, SCHEMA_VERSION + 1):
            # Each step and its version bump commit together, so an interrupted migration restarts cleanly.
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                if self.conn.execute("PRAGMA user_version").fetchone()[0] < version:
                    for statement in _MIGRATIONS[version].split(";"):
                        if statement.strip():
                            self.conn.execute(statement)
                    self.conn.execute(f"PRAGMA user_version={version}")
                self.conn.execute("COMMIT")
            except BaseException:
                self.conn.execute("ROLLBACK")
                raise
        return found

    @contextmanager
    def tx(self):
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            yield self.conn
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise
        else:
            self.conn.execute("COMMIT")

    def one(self, sql, *args):
        return self.conn.execute(sql, args).fetchone()

    def all(self, sql, *args):
        return self.conn.execute(sql, args).fetchall()

    def meta(self, key, default=None):
        row = self.one("SELECT value FROM meta WHERE key=?", key)
        return default if row is None else json.loads(row[0])

    def set_meta(self, key, value):
        self.conn.execute("INSERT INTO meta(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                          (key, dumps(value)))

    def limits(self) -> Limits:
        return Limits.from_json(self.meta("limits:" + self.namespace, {}))

    # -- threads --------------------------------------------------------------------------------------------
    def thread_row(self, thread_id, *, hidden=False):
        row = self.one("SELECT * FROM threads WHERE id=? AND namespace=?", thread_id, self.namespace) \
            if isinstance(thread_id, str) else None
        if row is None or (row["state"] == "creating" and not hidden):
            raise ThreadNotFound(thread_id)
        return row

    def thread(self, thread_id) -> Thread:
        return _thread(self.thread_row(thread_id))

    def insert_thread(self, thread: Thread, *, state="active", lineage=(), origin="", extra=None, ignore=False):
        self.conn.execute(
            f"INSERT {'OR IGNORE ' if ignore else ''}INTO threads(id, namespace, agent, title, metadata, created_at, updated_at, "
            "activity_at, archived, state, status, error, parent_id, parent_checkpoint_id, lineage, origin, extra) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (thread.id, self.namespace, thread.agent, thread.title, dumps(thread.metadata), thread.created_at,
             thread.updated_at, thread.activity_at or thread.created_at, int(thread.archived), state, thread.status,
             thread.error, thread.parent_id, thread.parent_checkpoint_id, dumps(list(lineage)), origin, dumps(extra or {})))

    def update_thread(self, thread_id, change) -> Thread:
        """Apply `change(Thread) -> dict of columns` to one row under the write lock."""
        with self.tx() as c:
            thread = _thread(self.thread_row(thread_id))
            columns = change(thread)
            if columns:
                c.execute(f"UPDATE threads SET {', '.join(k + '=?' for k in columns)} WHERE id=?", (*columns.values(), thread_id))
            return _thread(self.thread_row(thread_id))

    def list_threads(self, where: list[str], params: list, *, limit, offset=0, cursor=None) -> list[Thread]:
        clauses, values = ["namespace=?", "state!='creating'", *where], [self.namespace, *params]
        if cursor is not None:
            clauses.append("(activity_at < ? OR (activity_at = ? AND id < ?))")
            values += [cursor[0], cursor[0], cursor[1]]
        rows = self.all(f"SELECT * FROM threads WHERE {' AND '.join(clauses)} ORDER BY activity_at DESC, id DESC LIMIT ? OFFSET ?",
                        *values, limit, offset)
        return [_thread(r) for r in rows]

    # -- claims ---------------------------------------------------------------------------------------------
    def claim(self, thread_id, owner, purpose, groups=()):
        """Take exclusive ownership of a thread for a run or a destructive operation; one transaction.
        Returns the thread row, or `Blocked`. A run claim also counts against the concurrency limits."""
        with self.tx() as c:
            row = self.thread_row(thread_id, hidden=purpose == "cleanup")
            if row["state"] == "deleting" and purpose not in ("delete", "cleanup"):
                raise ThreadBusy("Thread deletion is incomplete")
            if purpose == "run" and row["archived"]:
                raise ThreadArchived(thread_id)
            held = c.execute("SELECT owner_id FROM claims WHERE thread_id=?", (thread_id,)).fetchone()
            if held is not None:
                return Blocked("thread", [held[0]])
            # Queued work on the thread goes first. A held run is out of the queue until someone releases it, so it
            # does not block new runs; it does block archiving, which promises a thread with nothing pending.
            waiting = ("queued", "held") if purpose == "archive" else ("queued",) if purpose == "run" else ()
            if waiting and c.execute(f"SELECT 1 FROM runs WHERE thread_id=? AND state IN ({','.join('?' * len(waiting))}) LIMIT 1",
                                     (thread_id, *waiting)).fetchone():
                return Blocked("queued")
            if purpose == "run":
                blocked = self._capacity(c, self.limits(), groups)
                if blocked is not None:
                    return blocked
            self._claim(c, thread_id, owner, purpose, groups)
            return row

    def _capacity(self, c, limits: Limits, groups, used=None, group_used=None):
        if limits.max_concurrent is not None:
            rows = c.execute("SELECT owner_id FROM claims WHERE namespace=? AND purpose='run'", (self.namespace,)).fetchall()
            if len(rows) + (used or 0) >= limits.max_concurrent:
                return Blocked("capacity", [r[0] for r in rows])
        for group in groups:
            cap = limits.groups.get(group)
            if cap is not None:
                rows = c.execute("SELECT c.owner_id FROM claim_groups g JOIN claims c ON c.thread_id=g.thread_id "
                                 "WHERE c.namespace=? AND g.grp=?", (self.namespace, group)).fetchall()
                if len(rows) + (group_used or {}).get(group, 0) >= cap:
                    return Blocked("group:" + group, [r[0] for r in rows])
        return None

    def _claim(self, c, thread_id, owner, purpose, groups, run_id=None):
        c.execute("INSERT INTO claims(thread_id, namespace, owner_id, purpose, run_id, claimed_at) VALUES(?,?,?,?,?,?)",
                  (thread_id, self.namespace, owner, purpose, run_id, now()))
        c.executemany("INSERT OR IGNORE INTO claim_groups(thread_id, grp) VALUES(?, ?)", [(thread_id, g) for g in groups])

    def _unclaim(self, c, thread_id, owner):
        if c.execute("DELETE FROM claims WHERE thread_id=? AND owner_id=?", (thread_id, owner)).rowcount:
            c.execute("DELETE FROM claim_groups WHERE thread_id=?", (thread_id,))

    def release(self, thread_id, owner):
        with self.tx() as c:
            self._unclaim(c, thread_id, owner)

    def claim_owner(self, thread_id):
        row = self.one("SELECT owner_id FROM claims WHERE thread_id=?", thread_id)
        return None if row is None else row[0]

    # -- events ---------------------------------------------------------------------------------------------
    def _event(self, c, run_id, kind, payload=None, ns=()) -> int:
        seq = c.execute("SELECT last_event FROM runs WHERE id=?", (run_id,)).fetchone()[0] + 1
        c.execute("UPDATE runs SET last_event=? WHERE id=?", (seq, run_id))
        c.execute("INSERT INTO events(run_id, seq, ts, ns, kind, payload) VALUES(?,?,?,?,?,?)",
                  (run_id, seq, now(), dumps(list(ns)), kind, dumps(payload or {})))
        return seq

    def add_event(self, run_id, kind, payload=None, ns=()) -> int:
        with self.tx() as c:
            return self._event(c, run_id, kind, payload, ns)

    def events_after(self, run: Run, after: int, limit: int) -> list[Event]:
        rows = self.all("SELECT seq, ts, ns, kind, payload FROM events WHERE run_id=? AND seq>? ORDER BY seq LIMIT ?",
                        run.id, after, limit)
        return [Event(run.id, run.thread_id, r["seq"], r["kind"], r["ts"], tuple(json.loads(r["ns"])), json.loads(r["payload"]))
                for r in rows]

    # -- runs -----------------------------------------------------------------------------------------------
    def run(self, run_id) -> Run:
        row = self.one(f"SELECT {_RUN_COLUMNS} FROM runs WHERE id=? AND namespace=?", run_id, self.namespace) \
            if isinstance(run_id, str) else None
        if row is None:
            raise RunNotFound(run_id)
        return _run(row)

    def run_by_key(self, key) -> Run | None:
        row = self.one(f"SELECT {_RUN_COLUMNS} FROM runs WHERE namespace=? AND idempotency_key=?", self.namespace, key)
        return None if row is None else _run(row)

    def list_runs(self, *, thread_id=None, states=None, owner=None, limit=100, before=None, ascending=False) -> list[Run]:
        clauses, values = ["namespace=?"], [self.namespace]
        if thread_id is not None:
            clauses.append("thread_id=?"); values.append(thread_id)
        if states:
            clauses.append(f"state IN ({','.join('?' * len(states))})"); values += list(states)
        if owner is not None:
            clauses.append("owner_id=?"); values.append(owner)
        if before is not None:
            clauses.append("seq<?"); values.append(before)
        rows = self.all(f"SELECT {_RUN_COLUMNS} FROM runs WHERE {' AND '.join(clauses)} "
                        f"ORDER BY seq {'ASC' if ascending else 'DESC'} LIMIT ?", *values, limit)
        return [_run(r) for r in rows]

    def _insert_run(self, c, run: dict):
        columns = {"namespace": self.namespace, "created_at": now(), **run}
        for key in ("revision", "groups", "options"):
            if key in columns and not isinstance(columns[key], (str, type(None))):
                columns[key] = dumps(list(columns[key]) if key == "groups" else columns[key])
        c.execute(f"INSERT INTO runs({', '.join(columns)}) VALUES({','.join('?' * len(columns))})", tuple(columns.values()))

    def begin_run(self, run: dict, *, events=()):
        """The admitted attempt becomes a `running` run; its thread becomes busy. The claim already exists."""
        with self.tx() as c:
            stamp = now()
            self._insert_run(c, {**run, "state": "running", "started_at": stamp})
            self._mark_running(c, run["id"], run["thread_id"], stamp)
            self._event(c, run["id"], "run.started", {"kind": run.get("kind", "run"), "agent": run.get("agent", ""),
                                                      "start_checkpoint_id": run.get("start_checkpoint_id")})
            for kind, payload in events:
                self._event(c, run["id"], kind, payload)

    def _mark_running(self, c, run_id, thread_id, stamp):
        c.execute("UPDATE claims SET run_id=? WHERE thread_id=?", (run_id, thread_id))
        c.execute("UPDATE threads SET status='busy', error='', last_run_id=?, activity_at=?, updated_at=? WHERE id=?",
                  (run_id, stamp, stamp, thread_id))

    def start_queued(self, run_id, thread_id, columns: dict, *, events=()) -> bool:
        """A dispatched run passed its guard and its admission hook: it becomes `running` now. False if it
        is no longer queued (cancelled while it was being prepared)."""
        with self.tx() as c:
            stamp = now()
            columns = {"state": "running", "started_at": stamp, **columns}
            if c.execute(f"UPDATE runs SET {', '.join(k + '=?' for k in columns)} WHERE id=? AND state='queued'",
                         (*columns.values(), run_id)).rowcount != 1:
                return False
            self._mark_running(c, run_id, thread_id, stamp)
            run = self.run(run_id)
            self._event(c, run_id, "run.started", {"kind": run.kind, "agent": run.agent, "start_checkpoint_id": run.start_checkpoint_id})
            for kind, payload in events:
                self._event(c, run_id, kind, payload)
            return True

    def finish_run(self, run_id, thread_id, owner, state, *, columns=None, gap=None, payload=None, expected="running") -> bool:
        """Final state, thread readiness, the terminal event and the release of the claim: one transaction.
        `expected="queued"` ends a run that was refused at dispatch and never started."""
        with self.tx() as c:
            columns = {"state": state, "finished_at": now(), "payload": None, "payload_type": None, **(columns or {})}
            done = c.execute(f"UPDATE runs SET {', '.join(k + '=?' for k in columns)} WHERE id=? AND state=?",
                             (*columns.values(), run_id, expected)).rowcount == 1
            if done:
                if gap:
                    self._event(c, run_id, "gap", gap)
                self._event(c, run_id, "run." + state, payload)
                c.execute("UPDATE threads SET status=?, error=? WHERE id=? AND last_run_id=?",
                          (_STATUS[state], columns.get("error", "") if state == "failed" else "", thread_id, run_id))
            self._unclaim(c, thread_id, owner)
            return done

    def enqueue(self, run: dict) -> None:
        with self.tx() as c:
            self.thread_row(run["thread_id"])
            count = c.execute("SELECT COUNT(*) FROM runs WHERE namespace=? AND state='queued'", (self.namespace,)).fetchone()[0]
            if count >= self.limits().max_queued:
                raise QueueFull(f"{count} runs are queued; the limit is {self.limits().max_queued}")
            self._insert_run(c, {**run, "state": "queued"})
            self._event(c, run["id"], "run.queued", {"kind": run.get("kind", "run")})

    def dispatch(self, owner) -> tuple[list[sqlite3.Row], set[str]]:
        """Claim every queued run of `owner` that is ready now, without overtaking ready work of other clients.
        Order: oldest accepted first; a thread's queue is FIFO; a run blocked by a full group does not block
        runs of other groups. Returns the claimed rows (with payload) and the owners of blocking claims."""
        blockers: set[str] = set()
        with self.tx() as c:
            limits = self.limits()
            queued = c.execute("SELECT * FROM runs WHERE namespace=? AND state='queued' ORDER BY seq", (self.namespace,)).fetchall()
            claimed, seen, used, group_used = [], set(), 0, {}
            for row in queued:
                if row["thread_id"] in seen:
                    continue  # not the head of its thread's queue
                seen.add(row["thread_id"])
                holder = c.execute("SELECT owner_id FROM claims WHERE thread_id=?", (row["thread_id"],)).fetchone()
                if holder is not None:
                    blockers.add(holder[0])
                    continue
                groups = json.loads(row["groups"])
                blocked = self._capacity(c, limits, groups, used, group_used)
                if blocked is not None:
                    blockers.update(blocked.owners)
                    if blocked.reason == "capacity":
                        break
                    continue
                if row["owner_id"] != owner:
                    blockers.add(row["owner_id"])  # ready, but another client's to start: reserve its capacity
                    used += 1
                    for g in groups:
                        group_used[g] = group_used.get(g, 0) + 1
                    continue
                # The thread and its capacity are taken; the run itself stays `queued` until it passed its
                # guard and admission hook, so one that is refused or held never looks started.
                self._claim(c, row["thread_id"], owner, "run", groups, row["id"])
                claimed.append(row)
        blockers.discard(owner)
        return claimed, blockers

    def set_queue_state(self, run_id, expected: tuple[str, ...], state, *, owner=None, reason="", event=None) -> Run:
        """Move a run that has not executed between `queued`, `held` and `cancelled`."""
        with self.tx() as c:
            run = self.run(run_id)
            if run.state not in expected:
                return run
            final = state == "cancelled"
            c.execute("UPDATE runs SET state=?, reason=?, owner_id=COALESCE(?, owner_id), finished_at=?, "
                      "payload=CASE WHEN ? THEN NULL ELSE payload END WHERE id=?",
                      (state, reason, owner, now() if final else None, final, run_id))
            self._event(c, run_id, event or "run." + state, {"reason": reason} if reason else None)
            return self.run(run_id)

    def request_cancel(self, run_id) -> Run:
        with self.tx() as c:
            run = self.run(run_id)
            if run.state == "running" and run.cancel_requested_at is None:
                c.execute("UPDATE runs SET cancel_requested_at=? WHERE id=?", (now(), run_id))
                self._event(c, run_id, "run.cancel_requested")
            return self.run(run_id)

    def cancel_requests(self, owner) -> list[str]:
        return [r[0] for r in self.all("SELECT id FROM runs WHERE namespace=? AND owner_id=? AND state='running' "
                                       "AND cancel_requested_at IS NOT NULL", self.namespace, owner)]

    def owners(self) -> set[str]:
        """Every owner a claim or an unexecuted run refers to, in any namespace of the root."""
        rows = self.all("SELECT owner_id FROM claims UNION SELECT owner_id FROM runs WHERE state IN ('queued', 'running') AND owner_id IS NOT NULL")
        return {r[0] for r in rows}

    def reconcile(self, owner, *, reason="owner_gone") -> list[tuple[str, str]]:
        """`owner` is proven gone: its running runs are lost, its queued runs are held, its claims are freed.
        Nothing is replayed. Returns (run_id, thread_id) of the runs marked lost."""
        with self.tx() as c:
            stamp, lost = now(), []
            for row in c.execute("SELECT id, thread_id FROM runs WHERE owner_id=? AND state='running'", (owner,)).fetchall():
                c.execute("UPDATE runs SET state='lost', finished_at=?, reason=?, error_type='Lost', error=?, payload=NULL "
                          "WHERE id=?", (stamp, reason, ORPHANED, row["id"]))
                self._event(c, row["id"], "run.lost", {"reason": reason})
                c.execute("UPDATE threads SET status='error', error=? WHERE id=? AND last_run_id=?", (ORPHANED, row["thread_id"], row["id"]))
                lost.append((row["id"], row["thread_id"]))
            for row in c.execute("SELECT id FROM runs WHERE owner_id=? AND state='queued'", (owner,)).fetchall():
                c.execute("UPDATE runs SET state='held', reason=? WHERE id=?", (reason, row["id"]))
                self._event(c, row["id"], "run.held", {"reason": reason})
            c.execute("DELETE FROM claim_groups WHERE thread_id IN (SELECT thread_id FROM claims WHERE owner_id=?)", (owner,))
            c.execute("DELETE FROM claims WHERE owner_id=?", (owner,))
            return lost

    def hold_dispatched(self, run_id, thread_id, owner, reason) -> None:
        """An admission hook asked to keep a claimed queued run for later: held, claim released."""
        with self.tx() as c:
            if c.execute("UPDATE runs SET state='held', reason=? WHERE id=? AND state='queued'", (reason, run_id)).rowcount:
                self._event(c, run_id, "run.held", {"reason": reason})
            self._unclaim(c, thread_id, owner)

    def hold_queued(self, owner, reason) -> int:
        with self.tx() as c:
            rows = c.execute("SELECT id FROM runs WHERE owner_id=? AND state='queued'", (owner,)).fetchall()
            for row in rows:
                c.execute("UPDATE runs SET state='held', reason=? WHERE id=?", (reason, row["id"]))
                self._event(c, row["id"], "run.held", {"reason": reason})
            return len(rows)

    def delete_thread_records(self, thread_id, owner):
        with self.tx() as c:
            c.execute("DELETE FROM events WHERE run_id IN (SELECT id FROM runs WHERE thread_id=?)", (thread_id,))
            c.execute("DELETE FROM runs WHERE thread_id=?", (thread_id,))
            c.execute("DELETE FROM threads WHERE id=?", (thread_id,))
            self._unclaim(c, thread_id, owner)

    def counts(self) -> dict[str, Any]:
        states = {r[0]: r[1] for r in self.all("SELECT state, COUNT(*) FROM runs WHERE namespace=? GROUP BY state", self.namespace)}
        return {
            "threads": self.one("SELECT COUNT(*) FROM threads WHERE namespace=? AND state!='creating'", self.namespace)[0],
            "archived_threads": self.one("SELECT COUNT(*) FROM threads WHERE namespace=? AND archived=1", self.namespace)[0],
            "incomplete_threads": self.one("SELECT COUNT(*) FROM threads WHERE namespace=? AND state!='active'", self.namespace)[0],
            "runs": states, "queued": states.get("queued", 0), "held": states.get("held", 0),
            "running": states.get("running", 0),
            "events": self.one("SELECT COUNT(*) FROM events WHERE run_id IN (SELECT id FROM runs WHERE namespace=?)", self.namespace)[0],
            "event_bytes": self.one("SELECT COALESCE(SUM(LENGTH(payload)), 0) FROM events WHERE run_id IN (SELECT id FROM runs WHERE namespace=?)", self.namespace)[0],
            "events_dropped": self.one("SELECT COALESCE(SUM(events_dropped), 0) FROM runs WHERE namespace=?", self.namespace)[0],
            "transient_dropped": self.one("SELECT COALESCE(SUM(transient_dropped), 0) FROM runs WHERE namespace=?", self.namespace)[0],
        }
