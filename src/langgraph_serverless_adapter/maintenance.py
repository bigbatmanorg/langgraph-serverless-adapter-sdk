"""Explicit inspection and retention. Nothing here runs by itself."""
from __future__ import annotations
import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from . import checkpoints
from .errors import Unsupported
from .storage import backup_sqlite


def _cutoff(older_than) -> str | None:
    if older_than is None:
        return None
    if not isinstance(older_than, timedelta):
        older_than = timedelta(seconds=float(older_than))
    return (datetime.now(timezone.utc) - older_than).isoformat(timespec="microseconds")


class Maintenance:
    def __init__(self, client):
        self._client = client

    async def inspect(self, thread_id: str | None = None) -> dict[str, Any]:
        """Counts and stored bytes: catalogue, runs by state, events and native checkpoints (optionally of
        one thread)."""
        c = self._client
        async with c._read():
            out = c.diagnostics()
            out["checkpoints"] = await checkpoints.stats(c.checkpointer, thread_id)
            return out

    async def prune_runs(self, *, older_than: timedelta | float | None = None, keep_per_thread: int | None = None,
                         dry_run: bool = True) -> dict[str, Any]:
        """Delete finished run records and their events, by age (`finished_at` older than `older_than`)
        and/or count (all but the newest `keep_per_thread` of each thread). Never touched: queued, held and
        running runs, each thread's latest run (it carries the thread's readiness and a pending interrupt's
        identity) and any run that a kept run names as its predecessor. Checkpoints are not affected.
        `dry_run=True` (the default) only reports what would go."""
        if older_than is None and keep_per_thread is None:
            raise ValueError("Give older_than and/or keep_per_thread")
        if keep_per_thread is not None and keep_per_thread < 1:
            raise ValueError("keep_per_thread must be at least 1")
        db = self._client._db
        self._client._check()
        cutoff = _cutoff(older_than)
        with db.tx() as c:
            rows = c.execute("SELECT id, thread_id, finished_at, seq FROM runs WHERE namespace=? AND state NOT IN ('queued', 'held', 'running') "
                             "AND id NOT IN (SELECT last_run_id FROM threads WHERE last_run_id IS NOT NULL) ORDER BY seq DESC",
                             (db.namespace,)).fetchall()
            rank: dict[str, int] = {}
            doomed = []
            for row in rows:
                rank[row["thread_id"]] = position = rank.get(row["thread_id"], 1) + 1  # the latest run is rank 1
                by_age = cutoff is not None and (row["finished_at"] or "") < cutoff
                by_count = keep_per_thread is not None and position > keep_per_thread
                if (cutoff is None or by_age) and (keep_per_thread is None or by_count):
                    doomed.append(row["id"])
            kept_predecessors = {r[0] for r in c.execute("SELECT predecessor_id FROM runs WHERE predecessor_id IS NOT NULL").fetchall()
                                 if r[0] in doomed}
            referenced = {r[0] for r in c.execute("SELECT predecessor_id FROM runs WHERE predecessor_id IS NOT NULL AND id NOT IN (%s)"
                                                  % ",".join("?" * len(doomed)), doomed).fetchall()} if doomed else set()
            doomed = [run_id for run_id in doomed if run_id not in (referenced & kept_predecessors)]
            events = 0
            for run_id in doomed:
                events += c.execute("SELECT COUNT(*) FROM events WHERE run_id=?", (run_id,)).fetchone()[0]
                if not dry_run:
                    c.execute("DELETE FROM events WHERE run_id=?", (run_id,))
                    c.execute("DELETE FROM runs WHERE id=?", (run_id,))
        return {"dry_run": dry_run, "runs": len(doomed), "events": events, "run_ids": doomed}

    async def prune_events(self, *, older_than: timedelta | float | None = None, keep_per_run: int | None = None,
                           dry_run: bool = True) -> dict[str, Any]:
        """Delete durable events of finished runs, oldest first, by age and/or all but the newest
        `keep_per_run`. A run's terminal event and its record stay, so its outcome remains readable; the run
        remembers the first sequence it still has and tells observers with an older cursor to resync."""
        if older_than is None and keep_per_run is None:
            raise ValueError("Give older_than and/or keep_per_run")
        if keep_per_run is not None and keep_per_run < 1:
            raise ValueError("keep_per_run must be at least 1")
        db = self._client._db
        self._client._check()
        cutoff = _cutoff(older_than)
        removed, touched = 0, 0
        with db.tx() as c:
            for run in c.execute("SELECT id, last_event, first_event FROM runs WHERE namespace=? AND state NOT IN ('queued', 'held', 'running') "
                                 "AND last_event >= first_event", (db.namespace,)).fetchall():
                upto = run["last_event"] - 1  # always keep the terminal event
                if keep_per_run is not None:
                    upto = min(upto, run["last_event"] - keep_per_run)
                if cutoff is not None:
                    newest_old = c.execute("SELECT MAX(seq) FROM events WHERE run_id=? AND ts<?", (run["id"], cutoff)).fetchone()[0]
                    upto = min(upto, newest_old or 0)
                if upto < run["first_event"]:
                    continue
                count = c.execute("SELECT COUNT(*) FROM events WHERE run_id=? AND seq<=?", (run["id"], upto)).fetchone()[0]
                if not count:
                    continue
                removed, touched = removed + count, touched + 1
                if not dry_run:
                    c.execute("DELETE FROM events WHERE run_id=? AND seq<=?", (run["id"], upto))
                    c.execute("UPDATE runs SET first_event=? WHERE id=?", (upto + 1, run["id"]))
        return {"dry_run": dry_run, "events": removed, "runs": touched}

    async def prune_checkpoints(self, *args, **kwargs):
        """Deliberately unsupported. The installed AsyncSqliteSaver has no `aprune`, and dropping individual
        checkpoint rows can silently empty delta-backed channels (Deep Agents' messages and files), break
        branches and orphan pending writes. Reclaim space per thread instead: `threads.delete` removes a
        thread's whole history, `threads.fork` of its latest completed checkpoint followed by deleting the
        source keeps only the path to that checkpoint, and `backup` copies everything first."""
        raise Unsupported("Selective checkpoint pruning is not offered: it cannot be done safely with the installed "
                          "checkpointer. Use threads.delete, or threads.fork then delete the source, and maintenance.backup.")

    async def backup(self, target_dir) -> dict[str, str]:
        """Consistent copies of the three SQLite files through SQLite's backup API. Safe while runs execute;
        the three copies are not one atomic snapshot, so prefer a quiet moment."""
        c = self._client
        target = Path(target_dir).expanduser().resolve()
        out = {}
        async with c._read():
            for name in ("runtime", "checkpoints", "store"):
                copy = await asyncio.to_thread(backup_sqlite, c._root / f"{name}.sqlite", target, "backup")
                if copy is not None:
                    out[name] = str(copy)
        return out
