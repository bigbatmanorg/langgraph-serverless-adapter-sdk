"""The only code that reads or writes the native checkpoint tables directly.

`AsyncSqliteSaver` (langgraph-checkpoint-sqlite 3.1) does not implement `acopy_thread` or `aprune`, so an exact
fork needs one audited helper. It copies rows byte for byte (no deserialization), inside one SQLite transaction
on the saver's own connection and under the saver's own lock, and refuses to run against a schema it was not
written for. Everything else in the SDK uses the public saver API.
"""
from __future__ import annotations
from .errors import CheckpointNotFound, SchemaMismatch

_CHECKPOINTS = ("thread_id", "checkpoint_ns", "checkpoint_id", "parent_checkpoint_id", "type", "checkpoint", "metadata")
_WRITES = ("thread_id", "checkpoint_ns", "checkpoint_id", "task_id", "task_path", "idx", "channel", "type", "value")


async def _verify(conn) -> None:
    for table, expected in (("checkpoints", _CHECKPOINTS), ("writes", _WRITES)):
        async with conn.execute(f"PRAGMA table_info({table})") as cur:
            found = tuple(row[1] for row in await cur.fetchall())
        if found != expected:
            raise SchemaMismatch(f"Native table `{table}` has columns {found}; this SDK version copies only {expected}. "
                                 "Use the langgraph-checkpoint-sqlite version this SDK was verified with.")


def _lineage(rows, checkpoint_id):
    """rows: (ns, id, parent). The checkpoints a native read of root checkpoint `checkpoint_id` can reach.

    Root namespace: the parent chain of the selected checkpoint (what delta channels are rebuilt from). Any
    other namespace (a subgraph with its own checkpoints): upstream loads, for a parent addressed at a
    checkpoint, the newest subgraph checkpoint written before it (`ReplayState`), so that one and its chain."""
    by_ns: dict[str, dict[str, str | None]] = {}
    for ns, cid, parent in rows:
        by_ns.setdefault(ns, {})[cid] = parent
    if checkpoint_id not in by_ns.get("", {}):
        raise CheckpointNotFound(checkpoint_id)
    keep: list[tuple[str, str]] = []
    for ns, parents in by_ns.items():
        head = checkpoint_id if ns == "" else max((c for c in parents if c < checkpoint_id), default=None)
        while head is not None and head in parents:
            keep.append((ns, head))
            head = parents[head]
    return keep


async def copy_history(saver, source: str, target: str, checkpoint_id: str) -> dict[str, int]:
    """Copy the history that root checkpoint `checkpoint_id` of `source` depends on to the empty thread
    `target`, with every pending write of those checkpoints. Atomic: all rows or none. Executes no graph."""
    await saver.setup()
    conn = saver.conn
    async with saver.lock:
        await _verify(conn)
        async with conn.execute("SELECT checkpoint_ns, checkpoint_id, parent_checkpoint_id FROM checkpoints WHERE thread_id=?",
                                (source,)) as cur:
            keep = _lineage(await cur.fetchall(), checkpoint_id)
        async with conn.execute("SELECT 1 FROM checkpoints WHERE thread_id=? LIMIT 1", (target,)) as cur:
            if await cur.fetchone():
                raise SchemaMismatch(f"Fork target {target} already has checkpoints")
        counts = {"checkpoints": 0, "writes": 0, "namespaces": len({ns for ns, _ in keep})}
        try:
            for ns, cid in keep:
                cur = await conn.execute(
                    f"INSERT INTO checkpoints({', '.join(_CHECKPOINTS)}) SELECT ?, {', '.join(_CHECKPOINTS[1:])} "
                    "FROM checkpoints WHERE thread_id=? AND checkpoint_ns=? AND checkpoint_id=?", (target, source, ns, cid))
                counts["checkpoints"] += cur.rowcount
                cur = await conn.execute(
                    f"INSERT INTO writes({', '.join(_WRITES)}) SELECT ?, {', '.join(_WRITES[1:])} "
                    "FROM writes WHERE thread_id=? AND checkpoint_ns=? AND checkpoint_id=?", (target, source, ns, cid))
                counts["writes"] += cur.rowcount
            await conn.commit()
        except BaseException:
            await conn.rollback()
            raise
    if counts["checkpoints"] != len(keep):
        raise SchemaMismatch("Checkpoint rows changed while they were copied")
    return counts


async def stats(saver, thread_id: str | None = None) -> dict[str, int]:
    """Counts and stored bytes of native checkpoints, for inspection only."""
    await saver.setup()
    where, args = ("WHERE thread_id=?", (thread_id,)) if thread_id is not None else ("", ())
    out = {}
    async with saver.lock:
        await _verify(saver.conn)
        for name, table, column in (("checkpoints", "checkpoints", "checkpoint"), ("writes", "writes", "value")):
            async with saver.conn.execute(f"SELECT COUNT(*), COALESCE(SUM(LENGTH({column})), 0), COUNT(DISTINCT thread_id) FROM {table} {where}", args) as cur:
                count, size, threads = await cur.fetchone()
            out[name], out[name + "_bytes"] = count, size
            if name == "checkpoints":
                out["threads"] = threads
    return out
