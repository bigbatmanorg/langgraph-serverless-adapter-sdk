"""R15: a data root written by 0.2.0.dev0 (tests/fixtures/root-0.2.0.dev0.tar.gz, built by the baseline SDK
itself) upgrades in place without losing native history, pending approvals or shared Store data."""
import json
import sqlite3
import tarfile
from pathlib import Path
import pytest
from langchain_core.messages import ToolMessage
from langgraph_serverless_adapter import Adapter, SchemaMismatch, ThreadNotFound
from langgraph_serverless_adapter import _oslock
from langgraph_serverless_adapter.db import ORPHANED
from langgraph_serverless_adapter.threads import NAMESPACE
from .fixtures.make_legacy_root import agent
from .native_support import prompt, text_of, pending, decision

pytestmark = pytest.mark.native
FIXTURE = Path(__file__).parent / "fixtures" / "root-0.2.0.dev0.tar.gz"


@pytest.fixture
def legacy(tmp_path):
    root = tmp_path / "root"; root.mkdir()
    with tarfile.open(FIXTURE) as archive:
        archive.extractall(root, filter="data")
    return root, json.loads((root / "fixture.json").read_text())


def native_rows(root):
    db = sqlite3.connect(root / "checkpoints.sqlite")
    try:
        return (db.execute("SELECT thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, type, checkpoint, metadata FROM checkpoints ORDER BY 1, 2, 3").fetchall(),
                db.execute("SELECT * FROM writes ORDER BY 1, 2, 3, 4, 6").fetchall())
    finally:
        db.close()


async def test_upgrade_of_a_0_2_root(legacy):
    root, ids = legacy
    before = native_rows(root)
    assert len(before[0]) > 10 and not (root / "runtime.sqlite").exists()
    async with Adapter.open(root) as c:
        c.agents.register("agent", agent(c))
        threads = {t.id: t for t in await c.threads.list()}
        assert set(threads) == {ids[k] for k in ("conversation", "approval", "empty", "crashed", "doomed")}
        conversation, approval = threads[ids["conversation"]], threads[ids["approval"]]
        assert (conversation.title, conversation.metadata, conversation.agent, conversation.status) == ("Conversation", {"project": "x", "n": 1}, "agent", "idle")
        assert all(t.created_at == ids["created_at"][t.id] for t in threads.values()), "original timestamps"
        assert (approval.status, threads[ids["empty"]].status) == ("interrupted", "idle")
        # a row a dead 0.2 process left busy is an error now, durably, and the filter agrees
        crashed = threads[ids["crashed"]]
        assert (crashed.status, crashed.error) == ("error", ORPHANED) and [t.id for t in await c.threads.list(status="error")] == [crashed.id]
        assert threads[ids["doomed"]].deleting and [t.id for t in await c.threads.list(filter={"deleting": True})] == [ids["doomed"]]
        assert [t.id for t in await c.threads.list(metadata={"project": "x"})] == [conversation.id]
        # native history is untouched, byte for byte, and reads as before
        assert native_rows(root) == before
        state = await c.threads.get_state(conversation.id)
        assert [text_of(m) for m in state.values["messages"]] == ["first", "answer: first", "second", "answer: first | second"]
        assert len(await c.threads.get_history(conversation.id, limit=None)) == len({r[2] for r in before[0] if r[0] == conversation.id})
        # no run history is invented for what 0.2 never recorded
        assert await c.runs.list() == [] and all(t.last_run_id is None for t in threads.values())
        # the shared native Store keeps the application's data and loses only the retired catalogue
        assert (await c.store.aget(("user", "memory"), "favourite")).value == {"colour": "green"}
        assert (await c.store.aget(("user", "memory", "nested"), "k")).value == {"v": [1, 2, 3]}
        assert await c.store.asearch(NAMESPACE, limit=10) == []
        # provenance, unknown fields and the backup taken before the switch
        row = c._db.one("SELECT origin, extra FROM threads WHERE id=?", conversation.id)
        marker = c._db.meta("legacy_import:" + c._db.namespace)
        assert (row["origin"], json.loads(row["extra"])) == ("legacy-0.2", {"pinned": True}) and marker["threads"] == 5
        backup = sqlite3.connect(marker["backup"])
        assert backup.execute("SELECT COUNT(*) FROM store WHERE prefix=?", (".".join(NAMESPACE),)).fetchone()[0] == 5
        backup.close()
        assert c._db.conn.execute("PRAGMA user_version").fetchone()[0] == 1 and c.diagnostics()["schema_version"] == 1
        # the old pending approval is still a valid native interrupt; answering it is the first recorded run
        waiting = await c.threads.get_pending_interrupts(approval.id)
        assert waiting.interrupts and waiting.run_id is None and waiting.checkpoint_id
        result = await c.runs.resume(approval.id, decision(await c.threads.get_state(approval.id), "approve"), checkpoint_id=waiting.checkpoint_id)
        assert [m.content for m in result["messages"] if isinstance(m, ToolMessage)] == ["recorded alpha"]
        (run,) = await c.runs.list(thread_id=approval.id)
        assert (run.kind, run.state, run.predecessor_id) == ("resume", "succeeded", None) and (await c.threads.get(approval.id)).status == "idle"
        # old conversations continue; the crashed thread takes a new turn; the half deletion finishes
        r = await c.runs.invoke(conversation.id, prompt("third"))
        assert text_of(r["messages"][-1]) == "answer: first | second | third"
        assert text_of((await c.runs.invoke(crashed.id, prompt("again")))["messages"][-1]) == "answer: before the crash | again"
        await c.threads.delete(ids["doomed"])
        with pytest.raises(ThreadNotFound): await c.threads.get(ids["doomed"])
        fork = await c.threads.fork(conversation.id)  # new features work on migrated history
        assert (await c.threads.get_state(fork.id)).values == (await c.threads.get_state(conversation.id)).values
    # a second open migrates nothing again and does not resurrect what was deleted since
    async with Adapter.open(root) as c:
        c.agents.register("agent", agent(c))
        assert len(await c.threads.list()) == 5 and ids["doomed"] not in [t.id for t in await c.threads.list()]
        assert len(list((root / "backups").iterdir())) == 1
        assert len((await c.threads.get_state(ids["conversation"])).values["messages"]) == 6
    async with Adapter.open(root, namespace=("elsewhere",)) as c:
        assert await c.threads.list() == [], "other namespaces of the root do not see the migrated catalogue"


async def test_interrupted_migration_is_finished_by_the_next_open(legacy, monkeypatch):
    root, ids = legacy
    from langgraph.store.sqlite.aio import AsyncSqliteStore
    original, calls = AsyncSqliteStore.adelete, []
    # 1. failure before the switch commits: nothing was imported, the old catalogue is intact
    from langgraph_serverless_adapter.db import RuntimeStore
    real_meta = RuntimeStore.set_meta
    def failing_meta(self, key, value):
        if key.startswith("legacy_import:"): raise OSError("injected before the marker")
        return real_meta(self, key, value)
    monkeypatch.setattr(RuntimeStore, "set_meta", failing_meta)
    with pytest.raises(OSError):
        async with Adapter.open(root): pass
    monkeypatch.setattr(RuntimeStore, "set_meta", real_meta)
    raw = sqlite3.connect(root / "runtime.sqlite")
    assert raw.execute("SELECT COUNT(*) FROM threads").fetchone()[0] == 0 and raw.execute("SELECT COUNT(*) FROM meta").fetchone()[0] == 0
    raw.close()
    # 2. the process dies after the switch, half way through retiring the old rows
    async def dying(self, namespace, key):
        calls.append(key)
        if len(calls) == 3: raise KeyboardInterrupt("process killed (injected)")
        return await original(self, namespace, key)
    monkeypatch.setattr(AsyncSqliteStore, "adelete", dying)
    with pytest.raises(KeyboardInterrupt):
        async with Adapter.open(root): pass
    monkeypatch.setattr(AsyncSqliteStore, "adelete", original)
    raw = sqlite3.connect(root / "store.sqlite")
    assert raw.execute("SELECT COUNT(*) FROM store WHERE prefix=?", (".".join(NAMESPACE),)).fetchone()[0] == 3
    raw.close()
    async with Adapter.open(root) as c:
        c.agents.register("agent", agent(c))
        assert len(await c.threads.list()) == 5 and await c.store.asearch(NAMESPACE, limit=10) == []
        assert pending(await c.threads.get_state(ids["approval"])) and c._db.meta("legacy_import:" + c._db.namespace)["threads"] == 5
        await c.threads.delete(ids["empty"])
    async with Adapter.open(root) as c:  # repeatable; the deleted thread stays deleted
        assert len(await c.threads.list()) == 4 and len(list((root / "backups").iterdir())) == 2


async def test_mixed_versions_are_refused(legacy, tmp_path):
    root, ids = legacy
    # an older SDK process is running a thread of this root right now
    held = _oslock.try_lock(root / "locks" / f"{ids['conversation']}.lock")
    try:
        with pytest.raises(SchemaMismatch, match="older SDK"):
            async with Adapter.open(root): pass
    finally:
        _oslock.unlock(held)
    raw = sqlite3.connect(root / "store.sqlite")
    assert raw.execute("SELECT COUNT(*) FROM store WHERE prefix=?", (".".join(NAMESPACE),)).fetchone()[0] == 5, "nothing was moved"
    raw.close()
    async with Adapter.open(root) as c:
        assert len(await c.threads.list()) == 5
        # an older SDK writes into the retired catalogue after the migration
        await c.store.aput(NAMESPACE, "7b7b7b7b-0000-4000-8000-000000000000", {
            "id": "7b7b7b7b-0000-4000-8000-000000000000", "agent": "agent", "title": "late", "metadata": {},
            "created_at": "2999-01-01T00:00:00+00:00", "updated_at": "2999-01-01T00:00:00+00:00", "deleting": False, "status": "idle", "error": ""})
    with pytest.raises(SchemaMismatch, match="older SDK version is using it"):
        async with Adapter.open(root): pass
    # a root migrated by a newer SDK is refused by this one
    fresh = tmp_path / "fresh"
    async with Adapter.open(fresh): pass
    raw = sqlite3.connect(fresh / "runtime.sqlite"); raw.execute("PRAGMA user_version=99"); raw.commit(); raw.close()
    with pytest.raises(SchemaMismatch, match="schema 99"):
        async with Adapter.open(fresh): pass
    # an unexpected native checkpoint schema stops the raw copy helper instead of guessing
    other = tmp_path / "other"
    async with Adapter.open(other) as c:
        c.agents.register("agent", agent(c))
        t = await c.threads.create("agent"); await c.runs.invoke(t.id, prompt("x"))
        await c.checkpointer.conn.execute("ALTER TABLE writes ADD COLUMN future TEXT"); await c.checkpointer.conn.commit()
        with pytest.raises(SchemaMismatch, match="has columns"): await c.threads.fork(t.id)
        assert len(await c.threads.list()) == 1 and not await c.runs.busy(t.id)
        with pytest.raises(SchemaMismatch): await c.maintenance.inspect()
