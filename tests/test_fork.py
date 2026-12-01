"""R13, R14: exact independent thread forks and bounded native history. Real Deep Agents graphs (delta-backed
`messages` and `files`), a real plain LangGraph graph with a stateful subgraph, the native SQLite checkpointer."""
import asyncio
import operator
from typing import Annotated, TypedDict
import pytest
from langchain_core.messages import AIMessage
from langchain_core.tools import tool
from langgraph.graph import StateGraph, START, END
from langgraph_serverless_adapter import (Adapter, AdapterError, CheckpointNotFound, ThreadBusy, ThreadNotFound, UnsafeFork)
from .native_support import graph, prompt, call, text_of, last_tools, human_texts, pending, decision

pytestmark = pytest.mark.native


def writer(counter):
    """'write NAME' makes the agent store a file in graph state, then answer; anything else is answered."""
    def script(messages):
        counter.append(1)
        last = human_texts(messages)[-1]
        if last.startswith("write ") and not last_tools(messages):
            name = last.split()[1]
            return call("write_file", file_path=f"/{name}.txt", content=f"content of {name}")
        return AIMessage(content=f"done {len(human_texts(messages))}: {last}")
    return script


def texts(state):
    return [text_of(m) for m in state.values["messages"] if m.type in ("human", "ai") and text_of(m)]


async def rows(client, thread_id):
    async with client.checkpointer.conn.execute(
            "SELECT checkpoint_ns, checkpoint_id, parent_checkpoint_id, checkpoint, metadata FROM checkpoints WHERE thread_id=?", (thread_id,)) as cur:
        checkpoints = await cur.fetchall()
    async with client.checkpointer.conn.execute("SELECT checkpoint_ns, checkpoint_id, task_id, idx, channel, value FROM writes WHERE thread_id=?", (thread_id,)) as cur:
        writes = await cur.fetchall()
    return checkpoints, writes


async def build(c, calls):
    """Three turns, then an edit from the end of turn one: two divergent branches with different files."""
    c.agents.register("agent", graph(c, script=writer(calls)))
    t = await c.threads.create("agent", title="source", metadata={"project": "p"})
    for text in ("write a", "write b", "third"):
        await c.runs.invoke(t.id, prompt(text))
    history = await c.threads.get_history(t.id, limit=None)
    done = [s for s in history if not s.next]
    end1 = next(s for s in done if texts(s) == ["write a", "done 1: write a"])
    end2 = next(s for s in done if len(texts(s)) == 4)
    await c.runs.invoke(t.id, prompt("write c"), config=end1.config)  # the edit branch becomes the head
    return t, end1, end2


async def test_fork_latest_historical_and_divergent(tmp_path):
    calls = []
    cid = lambda s: s.config["configurable"]["checkpoint_id"]
    async with Adapter.open(tmp_path) as c:
        t, end1, end2 = await build(c, calls)
        head = await c.threads.get_state(t.id)
        assert sorted(head.values["files"]) == ["/a.txt", "/c.txt"] and texts(head)[-1] == "done 2: write c"
        before_rows, before_calls, before_runs = await rows(c, t.id), len(calls), len(await c.runs.list())
        source_history = [cid(s) for s in await c.threads.get_history(t.id, limit=None)]

        latest = await c.threads.fork(t.id)
        old = await c.threads.fork(t.id, checkpoint_id=cid(end2), title="from turn two", metadata={"k": 1}, fork_metadata={"why": "compare"})
        first = await c.threads.fork(t.id, checkpoint_id=cid(end1))
        # no graph, model or tool ran, no run was recorded, and the source is byte for byte what it was
        assert len(calls) == before_calls and len(await c.runs.list()) == before_runs and await rows(c, t.id) == before_rows
        assert (latest.title, latest.metadata, latest.agent, latest.status) == ("source", {"project": "p"}, "agent", "idle")
        assert (old.title, old.metadata, old.parent_id, old.parent_checkpoint_id) == ("from turn two", {"k": 1}, t.id, cid(end2))
        assert latest.parent_checkpoint_id == cid(head) and len({t.id, latest.id, old.id, first.id}) == 4

        # exact materialized values of the selected checkpoint, including both delta-backed channels
        for target, expected in ((latest, head), (old, end2), (first, end1)):
            state = await c.threads.get_state(target.id)
            assert state.values == expected.values and not state.next and cid(state) == cid(expected)
            assert state.values["messages"] and state.values["files"]
        assert sorted((await c.threads.get_state(old.id)).values["files"]) == ["/a.txt", "/b.txt"]
        assert texts(await c.threads.get_state(old.id)) == ["write a", "done 1: write a", "write b", "done 2: write b"]

        # only the selected checkpoint's own ancestry: nothing of the other branch, nothing newer
        chain = {}
        for s in await c.threads.get_history(t.id, limit=None):
            chain[cid(s)] = s.parent_config["configurable"]["checkpoint_id"] if s.parent_config else None
        def ancestors(leaf):
            out = []
            while leaf: out.append(leaf); leaf = chain[leaf]
            return out
        for target, expected in ((latest, head), (old, end2), (first, end1)):
            got = [cid(s) for s in await c.threads.get_history(target.id, limit=None)]
            assert got == ancestors(cid(expected)) and got[0] == cid(expected) and set(got) < set(source_history)
            copied, written = await rows(c, target.id)
            source_writes = {(w[0], w[1], w[2], w[3]): (w[4], w[5]) for w in before_rows[1]}
            assert {r[1] for r in copied} == set(got) and written, "pending writes of the ancestry travel with it"
            assert all(w[1] in got and source_writes[(w[0], w[1], w[2], w[3])] == (w[4], w[5]) for w in written)
            assert len(written) == sum(1 for w in before_rows[1] if w[1] in got)
            # nothing in the copy refers to the source thread
            assert not any(t.id.encode() in bytes(r[3] or b"") + bytes(r[4] or b"") for r in copied)
        branch_only = set(ancestors(cid(end2))) - set(ancestors(cid(head)))
        assert branch_only and not branch_only & {cid(s) for s in await c.threads.get_history(latest.id, limit=None)}

        # lineage
        ancestry = await c.threads.get_ancestry(old.id)
        assert [(a.thread_id, a.checkpoint_id, a.exists, a.metadata) for a in ancestry] == [(t.id, cid(end2), True, {"why": "compare"})]
        assert await c.threads.get_ancestry(t.id) == [] and [x.id for x in await c.threads.list(parent_id=t.id)] == [first.id, old.id, latest.id]

        # independent futures, concurrently, each from its own state
        results = await asyncio.gather(c.runs.invoke(t.id, prompt("source next")), c.runs.invoke(old.id, prompt("write d")),
                                       c.runs.invoke(latest.id, prompt("latest next")))
        assert texts(await c.threads.get_state(t.id))[-1] == "done 3: source next"
        assert sorted(results[1]["files"]) == ["/a.txt", "/b.txt", "/d.txt"] and sorted(results[2]["files"]) == ["/a.txt", "/c.txt"]
        assert texts(await c.threads.get_state(first.id)) == ["write a", "done 1: write a"], "an untouched fork stays where it was"
        assert sorted((await c.threads.get_state(t.id)).values["files"]) == ["/a.txt", "/c.txt"]

        # a fork of a fork, then the middle and the root disappear
        grandchild = await c.threads.fork(old.id)
        await c.threads.delete(t.id); await c.threads.delete(old.id)
        assert [(a.thread_id, a.exists) for a in await c.threads.get_ancestry(grandchild.id)] == [(old.id, False), (t.id, False)]
        assert (await c.threads.get(grandchild.id)).parent_id == old.id
    # the source is gone and the process "restarted": the forks rebuild their state alone and keep working
    async with Adapter.open(tmp_path) as c:
        c.agents.register("agent", graph(c, script=writer(calls)))
        with pytest.raises(ThreadNotFound): await c.threads.get(t.id)
        assert (await rows(c, t.id)) == ([], [])
        state = await c.threads.get_state(grandchild.id)
        assert sorted(state.values["files"]) == ["/a.txt", "/b.txt", "/d.txt"] and state.values["files"]["/d.txt"]
        assert (await c.threads.get_state(first.id)).values == end1.values
        r = await c.runs.invoke(first.id, prompt("write e"))
        assert sorted(r["files"]) == ["/a.txt", "/e.txt"] and texts(await c.threads.get_state(first.id))[-1] == "done 2: write e"
        late = await c.threads.fork(grandchild.id)  # forking after a restart
        assert (await c.threads.get_state(late.id)).values == state.values
        assert [a.thread_id for a in await c.threads.get_ancestry(late.id)] == [grandchild.id, old.id, t.id]


async def test_fork_refuses_unsafe_checkpoints_and_cleans_up(tmp_path):
    effects = []
    @tool
    def record(value: str) -> str:
        """Record a value."""
        effects.append(value); return "recorded"
    def script(m):
        return AIMessage(content="done") if last_tools(m) else call("record", value="x")
    async with Adapter.open(tmp_path) as c:
        c.agents.register("agent", graph(c, script=script, tools=[record], interrupt_on={"record": True}))
        c.agents.register("reader", graph(c))
        visible = lambda: c._db.one("SELECT COUNT(*) FROM threads")[0]
        t = await c.threads.create("agent")
        # an empty thread forks to an empty thread
        empty = await c.threads.fork(t.id, title="empty")
        assert (await c.threads.get_checkpoint(empty.id)) is None and empty.parent_id == t.id and empty.parent_checkpoint_id is None
        await c.runs.invoke(t.id, prompt("go"))
        waiting = await c.threads.get_state(t.id)
        assert pending(waiting) and not effects
        other = await c.threads.create("agent"); await c.runs.invoke(other.id, prompt("go"))
        count = visible()
        # a pending approval is not cloned: its decision would authorize the tool twice
        with pytest.raises(UnsafeFork, match="not completed"): await c.threads.fork(t.id)
        mid = [s for s in await c.threads.get_history(t.id) if s.next]
        for snapshot in mid:
            with pytest.raises(UnsafeFork): await c.threads.fork(t.id, checkpoint_id=snapshot.config["configurable"]["checkpoint_id"])
        with pytest.raises(CheckpointNotFound): await c.threads.fork(t.id, checkpoint_id="1f000000-0000-6000-8000-000000000000")
        foreign = (await c.threads.get_checkpoint(other.id)).config["configurable"]["checkpoint_id"]
        with pytest.raises(CheckpointNotFound): await c.threads.fork(t.id, checkpoint_id=foreign)
        with pytest.raises(ThreadNotFound): await c.threads.fork("00000000-0000-4000-8000-000000000000")
        assert visible() == count and not effects and not await c.runs.busy(t.id), "a refused fork leaves no target at all"
        # once answered, the completed checkpoint forks; the tool ran exactly once and is not repeated by the fork
        await c.runs.resume(t.id, decision(waiting, "approve"))
        done = await c.threads.fork(t.id)
        assert effects == ["x"] and (await c.threads.get_state(done.id)).values == (await c.threads.get_state(t.id)).values
        # through another registered graph with a compatible state schema
        read = await c.threads.fork(t.id, agent="reader")
        assert read.agent == "reader" and (await c.threads.get_state(read.id)).values["messages"] == (await c.threads.get_state(t.id)).values["messages"]
        # the source must not be running, and stays claimed for nobody afterwards
        release, entered = asyncio.Event(), asyncio.Event()
        @tool
        async def hold(value: str) -> str:
            """Wait."""
            entered.set(); await release.wait(); return value
        c.agents.register("holder", graph(c, script=lambda m: AIMessage(content="ok") if last_tools(m) else call("hold", value="x"), tools=[hold]))
        busy = await c.threads.create("holder")
        run = asyncio.create_task(c.runs.invoke(busy.id, prompt("go"))); await asyncio.wait_for(entered.wait(), 30)
        with pytest.raises(ThreadBusy): await c.threads.fork(busy.id)
        release.set(); await run
        # a failure between the copy and its validation removes the hidden target; a retry then succeeds
        count = visible()
        def broken(): raise OSError("injected after copy")
        c._faults["fork.copied"] = broken
        with pytest.raises(OSError): await c.threads.fork(t.id)
        del c._faults["fork.copied"]
        async with c.checkpointer.conn.execute("SELECT COUNT(DISTINCT thread_id) FROM checkpoints") as cur:
            threads_with_history = (await cur.fetchone())[0]
        assert visible() == count and threads_with_history == 5 and c._db.one("SELECT COUNT(*) FROM claims")[0] == 0
        assert (await c.threads.get_state((await c.threads.fork(t.id)).id)).values == (await c.threads.get_state(t.id)).values
        # a copy that does not reproduce the source is discarded instead of being offered
        c._faults["fork.copied"] = lambda: c.checkpointer.conn.execute("DELETE FROM writes WHERE thread_id NOT IN (?, ?, ?, ?, ?, ?, ?)",
                                                                       (t.id, empty.id, other.id, done.id, read.id, busy.id, "x"))
        count = visible()
        with pytest.raises(AdapterError, match="does not reproduce"): await c.threads.fork(t.id)
        assert visible() == count


class Inner(TypedDict):
    notes: Annotated[list, operator.add]

class Outer(TypedDict):
    log: Annotated[list, operator.add]
    notes: Annotated[list, operator.add]


def nested(c):
    sub = StateGraph(Inner)
    sub.add_node("inner", lambda s: {"notes": [f"n{len(s['notes'])}"]}); sub.add_edge(START, "inner"); sub.add_edge("inner", END)
    outer = StateGraph(Outer)
    outer.add_node("a", lambda s: {"log": ["a"]}); outer.add_node("sub", sub.compile(checkpointer=True))  # the subgraph keeps its own checkpoints
    outer.add_edge(START, "a"); outer.add_edge("a", "sub"); outer.add_edge("sub", END)
    return outer.compile(checkpointer=c.checkpointer, store=c.store)


async def test_fork_carries_nested_subgraph_state(tmp_path):
    """A plain LangGraph graph (no Deep Agents) whose subgraph has persistent state in its own checkpoint
    namespace. A fork continues exactly like native time travel from the same checkpoint of the source."""
    cid = lambda s: s.config["configurable"]["checkpoint_id"]
    async with Adapter.open(tmp_path) as c:
        c.agents.register("nested", nested(c))
        t = await c.threads.create("nested")
        first = await c.runs.invoke(t.id, {"log": ["in0"]}); second = await c.runs.invoke(t.id, {"log": ["in1"]})
        third = await c.runs.invoke(t.id, {"log": ["in2"]})
        assert second != first and third != second, "the subgraph's own state shapes the result"
        done = [s for s in await c.threads.get_history(t.id, limit=None) if not s.next]
        end1, end2 = done[-1], done[-2]
        assert end1.values == first and end2.values == second
        source_rows = await rows(c, t.id)
        for snapshot, expected_next in ((end1, second), (end2, third)):
            fork = await c.threads.fork(t.id, checkpoint_id=cid(snapshot))
            copied, _ = await rows(c, fork.id)
            assert {r[0] for r in copied} == {"", "sub"} and all(r[1] < cid(snapshot) for r in copied if r[0] == "sub")
            assert (await c.threads.get_state(fork.id)).values == snapshot.values
            # the same new input gives what the source produced from that point
            assert await c.runs.invoke(fork.id, {"log": [expected_next["log"][-2]]}) == expected_next
        assert await rows(c, t.id) == source_rows
        # Native same-thread time travel with new input does not do this: there the subgraph continues from its
        # newest checkpoint of any branch. The fork has only what existed when its checkpoint was written.
        assert await c.runs.invoke(t.id, {"log": ["in1"]}, config=end1.config) != second


async def test_bounded_history_pages(tmp_path):
    cid = lambda s: s.config["configurable"]["checkpoint_id"]
    async with Adapter.open(tmp_path) as c:
        c.agents.register("agent", graph(c)); c.agents.register("reader", graph(c))
        t = await c.threads.create("agent")
        for i in range(6): await c.runs.invoke(t.id, prompt(f"m{i}"))
        everything = [cid(s) for s in await c.threads.get_history(t.id, limit=None)]
        assert len(everything) > 12 and len(await c.threads.get_history(t.id)) == len(everything)
        assert [cid(s) for s in await c.threads.get_history(t.id, limit=4)] == everything[:4]
        # the default is bounded
        import inspect
        assert inspect.signature(c.threads.get_history).parameters["limit"].default == 100
        seen, cursor, pages = [], None, 0
        while True:
            page = await c.threads.history_page(t.id, limit=5, before=cursor)
            assert len(page.items) <= 5
            seen += [cid(s) for s in page.items]; cursor = page.next_cursor; pages += 1
            if pages == 1: await c.runs.invoke(t.id, prompt("while paging"))  # newer checkpoints do not disturb the cursor
            if cursor is None: break
        assert seen == everything and pages >= 3
        assert [cid(s) async for s in c.threads.iter_history(t.id, page_size=4, before=everything[2])] == everything[3:]
        # without the thread's agent: through a reader graph, or raw from the checkpointer
        c.agents.unregister("agent")
        latest = [cid(s) for s in (await c.threads.history_page(t.id, limit=3, agent="reader")).items]
        raw = await c.threads.checkpoints_page(t.id, limit=3)
        assert [x.config["configurable"]["checkpoint_id"] for x in raw.items] == latest and raw.next_cursor == latest[-1]
        total = len(await c.threads.get_history(t.id, limit=None, agent="reader"))
        rest = await c.threads.checkpoints_page(t.id, limit=500, before=raw.next_cursor)
        assert total > len(everything) and len(rest.items) == total - 3 and rest.next_cursor is None
        with pytest.raises(ValueError): await c.threads.history_page(t.id, limit=0)
        with pytest.raises(ThreadNotFound): await c.threads.checkpoints_page("00000000-0000-4000-8000-000000000000")
        # history of a fork, after a restart
        c.agents.register("agent", graph(c))
        fork = await c.threads.fork(t.id)
    async with Adapter.open(tmp_path) as c:
        c.agents.register("agent", graph(c))
        forked = [cid(s) for s in await c.threads.get_history(fork.id, limit=None)]
        assert forked and forked[0] == (await c.threads.get(fork.id)).parent_checkpoint_id
        page = await c.threads.history_page(fork.id, limit=2)
        assert [cid(s) for s in page.items] == forked[:2] and page.next_cursor == forked[1]


async def test_maintenance_inspect_and_backup(tmp_path):
    async with Adapter.open(tmp_path / "data") as c:
        c.agents.register("agent", graph(c))
        t = await c.threads.create("agent"); other = await c.threads.create("agent")
        for i in range(3): await c.runs.invoke(t.id, prompt(f"m{i}"))
        await c.runs.invoke(other.id, prompt("x"))
        await c.store.aput(("user", "memory"), "k", {"fact": "kept"})
        report = await c.maintenance.inspect()
        one = await c.maintenance.inspect(t.id)
        assert report["checkpoints"]["threads"] == 2 and report["checkpoints"]["checkpoints"] > one["checkpoints"]["checkpoints"] > 0
        assert one["checkpoints"]["checkpoints_bytes"] > 0 and one["checkpoints"]["writes"] > 0 and report["runs"] == {"succeeded": 4}
        before = (await c.threads.get_state(t.id)).values
        # run and event retention leaves native state alone
        await c.maintenance.prune_runs(keep_per_thread=1, dry_run=False); await c.maintenance.prune_events(older_than=0, dry_run=False)
        assert (await c.threads.get_state(t.id)).values == before and len(await c.runs.list(thread_id=t.id)) == 1
        copies = await c.maintenance.backup(tmp_path / "backup")
        assert sorted(copies) == ["checkpoints", "runtime", "store"]
        # whole-thread reclamation
        await c.threads.delete(t.id)
        after = await c.maintenance.inspect()
        assert after["checkpoints"]["threads"] == 1 and after["checkpoints"]["checkpoints"] == report["checkpoints"]["checkpoints"] - one["checkpoints"]["checkpoints"]
    # the backup is a complete, openable data root of its own
    import shutil
    restored = tmp_path / "restored"; restored.mkdir()
    for name, path in copies.items(): shutil.copy(path, restored / f"{name}.sqlite")
    async with Adapter.open(restored) as c:
        c.agents.register("agent", graph(c))
        assert (await c.threads.get_state(t.id)).values == before and (await c.store.aget(("user", "memory"), "k")).value == {"fact": "kept"}
        assert (await c.runs.invoke(t.id, prompt("after restore")))["messages"][-1].content.endswith("after restore")
