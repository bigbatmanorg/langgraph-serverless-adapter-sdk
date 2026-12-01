"""Native behavioural acceptance. No mock graph, checkpointer, Store or tools."""
import asyncio
import sys
from contextlib import aclosing
from pathlib import Path
import pytest
from deepagents.backends import FilesystemBackend, LocalShellBackend
from langchain.agents.middleware import AgentMiddleware
from langchain_core.messages import AIMessage, AIMessageChunk, ToolMessage
from langchain_core.tools import tool
from langgraph.types import Command
from langgraph_serverless_adapter import Adapter, ThreadBusy, ThreadNotFound, PendingInterrupt, RunStopped
from .native_support import Scripted, graph, prompt, call, text_of, messages_in, last_tools, human_texts, pending, decision

pytestmark = pytest.mark.native

async def register(client, **kwargs):
    g = graph(client, **kwargs)
    client.agents.register("agent", g)
    return await client.threads.create("agent")

async def test_native_invoke(tmp_path):
    async with Adapter.open(tmp_path) as c:
        t = await register(c)
        result = await c.runs.invoke(t.id, prompt("hello"))
        assert text_of(result["messages"][-1]) == "hello"
        state = await c.threads.get_state(t.id)
        assert text_of(state.values["messages"][-1]) == "hello"
        assert not state.next
        history = await c.threads.get_history(t.id, limit=3)
        assert history and history[0].config["configurable"]["thread_id"] == t.id

async def test_thread_lifecycle(tmp_path):
    async with Adapter.open(tmp_path) as c:
        t = await register(c)
        empty = await c.threads.create("agent", title="empty", metadata={"path":"/example"})
        assert {x.id for x in await c.threads.list()} == {t.id, empty.id}
        assert len(await c.threads.list(limit=1)) == 1
        assert (await c.threads.update(empty.id, title="changed")).title == "changed"
        await c.runs.invoke(t.id, prompt("message"))
    async with Adapter.open(tmp_path) as c:
        c.agents.register("agent", graph(c))
        assert (await c.threads.get(empty.id)).metadata == {"path":"/example"}
        assert (await c.threads.get(empty.id)).title == "changed"
        await c.threads.delete(empty.id)
        await c.threads.delete(t.id)
        assert not await c.threads.list()
        assert await c.checkpointer.aget_tuple({"configurable":{"thread_id":t.id}}) is None
        with pytest.raises(ThreadNotFound): await c.threads.get(t.id)

async def test_multiturn_and_isolation(tmp_path):
    async with Adapter.open(tmp_path) as c:
        t = await register(c)
        u = await c.threads.create("agent")
        await c.runs.invoke(t.id, prompt("alpha"))
        b = await c.runs.invoke(t.id, prompt("beta"))
        assert text_of(b["messages"][-1]) == "alpha | beta"
        other = await c.runs.invoke(u.id, prompt("gamma"))
        assert text_of(other["messages"][-1]) == "gamma"

async def test_stream_tokens(tmp_path):
    async with Adapter.open(tmp_path) as c:
        t = await register(c, model=Scripted(script=lambda m: AIMessage(content="incremental streaming response"), delay=.03))
        chunks = []
        async with aclosing(c.runs.stream(t.id, prompt("stream"))) as stream:
            async for part in stream:
                assert {"type", "ns", "data"} <= set(part)
                for m in messages_in(part) if part["type"] == "messages" else []:
                    if isinstance(m, AIMessageChunk) and text_of(m):
                        if not chunks:
                            assert t.id in c.runs.active(), "first token was buffered until completion"
                        chunks.append(text_of(m))
        assert len(chunks) >= 2 and "incremental streaming response" in "".join(chunks)
        assert not c.runs.active()

async def test_tool_stream(tmp_path):
    work = tmp_path / "work"; work.mkdir()
    def script(messages):
        tools = last_tools(messages)
        if not tools: return call("write_file", file_path="/answer.txt", content="verified")
        return AIMessage(content="done")
    async with Adapter.open(tmp_path / "data") as c:
        t = await register(c, script=script, backend=FilesystemBackend(root_dir=work, virtual_mode=True))
        parts = [p async for p in c.runs.stream(t.id, prompt("write a file"))]
        assert (work / "answer.txt").read_text() == "verified"
        msgs = [m for p in parts for m in messages_in(p)]
        assert any(ca["name"] == "write_file" and ca["args"]["file_path"] == "/answer.txt" for m in msgs for ca in getattr(m,"tool_calls",[]))
        assert any(isinstance(m, ToolMessage) for m in msgs)

async def test_native_shell(tmp_path):
    import shlex
    work = tmp_path / "work"; work.mkdir()
    command = f'{shlex.quote(sys.executable)} -c "print(314159)"' if sys.platform != "win32" else f'"{sys.executable}" -c "print(314159)"'
    def script(messages):
        if not last_tools(messages): return call("execute", command=command)
        return AIMessage(content="done")
    async with Adapter.open(tmp_path / "data") as c:
        t = await register(c, script=script, backend=LocalShellBackend(root_dir=work, virtual_mode=True))
        result = await c.runs.invoke(t.id, prompt("run shell"))
        assert any(isinstance(m, ToolMessage) and "314159" in str(m.content) for m in result["messages"])

async def test_subagent(tmp_path):
    def parent(messages):
        if not last_tools(messages): return call("task", subagent_type="analyst", description="Return the child answer")
        return AIMessage(content="parent done")
    child = Scripted(script=lambda m: AIMessage(content="child answer"))
    async with Adapter.open(tmp_path) as c:
        t = await register(c, script=parent, subagents=[{"name":"analyst", "description":"Analysis", "system_prompt":"Return result", "model":child}])
        parts = [p async for p in c.runs.stream(t.id, prompt("delegate"))]
        child_parts = [p for p in parts if p["ns"]]
        assert child_parts
        assert "child answer" in "".join(text_of(m) for p in child_parts for m in messages_in(p))
        state = await c.threads.get_state(t.id)
        assert text_of(state.values["messages"][-1]) == "parent done"

@pytest.mark.parametrize("kind", ["approve", "reject", "edit"])
async def test_approval(tmp_path, kind):
    effects = []
    @tool
    def record(value: str) -> str:
        """Record a string for testing."""
        effects.append(value); return "recorded"
    def script(messages):
        return AIMessage(content="done") if last_tools(messages) else call("record", value="test")
    async with Adapter.open(tmp_path) as c:
        t = await register(c, script=script, tools=[record], interrupt_on={"record": True})
        await c.runs.invoke(t.id, prompt("record"))
        state = await c.threads.get_state(t.id)
        assert pending(state) and not effects
        with pytest.raises(PendingInterrupt): await c.runs.invoke(t.id, prompt("bypass"))
        response = decision(state, kind)
        waiting = await c.threads.get_pending_interrupts(t.id)
        first = await c.runs.get(waiting.run_id)
        assert first.state == "waiting_interrupt" and waiting.checkpoint_id == first.end_checkpoint_id == state.config["configurable"]["checkpoint_id"]
        if kind == "edit":  # native edit decision: the human changes the arguments
            response = {i.id: {"decisions": [{"type": "edit", "edited_action": {"name": "record", "args": {"value": "edited"}}}]} for i in pending(state)}
        from langgraph_serverless_adapter import StaleDecision
        with pytest.raises(StaleDecision): await c.runs.resume(t.id, response, checkpoint_id="1f000000-0000-6000-8000-000000000000")
        assert not effects, "a stale decision has no tool side effect"
        if kind == "approve":
            parts = [p async for p in c.runs.stream(t.id, Command(resume=response))]
            assert parts
        else:
            await c.runs.resume(t.id, response, checkpoint_id=waiting.checkpoint_id, run_id=waiting.run_id)
        assert effects == {"approve": ["test"], "reject": [], "edit": ["edited"]}[kind]
        assert not pending(await c.threads.get_state(t.id))
        with pytest.raises(PendingInterrupt): await c.runs.resume(t.id, response)
        answer = (await c.runs.list(thread_id=t.id))[0]
        assert (answer.kind, answer.predecessor_id, answer.state) == ("resume", first.id, "succeeded") and answer.id != first.id
        assert effects == {"approve": ["test"], "reject": [], "edit": ["edited"]}[kind], "a repeated decision executes nothing"

async def test_stop(tmp_path):
    async with Adapter.open(tmp_path) as c:
        t = await register(c, model=Scripted(script=lambda m: AIMessage(content="slow model" * 30), delay=.05))
        async with aclosing(c.runs.stream(t.id, prompt("slow"))) as stream:
            async for part in stream:
                if part["type"] == "messages" and any(isinstance(m, AIMessageChunk) and text_of(m) for m in messages_in(part)):
                    assert await c.runs.stop(t.id)
                    break
            else: pytest.fail("No streamed token")
            with pytest.raises(RunStopped):
                async for _ in stream: pass
        assert not c.runs.active()
        assert await c.threads.get_state(t.id) is not None

async def test_concurrency(tmp_path):
    entered = 0; both = asyncio.Event(); release = asyncio.Event()
    @tool
    async def barrier(value: str) -> str:
        """Wait at test barrier."""
        nonlocal entered
        entered += 1
        if entered == 2: both.set()
        await release.wait()
        return value
    def script(m): return AIMessage(content="done") if last_tools(m) else call("barrier", value="x")
    async with Adapter.open(tmp_path) as c:
        t = await register(c, script=script, tools=[barrier]); u = await c.threads.create("agent")
        a = asyncio.create_task(c.runs.invoke(t.id, prompt("one")))
        b = asyncio.create_task(c.runs.invoke(u.id, prompt("two")))
        try:
            await asyncio.wait_for(both.wait(), 30)
            with pytest.raises(ThreadBusy): await c.runs.invoke(t.id, prompt("overlap"))
        finally:
            release.set()
            results = await asyncio.gather(a,b)
        assert all(text_of(r["messages"][-1]) == "done" for r in results)

async def test_middleware_and_factory(tmp_path):
    seen = []
    class Observe(AgentMiddleware):
        async def abefore_model(self, state, runtime):
            seen.append(len(state["messages"]))
    async with Adapter.open(tmp_path) as c:
        async def factory(thread):
            return graph(c, script=lambda m: AIMessage(content=thread.metadata["answer"]), middleware=[Observe()])
        c.agents.register_factory("custom", factory)
        t = await c.threads.create("custom", metadata={"answer":"factory works"})
        r = await c.runs.invoke(t.id, prompt("test"))
        assert text_of(r["messages"][-1]) == "factory works" and seen

async def test_memory_and_store(tmp_path):
    work = tmp_path / "work"; work.mkdir(); (work / "AGENTS.md").write_text("MEMORY_MARKER_781\n")
    seen = []
    def script(messages):
        seen.extend(str(m.content) for m in messages)
        return AIMessage(content="ok")
    async with Adapter.open(tmp_path / "data") as c:
        t = await register(c, script=script, backend=FilesystemBackend(root_dir=work,virtual_mode=True), memory=["/AGENTS.md"])
        await c.runs.invoke(t.id, prompt("read instructions"))
        assert any("MEMORY_MARKER_781" in s for s in seen)
        await c.store.aput(("user","memory"), "k", {"fact":"retained"})
    async with Adapter.open(tmp_path / "data") as c:
        assert (await c.store.aget(("user","memory"), "k")).value == {"fact":"retained"}

async def test_mcp(tmp_path):
    from langchain_mcp_adapters.client import MultiServerMCPClient
    path = Path(__file__).with_name("mcp_server.py")
    client = MultiServerMCPClient({"local":{"command":sys.executable,"args":[str(path)],"transport":"stdio"}})
    tools = await client.get_tools()
    target = next(t for t in tools if t.name == "double_number")
    def script(m): return AIMessage(content="done") if last_tools(m) else call(target.name, number=21)
    async with Adapter.open(tmp_path) as c:
        t = await register(c, script=script, tools=tools)
        r = await c.runs.invoke(t.id, prompt("double"))
        assert any(isinstance(m, ToolMessage) and "42" in str(m.content) for m in r["messages"])

async def test_close_releases_native_resources(tmp_path):
    # A10: after close no SDK-owned native background task may remain, even while the caller still holds the client/graph.
    before = asyncio.all_tasks()
    async with Adapter.open(tmp_path) as c:
        t = await register(c)
        await c.runs.invoke(t.id, prompt("hello"))
        store = c.store
    assert c.store is store  # still referenced: cleanup must not depend on garbage collection
    left = [task for task in asyncio.all_tasks() - before if not task.done()]
    assert not left, f"background tasks survived close: {left}"
    import threading
    workers = [th.name for th in threading.enumerate() if "_connection_worker_thread" in th.name]
    assert not workers, f"SQLite connection threads still running: {workers}"
    # R16: the guarded Store shim found and ended the upstream batch task; no liveness lock or claim is left.
    assert store._task.done() and list((tmp_path / "owners").iterdir()) == []
    with pytest.raises(Exception): c._db.conn.execute("SELECT 1")
    async with Adapter.open(tmp_path) as c:
        c.agents.register("agent", graph(c))
        assert text_of((await c.threads.get_state(t.id)).values["messages"][-1]) == "hello"

async def test_follow_up_after_stop_and_failure(tmp_path):
    # A stopped or failed turn must not make the conversation unusable; only implicit re-execution is refused.
    from langgraph_serverless_adapter import IncompleteCheckpoint
    state = {"fail": False, "calls": 0}
    def script(m):
        state["calls"] += 1
        if state["fail"]: raise ConnectionError("gateway down")
        return AIMessage(content="answer to " + " | ".join(human_texts(m)))
    async with Adapter.open(tmp_path) as c:
        t = await register(c, model=Scripted(script=script, delay=.03))
        await c.runs.invoke(t.id, prompt("one"))
        async with aclosing(c.runs.stream(t.id, prompt("two"))) as stream:
            async for part in stream:
                if part["type"] == "messages": assert await c.runs.stop(t.id); break
            with pytest.raises(RunStopped):
                async for _ in stream: pass
        assert (await c.threads.get_state(t.id)).next
        with pytest.raises(ValueError): await c.runs.invoke(t.id, None)
        with pytest.raises(IncompleteCheckpoint): await c.runs.invoke(t.id, Command(goto="model"))
        r = await c.runs.invoke(t.id, prompt("three"))
        assert text_of(r["messages"][-1]) == "answer to one | two | three"
        state["fail"] = True
        with pytest.raises(ConnectionError): await c.runs.invoke(t.id, prompt("four"))
        state["fail"] = False
        r = await c.runs.invoke(t.id, prompt("five"))
        assert text_of(r["messages"][-1]) == "answer to one | two | three | four | five"
        assert not (await c.threads.get_state(t.id)).next

async def test_recent_first_and_filter(tmp_path):
    async with Adapter.open(tmp_path) as c:
        c.agents.register("agent", graph(c)); c.agents.register("other", graph(c))
        old = await c.threads.create("agent", title="old")
        await asyncio.sleep(1.1)  # native Store timestamps have one-second resolution
        new = await c.threads.create("other", title="new")
        assert [x.id for x in await c.threads.list()] == [new.id, old.id]
        await asyncio.sleep(1.1)
        await c.runs.invoke(old.id, prompt("activity"))
        listed = await c.threads.list()
        assert [x.id for x in listed] == [old.id, new.id], "a run must move its thread to the front"
        assert listed[0].updated_at > old.updated_at and listed[0].created_at == old.created_at
        assert [x.id for x in await c.threads.list(filter={"agent": "other"})] == [new.id]
        assert [x.id for x in await c.threads.list(limit=1)] == [old.id]

async def test_read_while_running(tmp_path):
    release = asyncio.Event(); entered = asyncio.Event()
    @tool
    async def barrier(value: str) -> str:
        """Wait at test barrier."""
        entered.set(); await release.wait(); return value
    def script(m): return AIMessage(content="done") if last_tools(m) else call("barrier", value="x")
    async with Adapter.open(tmp_path) as c:
        t = await register(c, script=script, tools=[barrier])
        run = asyncio.create_task(c.runs.invoke(t.id, prompt("go")))
        try:
            await asyncio.wait_for(entered.wait(), 30)
            snap, history, again = await asyncio.gather(c.threads.get_state(t.id), c.threads.get_history(t.id, limit=2), c.threads.get_state(t.id))
            assert snap.next == ("tools",) and history and again.next == snap.next
            assert snap.values["messages"][-1].tool_calls[0]["name"] == "barrier"
            # Metadata is not the run's: it can change while the thread runs, and the run keeps the change.
            renamed = await c.threads.update(t.id, title="named mid-run", metadata={"k": 1})
            assert renamed.status == "busy" and await c.runs.busy(t.id)
            with pytest.raises(ThreadBusy): await c.threads.delete(t.id)
        finally:
            release.set()
        assert text_of((await run)["messages"][-1]) == "done"
        after = await c.threads.get(t.id)
        assert (after.title, after.metadata, after.status) == ("named mid-run", {"k": 1}, "idle") and not await c.runs.busy(t.id)

async def test_detached_run_and_reattach(tmp_path):
    async with Adapter.open(tmp_path) as c:
        t = await register(c, model=Scripted(script=lambda m: AIMessage(content="detached streaming answer " * 6), delay=.02))
        await c.runs.start(t.id, prompt("go"))
        assert c.runs.active() == [t.id]
        first = c.runs.attach(t.id)
        async for part in first:
            if part["type"] == "messages": break
        await first.aclose()  # the window closes
        assert c.runs.active() == [t.id], "detaching stopped the run"
        assert (await c.threads.get_state(t.id)).values["messages"][0].content == "go"
        late = [p async for p in c.runs.attach(t.id)]  # the window reopens
        assert any(p["type"] == "messages" for p in late)
        final = [m for p in late if p["type"] == "updates" for m in messages_in(p)]
        assert any("detached streaming answer" in text_of(m) for m in final), "late observer still receives the complete message"
        assert not c.runs.active() and not (await c.threads.get_state(t.id)).next
        assert [p async for p in c.runs.attach(t.id)] == []
        # close stops a run nobody is consuming, and the thread stays usable afterwards
        await c.runs.start(t.id, prompt("again"))
        await anext(c.runs.attach(t.id))  # the turn is under way and its input is checkpointed
    async with Adapter.open(tmp_path) as c:
        c.agents.register("agent", graph(c))
        r = await c.runs.invoke(t.id, prompt("after"))
        assert [m.content for m in r["messages"] if m.type == "human"] == ["go", "again", "after"]

async def test_fork_from_checkpoint(tmp_path):
    # Edit and regenerate are native time travel: run from an earlier checkpoint of the same thread.
    n = 0
    def script(m):
        nonlocal n; n += 1
        return AIMessage(content=f"answer{n}: " + " | ".join(human_texts(m)))
    async with Adapter.open(tmp_path) as c:
        t = await register(c, script=script)
        await c.runs.invoke(t.id, prompt("one")); await c.runs.invoke(t.id, prompt("two"))
        history = await c.threads.get_history(t.id)
        end_of_first = next(s for s in history if not s.next and len(s.values["messages"]) == 2)
        edited = await c.runs.invoke(t.id, prompt("two edited"), config=end_of_first.config)
        assert [text_of(m) for m in edited["messages"]] == ["one", "answer1: one", "two edited", "answer3: one | two edited"]
        assert text_of((await c.threads.get_state(t.id)).values["messages"][-1]) == "answer3: one | two edited"
        history = await c.threads.get_history(t.id)
        before_answer = next(s for s in history if s.next == ("model",) and s.values["messages"][-1].content == "two edited")
        with pytest.raises(ValueError, match="replay=True"): await c.runs.invoke(t.id, None, config=before_answer.config)
        parts = [p async for p in c.runs.stream(t.id, None, config=before_answer.config, replay=True)]
        assert parts
        latest = await c.threads.get_state(t.id)
        assert text_of(latest.values["messages"][-1]) == "answer4: one | two edited" and len(latest.values["messages"]) == 4
        # the original branch is still in native history, and another thread can never be targeted
        assert any(text_of(s.values["messages"][-1]) == "answer2: one | two" for s in await c.threads.get_history(t.id) if s.values.get("messages"))
        other = await c.threads.create("agent")
        with pytest.raises(ValueError): await c.runs.invoke(other.id, prompt("x"), config=end_of_first.config)
        # a checkpoint ID that is not this thread's is refused before anything runs (R01)
        from langgraph_serverless_adapter import CheckpointNotFound
        foreign = {"configurable": {"checkpoint_id": end_of_first.config["configurable"]["checkpoint_id"]}}
        with pytest.raises(CheckpointNotFound): await c.runs.invoke(other.id, prompt("x"), config=foreign)
        with pytest.raises(ValueError, match="checkpoint_map"): await c.runs.invoke(t.id, prompt("x"), config={"configurable": {"checkpoint_map": {"": "x"}}})
        assert [r.kind for r in reversed(await c.runs.list(thread_id=t.id))] == ["run", "run", "replay", "replay"]
        assert await c.runs.list(thread_id=other.id) == [], "a refused admission is not a run"

async def test_status_and_reads_without_a_graph(tmp_path):
    # A21, A22: the thread row records how its latest run ended, and a thread stays readable when its agent is gone.
    from langgraph_serverless_adapter import AgentNotFound
    effects = []; state = {"fail": False}
    @tool
    def record(value: str) -> str:
        """Record a string for testing."""
        effects.append(value); return "recorded"
    def script(messages):
        if state["fail"]: raise ConnectionError("gateway down sk-secret")
        return AIMessage(content="done") if last_tools(messages) else call("record", value="test")
    async with Adapter.open(tmp_path, error_text=lambda e: str(e).replace("sk-secret", "[redacted]")) as c:
        t = await register(c, script=script, tools=[record], interrupt_on={"record": True})
        assert (t.status, t.error) == ("idle", "")
        await c.runs.invoke(t.id, prompt("record"))
        native = pending(await c.threads.get_state(t.id))
        assert (await c.threads.get(t.id)).status == "interrupted"
        assert [x.id for x in await c.threads.list(filter={"status": "interrupted"})] == [t.id]
        response = decision(await c.threads.get_state(t.id), "approve")
    # Another session, in which the agent cannot be built (model removed, tool server down): reading still works.
    async with Adapter.open(tmp_path) as c:
        with pytest.raises(AgentNotFound): await c.threads.get_state(t.id)
        assert (await c.threads.get(t.id)).status == "interrupted"
        waiting = await c.threads.get_interrupts(t.id)
        assert [(i.id, i.value) for i in waiting] == [(i.id, i.value) for i in native] and not effects
        saved = await c.threads.get_checkpoint(t.id)
        assert saved.config["configurable"]["thread_id"] == t.id and "messages" in saved.checkpoint["channel_versions"]
        # Values through any compatible graph: here the same kind of agent without its tools and approvals.
        c.agents.register("reader", graph(c))
        messages = (await c.threads.get_state(t.id, agent="reader")).values["messages"]
        assert messages[0].content == "record" and messages[-1].tool_calls[0]["name"] == "record"
        assert (await c.threads.get_history(t.id, agent="reader", limit=1))[0].values["messages"] == messages
        with pytest.raises(AgentNotFound): await c.threads.get_state(t.id, agent="missing")
        with pytest.raises(ThreadNotFound): await c.threads.get_checkpoint("00000000-0000-4000-8000-000000000000")
        assert not (tmp_path / "locks").exists()
    async with Adapter.open(tmp_path, error_text=lambda e: str(e).replace("sk-secret", "[redacted]")) as c:
        c.agents.register("agent", graph(c, script=script, tools=[record], interrupt_on={"record": True}))
        await c.runs.resume(t.id, response)
        assert effects == ["test"] and await c.threads.get_interrupts(t.id) == []
        assert (await c.threads.get(t.id)).status == "idle" and await c.threads.list(filter={"status": "interrupted"}) == []
        state["fail"] = True
        with pytest.raises(ConnectionError): await c.runs.invoke(t.id, prompt("again"))
        failed = await c.threads.get(t.id)
        assert (failed.status, failed.error) == ("error", "gateway down [redacted]")
        # An admission error is not a run: it changes nothing.
        with pytest.raises(ValueError): await c.runs.invoke(t.id, None)
        assert (await c.threads.get(t.id)).status == "error"
        state["fail"] = False; effects.clear()
        await c.runs.invoke(t.id, prompt("once more"))
        assert (await c.threads.get(t.id)).status == "interrupted"

async def test_status_after_stop_and_close(tmp_path):
    async with Adapter.open(tmp_path) as c:
        t = await register(c, model=Scripted(script=lambda m: AIMessage(content="slow model" * 30), delay=.05))
        await c.runs.start(t.id, prompt("slow")); await anext(c.runs.attach(t.id))
        assert (await c.threads.get(t.id)).status == "busy" and await c.runs.busy(t.id)
        assert await c.runs.stop(t.id)
        assert (await c.threads.get(t.id)).status == "idle" and not await c.runs.busy(t.id)
        await c.runs.start(t.id, prompt("slow again")); await anext(c.runs.attach(t.id))
    # close() stopped the run, and its outcome was still recorded
    async with Adapter.open(tmp_path) as c:
        assert (await c.threads.get(t.id)).status == "idle"

async def test_namespace_and_concurrent_row_writes(tmp_path):
    async with Adapter.open(tmp_path, namespace=("my-app", "threads")) as c:
        t = await register(c)
        # Row writes from many tasks are serialized: none is lost.
        await asyncio.gather(c.runs.invoke(t.id, prompt("hello")), *(c.threads.update(t.id, title=f"t{i}") for i in range(20)))
        row = await c.threads.get(t.id)
        assert row.status == "idle" and row.title.startswith("t")
        assert await c.store.asearch(("my-app",), limit=5) == [], "the catalogue is not kept in the native Store any more"
    async with Adapter.open(tmp_path) as c:
        assert await c.threads.list() == []  # the default catalog is another namespace
    with pytest.raises(ValueError):
        async with Adapter.open(tmp_path, namespace=()): pass

async def test_admission_hook_refusal_commits_nothing(tmp_path):
    # R07 on a real graph: an attempt refused by the admission hook, immediate or queued, reaches neither the
    # model nor the thread's native history.
    from langgraph_serverless_adapter import HoldRun, Limits
    calls, allowed = [], {"ok": False}
    def script(m):
        calls.append(1); return AIMessage(content="answer: " + human_texts(m)[-1])
    def admit(admission, scope):
        if not allowed["ok"]: raise PermissionError("not permitted for " + admission.thread.metadata["workspace"])
    async with Adapter.open(tmp_path, limits=Limits(max_concurrent=1), poll_interval=0.02) as c:
        c.agents.register("agent", graph(c, script=script), admit=admit)
        t = await c.threads.create("agent", metadata={"workspace": "w1"}); other = await c.threads.create("agent", metadata={"workspace": "w2"})
        with pytest.raises(PermissionError, match="w1"): await c.runs.invoke(t.id, prompt("refused immediately"))
        assert await c.threads.get_checkpoint(t.id) is None and not calls and await c.runs.list() == []
        allowed["ok"] = True
        assert text_of((await c.runs.invoke(t.id, prompt("first")))["messages"][-1]) == "answer: first"
        before = await c.threads.get_state(t.id)
        # accepted while permitted, revoked before dispatch
        release, entered = asyncio.Event(), asyncio.Event()
        @tool
        async def hold(value: str) -> str:
            """Wait."""
            entered.set(); await release.wait(); return value
        c.agents.register("holder", graph(c, script=lambda m: AIMessage(content="ok") if last_tools(m) else call("hold", value="x"), tools=[hold]))
        busy = await c.threads.create("holder")
        blocker = await c.runs.start(busy.id, prompt("go")); await asyncio.wait_for(entered.wait(), 30)
        queued = await c.runs.start(t.id, prompt("refused at dispatch"), enqueue=True)
        allowed["ok"] = False
        release.set(); await c.runs.wait(blocker.id, timeout=30)
        failed = await c.runs.wait(queued.id, timeout=30)
        assert (failed.state, failed.reason, failed.error_type, failed.started_at) == ("failed", "dispatch", "PermissionError", None)
        after = await c.threads.get_state(t.id)
        assert after.values == before.values and after.config == before.config and len(calls) == 1, "the refused input was never committed"
        assert (await c.threads.get(t.id)).status == "idle" and await c.threads.get_checkpoint(other.id) is None
        allowed["ok"] = True
        assert [text_of(m) for m in (await c.runs.invoke(t.id, prompt("second")))["messages"]] == ["first", "answer: first", "second", "answer: second"]
