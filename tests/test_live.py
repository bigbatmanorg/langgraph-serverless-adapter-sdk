"""Real LiteLLM gateway, no fake or fallback. All work confined to disposable test directories by intent."""
from contextlib import aclosing
import pytest
from deepagents.backends import FilesystemBackend
from langchain_core.messages import AIMessageChunk, ToolMessage
from langchain_core.tools import tool
from langgraph_serverless_adapter import Adapter
from .native_support import graph, prompt, text_of, messages_in, pending, decision

pytestmark = [pytest.mark.native, pytest.mark.live]

async def test_live_stream_restart_and_context(tmp_path, live_model):
    async with Adapter.open(tmp_path) as c:
        c.agents.register("live", graph(c,model=live_model))
        t = await c.threads.create("live")
        chunks = []
        async with aclosing(c.runs.stream(t.id,prompt("Remember the exact identifier BC-7391-ZQ. Reply with the identifier and a short acknowledgement."))) as stream:
            async for p in stream:
                if p["type"] == "messages":
                    chunks.extend(text_of(m) for m in messages_in(p) if isinstance(m, AIMessageChunk) and text_of(m))
        assert chunks, "Gateway/model returned no native text streaming chunks"
        assert "BC-7391-ZQ" in text_of((await c.threads.get_state(t.id)).values["messages"][-1])
    async with Adapter.open(tmp_path) as c:
        c.agents.register("live",graph(c,model=live_model))
        r = await c.runs.invoke(t.id,prompt("What exact identifier did I give you? Return only the identifier."))
        assert "BC-7391-ZQ" in text_of(r["messages"][-1])

async def test_live_coding(tmp_path, live_model):
    work = tmp_path / "repo"; work.mkdir()
    (work / "maths.py").write_text("def add(a, b):\n    return a - b\n")
    async with Adapter.open(tmp_path / "data") as c:
        c.agents.register("live",graph(c,model=live_model,backend=FilesystemBackend(root_dir=work,virtual_mode=True)))
        t = await c.threads.create("live")
        parts = [p async for p in c.runs.stream(t.id,prompt("Use the filesystem tools to inspect /maths.py and fix add(a,b) to return a + b. Do not merely explain. Modify the file; report when done."),config={"recursion_limit":60})]
        assert any(isinstance(m,ToolMessage) for p in parts for m in messages_in(p))
    import ast
    source = (work / "maths.py").read_text()
    tree = ast.parse(source)
    # Never execute model-generated code in the test runner. Verify the requested AST.
    func = next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name == "add")
    assert any(isinstance(n,ast.Return) and isinstance(n.value,ast.BinOp) and isinstance(n.value.op,ast.Add)
               and isinstance(n.value.left,ast.Name) and n.value.left.id == "a" and isinstance(n.value.right,ast.Name) and n.value.right.id == "b" for n in func.body)

async def test_live_approval(tmp_path, live_model):
    calls = []
    @tool
    def record_code(code: str) -> str:
        """Record the exact code. Requires user approval."""
        calls.append(code); return "recorded"
    async with Adapter.open(tmp_path) as c:
        c.agents.register("live",graph(c,model=live_model,tools=[record_code],interrupt_on={"record_code":True}))
        t = await c.threads.create("live")
        await c.runs.invoke(t.id,prompt("Call the record_code tool with code BAT-42. This is mandatory. After success, report it."),config={"recursion_limit":40})
        state = await c.threads.get_state(t.id)
        assert pending(state) and not calls, "Model must request approval and tool must not execute yet"
        await c.runs.resume(t.id,decision(state,"approve"),config={"recursion_limit":40})
        assert calls == ["BAT-42"]

async def test_live_subagent(tmp_path, live_model):
    async with Adapter.open(tmp_path) as c:
        c.agents.register("live",graph(c,model=live_model,subagents=[{"name":"analyst","description":"A specialist that provides a short answer","system_prompt":"Return a concise result.","model":live_model}]))
        t = await c.threads.create("live")
        parts = [p async for p in c.runs.stream(t.id,prompt("Use the task tool to delegate to analyst: calculate 6 times 7. Do not solve it yourself; report the analyst's result."),config={"recursion_limit":60})]
        assert any(p["ns"] for p in parts), "No subagent execution observed"
        assert "42" in text_of((await c.threads.get_state(t.id)).values["messages"][-1])

async def test_live_stop_then_follow_up(tmp_path, live_model):
    from langgraph_serverless_adapter import RunStopped
    async with Adapter.open(tmp_path) as c:
        c.agents.register("live", graph(c,model=live_model))
        t = await c.threads.create("live")
        await c.runs.invoke(t.id,prompt("My project code name is HERON-55. Acknowledge briefly."))
        seen = 0
        async with aclosing(c.runs.stream(t.id,prompt("Write a 400 word essay about rivers."))) as stream:
            async for p in stream:
                if p["type"] == "messages" and isinstance(p["data"][0], AIMessageChunk) and text_of(p["data"][0]):
                    seen += 1
                    if seen == 5:
                        assert await c.runs.stop(t.id)
                        break
            assert seen == 5, "Gateway/model did not stream enough text to stop mid-answer"
            with pytest.raises(RunStopped):
                async for _ in stream: pass
        assert (await c.threads.get_state(t.id)).next, "Stopped turn should be unfinished"
        r = await c.runs.invoke(t.id,prompt("Never mind the essay. What is my project code name? Answer with the code name only."))
        assert "HERON-55" in text_of(r["messages"][-1])
        assert not (await c.threads.get_state(t.id)).next

async def test_live_stop_during_tool_no_replay(tmp_path, live_model):
    import asyncio
    started = asyncio.Event(); ran = []
    @tool
    async def long_job(name: str) -> str:
        """Run a long job by name."""
        ran.append(name)
        if len(ran) == 1:
            started.set(); await asyncio.sleep(300)
        return "finished"
    async with Adapter.open(tmp_path) as c:
        c.agents.register("live", graph(c,model=live_model,tools=[long_job]))
        t = await c.threads.create("live")
        await c.runs.start(t.id,prompt("Call the long_job tool with name 'build'. This is mandatory."),config={"recursion_limit":40})
        await asyncio.wait_for(started.wait(), 240)
        assert await c.runs.stop(t.id)
        assert (await c.threads.get_state(t.id)).next == ("tools",) and not c.runs.active()
        r = await c.runs.invoke(t.id,prompt("I cancelled that job. Do not call any tool. Reply with exactly: OK"),config={"recursion_limit":40})
        requested = [ca for m in r["messages"] for ca in getattr(m,"tool_calls",[]) if ca["name"] == "long_job"]
        # Every execution was asked for by the model; the interrupted call itself was never run again.
        assert len(ran) == len(requested) and ran[0] == "build"
        assert not (await c.threads.get_state(t.id)).next

async def test_live_detached_edit_and_regenerate(tmp_path, live_model):
    humans = lambda messages: [m for m in messages if m.type == "human"]
    async with Adapter.open(tmp_path) as c:
        c.agents.register("live", graph(c,model=live_model))
        t = await c.threads.create("live")
        await c.runs.start(t.id,prompt("Count from 1 to 30, one number per line."))
        assert c.runs.active() == [t.id]
        assert (await c.threads.get_state(t.id)) is not None  # readable while the detached run executes
        late = [p async for p in c.runs.attach(t.id)]
        assert late, "Observer attached to the running thread received nothing"
        assert not c.runs.active()
        state = await c.threads.get_state(t.id)
        assert not state.next and "30" in text_of(state.values["messages"][-1])
        await c.runs.invoke(t.id,prompt("What is the capital of France? One word."))
        history = await c.threads.get_history(t.id, limit=40)
        end_of_first = next(s for s in history if not s.next and len(humans(s.values["messages"])) == 1)
        edited = await c.runs.invoke(t.id,prompt("What is the capital of Italy? One word."),config=end_of_first.config)
        assert "Rome" in text_of(edited["messages"][-1]) and len(humans(edited["messages"])) == 2
        history = await c.threads.get_history(t.id, limit=10)
        before_answer = next(s for s in history if s.next == ("model",) and s.values["messages"][-1].type == "human")
        parts = [p async for p in c.runs.stream(t.id,None,config=before_answer.config)]
        assert any(p["type"] == "messages" for p in parts)
        state = await c.threads.get_state(t.id)
        assert "Rome" in text_of(state.values["messages"][-1]) and len(state.values["messages"]) == 4 and not state.next

async def test_live_reject_then_continue(tmp_path, live_model):
    from langgraph_serverless_adapter import PendingInterrupt
    calls = []
    @tool
    def delete_file(path: str) -> str:
        """Delete a file. Requires user approval."""
        calls.append(path); return "deleted"
    async with Adapter.open(tmp_path) as c:
        c.agents.register("live",graph(c,model=live_model,tools=[delete_file],interrupt_on={"delete_file":True}))
        t = await c.threads.create("live")
        await c.runs.invoke(t.id,prompt("Call delete_file with path /tmp/demo.txt. This is mandatory."),config={"recursion_limit":40})
        state = await c.threads.get_state(t.id)
        assert pending(state) and not calls
        with pytest.raises(PendingInterrupt): await c.runs.invoke(t.id,prompt("something else"))
        await c.runs.resume(t.id,decision(state,"reject"),config={"recursion_limit":40})
        state = await c.threads.get_state(t.id)
        assert not calls, "Rejected tool executed"
        if not pending(state):  # a model may legitimately ask again; then it must still be blocked
            r = await c.runs.invoke(t.id,prompt("Fine. Do not call any tool. Reply with exactly: UNDERSTOOD"),config={"recursion_limit":40})
            assert text_of(r["messages"][-1]).strip()
        assert not calls
