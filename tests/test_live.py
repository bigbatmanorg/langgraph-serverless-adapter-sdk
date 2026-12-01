"""Real LiteLLM gateway, no fake or fallback. All work confined to disposable test directories by intent."""
from contextlib import aclosing
import pytest
from deepagents.backends import FilesystemBackend
from langchain_core.messages import AIMessageChunk, ToolMessage
from langchain_core.tools import tool
from langgraph_serverless_adapter import Adapter
from .native_support import graph, prompt, text_of, messages_in, pending, decision

pytestmark = [pytest.mark.native, pytest.mark.live]

# The approval fixtures are requests a model has no reason to question or prepare for: an ordinary, harmless
# action whose tool and argument plainly fit each other, with nothing on a filesystem to "check" first. (The
# earlier fixtures failed now and then because the model declined them on judgment: an order marked
# "mandatory" to record a ticket number as "code", or to delete a file it first went looking for.) A model
# that still does not request the tool fails the test with what it did instead; nothing is retried, skipped
# or simulated.
DIRECT = "You are a helpful assistant with a few tools. When the user asks for something one of your tools does, call that tool right away with the values the user gave."

async def awaiting_approval(c, thread_id):
    state = await c.threads.get_state(thread_id)
    if not pending(state):
        last = state.values["messages"][-1]
        pytest.fail(f"The model did not request the protected tool, so no native interrupt is pending. Its last message: "
                    f"type={last.type} tool_calls={[tc['name'] for tc in getattr(last, 'tool_calls', [])]} text={text_of(last)[:300]!r}", pytrace=False)
    return state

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
    def save_note(text: str) -> str:
        """Save a short note for the user. The user confirms each save."""
        calls.append(text); return "saved"
    async with Adapter.open(tmp_path) as c:
        c.agents.register("live",graph(c,model=live_model,tools=[save_note],interrupt_on={"save_note":True},system_prompt=DIRECT))
        t = await c.threads.create("live")
        await c.runs.invoke(t.id,prompt("Please save a note with exactly this text: Buy milk on Friday"),config={"recursion_limit":40})
        state = await awaiting_approval(c, t.id)
        assert not calls, "the tool must not execute before the decision"
        waiting = await c.threads.get_pending_interrupts(t.id)
        assert (await c.runs.get(waiting.run_id)).state == "waiting_interrupt"
        await c.runs.resume(t.id,decision(state,"approve"),config={"recursion_limit":40},checkpoint_id=waiting.checkpoint_id,run_id=waiting.run_id)
        assert len(calls) == 1 and "milk" in calls[0].lower()
        assert [(r.kind, r.state) for r in reversed(await c.runs.list(thread_id=t.id))] == [("run", "waiting_interrupt"), ("resume", "succeeded")]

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
        parts = [p async for p in c.runs.stream(t.id,None,config=before_answer.config,replay=True)]
        assert any(p["type"] == "messages" for p in parts)
        state = await c.threads.get_state(t.id)
        assert "Rome" in text_of(state.values["messages"][-1]) and len(state.values["messages"]) == 4 and not state.next

async def test_live_reject_then_continue(tmp_path, live_model):
    from langgraph_serverless_adapter import PendingInterrupt
    calls = []
    @tool
    def send_reminder(message: str) -> str:
        """Send the user a reminder message. The user confirms each reminder before it is sent."""
        calls.append(message); return "sent"
    async with Adapter.open(tmp_path) as c:
        c.agents.register("live",graph(c,model=live_model,tools=[send_reminder],interrupt_on={"send_reminder":True},system_prompt=DIRECT))
        t = await c.threads.create("live")
        await c.runs.invoke(t.id,prompt("Please send me a reminder with the message: Stand-up at 10"),config={"recursion_limit":40})
        state = await awaiting_approval(c, t.id)
        assert not calls
        with pytest.raises(PendingInterrupt): await c.runs.invoke(t.id,prompt("something else"))
        await c.runs.resume(t.id,decision(state,"reject"),config={"recursion_limit":40})
        state = await c.threads.get_state(t.id)
        assert not calls, "Rejected tool executed"
        if not pending(state):  # a model may legitimately ask again; then it must still be blocked
            r = await c.runs.invoke(t.id,prompt("Fine. Do not call any tool. Reply with exactly: UNDERSTOOD"),config={"recursion_limit":40})
            assert text_of(r["messages"][-1]).strip()
        assert not calls

async def test_live_edit_decision(tmp_path, live_model):
    # The human changes the arguments: the tool runs once, with the edited value, never with the model's.
    calls = []
    @tool
    def set_label(label: str) -> str:
        """Set the label of the current item. The user confirms each change."""
        calls.append(label); return f"label set to {label}"
    async with Adapter.open(tmp_path) as c:
        c.agents.register("live",graph(c,model=live_model,tools=[set_label],interrupt_on={"set_label":True},system_prompt=DIRECT))
        t = await c.threads.create("live")
        await c.runs.invoke(t.id,prompt("Please set the label to DRAFT, then tell me which label is set."),config={"recursion_limit":40})
        state = await awaiting_approval(c, t.id)
        waiting = await c.threads.get_pending_interrupts(t.id)
        edited = {i.id: {"decisions": [{"type": "edit", "edited_action": {"name": "set_label", "args": {"label": "FINAL-9"}}} for _ in i.value["action_requests"]]} for i in pending(state)}
        await c.runs.resume(t.id,edited,config={"recursion_limit":40},checkpoint_id=waiting.checkpoint_id)
        assert calls == ["FINAL-9"]
        state = await c.threads.get_state(t.id)
        assert any(isinstance(m, ToolMessage) and "FINAL-9" in str(m.content) for m in state.values["messages"])

async def test_live_historical_fork_and_real_turn(tmp_path, live_model):
    # R13 with a real model: an independent thread from an earlier completed checkpoint, then a real turn on it.
    humans = lambda messages: [m for m in messages if m.type == "human"]
    async with Adapter.open(tmp_path) as c:
        c.agents.register("live", graph(c,model=live_model))
        t = await c.threads.create("live", title="source")
        await c.runs.invoke(t.id,prompt("The warehouse code is OTTER-61. Acknowledge briefly."))
        await c.runs.invoke(t.id,prompt("The delivery code is LYNX-08. Acknowledge briefly."))
        history = await c.threads.get_history(t.id, limit=40)
        end_of_first = next(s for s in history if not s.next and len(humans(s.values["messages"])) == 1)
        source_before = (await c.threads.get_state(t.id)).values
        fork = await c.threads.fork(t.id, checkpoint_id=end_of_first.config["configurable"]["checkpoint_id"], title="branch")
        forked = await c.threads.get_state(fork.id)
        assert forked.values == end_of_first.values and "LYNX-08" not in str(forked.values["messages"])
        assert (await c.threads.get_state(t.id)).values == source_before and await c.runs.list(thread_id=fork.id) == []
    async with Adapter.open(tmp_path) as c:  # after a restart, both continue with real model turns, at the same time
        c.agents.register("live", graph(c,model=live_model))
        import asyncio
        on_fork, on_source = await asyncio.gather(
            c.runs.invoke(fork.id,prompt("Which codes have I told you so far? List every code exactly, nothing else.")),
            c.runs.invoke(t.id,prompt("Which codes have I told you so far? List every code exactly, nothing else.")))
        assert "OTTER-61" in text_of(on_fork["messages"][-1]) and "LYNX-08" not in text_of(on_fork["messages"][-1])
        assert "OTTER-61" in text_of(on_source["messages"][-1]) and "LYNX-08" in text_of(on_source["messages"][-1])
        assert len(humans(on_fork["messages"])) == 2 and len(humans(on_source["messages"])) == 3
        assert [(a.thread_id, a.exists) for a in await c.threads.get_ancestry(fork.id)] == [(t.id, True)]
        await c.threads.delete(t.id)
        again = await c.runs.invoke(fork.id,prompt("Repeat the warehouse code only."))
        assert "OTTER-61" in text_of(again["messages"][-1])

async def test_live_run_record_events_and_reconnect(tmp_path, live_model):
    # R03, R10-R12 with a real token and tool stream: persistent run metadata, durable progress, reconnect.
    import asyncio
    @tool
    def stock_level(item: str) -> str:
        """Look up how many units of an item are in stock."""
        return "731 units, shelf ZEBRAFISH"
    async with Adapter.open(tmp_path) as c:
        c.agents.register("live", graph(c,model=live_model,tools=[stock_level],system_prompt=DIRECT), revision={"model": "gateway-alias", "v": 3})
        t = await c.threads.create("live")
        run = await c.runs.start(t.id,prompt("How many units of the item 'bolt' are in stock? Look it up."),config={"recursion_limit":40},correlation_id="ticket-1")
        assert (run.state, run.revision, run.correlation_id) == ("running", {"model": "gateway-alias", "v": 3}, "ticket-1")
        tokens, seen = [], []
        async def native():
            async for p in c.runs.attach(t.id):
                if p["type"] == "messages" and isinstance(p["data"][0], AIMessageChunk) and text_of(p["data"][0]): tokens.append(text_of(p["data"][0]))
        live = asyncio.create_task(native())
        async for e in c.runs.events(run.id):  # first observer leaves after two durable events
            seen.append(e)
            if len(seen) == 2: break
        async for e in c.runs.events(run.id, after_sequence=seen[-1].sequence):  # and reconnects with its cursor
            seen.append(e)
        await asyncio.wait_for(live, 60)
        done = await c.runs.wait(run.id, timeout=60)
        assert done.state == "succeeded" and done.started_at and done.finished_at and done.error == ""
        assert done.end_checkpoint_id == (await c.threads.get_state(t.id)).config["configurable"]["checkpoint_id"]
        assert [e.sequence for e in seen] == list(range(1, done.last_event + 1)) and seen[0].kind == "run.started" and seen[-1].kind == "run.succeeded"
        steps = [m for e in seen if e.kind == "step" for m in e.payload.get("messages", [])]
        requested = [c_["id"] for m in steps if m["type"] == "ai" for c_ in m.get("tool_calls", []) if c_["name"] == "stock_level"]
        answered = [m["tool_call_id"] for m in steps if m["type"] == "tool" and m.get("name") == "stock_level"]
        assert requested and requested == answered, "the real tool call and its result are recorded by identity"
        # Only payloads are searched, for a word that cannot occur in an ID or a timestamp by chance.
        import json
        stored = json.dumps([e.payload for e in seen]).lower()
        assert "zebrafish" not in stored and "units" not in stored and "bolt" not in stored, "durable events carry no tool or model content"
        assert tokens, "live native tokens reached the attached observer"
        assert "731" in text_of((await c.threads.get_state(t.id)).values["messages"][-1])
        reported = [m["usage"] for m in steps if "usage" in m]
        assert (done.usage is None) == (not reported), "usage is stored exactly when the gateway reported it"
        if reported:
            assert done.usage["total_tokens"] == sum(u.get("total_tokens", 0) for u in reported) > 0
    async with Adapter.open(tmp_path) as c:  # the record and its events outlive the process
        again = [e async for e in c.runs.events(run.id)]
        assert [(e.sequence, e.kind) for e in again] == [(e.sequence, e.kind) for e in seen] and (await c.runs.get(run.id)).state == "succeeded"

async def test_live_parallel_queue_cancel_and_recovery(tmp_path, live_model):
    # R07 with real model calls: two runs at once under a cap of two, a queued third, a cancelled fourth,
    # and a queued run that survives its client only as held until it is released.
    import asyncio
    from langgraph_serverless_adapter import Limits, CapacityExceeded
    ask = lambda n: prompt(f"Reply with exactly the word READY-{n} and nothing else.")
    async with Adapter.open(tmp_path, limits=Limits(max_concurrent=2), poll_interval=0.05) as c:
        c.agents.register("live", graph(c,model=live_model))
        t = [await c.threads.create("live") for _ in range(5)]
        first = await c.runs.start(t[0].id, prompt("Count from 1 to 40, one number per line."))
        second = await c.runs.start(t[1].id, prompt("Count from 1 to 40, one number per line."))
        assert c.runs.active() == sorted([t[0].id, t[1].id]), "two real runs execute at the same time"
        with pytest.raises(CapacityExceeded): await c.runs.start(t[2].id, ask(2))
        third = await c.runs.start(t[2].id, ask(2), enqueue=True); fourth = await c.runs.start(t[3].id, ask(3), enqueue=True)
        assert (third.state, fourth.state) == ("queued", "queued")
        assert (await c.runs.cancel(fourth.id)).state == "cancelled"
        results = [await c.runs.wait(r.id, timeout=240) for r in (first, second, third)]
        assert [r.state for r in results] == ["succeeded"] * 3
        assert results[2].started_at >= min(results[0].finished_at, results[1].finished_at), "the queued run waited for a slot"
        assert "READY-2" in text_of((await c.threads.get_state(t[2].id)).values["messages"][-1])
        assert (await c.threads.get_state(t[3].id)).values.get("messages", []) == [], "the cancelled queued run never reached the model"
        # leave one run queued behind two running ones and close the client
        await c.runs.start(t[0].id, prompt("Count from 1 to 60, one number per line.")); await c.runs.start(t[1].id, prompt("Count from 1 to 60, one number per line."))
        held = await c.runs.start(t[4].id, ask(4), enqueue=True)
    async with Adapter.open(tmp_path, poll_interval=0.05) as c:
        c.agents.register("live", graph(c,model=live_model))
        assert (await c.runs.get(held.id)).state == "held"
        assert {r.state for r in await c.runs.list(thread_id=t[0].id, limit=1)} == {"cancelled"}
        await asyncio.sleep(0.5)
        assert (await c.runs.get(held.id)).state == "held" and (await c.threads.get_state(t[4].id)).values.get("messages", []) == []
        await c.runs.release(held.id)
        assert (await c.runs.wait(held.id, timeout=240)).state == "succeeded"
        assert "READY-4" in text_of((await c.threads.get_state(t[4].id)).values["messages"][-1])
        # the threads whose runs were cut off by the close take a new real turn without replay
        r = await c.runs.invoke(t[0].id, prompt("Never mind. Reply with exactly: OK"))
        assert text_of(r["messages"][-1]).strip() and not (await c.threads.get_state(t[0].id)).next
