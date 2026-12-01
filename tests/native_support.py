"""Only the LLM is scripted; all graph, middleware, tool and persistence code is real."""
from __future__ import annotations
import asyncio
import json
from collections.abc import Callable
from typing import Any
from uuid import uuid4
from deepagents import create_deep_agent
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, AIMessageChunk, HumanMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatGenerationChunk, ChatResult
from pydantic import Field


def prompt(text):
    return {"messages": [{"role": "user", "content": text}]}


def human_texts(messages):
    return [str(m.content) for m in messages if isinstance(m, HumanMessage)]


def last_tools(messages):
    last = max((i for i, m in enumerate(messages) if isinstance(m, HumanMessage)), default=-1)
    return [m for m in messages[last + 1:] if isinstance(m, ToolMessage)]


def call(name, **args):
    return AIMessage(content="", tool_calls=[{"name": name, "args": args, "id": f"call_{uuid4().hex}", "type": "tool_call"}])


class Scripted(BaseChatModel):
    script: Callable = Field(exclude=True)
    delay: float = 0.0

    @property
    def _llm_type(self):
        return "adapter-test-scripted"

    def bind_tools(self, tools, **kwargs):
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        return ChatResult(generations=[ChatGeneration(message=self.script(messages))])

    async def _agenerate(self, messages, stop=None, run_manager=None, **kwargs):
        if self.delay:
            await asyncio.sleep(self.delay)
        return self._generate(messages, stop=stop, **kwargs)

    @staticmethod
    def chunks(message):
        if message.tool_calls:
            yield AIMessageChunk(content="", tool_call_chunks=[
                {"name": c["name"], "args": json.dumps(c["args"]), "id": c["id"], "index": i}
                for i, c in enumerate(message.tool_calls)])
        else:
            text = str(message.content)
            # Preserve exact text while making multiple genuine native stream chunks.
            for pos in range(0, max(len(text), 1), 4):
                yield AIMessageChunk(content=text[pos:pos+4])

    def _stream(self, messages, stop=None, run_manager=None, **kwargs):
        for part in self.chunks(self.script(messages)):
            yield ChatGenerationChunk(message=part)

    async def _astream(self, messages, stop=None, run_manager=None, **kwargs):
        for part in self.chunks(self.script(messages)):
            if self.delay:
                await asyncio.sleep(self.delay)
            yield ChatGenerationChunk(message=part)


def graph(client, script=None, *, model=None, **kwargs):
    if model is None:
        model = Scripted(script=script or (lambda m: AIMessage(content=" | ".join(human_texts(m)))))
    return create_deep_agent(model=model, checkpointer=client.checkpointer, store=client.store, **kwargs)


def text_of(message):
    if isinstance(message.content, str):
        return message.content
    return "".join(b.get("text", "") for b in message.content if isinstance(b, dict) and b.get("type") == "text")


def messages_in(part):
    if part["type"] == "messages":
        return [part["data"][0]]
    if part["type"] == "updates" and isinstance(part["data"], dict):
        return [m for v in part["data"].values() if isinstance(v, dict) for m in v.get("messages", [])]
    return []


def pending(state):
    return getattr(state, "interrupts", ()) or tuple(i for t in state.tasks for i in t.interrupts)


def decision(state, kind):
    # Native HITL payload, keyed by the actual persisted interrupt ID.
    return {i.id: {"decisions": [{"type": kind} for _ in i.value["action_requests"]]} for i in pending(state)}
