"""Tiny native LangGraph graphs for the examples. No model, no Deep Agents: they run anywhere the SDK does."""
import asyncio
import operator
from typing import Annotated, TypedDict
from langgraph.config import get_stream_writer
from langgraph.graph import StateGraph, START, END


class State(TypedDict):
    notes: Annotated[list[str], operator.add]


def echo_graph(client, *, delay: float = 0.0, steps: int = 3):
    """Appends "seen: <last note>" after emitting a few custom stream parts."""
    async def work(state: State):
        write = get_stream_writer()
        for i in range(steps):
            write({"progress": i + 1, "of": steps})
            await asyncio.sleep(delay)
        return {"notes": [f"seen: {state['notes'][-1]}"]}
    builder = StateGraph(State)
    builder.add_node("work", work)
    builder.add_edge(START, "work")
    builder.add_edge("work", END)
    # A graph must be compiled with the client's own native checkpointer and store.
    return builder.compile(checkpointer=client.checkpointer, store=client.store)
