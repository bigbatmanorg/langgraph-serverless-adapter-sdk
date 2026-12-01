"""In-memory native graph registry. The caller owns agent configuration."""
from __future__ import annotations
from inspect import isawaitable
import json
from typing import Any, Callable
from .errors import AgentNotFound
from .types import Thread


class Agents:
    def __init__(self, client):
        self._client = client
        self._entries: dict[str, tuple[bool, Any, str, Any, Any]] = {}
        self._registrations = 0

    def _validate(self, graph):
        if not all(callable(getattr(graph, m, None)) for m in ("ainvoke", "astream", "aget_state", "aget_state_history")):
            raise TypeError("Expected a native compiled LangGraph graph")
        if graph.checkpointer is not self._client.checkpointer or graph.store is not self._client.store:
            raise ValueError("Graph must use this client's native checkpointer and store")
        return graph

    def register(self, name: str, graph: Any, *, revision: Any = None, admit: Callable[..., Any] | None = None) -> None:
        """`revision` is any JSON value naming the caller's configuration (a version, a model alias, a hash);
        it is recorded with every run of this registration and never interpreted.

        `admit(admission, scope)` (sync or async) is called once for every execution attempt of this agent, for
        an immediate admission and for a queued run being dispatched alike: after the attempt was validated
        against native state, while its thread is exclusively claimed, and before anything is recorded as
        started or executed. It is the place to re-check policy and to acquire what the run needs on `scope`.
        If it raises, the graph does not run and nothing reaches the thread's history; what it put on the
        scope is released once. It is never called for reads."""
        self._add(name, False, self._validate(graph), revision, admit)

    def register_factory(self, name: str, factory: Callable[[Thread], Any], *, revision: Any = None,
                         admit: Callable[..., Any] | None = None) -> None:
        """`factory(thread)` builds the graph for each admission and each read. `revision` and `admit` as in
        `register`."""
        if not callable(factory):
            raise TypeError("factory must be callable")
        self._add(name, True, factory, revision, admit)

    def _add(self, name, is_factory, value, revision, admit=None):
        self._client._check()
        if not isinstance(name, str) or not name.strip():
            raise ValueError("Agent name must be nonempty")
        if name in self._entries:
            raise ValueError(f"Agent already registered: {name}")
        if admit is not None and not callable(admit):
            raise TypeError("admit must be callable")
        if revision is not None:
            revision = json.loads(json.dumps(revision, allow_nan=False))
        self._registrations += 1
        binding = f"{name}#{self._registrations}:{'factory' if is_factory else 'graph'}"
        self._entries[name] = (is_factory, value, binding, revision, admit)

    def unregister(self, name: str) -> None:
        """Forget a name so it can be registered again. Runs already started keep their graph."""
        self._client._check()
        if self._entries.pop(name, None) is None:
            raise AgentNotFound(name)

    def get(self, name: str) -> Any:
        self._client._check()
        try:
            return self._entries[name][1]
        except KeyError:
            raise AgentNotFound(name) from None

    def list(self) -> list[str]:
        self._client._check()
        return sorted(self._entries)

    async def _bind(self, thread: Thread, name: str | None = None):
        """The graph for one operation, with the binding and revision in force at this moment."""
        name = thread.agent if name is None else name
        self.get(name)
        is_factory, entry, binding, revision, admit = self._entries[name]
        if is_factory:
            entry = entry(thread)
            if isawaitable(entry):
                entry = await entry
        return self._validate(entry), binding, revision, admit

    async def _resolve(self, thread: Thread, name: str | None = None):
        return (await self._bind(thread, name))[0]
