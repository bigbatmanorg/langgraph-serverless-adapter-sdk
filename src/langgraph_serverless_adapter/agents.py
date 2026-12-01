"""In-memory native graph registry. The caller owns agent configuration."""
from inspect import isawaitable
from typing import Any, Callable
from .errors import AgentNotFound
from .types import Thread

class Agents:
    def __init__(self, client):
        self._client = client
        self._entries: dict[str, tuple[bool, Any]] = {}

    def _validate(self, graph):
        if not all(callable(getattr(graph, m, None)) for m in ("ainvoke", "astream", "aget_state", "aget_state_history")):
            raise TypeError("Expected a native compiled LangGraph graph")
        if graph.checkpointer is not self._client.checkpointer or graph.store is not self._client.store:
            raise ValueError("Graph must use this client's native checkpointer and store")
        return graph

    def register(self, name: str, graph: Any) -> None:
        self._add(name, False, self._validate(graph))

    def register_factory(self, name: str, factory: Callable[[Thread], Any]) -> None:
        if not callable(factory):
            raise TypeError("factory must be callable")
        self._add(name, True, factory)

    def _add(self, name, is_factory, value):
        self._client._check()
        if not isinstance(name, str) or not name.strip():
            raise ValueError("Agent name must be nonempty")
        if name in self._entries:
            raise ValueError(f"Agent already registered: {name}")
        self._entries[name] = (is_factory, value)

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

    async def _resolve(self, thread: Thread, name: str | None = None):
        name = thread.agent if name is None else name
        entry = self.get(name)
        if self._entries[name][0]:
            entry = entry(thread)
            if isawaitable(entry):
                entry = await entry
        return self._validate(entry)
