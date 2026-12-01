"""Run-scoped caller resources. The runtime finalizes what was handed to a run, once, however the run ends."""
from __future__ import annotations
import asyncio
from contextvars import ContextVar
from dataclasses import dataclass
from inspect import isawaitable
import logging
from typing import Any, Callable

log = logging.getLogger("langgraph_serverless_adapter")
_current: ContextVar["RunContext | None"] = ContextVar("lsa_current_run", default=None)


class RunScope:
    """Like `contextlib.AsyncExitStack`, bound to one run. Cleanups run last-in first-out exactly once, after
    the graph stopped (finished, failed or cancelled) and when admission-time setup fails half way. One failing
    cleanup does not skip the others and never replaces the run's own error.

    `on_cancel` callbacks run when cancellation is requested (stop, cancel, owner stream closed, client close),
    before the run's task is cancelled: the place to signal a subprocess the caller manages. Python
    cancellation is cooperative; the callback is what reaches code that does not listen to it.

    The scope owns only what is registered here. Long-lived graphs, models and shared MCP clients stay the
    caller's and are never closed by the runtime."""

    def __init__(self):
        self._cleanups: list[tuple[str, Callable[[], Any]]] = []
        self._cancel: list[Callable[[], Any]] = []
        self._closed = False
        self.errors: list[str] = []
        self.uncertain = False  # a cleanup did not finish within the bound

    def _open(self):
        if self._closed:
            raise RuntimeError("The run's resource scope is already closed")

    async def enter_async_context(self, manager):
        self._open()
        value = await manager.__aenter__()
        self._cleanups.append((type(manager).__name__, lambda: manager.__aexit__(None, None, None)))
        return value

    def enter_context(self, manager):
        self._open()
        value = manager.__enter__()
        self._cleanups.append((type(manager).__name__, lambda: manager.__exit__(None, None, None)))
        return value

    def callback(self, function, /, *args, **kwargs):
        """Register a sync or async cleanup."""
        self._open()
        self._cleanups.append((getattr(function, "__name__", "callback"), lambda: function(*args, **kwargs)))
        return function

    def on_cancel(self, function, /, *args, **kwargs):
        self._open()
        self._cancel.append(lambda: function(*args, **kwargs))
        return function

    def _cancelling(self) -> list[asyncio.Future]:
        """Run cancel callbacks once; async ones are returned as tasks for the finalizer to bound."""
        pending, callbacks = [], self._cancel
        self._cancel = []
        for callback in callbacks:
            try:
                result = callback()
                if isawaitable(result):
                    pending.append(asyncio.ensure_future(result))
            except Exception as e:
                self._failed("on_cancel", e)
        return pending

    def _failed(self, name, error):
        self.errors.append(f"{name}: {type(error).__name__}")
        log.error("Run cleanup %s failed", name, exc_info=error)

    async def _close(self, timeout: float, pending=()) -> None:
        if self._closed:
            return
        self._closed = True
        async def run():
            for task in pending:
                try:
                    await task
                except Exception as e:
                    self._failed("on_cancel", e)
            while self._cleanups:
                name, cleanup = self._cleanups.pop()
                try:
                    result = cleanup()
                    if isawaitable(result):
                        await result
                except Exception as e:
                    self._failed(name, e)
        try:
            await asyncio.wait_for(run(), timeout)
        except (asyncio.TimeoutError, TimeoutError):
            self.uncertain = True
            left = [name for name, _ in self._cleanups]
            self.errors.append(f"cleanup timed out after {timeout}s; not finished: {', '.join(left) or 'a running cleanup'}")
            log.error("Run cleanup timed out after %ss", timeout)

    def report(self) -> dict | None:
        return {"errors": list(self.errors), "uncertain": self.uncertain} if self.errors else None


@dataclass(frozen=True, slots=True)
class RunContext:
    run_id: str
    thread_id: str
    scope: RunScope


def current_run() -> RunContext | None:
    """The run executing the calling graph node, tool or middleware; None outside a run."""
    return _current.get()
