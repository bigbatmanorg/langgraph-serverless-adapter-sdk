"""Fan-out of one run's native stream parts. The producer never waits for an observer."""
from __future__ import annotations
import asyncio
from collections import deque

LAG = "adapter.lag"  # `type` of the part an observer receives in place of the parts it was too slow for
_EMPTY = object()


def approx_size(value, _depth=0) -> int:
    """Cheap, bounded estimate of a native part's payload in bytes."""
    if isinstance(value, (str, bytes, bytearray)):
        return len(value) + 48
    if _depth > 4:
        return 64
    if isinstance(value, dict):
        return 64 + sum(approx_size(v, _depth + 1) for _, v in zip(range(64), value.values()))
    if isinstance(value, (list, tuple)):
        return 56 + sum(approx_size(v, _depth + 1) for v in value[:64])
    content = getattr(value, "content", None)
    if content is not None:  # a message: text plus tool-call chunks dominate
        return 256 + approx_size(content, _depth + 1) + approx_size(getattr(value, "tool_call_chunks", None) or (), _depth + 1)
    return 64


class Observer:
    """One reader's bounded ring. When it overflows the oldest parts go and the reader is told how many."""
    __slots__ = ("hub", "parts", "bytes", "lost", "wake")

    def __init__(self, hub):
        self.hub, self.parts, self.bytes, self.lost, self.wake = hub, deque(), 0, 0, asyncio.Event()

    def push(self, part, size):
        self.parts.append((part, size))
        self.bytes += size
        while len(self.parts) > self.hub.max_parts or (self.bytes > self.hub.max_bytes and len(self.parts) > 1):
            self.bytes -= self.parts.popleft()[1]
            self.lost += 1
            self.hub.dropped += 1
        self.wake.set()

    def pop(self):
        if self.lost:
            lost, self.lost = self.lost, 0
            return {"type": LAG, "ns": (), "data": {"dropped": lost}}
        if self.parts:
            part, size = self.parts.popleft()
            self.bytes -= size
            return part
        return _EMPTY

    def close(self):
        self.hub.observers.discard(self)
        self.parts.clear()
        self.bytes = 0


class Hub:
    def __init__(self, max_parts: int, max_bytes: int):
        self.max_parts, self.max_bytes = max_parts, max_bytes
        self.observers: set[Observer] = set()
        self.dropped = 0  # parts some observer did not get
        self.closed = False

    def subscribe(self) -> Observer:
        observer = Observer(self)
        if self.closed:
            observer.wake.set()
        else:
            self.observers.add(observer)
        return observer

    def publish(self, part) -> None:
        if self.observers:
            size = approx_size(part)
            for observer in self.observers:
                observer.push(part, size)

    def close(self) -> None:
        self.closed = True
        for observer in self.observers:
            observer.wake.set()
