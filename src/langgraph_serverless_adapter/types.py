"""Small application metadata only; graph state and stream parts stay native."""
from __future__ import annotations
from dataclasses import dataclass, field
from typing import Any

#: Run states. `queued` and `held` have not executed; `running` executes in its owner's process; the rest are
#: final for the attempt. `waiting_interrupt` ended on a native interrupt (answered by a new, linked run).
RUN_STATES = ("queued", "held", "running", "waiting_interrupt", "succeeded", "failed", "cancelled", "lost")
ACTIVE_STATES = ("queued", "held", "running")
FINAL_STATES = ("waiting_interrupt", "succeeded", "failed", "cancelled", "lost")


@dataclass(frozen=True, slots=True)
class Thread:
    id: str
    agent: str
    title: str
    metadata: dict[str, Any] = field(default_factory=dict)
    created_at: str = ""
    updated_at: str = ""
    deleting: bool = False
    # Readiness after the latest run: "idle", "busy" (running), "interrupted" (waits for a resume) or "error".
    status: str = "idle"
    error: str = ""  # why the latest run failed or was lost; empty unless status is "error"
    activity_at: str = ""  # creation or latest run start; the list order
    archived: bool = False
    parent_id: str | None = None  # fork source; kept after the source is deleted
    parent_checkpoint_id: str | None = None
    last_run_id: str | None = None


@dataclass(frozen=True, slots=True)
class Lineage:
    """One ancestor of a forked thread, nearest first."""
    thread_id: str
    checkpoint_id: str | None
    exists: bool
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class Run:
    """Persistent record of one execution attempt. Native results and stream parts are not stored here."""
    id: str
    thread_id: str
    state: str
    kind: str = "run"  # "run", "resume" or "replay"
    order: int = 0  # admission order within the data root; the cursor of `runs.list(before=...)`
    agent: str = ""
    binding: str = ""  # which registration built the graph, e.g. "coder#2:factory"
    revision: Any = None  # caller-supplied JSON configuration revision
    groups: tuple[str, ...] = ()
    owner_id: str | None = None
    predecessor_id: str | None = None  # the run whose interrupt this one answers
    correlation_id: str | None = None
    idempotency_key: str | None = None
    start_checkpoint_id: str | None = None
    end_checkpoint_id: str | None = None
    created_at: str = ""
    started_at: str | None = None
    finished_at: str | None = None
    cancel_requested_at: str | None = None
    error_type: str = ""
    error: str = ""
    reason: str = ""  # why it was cancelled, held, lost or refused at dispatch
    usage: dict[str, Any] | None = None  # summed native usage_metadata, only when the model reported it
    last_event: int = 0
    first_event: int = 1  # lower once-retained sequences were pruned
    events_dropped: int = 0
    transient_dropped: int = 0
    cleanup: dict[str, Any] | None = None  # cleanup errors or an uncertain (timed out) cleanup

    @property
    def final(self) -> bool:
        return self.state in FINAL_STATES


@dataclass(frozen=True, slots=True)
class Admission:
    """What an admission hook is told about the attempt it may still refuse."""
    run_id: str
    thread: Thread
    kind: str  # "run", "resume" or "replay"
    queued: bool  # True when a queued run is being dispatched, False for an immediate admission
    correlation_id: str | None = None
    idempotency_key: str | None = None
    groups: tuple[str, ...] = ()
    revision: Any = None  # the registration's caller revision
    binding: str = ""
    start_checkpoint_id: str | None = None

    @property
    def thread_id(self) -> str:
        return self.thread.id


@dataclass(frozen=True, slots=True)
class Event:
    """A run event. Durable events have a per-run sequence starting at 1; `durable=False` marks what cannot
    be replayed (a live native part, or a resync notice) and carries the last durable sequence."""
    run_id: str
    thread_id: str
    sequence: int
    kind: str
    timestamp: str = ""
    namespace: tuple[str, ...] = ()
    payload: Any = None
    durable: bool = True


@dataclass(frozen=True, slots=True)
class PendingInterrupts:
    """What a thread waits on, with the identity a decision should name."""
    thread_id: str
    checkpoint_id: str | None
    run_id: str | None  # the run that ended in `waiting_interrupt`, when this SDK version recorded it
    interrupts: tuple[Any, ...] = ()  # native Interrupt objects


@dataclass(frozen=True, slots=True)
class Page:
    items: tuple[Any, ...]
    next_cursor: str | None = None  # pass back to get the following page; None at the end


@dataclass(frozen=True, slots=True)
class Limits:
    """Admission limits shared by every client of one data root and namespace. None means unlimited."""
    max_concurrent: int | None = None
    groups: dict[str, int] = field(default_factory=dict)
    max_queued: int = 100

    def __post_init__(self):
        for value in (self.max_concurrent, *self.groups.values()):
            if value is not None and (not isinstance(value, int) or isinstance(value, bool) or value < 1):
                raise ValueError("limits must be positive integers")
        if not isinstance(self.max_queued, int) or self.max_queued < 0:
            raise ValueError("max_queued must be a nonnegative integer")
        if not all(isinstance(k, str) and k for k in self.groups):
            raise ValueError("group names must be nonempty strings")

    def to_json(self) -> dict:
        return {"max_concurrent": self.max_concurrent, "groups": dict(sorted(self.groups.items())), "max_queued": self.max_queued}

    @classmethod
    def from_json(cls, value: dict) -> "Limits":
        return cls(value.get("max_concurrent"), dict(value.get("groups") or {}), value.get("max_queued", 100))
