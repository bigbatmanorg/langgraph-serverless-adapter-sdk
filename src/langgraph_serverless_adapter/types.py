"""Small application metadata only; graph state and events stay native."""
from dataclasses import dataclass, field
from typing import Any

@dataclass(frozen=True, slots=True)
class Thread:
    id: str
    agent: str
    title: str
    metadata: dict[str, Any] = field(default_factory=dict)
    created_at: str = ""
    updated_at: str = ""
    deleting: bool = False
    # Outcome of the latest run: "idle", "busy" (running), "interrupted" (waits for a resume) or "error".
    status: str = "idle"
    error: str = ""  # why the latest run failed; empty unless status is "error"
