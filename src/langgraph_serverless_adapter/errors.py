class AdapterError(RuntimeError):
    """SDK application boundary error; upstream exceptions are not wrapped."""

class Closed(AdapterError): pass
class ThreadNotFound(AdapterError): pass
class ThreadBusy(AdapterError): pass
class ThreadArchived(AdapterError):
    """The thread is archived: restore it before running it."""
class AgentNotFound(AdapterError): pass
class PendingInterrupt(AdapterError): pass
class StaleDecision(PendingInterrupt):
    """A resume named a checkpoint or run that is no longer the one waiting."""
class IncompleteCheckpoint(AdapterError): pass
class CheckpointNotFound(AdapterError):
    """The named checkpoint does not exist in the selected thread."""
class RunStopped(AdapterError): pass
class RunNotFound(AdapterError): pass
class CapacityExceeded(AdapterError):
    """A concurrency limit is reached and the run was not asked to queue."""
class QueueFull(AdapterError): pass
class HoldRun(AdapterError):
    """Raise from an admission hook to leave a queued run `held` (with this text as its reason) instead of
    failing it. For a run that was not queued it is an ordinary refusal: the caller gets it and no run exists."""
class UnsafeFork(AdapterError):
    """The selected checkpoint is not a completed one; forking it could repeat or resume side effects."""
class Unsupported(AdapterError):
    """Deliberately not offered because it cannot be done safely with the installed upstream."""
class LimitsConflict(AdapterError):
    """Another live client of the data root uses different admission limits."""
class SchemaMismatch(AdapterError):
    """The data root was written by an incompatible SDK version or an unexpected upstream schema."""
