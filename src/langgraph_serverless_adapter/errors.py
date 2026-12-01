class AdapterError(RuntimeError):
    """SDK application boundary error; upstream exceptions are not wrapped."""

class Closed(AdapterError): pass
class ThreadNotFound(AdapterError): pass
class ThreadBusy(AdapterError): pass
class AgentNotFound(AdapterError): pass
class PendingInterrupt(AdapterError): pass
class IncompleteCheckpoint(AdapterError): pass
class RunStopped(AdapterError): pass
