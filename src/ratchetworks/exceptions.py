class DefinitionError(ValueError):
    """The workflow definition is invalid or unsupported."""


class InvalidResult(ValueError):
    """A callable/transport returned data that failed the output boundary."""


class OperationTimeout(TimeoutError):
    """Expiration observed by the execution boundary's own timer."""



class EntryClosed(RuntimeError):
    """The operation was charged, but this exact entry has been refused."""

    def __init__(self, stage, reason="authority_lost_after_intent"):
        self.stage = stage
        self.reason = reason
        super().__init__(reason)
