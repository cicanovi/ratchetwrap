from ..profile import INHERIT
from ..budget import positive_seconds
import asyncio
import inspect
import json
from dataclasses import dataclass, field
from typing import Any, Callable

from pydantic import TypeAdapter

from ..exceptions import InvalidResult, OperationTimeout


def validate_value(schema: Any, value: Any) -> Any:
    return value if schema is None else TypeAdapter(schema).validate_python(value)


@dataclass(frozen=True, slots=True)
class Function:
    """A trusted Python callable accepting one value and producing one value.

    Synchronous callables execute inline and must return promptly. Timeout
    applies to cooperative awaitables; this is not process confinement.
    """
    fn: Callable[[Any], Any]
    input_type: Any = None
    output_type: Any = None
    timeout: float = INHERIT
    _explicit_timeout: bool = field(init=False, repr=False, compare=False)
    _configuration: bytes | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if not callable(self.fn):
            raise TypeError("fn must be callable")
        object.__setattr__(self, "_explicit_timeout", self.timeout is not INHERIT)
        if not self._explicit_timeout:
            object.__setattr__(self, "timeout", 60.0)
        positive_seconds(self.timeout)

        if self._configuration is not None:
            from .._codec import ordered_bytes, read_bytes
            if type(self._configuration) is not bytes or ordered_bytes(read_bytes(self._configuration)) != self._configuration:
                raise ValueError("invalid frozen function configuration")
        try:
            signature = inspect.signature(self.fn)
        except (ValueError, TypeError) as exc:
            if self._configuration is not None:
                raise ValueError("configured function must have inspectable signature") from exc
        else:
            try:
                signature.bind(None, None) if self._configuration is not None else signature.bind(None)
            except TypeError as exc:
                raise ValueError("function signature disagrees with declared configuration") from exc

    @classmethod
    def configured(cls, fn, *, configuration, input_type=None, output_type=None, timeout=INHERIT):
        """Construct from exact declared settings used for each invocation.

        The callable accepts (value, configuration). The settings are detached
        on construction and on every invocation; the durable manifest and
        relevant approval subjects bind those same bytes. Trusted deployment
        revision still identifies all other Python behavior.
        """
        from .._codec import ordered_bytes
        return cls(fn, input_type, output_type, timeout, ordered_bytes(configuration))

    @property
    def configuration(self):
        from .._codec import read_bytes
        return None if self._configuration is None else read_bytes(self._configuration)

    def prepare(self, value: Any) -> Any:
        return validate_value(self.input_type, value)

    async def invoke_prepared(self, value: Any, timeout: float) -> Any:
        """Return the raw observation; the durable driver may record it before validation."""
        timeout = positive_seconds(timeout)
        loop = asyncio.get_running_loop()
        end = loop.time() + timeout
        timer = asyncio.timeout_at(end)
        try:
            async with timer:
                result = self.fn(value) if self._configuration is None else self.fn(value, self.configuration)
                if inspect.isawaitable(result):
                    result = await result
        except TimeoutError as exc:
            if timer.expired():
                raise OperationTimeout("execution timer expired") from exc
            # Even a callback raising the runtime's exception class has
            # no authority to assert expiry of our timer.
            if isinstance(exc, OperationTimeout):
                raise TimeoutError("application timeout") from exc
            raise
        if timer.expired() or loop.time() >= end:
            raise OperationTimeout("executor returned after deadline")
        return result

    def validate_output(self, result: Any) -> Any:
        try:
            return validate_value(self.output_type, result)
        except Exception:
            raise InvalidResult("function output did not satisfy the result contract") from None

    async def execute_prepared(self, value: Any, timeout: float) -> Any:
        return self.validate_output(await self.invoke_prepared(value, timeout))

    async def execute(self, value: Any) -> Any:
        return await self.execute_prepared(self.prepare(value), self.timeout)
