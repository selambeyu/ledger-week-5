from __future__ import annotations

from collections.abc import Callable
from typing import Any

from src.models.events import StoredEvent

UpcasterFn = Callable[[StoredEvent], StoredEvent]
PayloadUpcasterFn = Callable[[dict[str, Any]], dict[str, Any]]


class UpcasterRegistry:
    """
    Applies registered upcasters automatically until no matching transform remains.
    Registration key is (event_type, from_version).
    """

    def __init__(self) -> None:
        self._registry: dict[tuple[str, int], UpcasterFn] = {}

    def register(
        self,
        event_type: str,
        from_version: int,
        fn: UpcasterFn | None = None,
        *,
        to_version: int | None = None,
    ) -> Callable[[StoredEvent], StoredEvent] | Callable[[PayloadUpcasterFn], PayloadUpcasterFn]:
        if fn is not None:
            self._registry[(event_type, from_version)] = fn
            return fn

        target = to_version if to_version is not None else from_version + 1

        def decorator(payload_fn: PayloadUpcasterFn) -> PayloadUpcasterFn:
            def wrapped(ev: StoredEvent) -> StoredEvent:
                return ev.with_payload(payload_fn(dict(ev.payload)), version=target)

            self._registry[(event_type, from_version)] = wrapped
            return payload_fn

        return decorator

    def apply(self, event: StoredEvent) -> StoredEvent:
        out = event
        for _ in range(16):
            fn = self._registry.get((out.event_type, out.event_version))
            if fn is None:
                break
            upgraded = fn(out)
            if upgraded.event_type != out.event_type:
                break
            if upgraded.event_version <= out.event_version:
                break
            out = upgraded
        return out
