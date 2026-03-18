from __future__ import annotations

from collections.abc import Iterable
from typing import Any, TypeVar
from uuid import UUID

import asyncpg

from src.models.events import (
    ApplicationApproved,
    ApplicationSubmitted,
    Event,
    OptimisticConcurrencyError,
)

AggregateT = TypeVar("AggregateT")


class EventStore:
    def __init__(self, pool: asyncpg.Pool):
        self.pool = pool
        self._event_registry: dict[str, type[Event]] = {
            ApplicationSubmitted.event_type: ApplicationSubmitted,
            ApplicationApproved.event_type: ApplicationApproved,
        }

    async def load_aggregate(
        self, stream_id: UUID, aggregate_cls: type[AggregateT]
    ) -> AggregateT:
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT event_type, data
                FROM events
                WHERE stream_id = $1
                ORDER BY stream_position ASC
                """,
                stream_id,
            )

        aggregate = self._new_aggregate(aggregate_cls, stream_id)

        for row in rows:
            event = self._event_from_row(row["event_type"], row["data"])
            self._apply_event(aggregate, event)

        return aggregate

    async def append(
        self, stream_id: UUID, expected_version: int, events: Iterable[Event]
    ) -> None:
        new_events = list(events)

        async with self.pool.acquire() as conn:
            async with conn.transaction():
                stream_row = await conn.fetchrow(
                    """
                    SELECT current_version
                    FROM event_streams
                    WHERE stream_id = $1
                    FOR UPDATE
                    """,
                    stream_id,
                )

                if stream_row is None:
                    if expected_version != 0:
                        raise OptimisticConcurrencyError(
                            f"Stream {stream_id} does not exist; expected_version={expected_version}"
                        )
                    await conn.execute(
                        """
                        INSERT INTO event_streams(stream_id, current_version)
                        VALUES($1, 0)
                        """,
                        stream_id,
                    )
                    current_version = 0
                else:
                    current_version = int(stream_row["current_version"])

                if current_version != expected_version:
                    raise OptimisticConcurrencyError(
                        f"Version conflict for stream {stream_id}: "
                        f"expected={expected_version}, actual={current_version}"
                    )

                stream_position = current_version
                for event in new_events:
                    stream_position += 1
                    payload = event.to_payload()

                    await conn.execute(
                        """
                        INSERT INTO events(stream_id, stream_position, event_type, data)
                        VALUES($1, $2, $3, $4::jsonb)
                        """,
                        stream_id,
                        stream_position,
                        event.event_type,
                        payload,
                    )

                    await conn.execute(
                        """
                        INSERT INTO outbox(topic, payload)
                        VALUES($1, $2::jsonb)
                        """,
                        event.event_type,
                        {
                            "stream_id": str(stream_id),
                            "stream_position": stream_position,
                            "event_type": event.event_type,
                            "data": payload,
                        },
                    )

                await conn.execute(
                    """
                    UPDATE event_streams
                    SET current_version = $2
                    WHERE stream_id = $1
                    """,
                    stream_id,
                    stream_position,
                )

    def _event_from_row(self, event_type: str, data: dict[str, Any]) -> Event:
        event_cls = self._event_registry.get(event_type, Event)
        return event_cls.model_validate(data)

    def _new_aggregate(
        self, aggregate_cls: type[AggregateT], stream_id: UUID
    ) -> AggregateT:
        try:
            return aggregate_cls(stream_id=stream_id)
        except TypeError:
            try:
                return aggregate_cls(stream_id)
            except TypeError:
                return aggregate_cls()

    def _apply_event(self, aggregate: Any, event: Event) -> None:
        if hasattr(aggregate, "apply"):
            aggregate.apply(event)
            return

        handler_name = f"when_{event.event_type.lower()}"
        handler = getattr(aggregate, handler_name, None)
        if callable(handler):
            handler(event)
