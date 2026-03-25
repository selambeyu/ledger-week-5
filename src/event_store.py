"""
Event persistence: the `events` table is append-only — no UPDATE/DELETE on stored rows.
Stream metadata (`event_streams.current_version`, `archived_at`) may change; projections
and checkpoints are derived state and may be rebuilt from the event log.
"""
from __future__ import annotations

import asyncio
import json
import logging
from collections import defaultdict
from collections.abc import AsyncIterator, Callable
from datetime import datetime, timezone
from typing import Any

from src.db import AsyncConnection, Pool, Record
from src.models.events import BaseEvent, OptimisticConcurrencyError, StoredEvent, StreamMetadata
from src.upcasting.enrich import enrich_decision_model_versions
from src.upcasting.upcasters import build_default_registry

logger = logging.getLogger(__name__)

Upcaster = Callable[[StoredEvent], StoredEvent]
DEFAULT_OUTBOX_DESTINATION = "default"


def _aggregate_type_for_stream(stream_id: str) -> str:
    if stream_id.startswith("loan-"):
        return "LoanApplication"
    if stream_id.startswith("agent-"):
        return "AgentSession"
    if stream_id.startswith("compliance-"):
        return "ComplianceRecord"
    if stream_id.startswith("audit-"):
        return "AuditLedger"
    if stream_id.startswith("docpkg-"):
        return "DocumentPackage"
    return "Unknown"


def _json_dumps(data: dict[str, Any]) -> str:
    return json.dumps(data, default=str)


async def _insert_events_and_outbox(
    conn: AsyncConnection,
    *,
    stream_id: str,
    events: list[BaseEvent],
    start_pos: int,
    base_meta: dict[str, Any],
    outbox_destination: str,
) -> int:
    new_version = start_pos - 1
    for i, ev in enumerate(events):
        pos = start_pos + i
        meta = dict(base_meta)
        payload = ev.to_payload()
        eid = ev.event_id
        await conn.execute(
            """
            INSERT INTO events (
                event_id, stream_id, stream_position, event_type, event_version,
                payload, metadata
            )
            VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7::jsonb)
            """,
            eid,
            stream_id,
            pos,
            ev.event_type,
            ev.event_version,
            _json_dumps(payload),
            _json_dumps(meta),
        )
        await conn.execute(
            """
            INSERT INTO outbox (event_id, destination, payload)
            VALUES ($1, $2, $3::jsonb)
            """,
            eid,
            outbox_destination,
            _json_dumps(
                {
                    "stream_id": stream_id,
                    "stream_position": pos,
                    "event_type": ev.event_type,
                    "payload": payload,
                }
            ),
        )
        new_version = pos
    return new_version


class EventStore:
    def __init__(
        self,
        pool: Pool,
        *,
        upcaster: Upcaster | None = None,
        outbox_destination: str = DEFAULT_OUTBOX_DESTINATION,
    ) -> None:
        self._pool = pool
        self._upcaster = upcaster or build_default_registry().apply
        self._outbox_destination = outbox_destination

    @property
    def pool(self) -> Pool:
        return self._pool

    def _apply_upcast(self, row: StoredEvent) -> StoredEvent:
        if self._upcaster is None:
            return row
        return self._upcaster(row)

    def _row_to_stored(self, row: Record) -> StoredEvent:
        return StoredEvent(
            event_id=row["event_id"],
            stream_id=row["stream_id"],
            stream_position=int(row["stream_position"]),
            global_position=int(row["global_position"]),
            event_type=row["event_type"],
            event_version=int(row["event_version"]),
            payload=dict(row["payload"]),
            metadata=dict(row["metadata"]),
            recorded_at=row["recorded_at"],
        )

    async def append(
        self,
        stream_id: str,
        events: list[BaseEvent],
        expected_version: int,
        correlation_id: str | None = None,
        causation_id: str | None = None,
    ) -> int:
        if not events:
            v = await self.stream_version(stream_id)
            if v < 0:
                return -1
            return v

        base_meta: dict[str, Any] = {}
        if correlation_id is not None:
            base_meta["correlation_id"] = correlation_id
        if causation_id is not None:
            base_meta["causation_id"] = causation_id

        n = len(events)
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                if expected_version == -1:
                    created = await conn.fetchrow(
                        """
                        INSERT INTO event_streams (stream_id, aggregate_type, current_version)
                        VALUES ($1, $2, 0)
                        ON CONFLICT (stream_id) DO NOTHING
                        RETURNING current_version
                        """,
                        stream_id,
                        _aggregate_type_for_stream(stream_id),
                    )
                    if created is None:
                        row = await conn.fetchrow(
                            "SELECT current_version FROM event_streams WHERE stream_id = $1",
                            stream_id,
                        )
                        actual = int(row["current_version"]) if row else -1
                        raise OptimisticConcurrencyError(
                            f"OCC on {stream_id!r}: expected {expected_version}, actual {actual}",
                            stream_id=stream_id,
                            expected_version=expected_version,
                            actual_version=actual,
                        )
                    new_version = await _insert_events_and_outbox(
                        conn,
                        stream_id=stream_id,
                        events=events,
                        start_pos=1,
                        base_meta=base_meta,
                        outbox_destination=self._outbox_destination,
                    )
                    await conn.execute(
                        "UPDATE event_streams SET current_version = $2 WHERE stream_id = $1",
                        stream_id,
                        new_version,
                    )
                    return new_version

                bumped = await conn.fetchrow(
                    """
                    UPDATE event_streams
                    SET current_version = current_version + $3
                    WHERE stream_id = $1 AND current_version = $2
                    RETURNING current_version
                    """,
                    stream_id,
                    expected_version,
                    n,
                )
                if bumped is None:
                    row = await conn.fetchrow(
                        "SELECT current_version FROM event_streams WHERE stream_id = $1",
                        stream_id,
                    )
                    actual = int(row["current_version"]) if row else -1
                    raise OptimisticConcurrencyError(
                        f"OCC on {stream_id!r}: expected {expected_version}, actual {actual}",
                        stream_id=stream_id,
                        expected_version=expected_version,
                        actual_version=actual,
                    )
                new_version = await _insert_events_and_outbox(
                    conn,
                    stream_id=stream_id,
                    events=events,
                    start_pos=expected_version + 1,
                    base_meta=base_meta,
                    outbox_destination=self._outbox_destination,
                )
                return new_version

    async def load_stream(
        self,
        stream_id: str,
        from_position: int = 0,
        to_position: int | None = None,
        *,
        apply_upcast: bool = True,
    ) -> list[StoredEvent]:
        q = (
            "SELECT event_id, stream_id, stream_position, global_position, event_type, "
            "event_version, payload, metadata, recorded_at FROM events "
            "WHERE stream_id = $1 AND stream_position >= $2"
        )
        args: list[Any] = [stream_id, from_position]
        if to_position is not None:
            q += " AND stream_position <= $3"
            args.append(to_position)
        q += " ORDER BY stream_position ASC"

        async with self._pool.acquire() as conn:
            rows = await conn.fetch(q, *args)
        out: list[StoredEvent] = []
        for row in rows:
            se = self._row_to_stored(row)
            if apply_upcast:
                se = self._apply_upcast(se)
                se = await enrich_decision_model_versions(self, se)
            out.append(se)
        return out

    async def load_all(
        self,
        from_global_position: int = 0,
        event_types: list[str] | None = None,
        batch_size: int = 500,
    ) -> AsyncIterator[StoredEvent]:
        pos = from_global_position
        while True:
            async with self._pool.acquire() as conn:
                if event_types:
                    rows = await conn.fetch(
                        """
                        SELECT event_id, stream_id, stream_position, global_position, event_type,
                               event_version, payload, metadata, recorded_at
                        FROM events
                        WHERE global_position > $1 AND event_type = ANY($2::text[])
                        ORDER BY global_position ASC
                        LIMIT $3
                        """,
                        pos,
                        event_types,
                        batch_size,
                    )
                else:
                    rows = await conn.fetch(
                        """
                        SELECT event_id, stream_id, stream_position, global_position, event_type,
                               event_version, payload, metadata, recorded_at
                        FROM events
                        WHERE global_position > $1
                        ORDER BY global_position ASC
                        LIMIT $2
                        """,
                        pos,
                        batch_size,
                    )
            if not rows:
                break
            for row in rows:
                se = self._row_to_stored(row)
                se = self._apply_upcast(se)
                se = await enrich_decision_model_versions(self, se)
                yield se
            pos = int(rows[-1]["global_position"])
            if len(rows) < batch_size:
                break

    async def stream_version(self, stream_id: str) -> int:
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT current_version FROM event_streams WHERE stream_id = $1",
                stream_id,
            )
        if row is None:
            return -1
        return int(row["current_version"])

    async def archive_stream(self, stream_id: str) -> None:
        async with self._pool.acquire() as conn:
            await conn.execute(
                "UPDATE event_streams SET archived_at = NOW() WHERE stream_id = $1",
                stream_id,
            )

    async def get_stream_metadata(self, stream_id: str) -> StreamMetadata:
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT stream_id, aggregate_type, current_version, created_at, archived_at, metadata
                FROM event_streams WHERE stream_id = $1
                """,
                stream_id,
            )
        if row is None:
            raise KeyError(f"Unknown stream: {stream_id}")
        return StreamMetadata(
            stream_id=row["stream_id"],
            aggregate_type=row["aggregate_type"],
            current_version=int(row["current_version"]),
            created_at=row["created_at"],
            archived_at=row["archived_at"],
            metadata=dict(row["metadata"]),
        )

    async def latest_global_position(self) -> int:
        async with self._pool.acquire() as conn:
            row = await conn.fetchval("SELECT MAX(global_position) FROM events")
        return int(row or 0)


class InMemoryEventStore:
    """Asyncio-safe in-memory store; same OCC semantics as EventStore (for tests)."""

    def __init__(self, *, upcaster: Upcaster | None = None) -> None:
        self._streams: dict[str, list[StoredEvent]] = defaultdict(list)
        self._version: dict[str, int] = {}
        self._global: list[StoredEvent] = []
        self._meta: dict[str, StreamMetadata] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._locks_init = asyncio.Lock()
        self._upcaster = upcaster
        self._outbox: list[dict[str, Any]] = []

    async def _stream_lock(self, stream_id: str) -> asyncio.Lock:
        async with self._locks_init:
            if stream_id not in self._locks:
                self._locks[stream_id] = asyncio.Lock()
            return self._locks[stream_id]

    def _apply_upcast(self, e: StoredEvent) -> StoredEvent:
        if self._upcaster is None:
            return e
        return self._upcaster(e)

    async def append(
        self,
        stream_id: str,
        events: list[BaseEvent],
        expected_version: int,
        correlation_id: str | None = None,
        causation_id: str | None = None,
    ) -> int:
        lock = await self._stream_lock(stream_id)
        async with lock:
            actual = self._version.get(stream_id, -1)
            if actual != expected_version:
                raise OptimisticConcurrencyError(
                    f"OCC on {stream_id!r}: expected {expected_version}, actual {actual}",
                    stream_id=stream_id,
                    expected_version=expected_version,
                    actual_version=actual,
                )
            if stream_id not in self._meta:
                self._meta[stream_id] = StreamMetadata(
                    stream_id=stream_id,
                    aggregate_type=_aggregate_type_for_stream(stream_id),
                    current_version=0,
                    created_at=datetime.now(timezone.utc),
                    metadata={},
                )

            base_meta: dict[str, Any] = {}
            if correlation_id is not None:
                base_meta["correlation_id"] = correlation_id
            if causation_id is not None:
                base_meta["causation_id"] = causation_id

            logical = actual if actual >= 0 else 0
            start = logical + 1
            new_v = actual
            for i, ev in enumerate(events):
                pos = start + i
                gp = len(self._global) + 1
                meta = {**base_meta}
                payload = ev.to_payload()
                recorded = datetime.now(timezone.utc)
                se = StoredEvent(
                    event_id=ev.event_id,
                    stream_id=stream_id,
                    stream_position=pos,
                    global_position=gp,
                    event_type=ev.event_type,
                    event_version=ev.event_version,
                    payload=payload,
                    metadata=meta,
                    recorded_at=recorded,
                )
                self._streams[stream_id].append(se)
                self._global.append(se)
                self._outbox.append(
                    {
                        "event_id": str(ev.event_id),
                        "destination": DEFAULT_OUTBOX_DESTINATION,
                        "payload": {
                            "stream_id": stream_id,
                            "stream_position": pos,
                            "event_type": ev.event_type,
                            "payload": payload,
                        },
                    }
                )
                new_v = pos
            self._version[stream_id] = new_v
            if stream_id in self._meta:
                m = self._meta[stream_id]
                self._meta[stream_id] = m.model_copy(update={"current_version": new_v})
            return new_v

    async def load_stream(
        self,
        stream_id: str,
        from_position: int = 0,
        to_position: int | None = None,
        *,
        apply_upcast: bool = True,
    ) -> list[StoredEvent]:
        items = [e for e in self._streams.get(stream_id, []) if e.stream_position >= from_position]
        if to_position is not None:
            items = [e for e in items if e.stream_position <= to_position]
        out: list[StoredEvent] = []
        for e in items:
            se = e.model_copy(deep=True)
            if apply_upcast:
                se = self._apply_upcast(se)
                se = await enrich_decision_model_versions(self, se)
            out.append(se)
        return out

    async def load_all(
        self,
        from_global_position: int = 0,
        event_types: list[str] | None = None,
        batch_size: int = 500,
    ) -> AsyncIterator[StoredEvent]:
        batch: list[StoredEvent] = []
        for e in self._global:
            if e.global_position <= from_global_position:
                continue
            if event_types and e.event_type not in event_types:
                continue
            ue = self._apply_upcast(e.model_copy(deep=True))
            ue = await enrich_decision_model_versions(self, ue)
            batch.append(ue)
            if len(batch) >= batch_size:
                for x in batch:
                    yield x
                batch = []
        for x in batch:
            yield x

    async def stream_version(self, stream_id: str) -> int:
        return self._version.get(stream_id, -1)

    async def archive_stream(self, stream_id: str) -> None:
        if stream_id in self._meta:
            m = self._meta[stream_id]
            self._meta[stream_id] = m.model_copy(
                update={"archived_at": datetime.now(timezone.utc)}
            )

    async def get_stream_metadata(self, stream_id: str) -> StreamMetadata:
        if stream_id not in self._meta:
            raise KeyError(stream_id)
        return self._meta[stream_id]

    async def latest_global_position(self) -> int:
        return self._global[-1].global_position if self._global else 0

    @property
    def pool(self) -> None:
        return None
