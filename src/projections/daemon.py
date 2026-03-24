from __future__ import annotations

import asyncio
import logging
from datetime import datetime
from typing import TYPE_CHECKING, Any, Protocol

from src.db import AsyncConnection, Pool, Record
from src.models.events import StoredEvent

if TYPE_CHECKING:
    from src.event_store import EventStore

logger = logging.getLogger(__name__)


class Projection(Protocol):
    name: str
    subscribed: frozenset[str]

    async def apply(self, conn: AsyncConnection, event: StoredEvent) -> None: ...


def _stored_from_row(row: Record) -> StoredEvent:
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


class ProjectionDaemon:
    def __init__(
        self,
        store: EventStore,
        projections: list[Projection],
        *,
        poll_interval_ms: int = 100,
        batch_size: int = 500,
        max_retries: int = 3,
    ) -> None:
        pool = store.pool
        if pool is None:
            raise TypeError("ProjectionDaemon requires EventStore backed by database Pool")
        self._pool: Pool = pool
        self._store = store
        self._projections = projections
        self._poll_interval_ms = poll_interval_ms
        self._batch_size = batch_size
        self._max_retries = max_retries
        self._running = False

    async def _ensure_checkpoints(self, conn: AsyncConnection) -> dict[str, int]:
        out: dict[str, int] = {}
        for p in self._projections:
            await conn.execute(
                """
                INSERT INTO projection_checkpoints (projection_name, last_position)
                VALUES ($1, 0)
                ON CONFLICT (projection_name) DO NOTHING
                """,
                p.name,
            )
            row = await conn.fetchrow(
                "SELECT last_position FROM projection_checkpoints WHERE projection_name = $1",
                p.name,
            )
            out[p.name] = int(row["last_position"]) if row else 0
        return out

    async def _process_batch(self) -> bool:
        async with self._pool.acquire() as conn:
            checkpoints = await self._ensure_checkpoints(conn)
        if not checkpoints:
            return False
        min_gp = min(checkpoints.values())

        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT event_id, stream_id, stream_position, global_position, event_type,
                       event_version, payload, metadata, recorded_at
                FROM events
                WHERE global_position > $1
                ORDER BY global_position ASC
                LIMIT $2
                """,
                min_gp,
                self._batch_size,
            )
        if not rows:
            return False

        for row in rows:
            ev = _stored_from_row(row)
            rec_at: datetime = ev.recorded_at
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    fresh = await self._ensure_checkpoints(conn)
                    for p in self._projections:
                        last = fresh[p.name]
                        if last >= ev.global_position:
                            continue
                        if ev.event_type in p.subscribed:
                            for attempt in range(self._max_retries):
                                try:
                                    await p.apply(conn, ev)
                                    break
                                except Exception:
                                    logger.exception(
                                        "projection=%s global_position=%s attempt=%s",
                                        p.name,
                                        ev.global_position,
                                        attempt + 1,
                                    )
                            else:
                                logger.error(
                                    "skipping event for projection=%s gp=%s",
                                    p.name,
                                    ev.global_position,
                                )
                        await conn.execute(
                            """
                            UPDATE projection_checkpoints
                            SET last_position = $2,
                                last_event_recorded_at = $3,
                                updated_at = NOW()
                            WHERE projection_name = $1
                            """,
                            p.name,
                            ev.global_position,
                            rec_at,
                        )
                        fresh[p.name] = ev.global_position
        return True

    async def get_lag(self) -> dict[str, int]:
        head = await self._store.latest_global_position()
        out: dict[str, int] = {}
        async with self._pool.acquire() as conn:
            cp = await self._ensure_checkpoints(conn)
            for name, lp in cp.items():
                out[name] = max(0, head - lp)
        return out

    async def get_lag_ms(self) -> dict[str, float]:
        async with self._pool.acquire() as conn:
            head_row = await conn.fetchrow(
                "SELECT recorded_at FROM events ORDER BY global_position DESC LIMIT 1"
            )
            head_ts = head_row["recorded_at"] if head_row else None
            out: dict[str, float] = {}
            for p in self._projections:
                row = await conn.fetchrow(
                    """
                    SELECT last_event_recorded_at FROM projection_checkpoints
                    WHERE projection_name = $1
                    """,
                    p.name,
                )
                cp_ts = row["last_event_recorded_at"] if row else None
                if head_ts is None or cp_ts is None:
                    out[p.name] = 0.0
                else:
                    delta = head_ts - cp_ts
                    out[p.name] = max(0.0, delta.total_seconds() * 1000.0)
            return out

    async def run_forever(self) -> None:
        self._running = True
        while self._running:
            await self._process_batch()
            await asyncio.sleep(self._poll_interval_ms / 1000)

    def stop(self) -> None:
        self._running = False

    async def rebuild_from_scratch(self) -> None:
        async with self._pool.acquire() as conn:
            await conn.execute(
                "TRUNCATE application_summary, agent_performance_ledger, application_orchestrator"
            )
            await conn.execute(
                "TRUNCATE compliance_audit_current, compliance_audit_snapshots"
            )
            for p in self._projections:
                await conn.execute(
                    """
                    INSERT INTO projection_checkpoints (projection_name, last_position, last_event_recorded_at)
                    VALUES ($1, 0, NULL)
                    ON CONFLICT (projection_name) DO UPDATE SET
                        last_position = 0,
                        last_event_recorded_at = NULL,
                        updated_at = NOW()
                    """,
                    p.name,
                )
        while await self._process_batch():
            pass
