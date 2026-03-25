from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime
from typing import TYPE_CHECKING, Any

from src.db import AsyncConnection, Pool, Record

if TYPE_CHECKING:
    from src.event_store import EventStore

from src.models.events import StoredEvent


class ComplianceAuditView:
    """
    Regulatory read model + time-travel via snapshot rows (one per processed compliance event).
    """

    name = "compliance_audit"

    subscribed = frozenset(
        {
            "ComplianceCheckRequested",
            "ComplianceRulePassed",
            "ComplianceRuleFailed",
        }
    )

    async def apply(self, conn: AsyncConnection, event: StoredEvent) -> None:
        app_id = event.payload.get("application_id")
        if not app_id:
            return

        if event.event_type == "ComplianceCheckRequested":
            await conn.execute(
                """
                INSERT INTO compliance_audit_current (
                    application_id, regulation_version, checks_required, passed_rules, failed_rules,
                    status, last_global_position, updated_at
                )
                VALUES ($1, $2, $3::text[], '[]'::jsonb, '[]'::jsonb, 'PENDING', $4, NOW())
                ON CONFLICT (application_id) DO UPDATE SET
                    regulation_version = EXCLUDED.regulation_version,
                    checks_required = EXCLUDED.checks_required,
                    last_global_position = EXCLUDED.last_global_position,
                    updated_at = NOW()
                """,
                app_id,
                event.payload.get("regulation_set_version"),
                event.payload.get("checks_required") or [],
                event.global_position,
            )
        elif event.event_type == "ComplianceRulePassed":
            row = await conn.fetchrow(
                "SELECT passed_rules, failed_rules, checks_required, regulation_version FROM compliance_audit_current WHERE application_id = $1",
                app_id,
            )
            if not row:
                return
            pr = row["passed_rules"]
            passed = list(pr) if isinstance(pr, list) else json.loads(pr or "[]")
            entry = {
                "rule_id": event.payload.get("rule_id"),
                "rule_version": event.payload.get("rule_version"),
                "evidence_hash": event.payload.get("evidence_hash"),
                "at": event.recorded_at.isoformat(),
            }
            passed.append(entry)
            fr_old = row["failed_rules"]
            failed = list(fr_old) if isinstance(fr_old, list) else json.loads(fr_old or "[]")
            req = list(row["checks_required"]) if row else []
            status = "CLEAR" if req and all(any(p.get("rule_id") == r for p in passed) for r in req) else "PENDING"
            await conn.execute(
                """
                UPDATE compliance_audit_current SET
                    passed_rules = $2::jsonb,
                    status = $3,
                    last_global_position = $4,
                    updated_at = NOW()
                WHERE application_id = $1
                """,
                app_id,
                json.dumps(passed),
                status,
                event.global_position,
            )
        elif event.event_type == "ComplianceRuleFailed":
            row = await conn.fetchrow(
                "SELECT failed_rules FROM compliance_audit_current WHERE application_id = $1",
                app_id,
            )
            if not row:
                return
            fr = row["failed_rules"]
            failed = list(fr) if isinstance(fr, list) else json.loads(fr or "[]")
            failed.append(
                {
                    "rule_id": event.payload.get("rule_id"),
                    "rule_version": event.payload.get("rule_version"),
                    "reason": event.payload.get("failure_reason"),
                    "at": event.recorded_at.isoformat(),
                }
            )
            await conn.execute(
                """
                UPDATE compliance_audit_current SET
                    failed_rules = $2::jsonb,
                    status = 'BLOCKED',
                    last_global_position = $3,
                    updated_at = NOW()
                WHERE application_id = $1
                """,
                app_id,
                json.dumps(failed),
                event.global_position,
            )

        row = await conn.fetchrow(
            "SELECT * FROM compliance_audit_current WHERE application_id = $1",
            app_id,
        )
        if row:
            state = {k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in dict(row).items()}
            await conn.execute(
                """
                INSERT INTO compliance_audit_snapshots (application_id, effective_at, global_position, state)
                VALUES ($1, $2, $3, $4::jsonb)
                ON CONFLICT (application_id, global_position) DO UPDATE SET state = EXCLUDED.state
                """,
                app_id,
                event.recorded_at,
                event.global_position,
                json.dumps(state, default=str),
            )

    def _stored_from_row(self, row: Record) -> StoredEvent:
        # Mirrors the row->StoredEvent conversion used by ProjectionDaemon,
        # but scoped to this single projection file.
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

    async def rebuild_from_scratch(
        self,
        store: "EventStore",
        *,
        batch_size: int = 500,
        max_retries: int = 3,
    ) -> None:
        """
        Phase 3 doc helper: truncate this projection and re-apply events from scratch.

        Note: This method only rebuilds `compliance_audit` and does not touch other projections.
        """
        pool = store.pool
        if pool is None:
            raise TypeError("ComplianceAuditView.rebuild_from_scratch requires a database-backed store")

        logger = logging.getLogger(__name__)

        async with pool.acquire() as conn:
            await conn.execute(
                "TRUNCATE compliance_audit_current, compliance_audit_snapshots"
            )
            await conn.execute(
                """
                INSERT INTO projection_checkpoints (projection_name, last_position, last_event_recorded_at)
                VALUES ($1, 0, NULL)
                ON CONFLICT (projection_name) DO UPDATE SET
                    last_position = 0,
                    last_event_recorded_at = NULL,
                    updated_at = NOW()
                """,
                self.name,
            )

        last_pos = 0
        while True:
            async with pool.acquire() as conn:
                rows = await conn.fetch(
                    """
                    SELECT event_id, stream_id, stream_position, global_position, event_type,
                           event_version, payload, metadata, recorded_at
                    FROM events
                    WHERE global_position > $1
                    ORDER BY global_position ASC
                    LIMIT $2
                    """,
                    last_pos,
                    batch_size,
                )
                if not rows:
                    break

                for row in rows:
                    ev = self._stored_from_row(row)
                    async with conn.transaction():
                        if ev.event_type in self.subscribed:
                            for attempt in range(max_retries):
                                try:
                                    await self.apply(conn, ev)
                                    break
                                except Exception:
                                    logger.exception(
                                        "projection=%s global_position=%s attempt=%s",
                                        self.name,
                                        ev.global_position,
                                        attempt + 1,
                                    )
                            else:
                                logger.error(
                                    "skipping event for projection=%s gp=%s",
                                    self.name,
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
                            self.name,
                            ev.global_position,
                            ev.recorded_at,
                        )
                        last_pos = ev.global_position

            await asyncio.sleep(0)

    @staticmethod
    async def get_projection_lag_ms(pool: Pool) -> float:
        async with pool.acquire() as conn:
            head = await conn.fetchrow(
                "SELECT recorded_at FROM events ORDER BY global_position DESC LIMIT 1"
            )
            row = await conn.fetchrow(
                """
                SELECT last_event_recorded_at FROM projection_checkpoints
                WHERE projection_name = 'compliance_audit'
                """
            )
        if not head or not row or row["last_event_recorded_at"] is None:
            return 0.0
        delta = head["recorded_at"] - row["last_event_recorded_at"]
        return max(0.0, delta.total_seconds() * 1000.0)

    @staticmethod
    async def get_current_compliance(pool: Pool, application_id: str) -> dict[str, Any] | None:
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM compliance_audit_current WHERE application_id = $1",
                application_id,
            )
        return dict(row) if row else None

    @staticmethod
    async def get_compliance_at(
        pool: Pool, application_id: str, ts: datetime
    ) -> dict[str, Any] | None:
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT state FROM compliance_audit_snapshots
                WHERE application_id = $1 AND effective_at <= $2
                ORDER BY effective_at DESC, global_position DESC
                LIMIT 1
                """,
                application_id,
                ts,
            )
        if not row:
            return None
        st = row["state"]
        return json.loads(st) if isinstance(st, str) else dict(st)
