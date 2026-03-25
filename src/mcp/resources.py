from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

from src.db import Pool
from src.projections.compliance_audit import ComplianceAuditView
from src.projections.daemon import ProjectionDaemon


@dataclass
class MCPResources:
    pool: Pool
    daemon: ProjectionDaemon | None = None

    async def get_application(self, application_id: str) -> dict[str, Any] | None:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM application_summary WHERE application_id = $1",
                application_id,
            )
        return dict(row) if row else None

    async def get_application_compliance(
        self, application_id: str, *, as_of: datetime | None = None
    ) -> dict[str, Any] | None:
        if as_of is None:
            return await ComplianceAuditView.get_current_compliance(self.pool, application_id)
        return await ComplianceAuditView.get_compliance_at(self.pool, application_id, as_of)

    async def get_application_audit_trail(self, application_id: str) -> list[dict[str, Any]]:
        # Justified exception: audit trail is event-native and should be complete/ordered.
        stream = f"loan-{application_id}"
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT stream_id, stream_position, event_type, event_version, payload, metadata, recorded_at
                FROM events WHERE stream_id = $1 ORDER BY stream_position ASC
                """,
                stream,
            )
        return [dict(r) for r in rows]

    async def get_application_decision_history(self, application_id: str) -> list[dict[str, Any]]:
        """
        Cross-stream, application-centric timeline keyed only by application_id.
        Includes loan/compliance/agent decisions and review/finalization events.
        """
        loan_stream = f"loan-{application_id}"
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT
                    stream_id,
                    stream_position,
                    global_position,
                    event_type,
                    event_version,
                    payload,
                    metadata,
                    recorded_at
                FROM events
                WHERE
                    stream_id = $1
                    OR payload->>'application_id' = $2
                ORDER BY recorded_at ASC, global_position ASC
                """,
                loan_stream,
                application_id,
            )
        return [dict(r) for r in rows]

    async def get_agent_performance(self, agent_id: str) -> list[dict[str, Any]]:
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT * FROM agent_performance_ledger
                WHERE agent_id = $1
                ORDER BY model_version ASC
                """,
                agent_id,
            )
        return [dict(r) for r in rows]

    async def get_agent_session(self, agent_id: str, session_id: str) -> list[dict[str, Any]]:
        # Justified exception: session replay and full node trace are event-native.
        stream = f"agent-{agent_id}-{session_id}"
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT stream_position, event_type, event_version, payload, metadata, recorded_at
                FROM events
                WHERE stream_id = $1
                ORDER BY stream_position ASC
                """,
                stream,
            )
        return [dict(r) for r in rows]

    async def get_health(self) -> dict[str, Any]:
        async with self.pool.acquire() as conn:
            head = await conn.fetchval("SELECT MAX(global_position) FROM events")
            cps = await conn.fetch(
                "SELECT projection_name, last_position FROM projection_checkpoints"
            )
        head_pos = int(head or 0)
        by_projection = {r["projection_name"]: max(0, head_pos - int(r["last_position"])) for r in cps}
        return {
            "event_store_head": head_pos,
            "projection_lag": by_projection,
            "daemon_attached": self.daemon is not None,
        }
