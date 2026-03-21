from __future__ import annotations

import asyncpg

from src.models.events import StoredEvent


class AgentPerformanceLedgerProjection:
    name = "agent_performance"

    subscribed = frozenset({"CreditAnalysisCompleted", "DecisionGenerated"})

    async def apply(self, conn: asyncpg.Connection, event: StoredEvent) -> None:
        if event.event_type == "CreditAnalysisCompleted":
            aid = event.payload.get("agent_id")
            mv = event.payload.get("model_version")
            if not aid or not mv:
                return
            conf = float(event.payload.get("confidence_score") or 0)
            dur = int(event.payload.get("analysis_duration_ms") or 0)
            await conn.execute(
                """
                INSERT INTO agent_performance_ledger (
                    agent_id, model_version, analyses_completed,
                    sum_confidence, sum_duration_ms, confidence_count, duration_count,
                    first_seen_at, last_seen_at
                )
                VALUES ($1, $2, 1, $3, $4, 1, 1, NOW(), NOW())
                ON CONFLICT (agent_id, model_version) DO UPDATE SET
                    analyses_completed = agent_performance_ledger.analyses_completed + 1,
                    sum_confidence = agent_performance_ledger.sum_confidence + EXCLUDED.sum_confidence,
                    sum_duration_ms = agent_performance_ledger.sum_duration_ms + EXCLUDED.sum_duration_ms,
                    confidence_count = agent_performance_ledger.confidence_count + 1,
                    duration_count = agent_performance_ledger.duration_count + 1,
                    last_seen_at = NOW()
                """,
                aid,
                mv,
                conf,
                dur,
            )
            return

        if event.event_type == "DecisionGenerated":
            oid = event.payload.get("orchestrator_agent_id")
            mv = (event.payload.get("model_versions") or {}).get("orchestrator", "unknown")
            if not oid:
                return
            rec = (event.payload.get("recommendation") or "").upper()
            inc_apr = 1 if rec == "APPROVE" else 0
            inc_dec = 1 if rec == "DECLINE" else 0
            inc_ref = 1 if rec == "REFER" else 0
            conf = float(event.payload.get("confidence_score") or 0)
            await conn.execute(
                """
                INSERT INTO agent_performance_ledger (
                    agent_id, model_version, decisions_generated, decision_count,
                    sum_confidence, confidence_count, approve_count, decline_count, refer_count,
                    first_seen_at, last_seen_at
                )
                VALUES ($1, $2, 1, 1, $3, 1, $4, $5, $6, NOW(), NOW())
                ON CONFLICT (agent_id, model_version) DO UPDATE SET
                    decisions_generated = agent_performance_ledger.decisions_generated + 1,
                    decision_count = agent_performance_ledger.decision_count + 1,
                    sum_confidence = agent_performance_ledger.sum_confidence + EXCLUDED.sum_confidence,
                    confidence_count = agent_performance_ledger.confidence_count + 1,
                    approve_count = agent_performance_ledger.approve_count + EXCLUDED.approve_count,
                    decline_count = agent_performance_ledger.decline_count + EXCLUDED.decline_count,
                    refer_count = agent_performance_ledger.refer_count + EXCLUDED.refer_count,
                    last_seen_at = NOW()
                """,
                oid,
                mv,
                conf,
                inc_apr,
                inc_dec,
                inc_ref,
            )
            return
