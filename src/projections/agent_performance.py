from __future__ import annotations

from src.db import AsyncConnection


from src.models.events import StoredEvent


async def _refresh_ledger_rates(conn: AsyncConnection, agent_id: str, model_version: str) -> None:
    await conn.execute(
        """
        UPDATE agent_performance_ledger SET
            avg_confidence_score = CASE WHEN confidence_count > 0
                THEN sum_confidence / confidence_count::float ELSE 0 END,
            avg_duration_ms = CASE WHEN duration_count > 0
                THEN sum_duration_ms::float / duration_count::float ELSE 0 END,
            approve_rate = CASE WHEN decision_count > 0
                THEN approve_count::float / decision_count::float ELSE 0 END,
            decline_rate = CASE WHEN decision_count > 0
                THEN decline_count::float / decision_count::float ELSE 0 END,
            refer_rate = CASE WHEN decision_count > 0
                THEN refer_count::float / decision_count::float ELSE 0 END,
            human_override_rate = CASE WHEN decision_count > 0
                THEN human_override_count::float / decision_count::float ELSE 0 END
        WHERE agent_id = $1 AND model_version = $2
        """,
        agent_id,
        model_version,
    )


class AgentPerformanceLedgerProjection:
    name = "agent_performance"

    subscribed = frozenset(
        {"CreditAnalysisCompleted", "DecisionGenerated", "HumanReviewCompleted"}
    )

    async def apply(self, conn: AsyncConnection, event: StoredEvent) -> None:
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
            await _refresh_ledger_rates(conn, aid, mv)
            return

        if event.event_type == "DecisionGenerated":
            oid = event.payload.get("orchestrator_agent_id")
            mv = (event.payload.get("model_versions") or {}).get("orchestrator", "unknown")
            app_id = event.payload.get("application_id")
            if oid and app_id:
                await conn.execute(
                    """
                    INSERT INTO application_orchestrator (
                        application_id, orchestrator_agent_id, model_version, updated_at
                    )
                    VALUES ($1, $2, $3, NOW())
                    ON CONFLICT (application_id) DO UPDATE SET
                        orchestrator_agent_id = EXCLUDED.orchestrator_agent_id,
                        model_version = EXCLUDED.model_version,
                        updated_at = NOW()
                    """,
                    app_id,
                    oid,
                    mv,
                )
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
            await _refresh_ledger_rates(conn, oid, mv)
            return

        if event.event_type == "HumanReviewCompleted":
            app_id = event.payload.get("application_id")
            if not app_id or not event.payload.get("override"):
                return
            row = await conn.fetchrow(
                """
                SELECT orchestrator_agent_id, model_version
                FROM application_orchestrator WHERE application_id = $1
                """,
                app_id,
            )
            if not row:
                return
            oid = row["orchestrator_agent_id"]
            mv = row["model_version"]
            await conn.execute(
                """
                UPDATE agent_performance_ledger SET
                    human_override_count = human_override_count + 1,
                    override_count = override_count + 1,
                    last_seen_at = NOW()
                WHERE agent_id = $1 AND model_version = $2
                """,
                oid,
                mv,
            )
            await _refresh_ledger_rates(conn, oid, mv)
