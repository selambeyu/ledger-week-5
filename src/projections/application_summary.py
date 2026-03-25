from __future__ import annotations

from src.db import AsyncConnection


from src.models.events import StoredEvent


class ApplicationSummaryProjection:
    name = "application_summary"

    subscribed = frozenset(
        {
            "ApplicationSubmitted",
            "CreditAnalysisRequested",
            "CreditAnalysisCompleted",
            "FraudScreeningCompleted",
            "ComplianceRulePassed",
            "ComplianceRuleFailed",
            "DecisionGenerated",
            "HumanReviewCompleted",
            "ApplicationApproved",
            "ApplicationDeclined",
        }
    )

    async def apply(self, conn: AsyncConnection, event: StoredEvent) -> None:
        app_id = event.payload.get("application_id")
        if not app_id:
            return

        if event.event_type == "ApplicationSubmitted":
            await conn.execute(
                """
                INSERT INTO application_summary (
                    application_id, state, applicant_id, requested_amount_usd,
                    last_event_type, last_event_at, updated_at
                )
                VALUES ($1, 'SUBMITTED', $2, $3, $4, $5, NOW())
                ON CONFLICT (application_id) DO UPDATE SET
                    state = 'SUBMITTED',
                    applicant_id = EXCLUDED.applicant_id,
                    requested_amount_usd = EXCLUDED.requested_amount_usd,
                    last_event_type = EXCLUDED.last_event_type,
                    last_event_at = EXCLUDED.last_event_at,
                    updated_at = NOW()
                """,
                app_id,
                event.payload.get("applicant_id"),
                event.payload.get("requested_amount_usd"),
                event.event_type,
                event.recorded_at,
            )
            return

        if event.event_type == "CreditAnalysisRequested":
            await conn.execute(
                """
                INSERT INTO application_summary (
                    application_id, state, last_event_type, last_event_at, updated_at
                )
                VALUES ($1, 'AWAITING_ANALYSIS', $2, $3, NOW())
                ON CONFLICT (application_id) DO UPDATE SET
                    state = 'AWAITING_ANALYSIS',
                    last_event_type = EXCLUDED.last_event_type,
                    last_event_at = EXCLUDED.last_event_at,
                    updated_at = NOW()
                """,
                app_id,
                event.event_type,
                event.recorded_at,
            )
            return

        if event.event_type == "CreditAnalysisCompleted":
            await conn.execute(
                """
                INSERT INTO application_summary (application_id, state, risk_tier, last_event_type, last_event_at, updated_at)
                VALUES ($1, 'ANALYSIS_COMPLETE', $2, $3, $4, NOW())
                ON CONFLICT (application_id) DO UPDATE SET
                    risk_tier = EXCLUDED.risk_tier,
                    state = 'ANALYSIS_COMPLETE',
                    last_event_type = EXCLUDED.last_event_type,
                    last_event_at = EXCLUDED.last_event_at,
                    updated_at = NOW()
                """,
                app_id,
                event.payload.get("risk_tier"),
                event.event_type,
                event.recorded_at,
            )
            return

        if event.event_type == "FraudScreeningCompleted":
            await conn.execute(
                """
                INSERT INTO application_summary (
                    application_id, state, fraud_score, last_event_type, last_event_at, updated_at
                )
                VALUES ($1, 'COMPLIANCE_REVIEW', $2, $3, $4, NOW())
                ON CONFLICT (application_id) DO UPDATE SET
                    fraud_score = EXCLUDED.fraud_score,
                    state = 'COMPLIANCE_REVIEW',
                    last_event_type = EXCLUDED.last_event_type,
                    last_event_at = EXCLUDED.last_event_at,
                    updated_at = NOW()
                """,
                app_id,
                event.payload.get("fraud_score"),
                event.event_type,
                event.recorded_at,
            )
            return

        if event.event_type in ("ComplianceRulePassed", "ComplianceRuleFailed"):
            status = "CLEAR" if event.event_type == "ComplianceRulePassed" else "BLOCKED"
            await conn.execute(
                """
                INSERT INTO application_summary (
                    application_id, state, compliance_status, last_event_type, last_event_at, updated_at
                )
                VALUES ($1, 'COMPLIANCE_REVIEW', $2, $3, $4, NOW())
                ON CONFLICT (application_id) DO UPDATE SET
                    compliance_status = EXCLUDED.compliance_status,
                    last_event_type = EXCLUDED.last_event_type,
                    last_event_at = EXCLUDED.last_event_at,
                    updated_at = NOW()
                """,
                app_id,
                status,
                event.event_type,
                event.recorded_at,
            )
            return

        if event.event_type == "DecisionGenerated":
            sessions = event.payload.get("contributing_agent_sessions") or []
            rec = (event.payload.get("recommendation") or "").upper()
            conf = float(event.payload.get("confidence_score") or 0)
            if conf < 0.6:
                rec = "REFER"
            if rec == "APPROVE":
                st = "APPROVED_PENDING_HUMAN"
            elif rec == "DECLINE":
                st = "DECLINED_PENDING_HUMAN"
            else:
                st = "APPROVED_PENDING_HUMAN"
            await conn.execute(
                """
                INSERT INTO application_summary (
                    application_id, state, decision, last_event_type, last_event_at,
                    agent_sessions_completed, updated_at
                )
                VALUES ($1, $2, $3, $4, $5, $6::text[], NOW())
                ON CONFLICT (application_id) DO UPDATE SET
                    decision = EXCLUDED.decision,
                    state = EXCLUDED.state,
                    agent_sessions_completed = EXCLUDED.agent_sessions_completed,
                    last_event_type = EXCLUDED.last_event_type,
                    last_event_at = EXCLUDED.last_event_at,
                    updated_at = NOW()
                """,
                app_id,
                st,
                rec,
                event.event_type,
                event.recorded_at,
                sessions,
            )
            return

        if event.event_type == "HumanReviewCompleted":
            fd = (event.payload.get("final_decision") or "").upper()
            if fd in ("APPROVED", "APPROVE"):
                st = "FINAL_APPROVED"
            else:
                st = "FINAL_DECLINED"
            await conn.execute(
                """
                INSERT INTO application_summary (
                    application_id, state, human_reviewer_id, final_decision_at,
                    decision, last_event_type, last_event_at, updated_at
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, NOW())
                ON CONFLICT (application_id) DO UPDATE SET
                    human_reviewer_id = EXCLUDED.human_reviewer_id,
                    final_decision_at = EXCLUDED.final_decision_at,
                    decision = EXCLUDED.decision,
                    state = EXCLUDED.state,
                    last_event_type = EXCLUDED.last_event_type,
                    last_event_at = EXCLUDED.last_event_at,
                    updated_at = NOW()
                """,
                app_id,
                st,
                event.payload.get("reviewer_id"),
                event.recorded_at,
                event.payload.get("final_decision"),
                event.event_type,
                event.recorded_at,
            )
            return

        if event.event_type == "ApplicationApproved":
            await conn.execute(
                """
                INSERT INTO application_summary (
                    application_id, state, approved_amount_usd, last_event_type, last_event_at, updated_at
                )
                VALUES ($1, 'FINAL_APPROVED', $2, $3, $4, NOW())
                ON CONFLICT (application_id) DO UPDATE SET
                    approved_amount_usd = EXCLUDED.approved_amount_usd,
                    state = 'FINAL_APPROVED',
                    last_event_type = EXCLUDED.last_event_type,
                    last_event_at = EXCLUDED.last_event_at,
                    updated_at = NOW()
                """,
                app_id,
                event.payload.get("approved_amount_usd"),
                event.event_type,
                event.recorded_at,
            )
            return

        if event.event_type == "ApplicationDeclined":
            await conn.execute(
                """
                INSERT INTO application_summary (
                    application_id, state, last_event_type, last_event_at, updated_at
                )
                VALUES ($1, 'FINAL_DECLINED', $2, $3, NOW())
                ON CONFLICT (application_id) DO UPDATE SET
                    state = 'FINAL_DECLINED',
                    last_event_type = EXCLUDED.last_event_type,
                    last_event_at = EXCLUDED.last_event_at,
                    updated_at = NOW()
                """,
                app_id,
                event.event_type,
                event.recorded_at,
            )
