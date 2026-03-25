from __future__ import annotations

from dataclasses import dataclass
import os
from datetime import datetime
from typing import Any

from fastmcp import FastMCP

from src.db import create_pool
from src.event_store import EventStore
from src.projections import (
    AgentPerformanceLedgerProjection,
    ApplicationSummaryProjection,
    ComplianceAuditView,
    ProjectionDaemon,
)
from src.mcp.resources import MCPResources
from src.mcp.tools import MCPTools


@dataclass
class MCPServerBundle:
    tools: MCPTools
    resources: MCPResources


@dataclass
class MCPServerLaunch:
    """MCP app + background projection daemon + shared EventStore (Postgres)."""

    mcp: FastMCP
    daemon: ProjectionDaemon
    store: EventStore


def create_server_bundle(tools: MCPTools, resources: MCPResources) -> MCPServerBundle:
    """
    Lightweight MCP entry-point object for local integration testing.
    """
    return MCPServerBundle(tools=tools, resources=resources)


def create_mcp_app(bundle: MCPServerBundle) -> FastMCP:
    mcp = FastMCP(name="the-ledger")

    @mcp.tool(
        description="Submit loan application. Preconditions: application_id must be new."
    )
    async def submit_application(
        application_id: str,
        applicant_id: str,
        requested_amount_usd: str,
        loan_purpose: str,
        submission_channel: str = "api",
    ) -> dict[str, Any]:
        return await bundle.tools.submit_application(
            application_id=application_id,
            applicant_id=applicant_id,
            requested_amount_usd=requested_amount_usd,
            loan_purpose=loan_purpose,
            submission_channel=submission_channel,
        )

    @mcp.tool(
        description="Record AgentContextLoaded. Preconditions: use before any decision event in session."
    )
    async def start_agent_session(
        agent_id: str,
        session_id: str,
        context_source: str = "fresh",
        event_replay_from_position: int = 0,
        context_token_count: int = 0,
        model_version: str = "v1",
    ) -> dict[str, Any]:
        return await bundle.tools.start_agent_session(
            agent_id=agent_id,
            session_id=session_id,
            context_source=context_source,
            event_replay_from_position=event_replay_from_position,
            context_token_count=context_token_count,
            model_version=model_version,
        )

    @mcp.tool(
        description="Record credit analysis result. Preconditions: session must start with AgentContextLoaded."
    )
    async def record_credit_analysis(
        application_id: str,
        agent_id: str,
        session_id: str,
        model_version: str,
        confidence_score: float,
        risk_tier: str,
        recommended_limit_usd: str,
        input_data: dict[str, Any],
    ) -> dict[str, Any]:
        return await bundle.tools.record_credit_analysis(
            application_id=application_id,
            agent_id=agent_id,
            session_id=session_id,
            model_version=model_version,
            confidence_score=confidence_score,
            risk_tier=risk_tier,
            recommended_limit_usd=recommended_limit_usd,
            input_data=input_data,
        )

    @mcp.tool(
        description=(
            "Record fraud screening result. Preconditions: "
            "loan must have CreditAnalysisCompleted (state ANALYSIS_COMPLETE); "
            "agent session must have been started with AgentContextLoaded; "
            "this agent session must not have already recorded FraudScreeningCompleted for the application."
        )
    )
    async def record_fraud_screening(
        application_id: str,
        agent_id: str,
        session_id: str,
        fraud_score: float,
        anomaly_flags: list[str] | None = None,
        screening_model_version: str = "fraud-v1",
        input_data: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        return await bundle.tools.record_fraud_screening(
            application_id=application_id,
            agent_id=agent_id,
            session_id=session_id,
            fraud_score=fraud_score,
            anomaly_flags=anomaly_flags,
            screening_model_version=screening_model_version,
            input_data=input_data,
        )

    @mcp.tool(
        description=(
            "Record compliance checks and rule outcomes. Preconditions: "
            "if a compliance stream exists, regulation_set_version and checks_required must match the existing in-flight request; "
            "otherwise a new compliance-{application_id} stream is created."
        )
    )
    async def record_compliance_check(
        application_id: str,
        regulation_set_version: str = "REG-2026-Q1",
        checks_required: list[str] | None = None,
    ) -> dict[str, Any]:
        return await bundle.tools.record_compliance_check(
            application_id=application_id,
            regulation_set_version=regulation_set_version,
            checks_required=checks_required,
        )

    @mcp.tool(
        description=(
            "Generate orchestrator decision. Preconditions: "
            "loan must be in COMPLIANCE_REVIEW with fraud completed; "
            "all mandatory compliance checks must have passed; "
            "contributing agent sessions must include credit/fraud outcomes for this application."
        )
    )
    async def generate_decision(
        application_id: str,
        orchestrator_agent_id: str,
        confidence_score: float = 0.59,
        recommendation: str = "APPROVE",
        decision_basis_summary: str = "MCP lifecycle decision",
        model_versions: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        return await bundle.tools.generate_decision(
            application_id=application_id,
            orchestrator_agent_id=orchestrator_agent_id,
            confidence_score=confidence_score,
            recommendation=recommendation,
            decision_basis_summary=decision_basis_summary,
            model_versions=model_versions,
        )

    @mcp.tool(
        description=(
            "Record human review completion with deterministic terminalization. Preconditions: "
            "DecisionGenerated must already exist for the loan; "
            "loan must be in APPROVED_PENDING_HUMAN or DECLINED_PENDING_HUMAN state; "
            "if override=true then override_reason must be provided. "
            "On success, emits HumanReviewCompleted and then ApplicationApproved/ApplicationDeclined."
        )
    )
    async def record_human_review(
        application_id: str,
        reviewer_id: str,
        override: bool,
        final_decision: str,
        override_reason: str | None = None,
        finalize_if_declined: bool = True,
    ) -> dict[str, Any]:
        return await bundle.tools.record_human_review(
            application_id=application_id,
            reviewer_id=reviewer_id,
            override=override,
            final_decision=final_decision,
            override_reason=override_reason,
            finalize_if_declined=finalize_if_declined,
        )

    @mcp.tool(
        description="Run ledger integrity: hash-chain over primary stream; appends AuditIntegrityCheckRun to audit-{entity_type}-{entity_id} when append_checkpoint=true. Use expected_final_hash with stream_id for anchor-only verify."
    )
    async def run_integrity_check(
        entity_type: str | None = None,
        entity_id: str | None = None,
        stream_id: str | None = None,
        expected_final_hash: str | None = None,
        append_checkpoint: bool = True,
    ) -> dict[str, Any]:
        return await bundle.tools.run_integrity_check(
            entity_type=entity_type,
            entity_id=entity_id,
            stream_id=stream_id,
            expected_final_hash=expected_final_hash,
            append_checkpoint=append_checkpoint,
        )

    @mcp.resource("ledger://applications/{application_id}")
    async def application_resource(application_id: str) -> dict[str, Any] | None:
        return await bundle.resources.get_application(application_id)

    @mcp.resource("ledger://applications/{application_id}/compliance")
    async def compliance_resource(
        application_id: str, as_of: str | None = None
    ) -> dict[str, Any] | None:
        ts = None
        if as_of:
            ts = datetime.fromisoformat(as_of)
        return await bundle.resources.get_application_compliance(application_id, as_of=ts)

    @mcp.resource("ledger://applications/{application_id}/audit-trail")
    async def audit_resource(application_id: str) -> list[dict[str, Any]]:
        return await bundle.resources.get_application_audit_trail(application_id)

    @mcp.resource("ledger://applications/{application_id}/decision-history")
    async def decision_history_resource(application_id: str) -> list[dict[str, Any]]:
        return await bundle.resources.get_application_decision_history(application_id)

    @mcp.resource("ledger://agents/{agent_id}/performance")
    async def agent_perf_resource(agent_id: str) -> list[dict[str, Any]]:
        return await bundle.resources.get_agent_performance(agent_id)

    @mcp.resource("ledger://agents/{agent_id}/sessions/{session_id}")
    async def session_resource(agent_id: str, session_id: str) -> list[dict[str, Any]]:
        return await bundle.resources.get_agent_session(agent_id, session_id)

    @mcp.resource("ledger://ledger/health")
    async def health_resource() -> dict[str, Any]:
        return await bundle.resources.get_health()

    return mcp


async def create_default_app() -> MCPServerLaunch:
    dsn = os.environ["DATABASE_URL"]
    pool = await create_pool(dsn)
    store = EventStore(pool)
    daemon = ProjectionDaemon(
        store,
        [ApplicationSummaryProjection(), AgentPerformanceLedgerProjection(), ComplianceAuditView()],
        poll_interval_ms=int(os.environ.get("PROJECTION_POLL_INTERVAL_MS", "5000")),
    )
    tools = MCPTools(store)
    resources = MCPResources(pool, daemon=daemon)
    mcp = create_mcp_app(create_server_bundle(tools, resources))
    return MCPServerLaunch(mcp=mcp, daemon=daemon, store=store)
