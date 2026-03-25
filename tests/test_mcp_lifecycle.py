from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import pytest

from src.db import AsyncConnection, Pool, create_pool
from src.event_store import EventStore
from src.mcp.resources import MCPResources
from src.mcp.tools import MCPTools
from src.projections import (
    AgentPerformanceLedgerProjection,
    ApplicationSummaryProjection,
    ComplianceAuditView,
    ProjectionDaemon,
)


def _dsn() -> str | None:
    return os.environ.get("DATABASE_URL")


async def _apply_schema(conn: AsyncConnection) -> None:
    sql = Path(__file__).resolve().parents[1] / "src" / "schema.sql"
    raw = sql.read_text()
    for stmt in raw.split(";"):
        s = stmt.strip()
        if not s or s.startswith("--"):
            continue
        await conn.execute(s)


@pytest.fixture
async def pg_pool():
    dsn = _dsn()
    if not dsn:
        pytest.skip("DATABASE_URL not set")
    pool = await create_pool(dsn, min_size=1, max_size=4)
    try:
        async with pool.acquire() as conn:
            await _apply_schema(conn)
        yield pool
    finally:
        await pool.close()


@pytest.mark.asyncio
async def test_mcp_full_lifecycle_via_tools_and_resources(pg_pool: Pool) -> None:
    store = EventStore(pg_pool)
    daemon = ProjectionDaemon(
        store,
        [ApplicationSummaryProjection(), AgentPerformanceLedgerProjection(), ComplianceAuditView()],
        poll_interval_ms=5000,
    )
    tools = MCPTools(store)
    resources = MCPResources(pg_pool, daemon=daemon)

    # Use unique ids so repeated test runs don't collide with existing streams.
    app_id = f"mcp-life-{uuid4().hex[:8]}"
    agent_id = f"agent-credit-{uuid4().hex[:8]}"
    session_id = f"sess-mcp-{uuid4().hex[:8]}"

    r1 = await tools.submit_application(
        application_id=app_id,
        applicant_id="comp-mcp-001",
        requested_amount_usd="10000",
        loan_purpose="equipment",
        submission_channel="api",
    )
    assert r1["ok"] is True

    r2 = await tools.start_agent_session(
        agent_id=agent_id,
        session_id=session_id,
        context_source="fresh",
        event_replay_from_position=0,
        context_token_count=32,
        model_version="credit-v1",
    )
    assert r2["ok"] is True

    r3 = await tools.record_credit_analysis(
        application_id=app_id,
        agent_id=agent_id,
        session_id=session_id,
        model_version="credit-v1",
        confidence_score=0.74,
        risk_tier="MEDIUM",
        recommended_limit_usd="7000",
        input_data={"rev": 100000},
    )
    assert r3["ok"] is True

    r4 = await tools.record_fraud_screening(
        application_id=app_id,
        agent_id=agent_id,
        session_id=session_id,
        fraud_score=0.1,
        anomaly_flags=[],
        screening_model_version="fraud-v1",
        input_data={"sanity": True},
    )
    assert r4["ok"] is True

    r5 = await tools.record_compliance_check(
        application_id=app_id,
        regulation_set_version="REG-2026-Q1",
        checks_required=["REG-001", "REG-002"],
    )
    assert r5["ok"] is True

    r6 = await tools.generate_decision(
        application_id=app_id,
        orchestrator_agent_id="orch-1",
        confidence_score=0.59,  # forces REFER in domain logic
        recommendation="APPROVE",
        decision_basis_summary="mcp lifecycle",
        contributing=[],
        model_versions={"orchestrator": "o-v1"},
    )
    assert r6["ok"] is True

    r7 = await tools.record_human_review(
        application_id=app_id,
        reviewer_id="rev-1",
        override=True,
        final_decision="DECLINED",
        override_reason="manual decline",
        finalize_if_declined=True,
    )
    assert r7["ok"] is True

    while await daemon._process_batch():
        pass

    compliance_now = await resources.get_application_compliance(app_id)
    assert compliance_now is not None
    assert compliance_now.get("status") in {"CLEAR", "BLOCKED", "PENDING"}

    summary = await resources.get_application(app_id)
    assert summary is not None
    assert summary["application_id"] == app_id

    audit = await resources.get_application_audit_trail(app_id)
    assert len(audit) > 0

    decision_history = await resources.get_application_decision_history(app_id)
    assert len(decision_history) > 0
    assert any(
        row["event_type"] in {"DecisionGenerated", "HumanReviewCompleted"}
        for row in decision_history
    )

    sess = await resources.get_agent_session(agent_id, session_id)
    assert len(sess) > 0

    health = await resources.get_health()
    assert "event_store_head" in health
    assert "projection_lag" in health

    past = await resources.get_application_compliance(
        app_id, as_of=datetime.now(timezone.utc)
    )
    assert past is not None
