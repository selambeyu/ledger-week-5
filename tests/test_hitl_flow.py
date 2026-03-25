from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from src.agents.compliance_agent import ComplianceAgent
from src.agents.credit_analysis_agent import CreditAnalysisAgent
from src.agents.decision_orchestrator_agent import DecisionOrchestratorAgent
from src.agents.document_processing_agent import DocumentDescriptor, DocumentProcessingAgent
from src.agents.fraud_detection_agent import FraudDetectionAgent
from src.commands.handlers import (
    HumanReviewCompletedCommand,
    SubmitApplicationCommand,
    handle_human_review_completed,
    handle_submit_application,
)
from src.event_store import InMemoryEventStore
from src.mcp.tools import MCPTools


async def _prepare_pending_human_review(store: InMemoryEventStore, app_id: str, company_id: str) -> tuple[str, str]:
    await handle_submit_application(
        SubmitApplicationCommand(
            application_id=app_id,
            applicant_id=company_id,
            requested_amount_usd=Decimal("85000"),
            loan_purpose="expansion",
            submission_channel="api",
        ),
        store,
    )
    base = Path(__file__).resolve().parents[1] / "starter" / "documents" / "COMP-001"
    await DocumentProcessingAgent(store).process_application(
        application_id=app_id,
        documents=[DocumentDescriptor("INCOME_STATEMENT", str(base / "application_proposal.pdf"))],
    )
    credit = await CreditAnalysisAgent(store).run(application_id=app_id)
    fraud = await FraudDetectionAgent(store).run(application_id=app_id, company_id=company_id)
    await ComplianceAgent(store).run(application_id=app_id, company_id=company_id)
    await DecisionOrchestratorAgent(store).run(
        application_id=app_id,
        contributing=[("credit-analysis", credit.session_id), ("fraud-detection", fraud.session_id)],
    )
    return credit.session_id, fraud.session_id


@pytest.mark.asyncio
async def test_human_review_writes_terminal_decline_event() -> None:
    store = InMemoryEventStore()
    app_id = "hitl-001"
    company_id = "COMP-001"
    await _prepare_pending_human_review(store, app_id, company_id)

    pos = await handle_human_review_completed(
        HumanReviewCompletedCommand(
            application_id=app_id,
            reviewer_id="LO-Sarah-Chen",
            override=True,
            final_decision="DECLINED",
            override_reason="Insufficient collateral quality",
            finalize_if_declined=True,
        ),
        store,
    )
    loan_events = await store.load_stream(f"loan-{app_id}")
    assert any(e.event_type == "HumanReviewCompleted" for e in loan_events)
    assert any(e.event_type == "ApplicationDeclined" for e in loan_events)
    assert loan_events[-1].event_type == "ApplicationDeclined"
    assert loan_events[-1].stream_position == pos


@pytest.mark.asyncio
async def test_mcp_human_review_enforces_precondition_and_returns_metadata() -> None:
    store = InMemoryEventStore()
    tools = MCPTools(store)
    app_id = "hitl-002"
    company_id = "COMP-001"
    pre = await tools.record_human_review(
        application_id=app_id,
        reviewer_id="LO-Jane-Doe",
        override=False,
        final_decision="APPROVED",
    )
    assert pre["ok"] is False
    assert pre["code"] == "HUMAN_REVIEW_PRECONDITION_FAILED"

    await _prepare_pending_human_review(store, app_id, company_id)
    post = await tools.record_human_review(
        application_id=app_id,
        reviewer_id="LO-Jane-Doe",
        override=False,
        final_decision="APPROVED",
    )
    assert post["ok"] is True
    assert post["reviewer_id"] == "LO-Jane-Doe"
    assert post["final_decision"] == "APPROVED"
    loan_events = await store.load_stream(f"loan-{app_id}")
    assert any(e.event_type == "ApplicationApproved" for e in loan_events)
