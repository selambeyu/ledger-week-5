from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from src.agents.compliance_agent import ComplianceAgent
from src.agents.credit_analysis_agent import CreditAnalysisAgent
from src.agents.decision_orchestrator_agent import DecisionOrchestratorAgent
from src.agents.document_processing_agent import DocumentDescriptor, DocumentProcessingAgent
from src.agents.fraud_detection_agent import FraudDetectionAgent
from src.commands.handlers import SubmitApplicationCommand, handle_submit_application
from src.event_store import InMemoryEventStore


@pytest.mark.asyncio
async def test_fraud_agent_writes_fraud_completed() -> None:
    store = InMemoryEventStore()
    app = "fraud-001"
    company = "COMP-001"
    await handle_submit_application(
        SubmitApplicationCommand(
            application_id=app,
            applicant_id=company,
            requested_amount_usd=Decimal("50000"),
            loan_purpose="equipment",
            submission_channel="api",
        ),
        store,
    )
    base = Path(__file__).resolve().parents[1] / "starter" / "documents" / "COMP-001"
    await DocumentProcessingAgent(store).process_application(
        application_id=app,
        documents=[DocumentDescriptor("INCOME_STATEMENT", str(base / "application_proposal.pdf"))],
    )
    await CreditAnalysisAgent(store).run(application_id=app)
    res = await FraudDetectionAgent(store).run(application_id=app, company_id=company)
    assert 0.0 <= res.fraud_score <= 1.0
    loan = await store.load_stream(f"loan-{app}")
    assert any(e.event_type == "FraudScreeningCompleted" for e in loan)
    fraud_session = await store.load_stream(f"agent-fraud-detection-{res.session_id}")
    fraud_node = next(
        e
        for e in fraud_session
        if e.event_type == "AgentNodeExecuted" and e.payload.get("node_name") == "analyze_fraud_patterns"
    )
    assert fraud_node.payload["llm_called"] is True


@pytest.mark.asyncio
async def test_compliance_agent_hard_block_for_montana() -> None:
    store = InMemoryEventStore()
    app = "comp-001"
    company = "COMP-MONTANA-MT"
    await handle_submit_application(
        SubmitApplicationCommand(
            application_id=app,
            applicant_id=company,
            requested_amount_usd=Decimal("40000"),
            loan_purpose="inventory",
            submission_channel="api",
        ),
        store,
    )
    res = await ComplianceAgent(store).run(application_id=app, company_id=company)
    assert res.hard_block is True
    compliance_events = await store.load_stream(f"compliance-{app}")
    assert any(e.event_type == "ComplianceRuleFailed" for e in compliance_events)
    compliance_session = await store.load_stream(f"agent-compliance-{res.session_id}")
    reg_node = next(
        e
        for e in compliance_session
        if e.event_type == "AgentNodeExecuted" and e.payload.get("node_name") == "evaluate_reg_003"
    )
    assert reg_node.payload["llm_called"] is False
    write_node = next(
        e
        for e in compliance_session
        if e.event_type == "AgentNodeExecuted" and e.payload.get("node_name") == "write_output"
    )
    assert write_node.payload["llm_called"] is True


@pytest.mark.asyncio
async def test_orchestrator_generates_decision() -> None:
    store = InMemoryEventStore()
    app = "orch-001"
    company = "COMP-001"
    await handle_submit_application(
        SubmitApplicationCommand(
            application_id=app,
            applicant_id=company,
            requested_amount_usd=Decimal("65000"),
            loan_purpose="expansion",
            submission_channel="api",
        ),
        store,
    )
    base = Path(__file__).resolve().parents[1] / "starter" / "documents" / "COMP-001"
    await DocumentProcessingAgent(store).process_application(
        application_id=app,
        documents=[DocumentDescriptor("INCOME_STATEMENT", str(base / "application_proposal.pdf"))],
    )
    credit = await CreditAnalysisAgent(store).run(application_id=app)
    fraud = await FraudDetectionAgent(store).run(application_id=app, company_id=company)
    compliance = await ComplianceAgent(store).run(application_id=app, company_id=company)
    assert compliance.hard_block is False
    out = await DecisionOrchestratorAgent(store).run(
        application_id=app,
        contributing=[("credit-analysis", credit.session_id), ("fraud-detection", fraud.session_id)],
    )
    assert out.recommendation in {"APPROVE", "REFER", "DECLINE"}
    loan = await store.load_stream(f"loan-{app}")
    assert any(e.event_type == "DecisionGenerated" for e in loan)
    assert any(e.event_type == "HumanReviewRequested" for e in loan)
    orch_session = await store.load_stream(f"agent-orchestrator-{out.session_id}")
    synth_node = next(
        e
        for e in orch_session
        if e.event_type == "AgentNodeExecuted" and e.payload.get("node_name") == "synthesize_decision"
    )
    assert synth_node.payload["llm_called"] is True
