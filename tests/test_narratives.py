from __future__ import annotations

from datetime import datetime, timezone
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
from src.regulatory.package import generate_regulatory_package
from src.what_if import run_what_if
from src.what_if.projector import WhatIfScenario, project_decision_what_if


@pytest.mark.asyncio
async def test_narr01_happy_path_to_pending_human_review() -> None:
    store = InMemoryEventStore()
    app_id = "narr-001"
    await handle_submit_application(
        SubmitApplicationCommand(
            application_id=app_id,
            applicant_id="COMP-001",
            requested_amount_usd=Decimal("120000"),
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
    fraud = await FraudDetectionAgent(store).run(application_id=app_id, company_id="COMP-001")
    compliance = await ComplianceAgent(store).run(application_id=app_id, company_id="COMP-001")
    assert compliance.hard_block is False
    out = await DecisionOrchestratorAgent(store).run(
        application_id=app_id,
        contributing=[("credit-analysis", credit.session_id), ("fraud-detection", fraud.session_id)],
    )
    assert out.recommendation in {"APPROVE", "REFER", "DECLINE"}
    loan = await store.load_stream(f"loan-{app_id}")
    assert any(e.event_type == "DecisionGenerated" for e in loan)


@pytest.mark.asyncio
async def test_narr04_montana_compliance_block() -> None:
    store = InMemoryEventStore()
    app_id = "narr-004"
    company_id = "COMP-MONTANA-MT"
    await handle_submit_application(
        SubmitApplicationCommand(
            application_id=app_id,
            applicant_id=company_id,
            requested_amount_usd=Decimal("90000"),
            loan_purpose="working_capital",
            submission_channel="api",
        ),
        store,
    )
    base = Path(__file__).resolve().parents[1] / "starter" / "documents" / "COMP-001"
    await DocumentProcessingAgent(store).process_application(
        application_id=app_id,
        documents=[DocumentDescriptor("INCOME_STATEMENT", str(base / "application_proposal.pdf"))],
    )
    await CreditAnalysisAgent(store).run(application_id=app_id)
    await FraudDetectionAgent(store).run(application_id=app_id, company_id=company_id)
    res = await ComplianceAgent(store).run(application_id=app_id, company_id=company_id)
    assert res.hard_block is True
    compliance = await store.load_stream(f"compliance-{app_id}")
    assert any(e.event_type == "ComplianceRuleFailed" for e in compliance)


@pytest.mark.asyncio
async def test_narrative_what_if_and_regulatory_package() -> None:
    store = InMemoryEventStore()
    app_id = "narr-002"
    await handle_submit_application(
        SubmitApplicationCommand(
            application_id=app_id,
            applicant_id="COMP-001",
            requested_amount_usd=Decimal("90000"),
            loan_purpose="working_capital",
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
    fraud = await FraudDetectionAgent(store).run(application_id=app_id, company_id="COMP-001")
    await ComplianceAgent(store).run(application_id=app_id, company_id="COMP-001")
    await DecisionOrchestratorAgent(store).run(
        application_id=app_id,
        contributing=[("credit-analysis", credit.session_id), ("fraud-detection", fraud.session_id)],
    )
    projection = await project_decision_what_if(
        store,
        WhatIfScenario(application_id=app_id, substitute_credit_risk_tier="HIGH"),
    )
    assert projection["can_project"] is True
    assert projection["projected_recommendation"] == "REFER"
    assert projection["base_credit_risk_tier"] in {"LOW", "MEDIUM", "HIGH"}
    assert projection["counterfactual_credit_risk_tier"] == "HIGH"
    assert projection["real_outcome"]["recommendation"] == str(
        projection["base_recommendation"] or "REFER"
    ).upper()
    alias = await run_what_if(store, WhatIfScenario(application_id=app_id, substitute_credit_risk_tier="HIGH"))
    assert alias["projected_recommendation"] == projection["projected_recommendation"]
    pkg = await generate_regulatory_package(
        store,
        app_id,
        examination_date=datetime.now(timezone.utc),
    )
    assert pkg["application_id"] == app_id
    assert isinstance(pkg["package_hash"], str) and len(pkg["package_hash"]) == 64
    assert "event_timeline" in pkg and len(pkg["event_timeline"]) > 0
    assert "narrative" in pkg and len(pkg["narrative"]) > 0
