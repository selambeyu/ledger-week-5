from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from src.agents.credit_analysis_agent import CreditAnalysisAgent
from src.agents.document_processing_agent import DocumentDescriptor, DocumentProcessingAgent
from src.commands.handlers import SubmitApplicationCommand, handle_submit_application
from src.event_store import InMemoryEventStore
from src.models.events import DomainError


@pytest.mark.asyncio
async def test_credit_analysis_agent_writes_completed_events() -> None:
    store = InMemoryEventStore()
    app_id = "credit-001"
    await handle_submit_application(
        SubmitApplicationCommand(
            application_id=app_id,
            applicant_id="comp-001",
            requested_amount_usd=Decimal("200000"),
            loan_purpose="equipment",
            submission_channel="api",
        ),
        store,
    )

    base = Path(__file__).resolve().parents[1] / "starter" / "documents" / "COMP-001"
    dp = DocumentProcessingAgent(store)
    await dp.process_application(
        application_id=app_id,
        documents=[DocumentDescriptor("INCOME_STATEMENT", str(base / "application_proposal.pdf"))],
    )

    agent = CreditAnalysisAgent(store)
    result = await agent.run(application_id=app_id)
    assert result.application_id == app_id
    assert result.risk_tier in {"LOW", "MEDIUM", "HIGH"}
    assert 0.0 <= result.confidence_score <= 1.0
    assert result.recommended_limit_usd > 0

    loan_events = await store.load_stream(f"loan-{app_id}")
    assert any(e.event_type == "CreditAnalysisCompleted" for e in loan_events)

    agent_events = await store.load_stream(f"agent-credit-analysis-{result.session_id}")
    types = [e.event_type for e in agent_events]
    assert types[0] == "AgentContextLoaded"
    assert "CreditAnalysisCompleted" in types
    assert "AgentOutputWritten" in types
    assert "AgentSessionCompleted" in types
    analyze_node = next(
        e
        for e in agent_events
        if e.event_type == "AgentNodeExecuted" and e.payload.get("node_name") == "analyze_credit_risk"
    )
    assert analyze_node.payload["llm_called"] is True


@pytest.mark.asyncio
async def test_credit_analysis_agent_requires_doc_extractions() -> None:
    store = InMemoryEventStore()
    app_id = "credit-002"
    await handle_submit_application(
        SubmitApplicationCommand(
            application_id=app_id,
            applicant_id="comp-002",
            requested_amount_usd=Decimal("200000"),
            loan_purpose="inventory",
            submission_channel="api",
        ),
        store,
    )
    # no document processing ran -> no CreditAnalysisRequested and no extractions
    agent = CreditAnalysisAgent(store)
    with pytest.raises(DomainError, match="No extraction events available"):
        await agent.run(application_id=app_id)
