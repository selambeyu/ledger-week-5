from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from src.agents.document_processing_agent import DocumentDescriptor, DocumentProcessingAgent
from src.commands.handlers import SubmitApplicationCommand, handle_submit_application
from src.event_store import InMemoryEventStore


@pytest.mark.asyncio
async def test_document_processing_writes_docpkg_events_and_triggers_credit_request() -> None:
    store = InMemoryEventStore()
    app_id = "doc-001"
    await handle_submit_application(
        SubmitApplicationCommand(
            application_id=app_id,
            applicant_id="comp-001",
            requested_amount_usd=Decimal("100000"),
            loan_purpose="equipment",
            submission_channel="api",
        ),
        store,
    )

    base = Path(__file__).resolve().parents[1] / "starter" / "documents" / "COMP-001"
    docs = [
        DocumentDescriptor("INCOME_STATEMENT", str(base / "application_proposal.pdf")),
        DocumentDescriptor("BALANCE_SHEET", str(base / "balance_sheet_2024.pdf")),
    ]
    agent = DocumentProcessingAgent(store)
    result = await agent.process_application(application_id=app_id, documents=docs)

    assert result["application_id"] == app_id
    doc_events = await store.load_stream(f"docpkg-{app_id}")
    event_types = [e.event_type for e in doc_events]
    assert event_types.count("DocumentFormatValidated") == 2
    assert event_types.count("ExtractionStarted") == 2
    assert event_types.count("ExtractionCompleted") == 2
    assert "QualityAssessmentCompleted" in event_types
    assert "PackageReadyForAnalysis" in event_types

    loan_events = await store.load_stream(f"loan-{app_id}")
    assert any(e.event_type == "CreditAnalysisRequested" for e in loan_events)
    session_stream = f"agent-document-processing-{result['session_id']}"
    session_events = await store.load_stream(session_stream)
    session_types = [e.event_type for e in session_events]
    assert session_types[0] == "AgentSessionStarted"
    assert session_types.count("AgentNodeExecuted") >= 5
    assert "AgentInputValidated" in session_types
    assert "AgentOutputWritten" in session_types
    assert session_types[-1] == "AgentSessionCompleted"
    assess_node = next(
        e
        for e in session_events
        if e.event_type == "AgentNodeExecuted" and e.payload.get("node_name") == "assess_quality"
    )
    assert assess_node.payload["llm_called"] is True


@pytest.mark.asyncio
async def test_missing_critical_fields_set_confidence_zero() -> None:
    store = InMemoryEventStore()
    app_id = "doc-002"
    await handle_submit_application(
        SubmitApplicationCommand(
            application_id=app_id,
            applicant_id="comp-002",
            requested_amount_usd=Decimal("50000"),
            loan_purpose="working-capital",
            submission_channel="api",
        ),
        store,
    )

    bad_csv = Path(__file__).resolve().parent / "fixtures_missing_financials.csv"
    bad_csv.write_text("field,value\nnet_income,\n", encoding="utf-8")
    try:
        docs = [DocumentDescriptor("INCOME_STATEMENT", str(bad_csv))]
        agent = DocumentProcessingAgent(store)
        result = await agent.process_application(application_id=app_id, documents=docs)
        assert result["quality_gate_passed"] is False
        assert "total_revenue" in result["critical_missing_fields"]

        doc_events = await store.load_stream(f"docpkg-{app_id}")
        extraction = next(e for e in doc_events if e.event_type == "ExtractionCompleted")
        assert extraction.payload["field_confidence"]["total_revenue"] == 0.0
        assert "total_revenue" in extraction.payload["extraction_notes"]
    finally:
        bad_csv.unlink(missing_ok=True)


@pytest.mark.asyncio
async def test_xlsx_extraction_populates_core_fields() -> None:
    store = InMemoryEventStore()
    app_id = "doc-003"
    await handle_submit_application(
        SubmitApplicationCommand(
            application_id=app_id,
            applicant_id="comp-003",
            requested_amount_usd=Decimal("250000"),
            loan_purpose="expansion",
            submission_channel="api",
        ),
        store,
    )
    base = Path(__file__).resolve().parents[1] / "starter" / "documents" / "COMP-001"
    docs = [DocumentDescriptor("FINANCIAL_WORKBOOK", str(base / "financial_statements.xlsx"))]
    agent = DocumentProcessingAgent(store)
    await agent.process_application(application_id=app_id, documents=docs)

    doc_events = await store.load_stream(f"docpkg-{app_id}")
    extraction = next(e for e in doc_events if e.event_type == "ExtractionCompleted")
    assert extraction.payload["facts"]["total_assets"] is not None
    assert extraction.payload["facts"]["total_liabilities"] is not None
    assert extraction.payload["field_confidence"]["total_assets"] > 0.0


@pytest.mark.asyncio
async def test_rerun_does_not_duplicate_credit_analysis_requested() -> None:
    store = InMemoryEventStore()
    app_id = "doc-004"
    await handle_submit_application(
        SubmitApplicationCommand(
            application_id=app_id,
            applicant_id="comp-004",
            requested_amount_usd=Decimal("125000"),
            loan_purpose="equipment",
            submission_channel="api",
        ),
        store,
    )
    base = Path(__file__).resolve().parents[1] / "starter" / "documents" / "COMP-001"
    docs = [DocumentDescriptor("INCOME_STATEMENT", str(base / "application_proposal.pdf"))]
    agent = DocumentProcessingAgent(store)
    await agent.process_application(application_id=app_id, documents=docs)
    await agent.process_application(application_id=app_id, documents=docs)

    loan_events = await store.load_stream(f"loan-{app_id}")
    req_count = sum(1 for e in loan_events if e.event_type == "CreditAnalysisRequested")
    assert req_count == 1
