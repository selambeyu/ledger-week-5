from __future__ import annotations

import os
from decimal import Decimal
from pathlib import Path

import pytest

from src.agents.document_processing_agent import DocumentDescriptor, DocumentProcessingAgent
from src.commands.handlers import SubmitApplicationCommand, handle_submit_application
from src.db import Pool, create_pool
from src.event_store import EventStore
from tests.test_event_store_integration import _apply_schema


def _dsn() -> str | None:
    return os.environ.get("DATABASE_URL")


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
async def test_document_processing_persists_events_in_postgres(pg_pool: Pool) -> None:
    store = EventStore(pg_pool)
    app_id = "pg-doc-001"
    await handle_submit_application(
        SubmitApplicationCommand(
            application_id=app_id,
            applicant_id="comp-pg-001",
            requested_amount_usd=Decimal("150000"),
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

    session_id = result["session_id"]
    doc_stream = f"docpkg-{app_id}"
    agent_stream = f"agent-document-processing-{session_id}"
    loan_stream = f"loan-{app_id}"

    async with pg_pool.acquire() as conn:
        doc_count = await conn.fetchval("SELECT COUNT(*) FROM events WHERE stream_id = $1", doc_stream)
        agent_count = await conn.fetchval("SELECT COUNT(*) FROM events WHERE stream_id = $1", agent_stream)
        req_count = await conn.fetchval(
            """
            SELECT COUNT(*) FROM events
            WHERE stream_id = $1 AND event_type = 'CreditAnalysisRequested'
            """,
            loan_stream,
        )

    assert int(doc_count or 0) >= 7
    assert int(agent_count or 0) >= 7
    assert int(req_count or 0) == 1
