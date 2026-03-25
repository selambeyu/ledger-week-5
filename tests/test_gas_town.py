from __future__ import annotations

import os
from decimal import Decimal
from uuid import uuid4

import pytest

from src.commands.handlers import (
    StartAgentSessionCommand,
    SubmitApplicationCommand,
    handle_start_agent_session,
    handle_submit_application,
)
from src.db import Pool, create_pool
from src.event_store import EventStore
from src.event_store import InMemoryEventStore
from src.integrity.gas_town import reconstruct_agent_context
from src.models.events import AgentNodeExecuted, AgentToolCalled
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
async def test_reconstruct_agent_context_after_crash() -> None:
    store = InMemoryEventStore()
    app_id = "gas-001"
    agent_id = "credit-analysis"
    session_id = "sess-gas-1"

    await handle_submit_application(
        SubmitApplicationCommand(
            application_id=app_id,
            applicant_id="comp-gas",
            requested_amount_usd=Decimal("10000"),
            loan_purpose="equipment",
            submission_channel="api",
        ),
        store,
    )
    await handle_start_agent_session(
        StartAgentSessionCommand(
            agent_id=agent_id,
            session_id=session_id,
            context_source="fresh",
            event_replay_from_position=0,
            context_token_count=64,
            model_version="credit-v1",
        ),
        store,
    )
    stream = f"agent-{agent_id}-{session_id}"
    v = await store.stream_version(stream)
    for i in range(5):
        v = await store.append(
            stream,
            [
                AgentNodeExecuted(
                    session_id=session_id,
                    agent_type=agent_id,
                    node_name=f"node_{i}",
                    node_sequence=i + 1,
                    input_keys=["k1"],
                    output_keys=["k2"],
                    duration_ms=10,
                    llm_called=False,
                    llm_tokens_input=None,
                    llm_tokens_output=None,
                    llm_cost_usd=None,
                )
            ],
            expected_version=v,
        )

    ctx = await reconstruct_agent_context(
        store, agent_id=agent_id, session_id=session_id, token_budget=8000
    )
    assert ctx.session_health_status == "NEEDS_RECONCILIATION"
    assert ctx.needs_reconciliation is True
    assert ctx.last_event_position == 6
    assert "Verbatim" in ctx.context_text
    assert len(ctx.verbatim_recent_events) >= 3
    assert len(ctx.pending_work) >= 1


@pytest.mark.asyncio
async def test_cold_reconstruct_agent_context_tracks_pending_and_last_position(pg_pool: Pool) -> None:
    store = EventStore(pg_pool)
    agent_id = "credit-analysis"
    session_id = f"cold-{uuid4().hex[:10]}"

    await handle_start_agent_session(
        StartAgentSessionCommand(
            agent_id=agent_id,
            session_id=session_id,
            context_source="fresh",
            event_replay_from_position=0,
            context_token_count=32,
            model_version="credit-v1",
        ),
        store,
    )

    stream = f"agent-{agent_id}-{session_id}"
    v = await store.stream_version(stream)
    await store.append(
        stream,
        [
            AgentToolCalled(
                session_id=session_id,
                agent_type=agent_id,
                tool_name="risk_api",
                tool_input_summary="fetch latest risk hints",
                tool_output_summary="high volatility signal",
                tool_duration_ms=18,
            )
        ],
        expected_version=v,
    )

    cold_store = EventStore(pg_pool)
    ctx = await reconstruct_agent_context(
        cold_store,
        agent_id=agent_id,
        session_id=session_id,
        token_budget=8000,
    )

    assert ctx.last_event_position == 2
    assert ctx.pending_work == ["Reconcile tool call 'risk_api' \u2014 confirm output persisted"]
    assert ctx.needs_reconciliation is True
    assert ctx.session_health_status == "NEEDS_RECONCILIATION"
