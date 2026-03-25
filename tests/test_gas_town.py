from __future__ import annotations

from decimal import Decimal

import pytest

from src.commands.handlers import (
    StartAgentSessionCommand,
    SubmitApplicationCommand,
    handle_start_agent_session,
    handle_submit_application,
)
from src.event_store import InMemoryEventStore
from src.integrity.gas_town import reconstruct_agent_context
from src.models.events import AgentNodeExecuted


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
