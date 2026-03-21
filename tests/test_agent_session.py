from __future__ import annotations

from decimal import Decimal

import pytest

from src.aggregates.agent_session import AgentSessionAggregate
from src.event_store import InMemoryEventStore
from src.models.events import CreditAnalysisCompleted, DomainError


@pytest.mark.asyncio
async def test_agent_stream_must_start_with_context_loaded() -> None:
    store = InMemoryEventStore()
    stream = "agent-bad-s1"
    await store.append(
        stream,
        [
            CreditAnalysisCompleted(
                application_id="x",
                agent_id="bad",
                session_id="s1",
                model_version="m",
                confidence_score=0.5,
                risk_tier="HIGH",
                recommended_limit_usd=Decimal("1"),
                analysis_duration_ms=1,
                input_data_hash="h",
            )
        ],
        expected_version=-1,
    )
    with pytest.raises(DomainError, match="AgentContextLoaded"):
        await AgentSessionAggregate.load(store, "bad", "s1")
