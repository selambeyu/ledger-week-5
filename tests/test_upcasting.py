from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from uuid import uuid4

import pytest

from src.commands.handlers import (
    StartAgentSessionCommand,
    SubmitApplicationCommand,
    handle_start_agent_session,
    handle_submit_application,
)
from src.event_store import InMemoryEventStore
from src.models.events import (
    CreditAnalysisCompleted,
    DecisionGenerated,
    StoredEvent,
)
from src.upcasting.registry import UpcasterRegistry
from src.upcasting.upcasters import (
    build_default_registry,
    upcast_credit_analysis_v1_to_v2,
    upcast_decision_generated_v1_to_v2,
)


def _legacy_event(event_type: str, payload: dict, *, version: int = 1) -> StoredEvent:
    return StoredEvent(
        event_id=uuid4(),
        stream_id="loan-x",
        stream_position=1,
        global_position=1,
        event_type=event_type,
        event_version=version,
        payload=payload,
        metadata={},
        recorded_at=datetime.now(timezone.utc),
    )


def test_credit_analysis_upcaster_v1_to_v2() -> None:
    ev = _legacy_event(
        "CreditAnalysisCompleted",
        {
            "application_id": "a1",
            "agent_id": "ag1",
            "session_id": "s1",
            "risk_tier": "LOW",
            "recommended_limit_usd": "1000",
            "analysis_duration_ms": 10,
            "input_data_hash": "h",
        },
    )
    out = upcast_credit_analysis_v1_to_v2(ev)
    assert out.event_version == 2
    assert "model_version" in out.payload
    assert "confidence_score" in out.payload
    assert out.payload["confidence_score"] is None
    assert "regulatory_basis" in out.payload


def test_decision_generated_upcaster_v1_to_v2() -> None:
    ev = _legacy_event(
        "DecisionGenerated",
        {
            "application_id": "a1",
            "orchestrator_agent_id": "o1",
            "recommendation": "APPROVE",
            "confidence_score": 0.7,
            "decision_basis_summary": "ok",
        },
    )
    out = upcast_decision_generated_v1_to_v2(ev)
    assert out.event_version == 2
    assert "model_versions" in out.payload
    assert out.payload["model_versions"] == {}


@pytest.mark.asyncio
async def test_registry_applies_automatically_on_load() -> None:
    registry = build_default_registry()
    store = InMemoryEventStore(upcaster=registry.apply)
    stream = "loan-upcast-1"
    # Write native v2 via model, then manually inject legacy v1 event.
    await store.append(
        stream,
        [
            CreditAnalysisCompleted(
                application_id="upcast-1",
                agent_id="a",
                session_id="s",
                model_version="m1",
                confidence_score=0.9,
                risk_tier="LOW",
                recommended_limit_usd=Decimal("1000"),
                analysis_duration_ms=1,
                input_data_hash="h",
            )
        ],
        expected_version=-1,
    )
    # Legacy v1 as stored event path.
    legacy = _legacy_event(
        "DecisionGenerated",
        {
            "application_id": "upcast-1",
            "orchestrator_agent_id": "o1",
            "recommendation": "REFER",
            "confidence_score": 0.5,
            "decision_basis_summary": "legacy",
        },
        version=1,
    )
    store._streams[stream].append(legacy)  # test-only direct injection
    store._global.append(legacy)
    store._version[stream] = 2

    loaded = await store.load_stream(stream)
    d = [e for e in loaded if e.event_type == "DecisionGenerated"][0]
    assert d.event_version == 2
    assert d.payload.get("model_versions") == {}


@pytest.mark.asyncio
async def test_decision_load_enriches_model_versions_from_agent_sessions() -> None:
    registry = build_default_registry()
    store = InMemoryEventStore(upcaster=registry.apply)
    app_id = "upcast-decision-mv"
    aid, sid = "credit-analysis", "sess-mv"
    await handle_submit_application(
        SubmitApplicationCommand(
            application_id=app_id,
            applicant_id="c1",
            requested_amount_usd=Decimal("5000"),
            loan_purpose="x",
            submission_channel="api",
        ),
        store,
    )
    await handle_start_agent_session(
        StartAgentSessionCommand(
            agent_id=aid,
            session_id=sid,
            context_source="fresh",
            event_replay_from_position=0,
            context_token_count=10,
            model_version="ctx-model-9",
        ),
        store,
    )
    stream = f"loan-{app_id}"
    sess = f"agent-{aid}-{sid}"
    legacy = StoredEvent(
        event_id=uuid4(),
        stream_id=stream,
        stream_position=2,
        global_position=3,
        event_type="DecisionGenerated",
        event_version=1,
        payload={
            "application_id": app_id,
            "orchestrator_agent_id": "orch",
            "recommendation": "REFER",
            "confidence_score": 0.8,
            "decision_basis_summary": "legacy",
            "contributing_agent_sessions": [sess],
        },
        metadata={},
        recorded_at=datetime.now(timezone.utc),
    )
    store._streams[stream].append(legacy)
    store._global.append(legacy)
    store._version[stream] = 2

    loaded = await store.load_stream(stream)
    d = [e for e in loaded if e.event_type == "DecisionGenerated"][0]
    assert d.event_version == 2
    assert d.payload.get("model_versions", {}).get(sess) == "ctx-model-9"
