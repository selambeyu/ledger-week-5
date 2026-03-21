from __future__ import annotations

"""Phase 2 — DecisionGenerated contributing sessions must include agent work for the application."""

from src.event_store import EventStore


def _agent_stream_id(agent_id: str, session_id: str) -> str:
    return f"agent-{agent_id}-{session_id}"


async def session_processed_application(
    store: EventStore,
    application_id: str,
    agent_id: str,
    session_id: str,
) -> bool:
    sid = _agent_stream_id(agent_id, session_id)
    events = await store.load_stream(sid)
    for e in events:
        if e.event_type not in (
            "CreditAnalysisCompleted",
            "FraudScreeningCompleted",
        ):
            continue
        if e.payload.get("application_id") == application_id:
            return True
    return False
