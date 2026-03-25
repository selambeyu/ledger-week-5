from __future__ import annotations

from typing import Any

from src.models.events import StoredEvent


async def enrich_decision_model_versions(store: Any, event: StoredEvent) -> StoredEvent:
    if event.event_type != "DecisionGenerated" or event.event_version < 2:
        return event
    payload: dict[str, Any] = dict(event.payload)
    existing = payload.get("model_versions")
    if isinstance(existing, dict) and existing:
        return event
    sessions: list[str] = list(payload.get("contributing_agent_sessions") or [])
    if not sessions:
        return event
    mv: dict[str, str] = dict(existing) if isinstance(existing, dict) else {}
    for sid in sessions:
        if sid in mv and mv[sid]:
            continue
        sess_events = await store.load_stream(sid, apply_upcast=True)
        version = "unknown"
        for se in sess_events:
            if se.event_type == "AgentContextLoaded":
                version = str(se.payload.get("model_version") or "unknown")
                break
        mv[sid] = version
    merged = {**payload, "model_versions": mv}
    return event.with_payload(merged, version=event.event_version)
