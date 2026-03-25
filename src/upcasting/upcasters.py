from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from src.models.events import StoredEvent
from src.upcasting.registry import UpcasterRegistry


def _aware(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts


def _inferred_model_version(recorded_at: datetime) -> str:
    ts = _aware(recorded_at)
    return "legacy-pre-2026" if ts < datetime(2026, 1, 1, tzinfo=timezone.utc) else "credit-cohort-2026"


def _regulatory_basis_for_timestamp(recorded_at: datetime) -> str:
    ts = _aware(recorded_at)
    if ts < datetime(2025, 1, 1, tzinfo=timezone.utc):
        return "REG-PRE-2025"
    if ts < datetime(2026, 1, 1, tzinfo=timezone.utc):
        return "REG-2025"
    return "REG-2026-Q1"


def upcast_credit_analysis_v1_to_v2(event: StoredEvent) -> StoredEvent:
    payload: dict[str, Any] = dict(event.payload)
    if "model_version" not in payload:
        payload["model_version"] = _inferred_model_version(event.recorded_at)
    payload.setdefault("confidence_score", None)
    payload.setdefault("regulatory_basis", _regulatory_basis_for_timestamp(event.recorded_at))
    return event.with_payload(payload, version=2)


def upcast_decision_generated_v1_to_v2(event: StoredEvent) -> StoredEvent:
    payload: dict[str, Any] = dict(event.payload)
    payload.setdefault("contributing_agent_sessions", [])
    payload.setdefault("model_versions", {})
    return event.with_payload(payload, version=2)


def build_default_registry() -> UpcasterRegistry:
    registry = UpcasterRegistry()
    registry.register("CreditAnalysisCompleted", 1, upcast_credit_analysis_v1_to_v2)
    registry.register("DecisionGenerated", 1, upcast_decision_generated_v1_to_v2)
    return registry
