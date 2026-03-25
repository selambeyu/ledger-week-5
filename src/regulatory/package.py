from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from typing import Any

from src.event_store import EventStore
from src.integrity.audit_chain import run_integrity_check


def _hash_payload(payload: dict[str, Any]) -> str:
    blob = json.dumps(payload, sort_keys=True, default=str, separators=(",", ":")).encode()
    return hashlib.sha256(blob).hexdigest()


async def build_regulatory_package(store: EventStore, application_id: str) -> dict[str, Any]:
    return await generate_regulatory_package(store, application_id, examination_date=datetime.now(timezone.utc))


def _as_timeline(events: list[Any], as_of: datetime) -> list[dict[str, Any]]:
    timeline: list[dict[str, Any]] = []
    for e in events:
        if e.recorded_at > as_of:
            continue
        timeline.append(
            {
                "stream_id": e.stream_id,
                "stream_position": e.stream_position,
                "event_type": e.event_type,
                "event_version": e.event_version,
                "payload": e.payload,
                "recorded_at": e.recorded_at.isoformat(),
            }
        )
    timeline.sort(key=lambda x: x["recorded_at"])
    return timeline


def _build_narrative(timeline: list[dict[str, Any]]) -> list[str]:
    out: list[str] = []
    for ev in timeline:
        et = ev["event_type"]
        p = ev["payload"]
        if et == "ApplicationSubmitted":
            out.append(f"Application {p.get('application_id')} was submitted by {p.get('applicant_id')}.")
        elif et == "CreditAnalysisCompleted":
            out.append(f"Credit analysis completed with risk tier {p.get('risk_tier')}.")
        elif et == "FraudScreeningCompleted":
            out.append(f"Fraud screening completed with score {p.get('fraud_score')}.")
        elif et in ("ComplianceRulePassed", "ComplianceRuleFailed"):
            out.append(f"Compliance rule {p.get('rule_id')} resulted in {et}.")
        elif et == "DecisionGenerated":
            out.append(f"Orchestrator generated recommendation {p.get('recommendation')}.")
        elif et == "HumanReviewCompleted":
            out.append(f"Human review completed with final decision {p.get('final_decision')}.")
    return out


async def generate_regulatory_package(
    store: EventStore, application_id: str, examination_date: datetime
) -> dict[str, Any]:
    loan = await store.load_stream(f"loan-{application_id}")
    compliance = await store.load_stream(f"compliance-{application_id}")
    agent_streams: list[dict[str, Any]] = []
    for e in loan:
        if e.event_type != "DecisionGenerated":
            continue
        for sid in e.payload.get("contributing_agent_sessions", []):
            agent_streams.extend(await store.load_stream(sid))
    timeline = _as_timeline([*loan, *compliance, *agent_streams], examination_date)
    integrity = await run_integrity_check(
        store, stream_id=f"loan-{application_id}", append_checkpoint=False
    )
    decision = [e for e in loan if e.event_type == "DecisionGenerated" and e.recorded_at <= examination_date]
    review = [e for e in loan if e.event_type == "HumanReviewCompleted" and e.recorded_at <= examination_date]
    model_metadata = {
        "decision_model_versions": (decision[-1].payload.get("model_versions") if decision else {}),
        "contributing_sessions": (decision[-1].payload.get("contributing_agent_sessions") if decision else []),
    }
    projection_state = {
        "decision": decision[-1].payload if decision else None,
        "human_review": review[-1].payload if review else None,
        "compliance_required_rules": sorted(
            {e.payload.get("rule_id") for e in compliance if e.event_type in ("ComplianceRulePassed", "ComplianceRuleFailed")}
        ),
        "compliance_blocked": any(e.event_type == "ComplianceRuleFailed" for e in compliance if e.recorded_at <= examination_date),
    }
    package = {
        "application_id": application_id,
        "examination_date": examination_date.isoformat(),
        "event_timeline": timeline,
        "projection_states": projection_state,
        "integrity_verification": integrity,
        "narrative": _build_narrative(timeline),
        "agent_model_metadata": model_metadata,
    }
    package["package_hash"] = _hash_payload(package)
    return package
