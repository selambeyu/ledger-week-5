from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from src.event_store import EventStore


@dataclass(frozen=True)
class WhatIfScenario:
    application_id: str
    substitute_credit_risk_tier: str | None = None
    confidence_override: float | None = None
    fraud_score_override: float | None = None
    compliance_block_override: bool | None = None


async def project_decision_what_if(store: EventStore, scenario: WhatIfScenario) -> dict[str, Any]:
    events = await store.load_stream(f"loan-{scenario.application_id}")
    decision_events = [e for e in events if e.event_type == "DecisionGenerated"]
    fraud_events = [e for e in events if e.event_type == "FraudScreeningCompleted"]
    credit_events = [e for e in events if e.event_type == "CreditAnalysisCompleted"]
    compliance_events = await store.load_stream(f"compliance-{scenario.application_id}")
    if not decision_events:
        return {"application_id": scenario.application_id, "can_project": False, "reason": "no_decision_generated"}
    last_decision = decision_events[-1].payload
    base_credit_risk = (credit_events[-1].payload.get("risk_tier") if credit_events else None) or "MEDIUM"
    subst_credit_risk = (scenario.substitute_credit_risk_tier or base_credit_risk).upper()
    confidence = (
        scenario.confidence_override
        if scenario.confidence_override is not None
        else float(last_decision.get("confidence_score") or 0.0)
    )
    if scenario.substitute_credit_risk_tier:
        # Counterfactual substitution on credit outcome cascades into confidence.
        if subst_credit_risk == "HIGH":
            confidence = min(confidence, 0.55)
        elif subst_credit_risk == "LOW":
            confidence = max(confidence, 0.85)
    fraud_score = (
        scenario.fraud_score_override
        if scenario.fraud_score_override is not None
        else float((fraud_events[-1].payload.get("fraud_score") if fraud_events else 0.0) or 0.0)
    )
    compliance_block = bool(
        scenario.compliance_block_override
        if scenario.compliance_block_override is not None
        else any(e.event_type == "ComplianceRuleFailed" for e in compliance_events)
    )
    recommendation = (last_decision.get("recommendation") or "REFER").upper()
    causal_replacements: list[str] = []
    if scenario.substitute_credit_risk_tier:
        causal_replacements.extend(["CreditAnalysisCompleted", "DecisionGenerated"])
    if compliance_block:
        recommendation = "DECLINE"
    elif fraud_score >= 0.8:
        recommendation = "REFER"
    elif confidence < 0.6:
        recommendation = "REFER"

    base_rec = str(last_decision.get("recommendation") or "REFER").upper()
    projected_rec = recommendation
    divergence: list[dict[str, Any]] = []
    if base_rec != projected_rec:
        divergence.append(
            {
                "field": "recommendation",
                "real": base_rec,
                "counterfactual": projected_rec,
                "note": "re-evaluated after substituting causally dependent credit outcome",
            }
        )

    return {
        "application_id": scenario.application_id,
        "can_project": True,
        "evaluated_at": datetime.now(timezone.utc).isoformat(),
        "base_recommendation": last_decision.get("recommendation"),
        "projected_recommendation": recommendation,
        "real_outcome": {"recommendation": base_rec},
        "counterfactual_outcome": {"recommendation": projected_rec},
        "divergence_events": divergence,
        "base_credit_risk_tier": base_credit_risk,
        "counterfactual_credit_risk_tier": subst_credit_risk,
        "confidence": confidence,
        "fraud_score": fraud_score,
        "compliance_block": compliance_block,
        "causal_dependency_filtering": {
            "replaced_event_types": causal_replacements,
            "replayed_unchanged_event_types": ["FraudScreeningCompleted", "ComplianceRulePassed", "ComplianceRuleFailed"],
        },
    }


async def run_what_if(store: EventStore, scenario: WhatIfScenario) -> dict[str, Any]:
    """Counterfactual read model: does not write to the event store."""
    return await project_decision_what_if(store, scenario)
