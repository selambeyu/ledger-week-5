from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from src.aggregates.agent_session import AgentSessionAggregate
from src.aggregates.compliance_record import ComplianceRecordAggregate
from src.aggregates.loan_application import LoanApplicationAggregate
from src.event_store import EventStore
from src.models.events import (
    AgentContextLoaded,
    ApplicationApproved,
    ApplicationDeclined,
    ApplicationSubmitted,
    ComplianceCheckRequested,
    ComplianceRuleFailed,
    ComplianceRulePassed,
    CreditAnalysisCompleted,
    CreditAnalysisRequested,
    DecisionGenerated,
    DomainError,
    FraudScreeningCompleted,
    HumanReviewCompleted,
)


def hash_inputs(data: dict[str, Any]) -> str:
    return hashlib.sha256(
        json.dumps(data, sort_keys=True, default=str).encode()
    ).hexdigest()


def _agent_stream_id(agent_id: str, session_id: str) -> str:
    return f"agent-{agent_id}-{session_id}"


async def _session_processed_application(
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


@dataclass(frozen=True)
class SubmitApplicationCommand:
    application_id: str
    applicant_id: str
    requested_amount_usd: Decimal
    loan_purpose: str
    submission_channel: str


async def handle_submit_application(cmd: SubmitApplicationCommand, store: EventStore) -> int:
    stream = f"loan-{cmd.application_id}"
    v = await store.stream_version(stream)
    if v != -1:
        raise DomainError("Application stream already exists")
    ev = ApplicationSubmitted(
        application_id=cmd.application_id,
        applicant_id=cmd.applicant_id,
        requested_amount_usd=cmd.requested_amount_usd,
        loan_purpose=cmd.loan_purpose,
        submission_channel=cmd.submission_channel,
        submitted_at=datetime.now(timezone.utc),
    )
    return await store.append(stream, [ev], expected_version=-1)


@dataclass(frozen=True)
class RequestCreditAnalysisCommand:
    application_id: str
    assigned_agent_id: str
    priority: str = "NORMAL"


async def handle_request_credit_analysis(cmd: RequestCreditAnalysisCommand, store: EventStore) -> int:
    stream = f"loan-{cmd.application_id}"
    if await store.stream_version(stream) < 0:
        raise DomainError("Application does not exist")
    app = await LoanApplicationAggregate.load(store, cmd.application_id)
    ev = CreditAnalysisRequested(
        application_id=cmd.application_id,
        assigned_agent_id=cmd.assigned_agent_id,
        requested_at=datetime.now(timezone.utc),
        priority=cmd.priority,
    )
    return await store.append(stream, [ev], expected_version=app.version)


@dataclass(frozen=True)
class StartAgentSessionCommand:
    agent_id: str
    session_id: str
    context_source: str
    event_replay_from_position: int
    context_token_count: int
    model_version: str


async def handle_start_agent_session(cmd: StartAgentSessionCommand, store: EventStore) -> int:
    stream = _agent_stream_id(cmd.agent_id, cmd.session_id)
    v = await store.stream_version(stream)
    ev = AgentContextLoaded(
        agent_id=cmd.agent_id,
        session_id=cmd.session_id,
        context_source=cmd.context_source,
        event_replay_from_position=cmd.event_replay_from_position,
        context_token_count=cmd.context_token_count,
        model_version=cmd.model_version,
    )
    return await store.append(stream, [ev], expected_version=v)


@dataclass(frozen=True)
class CreditAnalysisCompletedCommand:
    application_id: str
    agent_id: str
    session_id: str
    model_version: str
    confidence_score: float
    risk_tier: str
    recommended_limit_usd: Decimal
    duration_ms: int
    input_data: dict[str, Any]
    correlation_id: str | None = None
    causation_id: str | None = None


async def handle_credit_analysis_completed(cmd: CreditAnalysisCompletedCommand, store: EventStore) -> int:
    app = await LoanApplicationAggregate.load(store, cmd.application_id)
    agent = await AgentSessionAggregate.load(store, cmd.agent_id, cmd.session_id)
    app.assert_awaiting_credit_analysis()
    agent.assert_context_loaded()
    agent.assert_model_version_current(cmd.model_version)
    agent.assert_credit_not_completed_for(cmd.application_id)

    loan_stream = f"loan-{cmd.application_id}"
    agent_stream = _agent_stream_id(cmd.agent_id, cmd.session_id)
    h = hash_inputs(cmd.input_data)
    kw = dict(
        application_id=cmd.application_id,
        agent_id=cmd.agent_id,
        session_id=cmd.session_id,
        model_version=cmd.model_version,
        confidence_score=cmd.confidence_score,
        risk_tier=cmd.risk_tier,
        recommended_limit_usd=cmd.recommended_limit_usd,
        analysis_duration_ms=cmd.duration_ms,
        input_data_hash=h,
    )
    ev_agent = CreditAnalysisCompleted(**kw)
    ev_loan = CreditAnalysisCompleted(**kw)
    av = await store.stream_version(agent_stream)
    await store.append(
        agent_stream,
        [ev_agent],
        expected_version=av,
        correlation_id=cmd.correlation_id,
        causation_id=cmd.causation_id,
    )
    lv = await store.stream_version(loan_stream)
    return await store.append(
        loan_stream,
        [ev_loan],
        expected_version=lv,
        correlation_id=cmd.correlation_id,
        causation_id=cmd.causation_id,
    )


@dataclass(frozen=True)
class FraudScreeningCompletedCommand:
    application_id: str
    agent_id: str
    session_id: str
    fraud_score: float
    anomaly_flags: list[str]
    screening_model_version: str
    input_data: dict[str, Any]
    correlation_id: str | None = None


async def handle_fraud_screening_completed(cmd: FraudScreeningCompletedCommand, store: EventStore) -> int:
    app = await LoanApplicationAggregate.load(store, cmd.application_id)
    agent = await AgentSessionAggregate.load(store, cmd.agent_id, cmd.session_id)
    agent.assert_context_loaded()
    if not (0.0 <= cmd.fraud_score <= 1.0):
        raise DomainError("fraud_score must be between 0 and 1")

    loan_stream = f"loan-{cmd.application_id}"
    agent_stream = _agent_stream_id(cmd.agent_id, cmd.session_id)
    h = hash_inputs(cmd.input_data)
    kw = dict(
        application_id=cmd.application_id,
        agent_id=cmd.agent_id,
        session_id=cmd.session_id,
        fraud_score=cmd.fraud_score,
        anomaly_flags=cmd.anomaly_flags,
        screening_model_version=cmd.screening_model_version,
        input_data_hash=h,
    )
    ev_agent = FraudScreeningCompleted(**kw)
    ev_loan = FraudScreeningCompleted(**kw)
    av = await store.stream_version(agent_stream)
    await store.append(
        agent_stream,
        [ev_agent],
        expected_version=av,
        correlation_id=cmd.correlation_id,
    )
    lv = await store.stream_version(loan_stream)
    return await store.append(
        loan_stream,
        [ev_loan],
        expected_version=lv,
        correlation_id=cmd.correlation_id,
    )


@dataclass(frozen=True)
class ComplianceCheckCommand:
    application_id: str
    regulation_set_version: str
    checks_required: list[str]


async def handle_compliance_check_requested(
    cmd: ComplianceCheckCommand, store: EventStore
) -> int:
    stream = f"compliance-{cmd.application_id}"
    v = await store.stream_version(stream)
    ev = ComplianceCheckRequested(
        application_id=cmd.application_id,
        regulation_set_version=cmd.regulation_set_version,
        checks_required=cmd.checks_required,
    )
    return await store.append(stream, [ev], expected_version=v)


@dataclass(frozen=True)
class ComplianceRuleResultCommand:
    application_id: str
    rule_id: str
    rule_version: str
    passed: bool
    evidence_hash: str
    failure_reason: str | None = None
    remediation_required: bool = False


async def handle_compliance_rule_result(cmd: ComplianceRuleResultCommand, store: EventStore) -> int:
    stream = f"compliance-{cmd.application_id}"
    v = await store.stream_version(stream)
    if cmd.passed:
        ev = ComplianceRulePassed(
            application_id=cmd.application_id,
            rule_id=cmd.rule_id,
            rule_version=cmd.rule_version,
            evaluation_timestamp=datetime.now(timezone.utc),
            evidence_hash=cmd.evidence_hash,
        )
    else:
        ev = ComplianceRuleFailed(
            application_id=cmd.application_id,
            rule_id=cmd.rule_id,
            rule_version=cmd.rule_version,
            failure_reason=cmd.failure_reason or "",
            remediation_required=cmd.remediation_required,
        )
    return await store.append(stream, [ev], expected_version=v)


@dataclass(frozen=True)
class GenerateDecisionCommand:
    application_id: str
    orchestrator_agent_id: str
    recommendation: str
    confidence_score: float
    contributing: list[tuple[str, str]]
    decision_basis_summary: str
    model_versions: dict[str, str]


async def handle_generate_decision(cmd: GenerateDecisionCommand, store: EventStore) -> int:
    app = await LoanApplicationAggregate.load(store, cmd.application_id)
    comp = await ComplianceRecordAggregate.load(store, cmd.application_id)
    comp.assert_can_clear()

    for agent_id, session_id in cmd.contributing:
        ok = await _session_processed_application(
            store, cmd.application_id, agent_id, session_id
        )
        if not ok:
            raise DomainError(
                f"Session agent-{agent_id}-{session_id} has no analysis for this application"
            )

    rec = cmd.recommendation.upper()
    if cmd.confidence_score < 0.6:
        rec = "REFER"

    streams = [f"agent-{a}-{s}" for a, s in cmd.contributing]
    ev = DecisionGenerated(
        application_id=cmd.application_id,
        orchestrator_agent_id=cmd.orchestrator_agent_id,
        recommendation=rec,
        confidence_score=cmd.confidence_score,
        contributing_agent_sessions=streams,
        decision_basis_summary=cmd.decision_basis_summary,
        model_versions=dict(cmd.model_versions),
    )
    stream = f"loan-{cmd.application_id}"
    v = await store.stream_version(stream)
    return await store.append(stream, [ev], expected_version=v)


@dataclass(frozen=True)
class HumanReviewCompletedCommand:
    application_id: str
    reviewer_id: str
    override: bool
    final_decision: str
    override_reason: str | None


async def handle_human_review_completed(cmd: HumanReviewCompletedCommand, store: EventStore) -> int:
    if cmd.override and not cmd.override_reason:
        raise DomainError("override_reason required when override is true")
    stream = f"loan-{cmd.application_id}"
    ev = HumanReviewCompleted(
        application_id=cmd.application_id,
        reviewer_id=cmd.reviewer_id,
        override=cmd.override,
        final_decision=cmd.final_decision,
        override_reason=cmd.override_reason,
        reviewed_at=datetime.now(timezone.utc),
    )
    v = await store.stream_version(stream)
    return await store.append(stream, [ev], expected_version=v)


@dataclass(frozen=True)
class FinalApplicationApprovedCommand:
    application_id: str
    approved_amount_usd: Decimal
    interest_rate: float
    conditions: list[str]
    approved_by: str
    effective_date: str


async def handle_application_approved(cmd: FinalApplicationApprovedCommand, store: EventStore) -> int:
    comp = await ComplianceRecordAggregate.load(store, cmd.application_id)
    comp.assert_can_clear()
    stream = f"loan-{cmd.application_id}"
    ev = ApplicationApproved(
        application_id=cmd.application_id,
        approved_amount_usd=cmd.approved_amount_usd,
        interest_rate=cmd.interest_rate,
        conditions=cmd.conditions,
        approved_by=cmd.approved_by,
        effective_date=cmd.effective_date,
    )
    app = await LoanApplicationAggregate.load(store, cmd.application_id)
    v = await store.stream_version(stream)
    return await store.append(stream, [ev], expected_version=v)


@dataclass(frozen=True)
class ApplicationDeclinedCommand:
    application_id: str
    decline_reasons: list[str]
    declined_by: str
    adverse_action_notice_required: bool


async def handle_application_declined(cmd: ApplicationDeclinedCommand, store: EventStore) -> int:
    stream = f"loan-{cmd.application_id}"
    ev = ApplicationDeclined(
        application_id=cmd.application_id,
        decline_reasons=cmd.decline_reasons,
        declined_by=cmd.declined_by,
        adverse_action_notice_required=cmd.adverse_action_notice_required,
    )
    app = await LoanApplicationAggregate.load(store, cmd.application_id)
    v = await store.stream_version(stream)
    return await store.append(stream, [ev], expected_version=v)
