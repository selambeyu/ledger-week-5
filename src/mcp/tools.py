from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from src.commands.handlers import (
    ApplicationDeclinedCommand,
    ComplianceCheckCommand,
    ComplianceRuleResultCommand,
    CreditAnalysisCompletedCommand,
    FraudScreeningCompletedCommand,
    GenerateDecisionCommand,
    HumanReviewCompletedCommand,
    RequestCreditAnalysisCommand,
    StartAgentSessionCommand,
    SubmitApplicationCommand,
    handle_application_declined,
    handle_compliance_check_requested,
    handle_compliance_rule_result,
    handle_credit_analysis_completed,
    handle_fraud_screening_completed,
    handle_generate_decision,
    handle_human_review_completed,
    handle_request_credit_analysis,
    handle_start_agent_session,
    handle_submit_application,
)
from src.event_store import EventStore
from src.integrity.audit_chain import run_integrity_check, verify_integrity
from src.models.events import DomainError, OptimisticConcurrencyError


def _ok(**data: Any) -> dict[str, Any]:
    return {"ok": True, **data}


def _err(exc: Exception) -> dict[str, Any]:
    if isinstance(exc, (DomainError, OptimisticConcurrencyError)):
        return {"ok": False, **exc.to_error_dict()}
    return {"ok": False, "error_type": type(exc).__name__, "message": str(exc)}


@dataclass
class MCPTools:
    store: EventStore

    async def submit_application(
        self,
        *,
        application_id: str,
        applicant_id: str,
        requested_amount_usd: str | float | int,
        loan_purpose: str,
        submission_channel: str = "api",
    ) -> dict[str, Any]:
        try:
            v = await handle_submit_application(
                SubmitApplicationCommand(
                    application_id=application_id,
                    applicant_id=applicant_id,
                    requested_amount_usd=Decimal(str(requested_amount_usd)),
                    loan_purpose=loan_purpose,
                    submission_channel=submission_channel,
                ),
                self.store,
            )
            return _ok(stream=f"loan-{application_id}", version=v)
        except Exception as exc:
            return _err(exc)

    async def start_agent_session(
        self,
        *,
        agent_id: str,
        session_id: str,
        context_source: str = "fresh",
        event_replay_from_position: int = 0,
        context_token_count: int = 0,
        model_version: str = "v1",
    ) -> dict[str, Any]:
        try:
            v = await handle_start_agent_session(
                StartAgentSessionCommand(
                    agent_id=agent_id,
                    session_id=session_id,
                    context_source=context_source,
                    event_replay_from_position=event_replay_from_position,
                    context_token_count=context_token_count,
                    model_version=model_version,
                ),
                self.store,
            )
            return _ok(stream=f"agent-{agent_id}-{session_id}", version=v)
        except Exception as exc:
            return _err(exc)

    async def record_credit_analysis(
        self,
        *,
        application_id: str,
        agent_id: str,
        session_id: str,
        model_version: str,
        confidence_score: float,
        risk_tier: str,
        recommended_limit_usd: str | float | int,
        input_data: dict[str, Any],
    ) -> dict[str, Any]:
        try:
            # Helper precondition convenience: move to awaiting-analysis if still submitted.
            try:
                await handle_request_credit_analysis(
                    RequestCreditAnalysisCommand(
                        application_id=application_id,
                        assigned_agent_id=agent_id,
                        priority="NORMAL",
                    ),
                    self.store,
                )
            except Exception:
                pass
            v = await handle_credit_analysis_completed(
                CreditAnalysisCompletedCommand(
                    application_id=application_id,
                    agent_id=agent_id,
                    session_id=session_id,
                    model_version=model_version,
                    confidence_score=confidence_score,
                    risk_tier=risk_tier,
                    recommended_limit_usd=Decimal(str(recommended_limit_usd)),
                    duration_ms=1,
                    input_data=input_data,
                ),
                self.store,
            )
            return _ok(stream=f"loan-{application_id}", version=v)
        except Exception as exc:
            return _err(exc)

    async def record_fraud_screening(
        self,
        *,
        application_id: str,
        agent_id: str,
        session_id: str,
        fraud_score: float,
        anomaly_flags: list[str] | None = None,
        screening_model_version: str = "fraud-v1",
        input_data: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        try:
            v = await handle_fraud_screening_completed(
                FraudScreeningCompletedCommand(
                    application_id=application_id,
                    agent_id=agent_id,
                    session_id=session_id,
                    fraud_score=fraud_score,
                    anomaly_flags=anomaly_flags or [],
                    screening_model_version=screening_model_version,
                    input_data=input_data or {},
                ),
                self.store,
            )
            return _ok(stream=f"loan-{application_id}", version=v)
        except Exception as exc:
            return _err(exc)

    async def record_compliance_check(
        self,
        *,
        application_id: str,
        regulation_set_version: str = "REG-2026-Q1",
        checks_required: list[str] | None = None,
    ) -> dict[str, Any]:
        try:
            req = checks_required or ["REG-001", "REG-002"]
            v = await handle_compliance_check_requested(
                ComplianceCheckCommand(
                    application_id=application_id,
                    regulation_set_version=regulation_set_version,
                    checks_required=req,
                ),
                self.store,
            )
            for rid in req:
                v = await handle_compliance_rule_result(
                    ComplianceRuleResultCommand(
                        application_id=application_id,
                        rule_id=rid,
                        rule_version="v1",
                        passed=True,
                        evidence_hash=f"evidence-{rid}",
                    ),
                    self.store,
                )
            return _ok(stream=f"compliance-{application_id}", version=v)
        except Exception as exc:
            return _err(exc)

    async def generate_decision(
        self,
        *,
        application_id: str,
        orchestrator_agent_id: str,
        confidence_score: float = 0.59,
        recommendation: str = "APPROVE",
        decision_basis_summary: str = "MCP lifecycle decision",
        contributing: list[tuple[str, str]] | None = None,
        model_versions: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        try:
            v = await handle_generate_decision(
                GenerateDecisionCommand(
                    application_id=application_id,
                    orchestrator_agent_id=orchestrator_agent_id,
                    recommendation=recommendation,
                    confidence_score=confidence_score,
                    contributing=contributing or [],
                    decision_basis_summary=decision_basis_summary,
                    model_versions=model_versions or {"orchestrator": "v1"},
                ),
                self.store,
            )
            return _ok(stream=f"loan-{application_id}", version=v)
        except Exception as exc:
            return _err(exc)

    async def record_human_review(
        self,
        *,
        application_id: str,
        reviewer_id: str,
        override: bool,
        final_decision: str,
        override_reason: str | None = None,
        finalize_if_declined: bool = True,
    ) -> dict[str, Any]:
        try:
            if final_decision.upper() not in {"APPROVED", "APPROVE", "DECLINED", "DECLINE"}:
                raise DomainError(
                    "final_decision must be APPROVED or DECLINED",
                    code="INVALID_FINAL_DECISION",
                    field="final_decision",
                )
            loan_events = await self.store.load_stream(f"loan-{application_id}")
            if not any(e.event_type == "DecisionGenerated" for e in loan_events):
                raise DomainError(
                    "Cannot record human review before DecisionGenerated",
                    code="HUMAN_REVIEW_PRECONDITION_FAILED",
                    suggested_action="generate_decision_first",
                )
            v = await handle_human_review_completed(
                HumanReviewCompletedCommand(
                    application_id=application_id,
                    reviewer_id=reviewer_id,
                    override=override,
                    final_decision=final_decision,
                    override_reason=override_reason,
                    finalize_if_declined=finalize_if_declined,
                ),
                self.store,
            )
            return _ok(
                stream=f"loan-{application_id}",
                version=v,
                reviewer_id=reviewer_id,
                override=override,
                final_decision=final_decision.upper(),
            )
        except Exception as exc:
            return _err(exc)

    async def run_integrity_check(
        self,
        *,
        entity_type: str | None = None,
        entity_id: str | None = None,
        stream_id: str | None = None,
        expected_final_hash: str | None = None,
        append_checkpoint: bool = True,
    ) -> dict[str, Any]:
        try:
            if expected_final_hash is not None:
                if not stream_id:
                    raise ValueError("stream_id is required when expected_final_hash is set")
                result = await verify_integrity(
                    self.store,
                    stream_id=stream_id,
                    expected_final_hash=expected_final_hash,
                )
            else:
                result = await run_integrity_check(
                    self.store,
                    entity_type=entity_type,
                    entity_id=entity_id,
                    stream_id=stream_id,
                    append_checkpoint=append_checkpoint,
                )
            result["checked_at"] = datetime.now(timezone.utc).isoformat()
            return _ok(**result)
        except Exception as exc:
            return _err(exc)
