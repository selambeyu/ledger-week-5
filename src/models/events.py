from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, ClassVar, Mapping
from uuid import UUID, uuid4

from pydantic import BaseModel, Field


class OptimisticConcurrencyError(Exception):
    def __init__(
        self,
        message: str,
        *,
        stream_id: str | None = None,
        expected_version: int | None = None,
        actual_version: int | None = None,
        suggested_action: str = "reload_stream_and_retry",
    ) -> None:
        super().__init__(message)
        self.stream_id = stream_id
        self.expected_version = expected_version
        self.actual_version = actual_version
        self.suggested_action = suggested_action

    def to_error_dict(self) -> dict[str, Any]:
        return {
            "error_type": "OptimisticConcurrencyError",
            "message": str(self),
            "stream_id": self.stream_id,
            "expected_version": self.expected_version,
            "actual_version": self.actual_version,
            "suggested_action": self.suggested_action,
        }


class DomainError(Exception):
    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        field: str | None = None,
        details: Mapping[str, Any] | None = None,
        suggested_action: str | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.field = field
        self.details = dict(details) if details else {}
        self.suggested_action = suggested_action

    def to_error_dict(self) -> dict[str, Any]:
        return {
            "error_type": "DomainError",
            "message": str(self),
            "code": self.code,
            "field": self.field,
            "details": self.details,
            "suggested_action": self.suggested_action,
        }


class StreamMetadata(BaseModel):
    stream_id: str
    aggregate_type: str
    current_version: int
    created_at: datetime
    archived_at: datetime | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


class StoredEvent(BaseModel):
    model_config = {"extra": "allow"}

    event_id: UUID
    stream_id: str
    stream_position: int
    global_position: int
    event_type: str
    event_version: int
    payload: dict[str, Any]
    metadata: dict[str, Any] = Field(default_factory=dict)
    recorded_at: datetime

    def with_payload(self, payload: dict[str, Any], *, version: int) -> StoredEvent:
        return self.model_copy(update={"payload": payload, "event_version": version})


class BaseEvent(BaseModel):
    event_type: ClassVar[str] = "BaseEvent"
    event_version: int = 1
    event_id: UUID = Field(default_factory=uuid4)

    def to_payload(self) -> dict[str, Any]:
        d = self.model_dump(mode="json", exclude={"event_id"})
        d.pop("event_type", None)
        d.pop("event_version", None)
        return d


class ApplicationSubmitted(BaseEvent):
    event_type: ClassVar[str] = "ApplicationSubmitted"
    application_id: str
    applicant_id: str
    requested_amount_usd: Decimal
    loan_purpose: str
    submission_channel: str
    submitted_at: datetime


class CreditAnalysisRequested(BaseEvent):
    event_type: ClassVar[str] = "CreditAnalysisRequested"
    application_id: str
    assigned_agent_id: str
    requested_at: datetime
    priority: str = "NORMAL"


class DocumentFormatValidated(BaseEvent):
    event_type: ClassVar[str] = "DocumentFormatValidated"
    application_id: str
    document_type: str
    document_path: str
    mime_type: str
    format_valid: bool
    validation_notes: list[str] = Field(default_factory=list)


class ExtractionStarted(BaseEvent):
    event_type: ClassVar[str] = "ExtractionStarted"
    application_id: str
    document_type: str
    document_path: str
    extractor: str


class ExtractionCompleted(BaseEvent):
    event_type: ClassVar[str] = "ExtractionCompleted"
    application_id: str
    document_type: str
    document_path: str
    facts: dict[str, Any] = Field(default_factory=dict)
    field_confidence: dict[str, float] = Field(default_factory=dict)
    extraction_notes: list[str] = Field(default_factory=list)


class QualityAssessmentCompleted(BaseEvent):
    event_type: ClassVar[str] = "QualityAssessmentCompleted"
    application_id: str
    overall_confidence: float
    is_coherent: bool
    anomalies: list[str] = Field(default_factory=list)
    critical_missing_fields: list[str] = Field(default_factory=list)
    reextraction_recommended: bool = False
    auditor_notes: str = ""


class PackageReadyForAnalysis(BaseEvent):
    event_type: ClassVar[str] = "PackageReadyForAnalysis"
    application_id: str
    quality_gate_passed: bool
    ready_at: datetime


class CreditAnalysisCompleted(BaseEvent):
    event_type: ClassVar[str] = "CreditAnalysisCompleted"
    event_version: int = 2
    application_id: str
    agent_id: str
    session_id: str
    model_version: str
    confidence_score: float | None = None
    risk_tier: str
    recommended_limit_usd: Decimal
    analysis_duration_ms: int
    input_data_hash: str
    regulatory_basis: str | None = None


class FraudScreeningCompleted(BaseEvent):
    event_type: ClassVar[str] = "FraudScreeningCompleted"
    application_id: str
    agent_id: str
    session_id: str
    fraud_score: float
    anomaly_flags: list[str] = Field(default_factory=list)
    screening_model_version: str
    input_data_hash: str


class ComplianceCheckRequested(BaseEvent):
    event_type: ClassVar[str] = "ComplianceCheckRequested"
    application_id: str
    regulation_set_version: str
    checks_required: list[str]


class ComplianceRulePassed(BaseEvent):
    event_type: ClassVar[str] = "ComplianceRulePassed"
    application_id: str
    rule_id: str
    rule_version: str
    evaluation_timestamp: datetime
    evidence_hash: str


class ComplianceRuleFailed(BaseEvent):
    event_type: ClassVar[str] = "ComplianceRuleFailed"
    application_id: str
    rule_id: str
    rule_version: str
    failure_reason: str
    remediation_required: bool


class DecisionGenerated(BaseEvent):
    event_type: ClassVar[str] = "DecisionGenerated"
    event_version: int = 2
    application_id: str
    orchestrator_agent_id: str
    recommendation: str
    confidence_score: float
    contributing_agent_sessions: list[str] = Field(default_factory=list)
    decision_basis_summary: str
    model_versions: dict[str, str] = Field(default_factory=dict)


class HumanReviewRequested(BaseEvent):
    event_type: ClassVar[str] = "HumanReviewRequested"
    application_id: str
    requested_by: str
    reason: str


class HumanReviewCompleted(BaseEvent):
    event_type: ClassVar[str] = "HumanReviewCompleted"
    application_id: str
    reviewer_id: str
    override: bool
    final_decision: str
    override_reason: str | None = None
    reviewed_at: datetime | None = None


class ApplicationApproved(BaseEvent):
    event_type: ClassVar[str] = "ApplicationApproved"
    application_id: str
    approved_amount_usd: Decimal
    interest_rate: float
    conditions: list[str] = Field(default_factory=list)
    approved_by: str
    effective_date: str


class ApplicationDeclined(BaseEvent):
    event_type: ClassVar[str] = "ApplicationDeclined"
    application_id: str
    decline_reasons: list[str]
    declined_by: str
    adverse_action_notice_required: bool


class AgentContextLoaded(BaseEvent):
    event_type: ClassVar[str] = "AgentContextLoaded"
    agent_id: str
    session_id: str
    context_source: str
    event_replay_from_position: int
    context_token_count: int
    model_version: str


class AgentSessionStarted(BaseEvent):
    event_type: ClassVar[str] = "AgentSessionStarted"
    session_id: str
    agent_type: str
    model_version: str
    context_source: str
    context_token_count: int = 0


class AgentInputValidated(BaseEvent):
    event_type: ClassVar[str] = "AgentInputValidated"
    session_id: str
    agent_type: str
    inputs_validated: list[str] = Field(default_factory=list)
    validation_duration_ms: int


class AgentInputValidationFailed(BaseEvent):
    event_type: ClassVar[str] = "AgentInputValidationFailed"
    session_id: str
    agent_type: str
    missing_inputs: list[str] = Field(default_factory=list)
    validation_errors: list[str] = Field(default_factory=list)


class AgentNodeExecuted(BaseEvent):
    event_type: ClassVar[str] = "AgentNodeExecuted"
    session_id: str
    agent_type: str
    node_name: str
    node_sequence: int
    input_keys: list[str] = Field(default_factory=list)
    output_keys: list[str] = Field(default_factory=list)
    llm_called: bool = False
    llm_tokens_input: int | None = None
    llm_tokens_output: int | None = None
    llm_cost_usd: float | None = None
    duration_ms: int


class AgentToolCalled(BaseEvent):
    event_type: ClassVar[str] = "AgentToolCalled"
    session_id: str
    agent_type: str
    tool_name: str
    tool_input_summary: str
    tool_output_summary: str
    tool_duration_ms: int


class AgentOutputWritten(BaseEvent):
    event_type: ClassVar[str] = "AgentOutputWritten"
    session_id: str
    agent_type: str
    events_written: list[dict[str, Any]] = Field(default_factory=list)
    output_summary: str = ""


class AgentSessionCompleted(BaseEvent):
    event_type: ClassVar[str] = "AgentSessionCompleted"
    session_id: str
    agent_type: str
    total_nodes_executed: int
    total_llm_calls: int = 0
    total_tokens_used: int = 0
    total_cost_usd: float = 0.0
    next_agent_triggered: str | None = None


class AgentSessionFailed(BaseEvent):
    event_type: ClassVar[str] = "AgentSessionFailed"
    session_id: str
    agent_type: str
    error_type: str
    error_message: str
    last_successful_node: str | None = None
    recoverable: bool = True


class AuditIntegrityCheckRun(BaseEvent):
    event_type: ClassVar[str] = "AuditIntegrityCheckRun"
    entity_type: str
    entity_id: str
    check_timestamp: datetime
    events_verified_count: int
    integrity_hash: str
    previous_hash: str | None = None
    primary_stream_position_through: int = 0


EVENT_TYPES: dict[str, type[BaseEvent]] = {
    cls.event_type: cls
    for cls in (
        ApplicationSubmitted,
        CreditAnalysisRequested,
        DocumentFormatValidated,
        ExtractionStarted,
        ExtractionCompleted,
        QualityAssessmentCompleted,
        PackageReadyForAnalysis,
        CreditAnalysisCompleted,
        FraudScreeningCompleted,
        ComplianceCheckRequested,
        ComplianceRulePassed,
        ComplianceRuleFailed,
        DecisionGenerated,
        HumanReviewRequested,
        HumanReviewCompleted,
        ApplicationApproved,
        ApplicationDeclined,
        AgentContextLoaded,
        AgentSessionStarted,
        AgentInputValidated,
        AgentInputValidationFailed,
        AgentNodeExecuted,
        AgentToolCalled,
        AgentOutputWritten,
        AgentSessionCompleted,
        AgentSessionFailed,
        AuditIntegrityCheckRun,
    )
}


def base_event_from_stored(stored: StoredEvent) -> BaseEvent:
    cls = EVENT_TYPES.get(stored.event_type)
    if cls is None:
        raise ValueError(f"Unknown event_type: {stored.event_type!r}")
    data = {**stored.payload, "event_id": stored.event_id, "event_version": stored.event_version}
    return cls.model_validate(data)
