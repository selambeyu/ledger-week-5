from __future__ import annotations

from decimal import Decimal

from src.models.events import DomainError, StoredEvent


class LoanApplicationAggregate:
    def __init__(self, application_id: str) -> None:
        self.application_id = application_id
        self.version: int = -1
        self.state: str = "NEW"
        self.applicant_id: str | None = None
        self.requested_amount_usd: Decimal | None = None
        self.credit_analysis_done: bool = False
        self.credit_superseded_by_override: bool = False
        self.fraud_done: bool = False

    @classmethod
    async def load(cls, store, application_id: str) -> LoanApplicationAggregate:
        stream_id = f"loan-{application_id}"
        events = await store.load_stream(stream_id)
        agg = cls(application_id)
        for ev in events:
            agg._apply(ev)
        return agg

    def _require_transition(self, allowed: set[str]) -> None:
        if self.state not in allowed:
            raise DomainError(f"Invalid state {self.state}; need one of {allowed}")

    def _apply(self, event: StoredEvent) -> None:
        fn = getattr(self, f"_on_{event.event_type}", None)
        if fn:
            fn(event)
        self.version = event.stream_position

    def _on_ApplicationSubmitted(self, event: StoredEvent) -> None:
        self._require_transition({"NEW"})
        p = event.payload
        self.applicant_id = p["applicant_id"]
        self.requested_amount_usd = Decimal(str(p["requested_amount_usd"]))
        self.state = "SUBMITTED"

    def _on_CreditAnalysisRequested(self, event: StoredEvent) -> None:
        self._require_transition({"SUBMITTED", "ANALYSIS_COMPLETE"})
        self.state = "AWAITING_ANALYSIS"

    def _on_CreditAnalysisCompleted(self, event: StoredEvent) -> None:
        self._require_transition({"AWAITING_ANALYSIS"})
        if self.credit_analysis_done and not self.credit_superseded_by_override:
            raise DomainError("Credit analysis already completed for this application")
        self.credit_analysis_done = True
        self.state = "ANALYSIS_COMPLETE"

    def _on_FraudScreeningCompleted(self, event: StoredEvent) -> None:
        self._require_transition({"ANALYSIS_COMPLETE"})
        self.fraud_done = True
        self.state = "COMPLIANCE_REVIEW"

    def _on_DecisionGenerated(self, event: StoredEvent) -> None:
        self._require_transition({"COMPLIANCE_REVIEW"})
        if not self.fraud_done:
            raise DomainError("Fraud screening required before decision")
        rec = (event.payload.get("recommendation") or "").upper()
        if rec == "APPROVE":
            self.state = "APPROVED_PENDING_HUMAN"
        elif rec == "DECLINE":
            self.state = "DECLINED_PENDING_HUMAN"
        else:
            self.state = "APPROVED_PENDING_HUMAN"

    def _on_HumanReviewCompleted(self, event: StoredEvent) -> None:
        self._require_transition({"APPROVED_PENDING_HUMAN", "DECLINED_PENDING_HUMAN"})
        if event.payload.get("override"):
            self.credit_superseded_by_override = True
        fd = (event.payload.get("final_decision") or "").upper()
        if fd in ("APPROVED", "APPROVE"):
            self.state = "FINAL_APPROVED"
        else:
            self.state = "FINAL_DECLINED"

    def _on_ApplicationApproved(self, event: StoredEvent) -> None:
        self._require_transition({"APPROVED_PENDING_HUMAN", "FINAL_APPROVED"})
        self.state = "FINAL_APPROVED"

    def _on_ApplicationDeclined(self, event: StoredEvent) -> None:
        self._require_transition({"DECLINED_PENDING_HUMAN"})
        self.state = "FINAL_DECLINED"

    def assert_awaiting_credit_analysis(self) -> None:
        if self.state != "AWAITING_ANALYSIS":
            raise DomainError("Application is not awaiting credit analysis")
