from __future__ import annotations

from decimal import Decimal
from typing import TYPE_CHECKING

from src.models.events import DomainError, StoredEvent

if TYPE_CHECKING:
    from src.event_store import EventStore


class LoanApplicationAggregate:
    """
    State machine (challenge):
    Submitted → AwaitingAnalysis → AnalysisComplete → ComplianceReview
    → PendingDecision → ApprovedPendingHuman | DeclinedPendingHuman → FinalApproved | FinalDeclined
    DecisionGenerated applies compliance (from replayed compliance stream), fraud, confidence floor,
    then PENDING_DECISION → human-queue state in one apply().
    """

    def __init__(self, application_id: str) -> None:
        self.application_id = application_id
        self.version: int = -1
        self.state: str = "NEW"
        self.applicant_id: str | None = None
        self.requested_amount_usd: Decimal | None = None
        self.credit_analysis_done: bool = False
        self.credit_superseded_by_override: bool = False
        self.fraud_done: bool = False
        self.checks_required: frozenset[str] = frozenset()
        self.rules_passed: set[str] = set()
        self.rules_failed: set[str] = set()

    @classmethod
    async def load(cls, store: EventStore, application_id: str) -> LoanApplicationAggregate:
        stream_id = f"loan-{application_id}"
        agg = cls(application_id)
        # Replay compliance first so any DecisionGenerated / ApplicationApproved invariants
        # can be validated while applying the loan event stream.
        agg._replay_compliance(await store.load_stream(f"compliance-{application_id}"))
        events = await store.load_stream(stream_id)
        for ev in events:
            agg._apply(ev)
        return agg

    def _replay_compliance(self, events: list[StoredEvent]) -> None:
        for ev in events:
            if ev.event_type == "ComplianceCheckRequested":
                self.checks_required = frozenset(ev.payload.get("checks_required") or [])
            elif ev.event_type == "ComplianceRulePassed":
                self.rules_passed.add(ev.payload["rule_id"])
            elif ev.event_type == "ComplianceRuleFailed":
                self.rules_failed.add(ev.payload["rule_id"])

    def _compliance_allows_decision_and_approval(self) -> bool:
        if self.rules_failed:
            return False
        if not self.checks_required:
            return False
        return self.checks_required <= self.rules_passed

    def _require_transition(self, allowed: set[str]) -> None:
        if self.state not in allowed:
            raise DomainError(
                f"Invalid state {self.state}; need one of {allowed}",
                code="INVALID_STATE_TRANSITION",
                details={"state": self.state, "allowed": sorted(allowed)},
            )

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
        if self.state == "ANALYSIS_COMPLETE" and not self.credit_superseded_by_override:
            raise DomainError("Credit re-analysis requires a prior human override")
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
        if not self._compliance_allows_decision_and_approval():
            raise DomainError(
                "All required compliance checks must pass before DecisionGenerated"
            )
        conf = float(event.payload.get("confidence_score") or 0)
        rec = (event.payload.get("recommendation") or "").upper()
        if conf < 0.6:
            rec = "REFER"
        self.state = "PENDING_DECISION"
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
            self.state = "APPROVED_PENDING_HUMAN"
        else:
            self.state = "DECLINED_PENDING_HUMAN"

    def _on_ApplicationApproved(self, event: StoredEvent) -> None:
        self._require_transition({"APPROVED_PENDING_HUMAN", "FINAL_APPROVED"})
        if not self._compliance_allows_decision_and_approval():
            raise DomainError(
                "ApplicationApproved requires all ComplianceRulePassed for required checks"
            )
        self.state = "FINAL_APPROVED"

    def _on_ApplicationDeclined(self, event: StoredEvent) -> None:
        self._require_transition({"DECLINED_PENDING_HUMAN"})
        self.state = "FINAL_DECLINED"

    def assert_awaiting_credit_analysis(self) -> None:
        if self.state != "AWAITING_ANALYSIS":
            raise DomainError("Application is not awaiting credit analysis")

    def assert_analysis_complete_before_fraud_screening(self) -> None:
        if self.state != "ANALYSIS_COMPLETE":
            raise DomainError(
                "Credit analysis must complete before fraud screening",
                code="INVALID_STATE_FOR_FRAUD",
                details={"state": self.state},
                suggested_action="complete_credit_analysis_first",
            )

    def assert_ready_for_decision(self) -> None:
        if self.state != "COMPLIANCE_REVIEW":
            raise DomainError("Application must be in COMPLIANCE_REVIEW to generate decision")
        if not self.fraud_done:
            raise DomainError("Fraud screening required")
        if not self._compliance_allows_decision_and_approval():
            raise DomainError("Compliance incomplete or blocked")

    @staticmethod
    async def validate_contributing_sessions(
        store: EventStore,
        application_id: str,
        contributing: list[tuple[str, str]],
    ) -> None:
        """Phase 2 — contributing sessions must have processed this application."""
        from src.commands.session_validation import session_processed_application

        for agent_id, session_id in contributing:
            ok = await session_processed_application(
                store, application_id, agent_id, session_id
            )
            if not ok:
                raise DomainError(
                    f"Session agent-{agent_id}-{session_id} has no credit/fraud outcome "
                    f"for application {application_id}"
                )

    def assert_pending_human_review(self) -> None:
        if self.state not in ("APPROVED_PENDING_HUMAN", "DECLINED_PENDING_HUMAN"):
            raise DomainError("Human review is not pending for this application")

    def assert_declined_pending(self) -> None:
        if self.state != "DECLINED_PENDING_HUMAN":
            raise DomainError("Application is not in declined-pending-human state")
