from __future__ import annotations

from src.models.events import DomainError, StoredEvent


class AgentSessionAggregate:
    def __init__(self, agent_id: str, session_id: str) -> None:
        self.agent_id = agent_id
        self.session_id = session_id
        self.version: int = -1
        self.context_loaded: bool = False
        self.context_model_version: str | None = None
        self.credit_completed_for_app: set[str] = set()
        self.fraud_completed_for_app: set[str] = set()

    @classmethod
    async def load(cls, store, agent_id: str, session_id: str) -> AgentSessionAggregate:
        stream_id = f"agent-{agent_id}-{session_id}"
        events = await store.load_stream(stream_id)
        agg = cls(agent_id, session_id)
        if events and events[0].event_type != "AgentContextLoaded":
            raise DomainError("Agent session must begin with AgentContextLoaded (Gas Town)")
        for ev in events:
            agg._apply(ev)
        return agg

    def _apply(self, event: StoredEvent) -> None:
        fn = getattr(self, f"_on_{event.event_type}", None)
        if fn:
            fn(event)
        self.version = event.stream_position

    def _on_AgentContextLoaded(self, event: StoredEvent) -> None:
        self.context_loaded = True
        self.context_model_version = event.payload.get("model_version")

    def _on_CreditAnalysisCompleted(self, event: StoredEvent) -> None:
        self.assert_context_loaded()
        aid = event.payload.get("application_id")
        if aid:
            self.credit_completed_for_app.add(aid)

    def _on_FraudScreeningCompleted(self, event: StoredEvent) -> None:
        self.assert_context_loaded()
        aid = event.payload.get("application_id")
        if aid:
            self.fraud_completed_for_app.add(aid)

    def assert_context_loaded(self) -> None:
        if not self.context_loaded:
            raise DomainError("AgentContextLoaded required before decisions (Gas Town)")

    def assert_model_version_current(self, model_version: str) -> None:
        if self.context_model_version and model_version != self.context_model_version:
            raise DomainError("Model version does not match loaded context")

    def assert_credit_not_completed_for(self, application_id: str) -> None:
        if application_id in self.credit_completed_for_app:
            raise DomainError("Credit analysis already recorded in this session for application")

    def assert_fraud_not_completed_for(self, application_id: str) -> None:
        if application_id in self.fraud_completed_for_app:
            raise DomainError("Fraud screening already recorded in this session for application")
